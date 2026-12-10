//! Scheduling as a pipeline of small stages: Admit → Filter → Score → Order → Limit.
//!
//! Each stage is a trait. The daemon composes built-in stages (from configuration) and runs
//! them through [`Pipeline`]. Policies never touch the store or the event loop: they see job
//! facts and host views and return verdicts, which also makes every decision explainable.

use crate::{
    config::Config,
    memory::MemoryMode,
    model::{Job, Priority},
};
use std::collections::BTreeMap;

/// What a stage says about one job (or one job on one host).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Verdict {
    Pass,
    /// Rejected, with the rule that rejected it and why.
    Reject {
        rule: String,
        reason: String,
    },
}
impl Verdict {
    pub fn reject(rule: &str, reason: impl Into<String>) -> Self {
        Self::Reject {
            rule: rule.into(),
            reason: reason.into(),
        }
    }
    pub fn passed(&self) -> bool {
        matches!(self, Self::Pass)
    }
}

/// A host as the policy sees it at one moment.
#[derive(Debug, Clone)]
pub struct HostView {
    pub name: String,
    pub tags: Vec<String>,
    /// `linux`, `macos`; None until the host has been probed.
    pub os: Option<String>,
    /// Concurrent jobs this host runs.
    pub runners: usize,
    /// Jobs currently holding a runner on this host.
    pub active: usize,
    /// Of those, jobs labelled `heavy`, and how many heavy jobs it may run.
    pub active_heavy: usize,
    pub heavy_runners: Option<usize>,
    /// Memory that can still be reserved on this host.
    pub free_memory: u64,
    /// Live facts, or why they are unavailable. None: not probed (the local host without
    /// room limits).
    pub facts: Option<Result<crate::hosts::Facts, String>>,
    pub max_load: Option<f64>,
    /// The load limit for high-priority and emergency jobs; None: `max_load`.
    pub max_load_high: Option<f64>,
    pub min_free_disk: Option<u64>,
    /// Lanes (`repo/lane`) of the jobs running on this host.
    pub active_lanes: Vec<String>,
    /// The shared memory pool of a host in `shared` mode. None: jobs reserve.
    pub pool: Option<crate::memory::Pool>,
}
impl HostView {
    /// The mode a job would run under here. Only a shared host has a pool to share.
    pub fn memory_mode(&self, job: &Job) -> MemoryMode {
        match (&self.pool, job.memory.requested_mode) {
            (Some(_), None | Some(MemoryMode::Shared)) => MemoryMode::Shared,
            _ => MemoryMode::Reserved,
        }
    }
    /// Whether the job could start here with the host otherwise idle. A pool never
    /// admits past its high-water mark.
    pub fn can_ever_fit(&self, job: &Job) -> bool {
        self.pool
            .as_ref()
            .is_none_or(|p| p.can_ever_fit(self.memory_need(job)))
    }
    /// The memory a job must find here to start: its reservation, or in a shared pool
    /// its expected peak.
    pub fn memory_need(&self, job: &Job) -> u64 {
        match self.memory_mode(job) {
            MemoryMode::Reserved => job.max_memory_bytes,
            MemoryMode::Shared => job.memory.expected_bytes.unwrap_or(job.max_memory_bytes),
        }
    }
    /// The single local host of a daemon without `[[hosts]]`.
    pub fn local(active: usize, free_memory: u64, runners: usize) -> Self {
        Self {
            name: "local".into(),
            tags: Vec::new(),
            os: Some(std::env::consts::OS.into()),
            runners,
            active,
            active_heavy: 0,
            heavy_runners: None,
            free_memory,
            facts: None,
            max_load: None,
            max_load_high: None,
            min_free_disk: None,
            active_lanes: Vec::new(),
            pool: None,
        }
    }
}

/// One waiting job the Order stage offers for placement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Candidate {
    pub index: usize,
    /// When a blocking candidate cannot be placed, nothing behind it may start.
    pub blocking: bool,
}

/// Decides whether a job may enter the queue at all.
pub trait Admit {
    fn admit(&self, job: &Job, hosts: &[HostView]) -> Verdict;
}
/// Hard per-host constraint: may this job ever run on this host?
pub trait Filter {
    fn keep(&self, job: &Job, host: &HostView) -> Verdict;
}
/// Soft per-host preference. Higher totals win; ties keep host order.
pub trait Score {
    fn score(&self, job: &Job, host: &HostView) -> i64;
}
/// Orders the waiting jobs into placement candidates.
pub trait Order {
    fn candidates(&self, jobs: &[Job], now_ms: u64) -> Vec<Candidate>;
}
/// Capacity right now: may this job start on this host at this moment?
pub trait Limit {
    fn allow(&self, job: &Job, host: &HostView) -> Verdict;
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Placement {
    pub index: usize,
    pub host: usize,
}

pub struct Pipeline {
    pub admit: Vec<Box<dyn Admit>>,
    pub filter: Vec<Box<dyn Filter>>,
    pub score: Vec<Box<dyn Score>>,
    pub order: Box<dyn Order>,
    pub limit: Vec<Box<dyn Limit>>,
}

impl Pipeline {
    /// fleetq's single-host policy: FIFO timeout buckets, emergency first, aging,
    /// runner slots and memory reservations.
    pub fn local(cfg: &Config) -> Self {
        Self {
            admit: Vec::new(),
            filter: vec![Box::new(PinnedHost)],
            score: vec![Box::new(AvoidFailedHosts)],
            order: Box::new(TieredOrder {
                inner: BucketOrder {
                    aging_ms: cfg.aging_ms,
                },
                raise_after_ms: cfg.priority_aging_ms,
            }),
            limit: vec![
                Box::new(RunnerSlots),
                Box::new(HeavySlots),
                Box::new(LaneBusy),
                Box::new(MemoryReservation),
                Box::new(MemoryPool),
                Box::new(Room),
            ],
        }
    }

    /// fleetq's policy plus the daemon's placement rules.
    pub fn with_rules(cfg: &Config) -> Self {
        let mut p = Self::local(cfg);
        let rules = crate::rules::Rules(cfg.rules.clone());
        p.admit.push(Box::new(rules.clone()));
        p.filter.push(Box::new(rules.clone()));
        p.score.push(Box::new(rules));
        p
    }

    /// Admit stages, then placeability: a job every host filters out is refused now,
    /// naming the rule that excluded each host, instead of waiting forever.
    pub fn admit(&self, job: &Job, hosts: &[HostView]) -> Verdict {
        if let Some(v) = self
            .admit
            .iter()
            .map(|a| a.admit(job, hosts))
            .find(|v| !v.passed())
        {
            return v;
        }
        if hosts.is_empty() || !self.ranked_hosts(job, hosts).is_empty() {
            return Verdict::Pass;
        }
        let why: Vec<String> = hosts
            .iter()
            .map(|h| match self.filter_verdict(job, h) {
                Verdict::Reject { rule, reason } => format!("{}: {rule} ({reason})", h.name),
                Verdict::Pass => format!("{}: allowed", h.name),
            })
            .collect();
        Verdict::reject(
            "no_host",
            format!("no host can run this job; {}", why.join("; ")),
        )
    }

    fn filter_verdict(&self, job: &Job, host: &HostView) -> Verdict {
        self.filter
            .iter()
            .map(|f| f.keep(job, host))
            .find(|v| !v.passed())
            .unwrap_or(Verdict::Pass)
    }

    /// Stage by stage, why a job would or would not start on each host now.
    pub fn explain(&self, job: &Job, hosts: &[HostView]) -> serde_json::Value {
        let ranked = self.ranked_hosts(job, hosts);
        let verdict = |v: Verdict| match v {
            Verdict::Pass => serde_json::json!({"ok": true}),
            Verdict::Reject { rule, reason } => {
                serde_json::json!({"ok": false, "rule": rule, "reason": reason})
            }
        };
        let per_host: Vec<_> = hosts
            .iter()
            .enumerate()
            .map(|(i, h)| {
                let limits: Vec<_> = self
                    .limit
                    .iter()
                    .map(|l| l.allow(job, h))
                    .filter(|v| !v.passed())
                    .map(verdict)
                    .collect();
                serde_json::json!({
                    "host": h.name,
                    "filter": verdict(self.filter_verdict(job, h)),
                    "score": self.score.iter().map(|s| s.score(job, h)).sum::<i64>(),
                    "rank": ranked.iter().position(|r| *r == i).map(|p| p + 1),
                    "limits": limits,
                    "can_start_now": ranked.contains(&i) && self.fits(job, h),
                })
            })
            .collect();
        serde_json::json!({
            "admit": verdict(self.admit(job, hosts)),
            "hosts": per_host,
        })
    }

    /// Hosts this job may run on at all, best first.
    pub fn ranked_hosts(&self, job: &Job, hosts: &[HostView]) -> Vec<usize> {
        let mut kept: Vec<(usize, i64)> = hosts
            .iter()
            .enumerate()
            .filter(|(_, h)| self.filter.iter().all(|f| f.keep(job, h).passed()))
            .map(|(i, h)| (i, self.score.iter().map(|s| s.score(job, h)).sum()))
            .collect();
        kept.sort_by_key(|(i, score)| (std::cmp::Reverse(*score), *i));
        kept.into_iter().map(|(i, _)| i).collect()
    }

    fn fits(&self, job: &Job, host: &HostView) -> bool {
        self.limit.iter().all(|l| l.allow(job, host).passed())
    }

    /// The next job to start and where, or None when nothing may start now. A job that
    /// cannot start holds the hosts it could run on against younger jobs of its timeout
    /// bucket (FIFO per host, so a big job is not starved by small ones); a blocking one
    /// holds them against everything. Work for other hosts still starts.
    pub fn next(&self, jobs: &[Job], hosts: &[HostView], now_ms: u64) -> Option<Placement> {
        let mut held = vec![false; hosts.len()];
        let mut held_in_bucket: BTreeMap<(bool, u64), Vec<bool>> = BTreeMap::new();
        for c in self.order.candidates(jobs, now_ms) {
            let job = &jobs[c.index];
            let bucket = held_in_bucket
                .entry(lane(job))
                .or_insert_with(|| vec![false; hosts.len()]);
            let ranked = self.ranked_hosts(job, hosts);
            if let Some(&host) = ranked
                .iter()
                .find(|h| !held[**h] && !bucket[**h] && self.fits(job, &hosts[**h]))
            {
                return Some(Placement {
                    index: c.index,
                    host,
                });
            }
            for &h in &ranked {
                // A job the pool requeued first does not hold a host that could never
                // take it.
                if job.memory.front && !hosts[h].can_ever_fit(job) {
                    continue;
                }
                bucket[h] = true;
                if c.blocking {
                    held[h] = true;
                }
            }
        }
        None
    }
}

fn lane(j: &Job) -> (bool, u64) {
    if j.emergency {
        (true, 0)
    } else {
        (false, j.queue_limit_ms)
    }
}

/// fleetq's ordering. The oldest head (per timeout bucket) past `aging_ms` goes first and
/// blocks; otherwise an emergency head goes first and blocks. Every other queued job follows,
/// shortest bucket first, oldest first, and never blocks: a job that cannot run on any host
/// now (a busy heavy slot, a pinned host that is full) does not hold the jobs behind it.
pub struct BucketOrder {
    pub aging_ms: u64,
}
impl Order for BucketOrder {
    fn candidates(&self, jobs: &[Job], now_ms: u64) -> Vec<Candidate> {
        self.candidates_among(jobs, now_ms, |_| true)
    }
}
impl BucketOrder {
    /// Candidates among the queued jobs that `include` selects.
    pub fn candidates_among(
        &self,
        jobs: &[Job],
        now_ms: u64,
        include: impl Fn(&Job) -> bool,
    ) -> Vec<Candidate> {
        let mut heads: BTreeMap<(bool, u64), usize> = BTreeMap::new();
        for (i, j) in jobs
            .iter()
            .enumerate()
            .filter(|(_, j)| j.ready(now_ms) && include(j))
        {
            heads
                .entry(lane(j))
                .and_modify(|old| {
                    if jobs[*old].sequence > j.sequence {
                        *old = i;
                    }
                })
                .or_insert(i);
        }
        let heads: Vec<usize> = heads.into_values().collect();
        // A job the memory pool killed goes before everything, and holds its hosts.
        let front = jobs
            .iter()
            .enumerate()
            .filter(|(_, j)| j.ready(now_ms) && include(j) && j.memory.front)
            .min_by_key(|(_, j)| j.sequence)
            .map(|(i, _)| i);
        let aged = heads
            .iter()
            .copied()
            .filter(|i| now_ms.saturating_sub(jobs[*i].submitted_at_ms) >= self.aging_ms)
            .min_by_key(|i| jobs[*i].sequence);
        let first = front
            .or(aged)
            .or_else(|| heads.iter().copied().find(|i| jobs[*i].emergency));
        let mut ordinary: Vec<usize> = jobs
            .iter()
            .enumerate()
            .filter(|(i, j)| j.ready(now_ms) && include(j) && Some(*i) != first)
            .map(|(i, _)| i)
            .collect();
        ordinary.sort_by_key(|i| (jobs[*i].queue_limit_ms, jobs[*i].sequence));
        first
            .map(|index| Candidate {
                index,
                blocking: true,
            })
            .into_iter()
            .chain(ordinary.into_iter().map(|index| Candidate {
                index,
                blocking: false,
            }))
            .collect()
    }
}

/// Priority tiers, most urgent first, each ordered by the inner bucket policy. A job is
/// raised one level per `raise_after_ms` of waiting, so low work is never starved.
/// A blocking candidate in a higher tier holds its hosts against lower tiers too.
pub struct TieredOrder {
    pub inner: BucketOrder,
    pub raise_after_ms: u64,
}
impl TieredOrder {
    pub fn effective(&self, job: &Job, now_ms: u64) -> Priority {
        if job.memory.front {
            return Priority::High;
        }
        let waited = now_ms.saturating_sub(job.submitted_at_ms);
        let steps = waited.checked_div(self.raise_after_ms).unwrap_or(0);
        (0..steps.min(2)).fold(job.priority, |p, _| p.raised())
    }
}
impl Order for TieredOrder {
    fn candidates(&self, jobs: &[Job], now_ms: u64) -> Vec<Candidate> {
        let mut out = Vec::new();
        for tier in Priority::ALL {
            for c in self
                .inner
                .candidates_among(jobs, now_ms, |j| self.effective(j, now_ms) == tier)
            {
                out.push(c);
            }
        }
        out
    }
}

/// A job pinned to one host runs only there.
pub struct PinnedHost;
impl Filter for PinnedHost {
    fn keep(&self, job: &Job, host: &HostView) -> Verdict {
        match &job.pin_host {
            Some(h) if *h != host.name => Verdict::reject("pinned_host", format!("pinned to {h}")),
            _ => Verdict::Pass,
        }
    }
}

/// A retried job prefers hosts where it has not been killed.
pub struct AvoidFailedHosts;
impl Score for AvoidFailedHosts {
    fn score(&self, job: &Job, host: &HostView) -> i64 {
        let failed_here = job
            .history
            .iter()
            .filter(|a| a.host.as_deref() == Some(host.name.as_str()))
            .count() as i64;
        -100 * failed_here
    }
}

/// At most `runners` jobs hold a runner on a host at once.
pub struct RunnerSlots;
impl Limit for RunnerSlots {
    fn allow(&self, _job: &Job, host: &HostView) -> Verdict {
        if host.active < host.runners {
            Verdict::Pass
        } else {
            Verdict::reject(
                "runner_slots",
                format!("{} of {} runners busy", host.active, host.runners),
            )
        }
    }
}

/// Jobs labelled `heavy` are limited separately (`heavy_runners`).
pub struct HeavySlots;
impl Limit for HeavySlots {
    fn allow(&self, job: &Job, host: &HostView) -> Verdict {
        match host.heavy_runners {
            Some(cap) if job.heavy() && host.active_heavy >= cap => Verdict::reject(
                "heavy_slots",
                format!("{} of {cap} heavy runners busy", host.active_heavy),
            ),
            _ => Verdict::Pass,
        }
    }
}

/// One job per lane: a lane is a single checkout on its host.
pub struct LaneBusy;
impl Limit for LaneBusy {
    fn allow(&self, job: &Job, host: &HostView) -> Verdict {
        match job.lane_key() {
            Some(lane) if host.active_lanes.contains(&lane) => {
                Verdict::reject("lane", format!("lane {lane} is running another job"))
            }
            _ => Verdict::Pass,
        }
    }
}

/// Live room on the host: reachable, load under the limit, enough available memory,
/// cgroup headroom and free disk for this job.
pub struct Room;
impl Limit for Room {
    fn allow(&self, job: &Job, host: &HostView) -> Verdict {
        let facts = match &host.facts {
            None => return Verdict::Pass,
            Some(Err(e)) => return Verdict::reject("room", format!("host unreachable: {e}")),
            Some(Ok(f)) => f,
        };
        let urgent = job.emergency || job.priority == Priority::High;
        let max_load = urgent
            .then_some(host.max_load_high)
            .flatten()
            .or(host.max_load)
            .unwrap_or(facts.cores as f64);
        if facts.load1 >= max_load {
            return Verdict::reject(
                "room",
                format!("1-min load {:.2} >= {max_load}", facts.load1),
            );
        }
        // A shared pool admits by its own measure of the same facts (`MemoryPool`).
        let need = host.memory_need(job);
        if host.pool.is_none() && facts.available_memory_bytes < need {
            return Verdict::reject(
                "room",
                format!(
                    "{} bytes available, job needs {need}",
                    facts.available_memory_bytes
                ),
            );
        }
        if let Some(room) = facts.cgroup_room_bytes {
            if room < need {
                return Verdict::reject(
                    "room",
                    format!("cgroup headroom {room} bytes, job needs {need}"),
                );
            }
        }
        if let Some(min) = host.min_free_disk {
            if facts.free_disk_bytes < min {
                return Verdict::reject(
                    "room",
                    format!("free disk {} < {min} bytes", facts.free_disk_bytes),
                );
            }
        }
        Verdict::Pass
    }
}

/// A job reserves its full memory cap while it runs.
pub struct MemoryReservation;
impl Limit for MemoryReservation {
    fn allow(&self, job: &Job, host: &HostView) -> Verdict {
        if host.pool.is_some() || job.max_memory_bytes <= host.free_memory {
            Verdict::Pass
        } else {
            Verdict::reject(
                "memory_reservation",
                format!(
                    "needs {} bytes, {} free to reserve",
                    job.max_memory_bytes, host.free_memory
                ),
            )
        }
    }
}

/// On a shared host a job starts when the pool has room for it: for a shared job its
/// expected peak, for a reserved job its whole reservation.
pub struct MemoryPool;
impl Limit for MemoryPool {
    fn allow(&self, job: &Job, host: &HostView) -> Verdict {
        match host.pool.as_ref().map(|p| p.admits(host.memory_need(job))) {
            Some(Err(reason)) => Verdict::reject("memory_pool", reason),
            _ => Verdict::Pass,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{JobState, Stats};

    fn job(seq: u64, mem: u64) -> Job {
        Job {
            id: format!("j{seq}"),
            sequence: seq,
            state: JobState::Queued,
            emergency: false,
            requested_timeout_ms: 1000,
            queue_limit_ms: 1000,
            max_memory_bytes: mem,
            submitted_at_ms: 0,
            started_at_ms: None,
            cancellation_requested: false,
            stats: Stats::default(),
            outcome: None,
            reservation_quarantined: false,
            priority: Default::default(),
            labels: Vec::new(),
            session: None,
            keep: false,
            attempt: 1,
            max_attempts: 1,
            history: Vec::new(),
            kind: None,
            repo: None,
            host: None,
            pin_host: None,
            check: None,
            helper_pid: None,
            helper_token: None,
            not_before_ms: None,
            memory: Default::default(),
        }
    }
    fn host(name: &str, active: usize, free_memory: u64) -> HostView {
        HostView {
            name: name.into(),
            ..HostView::local(active, free_memory, 1)
        }
    }
    struct Only(&'static str);
    impl Filter for Only {
        fn keep(&self, _: &Job, h: &HostView) -> Verdict {
            if h.name == self.0 {
                Verdict::Pass
            } else {
                Verdict::reject("only", format!("pinned to {}", self.0))
            }
        }
    }
    struct Prefer(&'static str);
    impl Score for Prefer {
        fn score(&self, _: &Job, h: &HostView) -> i64 {
            if h.name == self.0 {
                50
            } else {
                0
            }
        }
    }
    fn pipeline(filter: Vec<Box<dyn Filter>>, score: Vec<Box<dyn Score>>) -> Pipeline {
        Pipeline {
            admit: Vec::new(),
            filter,
            score,
            order: Box::new(BucketOrder { aging_ms: u64::MAX }),
            limit: vec![Box::new(RunnerSlots), Box::new(MemoryReservation)],
        }
    }

    fn pool(used: u64, growth: u64) -> crate::memory::Pool {
        crate::memory::Pool {
            size_bytes: 100,
            configured_bytes: 100,
            reserved_bytes: 0,
            used_bytes: Some(used),
            growth_bytes: growth,
            low_water: 0.75,
            high_water: 0.90,
            critical: 0.97,
            pressure: Default::default(),
            kill_requeue: true,
            max_pause_ms: 600_000,
            baseline_bytes: 0,
            paused: Vec::new(),
        }
    }

    #[test]
    fn a_reserved_host_reserves_and_a_shared_host_admits_by_its_pool() {
        let mut p = pipeline(Vec::new(), Vec::new());
        p.limit.push(Box::new(MemoryPool));
        // The job declares 50 and is expected to peak at 5.
        let mut jobs = [job(1, 50)];
        jobs[0].memory.expected_bytes = Some(5);
        let hosts = [
            host("reserved", 0, 40),
            HostView {
                pool: Some(pool(80, 0)),
                ..host("shared", 0, 0)
            },
        ];
        // 40 free to reserve is too little for 50; the pool has room for 80 + 5.
        assert_eq!(
            p.next(&jobs, &hosts, 0),
            Some(Placement { index: 0, host: 1 })
        );
        assert_eq!(hosts[1].memory_mode(&jobs[0]), MemoryMode::Shared);
        // The pool counts what running jobs are still expected to grow by.
        let ramping = HostView {
            pool: Some(pool(80, 6)),
            ..host("shared", 0, 0)
        };
        assert_eq!(p.next(&jobs, &[ramping], 0), None);
        // Asked to reserve, the job needs its whole 50 in the pool.
        jobs[0].memory.requested_mode = Some(MemoryMode::Reserved);
        assert_eq!(p.next(&jobs, &hosts, 0), None);
        let roomy = HostView {
            pool: Some(pool(40, 0)),
            ..host("shared", 0, 0)
        };
        assert_eq!(roomy.memory_mode(&jobs[0]), MemoryMode::Reserved);
        assert!(p.next(&jobs, &[roomy], 0).is_some());
        // A reserved host has no pool to share: a job that asks for one reserves there.
        jobs[0].memory.requested_mode = Some(MemoryMode::Shared);
        assert_eq!(hosts[0].memory_mode(&jobs[0]), MemoryMode::Reserved);
        assert_eq!(p.next(&jobs, &hosts[..1], 0), None);
        assert!(p.next(&jobs, &[host("reserved", 0, 50)], 0).is_some());
    }

    #[test]
    fn a_job_the_pool_killed_goes_before_urgent_and_older_work() {
        let order = TieredOrder {
            inner: BucketOrder { aging_ms: u64::MAX },
            raise_after_ms: u64::MAX,
        };
        let mut jobs = [job(1, 1), job(2, 1), job(3, 1)];
        jobs[0].emergency = true;
        jobs[1].priority = Priority::High;
        jobs[2].priority = Priority::Low;
        jobs[2].memory.front = true;
        let first = order.candidates(&jobs, 0)[0];
        assert_eq!((first.index, first.blocking), (2, true));
    }

    #[test]
    fn a_job_told_to_wait_is_passed_over_until_its_time() {
        let p = pipeline(Vec::new(), Vec::new());
        let mut jobs = [job(1, 10), job(2, 10)];
        jobs[0].not_before_ms = Some(5000);
        let hosts = [host("a", 0, 100)];
        assert_eq!(
            p.next(&jobs, &hosts, 4999),
            Some(Placement { index: 1, host: 0 })
        );
        assert_eq!(
            p.next(&jobs, &hosts, 5000),
            Some(Placement { index: 0, host: 0 })
        );
    }

    #[test]
    fn a_requeued_job_holds_only_hosts_it_could_ever_fit() {
        let mut p = pipeline(Vec::new(), Vec::new());
        p.limit.push(Box::new(MemoryPool));
        p.order = Box::new(TieredOrder {
            inner: BucketOrder { aging_ms: u64::MAX },
            raise_after_ms: u64::MAX,
        });
        let mut jobs = [job(1, 1), job(2, 1)];
        jobs[0].memory.front = true;
        jobs[0].memory.expected_bytes = Some(60);
        jobs[1].memory.expected_bytes = Some(5);
        let shared = |used| HostView {
            pool: Some(pool(used, 0)),
            ..host("shared", 0, 0)
        };
        // It fits the pool but not now: it holds the host against the job behind it.
        assert_eq!(p.next(&jobs, &[shared(50)], 0), None);
        // It can never fit (the high-water mark is 90): the job behind it starts.
        jobs[0].memory.expected_bytes = Some(91);
        assert_eq!(
            p.next(&jobs, &[shared(50)], 0),
            Some(Placement { index: 1, host: 0 })
        );
    }

    #[test]
    fn priority_tiers_then_fifo_and_aging_raises_low_work() {
        let order = TieredOrder {
            inner: BucketOrder { aging_ms: u64::MAX },
            raise_after_ms: 1000,
        };
        let mut jobs = [job(1, 1), job(2, 1), job(3, 1)];
        jobs[0].priority = Priority::Low;
        jobs[1].priority = Priority::Normal;
        jobs[2].priority = Priority::High;
        let first: Vec<usize> = order.candidates(&jobs, 0).iter().map(|c| c.index).collect();
        assert_eq!(first, [2, 1, 0]);
        // After 2s of waiting, the low job (submitted at 0) has been raised to high and is
        // older than the high job submitted later.
        jobs[2].submitted_at_ms = 2000;
        jobs[1].submitted_at_ms = 2000;
        jobs[0].sequence = 0;
        assert_eq!(order.effective(&jobs[0], 2000), Priority::High);
        assert_eq!(order.candidates(&jobs, 2000)[0].index, 0);
    }

    #[test]
    fn preferred_host_wins_and_spills_when_full() {
        let p = pipeline(Vec::new(), vec![Box::new(Prefer("b"))]);
        let jobs = [job(1, 10)];
        let free = [host("a", 0, 100), host("b", 0, 100)];
        assert_eq!(
            p.next(&jobs, &free, 0),
            Some(Placement { index: 0, host: 1 })
        );
        let b_full = [host("a", 0, 100), host("b", 1, 100)];
        assert_eq!(
            p.next(&jobs, &b_full, 0),
            Some(Placement { index: 0, host: 0 })
        );
    }

    #[test]
    fn a_filtered_host_is_never_used_even_when_it_has_room() {
        let p = pipeline(vec![Box::new(Only("b"))], Vec::new());
        let jobs = [job(1, 10)];
        assert_eq!(
            p.ranked_hosts(&jobs[0], &[host("a", 0, 100), host("b", 0, 100)]),
            [1]
        );
        assert_eq!(
            p.next(&jobs, &[host("a", 0, 100), host("b", 1, 100)], 0),
            None
        );
    }

    #[test]
    fn memory_limit_and_blocking_candidates() {
        let p = pipeline(Vec::new(), Vec::new());
        // The older head does not fit; a younger head in another bucket still may start.
        let mut jobs = [job(1, 500), job(2, 10)];
        jobs[1].queue_limit_ms = 5000;
        assert_eq!(
            p.next(&jobs, &[host("a", 0, 100)], 0),
            Some(Placement { index: 1, host: 0 })
        );
        // An emergency head that does not fit blocks everything behind it on its hosts.
        jobs[0].emergency = true;
        assert_eq!(p.next(&jobs, &[host("a", 0, 100)], 0), None);
    }
    struct OnLabelledHost;
    impl Filter for OnLabelledHost {
        fn keep(&self, job: &Job, h: &HostView) -> Verdict {
            if job.labels.contains(&h.name) {
                Verdict::Pass
            } else {
                Verdict::reject("label", "not this host")
            }
        }
    }
    #[test]
    fn a_job_behind_an_unplaceable_one_in_its_bucket_still_starts() {
        let p = pipeline(vec![Box::new(OnLabelledHost)], Vec::new());
        // Same bucket: the older job needs host a (full), the younger one host b.
        let mut jobs = [job(1, 10), job(2, 10)];
        jobs[0].labels = vec!["a".into()];
        jobs[1].labels = vec!["b".into()];
        let hosts = [host("a", 1, 100), host("b", 0, 100)];
        assert_eq!(
            p.next(&jobs, &hosts, 0),
            Some(Placement { index: 1, host: 1 })
        );
    }
    #[test]
    fn a_blocked_head_holds_only_its_own_hosts() {
        let p = pipeline(vec![Box::new(OnLabelledHost)], Vec::new());
        // A blocking head for host a that does not fit; a job for host b behind it.
        let mut jobs = [job(1, 500), job(2, 10), job(3, 10)];
        jobs[0].emergency = true;
        jobs[0].labels = vec!["a".into()];
        jobs[1].labels = vec!["a".into()];
        jobs[2].labels = vec!["b".into()];
        jobs[1].queue_limit_ms = 5000;
        jobs[2].queue_limit_ms = 9000;
        let hosts = [host("a", 0, 100), host("b", 0, 100)];
        assert_eq!(
            p.next(&jobs, &hosts, 0),
            Some(Placement { index: 2, host: 1 })
        );
        // Work for the held host still waits behind the head.
        jobs[2].state = JobState::Running;
        assert_eq!(p.next(&jobs, &hosts, 0), None);
    }
    #[test]
    fn urgent_jobs_use_the_high_load_limit() {
        let busy = HostView {
            facts: Some(Ok(crate::hosts::Facts {
                cores: 10,
                load1: 16.5,
                available_memory_bytes: 1 << 40,
                free_disk_bytes: 1 << 40,
                ..Default::default()
            })),
            max_load: Some(16.0),
            max_load_high: Some(24.0),
            ..host("busy", 0, 1 << 40)
        };
        let mut normal = job(1, 1);
        assert!(!Room.allow(&normal, &busy).passed());
        normal.priority = Priority::High;
        assert!(Room.allow(&normal, &busy).passed());
        let mut emergency = job(2, 1);
        emergency.emergency = true;
        assert!(Room.allow(&emergency, &busy).passed());
        // Without max_load_high, urgent jobs keep the ordinary limit.
        let plain = HostView {
            max_load_high: None,
            ..busy
        };
        assert!(!Room.allow(&normal, &plain).passed());
    }
}
