//! Scheduling as a pipeline of small stages: Admit → Filter → Score → Order → Limit.
//!
//! Each stage is a trait. The daemon composes built-in stages (from configuration) and runs
//! them through [`Pipeline`]. Policies never touch the store or the event loop: they see job
//! facts and host views and return verdicts, which also makes every decision explainable.

use crate::{config::Config, model::Job};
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
    /// Jobs currently holding a runner on this host.
    pub active: usize,
    /// Memory that can still be reserved on this host.
    pub free_memory: u64,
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
    /// jobq's single-host policy: FIFO timeout buckets, emergency first, aging,
    /// runner slots and memory reservations.
    pub fn local(cfg: &Config) -> Self {
        Self {
            admit: Vec::new(),
            filter: Vec::new(),
            score: Vec::new(),
            order: Box::new(BucketOrder {
                aging_ms: cfg.aging_ms,
            }),
            limit: vec![
                Box::new(RunnerSlots {
                    runners: cfg.runners,
                }),
                Box::new(MemoryReservation),
            ],
        }
    }

    pub fn admit(&self, job: &Job, hosts: &[HostView]) -> Verdict {
        self.admit
            .iter()
            .map(|a| a.admit(job, hosts))
            .find(|v| !v.passed())
            .unwrap_or(Verdict::Pass)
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

    /// The next job to start and where, or None when nothing may start now.
    pub fn next(&self, jobs: &[Job], hosts: &[HostView], now_ms: u64) -> Option<Placement> {
        for c in self.order.candidates(jobs, now_ms) {
            let job = &jobs[c.index];
            if let Some(host) = self
                .ranked_hosts(job, hosts)
                .into_iter()
                .find(|h| self.fits(job, &hosts[*h]))
            {
                return Some(Placement {
                    index: c.index,
                    host,
                });
            }
            if c.blocking {
                return None;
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

/// jobq's ordering. Only FIFO heads of each timeout bucket are eligible. The oldest head past
/// `aging_ms` goes alone and blocks; otherwise an emergency head goes first and blocks; otherwise
/// ordinary heads go shortest bucket first and never block each other.
pub struct BucketOrder {
    pub aging_ms: u64,
}
impl Order for BucketOrder {
    fn candidates(&self, jobs: &[Job], now_ms: u64) -> Vec<Candidate> {
        let mut heads: BTreeMap<(bool, u64), usize> = BTreeMap::new();
        for (i, j) in jobs.iter().enumerate().filter(|(_, j)| j.queued()) {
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
        let aged = heads
            .iter()
            .copied()
            .filter(|i| now_ms.saturating_sub(jobs[*i].submitted_at_ms) >= self.aging_ms)
            .min_by_key(|i| jobs[*i].sequence);
        if let Some(index) = aged {
            return vec![Candidate {
                index,
                blocking: true,
            }];
        }
        if let Some(index) = heads.iter().copied().find(|i| jobs[*i].emergency) {
            return vec![Candidate {
                index,
                blocking: true,
            }];
        }
        let mut ordinary = heads;
        ordinary.sort_by_key(|i| (jobs[*i].queue_limit_ms, jobs[*i].sequence));
        ordinary
            .into_iter()
            .map(|index| Candidate {
                index,
                blocking: false,
            })
            .collect()
    }
}

/// At most `runners` jobs hold a runner on a host at once.
pub struct RunnerSlots {
    pub runners: usize,
}
impl Limit for RunnerSlots {
    fn allow(&self, _job: &Job, host: &HostView) -> Verdict {
        if host.active < self.runners {
            Verdict::Pass
        } else {
            Verdict::reject(
                "runner_slots",
                format!("{} of {} runners busy", host.active, self.runners),
            )
        }
    }
}

/// A job reserves its full memory cap while it runs.
pub struct MemoryReservation;
impl Limit for MemoryReservation {
    fn allow(&self, job: &Job, host: &HostView) -> Verdict {
        if job.max_memory_bytes <= host.free_memory {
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
            helper_pid: None,
            helper_token: None,
        }
    }
    fn host(name: &str, active: usize, free_memory: u64) -> HostView {
        HostView {
            name: name.into(),
            active,
            free_memory,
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
            limit: vec![
                Box::new(RunnerSlots { runners: 1 }),
                Box::new(MemoryReservation),
            ],
        }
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
        // An emergency head that does not fit blocks everything behind it.
        jobs[0].emergency = true;
        assert_eq!(p.next(&jobs, &[host("a", 0, 100)], 0), None);
    }
}
