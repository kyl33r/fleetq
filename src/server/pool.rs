//! Shared memory pools: each shared host's pool as measured now, and the pause, resume
//! and kill-and-requeue decisions the daemon applies at every probe of that host.

use super::*;
use crate::{
    hosts::HostConfig,
    memory::{self, Action, Paused, Pool, PoolJob},
};

/// What the daemon remembers of a host's pool between probes.
#[derive(Default)]
pub(super) struct PoolTick {
    /// The probe the last decision was made on.
    probe: Option<u64>,
    /// Use measured at that probe.
    used: Option<u64>,
}

impl Server {
    fn on_host<'a>(&'a self, h: &'a HostConfig) -> impl Iterator<Item = &'a Job> {
        let first = self.cfg.hosts.first().map(|f| &f.name);
        self.jobs
            .iter()
            .filter(move |j| j.host.as_ref().or(first) == Some(&h.name))
    }
    /// A shared host's configured pool size; None while it depends on a probe not yet made.
    pub(super) fn pool_size(&self, h: &HostConfig) -> Option<u64> {
        let bytes = |s: &String| crate::config::bytes(s).unwrap_or(0);
        if let Some(size) = h.pool.as_ref().or(h.memory_cap.as_ref()) {
            return Some(bytes(size));
        }
        if h.is_local() && self.cfg.memory_cap_configured {
            return Some(self.cfg.memory_cap_bytes);
        }
        let facts = self.facts.get(&h.name).and_then(Result::ok);
        let (physical, os) = match (&facts, h.is_local()) {
            (Some(f), _) => (f.physical_memory_bytes, f.os.as_str()),
            (None, true) => (self.cfg.physical_memory_bytes, std::env::consts::OS),
            (None, false) => return None,
        };
        let headroom = h
            .headroom
            .as_ref()
            .map_or(if os == "macos" { 4 << 30 } else { 8 << 30 }, bytes);
        Some(physical.saturating_sub(headroom))
    }
    /// The pool of a host in shared mode, as measured at its latest probe.
    pub(super) fn pool(&self, h: &HostConfig) -> Option<Pool> {
        if !h.shared() {
            return None;
        }
        let configured = self.pool_size(h).unwrap_or(0);
        // A reserved job's whole reservation leaves the pool, so its own footprint is
        // not counted a second time as use.
        let (mut reserved, mut reserved_footprint, mut growth) = (0u64, 0u64, 0u64);
        for j in self.on_host(h).filter(|j| j.holds_reservation()) {
            if j.shares_pool() {
                let expected = j.memory.expected_bytes.unwrap_or(j.max_memory_bytes);
                growth += expected.saturating_sub(j.stats.footprint_bytes);
            } else {
                reserved += j.max_memory_bytes;
                reserved_footprint += j.stats.footprint_bytes;
            }
        }
        let facts = self.facts.get(&h.name).and_then(Result::ok);
        let mut paused: Vec<(u64, &String)> = self
            .on_host(h)
            .filter_map(|j| Some((j.memory.paused.as_ref()?.at_ms, &j.id)))
            .collect();
        paused.sort();
        let (low_water, high_water, critical) = h.marks();
        Some(Pool {
            size_bytes: configured.saturating_sub(reserved),
            configured_bytes: configured,
            reserved_bytes: reserved,
            used_bytes: facts
                .as_ref()
                .filter(|_| configured > 0)
                .map(|f| f.used_memory_bytes().saturating_sub(reserved_footprint)),
            growth_bytes: growth,
            low_water,
            high_water,
            critical,
            pressure: facts.map(|f| f.memory_pressure).unwrap_or_default(),
            kill_requeue: h.kill_requeue.unwrap_or(true),
            paused: paused.into_iter().map(|(_, id)| id.clone()).collect(),
        })
    }
    /// What a shared pool expects this job to reach: the largest recent peak of the same
    /// work, else its declared size, else the configured default.
    pub(super) fn expected_memory(&self, j: &Job) -> u64 {
        j.memory
            .key
            .as_deref()
            .and_then(|k| self.peaks.estimate(k))
            .or(j.memory.declared.then_some(j.max_memory_bytes))
            .unwrap_or(self.cfg.default_expected_bytes)
    }
    /// Add a finished run's peak to the history, and bring waiting jobs of the same work
    /// up to date.
    pub(super) fn record_peak(&mut self, key: Option<&str>, peak_bytes: u64) {
        let Some(key) = key else { return };
        self.peaks.record(key, peak_bytes);
        for i in 0..self.jobs.len() {
            if self.jobs[i].queued() && self.jobs[i].memory.key.as_deref() == Some(key) {
                self.jobs[i].memory.expected_bytes = Some(self.expected_memory(&self.jobs[i]));
            }
        }
    }
    /// The history of the stored jobs, oldest first, and every waiting job's estimate.
    pub(super) fn load_peaks(&mut self) {
        let mut finished: Vec<(u64, &str, u64)> = self
            .jobs
            .iter()
            .filter_map(|j| {
                let o = j.outcome.as_ref().filter(|o| ran_to_its_peak(o.state))?;
                Some((
                    o.finished_at_ms,
                    j.memory.key.as_deref()?,
                    o.stats.peak_sampled_footprint_bytes,
                ))
            })
            .collect();
        finished.sort();
        let mut peaks = memory::PeakHistory::default();
        for (_, key, peak) in finished {
            peaks.record(key, peak);
        }
        self.peaks = peaks;
        for i in 0..self.jobs.len() {
            if self.jobs[i].queued() {
                // The peak a pool-killed job reached was stored with it.
                let reached = self.jobs[i].memory.expected_bytes.unwrap_or(0);
                let known = if self.jobs[i].memory.front {
                    reached
                } else {
                    0
                };
                self.jobs[i].memory.expected_bytes =
                    Some(self.expected_memory(&self.jobs[i]).max(known));
            }
        }
    }
    /// Hosts whose pool needs the fast probe: shared, with work running or waiting.
    pub(super) fn watch_pools(&self) {
        let waiting = self.jobs.iter().any(|j| j.queued());
        self.facts.set_watched(
            self.cfg
                .hosts
                .iter()
                .filter(|h| h.shared() && (waiting || self.on_host(h).any(|j| j.active())))
                .map(|h| h.name.clone())
                .collect(),
        );
    }
    /// One decision per shared host per new probe of it: pause at the high-water mark,
    /// resume at the low-water mark, kill and requeue at the critical mark.
    pub(super) fn pool_tick(&mut self) -> Result<()> {
        // A host switched to reserved (or removed) by a reload has no pool to hold jobs.
        let stranded: Vec<usize> = (0..self.jobs.len())
            .filter(|&i| {
                let j = &self.jobs[i];
                j.memory.paused.is_some()
                    && !self
                        .cfg
                        .hosts
                        .iter()
                        .any(|h| h.shared() && self.on_host(h).any(|o| o.id == j.id))
            })
            .collect();
        for i in stranded {
            self.resume_job(i)?;
        }
        for h in self.cfg.hosts.clone() {
            let Some(pool) = self.pool(&h) else { continue };
            let probe = self.facts.probe_number(&h.name);
            let tick = self.pool_ticks.entry(h.name.clone()).or_default();
            if probe.is_none() || tick.probe == probe {
                continue;
            }
            let previous = std::mem::replace(
                tick,
                PoolTick {
                    probe,
                    used: pool.used_bytes,
                },
            );
            let jobs: Vec<PoolJob> = self
                .on_host(&h)
                .filter(|j| j.active() && j.shares_pool())
                .filter(|j| !j.cancellation_requested && !j.memory.pool_kill)
                .map(|j| PoolJob {
                    id: j.id.clone(),
                    priority: j.priority,
                    started_at_ms: j.started_at_ms.unwrap_or(u64::MAX),
                    emergency: j.emergency,
                    paused_at_ms: j.memory.paused.as_ref().map(|p| p.at_ms),
                    restartable: j.restartable(),
                })
                .collect();
            match memory::decide(&pool, &jobs, previous.used) {
                Some(Action::Pause(id)) => {
                    let i = self.index(&id)?;
                    self.pause_job(i, pool.describe())?;
                }
                Some(Action::Resume(id)) => {
                    let i = self.index(&id)?;
                    self.resume_job(i)?;
                }
                Some(Action::Kill(id)) => {
                    let i = self.index(&id)?;
                    eprintln!(
                        "job {id}: {} on {}; killed, goes back to the head of the queue",
                        pool.describe(),
                        h.name
                    );
                    self.jobs[i].memory.pool_kill = true;
                    self.control(&id, b"K");
                }
                None => {}
            }
        }
        Ok(())
    }
    /// One byte to a job's supervisor. A supervisor that is gone needs none.
    fn control(&mut self, id: &str, byte: &[u8]) {
        if let Some(r) = self.runners.get_mut(id) {
            let _ = r.control.write_all(byte);
        }
    }
    fn pause_job(&mut self, i: usize, reason: String) -> Result<()> {
        let mut j = self.jobs[i].clone();
        eprintln!("job {}: paused ({reason})", j.id);
        j.memory.paused = Some(Paused {
            at_ms: self.now(),
            reason,
        });
        self.store.save(&j)?;
        self.control(&j.id, b"P");
        self.jobs[i] = j;
        Ok(())
    }
    fn resume_job(&mut self, i: usize) -> Result<()> {
        let mut j = self.jobs[i].clone();
        eprintln!("job {}: resumed", j.id);
        j.memory.paused = None;
        self.store.save(&j)?;
        self.control(&j.id, b"R");
        self.jobs[i] = j;
        Ok(())
    }
    /// Put a job the pool killed back in the queue, first: the same attempt and priority,
    /// with the peak it reached in the history so it starts only where that fits.
    pub(super) fn requeue_front(&mut self, i: usize, outcome: &Outcome) -> Result<()> {
        let mut j = self.jobs[i].clone();
        let peak = outcome
            .stats
            .peak_sampled_footprint_bytes
            .max(j.stats.peak_sampled_footprint_bytes);
        self.clear_launch_files(&j.id);
        j.host = None;
        j.state = JobState::Queued;
        j.started_at_ms = None;
        j.stats = Stats::default();
        j.outcome = None;
        j.helper_pid = None;
        j.helper_token = None;
        j.memory.mode = None;
        j.memory.paused = None;
        j.memory.pool_kill = false;
        j.memory.front = true;
        j.memory.pool_requeues += 1;
        let key = j.memory.key.clone();
        self.jobs[i] = j;
        self.record_peak(key.as_deref(), peak);
        // A job without history still waits for room for what it reached.
        let j = &mut self.jobs[i];
        j.memory.expected_bytes = Some(j.memory.expected_bytes.unwrap_or(0).max(peak));
        self.store.save(&self.jobs[i])
    }
}

/// States whose sampled peak says what the work needs. A cancelled or interrupted run
/// stopped somewhere on the way up.
pub(super) fn ran_to_its_peak(state: JobState) -> bool {
    matches!(
        state,
        JobState::Succeeded
            | JobState::Failed
            | JobState::TimedOut
            | JobState::MemoryExceeded
            | JobState::Stalled
            | JobState::OomKilled
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{
        config::FileConfig,
        hosts::Facts,
        memory::{MemoryMode, Pressure},
    };

    const G: u64 = 1 << 30;

    /// A daemon with one shared host, `box`, whose pool is 100 GiB.
    fn server(dir: &Path) -> Server {
        let raw: FileConfig = toml::from_str(
            "[[hosts]]\nname = \"box\"\nmemory_mode = \"shared\"\npool = \"100GiB\"\nmax_load = 1000\n",
        )
        .unwrap();
        let cfg = Config::resolve(raw, 8, 128 * G).unwrap();
        Server {
            pipeline: std::rc::Rc::new(Pipeline::with_rules(&cfg)),
            cfg,
            config_path: None,
            state: dir.to_path_buf(),
            store: Box::new(Store::open(&dir.join("jobs.sqlite")).unwrap()),
            jobs: vec![],
            runners: HashMap::new(),
            maintenance: MaintenanceMode::Running,
            scheduling: json!({}),
            power: Default::default(),
            sessions: HashMap::new(),
            facts: Default::default(),
            peaks: Default::default(),
            pool_ticks: HashMap::new(),
            prober_started: false,
        }
    }
    /// One probe of `box` that finds `used` bytes of its 128 GiB in use.
    fn probe(s: &Server, used: u64, pressure: Pressure) {
        s.facts.set(
            "box",
            Ok(Facts {
                os: "linux".into(),
                cores: 8,
                physical_memory_bytes: 128 * G,
                available_memory_bytes: 128 * G - used,
                free_disk_bytes: 1 << 40,
                memory_pressure: pressure,
                ..Default::default()
            }),
        );
    }
    /// A queued job that declared `memory` bytes.
    fn queue(s: &mut Server, id: &str, memory: u64) -> usize {
        let mut j: Job = serde_json::from_value(json!({
            "id": id, "sequence": s.jobs.len() as u64 + 1, "state": "queued",
            "emergency": false, "requested_timeout_ms": 1000, "queue_limit_ms": 1000,
            "max_memory_bytes": memory, "submitted_at_ms": 0, "started_at_ms": null,
            "cancellation_requested": false, "stats": Stats::default(), "outcome": null,
        }))
        .unwrap();
        j.memory.declared = true;
        j.memory.expected_bytes = Some(s.expected_memory(&j));
        s.jobs.push(j);
        s.jobs.len() - 1
    }
    /// Start the next job the pipeline would start, as dispatch does, without a supervisor.
    fn start_next(s: &mut Server) -> Option<String> {
        let hosts = s.host_views();
        let placement = s.pipeline().next(&s.jobs, &hosts, 0)?;
        s.place(placement.index, &hosts[placement.host]).unwrap();
        let j = &mut s.jobs[placement.index];
        j.state = JobState::Running;
        j.started_at_ms = Some(j.sequence);
        Some(j.id.clone())
    }
    fn paused(s: &Server) -> Vec<&str> {
        s.jobs
            .iter()
            .filter(|j| j.memory.paused.is_some())
            .map(|j| j.id.as_str())
            .collect()
    }

    #[test]
    fn two_ramping_jobs_cannot_overshoot_the_pool() {
        let tmp = tempfile::tempdir().unwrap();
        let mut s = server(tmp.path());
        probe(&s, 20 * G, Pressure::Normal);
        for id in ["a", "b", "c"] {
            queue(&mut s, id, 30 * G);
        }
        // Neither started job has grown yet: measured use still says 20 GiB.
        assert_eq!(start_next(&mut s).as_deref(), Some("a"));
        assert_eq!(start_next(&mut s).as_deref(), Some("b"));
        assert_eq!(s.pool(&s.cfg.hosts[0]).unwrap().growth_bytes, 60 * G);
        assert_eq!(start_next(&mut s), None);
        // As `a` reaches its peak, what it grew by moves from growth to measured use.
        s.jobs[0].stats.footprint_bytes = 30 * G;
        probe(&s, 50 * G, Pressure::Normal);
        assert_eq!(s.pool(&s.cfg.hosts[0]).unwrap().growth_bytes, 30 * G);
        assert_eq!(start_next(&mut s), None);
        // `a` and `b` done: the third fits.
        s.jobs[0].state = JobState::Succeeded;
        s.jobs[1].state = JobState::Succeeded;
        probe(&s, 20 * G, Pressure::Normal);
        assert_eq!(start_next(&mut s).as_deref(), Some("c"));
    }

    #[test]
    fn a_job_without_history_or_declared_memory_is_expected_at_the_default() {
        let tmp = tempfile::tempdir().unwrap();
        let mut s = server(tmp.path());
        let i = queue(&mut s, "a", 4 * G);
        assert_eq!(s.expected_memory(&s.jobs[i]), 4 * G);
        s.jobs[i].memory.declared = false;
        assert_eq!(s.expected_memory(&s.jobs[i]), G);
        // History of the same work beats both.
        s.jobs[i].memory.key = Some("k".into());
        s.record_peak(Some("k"), 7 * G);
        assert_eq!(s.jobs[i].memory.expected_bytes, Some(7 * G));
    }

    #[test]
    fn high_water_pauses_the_newest_job_and_low_water_resumes_it_before_queued_work() {
        let tmp = tempfile::tempdir().unwrap();
        let mut s = server(tmp.path());
        probe(&s, 10 * G, Pressure::Normal);
        queue(&mut s, "old", G);
        queue(&mut s, "new", G);
        start_next(&mut s);
        start_next(&mut s);
        s.pool_tick().unwrap();
        assert!(paused(&s).is_empty());

        probe(&s, 95 * G, Pressure::Normal);
        s.pool_tick().unwrap();
        assert_eq!(paused(&s), ["new"]);
        let reason = &s.jobs[1].memory.paused.as_ref().unwrap().reason;
        assert_eq!(reason, "pool at 95% of 100.0 GiB");
        let line = s.snapshot("new").unwrap()["summary"]
            .as_str()
            .unwrap()
            .to_string();
        assert!(
            line.starts_with("run paused (pool at 95% of 100.0 GiB, since "),
            "{line}"
        );

        // Between the marks the pool has room for a small job, but the paused one is first.
        queue(&mut s, "waiting", G);
        probe(&s, 80 * G, Pressure::Normal);
        s.pool_tick().unwrap();
        assert_eq!(paused(&s), ["new"]);
        assert_eq!(start_next(&mut s), None);
        let why = s
            .handle(Request::Explain {
                id: "waiting".into(),
            })
            .unwrap();
        let limit = why["hosts"][0]["limits"][0]["reason"].as_str().unwrap();
        assert!(limit.contains("1 paused job(s) resume before"), "{limit}");
        assert_eq!(why["hosts"][0]["pool"]["used_bytes"], 80 * G);

        probe(&s, 70 * G, Pressure::Normal);
        s.pool_tick().unwrap();
        assert!(paused(&s).is_empty());
        assert_eq!(start_next(&mut s).as_deref(), Some("waiting"));
    }

    #[test]
    fn host_pressure_pauses_even_with_memory_showing_free() {
        let tmp = tempfile::tempdir().unwrap();
        let mut s = server(tmp.path());
        probe(&s, 10 * G, Pressure::Normal);
        queue(&mut s, "a", G);
        start_next(&mut s);
        probe(&s, 10 * G, Pressure::Warn);
        s.pool_tick().unwrap();
        assert_eq!(paused(&s), ["a"]);
        assert_eq!(
            s.jobs[0].memory.paused.as_ref().unwrap().reason,
            "host memory pressure warn"
        );
    }

    #[test]
    fn a_reserved_job_on_a_shared_host_keeps_its_reservation_and_is_never_paused() {
        let tmp = tempfile::tempdir().unwrap();
        let mut s = server(tmp.path());
        probe(&s, 10 * G, Pressure::Normal);
        let r = queue(&mut s, "reserved", 40 * G);
        s.jobs[r].memory.requested_mode = Some(MemoryMode::Reserved);
        // History says 1 GiB, but a reserved job needs its whole reservation to start.
        s.jobs[r].memory.expected_bytes = Some(G);
        let need = s.host_views()[0].memory_need(&s.jobs[r]);
        assert_eq!(need, 40 * G);
        start_next(&mut s);
        assert_eq!(s.jobs[r].memory.mode, Some(MemoryMode::Reserved));
        s.jobs[r].stats.footprint_bytes = 30 * G;
        probe(&s, 40 * G, Pressure::Normal);
        let pool = s.pool(&s.cfg.hosts[0]).unwrap();
        // The reservation leaves the pool; the job's own 30 GiB is not use of the rest.
        assert_eq!(
            (pool.size_bytes, pool.reserved_bytes, pool.used_bytes),
            (60 * G, 40 * G, Some(10 * G))
        );
        // A 50 GiB reservation would fit the whole pool, but not the 60 GiB left of it:
        // 10 + 50 is over the high-water mark of 54.
        let second = queue(&mut s, "reserved-2", 50 * G);
        s.jobs[second].memory.requested_mode = Some(MemoryMode::Reserved);
        assert_eq!(start_next(&mut s), None);
        s.jobs[second].state = JobState::Cancelled;

        queue(&mut s, "shared", G);
        start_next(&mut s);
        // The rest of the host fills the smaller pool: only the shared job is paused.
        for _ in 0..3 {
            probe(&s, 125 * G, Pressure::Normal);
            s.pool_tick().unwrap();
        }
        assert_eq!(paused(&s), ["shared"]);
        assert!(!s.jobs[r].memory.pool_kill);
    }

    #[test]
    fn a_reload_to_reserved_resumes_paused_jobs_and_running_jobs_keep_their_mode() {
        let tmp = tempfile::tempdir().unwrap();
        let mut s = server(tmp.path());
        probe(&s, 10 * G, Pressure::Normal);
        queue(&mut s, "a", G);
        queue(&mut s, "b", G);
        start_next(&mut s);
        start_next(&mut s);
        probe(&s, 95 * G, Pressure::Normal);
        s.pool_tick().unwrap();
        assert_eq!(paused(&s), ["b"]);

        // What a reload does when the host's mode changes.
        s.cfg.hosts[0].memory_mode = Some(MemoryMode::Reserved);
        s.cfg.hosts[0].memory_cap = Some("100GiB".into());
        s.pool_tick().unwrap();
        assert!(paused(&s).is_empty());
        assert_eq!(s.jobs[1].memory.mode, Some(MemoryMode::Shared));
        // The host is at 95 GiB, and reserved mode pauses nothing.
        probe(&s, 96 * G, Pressure::Normal);
        s.pool_tick().unwrap();
        assert!(paused(&s).is_empty());
        // A job started now reserves, next to the reservations of the running two.
        let c = queue(&mut s, "c", 2 * G);
        probe(&s, 10 * G, Pressure::Normal);
        assert_eq!(s.host_views()[0].free_memory, 98 * G);
        start_next(&mut s);
        assert_eq!(s.jobs[c].memory.mode, Some(MemoryMode::Reserved));
    }

    #[test]
    fn critical_kills_the_newest_restartable_job_and_only_pauses_a_push_job() {
        let tmp = tempfile::tempdir().unwrap();
        let mut s = server(tmp.path());
        probe(&s, 10 * G, Pressure::Normal);
        let push = queue(&mut s, "push", G);
        s.jobs[push].labels = vec!["push".into()];
        let victim = queue(&mut s, "victim", G);
        start_next(&mut s);
        start_next(&mut s);
        // Pausing comes first, and a pause frees nothing: use stays at 98 GiB.
        probe(&s, 98 * G, Pressure::Normal);
        s.pool_tick().unwrap();
        assert_eq!(paused(&s), ["victim"]);
        // One decision per probe: the pause gets until the next probe to show.
        s.pool_tick().unwrap();
        assert!(!s.jobs[victim].memory.pool_kill);
        probe(&s, 98 * G, Pressure::Normal);
        s.pool_tick().unwrap();
        assert!(s.jobs[victim].memory.pool_kill);
        assert!(!s.jobs[push].memory.pool_kill);

        // The supervisor reports the kill; the job reached 6 GiB.
        let mut outcome = Outcome::interrupted("stopped by the host's memory pool");
        outcome.stats.peak_sampled_footprint_bytes = 6 * G;
        s.requeue_front(victim, &outcome).unwrap();
        let j = &s.jobs[victim];
        assert_eq!(
            (j.state, j.attempt, j.history.len()),
            (JobState::Queued, 1, 0)
        );
        assert_eq!((j.memory.pool_requeues, j.memory.front), (1, true));
        assert_eq!(j.memory.paused, None);
        assert_eq!(j.memory.expected_bytes, Some(6 * G));

        // Still critical: the push job is paused and never killed.
        for _ in 0..3 {
            probe(&s, 98 * G, Pressure::Normal);
            s.pool_tick().unwrap();
        }
        assert_eq!(paused(&s), ["push"]);
        assert!(!s.jobs[push].memory.pool_kill);

        // Memory is back. An older, high-priority job waits too, but the paused job
        // resumes first and the killed job starts before any other queued job.
        let urgent = queue(&mut s, "urgent", G);
        s.jobs[urgent].priority = Priority::High;
        s.jobs[urgent].sequence = 0;
        probe(&s, 10 * G, Pressure::Normal);
        assert_eq!(start_next(&mut s), None);
        s.pool_tick().unwrap();
        assert!(paused(&s).is_empty());
        assert_eq!(start_next(&mut s).as_deref(), Some("victim"));
        assert!(!s.jobs[victim].memory.front);
        assert_eq!(start_next(&mut s).as_deref(), Some("urgent"));
    }

    #[test]
    fn kill_requeue_off_only_pauses_at_critical() {
        let tmp = tempfile::tempdir().unwrap();
        let mut s = server(tmp.path());
        s.cfg.hosts[0].kill_requeue = Some(false);
        probe(&s, 10 * G, Pressure::Normal);
        queue(&mut s, "a", G);
        queue(&mut s, "b", G);
        start_next(&mut s);
        start_next(&mut s);
        for _ in 0..3 {
            probe(&s, 98 * G, Pressure::Normal);
            s.pool_tick().unwrap();
        }
        assert_eq!(paused(&s), ["b"]);
        assert!(s.jobs.iter().all(|j| !j.memory.pool_kill));
    }

    #[test]
    fn a_pool_without_a_size_comes_from_physical_memory_less_headroom() {
        let tmp = tempfile::tempdir().unwrap();
        let mut s = server(tmp.path());
        s.cfg.hosts[0].pool = None;
        s.cfg.hosts[0].ssh = Some("box".into());
        assert_eq!(s.pool_size(&s.cfg.hosts[0]), None);
        probe(&s, 10 * G, Pressure::Normal);
        assert_eq!(s.pool_size(&s.cfg.hosts[0]), Some(120 * G));
        s.cfg.hosts[0].headroom = Some("28GiB".into());
        assert_eq!(s.pool_size(&s.cfg.hosts[0]), Some(100 * G));
        s.cfg.hosts[0].memory_cap = Some("30GiB".into());
        assert_eq!(s.pool_size(&s.cfg.hosts[0]), Some(30 * G));
    }
}
