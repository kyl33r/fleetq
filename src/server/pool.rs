//! Shared memory pools: each shared host's pool as measured now, and the pause, resume
//! and kill-and-requeue decisions the daemon applies at every probe of that host.

use super::*;
use crate::{
    hosts::HostConfig,
    memory::{self, Action, PauseRequest, Paused, Pool, PoolJob},
};

/// What the daemon remembers of a host's pool between probes.
#[derive(Default)]
pub(super) struct PoolTick {
    /// The probe the last decision was made on.
    probe: Option<u64>,
    /// Use measured at that probe.
    used: Option<u64>,
    /// A job the pool killed was still being reaped at that probe.
    killing: bool,
    /// What the rest of the host used at the latest probes.
    baselines: std::collections::VecDeque<u64>,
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
    /// The pool of a host in shared mode, as measured at its latest probe. A probe too
    /// old to trust leaves the pool unmeasured, and an unmeasured pool admits nothing.
    pub(super) fn pool(&self, h: &HostConfig) -> Option<Pool> {
        if !h.shared() {
            return None;
        }
        let configured = self.pool_size(h).unwrap_or(0);
        // Measured use already holds what every job uses now. Growth is what is still
        // to come: a shared job up to its expected peak, a reserved job up to its whole
        // reservation.
        let (mut reserved, mut growth) = (0u64, 0u64);
        for j in self.on_host(h).filter(|j| j.holds_reservation()) {
            let ceiling = if j.shares_pool() {
                j.memory.expected_bytes.unwrap_or(j.max_memory_bytes)
            } else {
                reserved = reserved.saturating_add(j.max_memory_bytes);
                j.max_memory_bytes
            };
            growth = growth.saturating_add(ceiling.saturating_sub(j.stats.footprint_bytes));
        }
        let facts = self.facts.fresh(&h.name).and_then(Result::ok);
        let earlier = self.pool_ticks.get(&h.name).map(|t| &t.baselines);
        let baseline = self
            .baseline_sample(h)
            .into_iter()
            .chain(earlier.into_iter().flatten().copied())
            .min()
            .unwrap_or(0);
        let mut paused: Vec<(u64, &String)> = self
            .on_host(h)
            .filter_map(|j| Some((j.memory.paused.as_ref()?.at_ms, &j.id)))
            .collect();
        paused.sort();
        let (low_water, high_water, critical) = h.marks();
        Some(Pool {
            size_bytes: configured,
            configured_bytes: configured,
            reserved_bytes: reserved,
            used_bytes: facts
                .as_ref()
                .filter(|_| configured > 0)
                .map(|f| f.used_memory_bytes()),
            growth_bytes: growth,
            baseline_bytes: baseline,
            low_water,
            high_water,
            critical,
            pressure: facts.map(|f| f.memory_pressure).unwrap_or_default(),
            kill_requeue: h.kill_requeue.unwrap_or(true),
            max_pause_ms: h.max_pause_ms(),
            paused: paused.into_iter().map(|(_, id)| id.clone()).collect(),
        })
    }
    /// What the host uses now apart from fleetq's jobs: measured use less the footprint
    /// of every job running there. None while the host is unmeasured.
    fn baseline_sample(&self, h: &HostConfig) -> Option<u64> {
        let facts = self.facts.fresh(&h.name).and_then(Result::ok)?;
        let jobs = self
            .on_host(h)
            .filter(|j| j.active())
            .fold(0u64, |sum, j| sum.saturating_add(j.stats.footprint_bytes));
        Some(facts.used_memory_bytes().saturating_sub(jobs))
    }
    /// The shared jobs of a host as the policy sees them.
    fn pool_jobs(&self, h: &HostConfig) -> Vec<PoolJob> {
        self.on_host(h)
            .filter(|j| j.active() && j.shares_pool() && !j.cancellation_requested)
            .filter(|j| !j.memory.pool_kill)
            .map(|j| PoolJob {
                id: j.id.clone(),
                priority: j.priority,
                started_at_ms: j.started_at_ms.unwrap_or(u64::MAX),
                emergency: j.emergency,
                paused_at_ms: j.memory.paused.as_ref().map(|p| p.at_ms),
                pausable: !j.memory.unpausable && j.memory.pause_request.is_none(),
                resumed_at_ms: j.memory.resumed_at_ms,
                released_at_ms: j.memory.released_at_ms,
                restartable: j.restartable(),
            })
            .collect()
    }
    /// What a shared pool expects this job to reach: the largest recent peak of the same
    /// work and its declared size, whichever is larger; else the configured default.
    pub(super) fn expected_memory(&self, j: &Job) -> u64 {
        let history = j.memory.key.as_deref().and_then(|k| self.peaks.estimate(k));
        let declared = j.memory.declared.then_some(j.max_memory_bytes);
        history
            .max(declared)
            .unwrap_or(self.cfg.default_expected_bytes)
    }
    /// What running and quarantined jobs hold against the reservation budgets: every
    /// job but those sharing a pool on a host that still has one.
    pub(super) fn reserved_total(&self) -> u64 {
        let pooled: Vec<&String> = self
            .cfg
            .hosts
            .iter()
            .filter(|h| h.shared())
            .flat_map(|h| self.on_host(h))
            .filter(|j| j.shares_pool())
            .map(|j| &j.id)
            .collect();
        self.jobs
            .iter()
            .filter(|j| j.holds_reservation() && !pooled.contains(&&j.id))
            .fold(0, |sum, j| sum.saturating_add(j.reservation_bytes()))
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
                (j.memory.paused.is_some() || j.memory.pause_request.is_some())
                    && !self
                        .cfg
                        .hosts
                        .iter()
                        .any(|h| h.shared() && self.on_host(h).any(|o| o.id == j.id))
            })
            .collect();
        for i in stranded {
            self.resume_job(i, false)?;
        }
        let now = self.now();
        // A front job holds its hosts against other work, so it is front for a time only.
        for i in 0..self.jobs.len() {
            let j = &self.jobs[i];
            if j.queued() && j.memory.front && j.memory.front_until_ms.is_some_and(|t| now >= t) {
                eprintln!(
                    "job {}: still waiting for memory; it goes back to its place in the queue",
                    j.id
                );
                let mut j = j.clone();
                j.memory.front = false;
                j.memory.front_until_ms = None;
                self.store.save(&j)?;
                self.jobs[i] = j;
            }
        }
        for h in self.cfg.hosts.clone() {
            if !h.shared() {
                continue;
            }
            // These two go by the clock alone: a host whose probes fail or stall must
            // not keep a job stopped, or a pause request open, for good.
            self.expire_pause_requests(&h, now)?;
            let jobs = self.pool_jobs(&h);
            if let Some(held) = memory::overdue(&jobs, h.max_pause_ms(), now) {
                eprintln!("job {}: paused for max_pause on {}", held.id, h.name);
                let i = self.index(&held.id)?;
                self.resume_job(i, true)?;
                continue;
            }
            let Some(pool) = self.pool(&h) else { continue };
            let probe = self.facts.probe_number(&h.name);
            let killing = self.on_host(&h).any(|j| j.memory.pool_kill);
            let sample = self.baseline_sample(&h);
            let tick = self.pool_ticks.entry(h.name.clone()).or_default();
            if probe.is_none() || tick.probe == probe {
                continue;
            }
            let previous = (tick.used, tick.killing);
            tick.probe = probe;
            tick.used = pool.used_bytes;
            tick.killing = killing;
            tick.baselines.extend(sample);
            while tick.baselines.len() > memory::BASELINE_PROBES {
                tick.baselines.pop_front();
            }
            let tick = memory::Tick {
                previous_used: previous.0,
                now_ms: now,
                may_kill: !killing && !previous.1,
            };
            let Some(action) = memory::decide(&pool, &jobs, tick) else {
                continue;
            };
            // One unconfirmed pause at a time: the next waits for the answer, or for the
            // request to be given up.
            let asked = self.on_host(&h).any(|j| j.memory.pause_request.is_some());
            match action {
                Action::Pause(_) if asked => {}
                Action::Pause(id) => {
                    let i = self.index(&id)?;
                    let seq = (self.jobs[i].memory.pause_seq + 1) % 10;
                    self.jobs[i].memory.pause_seq = seq;
                    self.jobs[i].memory.pause_request = Some(PauseRequest {
                        reason: pool.describe(),
                        asked_at_ms: now,
                        seq,
                    });
                    self.control(&id, &[b'P', b'0' + seq]);
                }
                Action::Resume(id) => {
                    let i = self.index(&id)?;
                    self.resume_job(i, false)?;
                }
                Action::Release(id) => {
                    let i = self.index(&id)?;
                    eprintln!(
                        "job {id}: every shared job on {} is paused; {}",
                        h.name,
                        pool.figures()
                    );
                    self.resume_job(i, true)?;
                }
                Action::Kill(id) => {
                    let i = self.index(&id)?;
                    eprintln!(
                        "job {id}: {} on {}; killed, goes back to the head of the queue",
                        pool.describe(),
                        h.name
                    );
                    self.jobs[i].memory.pool_kill = true;
                    self.control(&id, b"K");
                }
            }
        }
        Ok(())
    }
    /// A pause the supervisor has not confirmed within `PAUSE_ACK_MS` is withdrawn, and
    /// the pool stops trying to pause that run: an older fleetq on the host ignores the
    /// request, and a job taken for paused would keep growing.
    fn expire_pause_requests(&mut self, h: &HostConfig, now: u64) -> Result<()> {
        let unanswered: Vec<String> = self
            .on_host(h)
            .filter(|j| {
                j.memory
                    .pause_request
                    .as_ref()
                    .is_some_and(|r| now.saturating_sub(r.asked_at_ms) >= memory::PAUSE_ACK_MS)
            })
            .map(|j| j.id.clone())
            .collect();
        for id in unanswered {
            eprintln!(
                "job {id}: its supervisor on {} did not confirm a pause; the pool will not pause this run (is fleetq on the host older than the daemon?)",
                h.name
            );
            let i = self.index(&id)?;
            let mut j = self.jobs[i].clone();
            j.memory.pause_request = None;
            j.memory.unpausable = true;
            self.store.save(&j)?;
            self.control(&id, b"R");
            self.jobs[i] = j;
        }
        Ok(())
    }
    /// The supervisor confirmed that the job's tree is stopped for request `seq`, or
    /// runs again.
    pub(super) fn pause_confirmed(
        &mut self,
        i: usize,
        paused: bool,
        seq: Option<u8>,
    ) -> Result<()> {
        let mut j = self.jobs[i].clone();
        match (paused, j.memory.pause_request.clone()) {
            (true, Some(request)) if seq == Some(request.seq) => {
                eprintln!("job {}: paused ({})", j.id, request.reason);
                j.memory.pause_request = None;
                j.memory.paused = Some(Paused {
                    at_ms: self.now(),
                    reason: request.reason,
                });
                self.store.save(&j)?;
                self.jobs[i] = j;
            }
            // Confirmed after the pool withdrew the request: make sure it runs.
            (true, None) if j.memory.paused.is_none() => self.control(&j.id, b"R"),
            _ => {}
        }
        Ok(())
    }
    /// One byte to a job's supervisor. A supervisor that is gone needs none.
    fn control(&mut self, id: &str, byte: &[u8]) {
        if let Some(r) = self.runners.get_mut(id) {
            let _ = r.control.write_all(byte);
        }
    }
    /// Let a job run again. `released`: because it was paused for `max_pause`.
    fn resume_job(&mut self, i: usize, released: bool) -> Result<()> {
        let mut j = self.jobs[i].clone();
        eprintln!("job {}: resumed", j.id);
        let now = self.now();
        j.memory.paused = None;
        j.memory.pause_request = None;
        j.memory.resumed_at_ms = Some(now);
        if released {
            j.memory.released_at_ms = Some(now);
        }
        self.store.save(&j)?;
        self.control(&j.id, b"R");
        self.jobs[i] = j;
        Ok(())
    }
    /// A job the pool killed goes back in the queue, first, unless that cannot end well.
    /// Some: the reason it fails instead. It fails after `MAX_POOL_REQUEUES` requeues,
    /// and when no pool it may run in could ever hold the peak it reached.
    pub(super) fn requeue_or_fail(
        &mut self,
        i: usize,
        outcome: &Outcome,
    ) -> Result<Option<String>> {
        let j = &self.jobs[i];
        let peak = outcome
            .stats
            .peak_sampled_footprint_bytes
            .max(j.stats.peak_sampled_footprint_bytes);
        let gib = peak as f64 / (1u64 << 30) as f64;
        let hint =
            "resubmit with --max-memory and --memory-mode reserved, or on a host with more memory";
        if j.memory.pool_requeues >= memory::MAX_POOL_REQUEUES {
            return Ok(Some(format!(
                "killed by the memory pool {} times, last at {gib:.1} GiB; {hint}",
                memory::MAX_POOL_REQUEUES + 1
            )));
        }
        let mut grown = j.clone();
        grown.memory.expected_bytes = Some(self.expected_memory(j).max(peak));
        let hosts = self.host_views();
        let fits = self
            .pipeline()
            .ranked_hosts(&grown, &hosts)
            .into_iter()
            .any(|h| hosts[h].can_ever_fit(&grown));
        if !fits {
            return Ok(Some(format!(
                "killed by the memory pool at {gib:.1} GiB, more than the high-water mark of any pool it may run in; {hint}"
            )));
        }
        self.requeue_front(i, peak)?;
        Ok(None)
    }
    /// Put a job the pool killed back in the queue, first: the same attempt and priority,
    /// with the peak it reached in the history so it starts only where that fits.
    fn requeue_front(&mut self, i: usize, peak: u64) -> Result<()> {
        let mut j = self.jobs[i].clone();
        // First for at most twice the longest pause of the host that killed it.
        let host = self
            .cfg
            .hosts
            .iter()
            .find(|h| Some(&h.name) == j.host.as_ref());
        let front_ms = host
            .map_or(crate::hosts::DEFAULT_MAX_PAUSE_MS, |h| h.max_pause_ms())
            .saturating_mul(memory::PAUSE_BUDGET_FACTOR);
        self.clear_launch_files(&j.id);
        j.memory.killed_on.push(j.host.take());
        j.state = JobState::Queued;
        j.started_at_ms = None;
        j.stats = Stats::default();
        j.outcome = None;
        j.helper_pid = None;
        j.helper_token = None;
        j.memory.mode = None;
        j.memory.paused = None;
        j.memory.pause_request = None;
        j.memory.resumed_at_ms = None;
        j.memory.released_at_ms = None;
        j.memory.pool_kill = false;
        j.memory.unpausable = false;
        j.memory.front = true;
        j.memory.front_until_ms = Some(self.now().saturating_add(front_ms));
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
        memory::{MemoryMode, Pressure, MAX_POOL_REQUEUES},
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
            probes: Default::default(),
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
            "max_attempts": 2,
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
    /// One look at the pools, with every supervisor confirming the pause asked of it.
    fn tick(s: &mut Server) {
        s.pool_tick().unwrap();
        for i in 0..s.jobs.len() {
            if let Some(seq) = s.jobs[i].memory.pause_request.as_ref().map(|r| r.seq) {
                s.pause_confirmed(i, true, Some(seq)).unwrap();
            }
        }
    }
    /// A supervisor for `id` that only records the control bytes it is sent.
    fn supervisor(s: &mut Server, id: &str) -> PathBuf {
        let record = s.state.join(format!("{id}.control"));
        let mut child = Command::new("/bin/sh")
            .args(["-c", "cat > \"$0\"", record.to_str().unwrap()])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let (control, events) = (child.stdin.take().unwrap(), child.stdout.take().unwrap());
        s.runners.insert(
            id.into(),
            Runner {
                child,
                control,
                events,
                buffer: Vec::new(),
                log_truncated: [false; 2],
            },
        );
        record
    }
    /// What the recording supervisor has been sent, once it is `expected`.
    fn sent(record: &Path, expected: &str) -> String {
        let deadline = Instant::now() + Duration::from_secs(5);
        loop {
            let got = std::fs::read_to_string(record).unwrap_or_default();
            if got == expected || Instant::now() >= deadline {
                return got;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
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
        // A declared size above the history is believed: this run may be the bigger one.
        s.jobs[i].memory.declared = true;
        s.jobs[i].max_memory_bytes = 9 * G;
        assert_eq!(s.expected_memory(&s.jobs[i]), 9 * G);
        s.jobs[i].max_memory_bytes = 2 * G;
        assert_eq!(s.expected_memory(&s.jobs[i]), 7 * G);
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
        tick(&mut s);
        assert!(paused(&s).is_empty());

        probe(&s, 95 * G, Pressure::Normal);
        tick(&mut s);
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
        tick(&mut s);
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
        tick(&mut s);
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
        tick(&mut s);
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
        // Measured use holds the 30 GiB the job uses; the 10 GiB of its reservation it
        // has not touched yet counts as growth.
        assert_eq!(
            (pool.reserved_bytes, pool.used_bytes, pool.growth_bytes),
            (40 * G, Some(40 * G), 10 * G)
        );
        // 40 used + 10 to come + a 41 GiB reservation is over the high-water mark.
        let second = queue(&mut s, "reserved-2", 41 * G);
        s.jobs[second].memory.requested_mode = Some(MemoryMode::Reserved);
        assert_eq!(start_next(&mut s), None);
        s.jobs[second].max_memory_bytes = 40 * G;
        assert!(s.host_views()[0]
            .pool
            .as_ref()
            .unwrap()
            .admits(40 * G)
            .is_ok());
        s.jobs[second].state = JobState::Cancelled;

        queue(&mut s, "shared", G);
        start_next(&mut s);
        // The host fills up: only the shared job is paused.
        for _ in 0..3 {
            probe(&s, 125 * G, Pressure::Normal);
            tick(&mut s);
        }
        assert_eq!(paused(&s), ["shared"]);
        assert!(!s.jobs[r].memory.pool_kill);
    }

    #[test]
    fn reservations_across_hosts_are_reported_against_the_hosts_budgets_not_one_machines_cap() {
        let tmp = tempfile::tempdir().unwrap();
        let mut s = server(tmp.path());
        // A coordinator whose own memory_cap (40 GiB) is smaller than its hosts' budgets.
        let raw: FileConfig = toml::from_str(
            "memory_cap = \"40GiB\"\n\
             [[hosts]]\nname = \"small\"\nssh = \"small\"\nmemory_cap = \"30GiB\"\nmax_load = 1000\n\
             [[hosts]]\nname = \"big\"\nssh = \"big\"\nmemory_cap = \"80GiB\"\nmax_load = 1000\n\
             [[hosts]]\nname = \"pooled\"\nssh = \"pooled\"\nmemory_mode = \"shared\"\npool = \"50GiB\"\nmax_load = 1000\n",
        )
        .unwrap();
        s.cfg = Config::resolve(raw, 8, 128 * G).unwrap();
        for (id, host, memory) in [
            ("a", "small", 14 * G),
            ("b", "small", 14 * G),
            ("c", "big", 14 * G),
            ("d", "big", 14 * G),
            ("e", "big", 14 * G),
            ("f", "big", 28 * G),
        ] {
            let i = queue(&mut s, id, memory);
            let j = &mut s.jobs[i];
            j.state = JobState::Running;
            j.host = Some(host.into());
        }
        // A finished job holds nothing.
        let done = queue(&mut s, "g", 30 * G);
        s.jobs[done].state = JobState::Succeeded;
        s.jobs[done].host = Some("big".into());

        assert_eq!(
            s.reserved_total(),
            98 * G,
            "more than the coordinator's own 40 GiB"
        );
        let host = |name: &str| s.cfg.hosts.iter().find(|h| h.name == name).unwrap();
        assert_eq!(s.reserved_on(host("small")), 28 * G);
        assert_eq!(s.reserved_on(host("big")), 70 * G);
        // The budget is the two reserving hosts' caps; the shared pool reserves nothing.
        assert_eq!(s.memory_budget(), (110 * G, 2 * G + 10 * G));
        let views = s.host_views();
        assert_eq!(views[0].free_memory, 2 * G);
        assert_eq!(views[1].free_memory, 10 * G);

        // A terminal job whose processes may still be alive keeps holding its host's memory.
        s.jobs[done].reservation_quarantined = true;
        assert_eq!(s.reserved_on(host("big")), 100 * G);
        assert_eq!(s.memory_budget(), (110 * G, 2 * G));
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
        tick(&mut s);
        assert_eq!(paused(&s), ["b"]);

        // What a reload does when the host's mode changes.
        s.cfg.hosts[0].memory_mode = Some(MemoryMode::Reserved);
        s.cfg.hosts[0].memory_cap = Some("100GiB".into());
        tick(&mut s);
        assert!(paused(&s).is_empty());
        assert_eq!(s.jobs[1].memory.mode, Some(MemoryMode::Shared));
        // The host is at 95 GiB, and reserved mode pauses nothing.
        probe(&s, 96 * G, Pressure::Normal);
        tick(&mut s);
        assert!(paused(&s).is_empty());
        // A job started now reserves, next to the reservations of the running two.
        let c = queue(&mut s, "c", 2 * G);
        probe(&s, 10 * G, Pressure::Normal);
        assert_eq!(s.host_views()[0].free_memory, 98 * G);
        // `queues` and placement count the same: the two shared runs have no cap, so
        // each counts at what it is expected to reach, or already has.
        assert_eq!(s.reserved_total(), 2 * G);
        s.jobs[0].stats.footprint_bytes = 10 * G;
        assert_eq!(s.reserved_total(), 11 * G);
        assert_eq!(s.host_views()[0].free_memory, 89 * G);
        s.jobs[0].stats.footprint_bytes = 0;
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
        // The two jobs fill the host: the rest of it uses 10 GiB.
        s.jobs[push].stats.footprint_bytes = 44 * G;
        s.jobs[victim].stats.footprint_bytes = 44 * G;
        // Pausing comes first, and a pause frees nothing: use stays at 98 GiB.
        probe(&s, 98 * G, Pressure::Normal);
        tick(&mut s);
        assert_eq!(paused(&s), ["victim"]);
        // One decision per probe: the pause gets until the next probe to show.
        tick(&mut s);
        assert!(!s.jobs[victim].memory.pool_kill);
        probe(&s, 98 * G, Pressure::Normal);
        tick(&mut s);
        assert!(s.jobs[victim].memory.pool_kill);
        assert!(!s.jobs[push].memory.pool_kill);

        // The supervisor reports the kill; the job reached 6 GiB.
        let mut outcome = Outcome::interrupted("stopped by the host's memory pool");
        outcome.stats.peak_sampled_footprint_bytes = 6 * G;
        assert_eq!(s.requeue_or_fail(victim, &outcome).unwrap(), None);
        let j = &s.jobs[victim];
        assert_eq!(
            (j.state, j.attempt, j.history.len()),
            (JobState::Queued, 1, 0)
        );
        assert_eq!((j.memory.pool_requeues, j.memory.front), (1, true));
        // Where the killed run left its directory is remembered.
        assert_eq!(j.memory.killed_on, [Some("box".to_string())]);
        assert_eq!(j.memory.paused, None);
        assert_eq!(j.memory.expected_bytes, Some(6 * G));

        // Still critical: the push job is paused and never killed.
        for _ in 0..3 {
            probe(&s, 98 * G, Pressure::Normal);
            tick(&mut s);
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
        tick(&mut s);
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
            tick(&mut s);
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

    #[test]
    fn the_supervisor_is_sent_each_decision_and_a_job_is_paused_only_once_it_confirms() {
        let tmp = tempfile::tempdir().unwrap();
        let mut s = server(tmp.path());
        probe(&s, 10 * G, Pressure::Normal);
        queue(&mut s, "old", G);
        queue(&mut s, "new", G);
        start_next(&mut s);
        start_next(&mut s);
        let record = supervisor(&mut s, "new");
        probe(&s, 95 * G, Pressure::Normal);
        s.pool_tick().unwrap();
        assert_eq!(sent(&record, "P1"), "P1");
        // Asked, not confirmed: the job is not shown as paused.
        assert!(paused(&s).is_empty());
        // The confirmation of some earlier request is not the answer to this one.
        s.pause_confirmed(1, true, Some(9)).unwrap();
        assert!(paused(&s).is_empty());
        s.pause_confirmed(1, true, Some(1)).unwrap();
        assert_eq!(paused(&s), ["new"]);
        probe(&s, 50 * G, Pressure::Normal);
        s.pool_tick().unwrap();
        assert_eq!(sent(&record, "P1R"), "P1R");
        probe(&s, 98 * G, Pressure::Normal);
        tick(&mut s);
        probe(&s, 98 * G, Pressure::Normal);
        s.pool_tick().unwrap();
        assert_eq!(sent(&record, "P1RP2K"), "P1RP2K");
    }

    #[test]
    fn a_pause_confirmed_late_counts_and_one_never_confirmed_makes_the_run_unpausable() {
        let tmp = tempfile::tempdir().unwrap();
        let mut s = server(tmp.path());
        probe(&s, 10 * G, Pressure::Normal);
        queue(&mut s, "old", G);
        queue(&mut s, "slow", G);
        start_next(&mut s);
        start_next(&mut s);
        s.jobs[0].stats.footprint_bytes = 40 * G;
        s.jobs[1].stats.footprint_bytes = 40 * G;
        let record = supervisor(&mut s, "slow");
        let asked_ago = |s: &mut Server, ms: u64| {
            s.jobs[1].memory.pause_request.as_mut().unwrap().asked_at_ms -= ms;
        };
        probe(&s, 95 * G, Pressure::Normal);
        s.pool_tick().unwrap();
        // Twelve seconds and several probes later the request still stands, and the
        // confirmation that arrives then counts.
        asked_ago(&mut s, 12_000);
        for _ in 0..4 {
            probe(&s, 95 * G, Pressure::Normal);
            s.pool_tick().unwrap();
        }
        assert!(!s.jobs[1].memory.unpausable && s.jobs[0].memory.pause_request.is_none());
        s.pause_confirmed(1, true, Some(1)).unwrap();
        assert_eq!(paused(&s), ["slow"]);

        probe(&s, 50 * G, Pressure::Normal);
        s.pool_tick().unwrap();
        probe(&s, 95 * G, Pressure::Normal);
        s.pool_tick().unwrap();
        assert_eq!(sent(&record, "P1RP2"), "P1RP2");
        // Fifteen seconds without an answer, with no new probe: the request is
        // withdrawn, and the pool turns to the job it can pause.
        asked_ago(&mut s, 15_000);
        s.pool_tick().unwrap();
        assert!(s.jobs[1].memory.unpausable && s.jobs[1].memory.paused.is_none());
        assert_eq!(sent(&record, "P1RP2R"), "P1RP2R");
        probe(&s, 96 * G, Pressure::Normal);
        s.pool_tick().unwrap();
        assert!(s.jobs[0].memory.pause_request.is_some());
        // A confirmation that comes after all is answered with a resume.
        s.pause_confirmed(1, true, Some(2)).unwrap();
        assert!(paused(&s).is_empty());
        assert_eq!(sent(&record, "P1RP2RR"), "P1RP2RR");
        // The next run of the job is on another supervisor, perhaps another host.
        let outcome = Outcome::interrupted("stopped by the host's memory pool");
        assert_eq!(s.requeue_or_fail(1, &outcome).unwrap(), None);
        assert!(!s.jobs[1].memory.unpausable);
    }

    #[test]
    fn a_pause_ends_at_max_pause_even_unmeasured_and_a_push_job_is_never_killed_for_it() {
        let tmp = tempfile::tempdir().unwrap();
        let mut s = server(tmp.path());
        s.cfg.hosts[0].max_pause = Some("1h".into());
        probe(&s, 10 * G, Pressure::Normal);
        queue(&mut s, "old", G);
        let push = queue(&mut s, "push", G);
        s.jobs[push].labels = vec!["push".into()];
        start_next(&mut s);
        start_next(&mut s);
        // Something outside the pool keeps the host over the high-water mark.
        probe(&s, 95 * G, Pressure::Normal);
        tick(&mut s);
        probe(&s, 95 * G, Pressure::Normal);
        tick(&mut s);
        assert_eq!(paused(&s), ["push"]);
        // An hour on, the host no longer answers probes. The pause ends all the same.
        s.jobs[push].memory.paused.as_mut().unwrap().at_ms -= 3_600_000;
        s.facts.backdate("box", Duration::from_secs(60));
        tick(&mut s);
        assert!(paused(&s).is_empty() && s.jobs[push].memory.released_at_ms.is_some());
        // Use rises again within the hour. A push job is not rerun, so it runs on and
        // the other job is paused.
        probe(&s, 96 * G, Pressure::Normal);
        tick(&mut s);
        assert_eq!(paused(&s), ["old"]);
        assert!(!s.jobs[push].memory.pool_kill);
        // A job that may be rerun is, in its place.
        s.jobs[push].labels.clear();
        s.jobs[0].memory.paused = None;
        probe(&s, 97 * G, Pressure::Normal);
        tick(&mut s);
        assert!(s.jobs[push].memory.pool_kill);
    }

    #[test]
    fn a_retry_runs_in_its_own_directory_and_a_lost_connection_is_never_retried() {
        let tmp = tempfile::tempdir().unwrap();
        let mut s = server(tmp.path());
        s.cfg.hosts[0].ssh = Some("box-host".into());
        probe(&s, 10 * G, Pressure::Normal);
        let i = queue(&mut s, "a", G);
        start_next(&mut s);
        // A watchdog kill: the attempt is over, and the retry runs in the next directory.
        let mut killed = Outcome::interrupted("queue wall-clock limit exceeded");
        killed.state = JobState::TimedOut;
        assert!(killed.retryable());
        s.requeue(i, killed, G).unwrap();
        assert_eq!(s.jobs[i].memory.killed_on, [Some("box".to_string())]);
        assert_eq!(start_next(&mut s).as_deref(), Some("a"));
        assert_eq!(
            super::super::workspaces::held_on(&s.jobs, &s.cfg.hosts[0]),
            ["job/a", "job/a.rerun-1"]
        );
        // A lost connection: nobody can say whether the run is over on its host, so no
        // retry is started beside it, in any memory mode.
        let mut lost = Outcome::interrupted("connection to box lost");
        lost.state = JobState::Stalled;
        assert!(lost.retryable());
        lost.link_lost = true;
        assert!(!lost.retryable());
    }

    #[test]
    fn the_daemon_passes_over_a_supervisor_event_it_does_not_know() {
        let tmp = tempfile::tempdir().unwrap();
        let mut s = server(tmp.path());
        probe(&s, 10 * G, Pressure::Normal);
        let i = queue(&mut s, "a", G);
        start_next(&mut s);
        // A newer supervisor: an event of the future, then a sample.
        let sample = serde_json::to_string(&RunnerEvent::Sample {
            stats: Stats {
                footprint_bytes: 77,
                ..Default::default()
            },
            stdout_truncated: false,
            stderr_truncated: false,
        })
        .unwrap();
        let script = format!(
            "echo '{{\"event\":\"from-the-future\",\"x\":1}}'; echo not json; echo '{sample}'; sleep 30"
        );
        let mut child = Command::new("/bin/sh")
            .args(["-c", &script])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let (control, events) = (child.stdin.take().unwrap(), child.stdout.take().unwrap());
        native::nonblocking(events.as_raw_fd()).unwrap();
        s.runners.insert(
            "a".into(),
            Runner {
                child,
                control,
                events,
                buffer: Vec::new(),
                log_truncated: [false; 2],
            },
        );
        let deadline = Instant::now() + Duration::from_secs(5);
        while s.jobs[i].stats.footprint_bytes != 77 && Instant::now() < deadline {
            s.reap().unwrap();
            std::thread::sleep(Duration::from_millis(20));
        }
        assert_eq!(s.jobs[i].stats.footprint_bytes, 77);
        s.runners.get_mut("a").unwrap().child.kill().unwrap();
    }

    #[test]
    fn a_requeued_job_is_first_for_a_time_only() {
        let tmp = tempfile::tempdir().unwrap();
        let mut s = server(tmp.path());
        probe(&s, 10 * G, Pressure::Normal);
        let i = queue(&mut s, "a", G);
        start_next(&mut s);
        let outcome = Outcome::interrupted("stopped by the host's memory pool");
        let before = s.now();
        s.requeue_or_fail(i, &outcome).unwrap();
        // Twice the host's max_pause of ten minutes.
        let until = s.jobs[i].memory.front_until_ms.unwrap();
        assert!((before + 1_200_000..=s.now() + 1_200_000).contains(&until));
        s.pool_tick().unwrap();
        assert!(s.jobs[i].memory.front);
        s.jobs[i].memory.front_until_ms = Some(s.now());
        s.pool_tick().unwrap();
        assert!(!s.jobs[i].memory.front);
    }

    #[test]
    fn the_third_pool_kill_fails_a_job_and_one_that_fits_no_pool_is_not_requeued() {
        let tmp = tempfile::tempdir().unwrap();
        let mut s = server(tmp.path());
        probe(&s, 10 * G, Pressure::Normal);
        let i = queue(&mut s, "leak", G);
        s.jobs[i].memory.declared = false;
        start_next(&mut s);
        let mut outcome = Outcome::interrupted("stopped by the host's memory pool");
        outcome.stats.peak_sampled_footprint_bytes = 20 * G;
        for requeues in 1..=MAX_POOL_REQUEUES {
            assert_eq!(s.requeue_or_fail(i, &outcome).unwrap(), None);
            assert_eq!(s.jobs[i].memory.pool_requeues, requeues);
            start_next(&mut s).unwrap();
        }
        let why = s.requeue_or_fail(i, &outcome).unwrap().unwrap();
        assert!(
            why.starts_with("killed by the memory pool 3 times, last at 20.0 GiB; resubmit"),
            "{why}"
        );
        assert_eq!(s.jobs[i].state, JobState::Running);

        // The rest of the host has used 10 GiB at every probe, so 81 GiB is more than
        // the pool can ever admit under its 90 GiB high-water mark.
        let big = queue(&mut s, "big", G);
        s.jobs[i].state = JobState::Succeeded;
        start_next(&mut s).unwrap();
        s.jobs[big].stats.footprint_bytes = 81 * G;
        for _ in 0..3 {
            probe(&s, 91 * G, Pressure::Normal);
            s.pool_tick().unwrap();
        }
        assert_eq!(s.pool(&s.cfg.hosts[0]).unwrap().baseline_bytes, 10 * G);
        // One probe that finds the rest of the host busier does not raise it.
        probe(&s, 99 * G, Pressure::Normal);
        assert_eq!(s.pool(&s.cfg.hosts[0]).unwrap().baseline_bytes, 10 * G);
        outcome.stats.peak_sampled_footprint_bytes = 81 * G;
        let why = s.requeue_or_fail(big, &outcome).unwrap().unwrap();
        assert!(
            why.contains("more than the high-water mark of any pool"),
            "{why}"
        );
        s.jobs[big].memory.pool_kill = false;
        // With a reserving host to go to, it is requeued.
        let mut other = crate::hosts::HostConfig::local("other", 2);
        other.ssh = Some("other".into());
        other.memory_cap = Some("200GiB".into());
        other.memory_mode = Some(MemoryMode::Reserved);
        s.cfg.hosts.push(other);
        assert_eq!(s.requeue_or_fail(big, &outcome).unwrap(), None);
    }

    #[test]
    fn no_second_kill_until_the_first_is_reaped_and_one_probe_has_passed() {
        let tmp = tempfile::tempdir().unwrap();
        let mut s = server(tmp.path());
        probe(&s, 10 * G, Pressure::Normal);
        for id in ["a", "b", "c"] {
            let i = queue(&mut s, id, G);
            start_next(&mut s);
            s.jobs[i].stats.footprint_bytes = 29 * G;
        }
        let at_critical = |s: &mut Server| {
            probe(s, 98 * G, Pressure::Normal);
            tick(s);
        };
        at_critical(&mut s);
        at_critical(&mut s);
        assert!(s.jobs[2].memory.pool_kill);
        // `c` is still dying and holds its memory: `b` is paused, not killed for it.
        for _ in 0..3 {
            at_critical(&mut s);
        }
        assert_eq!(paused(&s), ["b", "c"]);
        assert!(!s.jobs[1].memory.pool_kill);
        let outcome = Outcome::interrupted("stopped by the host's memory pool");
        assert_eq!(s.requeue_or_fail(2, &outcome).unwrap(), None);
        at_critical(&mut s);
        assert!(!s.jobs[1].memory.pool_kill);
        at_critical(&mut s);
        assert!(s.jobs[1].memory.pool_kill);
    }

    #[test]
    fn a_pool_with_stale_facts_is_unmeasured_and_decides_nothing() {
        let tmp = tempfile::tempdir().unwrap();
        let mut s = server(tmp.path());
        probe(&s, 10 * G, Pressure::Normal);
        queue(&mut s, "a", G);
        queue(&mut s, "b", G);
        start_next(&mut s);
        probe(&s, 95 * G, Pressure::Normal);
        s.facts.backdate("box", Duration::from_secs(60));
        assert_eq!(s.pool(&s.cfg.hosts[0]).unwrap().used_bytes, None);
        tick(&mut s);
        assert!(paused(&s).is_empty());
        probe(&s, 10 * G, Pressure::Normal);
        s.facts.backdate("box", Duration::from_secs(60));
        assert_eq!(start_next(&mut s), None);
        probe(&s, 10 * G, Pressure::Normal);
        assert_eq!(start_next(&mut s).as_deref(), Some("b"));
    }

    #[test]
    fn budgets_that_do_not_fit_a_u64_saturate() {
        let tmp = tempfile::tempdir().unwrap();
        let mut s = server(tmp.path());
        probe(&s, 10 * G, Pressure::Normal);
        for id in ["a", "b"] {
            let i = queue(&mut s, id, G);
            start_next(&mut s);
            s.jobs[i].memory.expected_bytes = Some(u64::MAX);
            s.jobs[i].max_memory_bytes = u64::MAX;
        }
        assert_eq!(s.pool(&s.cfg.hosts[0]).unwrap().growth_bytes, u64::MAX);
        s.cfg.hosts[0].memory_mode = Some(MemoryMode::Reserved);
        assert_eq!(s.reserved_total(), u64::MAX);
        assert_eq!(s.host_views()[0].free_memory, 0);
    }

    #[test]
    fn only_a_job_with_a_retry_and_without_credentials_or_a_forbidding_label_is_rerun() {
        let tmp = tempfile::tempdir().unwrap();
        let mut s = server(tmp.path());
        let i = queue(&mut s, "a", G);
        assert!(s.jobs[i].restartable());
        s.jobs[i].max_attempts = 1;
        assert!(!s.jobs[i].restartable());
        s.jobs[i].max_attempts = 2;
        s.jobs[i].memory.carries_secrets = true;
        assert!(!s.jobs[i].restartable());
        s.jobs[i].memory.carries_secrets = false;
        s.jobs[i].labels = vec!["no-restart".into()];
        assert!(!s.jobs[i].restartable());
        let policy = crate::env::EnvPolicy::new(&[], true);
        let env =
            |k: &str| BTreeMap::from([(k.to_string(), "sk-live-0123456789abcdef".to_string())]);
        assert!(policy.carries_secrets(&env("API_KEY")));
        assert!(!policy.carries_secrets(&BTreeMap::from([("LANG".to_string(), "C".to_string())])));
    }

    #[test]
    fn history_is_recorded_only_from_samples_of_the_job_itself() {
        let tmp = tempfile::tempdir().unwrap();
        let mut s = server(tmp.path());
        let i = queue(&mut s, "a", G);
        s.jobs[i].host = Some("box".into());
        assert!(s.sampled_the_job(i));
        // On a remote host, the samples are the job's only when its result came back.
        s.cfg.hosts[0].ssh = Some("box".into());
        assert!(!s.sampled_the_job(i));
        std::fs::create_dir_all(s.dir("a")).unwrap();
        std::fs::write(s.dir("a").join(crate::remote::REMOTE_RESULT), "{}").unwrap();
        assert!(s.sampled_the_job(i));
    }
}
