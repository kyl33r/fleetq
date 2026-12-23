//! Job lifecycle after launch: reaping, retries, the failure log, cancellation, sessions, pruning.

use super::*;

const GIB: f64 = (1u64 << 30) as f64;

impl Server {
    pub(super) fn reap(&mut self) -> Result<()> {
        let ids: Vec<_> = self.runners.keys().cloned().collect();
        for id in ids {
            let i = self.index(&id)?;
            let r = self.runners.get_mut(&id).unwrap();
            let mut buf = [0u8; 4096];
            for _ in 0..16 {
                match r.events.read(&mut buf) {
                    Ok(0) => break,
                    Ok(n) => r.buffer.extend_from_slice(&buf[..n]),
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                    Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(e) => return Err(e.into()),
                }
            }
            ensure!(r.buffer.len() < 65536, "supervisor event buffer overflow");
            let mut confirmations = Vec::new();
            while let Some(end) = r.buffer.iter().position(|b| *b == b'\n') {
                let line: Vec<_> = r.buffer.drain(..=end).collect();
                // An event this daemon does not know (a newer supervisor's) is no reason
                // to stop the daemon: it is passed over.
                let ev: RunnerEvent = match serde_json::from_slice(&line) {
                    Ok(ev) => ev,
                    Err(e) => {
                        eprintln!("job {id}: supervisor event skipped: {e}");
                        continue;
                    }
                };
                match ev {
                    RunnerEvent::Started { at_ms, .. } => {
                        let mut j = self.jobs[i].clone();
                        j.started_at_ms = Some(at_ms);
                        if !j.cancellation_requested {
                            j.state = JobState::Running;
                        }
                        self.store.save(&j)?;
                        self.jobs[i] = j;
                    }
                    RunnerEvent::Sample {
                        stats,
                        stdout_truncated,
                        stderr_truncated,
                    } => {
                        self.jobs[i].stats = stats;
                        r.log_truncated = [stdout_truncated, stderr_truncated];
                    }
                    RunnerEvent::Paused { paused, seq } => confirmations.push((paused, seq)),
                    RunnerEvent::Alive => {}
                }
            }
            let exited = r.child.try_wait()?;
            for (paused, seq) in confirmations {
                self.pause_confirmed(i, paused, seq)?;
            }
            if let Some(status) = exited {
                let mut quarantine = false;
                let outcome = match read_result(&self.dir(&id)) {
                    Ok(Some(outcome)) => self
                        .executor(&self.jobs[i])
                        .outcome(&self.dir(&id), outcome),
                    missing => {
                        // The supervisor never ran its job's end hooks: run them here.
                        if let Some(spec) = std::fs::read(self.dir(&id).join("spec.json"))
                            .ok()
                            .and_then(|b| serde_json::from_slice::<RunSpec>(&b).ok())
                        {
                            crate::hooks::end(&spec.hooks, &spec.hook_env, "monitoring_failed");
                        }
                        // An unexpected supervisor failure is not a license to release live
                        // work. An unconfirmed cleanup holds the reservation, not the daemon.
                        let mut message = match missing {
                            Err(e) => {
                                format!("supervisor exited with invalid result ({e:#}): {status}")
                            }
                            _ => format!("supervisor exited without durable result: {status}"),
                        };
                        if let Err(e) = cleanup_unfinished(&self.dir(&id), RECOVERY_CLEANUP_LIMIT) {
                            eprintln!(
                                "job {id}: cleanup unresolved; reservation quarantined: {e:#}"
                            );
                            message.push_str(&format!("; {}", quarantine_message(&e)));
                            quarantine = true;
                        }
                        let mut o = Outcome::interrupted(&message);
                        o.state = JobState::MonitoringFailed;
                        o.elapsed_ms = self.jobs[i]
                            .started_at_ms
                            .map_or(0, |t| self.now().saturating_sub(t));
                        o.stats = self.jobs[i].stats.clone();
                        o
                    }
                };
                let mut outcome = outcome;
                if outcome.requeue && !quarantine && !self.jobs[i].cancellation_requested {
                    // The job never started, so this is no attempt: it waits in the queue
                    // for the clean or restore that holds its workspace.
                    eprintln!(
                        "job {id}: {}",
                        outcome.message.as_deref().unwrap_or("requeued")
                    );
                    self.requeue_unstarted(i)?;
                    self.runners.remove(&id);
                    continue;
                }
                // A run the pool stopped ends as the pool decided: back at the head of the
                // queue, or failed for good. Neither is an attempt to retry.
                let by_pool = outcome.state == JobState::Interrupted
                    && !quarantine
                    && !self.jobs[i].cancellation_requested;
                let mut pool_failed = false;
                if by_pool && self.jobs[i].memory.pool_kill {
                    match self.requeue_or_fail(i, &outcome)? {
                        None => {
                            self.log_failure(i, &outcome, "requeued_first");
                            self.runners.remove(&id);
                            continue;
                        }
                        Some(why) => {
                            outcome.state = JobState::MemoryExceeded;
                            outcome.message = Some(why);
                            pool_failed = true;
                        }
                    }
                }
                if pool_failed {
                    self.log_failure(i, &outcome, "final");
                }
                if pool::ran_to_its_peak(outcome.state) && self.sampled_the_job(i) {
                    let key = self.jobs[i].memory.key.clone();
                    self.record_peak(key.as_deref(), outcome.stats.peak_sampled_footprint_bytes);
                }
                if outcome.link_lost {
                    self.log_failure(i, &outcome, "final");
                }
                if outcome.retryable() && !pool_failed {
                    let j = &self.jobs[i];
                    let mut retry =
                        !quarantine && !j.cancellation_requested && j.attempt < j.max_attempts;
                    // The cap that killed an attempt would kill its retry too.
                    let mut memory = j.max_memory_bytes;
                    if retry && outcome.state == JobState::MemoryExceeded {
                        match self.retry_memory(i) {
                            Some(m) => memory = m,
                            None => {
                                retry = false;
                                outcome.message = Some(format!(
                                    "memory_exceeded at {:.1} GiB (cap {:.1} GiB, the most its host allows); resubmit with a larger --mem on a bigger host",
                                    outcome.stats.peak_sampled_footprint_bytes as f64 / GIB,
                                    j.max_memory_bytes as f64 / GIB,
                                ));
                            }
                        }
                    }
                    self.log_failure(i, &outcome, if retry { "requeued" } else { "final" });
                    if retry {
                        self.requeue(i, outcome, memory)?;
                        self.runners.remove(&id);
                        continue;
                    }
                }
                let mut j = self.jobs[i].clone();
                j.reservation_quarantined = quarantine;
                j.state = outcome.state;
                j.stats = outcome.stats.clone();
                j.outcome = Some(outcome);
                j.helper_pid = None;
                j.helper_token = None;
                j.memory.paused = None;
                j.memory.pause_request = None;
                j.memory.pool_kill = false;
                self.store.save(&j)?;
                self.jobs[i] = j;
                self.runners.remove(&id);
                self.redact(&id);
                if let Err(e) = self.after_check(i) {
                    eprintln!("job {id}: check follow-up failed: {e:#}");
                }
            }
        }
        Ok(())
    }
    /// Whether the finished run's outcome carries samples of the job itself. A remote
    /// job whose result never came back has only its local ssh helper's.
    pub(super) fn sampled_the_job(&self, i: usize) -> bool {
        let j = &self.jobs[i];
        let remote = self
            .cfg
            .hosts
            .iter()
            .any(|h| Some(&h.name) == j.host.as_ref() && !h.is_local());
        !remote || self.dir(&j.id).join(crate::remote::REMOTE_RESULT).exists()
    }
    /// Put a job that never started back in the queue as it was: same attempt and priority.
    fn requeue_unstarted(&mut self, i: usize) -> Result<()> {
        let mut j = self.jobs[i].clone();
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
        j.memory.unpausable = false;
        self.store.save(&j)?;
        self.jobs[i] = j;
        Ok(())
    }
    /// Remove what a launch wrote into the job directory. A check's `work` directory is
    /// made at submission and stays.
    pub(super) fn clear_launch_files(&self, id: &str) {
        let dir = self.dir(id);
        for file in [
            "spec.json",
            "result.json",
            "stdout",
            "stderr",
            "started.json",
            "processes.json",
            "exec_error.json",
            crate::remote::REMOTE_SPEC,
            crate::remote::REMOTE_RESULT,
            crate::remote::REMOTE_STATS,
            crate::remote::REMOTE_PAUSED,
            crate::remote::PAUSE_REQUEST,
            crate::supervisor::STOP_REQUEST,
            crate::remote::STAGE,
        ] {
            let _ = std::fs::remove_file(dir.join(file));
        }
    }
    /// Put a watchdog-killed job back in the queue for its next attempt, at low priority.
    /// The attempt's directory (logs, result) is kept as `<id>.attempt-<n>`.
    pub(super) fn requeue(&mut self, i: usize, outcome: Outcome, memory: u64) -> Result<()> {
        let mut j = self.jobs[i].clone();
        j.max_memory_bytes = memory;
        let dir = self.dir(&j.id);
        let kept = dir.with_file_name(format!("{}.attempt-{}", j.id, j.attempt));
        if dir.exists() {
            std::fs::rename(&dir, &kept)
                .with_context(|| format!("keep attempt directory {}", kept.display()))?;
        }
        // The killed run's directory may still be on its host: the retry gets another.
        j.memory.killed_on.push(j.host.clone());
        j.history.push(AttemptRecord {
            attempt: j.attempt,
            state: outcome.state,
            message: outcome.message.clone(),
            elapsed_ms: outcome.elapsed_ms,
            peak_rss_bytes: outcome.stats.peak_sampled_rss_bytes,
            finished_at_ms: outcome.finished_at_ms,
            host: j.host.take(),
        });
        j.attempt += 1;
        j.priority = Priority::Low;
        j.state = JobState::Queued;
        j.started_at_ms = None;
        j.stats = Stats::default();
        j.outcome = None;
        j.helper_pid = None;
        j.helper_token = None;
        j.memory.mode = None;
        j.memory.paused = None;
        j.memory.unpausable = false;
        j.memory.pool_kill = false;
        self.store.save(&j)?;
        self.jobs[i] = j;
        Ok(())
    }
    /// The cap for the retry of a memory-killed job: double, up to the cap of the host the
    /// attempt ran on (so a job pinned there can still be placed). `None` at that ceiling.
    fn retry_memory(&self, i: usize) -> Option<u64> {
        let j = &self.jobs[i];
        let ceiling = j
            .host
            .as_deref()
            .and_then(|name| self.cfg.hosts.iter().find(|h| h.name == name))
            .and_then(|h| self.host_memory_cap(h))
            .unwrap_or_else(|| self.largest_memory_cap());
        let next = j.max_memory_bytes.saturating_mul(2).min(ceiling);
        (next > j.max_memory_bytes).then_some(next)
    }
    /// Append one watchdog kill to `failures.jsonl` in the state directory: when, the
    /// task outline (command, cwd, labels, session, priority), why, and what happened next.
    pub(super) fn log_failure(&self, i: usize, outcome: &Outcome, next: &str) {
        let j = &self.jobs[i];
        let ctx = self.store.context(&j.id).ok();
        let line = json!({
            "at_ms": outcome.finished_at_ms,
            "id": j.id,
            "attempt": j.attempt,
            "max_attempts": j.max_attempts,
            "state": outcome.state,
            "message": outcome.message,
            "elapsed_ms": outcome.elapsed_ms,
            "peak_rss_bytes": outcome.stats.peak_sampled_rss_bytes,
            "command": ctx.as_ref().map(|c| &c.command),
            "cwd": ctx.as_ref().map(|c| &c.cwd),
            "priority": j.priority,
            "labels": j.labels,
            "session": j.session,
            "next": next,
        });
        let path = self.state.join("failures.jsonl");
        let write = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(&path)
            .and_then(|mut f| writeln!(f, "{line}"));
        if let Err(e) = write {
            eprintln!("failure log {}: {e}", path.display());
        }
    }
    pub(super) fn recent_failures(&self, limit: usize) -> Result<Vec<Value>> {
        let path = self.state.join("failures.jsonl");
        let text = match std::fs::read_to_string(&path) {
            Ok(t) => t,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(e.into()),
        };
        let lines: Vec<&str> = text.lines().collect();
        lines[lines.len().saturating_sub(limit)..]
            .iter()
            .map(|l| Ok(serde_json::from_str(l)?))
            .collect()
    }
    /// Withdraw a queued job, or ask a running one to stop. Finished jobs are left as they are.
    pub(super) fn cancel_job(&mut self, id: &str) -> Result<()> {
        let i = self.index(id)?;
        let mut j = self.jobs[i].clone();
        if j.queued() {
            j.cancellation_requested = true;
            let mut o = Outcome::interrupted("withdrawn before execution");
            o.state = JobState::Cancelled;
            j.state = o.state;
            j.outcome = Some(o);
            self.store.save(&j)?;
            self.jobs[i] = j;
            self.redact(id);
            self.after_check(i)?;
        } else if j.active() {
            j.cancellation_requested = true;
            j.state = JobState::Cancelling;
            self.store.save(&j)?;
            self.jobs[i] = j;
            if let Some(r) = self.runners.get_mut(id) {
                let _ = r.control.write_all(b"C");
            }
        }
        Ok(())
    }
    pub(super) fn touch_session(&mut self, session: &str) {
        let now = self.now();
        self.sessions.insert(session.to_string(), now);
    }
    /// Sessions silent for longer than the TTL lose their queued jobs, and their
    /// running jobs too unless submitted with `keep`.
    pub(super) fn expire_sessions(&mut self) -> Result<()> {
        let now = self.now();
        let ttl = self.cfg.session_ttl_ms;
        for j in &self.jobs {
            if let Some(s) = &j.session {
                if !j.terminal() {
                    self.sessions.entry(s.clone()).or_insert(now);
                }
            }
        }
        let expired: Vec<String> = self
            .sessions
            .iter()
            .filter(|(_, seen)| now.saturating_sub(**seen) > ttl)
            .map(|(s, _)| s.clone())
            .collect();
        for session in expired {
            self.sessions.remove(&session);
            let ids: Vec<String> = self
                .jobs
                .iter()
                .filter(|j| j.session.as_deref() == Some(session.as_str()))
                .filter(|j| j.queued() || (j.active() && !j.keep))
                .map(|j| j.id.clone())
                .collect();
            for id in ids {
                if let Err(e) = self.cancel_job(&id) {
                    eprintln!("session {session}: cancel {id}: {e:#}");
                }
            }
        }
        Ok(())
    }
    pub(super) fn prune(&mut self) -> Result<()> {
        let cutoff = self.now().saturating_sub(self.cfg.retention_ms);
        if let Err(e) = self.probes.prune(&self.state, cutoff) {
            eprintln!("fleetq: prune {}: {e:#}", crate::probe::LOG);
        }
        let expired: Vec<_> = self
            .jobs
            .iter()
            .filter(|j| {
                // A quarantined job's process inventory is still needed.
                !j.reservation_quarantined
                    && j.outcome
                        .as_ref()
                        .is_some_and(|o| o.finished_at_ms < cutoff)
            })
            .map(|j| j.id.clone())
            .collect();
        for id in expired {
            let dir = self.dir(&id);
            if dir.exists() {
                std::fs::remove_dir_all(dir)?;
            }
            self.store.delete(&id)?;
            self.jobs.retain(|j| j.id != id);
        }
        Ok(())
    }
    /// Call whenever a job becomes terminal.
    pub(super) fn redact(&self, id: &str) {
        redact_job(self.store.as_ref(), &self.dir(id), id);
    }
    pub(super) fn checkpoint(&self) {
        if let Err(e) = self.store.checkpoint() {
            eprintln!("database checkpoint failed: {e:#}");
        }
    }
    /// Retry cleanup of quarantined jobs once each (no waiting) and release a
    /// reservation only when the tree is confirmed gone.
    pub(super) fn retry_quarantined(&mut self) -> Result<()> {
        for i in 0..self.jobs.len() {
            let j = &self.jobs[i];
            if !j.reservation_quarantined || self.runners.contains_key(&j.id) {
                continue;
            }
            if let (Some(pid), Some(token)) = (j.helper_pid, j.helper_token) {
                if native::same_process(pid, token) && native::is_live(pid) {
                    continue;
                }
            }
            if cleanup_unfinished(&self.dir(&j.id), Duration::ZERO).is_ok() {
                let mut j = j.clone();
                eprintln!("job {}: cleanup confirmed; reservation released", j.id);
                j.reservation_quarantined = false;
                j.helper_pid = None;
                j.helper_token = None;
                self.store.save(&j)?;
                self.jobs[i] = j;
            }
        }
        Ok(())
    }
}
