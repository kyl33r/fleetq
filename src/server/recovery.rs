//! Crash recovery and cleanup of jobs left by a previous daemon, and redaction of finished jobs.

use super::*;

/// Startup and reap-time bound for confirming an orphaned tree is gone.
pub(super) const RECOVERY_CLEANUP_LIMIT: Duration = Duration::from_secs(5);

pub(super) fn quarantine_message(e: &anyhow::Error) -> String {
    format!("cleanup unresolved: {e:#}; memory reservation held until a later cleanup confirms the process tree is gone")
}

pub(super) fn read_result(dir: &Path) -> Result<Option<Outcome>> {
    match std::fs::read(dir.join("result.json")) {
        Ok(raw) => Ok(Some(
            serde_json::from_slice(&raw).context("invalid supervisor result")?,
        )),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e).context("read supervisor result"),
    }
}

pub(super) fn cleanup_unfinished(dir: &Path, limit: Duration) -> Result<()> {
    cleanup_unfinished_with(crate::process_tree::Native, dir, limit)
}

/// Kill and confirm an unsupervised tree. Retries until `limit`; an error
/// names what could not be confirmed and means the reservation must be held.
pub(super) fn cleanup_unfinished_with<H: crate::process_tree::Host>(
    host: H,
    dir: &Path,
    limit: Duration,
) -> Result<()> {
    let path = dir.join("started.json");
    if path.exists() {
        let start: Value = serde_json::from_slice(&std::fs::read(path)?)?;
        let pid = start["pid"].as_i64().context("missing command pid")? as i32;
        let token = start["token"]
            .as_u64()
            .context("missing command identity")?;
        if start["process_tree"] == true {
            let mut tree = crate::process_tree::ProcessTree::load_with(
                host,
                dir,
                crate::process_tree::Identity::new(pid, token),
            )
            .context("load process inventory")?;
            let deadline = Instant::now() + limit;
            loop {
                let error = match tree.kill().and_then(|()| tree.has_live()) {
                    Ok(false) => return Ok(()),
                    Ok(true) => anyhow::anyhow!("live tracked processes remain"),
                    Err(e) => e,
                };
                if Instant::now() >= deadline {
                    return Err(error.context(format!(
                        "unresolved process tree {pid}; refusing to release reservation until cleanup is confirmed"
                    )));
                }
                std::thread::sleep(Duration::from_millis(20));
            }
        }
        if native::same_process(pid, token) {
            native::kill_group(pid)?;
        }
        let deadline = Instant::now() + limit;
        while native::group_has_live(pid, None)? {
            ensure!(Instant::now()<deadline,"unresolved live group {pid}; refusing to release reservation until cleanup is confirmed");
            std::thread::sleep(Duration::from_millis(20));
        }
    }
    Ok(())
}

/// Replace a terminal job's environment values in the database and spec.json,
/// keeping the names. Nothing can still need them: the supervisor reads
/// spec.json before its launch gate, which only `launch` opens, and `__exec`
/// inherits its environment from the supervisor rather than rereading
/// spec.json. Failures are logged; privacy cleanup must not stop the daemon.
pub(super) fn redact_job(store: &dyn JobStore, dir: &Path, id: &str) {
    // A finished job's source is not needed again; only an attempt still to run would.
    let _ = std::fs::remove_file(dir.join(crate::source::ARCHIVE));
    let result = store.redact_context(id).and_then(|()| {
        let path = dir.join("spec.json");
        let raw = match std::fs::read(&path) {
            Ok(raw) => raw,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e.into()),
        };
        let mut spec: RunSpec = serde_json::from_slice(&raw)?;
        if spec.context.redact_env() {
            native::atomic_json(&path, &spec)?;
        }
        Ok(())
    });
    if let Err(e) = result {
        eprintln!("job {id}: environment redaction failed: {e:#}");
    }
}

/// Startup sweep: also covers jobs that finished under a daemon without redaction.
pub(super) fn redact_finished(store: &dyn JobStore, state: &Path, jobs: &[Job]) {
    for j in jobs.iter().filter(|j| j.terminal()) {
        redact_job(store, &state.join("jobs").join(&j.id), &j.id);
    }
    if let Err(e) = store.checkpoint() {
        eprintln!("database checkpoint failed: {e:#}");
    }
}

/// Settle one job left active by a previous daemon.
pub(super) fn recover_job<H: crate::process_tree::Host>(
    host: H,
    j: &Job,
    dir: &Path,
    limit: Duration,
) -> Result<Outcome> {
    if let (Some(pid), Some(token)) = (j.helper_pid, j.helper_token) {
        let deadline = Instant::now() + limit;
        while native::same_process(pid, token) && native::is_live(pid) {
            ensure!(
                Instant::now() < deadline,
                "previous supervisor {pid} still running; its cleanup is not confirmed"
            );
            std::thread::sleep(Duration::from_millis(20));
        }
    }
    let result = read_result(dir);
    if let Ok(Some(outcome)) = result {
        return Ok(outcome);
    }
    cleanup_unfinished_with(host, dir, limit)?;
    Ok(Outcome::interrupted(&match result {
        Err(e) => format!("execution may have started before daemon interruption; not rerun; supervisor result unusable: {e:#}"),
        _ => "execution may have started before daemon interruption; not rerun".into(),
    }))
}

/// One job's unconfirmed cleanup must not stop the daemon: that job becomes
/// terminal with its reservation quarantined and startup continues.
pub(super) fn recover<H: crate::process_tree::Host + Clone>(
    host: &H,
    store: &dyn JobStore,
    jobs: &mut [Job],
    state: &Path,
    limit: Duration,
) -> Result<()> {
    for j in jobs.iter_mut().filter(|j| j.active()) {
        let dir = state.join("jobs").join(&j.id);
        let (outcome, helper) = match recover_job(host.clone(), j, &dir, limit) {
            Ok(outcome) => (outcome, (None, None)),
            Err(e) => {
                eprintln!(
                    "job {}: recovery cleanup unresolved; reservation quarantined: {e:#}",
                    j.id
                );
                j.reservation_quarantined = true;
                // Keep a live previous supervisor's identity so retries wait for it.
                (
                    Outcome::interrupted(&quarantine_message(&e)),
                    (j.helper_pid, j.helper_token),
                )
            }
        };
        j.state = outcome.state;
        j.stats = outcome.stats.clone();
        j.outcome = Some(outcome);
        (j.helper_pid, j.helper_token) = helper;
        store.save(j)?;
    }
    Ok(())
}

#[cfg(test)]
mod recovery_tests {
    use super::*;
    use crate::process_tree::fake::{FakeHost, Proc};

    fn job(store: &mut Store, dir: &Path, id: &str) -> Job {
        let mut j = Job {
            id: id.into(),
            sequence: 0,
            state: JobState::Running,
            emergency: false,
            requested_timeout_ms: 1000,
            queue_limit_ms: 1000,
            max_memory_bytes: 1 << 30,
            submitted_at_ms: 0,
            started_at_ms: Some(0),
            cancellation_requested: false,
            stats: Default::default(),
            outcome: None,
            helper_pid: None,
            helper_token: None,
            memory: Default::default(),
            reservation_quarantined: false,
            source: None,
            stall: Default::default(),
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
        };
        let ctx = crate::model::Context {
            command: CommandSpec::Exec {
                argv: vec!["/usr/bin/true".into()],
            },
            cwd: dir.to_str().unwrap().into(),
            env: Default::default(),
            umask: None,
        };
        store.insert(&mut j, id, &ctx).unwrap();
        native::private_dir(&dir.join("jobs").join(id)).unwrap();
        j
    }
    fn started(dir: &Path, id: &str, journal: &str) {
        let job = dir.join("jobs").join(id);
        std::fs::write(
            job.join("started.json"),
            r#"{"pid":1000,"token":100,"process_tree":true}"#,
        )
        .unwrap();
        std::fs::write(job.join("processes.json"), journal).unwrap();
    }

    /// The 2026-10-20 crash loop: one job's tracked PIDs were reused by
    /// root-owned daemons and every daemon start exited 2.
    #[test]
    fn one_unresolved_job_is_quarantined_and_startup_continues() {
        let tmp = tempfile::tempdir().unwrap();
        native::private_dir(&tmp.path().join("state")).unwrap();
        let state = tmp.path().join("state");
        native::private_dir(&state.join("jobs")).unwrap();
        let mut store = Store::open(&state.join("jobs.sqlite")).unwrap();
        let mut jobs = vec![
            job(&mut store, &state, "stuck"),
            job(&mut store, &state, "replaced"),
            job(&mut store, &state, "never-started"),
        ];
        // Version-1 identities and no usable start bound: undecidable.
        started(
            &state,
            "stuck",
            r#"{"version":1,"root":{"pid":1000,"token":100},"members":[{"pid":1000,"token":100},{"pid":2789,"token":200}]}"#,
        );
        // Version-2 identity whose PID now holds a later-started root daemon.
        started(
            &state,
            "replaced",
            r#"{"version":2,"root":{"pid":1000,"token":100},"members":[{"pid":1000,"token":100},{"pid":2790,"token":300,"origin":{"start_us":3000,"uid":501}}]}"#,
        );
        let host = FakeHost::default();
        host.insert(
            2789,
            Proc::Foreign {
                start_us: 9_000_000,
                uid: 0,
            },
        );
        host.insert(
            2790,
            Proc::Foreign {
                start_us: 9_500_000,
                uid: 0,
            },
        );

        recover(&host, &store, &mut jobs, &state, Duration::ZERO).unwrap();

        let stuck = &jobs[0];
        assert_eq!(stuck.state, JobState::Interrupted);
        assert!(stuck.terminal() && stuck.holds_reservation());
        let message = stuck.outcome.as_ref().unwrap().message.clone().unwrap();
        assert!(message.contains("cleanup unresolved"), "{message}");
        assert!(message.contains("pid 2789"), "{message}");
        for j in &jobs[1..] {
            assert_eq!(j.state, JobState::Interrupted);
            assert!(!j.holds_reservation(), "{}", j.id);
        }
        assert!(
            host.signals().is_empty(),
            "foreign processes were signalled"
        );
        // Durable: a restarted daemon sees the same terminal, quarantined job.
        let reloaded = store.jobs().unwrap();
        assert!(reloaded[0].reservation_quarantined && reloaded[0].terminal());
        assert!(!reloaded[1].reservation_quarantined);
    }

    #[test]
    fn quarantine_releases_only_after_confirmed_cleanup_and_blocks_prune() {
        let tmp = tempfile::tempdir().unwrap();
        let state = tmp.path().to_path_buf();
        native::private_dir(&state.join("jobs")).unwrap();
        let mut store = Store::open(&state.join("jobs.sqlite")).unwrap();
        let mut j = job(&mut store, &state, "q");
        j.state = JobState::Interrupted;
        let mut o = Outcome::interrupted("fixture");
        o.finished_at_ms = 0;
        j.outcome = Some(o);
        j.reservation_quarantined = true;
        store.save(&j).unwrap();
        let mut s = Server {
            cfg: Config::resolve(Default::default(), 2, 8 << 30).unwrap(),
            config_path: None,
            state: state.clone(),
            store: Box::new(store),
            jobs: vec![j],
            runners: HashMap::new(),
            maintenance: MaintenanceMode::Running,
            scheduling: json!({}),
            power: Default::default(),
            sessions: HashMap::new(),
            facts: Default::default(),
            pipeline: std::rc::Rc::new(Pipeline::local(
                &Config::resolve(Default::default(), 2, 8 << 30).unwrap(),
            )),
            peaks: Default::default(),
            pool_ticks: HashMap::new(),
            prober_started: false,
            probes: Default::default(),
        };
        s.prune().unwrap();
        assert_eq!(s.jobs.len(), 1, "quarantined job must not be pruned");
        // No started.json: nothing ever ran, so cleanup is confirmed.
        s.retry_quarantined().unwrap();
        assert!(!s.jobs[0].reservation_quarantined);
        assert!(!s.store.jobs().unwrap()[0].reservation_quarantined);
    }
}
