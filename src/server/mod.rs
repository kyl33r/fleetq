use crate::{
    config::Config,
    model::*,
    native,
    pipeline::{HostView, Pipeline},
    scheduler,
    store::{JobStore, Store},
};
use anyhow::{ensure, Context as _, Result};
use base64::Engine;
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, HashMap},
    fs::File,
    io::{Read, Seek, SeekFrom, Write},
    os::{
        fd::AsRawFd,
        unix::{
            fs::{FileTypeExt, PermissionsExt},
            net::{UnixListener, UnixStream},
        },
    },
    path::{Path, PathBuf},
    process::{Child, ChildStdin, ChildStdout, Command, Stdio},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

mod checks;
mod handlers;
mod lifecycle;
mod placement;
mod pool;
mod probes;
mod recovery;
mod workspaces;
use recovery::*;
pub use workspaces::GC_OFF;

const REQUEST_LIMIT: usize = 4 * 1024 * 1024;
struct Runner {
    child: Child,
    control: ChildStdin,
    events: ChildStdout,
    buffer: Vec<u8>,
    log_truncated: [bool; 2],
}
struct Peer {
    socket: UnixStream,
    input: Vec<u8>,
    output: Vec<u8>,
    sent: usize,
    handled: bool,
    born: Instant,
    /// A request whose slow part (a check's git work, a host's registry) runs on a worker thread.
    pending: Option<std::sync::mpsc::Receiver<Result<Deferred>>>,
}
/// What a worker thread hands back to the loop.
enum Deferred {
    /// A check ready to queue.
    Check(Box<checks::PreparedCheck>),
    /// A submission whose source is packed.
    Submit(Box<Request>, crate::source::Packed),
    /// The finished answer.
    Done(Value),
}
pub struct Server {
    cfg: Config,
    config_path: Option<PathBuf>,
    state: PathBuf,
    store: Box<dyn JobStore>,
    jobs: Vec<Job>,
    runners: HashMap<String, Runner>,
    maintenance: MaintenanceMode,
    scheduling: Value,
    power: crate::power::PowerProfile,
    /// Last heartbeat per session, in wall-clock ms.
    sessions: HashMap<String, u64>,
    facts: crate::hosts::FactCache,
    pipeline: std::rc::Rc<Pipeline>,
    /// Peak memory of past runs, for what a shared pool expects of the next one.
    peaks: crate::memory::PeakHistory,
    pool_ticks: HashMap<String, pool::PoolTick>,
    prober_started: bool,
    probes: crate::probe::Probes,
}
impl Server {
    /// Keep host facts fresh when placement or a shared pool reads them.
    fn start_prober(&mut self) {
        let wanted = self.cfg.probe_hosts || self.cfg.hosts.iter().any(|h| h.shared());
        if wanted && !self.prober_started {
            self.facts.spawn_prober(self.state.join("jobs"));
            self.prober_started = true;
        }
    }
    /// Start the slow part of a check or registry request on a worker thread.
    fn defer(&mut self, request: Request) -> Result<std::sync::mpsc::Receiver<Result<Deferred>>> {
        let (tx, rx) = std::sync::mpsc::channel();
        match request {
            Request::Submit {
                source: Some(ref source),
                ref context,
                ..
            } => {
                if self.maintenance != MaintenanceMode::Running {
                    return Err(MaintenanceError.into());
                }
                let (cwd, source) = (PathBuf::from(&context.cwd), source.clone());
                let staging = self.source_staging();
                std::thread::spawn(move || {
                    let packed = crate::source::pack(&cwd, &source, &staging);
                    let _ = tx.send(packed.map(|p| Deferred::Submit(Box::new(request), p)));
                });
            }
            Request::Disk { host, action } => {
                let call = self.begin_disk(host, action)?;
                std::thread::spawn(move || {
                    let _ = tx.send(workspaces::run_disk(call).map(Deferred::Done));
                });
            }
            Request::Probe {
                host,
                argv,
                session,
            } => {
                let call = self.begin_probe(host, argv, session)?;
                std::thread::spawn(move || {
                    let _ = tx.send(call.run().map(Deferred::Done));
                });
            }
            request => {
                let call = self.begin_check(request)?;
                let repos = self.cfg.repos.clone();
                let config = self.config_path.clone();
                std::thread::spawn(move || {
                    let prepared = checks::prepare_check(&repos, config.as_deref(), call);
                    let _ = tx.send(prepared.map(|c| Deferred::Check(Box::new(c))));
                });
            }
        }
        Ok(rx)
    }
    fn update_power(&mut self) {
        self.power.poll();
        self.power.update(
            self.cfg.performance_while_running,
            self.cfg.performance_while_running
                && (!self.runners.is_empty()
                    || self
                        .jobs
                        .iter()
                        .any(|j| j.active() || j.reservation_quarantined)),
        );
    }
    fn maintenance_status(&self) -> Value {
        let active = self.jobs.iter().filter(|j| j.active()).count();
        let queued = self.jobs.iter().filter(|j| j.queued()).count();
        let ready = self.maintenance != MaintenanceMode::Running
            && active == 0
            && self.runners.is_empty()
            && (self.maintenance == MaintenanceMode::Paused || queued == 0);
        json!({"mode":self.maintenance,"phase":if self.maintenance == MaintenanceMode::Running {"running"} else if ready {"drained"} else {"draining"},
            "admission_open":self.maintenance == MaintenanceMode::Running,
            "dispatch_open":self.maintenance != MaintenanceMode::Paused,
            "active_jobs":active,"active_runners":self.runners.len(),"queued_jobs":queued,
            "ready_to_restart":ready})
    }
    fn estimates(&self) -> HashMap<String, scheduler::Estimate> {
        if self.maintenance == MaintenanceMode::Paused {
            HashMap::new()
        } else {
            scheduler::estimates(&self.jobs, &self.cfg, self.now())
        }
    }
    /// All *_at_ms values are Unix wall-clock milliseconds. A sleep-excluding
    /// monotonic offset would drift behind started_at_ms across system sleep.
    fn now(&self) -> u64 {
        wall_ms()
    }
    fn dir(&self, id: &str) -> PathBuf {
        self.state.join("jobs").join(id)
    }
    fn index(&self, id: &str) -> Result<usize> {
        self.jobs
            .iter()
            .position(|j| j.id == id)
            .context("job not found")
    }
    fn snapshot(&self, id: &str) -> Result<Value> {
        let j = &self.jobs[self.index(id)?];
        let estimates = if j.terminal() {
            HashMap::new()
        } else {
            self.estimates()
        };
        let mut v = j.public_view()?;
        v["snapshot_at_ms"] = json!(self.now());
        v["maintenance"] = self.maintenance_status();
        v["memory_metric"] = json!(native::MEMORY_METRIC);
        v["elapsed_ms"] = json!(j
            .outcome
            .as_ref()
            .map(|o| o.elapsed_ms)
            .or_else(|| j.started_at_ms.map(|s| self.now().saturating_sub(s))));
        v["estimate"] = serde_json::to_value(estimates.get(id))?;
        v["queue"] = json!(if j.emergency {
            "emergency".into()
        } else {
            format!("{}ms", j.queue_limit_ms)
        });
        v["logs"] = json!({"stdout_available":self.dir(id).join("stdout").exists(),"stderr_available":self.dir(id).join("stderr").exists()});
        if j.queued() {
            // Jobs ahead: more urgent, or as urgent and submitted earlier.
            let ahead = self
                .jobs
                .iter()
                .filter(|o| o.queued() && (o.priority, o.sequence) < (j.priority, j.sequence))
                .count();
            v["position"] = json!(ahead + 1);
        }
        let mut summary = self.status_line(j, &v);
        if let Some(stage) = j
            .active()
            .then(|| crate::remote::read_stage(&self.dir(id)))
            .flatten()
        {
            if stage.stage != "supervise" {
                let secs = wall_ms().saturating_sub(stage.since_ms) / 1000;
                summary.push_str(&format!(", {} to {} for {secs}s", stage.stage, stage.host));
                if let Some(bytes) = stage.bundle_bytes {
                    summary.push_str(&format!(" (bundle {:.1} MB)", bytes as f64 / 1e6));
                }
            }
            v["stage"] = serde_json::to_value(stage)?;
        }
        v["summary"] = json!(summary);
        Ok(v)
    }
    /// One quotable line: what, state, where, and for waiting work its position and ETA.
    fn status_line(&self, j: &Job, v: &Value) -> String {
        let what = j.kind().trim_start_matches("check:");
        let host = j
            .host
            .as_deref()
            .map(|h| format!(" on {h}"))
            .unwrap_or_default();
        let eta = v["estimate"]["historical"]["finish_at_ms"]
            .as_u64()
            .map(|t| t.saturating_sub(self.now()) / 1000);
        if let Some(p) = &j.memory.paused {
            return format!(
                "{what} paused ({}, since {}){host}",
                p.reason,
                native::local_hh_mm(p.at_ms)
            );
        }
        match (j.state, v["position"].as_u64(), eta) {
            (JobState::Queued, Some(p), Some(s)) => format!("{what} queued #{p}, eta {}", human(s)),
            (JobState::Queued, Some(p), None) => format!("{what} queued #{p}"),
            (s, _, Some(e)) if s.is_active() => format!("{what} {s}{host}, eta {}", human(e)),
            (s, _, _) => format!("{what} {s}{host}"),
        }
    }
}

fn queue_estimate(
    jobs: &[Job],
    estimates: &HashMap<String, scheduler::Estimate>,
    belongs: impl Fn(&Job) -> bool,
) -> Value {
    let queued_head = jobs
        .iter()
        .filter(|j| j.queued() && belongs(j))
        .min_by_key(|j| j.sequence);
    let last_historical = jobs
        .iter()
        .filter(|j| !j.terminal() && belongs(j))
        .filter_map(|j| estimates.get(&j.id).map(|e| e.historical.finish_at_ms))
        .max();
    let last_budget = jobs
        .iter()
        .filter(|j| !j.terminal() && belongs(j))
        .filter_map(|j| estimates.get(&j.id).map(|e| e.budget.finish_at_ms))
        .max();
    json!({"next_queued_job":queued_head.map(|j|&j.id),
        "next_start_historical_at_ms":queued_head.and_then(|j|estimates.get(&j.id).map(|e|e.historical.start_at_ms)),
        "last_finish_historical_at_ms":last_historical,"last_finish_budget_at_ms":last_budget,
        "assumptions":"No future submissions, cancellations, configuration changes, or cleanup delays; not a guarantee."})
}

/// The response for a handled request. A database error stops the daemon instead.
fn respond(result: Result<Value>) -> Result<Response> {
    match result {
        Ok(v) => Ok(Response::success(v)),
        Err(e) if e.chain().any(|e| e.is::<rusqlite::Error>()) => Err(e),
        Err(e) => {
            let code = if e.is::<MaintenanceError>() {
                "maintenance"
            } else if e.is::<crate::probe::Refused>() {
                "probe_refused"
            } else {
                "request_failed"
            };
            Ok(Response::error(code, format!("{e:#}")))
        }
    }
}

/// Handle one request, reporting any that holds the daemon's loop for more than 2 s.
fn timed(s: &mut Server, request: Request, raw: &[u8]) -> Result<Value> {
    let started = Instant::now();
    let result = s.handle(request);
    if started.elapsed() > Duration::from_secs(2) {
        let op = serde_json::from_slice::<Value>(raw)
            .ok()
            .and_then(|v| v["op"].as_str().map(String::from))
            .unwrap_or_default();
        eprintln!(
            "fleetq: slow request {op}: {} ms",
            started.elapsed().as_millis()
        );
    }
    result
}

pub fn reconcile(jobs: &mut [Job], cfg: &Config) -> Result<()> {
    // With hosts, a queued job needs to fit one of them, not this machine: placement checks
    // each host's budget (a host without memory_cap is probed later, so it never refuses).
    let budget = if cfg.hosts.is_empty() {
        cfg.memory_cap_bytes
    } else {
        cfg.hosts
            .iter()
            .map(|h| {
                match h
                    .pool
                    .as_ref()
                    .filter(|_| h.shared())
                    .or(h.memory_cap.as_ref())
                {
                    Some(c) => crate::config::bytes(c).unwrap_or(0),
                    // A pool sized from physical memory: placement decides.
                    None if h.shared() && !cfg.memory_cap_configured => u64::MAX,
                    None if h.is_local() => cfg.memory_cap_bytes,
                    // Probed later: placement decides. Not probed: placement gives it nothing.
                    None if cfg.probe_hosts => u64::MAX,
                    None => 0,
                }
            })
            .max()
            .unwrap_or(cfg.memory_cap_bytes)
    };
    for j in jobs.iter_mut().filter(|j| j.queued()) {
        ensure!(
            j.max_memory_bytes <= budget,
            "queued job {} exceeds new memory budget",
            j.id
        );
        if !cfg.queues_ms.contains(&j.queue_limit_ms) {
            j.queue_limit_ms = cfg
                .route(j.requested_timeout_ms)
                .with_context(|| format!("cannot reassign queued job {}", j.id))?;
        }
    }
    Ok(())
}
/// Labels and session ids are short printable tokens.
fn validate_tags(labels: &[String], session: Option<&str>) -> Result<()> {
    ensure!(labels.len() <= 32, "at most 32 labels");
    for t in labels.iter().map(String::as_str).chain(session) {
        ensure!(
            !t.is_empty() && t.len() <= 128 && t.chars().all(|c| c.is_ascii_graphic()),
            "labels and sessions must be 1..128 printable ASCII characters without spaces"
        );
    }
    Ok(())
}

fn validate_context(ctx: &Context) -> Result<()> {
    ensure!(ctx.umask.is_none_or(|m| m <= 0o777), "invalid umask");
    ensure!(
        Path::new(&ctx.cwd).is_absolute() && Path::new(&ctx.cwd).is_dir(),
        "cwd must be an existing absolute directory"
    );
    match &ctx.command {
        CommandSpec::Exec { argv } => ensure!(
            !argv.is_empty() && !argv[0].is_empty() && argv.iter().all(|a| !a.contains('\0')),
            "invalid argv"
        ),
        CommandSpec::Shell { command, shell } => ensure!(
            !command.is_empty()
                && !command.contains('\0')
                && Path::new(shell).is_absolute()
                && !shell.contains('\0'),
            "shell must be absolute; command must be nonempty and NUL-free"
        ),
    }
    for (k, v) in &ctx.env {
        crate::config::validate_env(k, v)?;
    }
    Ok(())
}

fn human(secs: u64) -> String {
    if secs >= 90 {
        format!("{} min", (secs + 30) / 60)
    } else {
        format!("{secs}s")
    }
}

pub fn run(
    config_path: Option<PathBuf>,
    state: PathBuf,
    socket: PathBuf,
    start_paused: bool,
) -> Result<()> {
    native::private_dir(&native::runtime_dir())?;
    let _lock = native::lock(&native::runtime_dir().join("daemon.lock"))?;
    native::private_dir(&state)?;
    let state = std::fs::canonicalize(state)?;
    native::private_dir(&state.join("jobs"))?;
    // Sources packed for submissions a stopped daemon never queued.
    let _ = std::fs::remove_dir_all(state.join("sources"));
    let parent = socket.parent().context("socket needs a parent")?;
    ensure!(
        parent.is_dir() && std::fs::metadata(parent)?.permissions().mode() & 0o077 == 0,
        "socket parent must be a private directory"
    );
    if socket.exists() {
        ensure!(
            std::fs::symlink_metadata(&socket)?.file_type().is_socket(),
            "refusing to replace non-socket path"
        );
        std::fs::remove_file(&socket)?;
    }
    let listener = UnixListener::bind(&socket)?;
    listener.set_nonblocking(true)?;
    std::fs::set_permissions(&socket, std::fs::Permissions::from_mode(0o600))?;
    struct SocketGuard(PathBuf);
    impl Drop for SocketGuard {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.0);
        }
    }
    let _socket_guard = SocketGuard(socket.clone());
    let cfg = Config::load(config_path.as_deref())?;
    cfg.warn();
    let mut store = Store::open(&state.join("jobs.sqlite"))?;
    if start_paused {
        store.set_maintenance(MaintenanceMode::Paused)?;
    }
    let maintenance = store.maintenance()?;
    let mut jobs = store.jobs()?;
    recover(
        &crate::process_tree::Native,
        &store,
        &mut jobs,
        &state,
        RECOVERY_CLEANUP_LIMIT,
    )?;
    // Recovery ended every run of the previous daemon, the paused ones too.
    for j in &mut jobs {
        j.memory.paused = None;
    }
    reconcile(&mut jobs, &cfg)?;
    store.save_many(&jobs)?;
    redact_finished(&store, &state, &jobs);
    let pipeline = std::rc::Rc::new(Pipeline::with_rules(&cfg));
    let mut s = Server {
        cfg,
        config_path,
        state,
        store: Box::new(store),
        jobs,
        runners: HashMap::new(),
        maintenance,
        scheduling: native::scheduling_diagnostics(),
        power: Default::default(),
        sessions: HashMap::new(),
        facts: Default::default(),
        pipeline,
        peaks: Default::default(),
        pool_ticks: HashMap::new(),
        prober_started: false,
        probes: Default::default(),
    };
    s.load_peaks();
    s.facts.set_hosts(s.cfg.hosts.clone());
    s.start_prober();
    s.facts.spawn_scanner(
        s.state.clone(),
        Duration::from_millis(s.cfg.disk_scan_ms),
        socket.clone(),
    );
    let stop = Arc::new(AtomicBool::new(false));
    for sig in [libc::SIGINT, libc::SIGTERM] {
        signal_hook::flag::register(sig, stop.clone())?;
    }
    let mut peers = Vec::<Peer>::new();
    let mut next_prune = Instant::now();
    let mut stopping = false;
    eprintln!(
        "fleetq ready: {} ({} runners, {} bytes budget)",
        socket.display(),
        s.cfg.runners,
        s.cfg.memory_cap_bytes
    );
    loop {
        if stop.load(Ordering::Relaxed) && !stopping {
            stopping = true;
            for r in s.runners.values_mut() {
                let _ = r.control.write_all(b"S");
            }
        }
        s.reap()?;
        s.expire_sessions()?;
        s.power.poll();
        if !stopping {
            s.pool_tick()?;
            s.watch_pools();
        }
        if stopping {
            if s.runners.is_empty() {
                break;
            }
        } else {
            s.dispatch()?;
        }
        if Instant::now() >= next_prune {
            s.prune()?;
            s.retry_quarantined()?;
            s.checkpoint();
            next_prune = Instant::now() + Duration::from_secs(60);
        }
        if !stopping {
            loop {
                match listener.accept() {
                    Ok((stream, _)) => {
                        if peers.len() >= 128 {
                            drop(stream);
                            continue;
                        }
                        let uid = native::peer_uid(stream.as_raw_fd())?;
                        if uid != unsafe { libc::geteuid() } {
                            continue;
                        }
                        stream.set_nonblocking(true)?;
                        peers.push(Peer {
                            socket: stream,
                            input: Vec::new(),
                            output: Vec::new(),
                            sent: 0,
                            handled: false,
                            born: Instant::now(),
                            pending: None,
                        });
                    }
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                    Err(e) => return Err(e.into()),
                }
            }
        }
        let mut keep = Vec::new();
        for mut p in peers.drain(..) {
            let mut closed = false;
            if !p.handled && p.pending.is_none() {
                let mut buf = [0u8; 16384];
                for _ in 0..16 {
                    match p.socket.read(&mut buf) {
                        Ok(0) => {
                            closed = true;
                            break;
                        }
                        Ok(n) => {
                            p.input.extend_from_slice(&buf[..n]);
                            if p.input.contains(&b'\n') || p.input.len() > REQUEST_LIMIT {
                                break;
                            }
                        }
                        Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                        Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                        Err(_) => {
                            closed = true;
                            break;
                        }
                    }
                }
                // A peer gets 10 s to send a whole request; one that did is always answered,
                // even after a slow loop.
                if !p.input.contains(&b'\n') && p.born.elapsed() > Duration::from_secs(10) {
                    continue;
                }
                let response = if p.input.len() > REQUEST_LIMIT {
                    Some(Response::error("too_large", "request exceeds 4MiB"))
                } else if let Some(end) = p.input.iter().position(|b| *b == b'\n') {
                    Some(match serde_json::from_slice::<Envelope>(&p.input[..end]) {
                        Ok(e) if e.version != 1 => {
                            Response::error("version_mismatch", "supported version is 1")
                        }
                        // A check's git work and a host's registry go to a worker; the peer
                        // is answered when done.
                        Ok(e)
                            if matches!(
                                e.request,
                                Request::Check { .. }
                                    | Request::Disk { .. }
                                    | Request::Probe { .. }
                                    | Request::Submit {
                                        source: Some(_),
                                        ..
                                    }
                            ) =>
                        {
                            match s.defer(e.request) {
                                Ok(rx) => {
                                    p.pending = Some(rx);
                                    p.input.clear();
                                    keep.push(p);
                                    continue;
                                }
                                Err(e) => respond(Err(e))?,
                            }
                        }
                        Ok(e) => respond(timed(&mut s, e.request, &p.input[..end]))?,
                        Err(e) => Response::error("invalid_request", e.to_string()),
                    })
                } else {
                    None
                };
                if let Some(response) = response {
                    p.output = serde_json::to_vec(&response)?;
                    p.output.push(b'\n');
                    p.input.clear();
                    p.handled = true;
                }
            }
            if let Some(rx) = &p.pending {
                let done = match rx.try_recv() {
                    Ok(done) => Some(done.and_then(|d| match d {
                        Deferred::Check(c) => s.finish_check(*c),
                        Deferred::Submit(r, packed) => s.submit(*r, Some(packed)),
                        Deferred::Done(v) => Ok(v),
                    })),
                    Err(std::sync::mpsc::TryRecvError::Empty) => None,
                    Err(std::sync::mpsc::TryRecvError::Disconnected) => {
                        Some(Err(anyhow::anyhow!("the request's worker stopped")))
                    }
                };
                if let Some(result) = done {
                    p.output = serde_json::to_vec(&respond(result)?)?;
                    p.output.push(b'\n');
                    p.handled = true;
                    p.pending = None;
                    // The peer waited for the worker; its time to read the answer starts now.
                    p.born = Instant::now();
                }
            }
            if p.handled {
                match p.socket.write(&p.output[p.sent..]) {
                    Ok(0) => closed = true,
                    Ok(n) => p.sent += n,
                    Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => {}
                    Err(_) => closed = true,
                }
                if p.sent == p.output.len() {
                    closed = true;
                }
            }
            // An answered peer that never reads its response does not keep a slot forever.
            if p.handled && p.born.elapsed() > Duration::from_secs(60) {
                closed = true;
            }
            if !closed {
                keep.push(p);
            }
        }
        peers = keep;
        if !stopping {
            s.dispatch()?;
        }
        s.update_power();
        // Sleep in the kernel. Active-job sampling/deadlines happen in supervisors.
        let mut fds = vec![libc::pollfd {
            fd: if stopping { -1 } else { listener.as_raw_fd() },
            events: libc::POLLIN,
            revents: 0,
        }];
        if let Some(fd) = s.power.pollfd() {
            fds.push(fd);
        }
        for p in &peers {
            fds.push(libc::pollfd {
                fd: p.socket.as_raw_fd(),
                events: if p.handled {
                    libc::POLLOUT
                } else {
                    libc::POLLIN
                },
                revents: 0,
            });
        }
        for r in s.runners.values() {
            fds.push(libc::pollfd {
                fd: r.events.as_raw_fd(),
                events: libc::POLLIN,
                revents: 0,
            });
        }
        unsafe {
            libc::poll(
                fds.as_mut_ptr(),
                fds.len() as _,
                if peers.is_empty() { 1000 } else { 20 },
            )
        };
    }
    Ok(())
}

#[cfg(test)]
mod maintenance_tests {
    use super::*;

    fn server(dir: &Path) -> Server {
        Server {
            cfg: Config::resolve(Default::default(), 2, 8 << 30).unwrap(),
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
            pipeline: std::rc::Rc::new(Pipeline::local(
                &Config::resolve(Default::default(), 2, 8 << 30).unwrap(),
            )),
            peaks: Default::default(),
            pool_ticks: HashMap::new(),
            prober_started: false,
            probes: Default::default(),
        }
    }
    /// A daemon configured to accept credentials (allow_secret_env), where
    /// redaction of finished jobs is the remaining protection.
    fn secret_server(dir: &Path) -> Server {
        let mut s = server(dir);
        s.cfg.env_policy = crate::env::EnvPolicy::new(&["API_KEY".into()], true);
        s
    }
    fn submit(dir: &Path, token: &str) -> Request {
        Request::Submit {
            token: token.into(),
            context: crate::model::Context {
                command: CommandSpec::Exec {
                    argv: vec!["/usr/bin/true".into()],
                },
                cwd: dir.to_str().unwrap().into(),
                env: Default::default(),
                umask: None,
            },
            timeout_ms: Some(1000),
            max_memory_bytes: Some(1024),
            emergency: false,
            env_overrides: Default::default(),
            priority: Default::default(),
            labels: Vec::new(),
            session: None,
            keep: false,
            retry: None,
            memory_mode: None,
            stall_class: None,
            source: None,
        }
    }
    fn submit_in(dir: &Path, token: &str, session: &str, keep: bool) -> Request {
        match submit(dir, token) {
            Request::Submit {
                token,
                context,
                timeout_ms,
                max_memory_bytes,
                emergency,
                env_overrides,
                priority,
                labels,
                ..
            } => Request::Submit {
                token,
                context,
                timeout_ms,
                max_memory_bytes,
                emergency,
                env_overrides,
                priority,
                labels,
                session: Some(session.into()),
                keep,
                retry: None,
                memory_mode: None,
                stall_class: None,
                source: None,
            },
            _ => unreachable!(),
        }
    }
    #[test]
    fn cancel_session_withdraws_only_that_sessions_jobs() {
        let tmp = tempfile::tempdir().unwrap();
        let mut s = server(tmp.path());
        s.handle(submit_in(tmp.path(), "a1", "agent-a", false))
            .unwrap();
        s.handle(submit_in(tmp.path(), "a2", "agent-a", false))
            .unwrap();
        s.handle(submit_in(tmp.path(), "b1", "agent-b", false))
            .unwrap();
        let r = s
            .handle(Request::CancelSession {
                session: "agent-a".into(),
            })
            .unwrap();
        assert_eq!(r["cancelled"].as_array().unwrap().len(), 2);
        let states: Vec<_> = s.jobs.iter().map(|j| j.state).collect();
        assert_eq!(
            states,
            [JobState::Cancelled, JobState::Cancelled, JobState::Queued]
        );
    }
    #[test]
    fn a_silent_session_expires_but_a_heartbeat_keeps_it() {
        let tmp = tempfile::tempdir().unwrap();
        let mut s = server(tmp.path());
        s.cfg.session_ttl_ms = 60_000;
        s.handle(submit_in(tmp.path(), "q", "quiet", false))
            .unwrap();
        s.handle(submit_in(tmp.path(), "l", "live", false)).unwrap();
        // Both sessions were last seen 2 minutes ago; only "live" heartbeats now.
        for seen in s.sessions.values_mut() {
            *seen -= 120_000;
        }
        s.handle(Request::Heartbeat {
            session: "live".into(),
        })
        .unwrap();
        s.expire_sessions().unwrap();
        assert_eq!(s.jobs[0].state, JobState::Cancelled);
        assert_eq!(s.jobs[1].state, JobState::Queued);
        assert!(!s.sessions.contains_key("quiet"));
    }
    #[test]
    fn caller_secrets_never_reach_the_store() {
        let tmp = tempfile::tempdir().unwrap();
        let mut s = server(tmp.path());
        let secret = "sk-live-0123456789abcdefSECRETVALUE";
        let Request::Submit {
            token,
            mut context,
            timeout_ms,
            max_memory_bytes,
            emergency,
            ..
        } = submit(tmp.path(), "env")
        else {
            unreachable!()
        };
        context.env = std::collections::BTreeMap::from([
            ("PATH".into(), "/usr/bin:/bin".into()),
            ("OPENAI_API_KEY".into(), secret.into()),
            ("HOME".into(), secret.into()),
            ("UNRELATED".into(), "kept-out".into()),
        ]);
        s.handle(Request::Submit {
            token,
            context,
            timeout_ms,
            max_memory_bytes,
            emergency,
            env_overrides: Default::default(),
            priority: Default::default(),
            labels: Vec::new(),
            session: None,
            keep: false,
            retry: None,
            memory_mode: None,
            stall_class: None,
            source: None,
        })
        .unwrap();
        let refused = s.handle(Request::Submit {
            token: "override".into(),
            context: match submit(tmp.path(), "x") {
                Request::Submit { context, .. } => context,
                _ => unreachable!(),
            },
            timeout_ms: Some(1000),
            max_memory_bytes: Some(1024),
            emergency: false,
            env_overrides: std::collections::BTreeMap::from([(
                "DEPLOY_TOKEN".into(),
                secret.into(),
            )]),
            priority: Default::default(),
            labels: Vec::new(),
            session: None,
            keep: false,
            retry: None,
            memory_mode: None,
            stall_class: None,
            source: None,
        });
        assert!(refused.is_err());
        drop(s);
        let mut pending = vec![tmp.path().to_path_buf()];
        while let Some(path) = pending.pop() {
            if path.is_dir() {
                pending.extend(std::fs::read_dir(&path).unwrap().map(|e| e.unwrap().path()));
            } else {
                let bytes = std::fs::read(&path).unwrap();
                let text = String::from_utf8_lossy(&bytes);
                assert!(
                    !text.contains(secret),
                    "secret leaked into {}",
                    path.display()
                );
                assert!(
                    !text.contains("kept-out"),
                    "unlisted env leaked into {}",
                    path.display()
                );
            }
        }
    }
    #[test]
    fn drain_closes_admission_and_dispatch_but_preserves_identity() {
        let tmp = tempfile::tempdir().unwrap();
        let mut s = server(tmp.path());
        let first = s.handle(submit(tmp.path(), "t")).unwrap();
        let m = s.handle(Request::Drain { all: false }).unwrap();
        assert_eq!(m["ready_to_restart"], true);
        assert_eq!(m["queued_jobs"], 1);
        assert_eq!(s.store.maintenance().unwrap(), MaintenanceMode::Paused);
        s.dispatch().unwrap();
        assert_eq!(s.jobs[0].state, JobState::Queued);
        assert!(s.runners.is_empty());
        assert_eq!(
            s.handle(submit(tmp.path(), "t")).unwrap()["id"],
            first["id"]
        );
        assert!(s
            .handle(submit(tmp.path(), "new"))
            .unwrap_err()
            .is::<MaintenanceError>());
        assert_eq!(s.store.jobs().unwrap().len(), 1);
        assert!(s.snapshot(first["id"].as_str().unwrap()).unwrap()["estimate"].is_null());
        s.handle(Request::Drain { all: true }).unwrap();
        assert_eq!(s.maintenance_status()["ready_to_restart"], false);
        s.jobs[0].state = JobState::Running;
        s.handle(Request::Drain { all: false }).unwrap();
        assert_eq!(s.maintenance_status()["ready_to_restart"], false);
        s.jobs[0].state = JobState::Succeeded;
        assert_eq!(s.maintenance_status()["ready_to_restart"], true);
    }

    fn submit_with_secret(dir: &Path, token: &str) -> Request {
        let Request::Submit {
            token,
            mut context,
            timeout_ms,
            max_memory_bytes,
            emergency,
            ..
        } = submit(dir, token)
        else {
            unreachable!()
        };
        context
            .env
            .insert("API_KEY".into(), "exported-secret".into());
        Request::Submit {
            token,
            context,
            timeout_ms,
            max_memory_bytes,
            emergency,
            env_overrides: [("OVERRIDE_KEY".into(), "override-secret".into())].into(),
            priority: Default::default(),
            labels: Vec::new(),
            session: None,
            keep: false,
            retry: None,
            memory_mode: None,
            stall_class: None,
            source: None,
        }
    }
    fn assert_redacted(ctx: &crate::model::Context) {
        assert!(ctx.env.contains_key("API_KEY") && ctx.env.contains_key("OVERRIDE_KEY"));
        assert!(
            ctx.env.values().all(|v| v == REDACTED_ENV_VALUE),
            "{:?}",
            ctx.env
        );
    }

    #[test]
    fn queued_env_is_kept_until_cancel_before_run_redacts_it() {
        let tmp = tempfile::tempdir().unwrap();
        let mut s = secret_server(tmp.path());
        let id = s.handle(submit_with_secret(tmp.path(), "t")).unwrap()["id"]
            .as_str()
            .unwrap()
            .to_string();
        assert_eq!(
            s.store.context(&id).unwrap().env["API_KEY"],
            "exported-secret"
        );
        s.handle(Request::Cancel { id: id.clone() }).unwrap();
        assert_eq!(s.jobs[0].state, JobState::Cancelled);
        assert_redacted(&s.store.context(&id).unwrap());
    }

    #[test]
    fn launch_failure_redacts_env() {
        let tmp = tempfile::tempdir().unwrap();
        let mut s = secret_server(tmp.path());
        native::private_dir(&tmp.path().join("jobs")).unwrap();
        let id = s.handle(submit_with_secret(tmp.path(), "t")).unwrap()["id"]
            .as_str()
            .unwrap()
            .to_string();
        // A file where the job directory belongs fails launch before any spawn.
        std::fs::write(s.dir(&id), "not a directory").unwrap();
        s.dispatch().unwrap();
        assert_eq!(s.jobs[0].state, JobState::SpawnFailed);
        assert!(s.runners.is_empty());
        assert_redacted(&s.store.context(&id).unwrap());
    }

    /// Jobs finished under a daemon without redaction are scrubbed at startup;
    /// unfinished jobs keep the env their launch still needs.
    #[test]
    fn startup_sweep_redacts_only_terminal_jobs() {
        let tmp = tempfile::tempdir().unwrap();
        let mut s = secret_server(tmp.path());
        native::private_dir(&tmp.path().join("jobs")).unwrap();
        let mut ids = vec![];
        for token in ["done", "running", "queued"] {
            let id = s.handle(submit_with_secret(tmp.path(), token)).unwrap()["id"]
                .as_str()
                .unwrap()
                .to_string();
            let dir = s.dir(&id);
            native::private_dir(&dir).unwrap();
            let spec = RunSpec {
                id: id.clone(),
                context: s.store.context(&id).unwrap(),
                timeout_ms: 1000,
                memory_bytes: 1024,
                monitor_ms: 100,
                log_cap_bytes: 1024,
                stall_after_ms: None,
                stall_min_cpu_ms: 0,
                stall_requires_pressure: true,
                stall_class: None,
                hooks: Vec::new(),
                hook_env: Default::default(),
                workspace: None,
                relay: false,
                pause_budget_ms: None,
                rerun: 0,
                keepalive: false,
                detach_on_eof: false,
                sync_timeout_ms: None,
                source: None,
            };
            native::atomic_json(&dir.join("spec.json"), &spec).unwrap();
            ids.push(id);
        }
        s.jobs[0].state = JobState::Succeeded;
        s.jobs[0].outcome = Some(Outcome::interrupted("fixture"));
        s.jobs[1].state = JobState::Running;
        let spec = |id: &str| -> RunSpec {
            serde_json::from_slice(&std::fs::read(s.dir(id).join("spec.json")).unwrap()).unwrap()
        };

        redact_finished(s.store.as_ref(), &s.state, &s.jobs);

        assert_redacted(&s.store.context(&ids[0]).unwrap());
        assert_redacted(&spec(&ids[0]).context);
        for id in &ids[1..] {
            assert_eq!(
                s.store.context(id).unwrap().env["API_KEY"],
                "exported-secret"
            );
            assert_eq!(spec(id).context.env["OVERRIDE_KEY"], "override-secret");
        }
        // A missing spec.json (never launched) is not an error.
        std::fs::remove_file(s.dir(&ids[0]).join("spec.json")).unwrap();
        redact_job(s.store.as_ref(), &s.dir(&ids[0]), &ids[0]);
    }

    #[test]
    fn failed_persistence_cannot_resume_admission() {
        let tmp = tempfile::tempdir().unwrap();
        let mut s = server(tmp.path());
        s.handle(Request::Drain { all: false }).unwrap();
        rusqlite::Connection::open(tmp.path().join("jobs.sqlite"))
            .unwrap()
            .execute("DROP TABLE service_state", [])
            .unwrap();
        assert!(s.handle(Request::Resume {}).is_err());
        assert_eq!(s.maintenance, MaintenanceMode::Paused);
        assert!(s
            .handle(submit(tmp.path(), "new"))
            .unwrap_err()
            .is::<MaintenanceError>());
    }

    #[test]
    fn a_probe_is_refused_while_admission_is_closed() {
        let tmp = tempfile::tempdir().unwrap();
        let mut s = server(tmp.path());
        s.handle(Request::Drain { all: false }).unwrap();
        let Err(e) = s.begin_probe(None, vec!["/usr/bin/true".into()], None) else {
            panic!("a probe was admitted during maintenance");
        };
        assert!(e.is::<MaintenanceError>(), "{e:#}");
        s.handle(Request::Resume {}).unwrap();
        let Err(e) = s.begin_probe(Some("nowhere".into()), vec!["true".into()], None) else {
            panic!("a probe found a host that does not exist");
        };
        assert!(
            format!("{e:#}").contains("no host named nowhere; hosts: local"),
            "{e:#}"
        );
        assert!(s
            .begin_probe(None, vec!["/usr/bin/true".into()], None)
            .is_ok());
    }
}
