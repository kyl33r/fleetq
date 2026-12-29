use crate::watchdog::{
    self, AlwaysPressure, MemoryCap, Monitor, Observation, OomAttribution, Stall,
};
use crate::{
    model::*,
    native,
    process_tree::{self, Host, Native, ProcessTree},
};
use anyhow::{Context as _, Result};
use std::{
    collections::VecDeque,
    fs::File,
    io::{Read, Write},
    os::{fd::AsRawFd, unix::process::CommandExt},
    path::{Path, PathBuf},
    process::{Command, Stdio},
    time::{Duration, Instant},
};

struct Output {
    file: File,
    bytes: u64,
    cap: u64,
    truncated: bool,
    eof: bool,
}
impl Output {
    fn drain(&mut self, input: &mut impl Read) -> Result<()> {
        let mut buf = [0u8; 16384];
        // Bound work per iteration so an output flood cannot postpone deadlines.
        for _ in 0..16 {
            match input.read(&mut buf) {
                Ok(0) => {
                    self.eof = true;
                    break;
                }
                Ok(n) => {
                    let keep = (self.cap.saturating_sub(self.bytes) as usize).min(n);
                    if keep > 0 {
                        self.file.write_all(&buf[..keep])?;
                        self.bytes += keep as u64;
                    }
                    self.truncated |= keep < n;
                }
                Err(e) if e.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e.into()),
            }
        }
        Ok(())
    }
}

/// How often a supervisor says that it is alive.
const KEEPALIVE: Duration = Duration::from_secs(5);
/// Say so from now until the process ends. A supervisor is silent for minutes at a
/// time with nothing wrong: waiting for a held workspace before the job starts,
/// removing a tree, running end hooks. Whoever reads the events must be able to tell
/// that silence from a dead connection.
fn keep_alive() {
    std::thread::spawn(|| loop {
        let line = b"{\"event\":\"alive\"}\n";
        // Far below PIPE_BUF: written whole, or not at all when the pipe is full.
        unsafe { libc::write(1, line.as_ptr().cast(), line.len()) };
        std::thread::sleep(KEEPALIVE);
    });
}

pub fn run(dir: &Path) -> Result<()> {
    native::initialize_supervisor()?;
    let spec: RunSpec = serde_json::from_slice(&std::fs::read(dir.join("spec.json"))?)?;
    // Only for a reader that asked: a daemon before v0.1.8 stops on an event it does
    // not know.
    if spec.keepalive {
        keep_alive();
    }
    // Whoever looks after a run whose session dropped asks whether this process lives.
    if spec.detach_on_eof {
        std::fs::write(dir.join(SUPERVISOR_PID), std::process::id().to_string())?;
    }
    // Parent persists our identity before opening the launch gate. EOF before G means no launch.
    let mut gate = [0u8; 1];
    let n = std::io::stdin().read(&mut gate)?;
    if n == 0 || gate[0] != b'G' {
        native::atomic_json(
            &dir.join("result.json"),
            &Outcome::interrupted("daemon disappeared before launch"),
        )?;
        return Ok(());
    }
    // The job holds its workspaces (lane, cache, job directory) against clean while it runs.
    let result = crate::disk::begin(dir, &spec).and_then(|held| {
        let outcome = execute(dir, &spec);
        if let Some(Err(e)) = held.map(crate::disk::Held::end) {
            eprintln!("fleetq: workspace registry: {e:#}");
        }
        outcome
    });
    let outcome = match result {
        Ok(o) => o,
        Err(e) if crate::disk::is_busy(&e) => Outcome {
            requeue: true,
            ..Outcome::interrupted(&format!("{e:#}; the job goes back to the queue"))
        },
        Err(e) => {
            let mut o = Outcome::interrupted(&format!("supervisor failure: {e:#}"));
            o.state = JobState::MonitoringFailed;
            o
        }
    };
    crate::hooks::end(&spec.hooks, &spec.hook_env, outcome.state.as_str());
    native::atomic_json(&dir.join("result.json"), &outcome)?;
    Ok(())
}

/// The time a memory pool holds the job stopped. The job's own clocks (timeout, stall,
/// elapsed) do not run then.
#[derive(Default)]
struct Pauses {
    /// Wall-clock time into the run at which the current pause began.
    since: Option<Duration>,
    total: Duration,
    /// The most pause time left out of the job's clocks. A job held longer than the
    /// pool means to hold any job runs out its timeout after all.
    budget: Option<Duration>,
}
impl Pauses {
    fn paused(&self) -> bool {
        self.since.is_some()
    }
    /// The job's own time at wall-clock time `raw` into the run: all of it but the pauses.
    fn running(&self, raw: Duration) -> Duration {
        let current = self.since.map_or(Duration::ZERO, |s| raw.saturating_sub(s));
        let paused = self.total.saturating_add(current);
        raw.saturating_sub(self.budget.map_or(paused, |b| paused.min(b)))
    }
    fn set(&mut self, paused: bool, raw: Duration) {
        match (paused, self.since) {
            (true, None) => self.since = Some(raw),
            (false, Some(since)) => {
                self.total += raw.saturating_sub(since);
                self.since = None;
            }
            _ => {}
        }
    }
}

/// A run's clock: when its command started, and the pauses since.
#[derive(Default)]
struct RunClock {
    started: Option<native::Stopwatch>,
    pauses: Pauses,
}

/// What the daemon last asked about pausing: `P` and a digit pauses under that request
/// number, `R` resumes. A request may arrive split over two reads.
#[derive(Default)]
struct PauseWish {
    /// The request the job is to be paused under; None: it is to run.
    seq: Option<u8>,
    after_p: bool,
}
impl PauseWish {
    fn feed(&mut self, bytes: &[u8]) {
        for &b in bytes {
            match b {
                b'0'..=b'9' if self.after_p => self.seq = Some(b - b'0'),
                b'R' => self.seq = None,
                _ => {}
            }
            self.after_p = b == b'P';
        }
    }
}

/// Apply the pool's pause (under request `seq`) or resume: stop or continue the tree.
/// For a remote job, leave the request where its helper reads it; the host's
/// supervisor stops the tree there.
fn hold(dir: &Path, relay: bool, tree: &mut ProcessTree, seq: Option<u8>) -> Result<()> {
    let request = dir.join(crate::remote::PAUSE_REQUEST);
    match (relay, seq) {
        (true, Some(seq)) => {
            // Whole or absent: the helper must not read half a request.
            let temp = request.with_extension("tmp");
            std::fs::write(&temp, seq.to_string())?;
            std::fs::rename(temp, request)?;
        }
        (true, None) => match std::fs::remove_file(request) {
            Err(e) if e.kind() != std::io::ErrorKind::NotFound => return Err(e.into()),
            _ => {}
        },
        (false, Some(_)) => tree.pause(),
        (false, None) => tree.resume()?,
    }
    Ok(())
}

/// In a job directory: the supervisor's pid, while it runs a job that outlives its session.
pub const SUPERVISOR_PID: &str = "supervisor.pid";
/// In a job directory: created to stop a job whose session dropped. It may hold the
/// control byte to stop it with (`S` or `K`); anything else cancels it.
pub const CANCEL_FILE: &str = "cancel";
/// In a remote job's local directory: the control byte the helper passes on to the host
/// when it is told to stop (`C` cancel, `S` daemon shutdown, `K` memory pool kill).
pub const STOP_REQUEST: &str = "stop-request";

/// The control bytes that stop a job: `C` cancel, `S` shutdown, `K` memory pool kill.
pub const STOP_BYTES: &[u8] = b"CSK";
/// The stop byte written to `path` (`STOP_REQUEST` or `CANCEL_FILE`): `C` unless it
/// names another stop byte. None when there is no such file.
pub fn read_stop_byte(path: &Path) -> Option<u8> {
    let bytes = std::fs::read(path).ok()?;
    Some(
        bytes
            .first()
            .copied()
            .filter(|b| STOP_BYTES.contains(b))
            .unwrap_or(b'C'),
    )
}
/// Why the job stops, for a control byte (`C`, `S` or `K`).
fn stop_reason(byte: u8) -> (JobState, String) {
    match byte {
        b'S' => (JobState::Interrupted, "server shutdown".into()),
        b'K' => (
            JobState::Interrupted,
            "stopped by the host's memory pool at its critical mark".into(),
        ),
        _ => (JobState::Cancelled, "withdrawn by client".into()),
    }
}
/// How long the helper of a remote job may take to pass a stop on to its host before it
/// is killed. It waits up to 30 s for the host's supervisor to end the job.
const RELAY_GRACE: Duration = Duration::from_secs(40);

/// The session watching the job dropped: nobody reads the events or the supervisor's
/// own messages any more. Point both at /dev/null so a write can neither block nor fail.
fn detach() {
    if let Ok(null) = std::fs::OpenOptions::new().write(true).open("/dev/null") {
        for fd in [1, 2] {
            // SAFETY: dup2 replaces fd with a duplicate of an open descriptor.
            unsafe { libc::dup2(null.as_raw_fd(), fd) };
        }
    }
}

/// A remote job's helper sends a heartbeat (`H`) every few seconds. Once one has been
/// seen, this long without any control byte means the daemon side has gone quiet: its
/// machine sleeps, say, with ssh still open. A job a memory pool paused would sit
/// stopped on the host all that time, so it is resumed. Nothing is killed for it: the
/// daemon may be back in a minute, and a daemon that is gone for good closes the
/// control pipe, which ends the job as it always did.
const HEARTBEAT_LOSS: Duration = Duration::from_secs(60);
pub const HEARTBEAT_LOSS_SEAM: &str = "FLEETQ_HEARTBEAT_LOSS_MS";
/// `heard`: when the last control byte came, once a heartbeat has been seen.
fn daemon_lost(heard: Option<Duration>, raw: Duration, window: Duration) -> bool {
    heard.is_some_and(|at| raw.saturating_sub(at) >= window)
}

/// How long a pause or resume that fails is tried again before the run is given up:
/// one failed read of the process table must not end a job.
const HOLD_RETRY: Duration = Duration::from_secs(10);
/// Whether a pause or resume failing since `since` has failed for too long at `raw`.
fn hold_gave_up(since: &mut Option<Duration>, raw: Duration) -> bool {
    raw.saturating_sub(*since.get_or_insert(raw)) >= HOLD_RETRY
}

/// The sample to report. A remote job's are the ones its host took, once one has
/// arrived; until then, and for a local job, the supervisor's own.
fn reported_stats(relay: bool, dir: &Path, own: &Stats) -> Stats {
    relay
        .then(|| crate::remote::read_stats(dir))
        .flatten()
        .unwrap_or_else(|| own.clone())
}

/// How often a paused tree is sampled and stopped again.
const PAUSED_SAMPLE: Duration = Duration::from_millis(500);

/// Bound on post-failure cleanup. A tree that cannot be confirmed gone in this
/// window is reported as unresolved instead of holding the job open forever.
const CLEANUP_LIMIT: Duration = Duration::from_secs(10);
/// Bound on waiting for the root to exit after a direct SIGKILL.
const REAP_LIMIT: Duration = Duration::from_secs(2);

/// Retry `attempt` until it confirms cleanup or `limit` elapses; on timeout
/// return the last reason cleanup was not confirmed.
fn settle(limit: Duration, mut attempt: impl FnMut() -> Result<bool>) -> Result<(), String> {
    let deadline = Instant::now() + limit;
    loop {
        let reason = match attempt() {
            Ok(true) => return Ok(()),
            Ok(false) => "live tracked processes remain".to_string(),
            Err(e) => format!("{e:#}"),
        };
        if Instant::now() >= deadline {
            return Err(reason);
        }
        std::thread::sleep(Duration::from_millis(10));
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Root {
    Running,
    Exited,
    Reaped,
}
/// Whether a `waitid(WEXITED)` report is of an exit. macOS also reports a stopped child
/// there (`CLD_STOPPED`): the root of a job a memory pool paused, or one that stopped
/// itself. Neither is gone; a root taken for gone is never killed or reaped.
fn exited(reported: bool, si_code: libc::c_int) -> bool {
    reported
        && matches!(
            si_code,
            libc::CLD_EXITED | libc::CLD_KILLED | libc::CLD_DUMPED
        )
}
fn reported(info: &libc::siginfo_t) -> bool {
    // SAFETY: waitid filled `info` for a child, or left it zeroed.
    unsafe { info.si_pid() != 0 }
}
/// WNOWAIT leaves an exited root unreaped, so its PID and PGID stay pinned.
fn root_state(pid: i32) -> Root {
    let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
    let rc = unsafe {
        libc::waitid(
            libc::P_PID,
            pid as u32,
            &mut info,
            libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
        )
    };
    if rc < 0 {
        if std::io::Error::last_os_error().raw_os_error() == Some(libc::ECHILD) {
            Root::Reaped
        } else {
            Root::Running
        }
    } else if exited(reported(&info), info.si_code) {
        Root::Exited
    } else {
        Root::Running
    }
}

struct GroupGuard<H: Host = Native> {
    pid: i32,
    tree: Option<ProcessTree<H>>,
    armed: bool,
}
struct Reaped {
    status: libc::c_int,
    usage: libc::rusage,
}
impl<H: Host> GroupGuard<H> {
    /// Kill and confirm the tree within `limit`. Never hangs: an unresolved
    /// identity yields Err naming it rather than an endless retry.
    fn cleanup(&mut self, limit: Duration) -> Result<(), String> {
        let (pid, tree) = (self.pid, &mut self.tree);
        settle(limit, || {
            let root = root_state(pid);
            let clean = match tree.as_mut() {
                Some(tree) => {
                    if root != Root::Running {
                        tree.mark_root_exited();
                    }
                    tree.kill()?;
                    !tree.has_live()?
                }
                None if root == Root::Reaped => true,
                None => {
                    native::kill_group(pid)?;
                    !native::group_has_live(pid, Some(pid))?
                }
            };
            Ok(clean && root != Root::Running)
        })
    }

    /// Reap the root. Until now it is our unreaped child, so its PID cannot
    /// have been reused and a direct SIGKILL is safe.
    fn reap(&mut self) -> Result<Reaped, String> {
        self.armed = false;
        if root_state(self.pid) == Root::Reaped {
            return Err("command process was already reaped".into());
        }
        if root_state(self.pid) == Root::Running {
            unsafe { libc::kill(self.pid, libc::SIGKILL) };
        }
        let deadline = Instant::now() + REAP_LIMIT;
        loop {
            let mut status = 0;
            let mut usage: libc::rusage = unsafe { std::mem::zeroed() };
            let rc = unsafe { libc::wait4(self.pid, &mut status, libc::WNOHANG, &mut usage) };
            if rc == self.pid {
                native::reap_adopted();
                return Ok(Reaped { status, usage });
            }
            if rc < 0 && std::io::Error::last_os_error().raw_os_error() != Some(libc::EINTR) {
                return Err(format!(
                    "reap command process {}: {}",
                    self.pid,
                    std::io::Error::last_os_error()
                ));
            }
            if Instant::now() >= deadline {
                return Err(format!(
                    "command process {} did not exit after SIGKILL; left to the system reaper",
                    self.pid
                ));
            }
            std::thread::sleep(Duration::from_millis(10));
        }
    }
}
impl<H: Host> Drop for GroupGuard<H> {
    fn drop(&mut self) {
        // Unwinding path only; normal and error paths settle explicitly.
        if self.armed {
            let _ = self.cleanup(CLEANUP_LIMIT);
            let _ = self.reap();
        }
    }
}

/// Terminal outcome for a supervisor failure after launch. The message says
/// whether cleanup was confirmed and names unresolved identities if not.
fn failure_outcome(
    error: &anyhow::Error,
    cleanup: Result<(), String>,
    reaped: Result<Reaped, String>,
    elapsed: Duration,
    stats: Stats,
) -> Outcome {
    let mut message = format!("supervisor failure: {error:#}; ");
    match cleanup {
        Ok(()) => message.push_str("process tree cleanup confirmed"),
        Err(reason) => message.push_str(&format!(
            "process tree cleanup unresolved after {}s: {reason}",
            CLEANUP_LIMIT.as_secs()
        )),
    }
    let mut o = Outcome::interrupted("");
    match reaped {
        Ok(r) => {
            o.exit_code = libc::WIFEXITED(r.status).then(|| libc::WEXITSTATUS(r.status));
            o.signal = libc::WIFSIGNALED(r.status).then(|| libc::WTERMSIG(r.status));
            o.command_user_cpu_seconds = cpu_seconds(r.usage.ru_utime);
            o.command_system_cpu_seconds = cpu_seconds(r.usage.ru_stime);
            o.command_max_rss_bytes = native::max_rss_bytes(r.usage.ru_maxrss);
        }
        Err(reason) => message.push_str(&format!("; {reason}")),
    }
    o.state = JobState::MonitoringFailed;
    o.message = Some(message);
    o.elapsed_ms = elapsed.as_millis() as u64;
    o.stats = stats;
    o
}
fn cpu_seconds(t: libc::timeval) -> f64 {
    t.tv_sec as f64 + t.tv_usec as f64 / 1e6
}

/// Gated exec keeps a stable process-group identity before arbitrary user code runs.
/// If the supervisor dies before opening the gate, EOF makes this launcher exit.
pub fn exec_job(dir: &Path) -> Result<()> {
    let spec: RunSpec = serde_json::from_slice(&std::fs::read(dir.join("spec.json"))?)?;
    let mut gate = [0u8; 1];
    if std::io::stdin().read(&mut gate)? == 0 || gate[0] != b'G' {
        return Ok(());
    }
    let mut command = match &spec.context.command {
        CommandSpec::Exec { argv } => {
            let mut c = Command::new(&argv[0]);
            c.args(&argv[1..]);
            c
        }
        CommandSpec::Shell { command, shell } => {
            let mut c = Command::new(shell);
            c.arg("-c").arg(command);
            c
        }
    };
    unsafe {
        libc::umask(spec.context.umask.unwrap_or(0o022) as libc::mode_t);
    }
    // The supervisor started us with exactly the job environment; inheriting it
    // lets the daemon redact spec.json without racing this read.
    let error = command
        .current_dir(&spec.context.cwd)
        .stdin(Stdio::null())
        .exec();
    native::atomic_json(&dir.join("exec_error.json"), &error.to_string())?;
    Err(error.into())
}

/// The variables that point a run at its own temporary directory.
const TMP_VARS: [&str; 3] = ["TMPDIR", "TMP", "TEMP"];

/// A directory a run made for itself, removed with everything in it when the run ends:
/// its private temporary directory, or the copy of its source.
struct RunDir(PathBuf);
impl RunDir {
    /// A new private temporary directory. Every run gets one, so jobs on one host never
    /// share temporary files. It is short (`/tmp/fleetq-<id>-*`), since a Unix socket path
    /// in it must stay under about 100 bytes; when `/tmp` cannot take it, it is `tmp` in
    /// the run's own directory.
    fn tmp(id: &str, dir: &Path) -> Self {
        Self::tmp_in(Path::new("/tmp"), id).unwrap_or_else(|_| {
            let fallback = dir.join("tmp");
            let _ = native::private_dir(&fallback);
            Self(fallback)
        })
    }
    fn tmp_in(base: &Path, id: &str) -> std::io::Result<Self> {
        use std::os::unix::ffi::OsStringExt;
        let short: String = id
            .chars()
            .filter(char::is_ascii_alphanumeric)
            .take(8)
            .collect();
        let mut template = base
            .join(format!("fleetq-{short}-XXXXXX"))
            .into_os_string()
            .into_vec();
        template.push(0);
        // SAFETY: a writable, NUL-terminated template; mkdtemp creates the directory 0700.
        if unsafe { libc::mkdtemp(template.as_mut_ptr().cast()) }.is_null() {
            return Err(std::io::Error::last_os_error());
        }
        template.pop();
        Ok(Self(PathBuf::from(std::ffi::OsString::from_vec(template))))
    }
}
impl Drop for RunDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

pub(crate) fn execute(dir: &Path, spec: &RunSpec) -> Result<Outcome> {
    let mut out = Output {
        file: native::private_file(&dir.join("stdout"))?,
        bytes: 0,
        cap: spec.log_cap_bytes,
        truncated: false,
        eof: false,
    };
    let mut err = Output {
        file: native::private_file(&dir.join("stderr"))?,
        bytes: 0,
        cap: spec.log_cap_bytes,
        truncated: false,
        eof: false,
    };
    // Removed when this function returns, after the tree is gone.
    let tmp = RunDir::tmp(&spec.id, dir);
    // A job that carries its source starts in a fresh copy of it, removed when it ends.
    let _source = match &spec.source {
        Some(archive) => {
            let into = Path::new(&spec.context.cwd);
            if let Err(e) = crate::source::unpack(Path::new(archive), into) {
                let mut o = Outcome::interrupted(&format!("{e:#}"));
                o.state = JobState::SpawnFailed;
                return Ok(o);
            }
            Some(RunDir(into.to_path_buf()))
        }
        None => None,
    };
    let mut command = Command::new(std::env::current_exe()?);
    command.arg("__exec").arg(dir);
    command
        .env_clear()
        .envs(&spec.context.env)
        .envs(TMP_VARS.iter().map(|name| (name, &tmp.0)))
        .current_dir(&spec.context.cwd)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .process_group(0);
    let mut child = match command.spawn() {
        Ok(c) => c,
        Err(e) => {
            let mut o = Outcome::interrupted(&e.to_string());
            o.state = JobState::SpawnFailed;
            return Ok(o);
        }
    };
    let pid = child.id() as i32;
    let mut guard = GroupGuard {
        pid,
        tree: None,
        armed: true,
    };
    let mut run = RunClock::default();
    run.pauses.budget = spec.pause_budget_ms.map(Duration::from_millis);
    let mut stats = Stats::default();
    let mut oom = OomAttribution {
        events: watchdog::oom_counter(),
        baseline: None,
    };
    oom.baseline = (oom.events)();
    let monitored = monitor(
        dir,
        spec,
        &mut child,
        &mut guard,
        [&mut out, &mut err],
        &mut run,
        &mut stats,
    );
    let raw = run.started.map_or(Duration::ZERO, |c| c.elapsed());
    let elapsed = run.pauses.running(raw);
    let paused_ms = raw.saturating_sub(elapsed).as_millis() as u64;
    let mut reason = match monitored {
        Ok(reason) => reason,
        Err(e) => {
            let cleanup = guard.cleanup(CLEANUP_LIMIT);
            let reaped = guard.reap();
            let mut o = failure_outcome(&e, cleanup, reaped, elapsed, stats);
            o.paused_ms = paused_ms;
            o.stdout_truncated = out.truncated;
            o.stderr_truncated = err.truncated;
            let _ = out.file.sync_all();
            let _ = err.file.sync_all();
            return Ok(o);
        }
    };
    // Cleanup is confirmed; reaping releases the pinned PID and PGID.
    let Reaped { status, usage } = guard.reap().map_err(anyhow::Error::msg)?;
    let exit_code = libc::WIFEXITED(status).then(|| libc::WEXITSTATUS(status));
    let signal = libc::WIFSIGNALED(status).then(|| libc::WTERMSIG(status));
    if let (None, Some(sig)) = (&reason, signal) {
        reason = oom.on_signal_exit(sig);
    }
    if reason.is_none() && dir.join("exec_error.json").exists() {
        reason = Some((
            JobState::SpawnFailed,
            serde_json::from_slice::<String>(&std::fs::read(dir.join("exec_error.json"))?)?,
        ));
    }
    let (state, message) = match reason {
        Some((s, m)) => (s, Some(m)),
        None => (
            if exit_code == Some(0) {
                JobState::Succeeded
            } else {
                JobState::Failed
            },
            None,
        ),
    };
    out.file.sync_all()?;
    err.file.sync_all()?;
    Ok(Outcome {
        state,
        exit_code,
        signal,
        message,
        finished_at_ms: wall_ms(),
        elapsed_ms: elapsed.as_millis() as u64,
        command_user_cpu_seconds: cpu_seconds(usage.ru_utime),
        command_system_cpu_seconds: cpu_seconds(usage.ru_stime),
        command_max_rss_bytes: native::max_rss_bytes(usage.ru_maxrss),
        stdout_truncated: out.truncated,
        stderr_truncated: err.truncated,
        stats,
        requeue: false,
        link_lost: false,
        paused_ms,
    })
}

/// Run the command to completion. Returns the abnormal-termination reason, if
/// any, once the whole tree is confirmed gone; the root is left unreaped.
fn monitor(
    dir: &Path,
    spec: &RunSpec,
    child: &mut std::process::Child,
    guard: &mut GroupGuard,
    [out, err]: [&mut Output; 2],
    run: &mut RunClock,
    stats: &mut Stats,
) -> Result<Option<(JobState, String)>> {
    let pid = guard.pid;
    let exit_notification = native::exit_notification(pid)?;
    let token = native::token(pid).context("obtain command identity")?;
    let root = process_tree::enroll(&Native, pid, token);
    guard.tree = Some(ProcessTree::new(dir, root)?);
    native::atomic_json(
        &dir.join("started.json"),
        &serde_json::json!({"pid":pid,"token":token,"process_tree":true}),
    )?;
    let mut stdout = child.stdout.take().context("missing stdout")?;
    let mut stderr = child.stderr.take().context("missing stderr")?;
    for fd in [0, 1, stdout.as_raw_fd(), stderr.as_raw_fd()] {
        native::nonblocking(fd)?;
    }
    // Deadlines count real elapsed time, including system sleep.
    let clock = *run.started.insert(native::Stopwatch::start());
    let pauses = &mut run.pauses;
    let started = wall_ms();
    child
        .stdin
        .take()
        .context("missing launch gate")?
        .write_all(b"G")?;
    let mut events = VecDeque::from([serde_json::to_vec(&RunnerEvent::Started {
        at_ms: started,
        pid,
        token,
    })?]);
    crate::hooks::start(&spec.hooks, &spec.hook_env, pid, started);
    let mut reason: Option<(JobState, String)> = None;
    let mut monitors = watchdog_for(spec);
    let mut root_exited = false;
    let mut next_sample = Duration::ZERO;
    let mut next_report = Duration::ZERO;
    let mut wish = PauseWish::default();
    let mut heard: Option<Duration> = None;
    let heartbeat_loss = native::window(HEARTBEAT_LOSS_SEAM, HEARTBEAT_LOSS);
    // The request the tree is held under (None: it runs), and what was last confirmed.
    let mut applied: Option<u8> = None;
    let mut confirmed: (bool, Option<u8>) = (false, None);
    let mut hold_failing: Option<Duration> = None;
    // The control channel closed and the job runs on (`detach_on_eof`).
    let mut detached = false;
    // When a remote job's helper was told to stop (SIGTERM), to be killed after a grace.
    let mut told: Option<Duration> = None;
    // The control byte the helper passes on to the host: why the job stops.
    let mut stop_byte = b'C';
    // What the command left running when it exited was written to its stderr.
    let mut leftovers_noted = false;
    loop {
        // `raw` is wall-clock time into the run; `elapsed` leaves out the pauses.
        let raw = clock.elapsed();
        let elapsed = pauses.running(raw);
        // Read cancellation/death before checking normal completion, giving a received cancellation
        // deterministic priority over an as-yet-unobserved exit.
        let mut control = [0u8; 32];
        match if detached {
            Err(std::io::ErrorKind::WouldBlock.into())
        } else {
            std::io::stdin().read(&mut control)
        } {
            Ok(0) if spec.detach_on_eof => {
                detached = true;
                detach();
                // Nobody will ask for the job to run again: it runs now.
                wish = PauseWish::default();
            }
            Ok(0) => {
                if reason.is_none() {
                    stop_byte = b'S';
                }
                reason.get_or_insert((
                    JobState::Interrupted,
                    "daemon control channel closed".into(),
                ));
            }
            Ok(n) => {
                let bytes = &control[..n];
                if let Some(byte) = STOP_BYTES.iter().copied().find(|b| bytes.contains(b)) {
                    if reason.is_none() {
                        stop_byte = byte;
                    }
                    reason.get_or_insert(stop_reason(byte));
                }
                wish.feed(bytes);
                if heard.is_some() || bytes.contains(&b'H') {
                    heard = Some(raw);
                }
            }
            Err(e)
                if matches!(
                    e.kind(),
                    std::io::ErrorKind::WouldBlock | std::io::ErrorKind::Interrupted
                ) => {}
            Err(e) => {
                reason.get_or_insert((JobState::MonitoringFailed, e.to_string()));
            }
        }
        if detached && reason.is_none() {
            if let Some(byte) = read_stop_byte(&dir.join(CANCEL_FILE)) {
                reason = Some(stop_reason(byte));
            }
        }
        if daemon_lost(heard, raw, heartbeat_loss) && wish.seq.is_some() {
            eprintln!(
                "fleetq: no word from the daemon for {} s; resuming the paused job",
                heartbeat_loss.as_secs()
            );
            wish = PauseWish::default();
        }
        if elapsed >= Duration::from_millis(spec.timeout_ms) {
            reason.get_or_insert((JobState::TimedOut, "queue wall-clock limit exceeded".into()));
        }
        let mut info: libc::siginfo_t = unsafe { std::mem::zeroed() };
        // WNOWAIT pins the group leader's PID until group cleanup has completed.
        let rc = unsafe {
            libc::waitid(
                libc::P_PID,
                pid as u32,
                &mut info,
                libc::WEXITED | libc::WNOHANG | libc::WNOWAIT,
            )
        };
        if rc < 0 {
            reason.get_or_insert((
                JobState::MonitoringFailed,
                std::io::Error::last_os_error().to_string(),
            ));
        } else {
            root_exited = exited(reported(&info), info.si_code);
        }
        if root_exited {
            guard.tree.as_mut().unwrap().mark_root_exited();
        }
        // A remote job's helper is told again when only the request number changed.
        let changed = if spec.relay {
            wish.seq != applied
        } else {
            wish.seq.is_some() != applied.is_some()
        };
        if changed && reason.is_none() && !root_exited {
            match hold(dir, spec.relay, guard.tree.as_mut().unwrap(), wish.seq) {
                Ok(()) => {
                    hold_failing = None;
                    pauses.set(wish.seq.is_some(), raw);
                    applied = wish.seq;
                }
                Err(e) if hold_gave_up(&mut hold_failing, raw) => {
                    reason.get_or_insert((
                        JobState::MonitoringFailed,
                        format!("memory pool pause or resume failed: {e:#}"),
                    ));
                }
                Err(_) => {}
            }
        }
        // The daemon marks the job paused only on this confirmation, which names the
        // request it answers. A remote job's comes from the supervisor on its host.
        let stopped = if spec.relay {
            crate::remote::read_paused(dir).unwrap_or(confirmed)
        } else {
            (applied.is_some(), wish.seq.filter(|_| applied.is_some()))
        };
        if stopped != confirmed {
            confirmed = stopped;
            events.push_back(serde_json::to_vec(&RunnerEvent::Paused {
                paused: stopped.0,
                seq: stopped.1,
            })?);
        }
        if raw >= next_sample && !root_exited {
            match guard.tree.as_mut().unwrap().sample() {
                Ok(sample) => {
                    stats.sampled_at_ms = wall_ms();
                    stats.rss_bytes = sample.rss;
                    stats.footprint_bytes = sample.footprint;
                    stats.sampled_process_count = sample.count;
                    stats.peak_sampled_rss_bytes = stats.peak_sampled_rss_bytes.max(sample.rss);
                    stats.peak_sampled_footprint_bytes =
                        stats.peak_sampled_footprint_bytes.max(sample.footprint);
                    let obs = Observation { elapsed, sample };
                    // A stopped tree neither grows nor stalls.
                    if !pauses.paused() {
                        if let Some(stop) = monitors.iter_mut().find_map(|m| m.observe(&obs)) {
                            reason.get_or_insert(stop);
                        }
                    }
                }
                Err(e) => {
                    reason.get_or_insert((JobState::MonitoringFailed, format!("{e:#}")));
                }
            }
            next_sample = raw + Duration::from_millis(spec.monitor_ms);
            if pauses.paused() && reason.is_none() {
                // A member that was being born at the pause is stopped now.
                if !spec.relay {
                    guard.tree.as_mut().unwrap().stop_once();
                }
                next_sample = next_sample.max(raw + PAUSED_SAMPLE);
            }
        }
        // A remote job's helper is told first, so it can pass the stop on to its host:
        // killing it would only drop the session, which does not end the job there.
        let grace = spec.relay && reason.is_some() && !root_exited && {
            let at = *told.get_or_insert_with(|| {
                let _ = std::fs::write(dir.join(STOP_REQUEST), [stop_byte]);
                // SAFETY: WNOWAIT keeps the unreaped root's pid from being reused.
                unsafe { libc::kill(pid, libc::SIGTERM) };
                raw
            });
            raw.saturating_sub(at) < RELAY_GRACE
        };
        // The command exited on its own and left processes running (`cmd &`, a daemon):
        // say in its stderr what the kill below ends. A remote job's helper leaves this to
        // the supervisor on the job's host.
        if root_exited && reason.is_none() && !spec.relay && !leftovers_noted {
            leftovers_noted = true;
            if let Ok(pids) = guard.tree.as_mut().unwrap().live_members() {
                if !pids.is_empty() {
                    let left: Vec<_> = pids.into_iter().map(|p| (p, command_name(p))).collect();
                    // The command's own last words come first.
                    let _ = err.drain(&mut stderr);
                    let line = leftover_note(&left);
                    if err.file.write_all(line.as_bytes()).is_ok() {
                        err.bytes += line.len() as u64;
                    }
                }
            }
        }
        if (reason.is_some() || root_exited) && !grace {
            guard.tree.as_mut().unwrap().kill()?;
        }
        for (output, input) in [
            (&mut *out, &mut stdout as &mut dyn Read),
            (&mut *err, &mut stderr as &mut dyn Read),
        ] {
            if !output.eof {
                if let Err(e) = output.drain(&mut { input }) {
                    reason.get_or_insert((
                        JobState::MonitoringFailed,
                        format!("log write/read failed: {e:#}"),
                    ));
                    guard.tree.as_mut().unwrap().kill()?;
                }
            }
        }
        if raw >= next_report {
            if events.len() < 2 {
                let reported = reported_stats(spec.relay, dir, stats);
                events.push_back(serde_json::to_vec(&RunnerEvent::Sample {
                    stats: reported,
                    stdout_truncated: out.truncated,
                    stderr_truncated: err.truncated,
                })?);
            }
            next_report = raw + Duration::from_millis(500);
        }
        while let Some(event) = events.front() {
            let mut line = event.clone();
            line.push(b'\n');
            // Events are far below PIPE_BUF: a nonblocking write is atomic, or returns EAGAIN.
            let n = unsafe { libc::write(1, line.as_ptr().cast(), line.len()) };
            if n == line.len() as isize {
                events.pop_front();
            } else {
                break;
            }
        }
        if root_exited && (reason.is_some() || (out.eof && err.eof)) {
            // A group can contain orphaned zombies, which consume no memory/CPU. Count live
            // members by checking kill delivery and rusage exit tokens, rather than waiting for init.
            let alive = guard.tree.as_mut().unwrap().has_live()?;
            if !alive {
                break;
            }
        }
        let wait = if reason.is_some() || root_exited {
            10
        } else {
            let until_sample = next_sample.saturating_sub(clock.elapsed()).as_millis() as u64;
            let until_deadline = spec
                .timeout_ms
                .saturating_sub(pauses.running(clock.elapsed()).as_millis() as u64);
            until_sample.min(until_deadline).clamp(1, 100) as i32
        };
        let mut fds = [
            libc::pollfd {
                fd: if detached { -1 } else { 0 },
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: if out.eof { -1 } else { stdout.as_raw_fd() },
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: if err.eof { -1 } else { stderr.as_raw_fd() },
                events: libc::POLLIN,
                revents: 0,
            },
            libc::pollfd {
                fd: if root_exited {
                    -1
                } else {
                    exit_notification.as_raw_fd()
                },
                events: libc::POLLIN,
                revents: 0,
            },
        ];
        unsafe { libc::poll(fds.as_mut_ptr(), fds.len() as _, wait) };
    }
    Ok(reason)
}

/// A process's short program name, for messages only.
#[cfg(target_os = "macos")]
fn command_name(pid: i32) -> Option<String> {
    let mut buf = [0u8; 256];
    // SAFETY: proc_name writes at most `buf.len()` bytes into `buf`.
    let n = unsafe { libc::proc_name(pid, buf.as_mut_ptr().cast(), buf.len() as u32) };
    (n > 0).then(|| String::from_utf8_lossy(&buf[..n as usize]).into_owned())
}
#[cfg(target_os = "linux")]
fn command_name(pid: i32) -> Option<String> {
    let comm = std::fs::read_to_string(format!("/proc/{pid}/comm")).ok()?;
    Some(comm.trim_end().to_owned())
}

/// The most leftover processes a note names one by one.
const LEFTOVERS_NAMED: usize = 10;

/// The line a job's stderr gets when its command exited and left processes running.
fn leftover_note(left: &[(i32, Option<String>)]) -> String {
    let mut named: Vec<String> = left
        .iter()
        .take(LEFTOVERS_NAMED)
        .map(|(pid, name)| match name {
            Some(name) => format!("{pid} {name}"),
            None => pid.to_string(),
        })
        .collect();
    if left.len() > LEFTOVERS_NAMED {
        named.push(format!("{} more", left.len() - LEFTOVERS_NAMED));
    }
    format!(
        "fleetq: the command exited and left {} running; killed: {}\n",
        match left.len() {
            1 => "1 process".to_string(),
            n => format!("{n} processes"),
        },
        named.join(", ")
    )
}

/// The monitors a job runs under: its memory cap, and stall detection when configured.
fn watchdog_for(spec: &RunSpec) -> Vec<Box<dyn Monitor>> {
    let mut monitors: Vec<Box<dyn Monitor>> = vec![Box::new(MemoryCap {
        cap_bytes: spec.memory_bytes,
        metric: native::MEMORY_METRIC,
    })];
    let settings = crate::config::StallSettings {
        after_ms: spec.stall_after_ms,
        min_cpu_ms: spec.stall_min_cpu_ms,
        requires_pressure: spec.stall_requires_pressure,
    };
    // A spec from a daemon before stall classes names none: its settings are the global ones.
    let class = spec.stall_class.clone().unwrap_or(StallChoice {
        class: crate::config::DEFAULT_STALL_CLASS.into(),
        source: crate::config::DEFAULT_STALL_CLASS.into(),
    });
    let pressure = if settings.requires_pressure && settings.after_ms.is_some() {
        watchdog::host_pressure()
    } else {
        Box::new(AlwaysPressure)
    };
    if let Some(stall) = Stall::for_class(settings, class, pressure) {
        monitors.push(Box::new(stall));
    }
    monitors
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::process_tree::fake::{FakeHost, Proc};
    use std::os::unix::process::ExitStatusExt;

    fn sleeper() -> (i32, u64) {
        let child = Command::new("/bin/sleep")
            .arg("30")
            .process_group(0)
            .spawn()
            .unwrap();
        let pid = child.id() as i32;
        // The guard owns reaping from here on.
        std::mem::forget(child);
        (pid, native::token(pid).unwrap())
    }

    #[test]
    fn the_jobs_clock_does_not_run_while_it_is_paused() {
        let secs = Duration::from_secs;
        let mut p = Pauses::default();
        assert_eq!(p.running(secs(3)), secs(3));
        p.set(true, secs(3));
        assert!(p.paused());
        // Ten seconds into a pause, the job has still run for three.
        assert_eq!(p.running(secs(13)), secs(3));
        // A repeated pause request does not restart the pause.
        p.set(true, secs(8));
        p.set(false, secs(13));
        assert_eq!(p.running(secs(14)), secs(4));
        p.set(true, secs(20));
        p.set(false, secs(21));
        assert_eq!(p.running(secs(30)), secs(19));
    }

    #[test]
    fn a_remote_job_reports_its_helpers_samples_until_its_host_sends_one() {
        let dir = tempfile::tempdir().unwrap();
        let own = Stats {
            footprint_bytes: 5,
            ..Default::default()
        };
        assert_eq!(reported_stats(true, dir.path(), &own).footprint_bytes, 5);
        std::fs::write(
            dir.path().join(crate::remote::REMOTE_STATS),
            serde_json::to_vec(&Stats {
                footprint_bytes: 900,
                ..Default::default()
            })
            .unwrap(),
        )
        .unwrap();
        assert_eq!(reported_stats(true, dir.path(), &own).footprint_bytes, 900);
        assert_eq!(reported_stats(false, dir.path(), &own).footprint_bytes, 5);
    }

    #[test]
    fn frozen_clocks_are_bounded_by_the_pause_budget() {
        let secs = Duration::from_secs;
        let mut p = Pauses {
            budget: Some(secs(60)),
            ..Default::default()
        };
        p.set(true, secs(10));
        assert_eq!(p.running(secs(40)), secs(10));
        // Past the budget the clock runs again, pause or not.
        assert_eq!(p.running(secs(100)), secs(40));
        p.set(false, secs(100));
        p.set(true, secs(110));
        assert_eq!(p.running(secs(130)), secs(70));
    }

    #[test]
    fn a_daemon_is_lost_only_after_it_sent_a_heartbeat_and_then_went_quiet() {
        let secs = Duration::from_secs;
        // No heartbeat ever: an older daemon, or the local one. Never judged.
        assert!(!daemon_lost(None, secs(10_000), secs(60)));
        assert!(!daemon_lost(Some(secs(100)), secs(159), secs(60)));
        assert!(daemon_lost(Some(secs(100)), secs(160), secs(60)));
        // A heartbeat is not a pause request, and does not end one.
        let mut wish = PauseWish::default();
        wish.feed(b"P3H");
        assert_eq!(wish.seq, Some(3));
        wish.feed(b"HPH4");
        assert_eq!(wish.seq, Some(3));
    }

    #[test]
    fn a_stopped_root_is_not_an_exited_root() {
        assert!(!exited(true, libc::CLD_STOPPED));
        assert!(exited(true, libc::CLD_EXITED) && exited(true, libc::CLD_KILLED));
        assert!(!exited(false, 0));
    }

    #[test]
    fn the_last_pause_request_wins_even_split_over_two_reads() {
        let mut wish = PauseWish::default();
        wish.feed(b"GP3");
        assert_eq!(wish.seq, Some(3));
        // A resume and a new pause in one read: paused, under the new number.
        wish.feed(b"RP4");
        assert_eq!(wish.seq, Some(4));
        wish.feed(b"R");
        assert_eq!(wish.seq, None);
        wish.feed(b"P");
        assert_eq!(wish.seq, None);
        wish.feed(b"5");
        assert_eq!(wish.seq, Some(5));
        // A digit that follows nothing is no request.
        wish.feed(b"R7");
        assert_eq!(wish.seq, None);
    }

    #[test]
    fn a_failing_pause_or_resume_is_retried_before_the_run_is_given_up() {
        let secs = Duration::from_secs;
        let mut since = None;
        assert!(!hold_gave_up(&mut since, secs(100)));
        assert!(!hold_gave_up(&mut since, secs(109)));
        assert!(hold_gave_up(&mut since, secs(110)));
    }

    #[test]
    fn a_remote_jobs_pause_is_a_request_left_for_its_helper() {
        let dir = tempfile::tempdir().unwrap();
        let (pid, token) = sleeper();
        let root = process_tree::enroll(&Native, pid, token);
        let mut tree = ProcessTree::new(dir.path(), root).unwrap();
        let request = dir.path().join(crate::remote::PAUSE_REQUEST);
        hold(dir.path(), true, &mut tree, Some(4)).unwrap();
        assert_eq!(std::fs::read_to_string(&request).unwrap(), "4");
        // The helper and its ssh keep running: stopping them would stop the relay.
        assert_ne!(Native.status(pid).unwrap(), native::PROCESS_STOPPED);
        hold(dir.path(), true, &mut tree, None).unwrap();
        hold(dir.path(), true, &mut tree, None).unwrap();
        assert!(!request.exists());
        // A local job's tree is stopped where it is, and continues on resume.
        hold(dir.path(), false, &mut tree, Some(4)).unwrap();
        assert_eq!(Native.status(pid).unwrap(), native::PROCESS_STOPPED);
        hold(dir.path(), false, &mut tree, None).unwrap();
        assert_ne!(Native.status(pid).unwrap(), native::PROCESS_STOPPED);
        tree.kill().unwrap();
        // Wait for this child only. `GroupGuard::reap` also reaps every other exited
        // child of the test process, the sleepers of the tests beside this one included.
        unsafe { libc::waitpid(pid, std::ptr::null_mut(), 0) };
    }

    #[test]
    fn a_note_names_what_the_command_left_running() {
        assert_eq!(
            leftover_note(&[(41, Some("sleep".into())), (42, None)]),
            "fleetq: the command exited and left 2 processes running; killed: 41 sleep, 42\n"
        );
        let many: Vec<_> = (100..112).map(|p| (p, Some("node".into()))).collect();
        let note = leftover_note(&many);
        assert!(note.starts_with("fleetq: the command exited and left 12 processes running;"));
        assert!(note.ends_with("109 node, 2 more\n"), "{note}");
        assert!(leftover_note(&[(7, None)]).contains("left 1 process running; killed: 7\n"));
    }

    #[test]
    fn every_run_gets_its_own_private_temporary_directory_removed_at_its_end() {
        use std::os::unix::fs::PermissionsExt;
        let base = tempfile::tempdir().unwrap();
        let one = RunDir::tmp_in(base.path(), "5117ff40-beed-40b2").unwrap();
        let two = RunDir::tmp_in(base.path(), "5117ff40-beed-40b2").unwrap();
        assert_ne!(one.0, two.0, "a rerun of the same job gets a new directory");
        let name = one.0.file_name().unwrap().to_string_lossy().into_owned();
        assert!(name.starts_with("fleetq-5117ff40-"), "{name}");
        let mode = std::fs::metadata(&one.0).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o700);
        std::fs::create_dir_all(one.0.join("deep/er")).unwrap();
        std::fs::write(one.0.join("deep/er/file"), b"x").unwrap();
        let (gone, kept) = (one.0.clone(), two.0.clone());
        drop(one);
        assert!(!gone.exists() && kept.exists());
        // Without a usable /tmp the run's own directory holds it.
        let run = tempfile::tempdir().unwrap();
        assert!(RunDir::tmp_in(&run.path().join("missing"), "x").is_err());
        let fallback = RunDir::tmp("x", run.path());
        assert!(fallback.0.starts_with("/tmp") || fallback.0 == run.path().join("tmp"));
    }

    #[test]
    fn settle_is_bounded_and_reports_last_reason() {
        let started = Instant::now();
        let reason = settle(Duration::from_millis(50), || {
            anyhow::bail!("read tracked process pid 2789: Operation not permitted")
        })
        .unwrap_err();
        assert!(reason.contains("pid 2789"), "{reason}");
        assert!(started.elapsed() < Duration::from_secs(2));
        let mut attempts = 0;
        settle(Duration::from_secs(5), || {
            attempts += 1;
            Ok(attempts == 3)
        })
        .unwrap();
        assert_eq!(attempts, 3);
    }

    #[test]
    fn real_tree_cleanup_confirms_and_reaps_root() {
        let dir = tempfile::tempdir().unwrap();
        let (pid, token) = sleeper();
        let root = process_tree::enroll(&Native, pid, token);
        let mut guard = GroupGuard {
            pid,
            tree: Some(ProcessTree::new(dir.path(), root).unwrap()),
            armed: true,
        };
        guard.cleanup(Duration::from_secs(5)).unwrap();
        let reaped = guard.reap().unwrap();
        assert!(libc::WIFSIGNALED(reaped.status));
        assert_eq!(libc::WTERMSIG(reaped.status), libc::SIGKILL);
    }

    /// Job 6faba084: a tracked PID that cannot be identified used to make
    /// GroupGuard::drop retry forever with the root unreaped and no result.
    #[test]
    fn unresolved_member_ends_in_monitoring_failed_and_root_is_reaped() {
        let dir = tempfile::tempdir().unwrap();
        let (pid, token) = sleeper();
        let host = FakeHost::default();
        host.insert(
            pid,
            Proc::Ours {
                token,
                start_us: 1,
                parent: 1,
                group: pid,
            },
        );
        host.insert(
            2789,
            Proc::Ours {
                token: token + 1,
                start_us: 2,
                parent: pid,
                group: pid,
            },
        );
        let root = process_tree::enroll(&host, pid, token);
        let mut tree = ProcessTree::with_host(host.clone(), dir.path(), root).unwrap();
        tree.refresh().unwrap();
        // Same start time, different real uid: never positively identifiable.
        host.insert(
            2789,
            Proc::Foreign {
                start_us: 2,
                uid: 0,
            },
        );
        let mut guard = GroupGuard {
            pid,
            tree: Some(tree),
            armed: true,
        };
        let started = Instant::now();
        let cleanup = guard.cleanup(Duration::from_millis(200));
        let reaped = guard.reap();
        assert!(started.elapsed() < Duration::from_secs(10));
        let reason = cleanup.as_ref().unwrap_err();
        assert!(reason.contains("pid 2789"), "{reason}");
        // The fake never delivers signals, so the root was still running and
        // the guard killed and reaped it directly.
        let status = std::process::ExitStatus::from_raw(reaped.as_ref().unwrap().status);
        assert_eq!(status.signal(), Some(libc::SIGKILL));
        assert!(!host.signals().iter().any(|(p, _)| *p == 2789));
        let outcome = failure_outcome(
            &anyhow::anyhow!("unresolved tracked processes"),
            cleanup,
            reaped,
            Duration::from_secs(3),
            Stats::default(),
        );
        assert_eq!(outcome.state, JobState::MonitoringFailed);
        assert_eq!(outcome.signal, Some(libc::SIGKILL));
        let message = outcome.message.unwrap();
        assert!(message.contains("cleanup unresolved"), "{message}");
        assert!(message.contains("pid 2789"), "{message}");
    }
}
