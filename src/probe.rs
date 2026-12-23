//! Probes: short commands run on a host at once, outside the job queue.
//!
//! A probe is not a job. It has no record in the store, no queue, workspace, setup,
//! hooks or memory reservation, and it skips the scheduling pipeline. The daemon runs it
//! on a worker thread under limits of its own, and the host runs it under the job
//! supervisor with a fixed spec (`fleetq __probe-run`). Each probe leaves one line in
//! `probes.jsonl` in the daemon's state directory.
//!
//! A probe on an ssh host goes through an ssh master kept for probes only, with its
//! socket under the daemon's state, so no job session or interactive login shares it.

use crate::{
    hosts::{shell_word, HostConfig},
    model::*,
    native,
};
use anyhow::{anyhow, ensure, Context as _, Result};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap},
    fs::File,
    io::{Read, Write},
    os::{
        fd::{AsRawFd, FromRawFd},
        unix::fs::{DirBuilderExt, OpenOptionsExt, PermissionsExt},
    },
    path::{Path, PathBuf},
    process::{Command, Stdio},
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

pub const TIMEOUT: Duration = Duration::from_secs(60);
pub const MEMORY_BYTES: u64 = 256 << 20;
pub const MONITOR_MS: u64 = 50;
pub const OUTPUT_CAP: u64 = 64 << 10;
pub const NICE: i32 = 10;
/// How much of each stream `probes.jsonl` keeps.
pub const RECORDED_BYTES: usize = 4096;
pub const PER_HOST: usize = 2;
pub const PER_OWNER: usize = 4;
pub const OWNER_PER_MINUTE: u32 = 30;
pub const HOST_PER_MINUTE: u32 = 60;
/// How long the daemon waits for one attempt's answer: the probe's own limit, plus
/// connection setup and cleanup on the host.
pub const ANSWER_LIMIT: Duration = Duration::from_secs(90);
/// How long a client waits for the daemon: a failed attempt through the master and the
/// direct retry.
pub const CLIENT_PATIENCE: Duration = Duration::from_secs(200);
pub const LOG: &str = "probes.jsonl";
/// The names a probe takes from its host's own environment; everything else comes from
/// the spec.
const HOST_ENV: &[&str] = &[
    "PATH", "HOME", "USER", "LOGNAME", "SHELL", "TMPDIR", "LANG", "LC_ALL", "LC_CTYPE",
];
/// The longest control path ssh can bind: it adds a 17-byte suffix while it binds, and
/// a unix socket path stops near 104 bytes on macOS.
const CONTROL_PATH_MAX: usize = 104 - 17 - 1;

/// What `fleetq __probe-run` reads on stdin.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Spec {
    pub argv: Vec<String>,
    /// Set after the host's own PATH, HOME and the like: the host's `[hosts.env]`.
    #[serde(default)]
    pub env: BTreeMap<String, String>,
}

/// What `fleetq __probe-run` prints on stdout.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Ran {
    pub state: JobState,
    pub exit_code: Option<i32>,
    pub signal: Option<i32>,
    pub message: Option<String>,
    pub run_ms: u64,
    pub peak_memory_bytes: u64,
    pub stdout: String,
    pub stderr: String,
    pub stdout_truncated: bool,
    pub stderr_truncated: bool,
}

/// One line of `probes.jsonl`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Record {
    pub at_ms: u64,
    pub owner: String,
    pub host: String,
    pub argv: Vec<String>,
    /// `local`, `master` (the probe-only ssh master) or `direct`.
    pub via: String,
    pub duration_ms: u64,
    pub state: Option<JobState>,
    pub exit_code: Option<i32>,
    pub signal: Option<i32>,
    pub peak_memory_bytes: u64,
    pub stdout: String,
    pub stderr: String,
    /// Why the probe has no result: the host could not be reached, say.
    pub error: Option<String>,
}

/// A probe the limits turned away.
#[derive(Debug)]
pub struct Refused {
    /// The limit, with whose it is: `2 running probes per host (host-a)`.
    pub limit: String,
    pub retry_after_ms: u64,
    /// Refused for probes still running, which end within `TIMEOUT`.
    pub busy: bool,
}
impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "probe refused by the limit of {}; ", self.limit)?;
        if self.busy {
            write!(
                f,
                "retry when one of them ends, within {} s",
                TIMEOUT.as_secs()
            )
        } else {
            write!(f, "retry in {} s", self.retry_after_ms.div_ceil(1000))
        }
    }
}
impl std::error::Error for Refused {}

/// Whom a limit counts: a host or an owner.
#[derive(Clone, PartialEq, Eq, Hash)]
enum Who {
    Host(String),
    Owner(String),
}
impl Who {
    /// (running at once, per minute, the word for it, the name)
    fn limits(&self) -> (usize, u32, &'static str, &str) {
        match self {
            Who::Host(name) => (PER_HOST, HOST_PER_MINUTE, "host", name),
            Who::Owner(name) => (PER_OWNER, OWNER_PER_MINUTE, "owner", name),
        }
    }
}
/// A token bucket: `tokens` at `at`, refilled at the per-minute rate up to that rate.
struct Bucket {
    tokens: f64,
    at: Instant,
}

/// Probes running and probes started lately, per host and per owner.
#[derive(Default)]
pub struct Limits {
    running: HashMap<Who, usize>,
    buckets: HashMap<Who, Bucket>,
}
impl Limits {
    fn tokens(&self, who: &Who, now: Instant) -> f64 {
        let rate = f64::from(who.limits().1);
        self.buckets.get(who).map_or(rate, |b| {
            (b.tokens + now.saturating_duration_since(b.at).as_secs_f64() * rate / 60.0).min(rate)
        })
    }
    pub fn admit(&mut self, owner: &str, host: &str, now: Instant) -> Result<(), Refused> {
        let whos = [Who::Host(host.into()), Who::Owner(owner.into())];
        for who in &whos {
            let (cap, _, kind, name) = who.limits();
            if self.running.get(who).copied().unwrap_or(0) >= cap {
                return Err(Refused {
                    limit: format!("{cap} running probes per {kind} ({name})"),
                    retry_after_ms: TIMEOUT.as_millis() as u64,
                    busy: true,
                });
            }
        }
        for who in &whos {
            let (_, rate, kind, name) = who.limits();
            let tokens = self.tokens(who, now);
            if tokens < 1.0 {
                return Err(Refused {
                    limit: format!("{rate} probes per minute per {kind} ({name})"),
                    retry_after_ms: ((1.0 - tokens) * 60_000.0 / f64::from(rate)).ceil() as u64,
                    busy: false,
                });
            }
        }
        // A full bucket is the same as none.
        let full: Vec<Who> = self
            .buckets
            .keys()
            .filter(|w| self.tokens(w, now) >= f64::from(w.limits().1))
            .cloned()
            .collect();
        for who in full {
            self.buckets.remove(&who);
        }
        for who in whos {
            let tokens = self.tokens(&who, now) - 1.0;
            self.buckets.insert(who.clone(), Bucket { tokens, at: now });
            *self.running.entry(who).or_default() += 1;
        }
        Ok(())
    }
    pub fn release(&mut self, owner: &str, host: &str) {
        for who in [Who::Host(host.into()), Who::Owner(owner.into())] {
            if let Some(n) = self.running.get_mut(&who) {
                *n -= 1;
                if *n == 0 {
                    self.running.remove(&who);
                }
            }
        }
    }
}

/// The supervisor spec a probe runs under, with its files in `dir` and its command in
/// `dir/work`.
pub fn run_spec(dir: &Path, spec: &Spec) -> RunSpec {
    let mut env: BTreeMap<String, String> = HOST_ENV
        .iter()
        .filter_map(|k| Some((k.to_string(), std::env::var(k).ok()?)))
        .collect();
    env.extend(spec.env.clone());
    RunSpec {
        id: "probe".into(),
        context: Context {
            command: CommandSpec::Exec {
                argv: spec.argv.clone(),
            },
            cwd: dir.join("work").display().to_string(),
            env,
            umask: None,
        },
        timeout_ms: TIMEOUT.as_millis() as u64,
        memory_bytes: MEMORY_BYTES,
        monitor_ms: MONITOR_MS,
        log_cap_bytes: OUTPUT_CAP,
        stall_after_ms: None,
        stall_min_cpu_ms: 0,
        stall_requires_pressure: false,
        stall_class: None,
        hooks: Vec::new(),
        hook_env: BTreeMap::new(),
        workspace: None,
        relay: false,
        pause_budget_ms: None,
        rerun: 0,
        keepalive: false,
        detach_on_eof: false,
    }
}

/// The probe-only master's control socket for `host`, or None when the path would be
/// too long for a unix socket (or holds a character ssh would read as its own).
pub fn control_path(state: &Path, host: &HostConfig) -> Option<PathBuf> {
    let key = format!("{}\0{}", host.name, host.ssh.as_deref().unwrap_or(""));
    let digest = Sha256::digest(key.as_bytes());
    let name: String = digest[..6].iter().map(|b| format!("{b:02x}")).collect();
    let path = state.join("ssh").join(name);
    let text = path.to_str()?;
    (text.len() <= CONTROL_PATH_MAX && !text.contains(['"', '%'])).then_some(path)
}

fn control_option(path: &Path) -> String {
    format!("ControlPath=\"{}\"", path.display())
}

/// ssh for one probe on `host`, through the master at `master` when given, else on a
/// connection of its own. fleetq's options come first, so they win over the host's.
pub fn ssh(host: &HostConfig, master: Option<&Path>) -> Option<Command> {
    let control = master.map(control_option);
    let options: Vec<&str> = match &control {
        Some(path) => vec![
            "-o",
            "ControlMaster=auto",
            "-o",
            path,
            "-o",
            "ControlPersist=10m",
            "-o",
            "ConnectTimeout=10",
        ],
        None => vec![
            "-o",
            "ControlMaster=no",
            "-o",
            "ControlPath=none",
            "-o",
            "ConnectTimeout=10",
        ],
    };
    let mut cmd = host.ssh_command_with(&options)?;
    cmd.arg(format!("{} __probe-run", shell_word(&host.bin)));
    Some(cmd)
}

/// `ssh -O <op>` for the master at `path`: `check` or `exit`. Whether it succeeded.
fn master_op(host: &HostConfig, path: &Path, op: &str) -> bool {
    let control = control_option(path);
    let Some(mut cmd) = host.ssh_command_with(&["-o", &control, "-O", op]) else {
        return false;
    };
    cmd.stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .ok()
        .and_then(|child| crate::remote::finish_within(child, None, Duration::from_secs(10)).ok())
        .is_some_and(|out| out.status.success())
}

/// The first `RECORDED_BYTES` of `text`, cut at a character boundary.
fn head(text: &str) -> String {
    let mut end = text.len().min(RECORDED_BYTES);
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    text[..end].into()
}

pub fn record_line(record: &Record) -> Vec<u8> {
    let mut kept = record.clone();
    kept.stdout = head(&record.stdout);
    kept.stderr = head(&record.stderr);
    let mut line = serde_json::to_vec(&kept).unwrap_or_default();
    line.push(b'\n');
    line
}

/// Drop the lines of `path` recorded before `cutoff_ms`, and any line that is not a record.
pub fn prune_file(path: &Path, cutoff_ms: u64) -> Result<()> {
    let text = match std::fs::read_to_string(path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        read => read?,
    };
    let kept: Vec<&str> = text
        .lines()
        .filter(|l| serde_json::from_str::<Record>(l).is_ok_and(|r| r.at_ms >= cutoff_ms))
        .collect();
    if kept.len() == text.lines().count() {
        return Ok(());
    }
    let temp = path.with_extension("jsonl.tmp");
    let mut body = kept.join("\n");
    if !body.is_empty() {
        body.push('\n');
    }
    std::fs::write(&temp, body)?;
    std::fs::rename(temp, path)?;
    Ok(())
}

/// The daemon's probe state: the limits, and the log's writer.
#[derive(Clone, Default)]
pub struct Probes {
    limits: Arc<Mutex<Limits>>,
    log: Arc<Mutex<()>>,
}
/// A probe's place under the limits, given back when it drops.
pub struct Slot {
    limits: Arc<Mutex<Limits>>,
    owner: String,
    host: String,
}
impl Drop for Slot {
    fn drop(&mut self) {
        if let Ok(mut l) = self.limits.lock() {
            l.release(&self.owner, &self.host);
        }
    }
}
impl Probes {
    pub fn admit(&self, owner: &str, host: &str) -> Result<Slot, Refused> {
        self.limits
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .admit(owner, host, Instant::now())?;
        Ok(Slot {
            limits: self.limits.clone(),
            owner: owner.into(),
            host: host.into(),
        })
    }
    pub fn prune(&self, state: &Path, cutoff_ms: u64) -> Result<()> {
        let _log = self.log.lock().unwrap_or_else(|e| e.into_inner());
        prune_file(&state.join(LOG), cutoff_ms)
    }
    fn append(&self, state: &Path, record: &Record) -> Result<()> {
        let _log = self.log.lock().unwrap_or_else(|e| e.into_inner());
        std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .mode(0o600)
            .open(state.join(LOG))?
            .write_all(&record_line(record))?;
        Ok(())
    }
}

/// Why one attempt has no answer: the connection failed (worth one direct retry), or
/// the host's fleetq answered with an error.
enum Failure {
    Link(String),
    Probe(String),
}
impl Failure {
    fn into_error(self) -> anyhow::Error {
        match self {
            Failure::Link(m) | Failure::Probe(m) => anyhow!(m),
        }
    }
}

/// Run `cmd`, a `fleetq __probe-run` here or over ssh, with `spec` on its stdin.
fn attempt(mut cmd: Command, spec: &[u8]) -> Result<Ran, Failure> {
    let child = cmd
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|e| Failure::Link(format!("start the probe: {e}")))?;
    let out = crate::remote::finish_within(child, Some(spec.to_vec()), ANSWER_LIMIT)
        .map_err(|e| Failure::Probe(format!("{e:#}")))?;
    if out.status.success() {
        if let Ok(ran) = serde_json::from_slice(&out.stdout) {
            return Ok(ran);
        }
    }
    let why = format!(
        "probe ended with {}: {}",
        out.status,
        String::from_utf8_lossy(&out.stderr).trim()
    );
    // ssh exits 255 for its own errors, a lost connection among them.
    Err(match out.status.code() {
        Some(255) | None => Failure::Link(why),
        Some(_) => Failure::Probe(why),
    })
}

/// An admitted probe, ready to run on a worker thread.
pub struct Call {
    pub slot: Slot,
    pub host: HostConfig,
    pub argv: Vec<String>,
    pub state: PathBuf,
    pub probes: Probes,
}
impl Call {
    pub fn run(self) -> Result<serde_json::Value> {
        let (at_ms, started) = (wall_ms(), Instant::now());
        let spec = serde_json::to_vec(&Spec {
            argv: self.argv.clone(),
            env: self.host.env.clone(),
        })?;
        let (via, ran) = if self.host.is_local() {
            let ran = std::env::current_exe()
                .map_err(|e| Failure::Link(e.to_string()))
                .and_then(|exe| {
                    let mut cmd = Command::new(exe);
                    cmd.arg("__probe-run");
                    attempt(cmd, &spec)
                });
            ("local", ran.map_err(Failure::into_error))
        } else {
            self.remote(&spec)
        };
        let record = Record {
            at_ms,
            owner: self.slot.owner.clone(),
            host: self.host.name.clone(),
            argv: self.argv.clone(),
            via: via.into(),
            duration_ms: started.elapsed().as_millis() as u64,
            state: ran.as_ref().ok().map(|r| r.state),
            exit_code: ran.as_ref().ok().and_then(|r| r.exit_code),
            signal: ran.as_ref().ok().and_then(|r| r.signal),
            peak_memory_bytes: ran.as_ref().map_or(0, |r| r.peak_memory_bytes),
            stdout: ran.as_ref().map_or(String::new(), |r| r.stdout.clone()),
            stderr: ran.as_ref().map_or(String::new(), |r| r.stderr.clone()),
            error: ran.as_ref().err().map(|e| format!("{e:#}")),
        };
        if let Err(e) = self.probes.append(&self.state, &record) {
            eprintln!("fleetq: record probe in {LOG}: {e:#}");
        }
        let ran = ran.with_context(|| format!("probe on {}", self.host.name))?;
        let mut value = serde_json::to_value(ran)?;
        value["host"] = self.host.name.clone().into();
        value["via"] = via.into();
        value["duration_ms"] = record.duration_ms.into();
        Ok(value)
    }

    /// Through the probe-only master; when that fails on the connection, close the
    /// master and try once more on a connection of its own.
    fn remote(&self, spec: &[u8]) -> (&'static str, Result<Ran>) {
        let host = &self.host;
        if let Some(path) = control_path(&self.state, host).filter(|p| self.master_ready(p)) {
            match attempt(ssh(host, Some(&path)).expect("an ssh host"), spec) {
                Ok(ran) => return ("master", Ok(ran)),
                Err(Failure::Probe(e)) => return ("master", Err(anyhow!(e))),
                Err(Failure::Link(e)) => {
                    eprintln!(
                        "fleetq: probe on {} through its master: {e}; connecting directly",
                        host.name
                    );
                    master_op(host, &path, "exit");
                }
            }
        }
        let ran = attempt(ssh(host, None).expect("an ssh host"), spec);
        ("direct", ran.map_err(Failure::into_error))
    }

    /// Whether the master at `path` may be used: its directory is private, and a socket
    /// left there answers a check (one that does not is closed, and ssh starts another).
    fn master_ready(&self, path: &Path) -> bool {
        let Some(dir) = path.parent() else {
            return false;
        };
        let private = std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(dir)
            .and_then(|()| std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700)));
        if let Err(e) = private {
            eprintln!("fleetq: probe master directory {}: {e}", dir.display());
            return false;
        }
        if path.exists() && !master_op(&self.host, path, "check") {
            master_op(&self.host, path, "exit");
            let _ = std::fs::remove_file(path);
        }
        true
    }
}

/// `fleetq __probe-run`: read a spec on stdin, run it under the supervisor, print what
/// happened as one JSON line.
pub fn main() -> Result<()> {
    let mut input = Vec::new();
    std::io::stdin()
        .take(4 << 20)
        .read_to_end(&mut input)
        .context("read the probe spec")?;
    let spec: Spec = serde_json::from_slice(&input).context("probe spec")?;
    ensure!(
        spec.argv.first().is_some_and(|a| !a.is_empty()),
        "a probe needs a command"
    );
    let mut answer = take_stdio()?;
    let ran = run_here(&spec)?;
    serde_json::to_writer(&mut answer, &ran)?;
    answer.write_all(b"\n")?;
    Ok(())
}

/// Give the supervisor the stdio it expects of a daemon, and keep stdout for the answer.
/// It reads fd 0 as its control channel and ends the run at EOF: a probe has nobody to
/// say anything there, so fd 0 becomes a pipe that never ends. It writes its events to
/// fd 1: they go to /dev/null.
fn take_stdio() -> Result<File> {
    let mut fds = [0; 2];
    // SAFETY: plain descriptor calls; each result is checked.
    unsafe {
        ensure!(
            libc::pipe(fds.as_mut_ptr()) == 0,
            "pipe: {}",
            std::io::Error::last_os_error()
        );
        // The write end stays open, unused, until this process exits; no child gets it.
        libc::fcntl(fds[1], libc::F_SETFD, libc::FD_CLOEXEC);
        ensure!(
            libc::dup2(fds[0], 0) == 0,
            "dup2: {}",
            std::io::Error::last_os_error()
        );
        libc::close(fds[0]);
        let answer = libc::fcntl(1, libc::F_DUPFD_CLOEXEC, 3);
        ensure!(answer >= 0, "dup: {}", std::io::Error::last_os_error());
        let null = std::fs::OpenOptions::new().write(true).open("/dev/null")?;
        ensure!(
            libc::dup2(null.as_raw_fd(), 1) == 1,
            "dup2: {}",
            std::io::Error::last_os_error()
        );
        Ok(File::from_raw_fd(answer))
    }
}

/// Removes the probe's directory however the run ends.
struct Scratch(PathBuf);
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn run_here(spec: &Spec) -> Result<Ran> {
    native::initialize_supervisor()?;
    // SAFETY: lowers this process's priority, which the command inherits.
    unsafe { libc::nice(NICE) };
    let dir = std::env::temp_dir().join(format!("fleetq-probe-{}", uuid::Uuid::new_v4()));
    std::fs::DirBuilder::new().mode(0o700).create(&dir)?;
    let scratch = Scratch(dir);
    let dir = &scratch.0;
    std::fs::create_dir(dir.join("work"))?;
    let run = run_spec(dir, spec);
    native::atomic_json(&dir.join("spec.json"), &run)?;
    let o = crate::supervisor::execute(dir, &run)?;
    let read = |name: &str| {
        String::from_utf8_lossy(&std::fs::read(dir.join(name)).unwrap_or_default()).into_owned()
    };
    let message = match o.state {
        JobState::TimedOut => Some(format!(
            "probe time limit of {} s exceeded",
            TIMEOUT.as_secs()
        )),
        _ => o.message.clone(),
    };
    Ok(Ran {
        state: o.state,
        exit_code: o.exit_code,
        signal: o.signal,
        message,
        run_ms: o.elapsed_ms,
        peak_memory_bytes: o
            .stats
            .peak_sampled_footprint_bytes
            .max(o.stats.peak_sampled_rss_bytes)
            .max(o.command_max_rss_bytes),
        stdout: read("stdout"),
        stderr: read("stderr"),
        stdout_truncated: o.stdout_truncated,
        stderr_truncated: o.stderr_truncated,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(start: Instant, secs: f64) -> Instant {
        start + Duration::from_secs_f64(secs)
    }

    #[test]
    fn a_third_running_probe_on_a_host_is_refused_naming_the_host_limit() {
        let (mut l, t) = (Limits::default(), Instant::now());
        l.admit("a", "host-a", t).unwrap();
        l.admit("b", "host-a", t).unwrap();
        let refused = l.admit("c", "host-a", t).unwrap_err();
        assert!(
            refused.limit.contains("2 running probes per host"),
            "{refused}"
        );
        assert!(refused.to_string().contains("host-a"), "{refused}");
        // Another host is not affected, and an ended probe frees its place.
        l.admit("c", "build-box", t).unwrap();
        l.release("a", "host-a");
        l.admit("c", "host-a", t).unwrap();
    }

    #[test]
    fn a_fifth_running_probe_of_one_owner_is_refused_naming_the_owner_limit() {
        let (mut l, t) = (Limits::default(), Instant::now());
        for host in ["h1", "h2", "h3", "h4"] {
            l.admit("agent-1", host, t).unwrap();
        }
        let refused = l.admit("agent-1", "h5", t).unwrap_err();
        assert!(
            refused.limit.contains("4 running probes per owner"),
            "{refused}"
        );
        assert!(refused.to_string().contains("agent-1"), "{refused}");
        l.admit("agent-2", "h5", t).unwrap();
    }

    #[test]
    fn an_owner_gets_30_probes_a_minute_and_is_told_when_to_retry() {
        let (mut l, t) = (Limits::default(), Instant::now());
        for i in 0..30 {
            let host = format!("h{i}");
            l.admit("agent-1", &host, t).unwrap();
            l.release("agent-1", &host);
        }
        let refused = l.admit("agent-1", "h-next", t).unwrap_err();
        assert!(
            refused.limit.contains("30 probes per minute per owner"),
            "{refused}"
        );
        // One token comes back every 2 s.
        assert_eq!(refused.retry_after_ms, 2000, "{refused}");
        assert!(refused.to_string().contains("retry in 2 s"), "{refused}");
        assert!(l.admit("agent-1", "h-next", at(t, 1.0)).is_err());
        l.admit("agent-1", "h-next", at(t, 2.0)).unwrap();
        // A refused probe takes no token from the host's bucket either.
        l.admit("agent-2", "h-next", at(t, 2.0)).unwrap();
    }

    #[test]
    fn a_host_gets_60_probes_a_minute_across_owners() {
        let (mut l, t) = (Limits::default(), Instant::now());
        for i in 0..60 {
            let owner = format!("agent-{}", i % 3);
            l.admit(&owner, "host-a", at(t, i as f64 * 0.001)).unwrap();
            l.release(&owner, "host-a");
        }
        let refused = l.admit("agent-9", "host-a", at(t, 0.1)).unwrap_err();
        assert!(
            refused.limit.contains("60 probes per minute per host"),
            "{refused}"
        );
        assert!(refused.retry_after_ms > 0 && refused.retry_after_ms <= 1000);
    }

    #[test]
    fn a_dropped_slot_gives_its_place_back() {
        let probes = Probes::default();
        let a = probes.admit("agent-1", "host-a").unwrap();
        let _b = probes.admit("agent-2", "host-a").unwrap();
        assert!(probes.admit("agent-3", "host-a").is_err());
        drop(a);
        probes.admit("agent-3", "host-a").unwrap();
    }

    #[test]
    fn a_probe_runs_under_the_fixed_caps_in_its_temporary_directory() {
        let dir = Path::new("/tmp/fleetq-probe-x");
        let spec = Spec {
            argv: vec!["uptime".into()],
            env: BTreeMap::from([("PATH".into(), "/usr/bin".into())]),
        };
        let r = run_spec(dir, &spec);
        assert_eq!(r.timeout_ms, 60_000);
        assert_eq!(r.memory_bytes, 256 << 20);
        assert_eq!(r.monitor_ms, 50);
        assert_eq!(r.log_cap_bytes, 64 << 10);
        assert_eq!(r.stall_after_ms, None);
        assert!(r.hooks.is_empty() && !r.relay && !r.keepalive);
        assert_eq!(r.context.cwd, "/tmp/fleetq-probe-x/work");
        assert_eq!(r.context.env["PATH"], "/usr/bin");
        assert!(matches!(&r.context.command, CommandSpec::Exec { argv } if argv == &spec.argv));
    }

    fn remote(options: &[&str]) -> HostConfig {
        let mut h = HostConfig::local("build-box", 2);
        h.ssh = Some("user@build-box".into());
        h.ssh_options = options.iter().map(|s| s.to_string()).collect();
        h
    }
    fn args(cmd: &Command) -> Vec<String> {
        cmd.get_args()
            .map(|a| a.to_string_lossy().into_owned())
            .collect()
    }

    #[test]
    fn the_probe_master_options_come_before_the_hosts_own() {
        let host = remote(&["-o", "ControlMaster=no", "-o", "ControlPath=none"]);
        let path = Path::new("/state/ssh/0123456789ab");
        let a = args(&ssh(&host, Some(path)).unwrap());
        let ours = a
            .iter()
            .position(|x| x == "ControlMaster=auto")
            .expect("auto");
        let theirs = a.iter().position(|x| x == "ControlMaster=no").unwrap();
        assert!(ours < theirs, "{a:?}");
        let cp = a
            .iter()
            .position(|x| x == "ControlPath=\"/state/ssh/0123456789ab\"")
            .unwrap_or_else(|| panic!("control path missing: {a:?}"));
        assert!(cp < a.iter().position(|x| x == "ControlPath=none").unwrap());
        assert!(a.contains(&"ControlPersist=10m".to_string()), "{a:?}");
        assert!(a.last().unwrap().ends_with("__probe-run"), "{a:?}");
        // Direct: no master at all, whatever the host's options say.
        let d = args(&ssh(&remote(&["-o", "ControlMaster=auto"]), None).unwrap());
        let no = d.iter().position(|x| x == "ControlMaster=no").expect("no");
        assert!(no < d.iter().position(|x| x == "ControlMaster=auto").unwrap());
        assert!(d.contains(&"ControlPath=none".to_string()), "{d:?}");
    }

    #[test]
    fn the_control_path_is_short_and_private_to_the_host() {
        let state = Path::new("/Users/someone/Library/Application Support/fleetq");
        let a = control_path(state, &remote(&[])).unwrap();
        let mut other = remote(&[]);
        other.name = "host-a".into();
        let b = control_path(state, &other).unwrap();
        assert_ne!(a, b);
        assert!(a.starts_with(state.join("ssh")), "{a:?}");
        // ssh adds a 17-byte suffix while it binds; unix sockets stop near 104 bytes.
        assert!(a.as_os_str().len() + 17 < 104, "{a:?}");
        let deep = Path::new("/").join("d".repeat(90));
        assert_eq!(control_path(&deep, &remote(&[])), None);
    }

    #[test]
    fn a_record_keeps_the_first_4_kib_of_each_stream() {
        let r = Record {
            at_ms: 1,
            owner: "agent-1".into(),
            host: "host-a".into(),
            argv: vec!["uptime".into()],
            via: "master".into(),
            duration_ms: 12,
            state: Some(JobState::Succeeded),
            exit_code: Some(0),
            signal: None,
            peak_memory_bytes: 1 << 20,
            stdout: "x".repeat(10_000),
            stderr: "é".repeat(3000),
            error: None,
        };
        let line = record_line(&r);
        assert_eq!(*line.last().unwrap(), b'\n');
        let back: Record = serde_json::from_slice(&line).unwrap();
        assert_eq!(back.stdout.len(), RECORDED_BYTES);
        assert!(back.stderr.len() <= RECORDED_BYTES && back.stderr.len() > 4000);
        assert_eq!(
            (back.owner.as_str(), back.host.as_str()),
            ("agent-1", "host-a")
        );
    }

    #[test]
    fn pruning_drops_lines_older_than_retention() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join(LOG);
        let line = |at| {
            let mut r: Record = serde_json::from_value(serde_json::json!({
                "at_ms": 0, "owner": "o", "host": "h", "argv": ["true"], "via": "local",
                "duration_ms": 1, "state": null, "exit_code": null, "signal": null,
                "peak_memory_bytes": 0, "stdout": "", "stderr": "", "error": null}))
            .unwrap();
            r.at_ms = at;
            record_line(&r)
        };
        std::fs::write(&path, [line(100), line(200), line(300)].concat()).unwrap();
        prune_file(&path, 200).unwrap();
        let kept: Vec<u64> = std::fs::read_to_string(&path)
            .unwrap()
            .lines()
            .map(|l| serde_json::from_str::<Record>(l).unwrap().at_ms)
            .collect();
        assert_eq!(kept, [200, 300]);
        prune_file(&dir.path().join("absent.jsonl"), 200).unwrap();
    }
}
