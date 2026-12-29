//! Running a job on a remote host over plain ssh.
//!
//! The daemon runs a remote job under an ordinary local supervisor whose command is
//! `fleetq __remote`. This helper uploads the job's spec, starts `fleetq __supervise` on the
//! host through `ssh -T` (the remote supervisor enforces the job's timeout, memory cap and
//! stall watchdog there), relays cancellation, then fetches the remote result and logs.
//! The logs are replayed on the helper's own stdout/stderr, so the local job directory
//! holds the job's output; the remote outcome is saved as `remote-result.json` for the
//! daemon. Killing the local tree drops the ssh connection, and the remote supervisor
//! then interrupts and cleans up its own tree: no remote daemon, no inbound ports.

use crate::{
    checks::git,
    hooks::{HoldSpec, HookAt, HookSpec},
    hosts::shell_word,
    hosts::HostConfig,
    model::RunSpec,
};
use anyhow::{bail, ensure, Context, Result};
use std::{
    io::{Read, Write},
    path::Path,
    process::{Child, Command, Stdio},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc, Mutex,
    },
    time::{Duration, Instant},
};

/// Names whose caller-side values mean nothing on another machine; the remote's own
/// login values replace them.
const HOST_LOCAL_ENV: &[&str] = &["PATH", "HOME", "USER", "LOGNAME", "SHELL", "TMPDIR"];

pub const REMOTE_SPEC: &str = "remote-spec.json";
pub const REMOTE_RESULT: &str = "remote-result.json";
/// The host supervisor's latest sample, kept in the local job directory by the helper.
pub const REMOTE_STATS: &str = "remote-stats.json";
/// Present in the local job directory while the memory pool wants the job paused.
pub const PAUSE_REQUEST: &str = "pause-requested";

/// Whether the host's supervisor holds the job stopped, as it last confirmed. Kept in
/// the local job directory by the helper; absent until the first confirmation.
pub const REMOTE_PAUSED: &str = "remote-paused.json";

/// What the helper of a remote job is doing, kept in the local job directory for `status`.
pub const STAGE: &str = "stage.json";

/// One stage of a remote job's start: `sync` (find what the host's cache lacks and build
/// the bundle), `upload` (send it), `supervise` (the host runs the job).
#[derive(Debug, Clone, serde::Serialize, serde::Deserialize, PartialEq)]
pub struct Stage {
    pub stage: String,
    pub host: String,
    pub since_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bundle_bytes: Option<u64>,
}

fn set_stage(local_dir: &Path, stage: &str, host: &str, bundle_bytes: Option<u64>) {
    let stage = Stage {
        stage: stage.into(),
        host: host.into(),
        since_ms: crate::model::wall_ms(),
        bundle_bytes,
    };
    let _ = crate::native::atomic_json(&local_dir.join(STAGE), &stage);
}

/// The stage the helper of the job in `local_dir` last reported.
pub fn read_stage(local_dir: &Path) -> Option<Stage> {
    serde_json::from_slice(&std::fs::read(local_dir.join(STAGE)).ok()?).ok()
}

fn megabytes(bytes: u64) -> String {
    format!("{:.1} MB", bytes as f64 / 1e6)
}

/// What a sync past its limit ends with.
fn sync_timeout_message(host: &str, limit: Duration, bundle_bytes: Option<u64>) -> String {
    format!(
        "sync to {host} exceeded {} (bundle {})",
        humantime::format_duration(limit),
        bundle_bytes.map_or_else(|| "not built yet".into(), megabytes)
    )
}

/// `limit`, cut short to what is left before `deadline`.
fn within(limit: Duration, deadline: Option<Instant>) -> Duration {
    deadline.map_or(limit, |d| {
        limit.min(d.saturating_duration_since(Instant::now()))
    })
}

/// `(paused, the request it confirms)`.
pub fn read_paused(local_dir: &Path) -> Option<(bool, Option<u8>)> {
    serde_json::from_slice(&std::fs::read(local_dir.join(REMOTE_PAUSED)).ok()?).ok()
}

/// A run's directory on its host, under the host's `root`. A run that follows a killed
/// one (a retry after a watchdog kill or a lost connection, a rerun after a kill by the
/// memory pool) gets a directory of its own: the killed run's may still be there, with
/// logs that never came back and a supervisor that is still cleaning up.
pub fn remote_dir(root: &str, id: &str, rerun: u32) -> String {
    format!("{root}/jobs/{}", run_dir_name(id, rerun))
}
/// The name of a run's directory on its host, which is also what the host's workspace
/// registry calls it (`job/<name>`).
pub fn run_dir_name(id: &str, rerun: u32) -> String {
    match rerun {
        0 => id.to_string(),
        n => format!("{id}.rerun-{n}"),
    }
}

/// The latest sample the host's supervisor reported for the job in `local_dir`.
pub fn read_stats(local_dir: &Path) -> Option<crate::model::Stats> {
    serde_json::from_slice(&std::fs::read(local_dir.join(REMOTE_STATS)).ok()?).ok()
}

/// Keep the host supervisor's samples and pause confirmations where the local
/// supervisor reads them. Draining the events also keeps the remote supervisor from
/// blocking on a full pipe.
fn relay_events(events: impl Read, local_dir: &Path, heard: &dyn Fn(bool)) {
    // Replaced often and never needed after a crash: no fsync.
    let keep = |name: &str, value: Vec<u8>| {
        let temp = local_dir.join(format!("{name}.tmp"));
        if std::fs::write(&temp, value).is_ok() {
            let _ = std::fs::rename(&temp, local_dir.join(name));
        }
    };
    for line in std::io::BufRead::split(std::io::BufReader::new(events), b'\n') {
        let Ok(line) = line else { return };
        let event = serde_json::from_slice(&line);
        heard(matches!(event, Ok(crate::model::RunnerEvent::Alive)));
        match event {
            Ok(crate::model::RunnerEvent::Sample { stats, .. }) => {
                keep(REMOTE_STATS, serde_json::to_vec(&stats).unwrap_or_default())
            }
            Ok(crate::model::RunnerEvent::Paused { paused, seq }) => keep(
                REMOTE_PAUSED,
                serde_json::to_vec(&(paused, seq)).unwrap_or_default(),
            ),
            _ => {}
        }
    }
}

/// How long a short remote command (prepare, fetch, hook, remove) may take in all.
const SSH_LIMIT: Duration = Duration::from_secs(120);
/// How long the upload of a commit bundle may take.
const UPLOAD_LIMIT: Duration = Duration::from_secs(7200);
/// A supervisor that sends keepalives sends one every 5 s. This long without any event
/// from such a supervisor means the connection is gone, whatever ssh itself believes.
const LINK_SILENCE: Duration = Duration::from_secs(60);
pub const LINK_SILENCE_SEAM: &str = "FLEETQ_LINK_SILENCE_MS";
/// How often the helper tells the host's supervisor that the daemon side is alive.
const HEARTBEAT: Duration = Duration::from_secs(5);

/// ssh for one short command. It may share a multiplexed connection.
fn ssh(host: &HostConfig, remote_command: &str) -> Result<Command> {
    let mut cmd = host
        .ssh_command_with(&["-o", "ConnectTimeout=10"])
        .context("host has no ssh destination")?;
    cmd.arg(remote_command);
    Ok(cmd)
}

/// ssh for a session that lasts as long as the job (its supervisor, its log followers,
/// its dispatch holder), on a connection of its own. A shared master connection that
/// dies, or one the user's ssh configuration set up, would take every job on the host
/// with it; command-line options win over `~/.ssh/config`.
pub(crate) fn ssh_own(host: &HostConfig, remote_command: &str) -> Result<Command> {
    let mut cmd = host
        .ssh_command_with(&[
            "-o",
            "ControlMaster=no",
            "-o",
            "ControlPath=none",
            "-o",
            "ConnectTimeout=10",
        ])
        .context("host has no ssh destination")?;
    cmd.arg(remote_command);
    Ok(cmd)
}

/// Run on the remote host, capturing stdout; fails with the remote stderr, or when the
/// command has not finished within `SSH_LIMIT`.
fn ssh_output(host: &HostConfig, remote_command: &str, input: Option<&[u8]>) -> Result<Vec<u8>> {
    ssh_output_within(host, remote_command, input, SSH_LIMIT)
}
fn ssh_output_within(
    host: &HostConfig,
    remote_command: &str,
    input: Option<&[u8]>,
    limit: Duration,
) -> Result<Vec<u8>> {
    let child = ssh(host, remote_command)?
        .stdin(if input.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .context("start ssh")?;
    let out = finish_within(child, input.map(<[u8]>::to_vec), limit)
        .with_context(|| format!("{remote_command} on {}", host.name))?;
    ensure!(
        out.status.success(),
        "{} on {}: {}",
        remote_command,
        host.name,
        String::from_utf8_lossy(&out.stderr).trim()
    );
    Ok(out.stdout)
}

/// Feed `input` to a child and collect its output, or kill it once it has run for
/// `limit`: a connection that hangs after it was made must not hang its caller.
pub(crate) fn finish_within(
    mut child: Child,
    input: Option<Vec<u8>>,
    limit: Duration,
) -> Result<std::process::Output> {
    fn collect<R: Read + Send + 'static>(pipe: Option<R>) -> std::thread::JoinHandle<Vec<u8>> {
        std::thread::spawn(move || {
            let mut bytes = Vec::new();
            if let Some(mut pipe) = pipe {
                let _ = pipe.read_to_end(&mut bytes);
            }
            bytes
        })
    }
    if let (Some(bytes), Some(mut pipe)) = (input, child.stdin.take()) {
        std::thread::spawn(move || {
            let _ = pipe.write_all(&bytes);
        });
    }
    let (stdout, stderr) = (collect(child.stdout.take()), collect(child.stderr.take()));
    let started = Instant::now();
    let status = loop {
        if let Some(status) = child.try_wait()? {
            break status;
        }
        if started.elapsed() >= limit {
            let _ = child.kill();
            let _ = child.wait();
            bail!("no answer in {} s", limit.as_secs());
        }
        std::thread::sleep(Duration::from_millis(20));
    };
    Ok(std::process::Output {
        status,
        stdout: stdout.join().unwrap_or_default(),
        stderr: stderr.join().unwrap_or_default(),
    })
}

pub fn run(host_json: &str, local_dir: &Path) -> Result<i32> {
    let host: HostConfig = serde_json::from_str(host_json).context("host configuration")?;
    let mut spec: RunSpec = serde_json::from_slice(&std::fs::read(local_dir.join(REMOTE_SPEC))?)
        .context("remote spec")?;
    // Dispatch hooks start now, before the sync, in a holder; the rest run in the remote
    // supervisor. Without a holder (an older fleetq on the host, say) they run at start.
    let dispatch: Vec<HookSpec> = spec
        .hooks
        .iter()
        .filter(|h| h.at == HookAt::Dispatch)
        .cloned()
        .collect();
    let hold = if dispatch.is_empty() {
        None
    } else {
        let hold_spec = HoldSpec {
            hooks: dispatch,
            env: spec.hook_env.clone(),
        };
        Hold::start(&host, &hold_spec)
            .map_err(|e| {
                eprintln!(
                    "fleetq: dispatch hooks on {}: {e:#}; running them at start",
                    host.name
                )
            })
            .ok()
    };
    if hold.is_some() {
        spec.hooks.retain(|h| h.at != HookAt::Dispatch);
    }
    let result = run_job(&host, spec, local_dir);
    if let Some(hold) = hold {
        let state = std::fs::read(local_dir.join(REMOTE_RESULT))
            .ok()
            .and_then(|b| serde_json::from_slice::<crate::model::Outcome>(&b).ok())
            .map_or(
                if result.is_err() {
                    "failed"
                } else {
                    "interrupted"
                },
                |o| o.state.as_str(),
            );
        hold.end(state);
    }
    result
}

fn run_job(host: &HostConfig, mut spec: RunSpec, local_dir: &Path) -> Result<i32> {
    let rdir = remote_dir(&host.root, &spec.id, spec.rerun);
    // One round trip: create the job directory and learn the remote's own basics.
    let probe = String::from_utf8(ssh_output(
        host,
        &format!(
            "umask 077 && mkdir -p {d}/work && cd {d} && pwd && printf '%s\\n' \"$HOME\" \"$PATH\" \"${{USER:-}}\" \"${{SHELL:-/bin/sh}}\"",
            d = shell_word(&rdir)
        ),
        None,
    )?)?;
    let lines: Vec<&str> = probe.lines().collect();
    ensure!(
        lines.len() >= 5,
        "unexpected reply preparing {} on {}",
        rdir,
        host.name
    );
    let (abs_dir, home, path, user, shell) = (lines[0], lines[1], lines[2], lines[3], lines[4]);
    // Raw jobs start in a fresh scratch directory; checks set an absolute remote cwd.
    if !Path::new(&spec.context.cwd).starts_with(abs_dir) {
        spec.context.cwd = format!("{abs_dir}/work");
    }
    // A job that carries its source starts in a copy of it in its own directory here. The
    // host's tar unpacks it, so a host with an older fleetq runs it too.
    if let Some(archive) = spec.source.take() {
        let bytes = std::fs::read(&archive).context("read the job's source")?;
        set_stage(local_dir, "upload", &host.name, Some(bytes.len() as u64));
        eprintln!(
            "== source: sending {} to {}",
            megabytes(bytes.len() as u64),
            host.name
        );
        let src = format!("{abs_dir}/{}", crate::source::UNPACKED);
        ssh_output_within(
            host,
            &crate::source::unpack_command(&src),
            Some(&bytes),
            UPLOAD_LIMIT,
        )
        .with_context(|| format!("unpack the job's source on {}", host.name))?;
        spec.context.cwd = src;
    }
    let env = &mut spec.context.env;
    env.retain(|k, _| !HOST_LOCAL_ENV.contains(&k.as_str()));
    env.insert("HOME".into(), home.into());
    env.insert("PATH".into(), path.into());
    env.insert("SHELL".into(), shell.into());
    if !user.is_empty() {
        env.insert("USER".into(), user.into());
        env.insert("LOGNAME".into(), user.into());
    }
    env.extend(host.env.clone());
    // Only a check whose repo asks for a name (setup_env) gets this host's command for it.
    let wanted: Vec<String> = env
        .remove(crate::checks::SETUP_ENV_NAMES)
        .map(|names| names.split_whitespace().map(String::from).collect())
        .unwrap_or_default();
    for name in wanted {
        if let Some(command) = host.setup_env_from.get(&name) {
            env.insert(
                format!("{}{name}", crate::checks::ENV_FROM_PREFIX),
                command.clone(),
            );
        }
    }
    if let Some(source) = env.remove("FLEETQ_SOURCE") {
        let limit = spec.sync_timeout_ms.map(Duration::from_millis);
        // A check: send the commit into a bare cache on the host, then fetch from there.
        let reference = env
            .get("FLEETQ_REF")
            .cloned()
            .context("check without FLEETQ_REF")?;
        let commit = env
            .get("FLEETQ_COMMIT")
            .cloned()
            .context("check without FLEETQ_COMMIT")?;
        let cache = env
            .get("FLEETQ_REPO_CACHE")
            .cloned()
            .context("check without a cache")?;
        let name = Path::new(&cache)
            .file_name()
            .context("cache name")?
            .to_string_lossy()
            .into_owned();
        let remote_cache = format!("{}/repos/{name}", host.root);
        let started = Instant::now();
        let mut sync = Sync {
            host,
            local_dir,
            deadline: limit.map(|l| started + l),
            bundle_bytes: None,
        };
        let abs_cache = match sync.send(&source, &reference, &commit, &remote_cache) {
            Ok(abs) => abs,
            Err(_) if sync.deadline.is_some_and(|d| Instant::now() >= d) => {
                let message = sync_timeout_message(&host.name, limit.unwrap(), sync.bundle_bytes);
                eprintln!("== sync: {message}");
                let late = crate::model::Outcome {
                    state: crate::model::JobState::TimedOut,
                    ..crate::model::Outcome::interrupted(&message)
                };
                crate::native::atomic_json(&local_dir.join(REMOTE_RESULT), &late)?;
                return Ok(1);
            }
            Err(e) => return Err(e),
        };
        eprintln!(
            "== sync: done in {}",
            humantime::format_duration(Duration::from_secs(started.elapsed().as_secs()))
        );
        env.insert("FLEETQ_REPO_CACHE".into(), abs_cache);
    }
    // The host's supervisor is asked to say that it is alive; see `LinkWatch`. A session
    // that drops is no reason to end the job: the run is looked for again (`settle`).
    spec.keepalive = true;
    spec.detach_on_eof = true;
    // Past this, a run nobody can reach is given up for lost. A pool's pauses stop the
    // job's clock, up to its pause budget.
    let deadline = Instant::now()
        + Duration::from_millis(
            spec.timeout_ms
                .saturating_add(spec.pause_budget_ms.unwrap_or(0)),
        )
        + SETTLE_MARGIN;
    ssh_output(
        host,
        &format!("cat > {}/spec.json", shell_word(&rdir)),
        Some(&serde_json::to_vec(&spec)?),
    )?;

    // From here on use the absolute directory: the supervisor starts the job in its own cwd.
    let rdir = abs_dir.to_string();
    let stop = Arc::new(AtomicBool::new(false));
    for sig in [libc::SIGTERM, libc::SIGINT, libc::SIGHUP] {
        signal_hook::flag::register(sig, stop.clone())?;
    }
    set_stage(local_dir, "supervise", &host.name, None);
    let (outcome, offsets) = supervise(host, &rdir, local_dir, &stop);
    let outcome = outcome.map(|link| match link {
        Link::Ended { clean: true } => link,
        // The session ended without the supervisor's word that the run is over.
        dropped => settle(host, &rdir, local_dir, dropped, deadline, &stop),
    });
    if let Ok(Link::Lost(silence)) = &outcome {
        // The host cannot be asked for the result, or whether the run is over. The
        // attempt ends here and is not retried: a retry could run beside it.
        let lost = crate::model::Outcome {
            state: crate::model::JobState::Stalled,
            link_lost: true,
            ..crate::model::Outcome::interrupted(&lost_message(&host.name, *silence, &rdir))
        };
        crate::native::atomic_json(&local_dir.join(REMOTE_RESULT), &lost)?;
        return Ok(1);
    }
    let fetched = fetch(host, &rdir, local_dir, offsets);
    if fetched.is_err() {
        // No result: the remote supervisor may have been lost before its end hooks ran.
        run_end_hooks(host, &spec);
    }
    if fetched.is_ok() {
        // Keep the remote directory when the fetch failed, so its logs are not lost.
        let _ = ssh_output(host, &format!("rm -rf {}", shell_word(&rdir)), None);
    }
    outcome?;
    fetched
}

/// One request to a host's workspace registry, answered by the host's own fleetq: over ssh,
/// or as a child process on this machine (`local_root` is this daemon's state directory).
pub fn disk(
    host: &HostConfig,
    local_root: &Path,
    call: &crate::disk::Call,
) -> Result<serde_json::Value> {
    // GC on this machine runs in the daemon, so it ends with the daemon.
    if host.is_local() && matches!(call.op, crate::disk::Op::Gc { .. }) {
        return crate::disk::run(local_root, call);
    }
    let mut cmd = match host.ssh_command_with(&["-o", "ConnectTimeout=10"]) {
        Some(mut ssh) => {
            ssh.arg(format!(
                "{} __disk {}",
                shell_word(&host.bin),
                shell_word(&host.root)
            ));
            ssh
        }
        None => {
            let mut own = Command::new(std::env::current_exe()?);
            own.arg("__disk").arg(local_root);
            own
        }
    };
    let mut child = cmd
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .context("start the host's fleetq")?;
    child
        .stdin
        .take()
        .context("registry request pipe")?
        .write_all(&serde_json::to_vec(call)?)?;
    let out = child.wait_with_output()?;
    let err = String::from_utf8_lossy(&out.stderr);
    ensure!(
        !err.contains("unrecognized subcommand"),
        "fleetq on {} is older than v0.1.6 and keeps no workspace registry",
        host.name
    );
    ensure!(
        out.status.success(),
        "{}",
        err.trim().trim_start_matches("fleetq: ")
    );
    serde_json::from_slice(&out.stdout).context("registry reply")
}

/// The newest cache tips a sync offers as the basis of its bundle.
const BASIS_REFS: usize = 50;
/// The job refs a host's cache keeps, newest commit first. One is left per check; past
/// this many the oldest go, so the cache's ref list stays short.
const JOB_REFS_KEPT: usize = 1000;

/// A shell step that deletes all but the newest `JOB_REFS_KEPT` job refs from the cache
/// `q` (already a shell word), never `keep`, the ref this job is about to use. It cannot
/// fail the sync.
fn prune_job_refs(q: &str, keep: &str) -> String {
    prune_refs_beyond(q, keep, JOB_REFS_KEPT)
}
fn prune_refs_beyond(q: &str, keep: &str, kept: usize) -> String {
    format!(
        "git -C {q} for-each-ref --sort=-committerdate --format='%(refname)' refs/fleetq/ | grep -v -x -F {keep} | tail -n +{from} | sed 's/^/delete /' | git -C {q} update-ref --stdin || true",
        keep = shell_word(keep),
        from = kept + 1
    )
}

/// One commit on its way into a bare cache on the host, against the sync's deadline.
struct Sync<'a> {
    host: &'a HostConfig,
    local_dir: &'a Path,
    /// Past this the sync is given up (`sync_timeout`); None: no limit of its own.
    deadline: Option<Instant>,
    /// The size of the bundle, once built.
    bundle_bytes: Option<u64>,
}
impl Sync<'_> {
    /// Make `commit` available as `reference` in a bare cache on the host, sending only
    /// what the cache lacks: a git bundle against the cache's existing refs. Returns the
    /// cache's absolute path on the host.
    fn send(&mut self, source: &str, reference: &str, commit: &str, cache: &str) -> Result<String> {
        let host = self.host;
        set_stage(self.local_dir, "sync", &host.name, None);
        eprintln!(
            "== sync: {} to {}",
            &commit[..commit.len().min(12)],
            host.name
        );
        let q = shell_word(cache);
        let listing = String::from_utf8(ssh_output_within(
            host,
            &format!(
                "umask 077; [ -d {q} ] || git init -q --bare {q}; cd {q} && pwd && git for-each-ref --sort=-committerdate --format='%(objectname)' --count={BASIS_REFS}"
            ),
            None,
            within(SSH_LIMIT, self.deadline),
        )?)?;
        let mut lines = listing.lines();
        let abs = lines.next().context("cache path")?.to_string();
        // Basis: cache tips this repository also has.
        let have: Vec<String> = lines
            .filter(|sha| git(source, &["cat-file", "-e", &format!("{sha}^{{commit}}")]).is_ok())
            .map(|sha| format!("^{sha}"))
            .collect();
        let already = have
            .iter()
            .any(|h| git(source, &["merge-base", "--is-ancestor", commit, &h[1..]]).is_ok());
        let prune = prune_job_refs(&q, reference);
        if already {
            eprintln!("== sync: {} has the commit already", host.name);
            ssh_output_within(
                host,
                &format!(
                    "git -C {q} update-ref {} {commit} && {{ {prune}; }}",
                    shell_word(reference)
                ),
                None,
                within(SSH_LIMIT, self.deadline),
            )?;
            return Ok(abs);
        }
        let bundle = tempfile_path("fleetq-bundle")?;
        let mut args = vec![
            "-C",
            source,
            "bundle",
            "create",
            "-q",
            bundle.as_str(),
            reference,
        ];
        args.extend(have.iter().map(String::as_str));
        let child = Command::new("git")
            .args(&args)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()
            .context("start git bundle")?;
        let built = finish_within(child, None, within(UPLOAD_LIMIT, self.deadline));
        let bytes = built.and_then(|out| {
            ensure!(
                out.status.success(),
                "git bundle create: {}",
                String::from_utf8_lossy(&out.stderr).trim()
            );
            Ok(std::fs::read(&bundle)?)
        });
        let _ = std::fs::remove_file(&bundle);
        let bytes = bytes?;
        self.bundle_bytes = Some(bytes.len() as u64);
        set_stage(self.local_dir, "upload", &host.name, self.bundle_bytes);
        eprintln!(
            "== sync: sending a {} bundle to {}",
            megabytes(bytes.len() as u64),
            host.name
        );
        ssh_output_within(
            host,
            &format!(
                "b=$(mktemp) && cat > \"$b\" && git -C {q} fetch -q \"$b\" {spec}; rc=$?; rm -f \"$b\"; [ $rc != 0 ] || {{ {prune}; }}; exit $rc",
                spec = shell_word(&format!("+{reference}:{reference}"))
            ),
            Some(&bytes),
            within(UPLOAD_LIMIT, self.deadline),
        )?;
        Ok(abs)
    }
}

fn tempfile_path(prefix: &str) -> Result<String> {
    let p = std::env::temp_dir().join(format!("{prefix}-{}", uuid::Uuid::new_v4()));
    Ok(p.to_string_lossy().into_owned())
}

/// How long the holder may take to run its hooks' `on_start` (each bounded at 10 s).
const HOLD_ACK_SECS: u64 = 30;

/// A dispatch holder on the host (`fleetq __hold`): its process stands for the job from
/// dispatch to end. Ending it sends the final state; if this side dies first, the dropped
/// connection ends it as `interrupted`.
struct Hold {
    child: Child,
    input: std::process::ChildStdin,
}
impl Hold {
    fn start(host: &HostConfig, spec: &HoldSpec) -> Result<Self> {
        let mut child = ssh_own(host, &format!("{} __hold", shell_word(&host.bin)))?
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()
            .context("start dispatch holder")?;
        let mut input = child.stdin.take().context("holder input")?;
        let output = child.stdout.take().context("holder output")?;
        writeln!(input, "{}", serde_json::to_string(spec)?)?;
        // Wait for on_start, so the hooks ran before the sync starts.
        let (tx, rx) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let mut line = String::new();
            let _ = std::io::BufRead::read_line(&mut std::io::BufReader::new(output), &mut line);
            let _ = tx.send(line);
        });
        match rx.recv_timeout(Duration::from_secs(HOLD_ACK_SECS)) {
            Ok(line) if line.trim() == crate::hooks::HELD => Ok(Self { child, input }),
            got => {
                let _ = child.kill();
                let _ = child.wait();
                bail!("no acknowledgement from the holder: {got:?}")
            }
        }
    }
    fn end(self, state: &str) {
        let Self {
            mut child,
            mut input,
        } = self;
        let _ = writeln!(input, "{state}");
        drop(input);
        // Each hook is bounded at 10 s; allow a few, then give up on the holder.
        let deadline = Instant::now() + Duration::from_secs(60);
        while Instant::now() < deadline {
            if !matches!(child.try_wait(), Ok(None)) {
                return;
            }
            std::thread::sleep(Duration::from_millis(50));
        }
        eprintln!("fleetq: dispatch holder did not finish; leaving it");
        let _ = child.kill();
        let _ = child.wait();
    }
}

/// Run the job's `on_end` hooks on the host (idempotent by contract).
fn run_end_hooks(host: &HostConfig, spec: &RunSpec) {
    for h in &spec.hooks {
        let Some(cmd) = &h.on_end else { continue };
        let mut script = String::new();
        for (k, v) in &spec.hook_env {
            script.push_str(&format!("export {k}={}; ", shell_word(v)));
        }
        script.push_str("export FLEETQ_STATE=interrupted; ");
        script.push_str(&format!("/bin/sh -c {}", shell_word(cmd)));
        if let Err(e) = ssh_output(host, &script, None) {
            eprintln!("fleetq: hook {} on_end on {}: {e:#}", h.name, host.name);
        }
    }
}

/// What the helper knows of the link to the host's supervisor.
struct LinkWatch {
    heard: Instant,
    /// The supervisor has sent any event: it is up, and its logs can be followed.
    spoken: bool,
    /// The supervisor has sent a keepalive, so it sends one every few seconds and its
    /// silence means something. A supervisor that never did (an older fleetq, or one
    /// that has not got to its first line) is not judged by silence: it is quiet for
    /// minutes while it waits for a workspace or runs end hooks.
    keeps_alive: bool,
}
impl LinkWatch {
    fn event(&mut self, alive: bool) {
        self.heard = Instant::now();
        self.spoken = true;
        self.keeps_alive |= alive;
    }
    fn lost(&self, silence: Duration) -> bool {
        self.keeps_alive && self.heard.elapsed() >= silence
    }
    /// One turn of the helper's loop, `gap` after the turn before. The loop turns ten
    /// times a second. If it did not, this process was not running (stopped, or
    /// starved), and what it missed says nothing of the link: the window starts again.
    fn turn(&mut self, gap: Duration) {
        if gap >= Duration::from_secs(5) {
            self.heard = Instant::now();
        }
    }
}

/// What a job whose connection was lost ends with.
fn lost_message(host: &str, silence: Duration, rdir: &str) -> String {
    format!(
        "link lost: connection to {host} lost after {} s of silence; the run may still be going on the host ({rdir}); not retried automatically, resubmit once you have checked",
        silence.as_secs()
    )
}

/// How the session with the host's supervisor ended.
#[derive(Debug, PartialEq)]
enum Link {
    /// ssh exited. `clean`: with status 0, so the supervisor ended and its result is on
    /// the host. Otherwise the session may have dropped while the run goes on.
    Ended { clean: bool },
    /// No event for this long: the connection is gone.
    Lost(Duration),
}

/// Room around a job's own deadline for its host to finish and answer.
const SETTLE_MARGIN: Duration = Duration::from_secs(90);
/// A host that answers nothing for this long, after its session was lost, is given up.
const UNREACHABLE_LIMIT: Duration = Duration::from_secs(300);
/// How often a run whose session dropped is looked for.
const SETTLE_POLL: Duration = Duration::from_secs(2);

/// The control byte to stop the host's run with, as the local supervisor asked: `C`
/// unless it said `S` (shutdown) or `K` (memory pool kill).
fn stop_byte(local_dir: &Path) -> u8 {
    crate::supervisor::read_stop_byte(&local_dir.join(crate::supervisor::STOP_REQUEST))
        .unwrap_or(b'C')
}

/// What the host says of a run whose session ended.
#[derive(Debug, Clone, Copy, PartialEq)]
enum HostRun {
    /// Its result is there.
    Done,
    /// Its supervisor is alive.
    Running,
    /// Neither: the supervisor is gone without a result.
    Gone,
}

/// What to do next about a run whose session ended.
#[derive(Debug, PartialEq)]
enum Settle {
    /// Fetch what is there: the result, or the logs of a run that left none.
    Fetch,
    /// Look again shortly.
    Wait,
    /// Nobody can say whether the run is over.
    Lost,
}

/// The next step after a look at the host. `answer` is None when the host did not
/// answer; `unreachable` is how long it has not.
fn settle_step(answer: Option<HostRun>, unreachable: Duration, past_deadline: bool) -> Settle {
    match answer {
        Some(HostRun::Done | HostRun::Gone) => Settle::Fetch,
        Some(HostRun::Running) if !past_deadline => Settle::Wait,
        None if !past_deadline && unreachable < UNREACHABLE_LIMIT => Settle::Wait,
        _ => Settle::Lost,
    }
}

/// Ask the host about a run whose session ended.
fn host_run(host: &HostConfig, rdir: &str) -> Result<HostRun> {
    let reply = ssh_output(
        host,
        &format!(
            "cd {} && if [ -e result.json ]; then echo done; elif kill -0 \"$(cat {pid} 2>/dev/null)\" 2>/dev/null; then echo running; else echo gone; fi",
            shell_word(rdir),
            pid = crate::supervisor::SUPERVISOR_PID
        ),
        None,
    )?;
    Ok(match String::from_utf8_lossy(&reply).trim() {
        "done" => HostRun::Done,
        "running" => HostRun::Running,
        _ => HostRun::Gone,
    })
}

/// Follow a run whose session ended without its result: until the result is there, the
/// run is gone, or no answer can come in time. A stop asked for meanwhile is passed on
/// through the run's cancel file.
fn settle(
    host: &HostConfig,
    rdir: &str,
    local_dir: &Path,
    link: Link,
    deadline: Instant,
    stop: &AtomicBool,
) -> Link {
    let mut answered = Instant::now();
    let mut cancelled = false;
    loop {
        if stop.load(Ordering::Relaxed) && !cancelled {
            let ask = format!(
                "printf {} > {}/{}",
                stop_byte(local_dir) as char,
                shell_word(rdir),
                crate::supervisor::CANCEL_FILE
            );
            cancelled = ssh_output(host, &ask, None).is_ok();
        }
        let answer = host_run(host, rdir).ok();
        if answer.is_some() {
            answered = Instant::now();
        }
        match settle_step(answer, answered.elapsed(), Instant::now() >= deadline) {
            Settle::Fetch => return Link::Ended { clean: true },
            Settle::Lost => {
                return match link {
                    Link::Lost(silence) => Link::Lost(silence),
                    Link::Ended { .. } => Link::Lost(answered.elapsed()),
                }
            }
            Settle::Wait => std::thread::sleep(SETTLE_POLL),
        }
    }
}

/// Start the remote supervisor and keep its control channel until it exits. A local
/// SIGTERM/SIGINT/SIGHUP becomes a remote cancellation; the local supervisor's pause
/// request (`PAUSE_REQUEST`) becomes a remote pause, and its removal a resume.
fn supervise(
    host: &HostConfig,
    rdir: &str,
    local_dir: &Path,
    stop: &Arc<AtomicBool>,
) -> (Result<Link>, [u64; 2]) {
    let mut tails: Option<[Option<Tail>; 2]> = None;
    let link = supervise_session(host, rdir, local_dir, stop, &mut tails);
    let offsets = tails.map_or([0, 0], |t| t.map(|t| t.map_or(0, Tail::stop)));
    (link, offsets)
}

fn supervise_session(
    host: &HostConfig,
    rdir: &str,
    local_dir: &Path,
    stop: &Arc<AtomicBool>,
    tails: &mut Option<[Option<Tail>; 2]>,
) -> Result<Link> {
    let mut child = ssh_own(
        host,
        &format!("{} __supervise {}", shell_word(&host.bin), shell_word(rdir)),
    )?
    .stdin(Stdio::piped())
    .stdout(Stdio::piped())
    .stderr(Stdio::inherit())
    .spawn()
    .context("start remote supervisor")?;
    let mut control = child.stdin.take().context("control pipe")?;
    let events = child.stdout.take().context("event pipe")?;
    // The gate, and the first heartbeat with it: the host's supervisor watches for the
    // daemon side from the start, not from five seconds in.
    control.write_all(b"GH")?;
    let stats_dir = local_dir.to_path_buf();
    let watch = Arc::new(Mutex::new(LinkWatch {
        heard: Instant::now(),
        spoken: false,
        keeps_alive: false,
    }));
    let seen = watch.clone();
    std::thread::spawn(move || {
        relay_events(events, &stats_dir, &|alive| {
            if let Ok(mut watch) = seen.lock() {
                watch.event(alive);
            }
        })
    });
    let silence = crate::native::window(LINK_SILENCE_SEAM, LINK_SILENCE);
    let (mut beat, mut turn) = (Instant::now(), Instant::now());
    let pause_request = local_dir.join(PAUSE_REQUEST);
    // The request number the host was last told to pause under; None: to run.
    let mut told: Option<u8> = None;
    let mut cancelled_at: Option<Instant> = None;
    loop {
        if let Some(status) = child.try_wait()? {
            if !status.success() && cancelled_at.is_none() {
                eprintln!(
                    "fleetq: the session with the supervisor on {} ended with {status}; looking for the run",
                    host.name
                );
            }
            return Ok(Link::Ended {
                clean: status.success(),
            });
        }
        let (spoken, lost) = {
            let mut watch = watch.lock().unwrap_or_else(|e| e.into_inner());
            watch.turn(turn.elapsed());
            (watch.spoken, watch.lost(silence))
        };
        turn = Instant::now();
        // The log followers are two more ssh sessions. They start once the supervisor
        // has spoken, so a job's connections do not all arrive at sshd at once.
        if spoken && tails.is_none() {
            *tails = Some([Stream::Stdout, Stream::Stderr].map(|s| Tail::start(host, rdir, s)));
        }
        // The supervisor loop only sees ssh exit, and ssh can outlive its connection
        // by many minutes (a laptop that slept, a network that changed).
        if lost && cancelled_at.is_none() {
            let _ = child.kill();
            let _ = child.wait();
            return Ok(Link::Lost(silence));
        }
        // A job the pool paused is resumed on its host when these stop.
        if beat.elapsed() >= HEARTBEAT {
            beat = Instant::now();
            let _ = control.write_all(b"H");
        }
        if stop.load(Ordering::Relaxed) && cancelled_at.is_none() {
            let _ = control.write_all(&[stop_byte(local_dir)]);
            cancelled_at = Some(Instant::now());
        }
        let wanted = std::fs::read_to_string(&pause_request)
            .ok()
            .and_then(|seq| seq.trim().parse::<u8>().ok());
        if wanted != told && cancelled_at.is_none() {
            told = wanted;
            let _ = match wanted {
                Some(seq) => control.write_all(&[b'P', b'0' + seq % 10]),
                None => control.write_all(b"R"),
            };
        }
        if cancelled_at.is_some_and(|t| t.elapsed() > Duration::from_secs(30)) {
            let _ = child.kill();
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

#[derive(Clone, Copy)]
enum Stream {
    Stdout,
    Stderr,
}
impl Stream {
    fn name(self) -> &'static str {
        match self {
            Stream::Stdout => "stdout",
            Stream::Stderr => "stderr",
        }
    }
    /// Write to our own stream of the same name, flushing so the local supervisor sees it now.
    fn write(self, bytes: &[u8]) -> std::io::Result<()> {
        match self {
            Stream::Stdout => {
                let mut out = std::io::stdout().lock();
                out.write_all(bytes)?;
                out.flush()
            }
            Stream::Stderr => {
                let mut err = std::io::stderr().lock();
                err.write_all(bytes)?;
                err.flush()
            }
        }
    }
}

/// Bytes of one remote log file delivered so far. `stopped` is set under the lock, so once
/// `Tail::stop` returns no more bytes are written and `delivered` is final.
#[derive(Default)]
struct Delivered {
    delivered: u64,
    stopped: bool,
}

/// Follows one remote log file over its own ssh while the remote supervisor runs.
struct Tail {
    child: Child,
    state: Arc<Mutex<Delivered>>,
}
impl Tail {
    /// Follow `rdir/<stream>` from its first byte (waiting for the supervisor to create
    /// it). The remote follower ends when our side of its stdin closes, so it does not
    /// outlive the connection even if the file never grows again.
    fn start(host: &HostConfig, rdir: &str, stream: Stream) -> Option<Tail> {
        let file = shell_word(&format!("{rdir}/{}", stream.name()));
        let script = format!(
            "(while [ ! -e {file} ]; do sleep 0.2; done; exec tail -c +1 -f {file}) 2>/dev/null & t=$!; cat >/dev/null; kill $t 2>/dev/null"
        );
        let mut child = ssh_own(host, &script)
            .ok()?
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn()
            .ok()?;
        let mut pipe = child.stdout.take()?;
        let state = Arc::new(Mutex::new(Delivered::default()));
        let shared = state.clone();
        std::thread::spawn(move || {
            let mut buf = [0u8; 16384];
            loop {
                let n = match pipe.read(&mut buf) {
                    Ok(0) => return,
                    Ok(n) => n,
                    Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                    Err(_) => return,
                };
                let mut d = shared.lock().unwrap();
                if d.stopped || stream.write(&buf[..n]).is_err() {
                    return;
                }
                d.delivered += n as u64;
            }
        });
        Some(Tail { child, state })
    }

    /// Stop following and return how many bytes were delivered. Never waits on the remote
    /// side: closing stdin asks the follower to end, killing ssh drops it regardless.
    fn stop(mut self) -> u64 {
        drop(self.child.stdin.take());
        let delivered = {
            let mut d = self.state.lock().unwrap();
            d.stopped = true;
            d.delivered
        };
        let _ = self.child.kill();
        let _ = self.child.wait();
        delivered
    }
}

/// Copy the remote result back, and the part of each log the followers did not deliver
/// (`offsets`: bytes already written per stream) onto our stdout/stderr.
/// Returns the exit code to report locally.
fn fetch(host: &HostConfig, rdir: &str, local_dir: &Path, offsets: [u64; 2]) -> Result<i32> {
    for (stream, offset) in [Stream::Stdout, Stream::Stderr].into_iter().zip(offsets) {
        let rest = ssh_output(
            host,
            &format!(
                "tail -c +{} {}/{} 2>/dev/null || true",
                offset + 1,
                shell_word(rdir),
                stream.name()
            ),
            None,
        )?;
        stream.write(&rest)?;
    }
    let result = ssh_output(
        host,
        &format!("cat {}/result.json 2>/dev/null || true", shell_word(rdir)),
        None,
    )?;
    if result.is_empty() {
        bail!("no result from {} (connection lost?)", host.name);
    }
    let outcome: crate::model::Outcome =
        serde_json::from_slice(&result).context("remote result")?;
    crate::native::atomic_json(&local_dir.join(REMOTE_RESULT), &outcome)?;
    Ok(outcome.exit_code.unwrap_or(1))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{RunnerEvent, Stats};

    #[test]
    fn a_run_whose_session_dropped_is_waited_for_while_its_host_says_it_runs() {
        let minute = Duration::from_secs(60);
        // Running on a host that answers: wait, until the job's own deadline.
        assert_eq!(
            settle_step(Some(HostRun::Running), Duration::ZERO, false),
            Settle::Wait
        );
        assert_eq!(
            settle_step(Some(HostRun::Running), Duration::ZERO, true),
            Settle::Lost
        );
        // A result, or a supervisor gone without one: fetch what is there.
        assert_eq!(
            settle_step(Some(HostRun::Done), Duration::ZERO, false),
            Settle::Fetch
        );
        assert_eq!(
            settle_step(Some(HostRun::Gone), Duration::ZERO, false),
            Settle::Fetch
        );
        // A host that does not answer is given a few minutes, not the job's whole limit.
        assert_eq!(settle_step(None, minute, false), Settle::Wait);
        assert_eq!(settle_step(None, 5 * minute, false), Settle::Lost);
    }

    #[test]
    fn a_cache_keeps_its_newest_job_refs_and_the_one_in_use() {
        let tmp = tempfile::tempdir().unwrap();
        let repo = tmp.path().join("cache.git");
        let sh = |script: &str| {
            let out = Command::new("/bin/sh")
                .arg("-c")
                .arg(script)
                .output()
                .unwrap();
            assert!(out.status.success(), "{script}: {out:?}");
            String::from_utf8(out.stdout).unwrap()
        };
        let q = shell_word(&repo.to_string_lossy());
        sh(&format!("git init -q --bare {q}"));
        // Five job refs on commits one day apart: a is the oldest, e the newest.
        for (i, name) in ["a", "b", "c", "d", "e"].iter().enumerate() {
            let date = format!("@{} +0000", 1_700_000_000 + i * 86_400);
            sh(&format!(
                "tree=$(git -C {q} hash-object -t tree -w /dev/null) && c=$(GIT_COMMITTER_DATE='{date}' GIT_AUTHOR_DATE='{date}' git -C {q} -c user.name=t -c user.email=t@t commit-tree -m {name} $tree) && git -C {q} update-ref refs/fleetq/{name} $c"
            ));
        }
        sh(&prune_refs_beyond(&q, "refs/fleetq/a", 2));
        let left = sh(&format!(
            "git -C {q} for-each-ref --format='%(refname)' refs/fleetq/"
        ));
        assert_eq!(
            left.lines().collect::<Vec<_>>(),
            ["refs/fleetq/a", "refs/fleetq/d", "refs/fleetq/e"]
        );
    }

    #[test]
    fn a_sync_past_its_limit_names_the_host_the_limit_and_the_bundle() {
        assert_eq!(
            sync_timeout_message("build-box", Duration::from_secs(900), Some(201_259_579)),
            "sync to build-box exceeded 15m (bundle 201.3 MB)"
        );
        assert_eq!(
            sync_timeout_message("build-box", Duration::from_secs(2), None),
            "sync to build-box exceeded 2s (bundle not built yet)"
        );
    }

    #[test]
    fn the_hosts_latest_sample_is_kept_for_the_local_supervisor() {
        let dir = tempfile::tempdir().unwrap();
        assert!(read_stats(dir.path()).is_none());
        let sample = |footprint_bytes| {
            let event = RunnerEvent::Sample {
                stats: Stats {
                    footprint_bytes,
                    ..Default::default()
                },
                stdout_truncated: false,
                stderr_truncated: false,
            };
            serde_json::to_string(&event).unwrap()
        };
        let events = format!(
            "{{\"event\":\"started\",\"at_ms\":1,\"pid\":2,\"token\":3}}\n{}\nnot json\n{}\n",
            sample(100),
            sample(700)
        );
        assert_eq!(read_paused(dir.path()), None);
        let heard = std::cell::RefCell::new(Vec::new());
        let events = format!("{events}{{\"event\":\"alive\"}}\n");
        relay_events(events.as_bytes(), dir.path(), &|alive| {
            heard.borrow_mut().push(alive)
        });
        // Every line from the host is a sign of life; only a keepalive says that the
        // host will keep sending them.
        assert_eq!(*heard.borrow(), [false, false, false, false, true]);
        assert_eq!(read_stats(dir.path()).unwrap().footprint_bytes, 700);
        assert_eq!(read_paused(dir.path()), None);
        relay_events(
            "{\"event\":\"paused\",\"paused\":true,\"seq\":7}\n".as_bytes(),
            dir.path(),
            &|_| {},
        );
        assert_eq!(read_paused(dir.path()), Some((true, Some(7))));
    }

    #[test]
    fn a_remote_command_that_hangs_is_given_up_and_one_that_answers_is_read_whole() {
        let hang = Command::new("/bin/sleep")
            .arg("30")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let started = Instant::now();
        let error = finish_within(hang, None, Duration::from_millis(200)).unwrap_err();
        assert!(error.to_string().contains("no answer"), "{error}");
        assert!(started.elapsed() < Duration::from_secs(5));
        // More than a pipe holds, in and out, without a deadlock.
        let echo = Command::new("/bin/cat")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        let big = vec![7u8; 1 << 20];
        let out = finish_within(echo, Some(big.clone()), Duration::from_secs(20)).unwrap();
        assert!(out.status.success() && out.stdout == big);
    }

    #[test]
    fn only_a_host_that_sends_keepalives_is_judged_by_its_silence() {
        let long_ago = Instant::now() - Duration::from_secs(120);
        let mut watch = LinkWatch {
            heard: long_ago,
            spoken: false,
            keeps_alive: false,
        };
        // Never spoke: waiting for a workspace, or an older fleetq. Not judged.
        assert!(!watch.lost(Duration::from_secs(60)));
        // Spoke, but without keepalives (an older fleetq): not judged either.
        watch.event(false);
        watch.heard = long_ago;
        assert!(watch.spoken && !watch.lost(Duration::from_secs(60)));
        watch.event(true);
        assert!(!watch.lost(Duration::from_secs(60)));
        watch.heard = long_ago;
        assert!(watch.lost(Duration::from_secs(60)));
        // The helper itself stood still for a while: that silence was its own.
        watch.turn(Duration::from_millis(100));
        assert!(watch.lost(Duration::from_secs(60)));
        watch.turn(Duration::from_secs(6));
        assert!(!watch.lost(Duration::from_secs(60)));
    }

    #[test]
    fn long_lived_sessions_use_a_connection_of_their_own() {
        let mut host = HostConfig::local("box", 1);
        host.ssh = Some("box-host".into());
        host.ssh_options = vec!["-o".into(), "ControlMaster=auto".into()];
        let args = |cmd: Command| -> Vec<String> {
            cmd.get_args()
                .map(|a| a.to_string_lossy().into_owned())
                .collect()
        };
        let own = args(ssh_own(&host, "true").unwrap());
        // ssh takes the first value of an option, so these beat the host's own.
        let at = |needle: &str| own.iter().position(|a| a == needle);
        assert!(at("ControlMaster=no").is_some());
        assert!(at("ControlMaster=no") < at("ControlMaster=auto"));
        assert!(at("ControlPath=none").is_some());
        assert!(!args(ssh(&host, "true").unwrap()).contains(&"ControlPath=none".to_string()));
    }

    #[test]
    fn only_a_run_after_a_pool_kill_gets_a_directory_of_its_own() {
        assert_eq!(remote_dir("root", "id", 0), "root/jobs/id");
        assert_eq!(remote_dir("root", "id", 2), "root/jobs/id.rerun-2");
    }
}
