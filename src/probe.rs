//! Probes: short commands run on a host at once, outside the job queue.
//!
//! A probe is not a job. It has no record in the store, no queue, workspace, setup,
//! hooks or memory reservation, and it skips the scheduling pipeline. The daemon runs it
//! on a worker thread under limits of its own, and the host runs it under the job
//! supervisor with a fixed spec (`fleetq __probe-run`). Each probe leaves one line in
//! `probes.jsonl` in the daemon's state directory.

use crate::{
    hosts::{shell_word, HostConfig},
    model::*,
};
use anyhow::Result;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, HashMap},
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
/// How long the daemon waits for a probe's answer: its own limit, plus connection setup
/// and cleanup on the host.
pub const ANSWER_LIMIT: Duration = Duration::from_secs(90);
pub const LOG: &str = "probes.jsonl";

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
    pub limit: String,
    pub retry_after_ms: u64,
}
impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "probe refused: {}", self.limit)
    }
}
impl std::error::Error for Refused {}

#[derive(Default)]
pub struct Limits {}
impl Limits {
    pub fn admit(&mut self, _owner: &str, _host: &str, _now: Instant) -> Result<(), Refused> {
        Ok(())
    }
    pub fn release(&mut self, _owner: &str, _host: &str) {}
}

/// The supervisor spec a probe runs under, with its files in `dir`.
pub fn run_spec(dir: &Path, spec: &Spec) -> RunSpec {
    RunSpec {
        id: "probe".into(),
        context: Context {
            command: CommandSpec::Exec {
                argv: spec.argv.clone(),
            },
            cwd: dir.display().to_string(),
            env: spec.env.clone(),
            umask: None,
        },
        timeout_ms: 0,
        memory_bytes: 0,
        monitor_ms: 0,
        log_cap_bytes: 0,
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
/// too long for a unix socket.
pub fn control_path(state: &Path, host: &HostConfig) -> Option<PathBuf> {
    Some(state.join("ssh").join(&host.name))
}

/// ssh for one probe on `host`, through the master at `master` when given.
pub fn ssh(host: &HostConfig, master: Option<&Path>) -> Option<Command> {
    let _ = master;
    let mut cmd = host.ssh_command()?;
    cmd.arg(format!("{} __probe-run", shell_word(&host.bin)));
    Some(cmd)
}

pub fn record_line(record: &Record) -> Vec<u8> {
    let mut line = serde_json::to_vec(record).unwrap_or_default();
    line.push(b'\n');
    line
}

/// Drop the lines of `path` recorded before `cutoff_ms`.
pub fn prune_file(_path: &Path, _cutoff_ms: u64) -> Result<()> {
    Ok(())
}

/// The daemon's probe state: the limits, the masters and the log.
#[derive(Clone, Default)]
pub struct Probes {
    limits: Arc<Mutex<Limits>>,
    masters: Arc<Mutex<HashMap<String, Arc<Mutex<()>>>>>,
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
        let _ = (&self.masters, &self.log);
        Ok(Slot {
            limits: self.limits.clone(),
            owner: owner.into(),
            host: host.into(),
        })
    }
    pub fn prune(&self, state: &Path, cutoff_ms: u64) -> Result<()> {
        prune_file(&state.join(LOG), cutoff_ms)
    }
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
        anyhow::bail!("not built yet")
    }
}

/// `fleetq __probe-run`: read a spec on stdin, run it, print what happened.
pub fn main() -> Result<()> {
    let _ = Stdio::null();
    anyhow::bail!("not built yet")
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
        let ours = a.iter().position(|x| x == "ControlMaster=auto").expect("auto");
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
        assert_eq!((back.owner.as_str(), back.host.as_str()), ("agent-1", "host-a"));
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
