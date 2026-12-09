//! Execution hosts: where jobs may run, and live facts about each (load, memory, disk,
//! cgroup headroom). The local machine is a host; remote hosts are reached with plain
//! `ssh` and need only the `fleetq` binary installed (no remote daemon, no inbound ports).

use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use std::{
    collections::HashMap,
    process::{Command, Stdio},
    sync::{Arc, Mutex},
    time::Duration,
};

/// One `[[hosts]]` entry of the daemon configuration.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct HostConfig {
    pub name: String,
    /// ssh destination (`user@host` or an ssh_config alias). Omit for the local machine.
    #[serde(default)]
    pub ssh: Option<String>,
    /// Extra ssh arguments, for example `["-o", "ControlMaster=auto"]`.
    #[serde(default)]
    pub ssh_options: Vec<String>,
    /// Path of the fleetq binary on the remote host.
    #[serde(default = "default_bin")]
    pub bin: String,
    /// Remote working directory for job files, relative to the remote home unless absolute.
    #[serde(default = "default_root")]
    pub root: String,
    /// Free-form host tags rules can match (`macos`, `push`, `gpu`).
    #[serde(default)]
    pub tags: Vec<String>,
    /// Concurrent jobs on this host.
    #[serde(default = "default_runners")]
    pub runners: usize,
    /// Of those, at most this many jobs labelled `heavy`.
    #[serde(default)]
    pub heavy_runners: Option<usize>,
    /// Memory that jobs on this host may reserve in total (`24GiB`). Default: the
    /// host's physical memory as probed, times 3/4.
    #[serde(default)]
    pub memory_cap: Option<String>,
    /// Start no job while the 1-minute load average is at or above this. Default: core count.
    #[serde(default)]
    pub max_load: Option<f64>,
    /// The load limit for high-priority and emergency jobs, so urgent work is not held
    /// behind background load (indexing, another tool's scan). Default: `max_load`.
    #[serde(default)]
    pub max_load_high: Option<f64>,
    /// Start no job while free disk under `root` is below this (`15GiB`).
    #[serde(default)]
    pub min_free_disk: Option<String>,
    /// GC evicts idle workspaces while free disk is below this. Default `50GiB`.
    #[serde(default)]
    pub disk_high_water: Option<String>,
    /// GC leaves a workspace alone until it has been unused this long. Default `3d`.
    #[serde(default)]
    pub min_age: Option<String>,
    /// The same for an adopted lane, whose use fleetq cannot see. Default `14d`.
    #[serde(default)]
    pub adopted_min_age: Option<String>,
    /// The most this host's archives may take; the oldest are purged first. Default `20GiB`.
    #[serde(default)]
    pub archive_budget: Option<String>,
    /// An archive older than this is purged. Default `30d`.
    #[serde(default)]
    pub archive_max_age: Option<String>,
    /// An archive keeps untracked files up to this much in total. Default `64MiB`.
    #[serde(default)]
    pub archive_untracked_cap: Option<String>,
    /// Names of ignored files and directories GC may drop with a lane, besides the
    /// built-in ones (`node_modules`, `target`, `dist`, …): build output of this host's
    /// repos, such as `coverage`.
    #[serde(default)]
    pub archive_bulk: Vec<String>,
    /// Environment set for every job on this host, after the remote login's PATH/HOME
    /// (for example a PATH that includes ~/.cargo/bin).
    #[serde(default)]
    pub env: std::collections::BTreeMap<String, String>,
    /// Values a repo's setup may ask for (`setup_env`), each from a command run on this
    /// host just before setup: `{ NPM_TOKEN = "security find-generic-password -s npm -w" }`.
    /// Only the command travels; the value exists only in the setup steps' environment.
    #[serde(default)]
    pub setup_env_from: std::collections::BTreeMap<String, String>,
    /// Commands this host runs when a matching job starts and ends (see `hooks`).
    #[serde(default)]
    pub hooks: Vec<crate::hooks::HookConfig>,
}
fn default_bin() -> String {
    "fleetq".into()
}
fn default_root() -> String {
    ".local/state/fleetq-remote".into()
}
fn default_runners() -> usize {
    2
}

impl HostConfig {
    pub fn local(name: &str, runners: usize) -> Self {
        Self {
            name: name.into(),
            ssh: None,
            ssh_options: Vec::new(),
            bin: default_bin(),
            root: default_root(),
            tags: Vec::new(),
            runners,
            heavy_runners: None,
            memory_cap: None,
            max_load: None,
            max_load_high: None,
            setup_env_from: Default::default(),
            min_free_disk: None,
            disk_high_water: None,
            min_age: None,
            adopted_min_age: None,
            archive_budget: None,
            archive_max_age: None,
            archive_untracked_cap: None,
            archive_bulk: Vec::new(),
            env: Default::default(),
            hooks: Vec::new(),
        }
    }
    pub fn is_local(&self) -> bool {
        self.ssh.is_none()
    }
    pub fn validate(&self) -> Result<()> {
        ensure!(
            !self.name.is_empty()
                && self
                    .name
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || c == '-' || c == '_'),
            "host name {:?} must be non-empty [A-Za-z0-9_-]",
            self.name
        );
        ensure!(
            self.runners > 0,
            "host {}: runners must be positive",
            self.name
        );
        if let Some(ssh) = &self.ssh {
            ensure!(
                !ssh.is_empty() && !ssh.starts_with('-') && !ssh.contains(char::is_whitespace),
                "host {}: ssh must be a destination like user@host",
                self.name
            );
        }
        for name in self.setup_env_from.keys() {
            ensure!(
                crate::checks::setup_env_name_ok(name),
                "host {}: setup_env_from {name:?} is not a usable variable name",
                self.name
            );
        }
        ensure!(
            self.setup_env_from.is_empty() || !self.is_local(),
            "host {}: setup_env_from applies to ssh hosts only",
            self.name
        );
        self.disk_policy()?;
        if let Some(v) = &self.memory_cap {
            crate::config::bytes(v).with_context(|| format!("host {}: memory_cap", self.name))?;
        }
        for h in &self.hooks {
            ensure!(
                !h.name.is_empty() && (h.on_start.is_some() || h.on_end.is_some()),
                "host {}: hook {:?} needs a name and on_start or on_end",
                self.name,
                h.name
            );
            crate::rules::when_matches(&h.when, &crate::hooks::probe_job())
                .with_context(|| format!("host {}: hook {}", self.name, h.name))?;
        }
        Ok(())
    }
    /// The host's disk policy: its configured keys over the defaults.
    pub fn disk_policy(&self) -> Result<crate::disk::Policy> {
        let mut policy = crate::disk::Policy {
            host: self.name.clone(),
            bulk: self.archive_bulk.clone(),
            ..Default::default()
        };
        let size = |field: &str, value: &Option<String>| -> Result<Option<u64>> {
            value
                .as_deref()
                .map(crate::config::bytes)
                .transpose()
                .with_context(|| format!("host {}: {field}", self.name))
        };
        let span = |field: &str, value: &Option<String>| -> Result<Option<u64>> {
            value
                .as_deref()
                .map(crate::config::duration)
                .transpose()
                .with_context(|| format!("host {}: {field}", self.name))
        };
        policy.floor = size("min_free_disk", &self.min_free_disk)?;
        if let Some(v) = size("disk_high_water", &self.disk_high_water)? {
            policy.high_water = v;
        }
        if let Some(v) = size("archive_budget", &self.archive_budget)? {
            policy.archive_budget = v;
        }
        if let Some(v) = size("archive_untracked_cap", &self.archive_untracked_cap)? {
            policy.untracked_cap = v;
        }
        if let Some(v) = span("min_age", &self.min_age)? {
            policy.min_age_ms = v;
        }
        if let Some(v) = span("adopted_min_age", &self.adopted_min_age)? {
            policy.adopted_min_age_ms = v;
        }
        if let Some(v) = span("archive_max_age", &self.archive_max_age)? {
            policy.archive_max_age_ms = v;
        }
        Ok(policy)
    }
    /// `ssh [options] destination`, ready for the remote command.
    pub fn ssh_command(&self) -> Option<Command> {
        self.ssh_command_with(&[])
    }
    /// As `ssh_command`, with extra ssh options (they must precede the destination).
    pub fn ssh_command_with(&self, extra: &[&str]) -> Option<Command> {
        let dest = self.ssh.as_ref()?;
        let mut cmd = Command::new("ssh");
        cmd.args(["-T", "-o", "BatchMode=yes", "-o", "ServerAliveInterval=15"])
            .args(extra)
            .args(&self.ssh_options)
            .arg(dest);
        Some(cmd)
    }
}

/// Live facts about a host, from `fleetq __probe` on that host.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct Facts {
    pub os: String,
    pub arch: String,
    pub cores: usize,
    pub load1: f64,
    pub physical_memory_bytes: u64,
    /// Memory the OS could hand out now (Linux MemAvailable; macOS free+inactive+speculative+purgeable).
    pub available_memory_bytes: u64,
    /// Free bytes on the filesystem holding the job directory.
    pub free_disk_bytes: u64,
    /// cgroup v2 `memory.high - memory.current` of the nearest limited cgroup (Linux).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cgroup_room_bytes: Option<u64>,
}

/// Probe this machine. `dir` is the job directory's filesystem.
pub fn probe(dir: &std::path::Path) -> Result<Facts> {
    let mut loads = [0f64; 3];
    // SAFETY: getloadavg writes at most 3 doubles into the array.
    let n = unsafe { libc::getloadavg(loads.as_mut_ptr(), 3) };
    ensure!(n >= 1, "getloadavg failed");
    std::fs::create_dir_all(dir).ok();
    let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
    let path = std::ffi::CString::new(dir.as_os_str().as_encoded_bytes())?;
    // SAFETY: statvfs fills the struct for a NUL-terminated path.
    ensure!(
        unsafe { libc::statvfs(path.as_ptr(), &mut stat) } == 0,
        "statvfs {}: {}",
        dir.display(),
        std::io::Error::last_os_error()
    );
    Ok(Facts {
        os: std::env::consts::OS.into(),
        arch: std::env::consts::ARCH.into(),
        cores: std::thread::available_parallelism()?.get(),
        load1: loads[0],
        physical_memory_bytes: crate::native::physical_memory()?,
        available_memory_bytes: available_memory()?,
        free_disk_bytes: (stat.f_bavail as u64).saturating_mul(stat.f_frsize as u64),
        cgroup_room_bytes: cgroup_room(),
    })
}

#[cfg(target_os = "linux")]
fn available_memory() -> Result<u64> {
    let meminfo = std::fs::read_to_string("/proc/meminfo")?;
    let kib: u64 = meminfo
        .lines()
        .find_map(|l| l.strip_prefix("MemAvailable:"))
        .and_then(|v| v.trim().trim_end_matches("kB").trim().parse().ok())
        .context("MemAvailable missing from /proc/meminfo")?;
    Ok(kib * 1024)
}
#[cfg(target_os = "macos")]
fn available_memory() -> Result<u64> {
    let out = Command::new("/usr/bin/vm_stat").output()?;
    let text = String::from_utf8_lossy(&out.stdout);
    let page: u64 = text
        .lines()
        .next()
        .and_then(|l| l.split("page size of ").nth(1))
        .and_then(|s| s.split_whitespace().next())
        .and_then(|s| s.parse().ok())
        .context("vm_stat page size")?;
    let pages: u64 = text
        .lines()
        .filter(|l| {
            [
                "Pages free",
                "Pages inactive",
                "Pages speculative",
                "Pages purgeable",
            ]
            .iter()
            .any(|k| l.starts_with(k))
        })
        .filter_map(|l| {
            l.rsplit(':')
                .next()?
                .trim()
                .trim_end_matches('.')
                .parse::<u64>()
                .ok()
        })
        .sum();
    Ok(pages * page)
}

#[cfg(target_os = "linux")]
fn cgroup_room() -> Option<u64> {
    let dir = crate::watchdog::cgroup::own_limit_dir()?;
    let read = |f: &str| std::fs::read_to_string(dir.join(f)).ok();
    let high: u64 = read("memory.high")?.trim().parse().ok()?;
    let current: u64 = read("memory.current")?.trim().parse().ok()?;
    Some(high.saturating_sub(current))
}
#[cfg(target_os = "macos")]
fn cgroup_room() -> Option<u64> {
    None
}

/// Latest facts (or probe error) per host name.
type FactMap = HashMap<String, Result<Facts, String>>;
/// Host facts kept fresh by a background thread, so dispatch never waits on ssh.
#[derive(Clone, Default)]
pub struct FactCache {
    facts: Arc<Mutex<FactMap>>,
    hosts: Arc<Mutex<Vec<HostConfig>>>,
}
impl FactCache {
    pub fn get(&self, host: &str) -> Option<Result<Facts, String>> {
        self.facts.lock().ok()?.get(host).cloned()
    }
    pub fn set(&self, host: &str, facts: Result<Facts, String>) {
        if let Ok(mut m) = self.facts.lock() {
            m.insert(host.into(), facts);
        }
    }
    /// The hosts the prober visits; replaced on configuration reload.
    pub fn set_hosts(&self, hosts: Vec<HostConfig>) {
        if let Ok(mut h) = self.hosts.lock() {
            *h = hosts;
        }
    }
    /// Probe every host every `every`: the local one in-process, remotes over ssh.
    pub fn spawn_prober(&self, local_dir: std::path::PathBuf, every: Duration) {
        let cache = self.clone();
        std::thread::spawn(move || loop {
            let hosts = cache.hosts.lock().map(|h| h.clone()).unwrap_or_default();
            for h in &hosts {
                let facts = if h.is_local() {
                    probe(&local_dir).map_err(|e| format!("{e:#}"))
                } else {
                    remote_probe(h)
                };
                cache.set(&h.name, facts);
            }
            std::thread::sleep(every);
        });
    }
}

impl FactCache {
    /// Every `every`, have each host's own fleetq find and measure its workspaces
    /// (`<root>/workspaces.json`), so a listing never waits for a `du`.
    ///
    /// After each wait it asks the daemon (over its own socket, like any client) to run
    /// GC on each host, so GC sees the jobs the daemon has placed. The first GC is one
    /// interval after the daemon starts.
    pub fn spawn_scanner(
        &self,
        local_root: std::path::PathBuf,
        every: Duration,
        socket: std::path::PathBuf,
    ) {
        let hosts = self.hosts.clone();
        std::thread::spawn(move || {
            let scan = crate::disk::Call {
                op: crate::disk::Op::Scan {},
                held: Vec::new(),
                env: Default::default(),
                policy: Default::default(),
            };
            let mut failing: HashMap<String, String> = HashMap::new();
            loop {
                let visit = hosts.lock().map(|h| h.clone()).unwrap_or_default();
                for h in &visit {
                    // This machine in-process, so no scan outlives the daemon.
                    let scanned = if h.is_local() {
                        crate::disk::run(&local_root, &scan)
                    } else {
                        crate::remote::disk(h, &local_root, &scan)
                    };
                    match scanned {
                        Ok(_) => {
                            failing.remove(&h.name);
                        }
                        Err(e) => {
                            let error = format!("{e:#}");
                            // Said once per failure, not once per round.
                            if failing.get(&h.name) != Some(&error) {
                                eprintln!("fleetq: workspace scan on {}: {error}", h.name);
                                failing.insert(h.name.clone(), error);
                            }
                        }
                    }
                }
                std::thread::sleep(every);
                for h in &visit {
                    let gc = crate::model::Request::Disk {
                        host: Some(h.name.clone()),
                        action: crate::disk::Op::Gc {
                            dry_run: false,
                            scheduled: true,
                        },
                    };
                    // A large lane takes minutes to archive.
                    let patience = Duration::from_secs(3600);
                    match crate::client::rpc_within(&socket, gc, patience) {
                        Ok(v) => {
                            for run in v["gc"].as_array().into_iter().flatten() {
                                let did = |k: &str| run[k].as_array().map_or(0, Vec::len);
                                if did("evicted") + did("archives_purged") > 0
                                    || run["notice"] == "written"
                                {
                                    eprintln!("fleetq: gc on {}: {run}", h.name);
                                }
                            }
                            failing.remove(&format!("gc {}", h.name));
                        }
                        Err(e) => {
                            let error = format!("{e:#}");
                            let key = format!("gc {}", h.name);
                            if !error.contains(crate::server::GC_OFF)
                                && failing.get(&key) != Some(&error)
                            {
                                eprintln!("fleetq: gc on {}: {error}", h.name);
                                failing.insert(key, error);
                            }
                        }
                    }
                }
            }
        });
    }
}

fn remote_probe(h: &HostConfig) -> Result<Facts, String> {
    let mut cmd = h
        .ssh_command_with(&["-o", "ConnectTimeout=10"])
        .ok_or("not a remote host")?;
    cmd.arg(format!(
        "{} __probe {}",
        shell_word(&h.bin),
        shell_word(&h.root)
    ))
    .stdin(Stdio::null())
    .stdout(Stdio::piped())
    .stderr(Stdio::piped());
    let out = cmd.output().map_err(|e| format!("ssh: {e}"))?;
    if !out.status.success() {
        let err = String::from_utf8_lossy(&out.stderr);
        return Err(format!("probe failed ({}): {}", out.status, err.trim()));
    }
    serde_json::from_slice(&out.stdout).map_err(|e| format!("probe output: {e}"))
}

/// Quote one word for a POSIX shell (the remote login shell runs ssh's command).
pub fn shell_word(s: &str) -> String {
    if !s.is_empty()
        && s.bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"-_./~=:@%+,".contains(&c))
    {
        if let Some(rest) = s.strip_prefix("~/") {
            return format!("\"$HOME\"/{}", shell_word(rest));
        }
        return s.into();
    }
    format!("'{}'", s.replace('\'', "'\\''"))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn local_probe_reports_plausible_facts() {
        let dir = tempfile::tempdir().unwrap();
        let f = probe(dir.path()).unwrap();
        assert!(f.cores >= 1 && f.physical_memory_bytes > 0);
        assert!(
            f.available_memory_bytes > 0 && f.available_memory_bytes <= f.physical_memory_bytes * 2
        );
        assert!(f.free_disk_bytes > 0);
    }

    #[test]
    fn shell_words_are_quoted_for_the_remote_shell() {
        assert_eq!(shell_word("fleetq"), "fleetq");
        assert_eq!(
            shell_word("~/.local/bin/fleetq"),
            "\"$HOME\"/.local/bin/fleetq"
        );
        assert_eq!(shell_word("a b"), "'a b'");
        assert_eq!(shell_word("it's"), "'it'\\''s'");
    }

    #[test]
    fn host_config_validation_names_the_host() {
        let mut h = HostConfig::local("mac-a", 2);
        assert!(h.validate().is_ok());
        h.ssh = Some("-oProxyCommand=evil".into());
        assert!(h.validate().unwrap_err().to_string().contains("mac-a"));
    }
}
