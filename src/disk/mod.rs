//! Disk as a managed resource: one workspace registry per host.
//!
//! A workspace is anything fleetq makes on a host that takes disk: a lane, a repo cache
//! or a job directory. The registry is `<root>/workspaces.json`, written only by the
//! host's own `fleetq` (the job supervisor and `fleetq __disk`), always through a
//! temporary file and a rename under `<root>/workspaces.lock`.
//!
//! Whether a workspace is in use is never stored. It is computed when asked: a job holds
//! `<root>/locks/<name>.lock`, the daemon still keeps the job, a lock file sits in the
//! workspace, or a process has its working directory inside it.

pub mod archive;

use crate::model::{wall_ms, RunSpec};
use anyhow::{bail, ensure, Context, Result};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::{
    collections::{BTreeMap, HashSet},
    fs::File,
    os::unix::fs::MetadataExt,
    path::{Path, PathBuf},
    time::{Duration, Instant},
};

pub const REGISTRY: &str = "workspaces.json";
const REGISTRY_LOCK: &str = "workspaces.lock";
const LOCKS: &str = "locks";
pub const ARCHIVES: &str = "archives";
pub const UNKNOWN_OWNER: &str = "unknown";
/// A size older than this is measured again even when no job used the workspace.
const REMEASURE_AFTER_MS: u64 = 24 * 3_600_000;
/// A record of a purged lane is kept this long, so `workspaces` shows what went.
const TOMBSTONE_MS: u64 = 30 * 24 * 3_600_000;
/// How long a job waits for a clean or restore that holds its workspace.
const HOLD_WAIT: Duration = Duration::from_secs(600);

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    Lane,
    Cache,
    Job,
    Adopted,
}
impl Kind {
    /// Caches and job directories can be made again, so eviction deletes them. A lane
    /// holds work, so eviction archives it.
    pub fn reproducible(self) -> bool {
        matches!(self, Self::Cache | Self::Job)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "state", rename_all = "snake_case")]
pub enum State {
    Live,
    /// The working copy is gone; `archive` (a key of `Registry::archives`) rebuilds it.
    Archived {
        archive: String,
    },
    Purged {
        purged_at_ms: u64,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Workspace {
    pub name: String,
    pub kind: Kind,
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo: Option<String>,
    /// `pane=<label>` or the session of the job that made or last used it.
    pub owner: String,
    #[serde(default)]
    pub size_bytes: Option<u64>,
    #[serde(default)]
    pub measured_at_ms: Option<u64>,
    pub last_used_ms: u64,
    #[serde(default)]
    pub pinned: bool,
    #[serde(flatten)]
    pub state: State,
    /// The repo's setup steps, rerun after a restore.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub setup: Vec<String>,
    /// Paths holding run results (the lane's `stash`): archived even when ignored.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub results: Vec<String>,
}

/// One archive file under `<root>/archives`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Archive {
    pub workspace: String,
    /// Where the working copy was, and where a restore puts it.
    pub path: String,
    pub bytes: u64,
    pub created_ms: u64,
    pub owner: String,
    /// The repo cache the archive's bundle builds on. Purging it would break the restore.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base: Option<String>,
    /// Ref prefix in `base` that keeps the commits the bundle builds on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub anchor: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct Registry {
    #[serde(default)]
    pub workspaces: BTreeMap<String, Workspace>,
    /// Keyed by the file's path under `<root>/archives`.
    #[serde(default)]
    pub archives: BTreeMap<String, Archive>,
}
impl Registry {
    /// The newest archive of `workspace`.
    pub fn newest_archive(&self, workspace: &str) -> Option<(&String, &Archive)> {
        self.archives
            .iter()
            .filter(|(_, a)| a.workspace == workspace)
            .max_by_key(|(_, a)| a.created_ms)
    }
}

/// What a job uses on its host, carried in its run spec so the host's supervisor can
/// record it.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct Usage {
    pub owner: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lane: Option<LaneUse>,
}
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct LaneUse {
    /// `<repo>/<lane>`.
    pub name: String,
    /// The repo's `lanes.root`.
    pub root: String,
    /// The lane's directory under `root`.
    pub dir: String,
    #[serde(default)]
    pub setup: Vec<String>,
    #[serde(default)]
    pub results: Vec<String>,
}
impl LaneUse {
    /// The lane's directory on a host whose home is `home`: the rule `lane_script` uses.
    pub fn path(&self, home: &Path) -> PathBuf {
        let root = match self.root.strip_prefix("~/") {
            Some(rest) => home.join(rest),
            None => home.join(&self.root),
        };
        root.join(&self.dir)
    }
}

/// The owner a job's workspaces get: its `pane=` label, else its session.
pub fn owner_of(labels: &[String], session: Option<&str>) -> String {
    labels
        .iter()
        .find(|l| l.starts_with("pane="))
        .cloned()
        .or_else(|| session.filter(|s| !s.is_empty()).map(String::from))
        .unwrap_or_else(|| UNKNOWN_OWNER.into())
}

/// A workspace name is one or more `/`-separated segments of letters, digits, `.`, `_`
/// and `-`, none starting with a dot: it is also a path under `locks/` and `archives/`.
pub fn valid_name(name: &str) -> bool {
    !name.is_empty()
        && name.split('/').all(|s| {
            !s.is_empty()
                && !s.starts_with('.')
                && s.chars()
                    .all(|c| c.is_ascii_alphanumeric() || "._-".contains(c))
        })
}
fn segment(s: &str) -> String {
    let cleaned: String = s
        .chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || "._-".contains(c) {
                c
            } else {
                '_'
            }
        })
        .collect();
    match cleaned.strip_prefix('.') {
        Some(rest) => format!("_{rest}"),
        None if cleaned.is_empty() => "_".into(),
        None => cleaned,
    }
}
/// A job directory's workspace name.
pub fn job_name(id: &str) -> String {
    format!("job/{}", segment(id))
}
/// `<repo>/<lane>` as a workspace name.
pub fn lane_name(repo: &str, lane: &str) -> String {
    format!("{}/{}", segment(repo), segment(lane))
}

fn flock(path: &Path, operation: libc::c_int) -> Result<Option<File>> {
    use std::os::fd::AsRawFd;
    if let Some(parent) = path.parent() {
        std::fs::create_dir_all(parent)?;
    }
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)
        .with_context(|| format!("open {}", path.display()))?;
    loop {
        // SAFETY: the descriptor stays open in `file`, which holds the lock while it lives.
        if unsafe { libc::flock(file.as_raw_fd(), operation) } == 0 {
            return Ok(Some(file));
        }
        let e = std::io::Error::last_os_error();
        match e.kind() {
            std::io::ErrorKind::WouldBlock => return Ok(None),
            std::io::ErrorKind::Interrupted => continue,
            _ => return Err(e).with_context(|| format!("lock {}", path.display())),
        }
    }
}

/// The registry of one host root.
#[derive(Debug, Clone)]
pub struct Store {
    root: PathBuf,
}
impl Store {
    pub fn new(root: &Path) -> Result<Self> {
        std::fs::create_dir_all(root).with_context(|| format!("create {}", root.display()))?;
        Ok(Self {
            root: std::fs::canonicalize(root)?,
        })
    }
    pub fn root(&self) -> &Path {
        &self.root
    }
    pub fn load(&self) -> Result<Registry> {
        match std::fs::read(self.root.join(REGISTRY)) {
            Ok(bytes) => serde_json::from_slice(&bytes).context("workspaces.json"),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(Registry::default()),
            Err(e) => Err(e).context("read workspaces.json"),
        }
    }
    /// Read, change and write the registry as one step among this host's processes.
    pub fn update<T>(&self, change: impl FnOnce(&mut Registry) -> Result<T>) -> Result<T> {
        let _lock = flock(&self.root.join(REGISTRY_LOCK), libc::LOCK_EX)?;
        let mut registry = self.load()?;
        let before = registry.clone();
        let out = change(&mut registry)?;
        if registry != before {
            crate::native::atomic_json(&self.root.join(REGISTRY), &registry)?;
        }
        Ok(out)
    }
    fn lock_path(&self, name: &str) -> PathBuf {
        self.root.join(LOCKS).join(format!("{name}.lock"))
    }
    /// Hold `name` against clean and restore, as a job does.
    fn hold_shared(&self, name: &str) -> Result<File> {
        let deadline = Instant::now() + HOLD_WAIT;
        loop {
            if let Some(f) = flock(&self.lock_path(name), libc::LOCK_SH | libc::LOCK_NB)? {
                return Ok(f);
            }
            if Instant::now() >= deadline {
                return Err(Busy(name.to_string()).into());
            }
            std::thread::sleep(Duration::from_millis(100));
        }
    }
    /// Take `name` for a clean or restore; `None` while a job (or another clean) holds it.
    fn hold_exclusive(&self, name: &str) -> Result<Option<File>> {
        flock(&self.lock_path(name), libc::LOCK_EX | libc::LOCK_NB)
    }
    pub fn archive_file(&self, key: &str) -> PathBuf {
        self.root.join(ARCHIVES).join(key)
    }
}

/// A job's claim on its workspaces, held by the host's supervisor while the job runs.
pub struct Held {
    store: Store,
    names: Vec<String>,
    _locks: Vec<File>,
}

/// A workspace a job needs stayed held by a clean or restore.
#[derive(Debug)]
struct Busy(String);
impl std::fmt::Display for Busy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "workspace {} is held by a clean or restore", self.0)
    }
}
impl std::error::Error for Busy {}

/// Record what the job in `job_dir` uses and hold it until `Held::end`. A job directory
/// outside a host root (`<root>/jobs/<id>`) has no registry. Only a workspace that stays
/// held by a clean or restore is an error: trouble with the registry never stops a job.
pub fn begin(job_dir: &Path, spec: &RunSpec) -> Result<Option<Held>> {
    match claim_for_job(job_dir, spec) {
        Err(e) if !e.is::<Busy>() => {
            eprintln!("fleetq: workspace registry: {e:#}");
            Ok(None)
        }
        claimed => claimed,
    }
}

fn claim_for_job(job_dir: &Path, spec: &RunSpec) -> Result<Option<Held>> {
    let Some(root) = job_dir
        .parent()
        .filter(|jobs| jobs.file_name().is_some_and(|n| n == "jobs"))
        .and_then(Path::parent)
    else {
        return Ok(None);
    };
    let store = Store::new(root)?;
    let usage = spec.workspace.clone().unwrap_or_default();
    let owner = if usage.owner.is_empty() {
        UNKNOWN_OWNER.to_string()
    } else {
        usage.owner.clone()
    };
    let now = wall_ms();
    let blank = |name: String, kind: Kind, path: &Path| Workspace {
        name,
        kind,
        path: path.to_string_lossy().into_owned(),
        repo: usage.repo.clone(),
        owner: owner.clone(),
        size_bytes: None,
        measured_at_ms: None,
        last_used_ms: now,
        pinned: false,
        state: State::Live,
        setup: Vec::new(),
        results: Vec::new(),
    };
    let mut used = vec![blank(job_name(&spec.id), Kind::Job, job_dir)];
    let env = &spec.context.env;
    if let Some(cache) = env.get("FLEETQ_REPO_CACHE").map(PathBuf::from) {
        let inside = cache
            .parent()
            .and_then(|p| std::fs::canonicalize(p).ok())
            .is_some_and(|p| p == store.root.join("repos"));
        if let (true, Some(stem)) = (inside, cache.file_stem().and_then(|s| s.to_str())) {
            used.push(blank(
                format!("cache/{}", segment(stem)),
                Kind::Cache,
                &store.root.join("repos").join(cache.file_name().unwrap()),
            ));
        }
    }
    if let Some(lane) = &usage.lane {
        let home = env
            .get("HOME")
            .cloned()
            .or_else(|| std::env::var("HOME").ok())
            .context("no HOME to place the lane under")?;
        let mut w = blank(lane.name.clone(), Kind::Lane, &lane.path(Path::new(&home)));
        w.setup = lane.setup.clone();
        w.results = lane.results.clone();
        ensure!(valid_name(&w.name), "lane workspace name {:?}", w.name);
        used.push(w);
    }
    let mut locks = Vec::new();
    for w in &used {
        locks.push(store.hold_shared(&w.name)?);
    }
    store.update(|r| {
        for w in used.iter().cloned() {
            match r.workspaces.get_mut(&w.name) {
                Some(old) => {
                    old.kind = if old.kind == Kind::Adopted {
                        Kind::Adopted
                    } else {
                        w.kind
                    };
                    old.path = w.path;
                    old.last_used_ms = now;
                    old.state = State::Live;
                    if w.owner != UNKNOWN_OWNER {
                        old.owner = w.owner;
                    }
                    if w.repo.is_some() {
                        old.repo = w.repo;
                    }
                    if w.kind == Kind::Lane {
                        old.setup = w.setup;
                        old.results = w.results;
                    }
                }
                None => {
                    r.workspaces.insert(w.name.clone(), w);
                }
            }
        }
        Ok(())
    })?;
    Ok(Some(Held {
        names: used.into_iter().map(|w| w.name).collect(),
        store,
        _locks: locks,
    }))
}
impl Held {
    /// The job ended: its workspaces were last used now.
    pub fn end(self) -> Result<()> {
        let now = wall_ms();
        self.store.update(|r| {
            for name in &self.names {
                if let Some(w) = r.workspaces.get_mut(name) {
                    w.last_used_ms = now;
                }
            }
            Ok(())
        })
    }
}

/// Bytes `path` takes on disk, as `du` counts them: allocated blocks, a hard-linked file once.
pub fn disk_usage(path: &Path) -> u64 {
    fn walk(path: &Path, seen: &mut HashSet<(u64, u64)>) -> u64 {
        let Ok(meta) = std::fs::symlink_metadata(path) else {
            return 0;
        };
        if meta.nlink() > 1 && !meta.is_dir() && !seen.insert((meta.dev(), meta.ino())) {
            return 0;
        }
        let mut total = meta.blocks() * 512;
        if meta.is_dir() {
            for entry in std::fs::read_dir(path).into_iter().flatten().flatten() {
                total += walk(&entry.path(), seen);
            }
        }
        total
    }
    walk(path, &mut HashSet::new())
}

fn modified_ms(path: &Path) -> u64 {
    std::fs::metadata(path)
        .and_then(|m| m.modified())
        .ok()
        .and_then(|t| t.duration_since(std::time::UNIX_EPOCH).ok())
        .map_or_else(wall_ms, |d| d.as_millis() as u64)
}

/// Why a workspace cannot be evicted now.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum InUse {
    Daemon,
    Held,
    LockFile(String),
    Cwd(i32),
    Archive(String),
}
impl std::fmt::Display for InUse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Daemon => f.write_str("in use: a job the daemon keeps uses it"),
            Self::Held => f.write_str("in use: a job, clean or restore holds it"),
            Self::LockFile(p) => write!(f, "in use: lock file {p}"),
            Self::Cwd(pid) => write!(f, "in use: process {pid} has its working directory inside"),
            Self::Archive(a) => write!(f, "in use: archive {a} restores from it"),
        }
    }
}

/// The facts an in-use check needs beyond the workspace itself, gathered once per call.
struct Scene<'a> {
    store: &'a Store,
    held: &'a [String],
    cwds: Vec<(i32, PathBuf)>,
}
impl<'a> Scene<'a> {
    fn new(store: &'a Store, held: &'a [String]) -> Self {
        Self {
            store,
            held,
            cwds: process_cwds(),
        }
    }
    /// Take the workspace for eviction, or say what uses it. The returned lock keeps jobs
    /// out while it lives. `archives` are the host's archives as they are now.
    fn claim(
        &self,
        w: &Workspace,
        archives: &BTreeMap<String, Archive>,
    ) -> Result<std::result::Result<File, InUse>> {
        if self.held.contains(&w.name) {
            return Ok(Err(InUse::Daemon));
        }
        let Some(lock) = self.store.hold_exclusive(&w.name)? else {
            return Ok(Err(InUse::Held));
        };
        let path = Path::new(&w.path);
        if let Some(found) = lock_file(path, w.kind) {
            return Ok(Err(InUse::LockFile(found)));
        }
        if let Ok(real) = std::fs::canonicalize(path) {
            if let Some((pid, _)) = self.cwds.iter().find(|(_, cwd)| cwd.starts_with(&real)) {
                return Ok(Err(InUse::Cwd(*pid)));
            }
            let needed = archives.iter().find(|(_, a)| {
                a.base
                    .as_ref()
                    .is_some_and(|b| std::fs::canonicalize(b).is_ok_and(|b| b == real))
            });
            if let Some((key, _)) = needed {
                return Ok(Err(InUse::Archive(key.clone())));
            }
        }
        Ok(Ok(lock))
    }
}

/// A lock file inside the workspace: git's own (`*.lock` in the git directory, an
/// operation in progress) or `.fleetq-lock`, which a tool may create to keep its checkout.
fn lock_file(path: &Path, kind: Kind) -> Option<String> {
    if path.join(".fleetq-lock").exists() {
        return Some(".fleetq-lock".into());
    }
    let (git, prefix) = match kind {
        Kind::Cache => (path.to_path_buf(), ""),
        _ => (path.join(".git"), ".git/"),
    };
    std::fs::read_dir(git)
        .ok()?
        .flatten()
        .map(|e| e.file_name().to_string_lossy().into_owned())
        .find(|n| n.ends_with(".lock"))
        .map(|n| format!("{prefix}{n}"))
}

#[cfg(target_os = "linux")]
fn process_cwds() -> Vec<(i32, PathBuf)> {
    let own = std::process::id() as i32;
    std::fs::read_dir("/proc")
        .into_iter()
        .flatten()
        .flatten()
        .filter_map(|e| e.file_name().to_str()?.parse::<i32>().ok())
        .filter(|pid| *pid != own)
        .filter_map(|pid| Some((pid, std::fs::read_link(format!("/proc/{pid}/cwd")).ok()?)))
        .collect()
}
#[cfg(target_os = "macos")]
fn process_cwds() -> Vec<(i32, PathBuf)> {
    use std::os::unix::ffi::OsStrExt;
    let own = std::process::id() as i32;
    // SAFETY: a null buffer asks only for the number of processes.
    let count = unsafe { libc::proc_listallpids(std::ptr::null_mut(), 0) };
    if count <= 0 {
        return Vec::new();
    }
    let mut pids = vec![0i32; count as usize + 64];
    let bytes = (pids.len() * std::mem::size_of::<i32>()) as libc::c_int;
    // SAFETY: the buffer holds `bytes` bytes of pid slots.
    let filled = unsafe { libc::proc_listallpids(pids.as_mut_ptr().cast(), bytes) };
    pids.truncate(filled.max(0) as usize);
    let size = std::mem::size_of::<libc::proc_vnodepathinfo>() as libc::c_int;
    pids.into_iter()
        .filter(|pid| *pid > 0 && *pid != own)
        .filter_map(|pid| {
            // SAFETY: proc_pidinfo fills at most `size` bytes of the zeroed struct.
            let mut info: libc::proc_vnodepathinfo = unsafe { std::mem::zeroed() };
            let got = unsafe {
                libc::proc_pidinfo(
                    pid,
                    libc::PROC_PIDVNODEPATHINFO,
                    0,
                    (&mut info as *mut libc::proc_vnodepathinfo).cast(),
                    size,
                )
            };
            if got != size {
                return None;
            }
            // SAFETY: the kernel NUL-terminates the path inside the fixed buffer.
            let path = unsafe {
                std::ffi::CStr::from_ptr(info.pvi_cdir.vip_path.as_ptr().cast::<libc::c_char>())
            };
            (!path.to_bytes().is_empty()).then(|| {
                (
                    pid,
                    PathBuf::from(std::ffi::OsStr::from_bytes(path.to_bytes())),
                )
            })
        })
        .collect()
}

/// One request to a host's registry.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(tag = "do", rename_all = "snake_case", deny_unknown_fields)]
pub enum Op {
    /// The registry, with whether each workspace is in use. `owners` narrows it.
    List {
        #[serde(default)]
        owners: Vec<String>,
    },
    /// Background upkeep: find caches and job directories, drop records of what is gone,
    /// measure sizes.
    Scan {},
    Pin {
        name: String,
        pinned: bool,
    },
    /// Evict the named workspaces, or those matching `owners` and `older_than_ms`.
    /// A lane is archived unless `purge`; caches and job directories are deleted.
    Clean {
        #[serde(default)]
        names: Vec<String>,
        #[serde(default)]
        owners: Vec<String>,
        #[serde(default)]
        older_than_ms: Option<u64>,
        #[serde(default)]
        purge: bool,
    },
    Restore {
        name: String,
        #[serde(default)]
        no_setup: bool,
    },
}
impl Op {
    pub fn validate(&self) -> Result<()> {
        match self {
            Op::Pin { name, .. } | Op::Restore { name, .. } => {
                ensure!(valid_name(name), "{name:?} is not a workspace name")
            }
            Op::Clean {
                names,
                owners,
                older_than_ms,
                ..
            } => {
                for name in names {
                    ensure!(valid_name(name), "{name:?} is not a workspace name");
                }
                ensure!(
                    !names.is_empty() || !owners.is_empty() || older_than_ms.is_some(),
                    "clean needs workspace names, --mine or --older-than"
                );
                ensure!(
                    names.is_empty() || (owners.is_empty() && older_than_ms.is_none()),
                    "clean takes workspace names or --mine/--older-than, not both"
                );
            }
            Op::List { .. } | Op::Scan {} => {}
        }
        Ok(())
    }
}

/// An `Op` with what only the daemon knows: the workspaces its jobs use or will use
/// before the host's supervisor holds them, and the job directories it still serves
/// (`held`), and
/// the host's configuration.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Call {
    pub op: Op,
    #[serde(default)]
    pub held: Vec<String>,
    /// The host's configured job environment (its PATH, say), for a restore's setup steps.
    #[serde(default)]
    pub env: BTreeMap<String, String>,
}

/// Run one request against the registry under `root`. Only this host's fleetq calls it.
pub fn run(root: &Path, call: &Call) -> Result<Value> {
    call.op.validate()?;
    let store = Store::new(root)?;
    match &call.op {
        Op::List { owners } => list(&store, &call.held, owners),
        Op::Scan {} => scan(&store),
        Op::Pin { name, pinned } => store.update(|r| {
            Ok(match r.workspaces.get_mut(name) {
                Some(w) => {
                    w.pinned = *pinned;
                    json!({"name": name, "pinned": pinned})
                }
                None => json!({"not_found": name}),
            })
        }),
        Op::Clean {
            names,
            owners,
            older_than_ms,
            purge,
        } => clean(&store, &call.held, names, owners, *older_than_ms, *purge),
        Op::Restore { name, no_setup } => restore(&store, name, !*no_setup, &call.env),
    }
}

fn list(store: &Store, held: &[String], owners: &[String]) -> Result<Value> {
    // Under the registry lock, so two listings do not see each other's probe as a holder.
    let _lock = flock(&store.root.join(REGISTRY_LOCK), libc::LOCK_EX)?;
    let registry = store.load()?;
    let scene = Scene::new(store, held);
    let mut rows = Vec::new();
    for w in registry.workspaces.values() {
        if !owners.is_empty() && !owners.contains(&w.owner) {
            continue;
        }
        let mut row = serde_json::to_value(w)?;
        let in_use = match w.state {
            State::Live => scene.claim(w, &registry.archives)?.err(),
            _ => None,
        };
        // Gone and held by nobody (a job directory removed after its job): the next scan
        // forgets it.
        if w.state == State::Live && in_use.is_none() && !Path::new(&w.path).exists() {
            continue;
        }
        row["in_use"] = json!(in_use.is_some());
        if let Some(why) = in_use {
            row["in_use_by"] = json!(why.to_string());
        }
        if let State::Archived { archive } = &w.state {
            if let Some(a) = registry.archives.get(archive) {
                row["archive_bytes"] = json!(a.bytes);
                row["archived_at_ms"] = json!(a.created_ms);
            }
        }
        rows.push(row);
    }
    Ok(json!({"root": store.root, "workspaces": rows}))
}

fn scan(store: &Store) -> Result<Value> {
    let now = wall_ms();
    let found = |dir: &str, kind: Kind, prefix: &str| -> Vec<Workspace> {
        std::fs::read_dir(store.root.join(dir))
            .into_iter()
            .flatten()
            .flatten()
            .filter(|e| e.path().is_dir())
            .filter_map(|e| {
                let path = e.path();
                let stem = if kind == Kind::Cache {
                    path.file_name()?
                        .to_str()?
                        .strip_suffix(".git")?
                        .to_string()
                } else {
                    path.file_name()?.to_str()?.to_string()
                };
                Some(Workspace {
                    name: format!("{prefix}/{}", segment(&stem)),
                    kind,
                    last_used_ms: modified_ms(&path),
                    path: path.to_string_lossy().into_owned(),
                    repo: None,
                    owner: UNKNOWN_OWNER.into(),
                    size_bytes: None,
                    measured_at_ms: None,
                    pinned: false,
                    state: State::Live,
                    setup: Vec::new(),
                    results: Vec::new(),
                })
            })
            .collect()
    };
    let mut on_disk = found("repos", Kind::Cache, "cache");
    on_disk.extend(found("jobs", Kind::Job, "job"));
    let stale: Vec<Workspace> = store.update(|r| {
        for w in on_disk {
            r.workspaces.entry(w.name.clone()).or_insert(w);
        }
        let mut gone = Vec::new();
        for w in r.workspaces.values() {
            let forget = match w.state {
                // A job that holds the workspace may not have made it yet.
                State::Live => {
                    !Path::new(&w.path).exists() && store.hold_exclusive(&w.name)?.is_some()
                }
                State::Purged { purged_at_ms } => now.saturating_sub(purged_at_ms) > TOMBSTONE_MS,
                State::Archived { .. } => false,
            };
            if forget {
                gone.push(w.name.clone());
            }
        }
        for name in gone {
            // An eviction that died after writing its archive: the archive is the workspace now.
            match r.newest_archive(&name).map(|(key, _)| key.clone()) {
                Some(archive) if r.workspaces[&name].state == State::Live => {
                    r.workspaces.get_mut(&name).unwrap().state = State::Archived { archive };
                }
                _ => {
                    r.workspaces.remove(&name);
                }
            }
        }
        Ok(r.workspaces
            .values()
            .filter(|w| w.state == State::Live)
            .filter(|w| {
                w.measured_at_ms.is_none_or(|at| {
                    at < w.last_used_ms || now.saturating_sub(at) > REMEASURE_AFTER_MS
                })
            })
            .cloned()
            .collect())
    })?;
    let mut measured = 0;
    for w in stale {
        let path = Path::new(&w.path);
        if !path.exists() {
            continue;
        }
        // Outside the registry lock: a large lane takes a while to walk.
        let (size, at) = (disk_usage(path), wall_ms());
        store.update(|r| {
            if let Some(w) = r.workspaces.get_mut(&w.name) {
                w.size_bytes = Some(size);
                w.measured_at_ms = Some(at);
            }
            Ok(())
        })?;
        measured += 1;
    }
    Ok(json!({"measured": measured}))
}

/// Archive the lane `w`, then remove its working copy. The caller holds the workspace.
/// The archive is on disk and in the registry before the working copy goes.
pub fn archive_lane(store: &Store, w: &Workspace) -> Result<Value> {
    let path = Path::new(&w.path);
    let size = disk_usage(path);
    let (key, record) = archive::create(store, w)?;
    store.update(|r| {
        r.archives.insert(key.clone(), record.clone());
        Ok(())
    })?;
    remove_tree(path)?;
    store.update(|r| {
        if let Some(w) = r.workspaces.get_mut(&w.name) {
            w.state = State::Archived {
                archive: key.clone(),
            };
            w.size_bytes = None;
        }
        Ok(())
    })?;
    Ok(json!({"name": w.name, "action": "archived", "archive": key,
        "archive_bytes": record.bytes, "freed_bytes": size.saturating_sub(record.bytes)}))
}

fn remove_tree(path: &Path) -> Result<()> {
    if std::fs::symlink_metadata(path).is_err() {
        return Ok(());
    }
    if std::fs::remove_dir_all(path).is_err() {
        // Read-only directories (a module cache, say) refuse removal until writable.
        let _ = std::process::Command::new("chmod")
            .args(["-R", "u+w"])
            .arg(path)
            .status();
        std::fs::remove_dir_all(path).with_context(|| format!("remove {}", path.display()))?;
    }
    Ok(())
}

fn clean(
    store: &Store,
    held: &[String],
    names: &[String],
    owners: &[String],
    older_than_ms: Option<u64>,
    purge: bool,
) -> Result<Value> {
    let now = wall_ms();
    let registry = store.load()?;
    let named = !names.is_empty();
    let mut not_found = Vec::new();
    let targets: Vec<Workspace> = if named {
        names
            .iter()
            .filter_map(|n| {
                let found = registry.workspaces.get(n).cloned();
                if found.is_none() {
                    not_found.push(n.clone());
                }
                found
            })
            .collect()
    } else {
        registry
            .workspaces
            .values()
            .filter(|w| w.state == State::Live)
            .filter(|w| owners.is_empty() || owners.contains(&w.owner))
            .filter(|w| older_than_ms.is_none_or(|age| now.saturating_sub(w.last_used_ms) >= age))
            .cloned()
            .collect()
    };
    // Lanes first: a cache an archive then builds on is refused, not purged under it.
    let mut targets = targets;
    targets.sort_by_key(|w| w.kind.reproducible());
    let scene = Scene::new(store, held);
    let (mut cleaned, mut refused, mut freed) = (Vec::new(), Vec::new(), 0u64);
    for w in targets {
        match evict(store, &scene, &w, purge) {
            Ok(Ok(done)) => {
                freed += done["freed_bytes"].as_u64().unwrap_or(0);
                cleaned.push(done);
            }
            Ok(Err(reason)) => refused.push(json!({"name": w.name, "reason": reason})),
            Err(e) => refused.push(json!({"name": w.name, "reason": format!("{e:#}")})),
        }
    }
    Ok(
        json!({"cleaned": cleaned, "refused": refused, "not_found": not_found, "freed_bytes": freed}),
    )
}

/// Evict one workspace, or say why not.
fn evict(
    store: &Store,
    scene: &Scene,
    w: &Workspace,
    purge: bool,
) -> Result<std::result::Result<Value, String>> {
    if w.pinned {
        return Ok(Err("pinned".into()));
    }
    let path = Path::new(&w.path);
    match &w.state {
        State::Purged { .. } => Ok(Err("already purged".into())),
        State::Archived { .. } if !purge => Ok(Err("already archived".into())),
        State::Archived { .. } => {
            let Some(_lock) = store.hold_exclusive(&w.name)? else {
                return Ok(Err(InUse::Held.to_string()));
            };
            let freed = drop_archives(store, &w.name)?;
            store.update(|r| {
                if let Some(w) = r.workspaces.get_mut(&w.name) {
                    w.state = State::Purged {
                        purged_at_ms: wall_ms(),
                    };
                }
                Ok(())
            })?;
            Ok(Ok(
                json!({"name": w.name, "action": "purged", "freed_bytes": freed}),
            ))
        }
        State::Live => {
            // Archives made earlier in this sweep count.
            let _lock = match scene.claim(w, &store.load()?.archives)? {
                Ok(lock) => lock,
                Err(why) => return Ok(Err(why.to_string())),
            };
            if purge || w.kind.reproducible() {
                let size = disk_usage(path);
                remove_tree(path)?;
                store.update(|r| {
                    if w.kind.reproducible() {
                        r.workspaces.remove(&w.name);
                    } else if let Some(w) = r.workspaces.get_mut(&w.name) {
                        w.state = State::Purged {
                            purged_at_ms: wall_ms(),
                        };
                        w.size_bytes = None;
                    }
                    Ok(())
                })?;
                return Ok(Ok(
                    json!({"name": w.name, "action": "purged", "freed_bytes": size}),
                ));
            }
            Ok(Ok(archive_lane(store, w)?))
        }
    }
}

/// Delete every archive of `workspace`; the bytes that freed.
fn drop_archives(store: &Store, workspace: &str) -> Result<u64> {
    let keys: Vec<(String, Archive)> = store
        .load()?
        .archives
        .into_iter()
        .filter(|(_, a)| a.workspace == workspace)
        .collect();
    let mut freed = 0;
    for (key, a) in keys {
        archive::release(&a);
        let _ = std::fs::remove_file(store.archive_file(&key));
        freed += a.bytes;
        store.update(|r| {
            r.archives.remove(&key);
            Ok(())
        })?;
    }
    Ok(freed)
}

fn restore(
    store: &Store,
    name: &str,
    setup: bool,
    env: &BTreeMap<String, String>,
) -> Result<Value> {
    let registry = store.load()?;
    let Some((key, record)) = registry
        .newest_archive(name)
        .map(|(k, a)| (k.clone(), a.clone()))
    else {
        return Ok(json!({"not_found": name}));
    };
    let Some(_lock) = store.hold_exclusive(name)? else {
        bail!("{name}: {}", InUse::Held);
    };
    let dest = PathBuf::from(&record.path);
    let restored = archive::restore(&store.archive_file(&key), &dest, setup, env)?;
    let now = wall_ms();
    store.update(|r| {
        r.archives.remove(&key);
        match r.workspaces.get_mut(name) {
            Some(w) => {
                w.state = State::Live;
                w.last_used_ms = now;
                w.size_bytes = None;
                w.measured_at_ms = None;
            }
            None => {
                r.workspaces.insert(
                    name.to_string(),
                    Workspace {
                        name: name.to_string(),
                        kind: Kind::Lane,
                        path: record.path.clone(),
                        repo: restored.manifest.repo.clone(),
                        owner: record.owner.clone(),
                        size_bytes: None,
                        measured_at_ms: None,
                        last_used_ms: now,
                        pinned: false,
                        state: State::Live,
                        setup: restored.manifest.setup.clone(),
                        results: restored.manifest.results.clone(),
                    },
                );
            }
        }
        Ok(())
    })?;
    // The working copy is verified, so the archive has done its work.
    archive::release(&record);
    let _ = std::fs::remove_file(store.archive_file(&key));
    Ok(
        json!({"name": name, "path": record.path, "head": restored.manifest.head,
        "files": restored.files, "setup": restored.setup}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{CommandSpec, Context};

    fn spec(id: &str, usage: Option<Usage>, env: &[(&str, &str)]) -> RunSpec {
        RunSpec {
            id: id.into(),
            context: Context {
                command: CommandSpec::Exec {
                    argv: vec!["true".into()],
                },
                cwd: "/".into(),
                env: env
                    .iter()
                    .map(|(k, v)| (k.to_string(), v.to_string()))
                    .collect(),
                umask: None,
            },
            timeout_ms: 1000,
            memory_bytes: 1 << 20,
            monitor_ms: 100,
            log_cap_bytes: 1024,
            stall_after_ms: None,
            stall_min_cpu_ms: 0,
            stall_requires_pressure: true,
            hooks: Vec::new(),
            hook_env: Default::default(),
            workspace: usage,
        }
    }
    fn call(root: &Path, op: Op) -> Value {
        run(
            root,
            &Call {
                op,
                held: Vec::new(),
                env: Default::default(),
            },
        )
        .unwrap()
    }
    fn row<'a>(listing: &'a Value, name: &str) -> &'a Value {
        listing["workspaces"]
            .as_array()
            .unwrap()
            .iter()
            .find(|w| w["name"] == name)
            .unwrap_or_else(|| panic!("{name} missing from {listing}"))
    }
    /// A host root with one job that uses lane `demo/l1` (a plain directory) and a cache.
    fn host() -> (tempfile::TempDir, PathBuf, RunSpec) {
        let tmp = tempfile::tempdir().unwrap();
        let root = tmp.path().join("root");
        let home = tmp.path().join("home");
        for d in ["jobs/j1", "repos/abc.git"] {
            std::fs::create_dir_all(root.join(d)).unwrap();
        }
        std::fs::create_dir_all(home.join("lanes/l1")).unwrap();
        std::fs::write(home.join("lanes/l1/data"), vec![7u8; 300_000]).unwrap();
        let usage = Usage {
            owner: "pane=build".into(),
            repo: Some("example.com/acme/demo".into()),
            lane: Some(LaneUse {
                name: lane_name("demo", "l1"),
                root: "lanes".into(),
                dir: "l1".into(),
                setup: vec!["true".into()],
                results: Vec::new(),
            }),
        };
        let cache = root.join("repos/abc.git");
        let spec = spec(
            "j1",
            Some(usage),
            &[
                ("HOME", home.to_str().unwrap()),
                ("FLEETQ_REPO_CACHE", cache.to_str().unwrap()),
            ],
        );
        (tmp, root, spec)
    }

    #[test]
    fn a_job_registers_what_it_uses_and_holds_it_while_it_runs() {
        let (tmp, root, spec) = host();
        let held = begin(&root.join("jobs/j1"), &spec).unwrap().unwrap();
        let during = call(&root, Op::List { owners: vec![] });
        let lane = row(&during, "demo/l1");
        assert_eq!(lane["kind"], "lane");
        assert_eq!(lane["owner"], "pane=build");
        assert_eq!(lane["state"], "live");
        assert_eq!(
            lane["path"],
            tmp.path().join("home/lanes/l1").to_str().unwrap()
        );
        assert_eq!(lane["in_use"], true, "{lane}");
        assert_eq!(row(&during, "cache/abc")["kind"], "cache");
        assert_eq!(row(&during, "job/j1")["in_use"], true);
        held.end().unwrap();
        let after = call(&root, Op::List { owners: vec![] });
        assert_eq!(row(&after, "demo/l1")["in_use"], false);
        assert!(
            row(&after, "demo/l1")["last_used_ms"].as_u64()
                >= row(&during, "demo/l1")["last_used_ms"].as_u64()
        );
        // Only the owner's workspaces when asked for them.
        let other = call(
            &root,
            Op::List {
                owners: vec!["pane=other".into()],
            },
        );
        assert_eq!(other["workspaces"].as_array().unwrap().len(), 0);
    }

    #[test]
    fn scan_measures_sizes_finds_caches_and_forgets_what_is_gone() {
        let (tmp, root, spec) = host();
        begin(&root.join("jobs/j1"), &spec)
            .unwrap()
            .unwrap()
            .end()
            .unwrap();
        std::fs::create_dir_all(root.join("repos/found.git")).unwrap();
        assert_eq!(
            row(&call(&root, Op::List { owners: vec![] }), "demo/l1")["size_bytes"],
            Value::Null,
            "listing never measures"
        );
        call(&root, Op::Scan {});
        let listing = call(&root, Op::List { owners: vec![] });
        let size = row(&listing, "demo/l1")["size_bytes"].as_u64().unwrap();
        assert!((300_000..2_000_000).contains(&size), "{size}");
        assert_eq!(row(&listing, "cache/found")["owner"], UNKNOWN_OWNER);
        // A directory removed behind fleetq's back leaves no record.
        std::fs::remove_dir_all(tmp.path().join("home/lanes/l1")).unwrap();
        call(&root, Op::Scan {});
        let listing = call(&root, Op::List { owners: vec![] });
        assert!(listing["workspaces"]
            .as_array()
            .unwrap()
            .iter()
            .all(|w| w["name"] != "demo/l1"));
    }

    #[test]
    fn in_use_is_computed_from_the_daemon_lock_files_and_working_directories() {
        let (tmp, root, spec) = host();
        begin(&root.join("jobs/j1"), &spec)
            .unwrap()
            .unwrap()
            .end()
            .unwrap();
        let lane = tmp.path().join("home/lanes/l1");
        let why = |held: &[&str], name: &str| {
            let listing = run(
                &root,
                &Call {
                    op: Op::List { owners: vec![] },
                    held: held.iter().map(|h| h.to_string()).collect(),
                    env: Default::default(),
                },
            )
            .unwrap();
            row(&listing, name)["in_use_by"].as_str().map(String::from)
        };
        assert_eq!(why(&[], "demo/l1"), None);
        assert_eq!(
            why(&["job/j1"], "job/j1").unwrap(),
            "in use: a job the daemon keeps uses it"
        );
        assert_eq!(why(&["job/j1"], "demo/l1"), None);
        std::fs::write(lane.join(".fleetq-lock"), "").unwrap();
        assert_eq!(
            why(&[], "demo/l1").unwrap(),
            "in use: lock file .fleetq-lock"
        );
        std::fs::remove_file(lane.join(".fleetq-lock")).unwrap();
        std::fs::create_dir(lane.join(".git")).unwrap();
        std::fs::write(lane.join(".git/index.lock"), "").unwrap();
        // A lockfile of the package manager is not a lock.
        std::fs::write(lane.join("bun.lock"), "").unwrap();
        assert_eq!(
            why(&[], "demo/l1").unwrap(),
            "in use: lock file .git/index.lock"
        );
        std::fs::remove_file(lane.join(".git/index.lock")).unwrap();
        assert_eq!(why(&[], "demo/l1"), None);
        let mut sleeper = std::process::Command::new("sleep")
            .arg("30")
            .current_dir(&lane)
            .spawn()
            .unwrap();
        let busy = why(&[], "demo/l1");
        sleeper.kill().unwrap();
        sleeper.wait().unwrap();
        assert_eq!(
            busy.unwrap(),
            format!(
                "in use: process {} has its working directory inside",
                sleeper.id()
            )
        );
    }

    #[test]
    fn a_pin_shows_in_the_listing_until_unpinned() {
        let (_tmp, root, spec) = host();
        begin(&root.join("jobs/j1"), &spec)
            .unwrap()
            .unwrap()
            .end()
            .unwrap();
        let pinned = |pinned| {
            call(
                &root,
                Op::Pin {
                    name: "cache/abc".into(),
                    pinned,
                },
            );
            row(&call(&root, Op::List { owners: vec![] }), "cache/abc")["pinned"].clone()
        };
        assert_eq!(pinned(true), true);
        assert_eq!(pinned(false), false);
        let missing = call(
            &root,
            Op::Pin {
                name: "cache/none".into(),
                pinned: true,
            },
        );
        assert_eq!(missing["not_found"], "cache/none");
    }

    #[test]
    fn a_pinned_workspace_is_not_cleaned_until_unpinned() {
        let (_tmp, root, spec) = host();
        begin(&root.join("jobs/j1"), &spec)
            .unwrap()
            .unwrap()
            .end()
            .unwrap();
        let pin = |pinned| {
            call(
                &root,
                Op::Pin {
                    name: "cache/abc".into(),
                    pinned,
                },
            )
        };
        let clean = || {
            call(
                &root,
                Op::Clean {
                    names: vec!["cache/abc".into()],
                    owners: vec![],
                    older_than_ms: None,
                    purge: false,
                },
            )
        };
        pin(true);
        let refused = clean();
        assert_eq!(refused["refused"][0]["reason"], "pinned", "{refused}");
        assert!(root.join("repos/abc.git").exists());
        pin(false);
        let done = clean();
        assert_eq!(done["cleaned"][0]["action"], "purged", "{done}");
        assert!(!root.join("repos/abc.git").exists());
    }

    #[test]
    fn a_running_jobs_workspaces_are_refused() {
        let (tmp, root, spec) = host();
        let held = begin(&root.join("jobs/j1"), &spec).unwrap().unwrap();
        let refused = call(
            &root,
            Op::Clean {
                names: vec!["demo/l1".into(), "nope/x".into()],
                owners: vec![],
                older_than_ms: None,
                purge: true,
            },
        );
        assert_eq!(
            refused["refused"][0]["reason"],
            "in use: a job, clean or restore holds it"
        );
        assert_eq!(refused["not_found"], json!(["nope/x"]));
        assert!(tmp.path().join("home/lanes/l1/data").exists());
        held.end().unwrap();
    }

    #[test]
    fn clean_selects_by_owner_and_age_and_spares_what_is_in_use() {
        let (tmp, root, spec) = host();
        begin(&root.join("jobs/j1"), &spec)
            .unwrap()
            .unwrap()
            .end()
            .unwrap();
        let lane = tmp.path().join("home/lanes/l1");
        let by_owner = |owner: &str, older_than_ms| Op::Clean {
            names: vec![],
            owners: vec![owner.into()],
            older_than_ms,
            purge: true,
        };
        let none = call(&root, by_owner("pane=other", None));
        assert_eq!(none["cleaned"].as_array().unwrap().len(), 0, "{none}");
        let young = call(&root, by_owner("pane=build", Some(3_600_000)));
        assert_eq!(young["cleaned"].as_array().unwrap().len(), 0, "{young}");
        // The daemon still keeps the job, a lock file guards the lane: both stay.
        std::fs::write(lane.join(".fleetq-lock"), "").unwrap();
        let kept = run(
            &root,
            &Call {
                op: by_owner("pane=build", None),
                held: vec!["job/j1".into()],
                env: Default::default(),
            },
        )
        .unwrap();
        let reasons: BTreeMap<&str, &str> = kept["refused"]
            .as_array()
            .unwrap()
            .iter()
            .map(|r| (r["name"].as_str().unwrap(), r["reason"].as_str().unwrap()))
            .collect();
        assert_eq!(reasons["job/j1"], "in use: a job the daemon keeps uses it");
        assert_eq!(reasons["demo/l1"], "in use: lock file .fleetq-lock");
        assert!(lane.exists() && root.join("jobs/j1").exists());
        assert_eq!(kept["cleaned"][0]["name"], "cache/abc", "{kept}");
        std::fs::remove_file(lane.join(".fleetq-lock")).unwrap();
        // A process whose working directory is inside the lane keeps it too.
        let mut sleeper = std::process::Command::new("sleep")
            .arg("30")
            .current_dir(&lane)
            .spawn()
            .unwrap();
        let busy = call(&root, by_owner("pane=build", None));
        sleeper.kill().unwrap();
        sleeper.wait().unwrap();
        assert!(
            busy["refused"]
                .as_array()
                .unwrap()
                .iter()
                .any(|r| r["name"] == "demo/l1"
                    && r["reason"]
                        .as_str()
                        .unwrap()
                        .contains("working directory inside")),
            "{busy}"
        );
        let done = call(&root, by_owner("pane=build", None));
        assert!(!lane.exists(), "{done}");
        assert!(done["freed_bytes"].as_u64().unwrap() >= 300_000, "{done}");
        let listing = call(&root, Op::List { owners: vec![] });
        assert_eq!(row(&listing, "demo/l1")["state"], "purged");
    }

    #[test]
    fn lane_paths_follow_the_lane_script_rule() {
        let lane = |root: &str| LaneUse {
            root: root.into(),
            dir: "l1".into(),
            ..Default::default()
        };
        let home = Path::new("/home/u");
        assert_eq!(
            lane("lanes/web").path(home),
            Path::new("/home/u/lanes/web/l1")
        );
        assert_eq!(lane("~/lanes").path(home), Path::new("/home/u/lanes/l1"));
        assert_eq!(lane("/srv/lanes").path(home), Path::new("/srv/lanes/l1"));
        assert_eq!(
            owner_of(&["heavy".into(), "pane=tui".into()], Some("s1")),
            "pane=tui"
        );
        assert_eq!(owner_of(&[], Some("s1")), "s1");
        assert_eq!(owner_of(&[], None), UNKNOWN_OWNER);
        assert!(valid_name("om/event-arena.2") && !valid_name("om/../x") && !valid_name("/x"));
    }
}
