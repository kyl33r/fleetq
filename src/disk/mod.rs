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
pub mod gc;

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
/// How long a job waits for a clean or restore that holds its workspace before it goes
/// back to the queue. `FLEETQ_HOLD_WAIT` (a duration such as `30s`) overrides it.
const HOLD_WAIT: Duration = Duration::from_secs(600);
/// How long a listing or scan looks at a lock before calling the workspace held.
const PROBE_PATIENCE: Duration = Duration::from_millis(30);
/// How long a clean, restore or pin tries for a lock before calling the workspace held.
const TAKE_PATIENCE: Duration = Duration::from_millis(300);
fn hold_wait() -> Duration {
    std::env::var("FLEETQ_HOLD_WAIT")
        .ok()
        .and_then(|v| crate::config::duration(&v).ok())
        .map_or(HOLD_WAIT, Duration::from_millis)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    Lane,
    Cache,
    Job,
    Adopted,
    /// A kind a newer fleetq wrote, by the name it wrote. This one keeps the record as
    /// it is and never evicts it.
    Unknown(&'static str),
}
impl Kind {
    fn name(self) -> &'static str {
        match self {
            Self::Lane => "lane",
            Self::Cache => "cache",
            Self::Job => "job",
            Self::Adopted => "adopted",
            Self::Unknown(name) => name,
        }
    }
}
impl Serialize for Kind {
    fn serialize<S: serde::Serializer>(&self, s: S) -> std::result::Result<S::Ok, S::Error> {
        s.serialize_str(self.name())
    }
}
impl<'de> Deserialize<'de> for Kind {
    fn deserialize<D: serde::Deserializer<'de>>(d: D) -> std::result::Result<Self, D::Error> {
        let name = String::deserialize(d)?;
        Ok(match name.as_str() {
            "lane" => Self::Lane,
            "cache" => Self::Cache,
            "job" => Self::Job,
            "adopted" => Self::Adopted,
            // Kept by name, so writing the registry back does not lose it. Each distinct
            // name is stored once for the life of the process, which keeps `Kind` `Copy`.
            other => {
                static NAMES: std::sync::Mutex<Vec<&'static str>> =
                    std::sync::Mutex::new(Vec::new());
                let mut names = NAMES.lock().unwrap_or_else(|e| e.into_inner());
                Self::Unknown(match names.iter().find(|n| **n == other) {
                    Some(known) => known,
                    None => {
                        let kept: &'static str = Box::leak(other.to_string().into_boxed_str());
                        names.push(kept);
                        kept
                    }
                })
            }
        })
    }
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
    /// Archived, but its working copy is still being removed: an eviction that was
    /// interrupted is finished by the next GC run or restore.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub removing: bool,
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
    /// What the archive holds, for deciding whether GC may ever purge it. `None` for an
    /// archive made before this was recorded: it is then taken to hold work.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub content: Option<Content>,
}

/// What an archive holds that may exist nowhere else.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct Content {
    /// Bytes of `git diff --binary HEAD`: the uncommitted changes to tracked files.
    pub diff_bytes: u64,
    /// Untracked and result files in the archive.
    pub files: usize,
    /// HEAD and every ref target: the commits the lane had.
    pub tips: Vec<String>,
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
            .max_by_key(|(key, a)| (a.created_ms, key.as_str()))
    }
    /// The archive `target` names: `<workspace>@<stamp>`, or a workspace's newest.
    pub fn archive_named(&self, target: &str) -> Option<(&String, &Archive)> {
        match target.contains('@') {
            true => self
                .archives
                .iter()
                .find(|(key, a)| archive_ref(&a.workspace, key) == target),
            false => self.newest_archive(target),
        }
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
/// A repo cache's workspace name, from its directory name without `.git`.
pub fn cache_name(stem: &str) -> String {
    format!("cache/{}", segment(stem))
}
/// How an archive is named on the command line and in a listing: `<workspace>@<stamp>`.
pub fn archive_ref(workspace: &str, key: &str) -> String {
    let stamp = key
        .strip_prefix(workspace)
        .and_then(|k| k.strip_prefix('-'))
        .and_then(|k| k.strip_suffix(".tar.zst"))
        .unwrap_or(key);
    format!("{workspace}@{stamp}")
}
/// A workspace name, or an archive of one (`<workspace>@<stamp>`).
pub fn valid_target(name: &str) -> bool {
    match name.split_once('@') {
        Some((workspace, stamp)) => {
            valid_name(workspace)
                && !stamp.is_empty()
                && stamp.chars().all(|c| c.is_ascii_alphanumeric() || c == '-')
        }
        None => valid_name(name),
    }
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

/// Try for the lock on `path` for up to `patience`, without blocking on a real holder.
pub(crate) fn try_flock(
    path: &Path,
    mode: libc::c_int,
    patience: Duration,
) -> Result<Option<File>> {
    let deadline = Instant::now() + patience;
    loop {
        let got = flock(path, mode | libc::LOCK_NB)?;
        if got.is_some() || Instant::now() >= deadline {
            return Ok(got);
        }
        std::thread::sleep(Duration::from_millis(10));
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
    fn hold_shared(&self, name: &str, wait: Duration) -> Result<File> {
        let deadline = Instant::now() + wait;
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
    /// Try for `name`'s lock for up to `patience`. A lock just released can still look
    /// held for a moment: a child process forked while it was held keeps the descriptor
    /// until it execs.
    fn try_lock(&self, name: &str, mode: libc::c_int, patience: Duration) -> Result<Option<File>> {
        try_flock(&self.lock_path(name), mode, patience)
    }
    /// Probe or take `name` exclusively; `None` while anyone holds it. A caller that
    /// does not hold the registry lock can lose to a listing's probe: see `take`.
    fn hold_exclusive(&self, name: &str) -> Result<Option<File>> {
        self.try_lock(name, libc::LOCK_EX, PROBE_PATIENCE)
    }
    /// Take `name` for a clean or restore; `None` while a job (or another clean) holds it.
    /// Under the registry lock, so a listing's probe is never mistaken for a holder.
    fn take(&self, name: &str) -> Result<Option<File>> {
        let _registry = flock(&self.root.join(REGISTRY_LOCK), libc::LOCK_EX)?;
        self.try_lock(name, libc::LOCK_EX, TAKE_PATIENCE)
    }
    /// Whether a clean or restore holds `name`, without creating its lock file or
    /// keeping anyone out: what a dry run may do. A job's own hold does not show here;
    /// the daemon's list of placed jobs covers those.
    pub(crate) fn cleaning(&self, name: &str) -> Result<bool> {
        use std::os::fd::AsRawFd;
        let file = match File::open(self.lock_path(name)) {
            Ok(f) => f,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(false),
            Err(e) => return Err(e).with_context(|| format!("open the lock of {name}")),
        };
        // SAFETY: the descriptor is open in `file` for the call.
        Ok(unsafe { libc::flock(file.as_raw_fd(), libc::LOCK_SH | libc::LOCK_NB) } != 0)
    }
    /// Hold `name` against clean without waiting; `None` while a clean or restore has it.
    pub(crate) fn share(&self, name: &str) -> Result<Option<File>> {
        let _registry = flock(&self.root.join(REGISTRY_LOCK), libc::LOCK_EX)?;
        self.try_lock(name, libc::LOCK_SH, TAKE_PATIENCE)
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
pub struct Busy(String);
impl std::fmt::Display for Busy {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "workspace {} is held by a clean or restore", self.0)
    }
}
impl std::error::Error for Busy {}
/// Whether `e` is a job's workspace staying held by a clean or restore: the job did not
/// start and can be queued again.
pub fn is_busy(e: &anyhow::Error) -> bool {
    e.is::<Busy>()
}

/// Record what the job in `job_dir` uses and hold it until `Held::end`. A job directory
/// outside a host root (`<root>/jobs/<id>`) has no registry. Only a workspace that stays
/// held by a clean or restore is an error: trouble with the registry never stops a job.
pub fn begin(job_dir: &Path, spec: &RunSpec) -> Result<Option<Held>> {
    begin_within(job_dir, spec, hold_wait())
}

/// As `begin`, waiting up to `wait` for a clean or restore to let go.
pub fn begin_within(job_dir: &Path, spec: &RunSpec, wait: Duration) -> Result<Option<Held>> {
    match claim_for_job(job_dir, spec, wait) {
        Err(e) if !e.is::<Busy>() => {
            eprintln!("fleetq: workspace registry: {e:#}");
            Ok(None)
        }
        claimed => claimed,
    }
}

fn claim_for_job(job_dir: &Path, spec: &RunSpec, wait: Duration) -> Result<Option<Held>> {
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
        removing: false,
        setup: Vec::new(),
        results: Vec::new(),
    };
    // Named after the directory, which is what a scan of the host finds: a rerun's is
    // not the bare job id.
    let dir_name = job_dir.file_name().and_then(|n| n.to_str());
    let mut used = vec![blank(
        job_name(dir_name.unwrap_or(&spec.id)),
        Kind::Job,
        job_dir,
    )];
    let env = &spec.context.env;
    if let Some(cache) = env.get("FLEETQ_REPO_CACHE").map(PathBuf::from) {
        let inside = cache
            .parent()
            .and_then(|p| std::fs::canonicalize(p).ok())
            .is_some_and(|p| p == store.root.join("repos"));
        if let (true, Some(stem)) = (inside, cache.file_stem().and_then(|s| s.to_str())) {
            used.push(blank(
                cache_name(stem),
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
        locks.push(store.hold_shared(&w.name, wait)?);
    }
    // An eviction of this workspace that was interrupted is finished before the job makes
    // it again: the archive already has what the half-removed copy held. Only the
    // directory the record names is removed, and only when nothing is using it; a job
    // whose lane is somewhere else, or whose leftover is in use, goes back to the queue.
    for w in &used {
        let registry = store.load()?;
        let Some(known) = registry.workspaces.get(&w.name).filter(|k| k.removing) else {
            continue;
        };
        if known.path != w.path || used_by(known, &registry.archives, &process_cwds()).is_some() {
            // Not at once: the job would come straight back.
            std::thread::sleep(wait.min(Duration::from_secs(60)));
            return Err(Busy(w.name.clone()).into());
        }
        remove_tree(Path::new(&known.path))?;
    }
    store.update(|r| {
        for w in used.iter().cloned() {
            match r.workspaces.get_mut(&w.name) {
                Some(old) => {
                    // An adopted lane stays adopted, and a kind this fleetq does not
                    // know stays what it is.
                    if !matches!(old.kind, Kind::Adopted | Kind::Unknown(_)) {
                        old.kind = w.kind;
                    }
                    old.path = w.path;
                    old.last_used_ms = now;
                    old.state = State::Live;
                    old.removing = false;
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
    Worktrees,
}
impl std::fmt::Display for InUse {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Daemon => f.write_str("in use: a job the daemon keeps uses it"),
            Self::Held => f.write_str("in use: a job, clean or restore holds it"),
            Self::LockFile(p) => write!(f, "in use: lock file {p}"),
            Self::Cwd(pid) => write!(f, "in use: process {pid} has its working directory inside"),
            Self::Archive(a) => write!(f, "in use: archive {a} restores from it"),
            Self::Worktrees => f.write_str("in use: it has linked git worktrees"),
        }
    }
}

/// Take the live workspace `w` for eviction, or say what uses it. The returned lock keeps
/// jobs out while it lives. `archives` and `cwds` are the host's archives and its
/// processes' working directories as they are now. The caller holds the registry lock, or
/// accepts that a listing's probe can look like a holder.
fn claim(
    store: &Store,
    w: &Workspace,
    held: &[String],
    archives: &BTreeMap<String, Archive>,
    cwds: &[(i32, PathBuf)],
) -> Result<std::result::Result<File, InUse>> {
    if held.contains(&w.name) {
        return Ok(Err(InUse::Daemon));
    }
    let Some(lock) = store.hold_exclusive(&w.name)? else {
        return Ok(Err(InUse::Held));
    };
    Ok(match used_by(w, archives, cwds) {
        Some(why) => Err(why),
        None => Ok(lock),
    })
}

/// What uses `w` other than a lock holder or the daemon.
fn used_by(
    w: &Workspace,
    archives: &BTreeMap<String, Archive>,
    cwds: &[(i32, PathBuf)],
) -> Option<InUse> {
    let path = Path::new(&w.path);
    if let Some(found) = lock_file(path, w.kind) {
        return Some(InUse::LockFile(found));
    }
    // Other checkouts hang off this one's git directory: removing it would break them.
    if !w.kind.reproducible()
        && std::fs::read_dir(path.join(".git/worktrees")).is_ok_and(|mut d| d.next().is_some())
    {
        return Some(InUse::Worktrees);
    }
    let real = std::fs::canonicalize(path).ok()?;
    if let Some((pid, _)) = cwds.iter().find(|(_, cwd)| cwd.starts_with(&real)) {
        return Some(InUse::Cwd(*pid));
    }
    archives
        .iter()
        .find(|(_, a)| {
            a.base
                .as_ref()
                .is_some_and(|b| std::fs::canonicalize(b).is_ok_and(|b| b == real))
        })
        .map(|(key, _)| InUse::Archive(key.clone()))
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
    /// Free disk by policy: below the high-water mark evict idle workspaces, oldest use
    /// first; keep the archives within their budget and age; write or clear the host's
    /// NEEDS-DISK notice. `dry_run` only reports what would happen.
    Gc {
        #[serde(default)]
        dry_run: bool,
        /// The daemon's own periodic run, which `disk_gc = false` turns off.
        #[serde(default)]
        scheduled: bool,
    },
    /// Every archive on the host. `owners` narrows the listing.
    Archives {
        #[serde(default)]
        owners: Vec<String>,
    },
    /// Register each lane directory directly under `dir` that the registry lacks, as kind
    /// `adopted` with owner `unknown`. Nothing is deleted or moved.
    Adopt {
        dir: String,
        /// The repo the lanes belong to; the daemon fills `setup` and `results` from it.
        repo: String,
        #[serde(default)]
        setup: Vec<String>,
        #[serde(default)]
        results: Vec<String>,
        /// Each configured repo's `lanes.root`, by repo name: the daemon fills it in.
        #[serde(default)]
        roots: BTreeMap<String, String>,
        #[serde(default)]
        dry_run: bool,
        /// Adopt a directory that is not a repo's lane root, or that holds the home
        /// directory or the fleetq root.
        #[serde(default)]
        force: bool,
    },
}
impl Op {
    pub fn validate(&self) -> Result<()> {
        match self {
            Op::Pin { name, .. } => {
                ensure!(valid_name(name), "{name:?} is not a workspace name")
            }
            Op::Restore { name, .. } => {
                ensure!(
                    valid_target(name),
                    "{name:?} is not a workspace or archive name"
                )
            }
            Op::Clean {
                names,
                owners,
                older_than_ms,
                ..
            } => {
                for name in names {
                    ensure!(
                        valid_target(name),
                        "{name:?} is not a workspace or archive name"
                    );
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
            Op::Adopt { dir, repo, .. } => {
                ensure!(!dir.is_empty(), "adopt needs a directory");
                ensure!(
                    valid_name(&segment(repo)) && !repo.is_empty(),
                    "adopt needs --repo"
                );
            }
            Op::List { .. } | Op::Scan {} | Op::Gc { .. } | Op::Archives { .. } => {}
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
    /// The host's disk policy, from its configuration.
    #[serde(default)]
    pub policy: Policy,
}

/// A host's disk policy: when GC evicts, how much archives may take, and what an archive
/// keeps. Sizes in bytes, ages in milliseconds.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(default)]
pub struct Policy {
    /// The host's name in the daemon's configuration, for the NEEDS-DISK notice.
    pub host: String,
    /// GC evicts while free disk is below this (`disk_high_water`).
    pub high_water: u64,
    /// Placement holds jobs below this (`min_free_disk`); GC writes the notice below it.
    pub floor: Option<u64>,
    /// GC leaves a workspace alone until it has been unused this long (`min_age`).
    pub min_age_ms: u64,
    /// The same for an adopted lane, whose use fleetq cannot see (`adopted_min_age`).
    pub adopted_min_age_ms: u64,
    /// The archives may take this much in total (`archive_budget`); the oldest go first.
    pub archive_budget: u64,
    /// An archive older than this is purged (`archive_max_age`).
    pub archive_max_age_ms: u64,
    /// Untracked files are archived up to this many bytes in total
    /// (`archive_untracked_cap`).
    pub untracked_cap: u64,
    /// Names of ignored paths GC may drop with a lane, besides the built-in ones
    /// (`archive_bulk`): build output this host's repos make.
    pub bulk: Vec<String>,
}
impl Default for Policy {
    fn default() -> Self {
        Self {
            host: String::new(),
            high_water: 50 << 30,
            floor: None,
            min_age_ms: 3 * 24 * 3_600_000,
            adopted_min_age_ms: 14 * 24 * 3_600_000,
            archive_budget: 20 << 30,
            archive_max_age_ms: 30 * 24 * 3_600_000,
            untracked_cap: archive::UNTRACKED_CAP,
            bulk: Vec::new(),
        }
    }
}

/// Free bytes on the file system that holds `path`.
pub fn free_disk(path: &Path) -> Result<u64> {
    let c_path = std::ffi::CString::new(std::os::unix::ffi::OsStrExt::as_bytes(path.as_os_str()))?;
    let mut stat: libc::statvfs = unsafe { std::mem::zeroed() };
    // SAFETY: statvfs fills the struct for a NUL-terminated path.
    ensure!(
        unsafe { libc::statvfs(c_path.as_ptr(), &mut stat) } == 0,
        "statvfs {}: {}",
        path.display(),
        std::io::Error::last_os_error()
    );
    Ok((stat.f_bavail as u64).saturating_mul(stat.f_frsize as u64))
}

/// Run one request against the registry under `root`. Only this host's fleetq calls it.
pub fn run(root: &Path, call: &Call) -> Result<Value> {
    call.op.validate()?;
    let store = Store::new(root)?;
    match &call.op {
        Op::List { owners } => list(&store, &call.held, owners),
        Op::Scan {} => scan(&store),
        Op::Pin { name, pinned } => store.update(|r| {
            let Some(w) = r.workspaces.get_mut(name) else {
                return Ok(json!({"not_found": name}));
            };
            // A clean that holds the workspace has already read its pin: say so instead
            // of setting a pin that would come too late.
            let free = store.try_lock(name, libc::LOCK_SH, TAKE_PATIENCE)?;
            ensure!(free.is_some(), "{name} is being cleaned or restored");
            w.pinned = *pinned;
            Ok(json!({"name": name, "pinned": pinned}))
        }),
        Op::Clean {
            names,
            owners,
            older_than_ms,
            purge,
        } => clean(&store, call, names, owners, *older_than_ms, *purge),
        Op::Restore { name, no_setup } => restore(&store, name, !*no_setup, &call.env),
        Op::Gc { dry_run, .. } => gc::run(&store, call, *dry_run, &gc::Host::real(&store)?),
        Op::Archives { owners } => gc::archives(&store, owners),
        Op::Adopt {
            dir,
            repo,
            setup,
            results,
            roots,
            dry_run,
            force,
        } => {
            let home = std::env::var_os("HOME").context("no HOME to find the directory under")?;
            gc::adopt(
                &store,
                &call.held,
                &gc::Adoption {
                    home: Path::new(&home),
                    dir,
                    repo,
                    setup,
                    results,
                    roots,
                    dry_run: *dry_run,
                    force: *force,
                },
            )
        }
    }
}

fn list(store: &Store, held: &[String], owners: &[String]) -> Result<Value> {
    // Under the registry lock, so two listings do not see each other's probe as a holder.
    let _lock = flock(&store.root.join(REGISTRY_LOCK), libc::LOCK_EX)?;
    let registry = store.load()?;
    let cwds = process_cwds();
    let mut rows = Vec::new();
    for w in registry.workspaces.values() {
        if !owners.is_empty() && !owners.contains(&w.owner) {
            continue;
        }
        let mut row = serde_json::to_value(w)?;
        let in_use = match w.state {
            State::Live => claim(store, w, held, &registry.archives, &cwds)?.err(),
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
    // An archive its workspace no longer points at (a job reused the lane, or a newer
    // archive replaced it) is listed under its own name, so it can be restored or purged.
    for (key, a) in &registry.archives {
        let current = registry
            .workspaces
            .get(&a.workspace)
            .is_some_and(|w| matches!(&w.state, State::Archived { archive } if archive == key));
        if current || (!owners.is_empty() && !owners.contains(&a.owner)) {
            continue;
        }
        rows.push(
            json!({"name": archive_ref(&a.workspace, key), "kind": "archive",
            "workspace": a.workspace, "path": a.path, "owner": a.owner, "state": "archived",
            "archive": key, "archive_bytes": a.bytes, "archived_at_ms": a.created_ms,
            "last_used_ms": a.created_ms, "pinned": false, "in_use": false}),
        );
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
                    removing: false,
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
///
/// `unattended` is GC: nobody asked for this lane, so if the archive leaves anything out
/// the archive is undone and the lane stays (`Ok(Err(reason))`). An operator's clean goes
/// ahead and the answer lists what was dropped.
pub fn archive_lane(
    store: &Store,
    w: &Workspace,
    policy: &Policy,
    unattended: bool,
) -> Result<std::result::Result<Value, String>> {
    let path = Path::new(&w.path);
    let size = disk_usage(path);
    let made = archive::create_capped(store, w, policy.untracked_cap)?;
    let (key, record) = (made.key, made.record);
    // What goes with the working copy and is in no archive: said, never silent. Asked
    // after the archive is made, so a file that appeared since GC last looked is seen.
    let dropped = archive::gaps(store, w, policy.untracked_cap, &policy.bulk);
    let undo = || {
        archive::release(&record);
        let _ = std::fs::remove_file(store.archive_file(&key));
    };
    let dropped = match dropped {
        Ok(dropped) if unattended && !dropped.is_empty() => {
            undo();
            return Ok(Err(leaves_out(&dropped, &w.name)));
        }
        Ok(dropped) => dropped,
        Err(e) => {
            undo();
            return Err(e);
        }
    };
    let recorded = store.update(|r| {
        r.archives.insert(key.clone(), record.clone());
        Ok(())
    });
    if let Err(e) = recorded {
        // Unrecorded, the file and the commits it keeps in the cache would never be freed.
        undo();
        return Err(e.context("record the archive"));
    }
    // From here the registry keeps the cache: a clean of it sees the archive.
    drop(made.cache_hold);
    // Archived before the working copy goes, so an interrupted removal is never taken
    // for a live lane: `removing` has the next GC run or restore finish it.
    store.update(|r| {
        if let Some(w) = r.workspaces.get_mut(&w.name) {
            w.state = State::Archived {
                archive: key.clone(),
            };
            w.removing = true;
            w.size_bytes = None;
        }
        Ok(())
    })?;
    remove_tree(path)?;
    store.update(|r| {
        if let Some(w) = r.workspaces.get_mut(&w.name) {
            w.removing = false;
        }
        Ok(())
    })?;
    Ok(Ok(
        json!({"name": w.name, "action": "archived", "archive": key, "dropped": dropped,
        "archive_bytes": record.bytes, "freed_bytes": size.saturating_sub(record.bytes)}),
    ))
}

/// Why GC spares a lane whose archive would leave `gaps` out.
pub(crate) fn leaves_out(gaps: &[String], name: &str) -> String {
    format!(
        "its archive would leave out {}{}: `fleetq clean {name}` archives it anyway and says what it drops",
        gaps.first().map_or("", String::as_str),
        match gaps.len() {
            0 | 1 => String::new(),
            n => format!(" and {} more", n - 1),
        }
    )
}

/// Finish the removal of every archived workspace whose eviction was interrupted.
pub(crate) fn finish_removals(store: &Store) -> Vec<String> {
    let mut errors = Vec::new();
    let Ok(registry) = store.load() else {
        return vec!["the registry could not be read".into()];
    };
    for w in registry.workspaces.values().filter(|w| w.removing) {
        // One workspace's trouble does not stop the others.
        let finished = (|| -> Result<()> {
            let Some(_lock) = store.take(&w.name)? else {
                return Ok(());
            };
            // Read again now it is held: a restore or a job may have finished it already.
            let fresh = store.load()?;
            let still = fresh
                .workspaces
                .get(&w.name)
                .is_some_and(|now| now.removing && matches!(now.state, State::Archived { .. }));
            if !still {
                return Ok(());
            }
            // The same checks as an eviction: a process may be working in what is left.
            if let Some(why) = used_by(w, &fresh.archives, &process_cwds()) {
                bail!("{why}");
            }
            remove_tree(Path::new(&w.path))?;
            store.update(|r| {
                if let Some(w) = r.workspaces.get_mut(&w.name) {
                    w.removing = false;
                }
                Ok(())
            })
        })();
        if let Err(e) = finished {
            errors.push(format!("finishing the eviction of {}: {e:#}", w.name));
        }
    }
    errors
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
    call: &Call,
    names: &[String],
    owners: &[String],
    older_than_ms: Option<u64>,
    purge: bool,
) -> Result<Value> {
    let now = wall_ms();
    // Only to choose the targets: each is read again once it is held.
    let registry = store.load()?;
    let mut not_found = Vec::new();
    let mut targets: Vec<String> = if names.is_empty() {
        registry
            .workspaces
            .values()
            .filter(|w| w.state == State::Live)
            .filter(|w| owners.is_empty() || owners.contains(&w.owner))
            .filter(|w| older_than_ms.is_none_or(|age| now.saturating_sub(w.last_used_ms) >= age))
            .map(|w| w.name.clone())
            .collect()
    } else {
        let known = |n: &String| match n.contains('@') {
            true => registry.archive_named(n).is_some(),
            false => registry.workspaces.contains_key(n),
        };
        let (found, missing) = names.iter().cloned().partition(known);
        not_found = missing;
        found
    };
    // Lanes first: a cache an archive then builds on is refused, not purged under it.
    targets.sort_by_key(|n| {
        registry
            .workspaces
            .get(n)
            .is_some_and(|w| w.kind.reproducible())
    });
    let (mut cleaned, mut refused, mut freed) = (Vec::new(), Vec::new(), 0u64);
    // The per-row figures are estimates: a file shared outside the workspace (a
    // hard link or an APFS clone of a package cache) is counted, though deleting
    // it frees nothing. The file system's own free space is the measure.
    let free_before = free_disk(store.root()).ok();
    for name in targets {
        let evicted = match name.contains('@') {
            true => purge_archive(store, &name, purge),
            false => evict(store, &call.held, &name, purge, &call.policy, true, None),
        };
        match evicted {
            Ok(Ok(done)) => {
                freed += done["freed_bytes"].as_u64().unwrap_or(0);
                cleaned.push(done);
            }
            Ok(Err(reason)) => refused.push(json!({"name": name, "reason": reason})),
            Err(e) => refused.push(json!({"name": name, "reason": format!("{e:#}")})),
        }
    }
    let measured = free_before
        .zip(free_disk(store.root()).ok())
        .map(|(before, after)| after.saturating_sub(before));
    // Archived bytes stay on disk until the archive is purged.
    let archived: u64 = cleaned
        .iter()
        .filter(|c| c["action"] == "archived")
        .filter_map(|c| c["archive_bytes"].as_u64())
        .sum();
    Ok(
        json!({"cleaned": cleaned, "refused": refused, "not_found": not_found,
        "freed_bytes": freed, "measured_freed_bytes": measured, "archived_bytes": archived}),
    )
}

/// Extra rules an eviction applies once the workspace is held: why it must stay, if it must.
pub(crate) type Rules<'a> = dyn Fn(&Registry, &Workspace) -> Option<String> + 'a;

/// Evict the workspace `name`, or say why not. Everything that decides is read after the
/// workspace is held: its record (a pin may have landed since the sweep began), the
/// host's archives and the processes' working directories. With `act` false nothing is
/// removed: the answer is what would happen, with the last measured size as the gain.
fn evict(
    store: &Store,
    held: &[String],
    name: &str,
    purge: bool,
    host: &Policy,
    act: bool,
    policy: Option<&Rules>,
) -> Result<std::result::Result<Value, String>> {
    if held.iter().any(|h| h == name) {
        return Ok(Err(InUse::Daemon.to_string()));
    }
    // A dry run takes no lock and creates no lock file: it only looks.
    let _lock = match act {
        true => match store.take(name)? {
            Some(lock) => Some(lock),
            None => return Ok(Err(InUse::Held.to_string())),
        },
        false if store.cleaning(name)? => return Ok(Err(InUse::Held.to_string())),
        false => None,
    };
    let registry = store.load()?;
    let Some(w) = registry.workspaces.get(name) else {
        return Ok(Err("no longer registered".into()));
    };
    if w.pinned {
        return Ok(Err("pinned".into()));
    }
    // GC's own rules, on the record as it is now that the workspace is held.
    if let Some(reason) = policy.and_then(|spares| spares(&registry, w)) {
        return Ok(Err(reason));
    }
    let path = Path::new(&w.path);
    let purged = |freed: u64| json!({"name": name, "action": "purged", "freed_bytes": freed});
    let mark_purged = || {
        store.update(|r| {
            if let Some(w) = r.workspaces.get_mut(name) {
                w.state = State::Purged {
                    purged_at_ms: wall_ms(),
                };
                w.size_bytes = None;
            }
            Ok(())
        })
    };
    match &w.state {
        State::Purged { .. } => Ok(Err("already purged".into())),
        State::Archived { .. } if !purge => Ok(Err("already archived".into())),
        State::Archived { .. } => {
            let freed = drop_archives(store, name)?;
            mark_purged()?;
            Ok(Ok(purged(freed)))
        }
        State::Live => {
            if let Some(why) = used_by(w, &registry.archives, &process_cwds()) {
                return Ok(Err(why.to_string()));
            }
            // A cache someone pushed to is not something to delete and make again.
            if w.kind == Kind::Cache && !purge {
                let foreign = match archive::foreign_refs(path) {
                    Ok(foreign) => foreign,
                    // Not known to be free of pushed work, so not something to delete.
                    Err(e) => {
                        return Ok(Err(format!(
                            "{e:#}, so it may hold work pushed to it; --purge deletes it"
                        )))
                    }
                };
                if let Some(first) = foreign.first() {
                    return Ok(Err(format!(
                        "it holds {} refs fleetq did not write ({first}): work was pushed to it; \
                         --purge deletes it",
                        foreign.len()
                    )));
                }
            }
            if !act {
                let action = match purge || w.kind.reproducible() {
                    true => "would purge",
                    false => "would archive",
                };
                return Ok(Ok(json!({"name": name, "action": action,
                    "freed_bytes": w.size_bytes.unwrap_or(0)})));
            }
            if w.kind.reproducible() {
                let size = disk_usage(path);
                remove_tree(path)?;
                store.update(|r| {
                    r.workspaces.remove(name);
                    Ok(())
                })?;
                return Ok(Ok(purged(size)));
            }
            if purge {
                // Everything of the name goes: the working copy and any earlier archives.
                let size = disk_usage(path);
                remove_tree(path)?;
                let archives = drop_archives(store, name)?;
                mark_purged()?;
                return Ok(Ok(purged(size + archives)));
            }
            archive_lane(store, w, host, policy.is_some())
        }
    }
}

/// Delete the archive `target` (`<workspace>@<stamp>`). An archive is only ever purged.
fn purge_archive(
    store: &Store,
    target: &str,
    purge: bool,
) -> Result<std::result::Result<Value, String>> {
    if !purge {
        return Ok(Err(
            "an archive: restore it, or delete it with --purge".into()
        ));
    }
    let workspace = target.split_once('@').map_or(target, |(w, _)| w);
    let Some(_lock) = store.take(workspace)? else {
        return Ok(Err(InUse::Held.to_string()));
    };
    let registry = store.load()?;
    let Some((key, record)) = registry
        .archive_named(target)
        .map(|(k, a)| (k.clone(), a.clone()))
    else {
        return Ok(Err("no longer registered".into()));
    };
    if registry.workspaces.get(workspace).is_some_and(|w| w.pinned) {
        return Ok(Err("pinned".into()));
    }
    drop_archive(store, &key, &record)?;
    Ok(Ok(
        json!({"name": target, "action": "purged", "freed_bytes": record.bytes}),
    ))
}

/// Delete one archive: its file, the commits it keeps in the cache, its record. A
/// workspace that was archived as it falls back to its newest other archive, or is purged.
fn drop_archive(store: &Store, key: &str, record: &Archive) -> Result<()> {
    archive::release(record);
    let _ = std::fs::remove_file(store.archive_file(key));
    store.update(|r| {
        r.archives.remove(key);
        let next = r.newest_archive(&record.workspace).map(|(k, _)| k.clone());
        if let Some(w) = r.workspaces.get_mut(&record.workspace) {
            if matches!(&w.state, State::Archived { archive } if archive == key) {
                w.state = match next {
                    Some(archive) => State::Archived { archive },
                    None => State::Purged {
                        purged_at_ms: wall_ms(),
                    },
                };
            }
        }
        Ok(())
    })
}

/// Delete every archive of `workspace`; the bytes that freed.
fn drop_archives(store: &Store, workspace: &str) -> Result<u64> {
    let mut freed = 0;
    for (key, a) in store.load()?.archives {
        if a.workspace == workspace {
            drop_archive(store, &key, &a)?;
            freed += a.bytes;
        }
    }
    Ok(freed)
}

/// Rebuild the working copy of `target`: a workspace (its newest archive) or one archive
/// (`<workspace>@<stamp>`).
fn restore(
    store: &Store,
    target: &str,
    setup: bool,
    env: &BTreeMap<String, String>,
) -> Result<Value> {
    let name = target.split_once('@').map_or(target, |(w, _)| w);
    let Some(_lock) = store.take(name)? else {
        bail!("{name}: {}", InUse::Held);
    };
    let registry = store.load()?;
    let Some((key, record)) = registry
        .archive_named(target)
        .map(|(k, a)| (k.clone(), a.clone()))
    else {
        return Ok(json!({"not_found": target}));
    };
    let dest = PathBuf::from(&record.path);
    if registry.workspaces.get(name).is_some_and(|w| w.removing) {
        // What an interrupted eviction left is in the archive: clear it first.
        remove_tree(&dest)?;
    }
    let restored = archive::restore(&store.archive_file(&key), &dest, setup, env)?;
    let now = wall_ms();
    store.update(|r| {
        r.archives.remove(&key);
        match r.workspaces.get_mut(name) {
            Some(w) => {
                w.state = State::Live;
                w.removing = false;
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
                        removing: false,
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
        "archive": key, "files": restored.files, "setup": restored.setup}),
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
            relay: false,
            pause_budget_ms: None,
            rerun: 0,
            keepalive: false,
        }
    }
    fn call(root: &Path, op: Op) -> Value {
        run(
            root,
            &Call {
                op,
                held: Vec::new(),
                env: Default::default(),
                policy: Default::default(),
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
        // The hold of a rerun is named after its own directory.
        std::fs::create_dir_all(root.join("jobs/j1.rerun-1")).unwrap();
        let rerun = begin(&root.join("jobs/j1.rerun-1"), &spec)
            .unwrap()
            .unwrap();
        let listed = call(&root, Op::List { owners: vec![] });
        assert_eq!(row(&listed, "job/j1.rerun-1")["in_use"], true);
        assert_eq!(row(&listed, "job/j1")["in_use"], false);
        rerun.end().unwrap();
        // A scan of the host finds that directory under the same name.
        let before = listed["workspaces"].as_array().map(Vec::len);
        call(&root, Op::Scan {});
        let scanned = call(&root, Op::List { owners: vec![] });
        assert_eq!(scanned["workspaces"].as_array().map(Vec::len), before);
        assert_eq!(row(&scanned, "job/j1.rerun-1")["kind"], "job");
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
                    policy: Default::default(),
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
                policy: Default::default(),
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

    /// Run a clean of `name` that reads its targets, then meets `change` before it can
    /// take the workspace: what a pin or a `cd` landing in the middle of a sweep looks like.
    fn clean_interrupted_by(root: &Path, name: &str, change: impl FnOnce()) -> Value {
        let registry = flock(&root.join(REGISTRY_LOCK), libc::LOCK_EX)
            .unwrap()
            .unwrap();
        let (root, name) = (root.to_path_buf(), name.to_string());
        let sweep = std::thread::spawn(move || {
            call(
                &root,
                Op::Clean {
                    names: vec![name],
                    owners: vec![],
                    older_than_ms: None,
                    purge: true,
                },
            )
        });
        // The sweep has read the registry and waits for the lock held here.
        std::thread::sleep(Duration::from_millis(400));
        change();
        drop(registry);
        sweep.join().unwrap()
    }

    #[test]
    fn a_pin_that_lands_during_a_sweep_is_honoured() {
        let (_tmp, root, spec) = host();
        begin(&root.join("jobs/j1"), &spec)
            .unwrap()
            .unwrap()
            .end()
            .unwrap();
        let store = Store::new(&root).unwrap();
        let swept = clean_interrupted_by(&root, "cache/abc", || {
            let mut registry = store.load().unwrap();
            registry.workspaces.get_mut("cache/abc").unwrap().pinned = true;
            crate::native::atomic_json(&root.join(REGISTRY), &registry).unwrap();
        });
        assert_eq!(swept["refused"][0]["reason"], "pinned", "{swept}");
        assert!(root.join("repos/abc.git").exists());
        // Once a clean holds the workspace it has read the pin: a pin then says so.
        let cleaning = store.take("cache/abc").unwrap().unwrap();
        let late = run(
            &root,
            &Call {
                op: Op::Pin {
                    name: "cache/abc".into(),
                    pinned: false,
                },
                held: vec![],
                env: Default::default(),
                policy: Default::default(),
            },
        );
        assert!(format!("{:#}", late.unwrap_err()).contains("being cleaned"));
        drop(cleaning);
    }

    #[test]
    fn a_process_that_enters_a_lane_during_a_sweep_keeps_it() {
        let (tmp, root, spec) = host();
        begin(&root.join("jobs/j1"), &spec)
            .unwrap()
            .unwrap()
            .end()
            .unwrap();
        let lane = tmp.path().join("home/lanes/l1");
        let mut sleeper = None;
        let swept = clean_interrupted_by(&root, "demo/l1", || {
            sleeper = Some(
                std::process::Command::new("sleep")
                    .arg("30")
                    .current_dir(&lane)
                    .spawn()
                    .unwrap(),
            );
            // Give the child time to be in its directory.
            std::thread::sleep(Duration::from_millis(200));
        });
        let mut sleeper = sleeper.unwrap();
        sleeper.kill().unwrap();
        sleeper.wait().unwrap();
        assert!(
            swept["refused"][0]["reason"]
                .as_str()
                .unwrap()
                .contains("working directory inside"),
            "{swept}"
        );
        assert!(lane.join("data").exists());
    }

    #[test]
    fn a_job_whose_workspace_stays_held_reports_it_as_busy() {
        let (_tmp, root, spec) = host();
        let store = Store::new(&root).unwrap();
        let cleaning = store.take("demo/l1").unwrap().unwrap();
        let refused = begin_within(&root.join("jobs/j1"), &spec, Duration::from_millis(200));
        assert!(is_busy(&refused.err().unwrap()));
        drop(cleaning);
        assert!(begin(&root.join("jobs/j1"), &spec).unwrap().is_some());
    }

    #[test]
    fn a_failed_registry_write_leaves_no_temporary_file() {
        let dir = tempfile::tempdir().unwrap();
        // The target is a directory, so the rename fails after the file was written.
        let target = dir.path().join("workspaces.json");
        std::fs::create_dir(&target).unwrap();
        std::fs::write(target.join("x"), "").unwrap();
        assert!(crate::native::atomic_json(&target, &Registry::default()).is_err());
        let left: Vec<_> = std::fs::read_dir(dir.path())
            .unwrap()
            .map(|e| e.unwrap().file_name())
            .collect();
        assert_eq!(left, ["workspaces.json"]);
    }

    #[test]
    fn a_job_finishes_an_interrupted_eviction_before_it_uses_the_lane() {
        let (tmp, root, spec) = host();
        begin(&root.join("jobs/j1"), &spec)
            .unwrap()
            .unwrap()
            .end()
            .unwrap();
        let lane = tmp.path().join("home/lanes/l1");
        // The lane was archived and its removal stopped part way: `data` is what is left.
        Store::new(&root)
            .unwrap()
            .update(|r| {
                let w = r.workspaces.get_mut("demo/l1").unwrap();
                w.state = State::Archived {
                    archive: "demo/l1-x.tar.zst".into(),
                };
                w.removing = true;
                Ok(())
            })
            .unwrap();
        begin(&root.join("jobs/j1"), &spec)
            .unwrap()
            .unwrap()
            .end()
            .unwrap();
        assert!(
            !lane.join("data").exists(),
            "the job would start in a half-removed lane"
        );
        let now = Store::new(&root).unwrap().load().unwrap().workspaces["demo/l1"].clone();
        assert!(now.state == State::Live && !now.removing);
    }

    #[test]
    fn a_job_only_clears_its_own_unused_lane_after_an_interrupted_eviction() {
        let (tmp, root, spec) = host();
        begin(&root.join("jobs/j1"), &spec)
            .unwrap()
            .unwrap()
            .end()
            .unwrap();
        let lane = tmp.path().join("home/lanes/l1");
        let elsewhere = tmp.path().join("home/projects/mine");
        std::fs::create_dir_all(&elsewhere).unwrap();
        std::fs::write(elsewhere.join("work"), "").unwrap();
        let store = Store::new(&root).unwrap();
        let half_evicted = |path: &Path| {
            store
                .update(|r| {
                    let w = r.workspaces.get_mut("demo/l1").unwrap();
                    w.path = path.to_string_lossy().into_owned();
                    w.state = State::Archived {
                        archive: "demo/l1-x.tar.zst".into(),
                    };
                    w.removing = true;
                    Ok(())
                })
                .unwrap()
        };
        let short = Duration::from_millis(200);
        // The record names another directory (an adopted lane outside the lane root):
        // the job's lane path is not what was being removed.
        half_evicted(&elsewhere);
        let other_path = begin_within(&root.join("jobs/j1"), &spec, short);
        // The record names the job's lane, but something is using what is left of it.
        half_evicted(&lane);
        std::fs::write(lane.join(".fleetq-lock"), "").unwrap();
        let in_use = begin_within(&root.join("jobs/j1"), &spec, short);
        assert!(
            is_busy(&other_path.err().unwrap()),
            "the job must go back to the queue"
        );
        assert!(
            is_busy(&in_use.err().unwrap()),
            "the job must go back to the queue"
        );
        assert!(elsewhere.join("work").exists() && lane.join("data").exists());
    }

    #[test]
    fn a_job_leaves_a_kind_it_does_not_know_as_it_is() {
        let (_tmp, root, spec) = host();
        begin(&root.join("jobs/j1"), &spec)
            .unwrap()
            .unwrap()
            .end()
            .unwrap();
        // A newer fleetq recorded this lane as a kind this one has no name for.
        let file = root.join(REGISTRY);
        let text = std::fs::read_to_string(&file)
            .unwrap()
            .replace("\"kind\":\"lane\"", "\"kind\":\"snapshot\"");
        std::fs::write(&file, text).unwrap();
        begin(&root.join("jobs/j1"), &spec)
            .unwrap()
            .unwrap()
            .end()
            .unwrap();
        let store = Store::new(&root).unwrap();
        assert_eq!(
            store.load().unwrap().workspaces["demo/l1"].kind,
            Kind::Unknown("snapshot")
        );
        assert!(std::fs::read_to_string(&file)
            .unwrap()
            .contains("\"kind\":\"snapshot\""));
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
