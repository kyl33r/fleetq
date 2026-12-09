//! Disk policy on a host: GC to the high-water mark, the archive budget, the NEEDS-DISK
//! notice, the archive listing, and adoption of lanes fleetq did not make.
//!
//! GC evicts through the same path as `fleetq clean`, so every guard holds: a workspace is
//! locked, then read again, and anything pinned, in use or built on by an archive stays.
//! Lanes are archived, never deleted; repo caches and job directories are purged.

use super::*;

/// Where the notice lives under the host's home: one per host.
const NOTICE: &str = "fleetq/NEEDS-DISK";
/// Workspaces named in the notice, largest first.
const NOTICE_TOP: usize = 10;

/// What GC needs from the machine. Tests supply their own.
pub struct Host {
    /// Free bytes on the file system the workspaces are on.
    pub free: Box<dyn Fn() -> Result<u64>>,
    pub notice: PathBuf,
}
impl Host {
    pub fn real(store: &Store) -> Result<Self> {
        let root = store.root().to_path_buf();
        let home = std::env::var_os("HOME").context("no HOME for the NEEDS-DISK notice")?;
        Ok(Self {
            free: Box::new(move || free_disk(&root)),
            notice: PathBuf::from(home).join(NOTICE),
        })
    }
}

fn size(bytes: u64) -> String {
    match bytes {
        b if b >= 1 << 30 => format!("{:.1} GiB", b as f64 / (1u64 << 30) as f64),
        b => format!("{:.1} MiB", b as f64 / (1u64 << 20) as f64),
    }
}
fn age(ms: u64) -> String {
    match ms / 1000 {
        s if s >= 86_400 => format!("{}d", s / 86_400),
        s if s >= 3600 => format!("{}h", s / 3600),
        s if s >= 60 => format!("{}m", s / 60),
        s => format!("{s}s"),
    }
}

/// Eviction order: what can be made again first, then lanes nobody claims, then owned lanes.
fn rank(w: &Workspace) -> u8 {
    match w.kind {
        Kind::Cache => 0,
        Kind::Job => 1,
        Kind::Adopted => 2,
        Kind::Lane if w.owner == UNKNOWN_OWNER => 2,
        Kind::Lane => 3,
    }
}

pub fn run(store: &Store, call: &Call, dry_run: bool, host: &Host) -> Result<Value> {
    let policy = &call.policy;
    let now = wall_ms();
    let before = (host.free)()?;
    let mut free = before;
    // After an eviction: the real figure, or in a dry run the last measured size as the gain.
    let after = |free: u64, done: &Value| -> Result<u64> {
        match dry_run {
            true => Ok(free + done["freed_bytes"].as_u64().unwrap_or(0)),
            false => (host.free)(),
        }
    };
    let (mut evicted, mut spared) = (Vec::new(), Vec::new());
    if free < policy.high_water {
        let registry = store.load()?;
        // A cache a live lane was cloned from stays until the lane is archived: purged
        // first, it would make that archive carry the whole history.
        let bases: Vec<PathBuf> = registry
            .workspaces
            .values()
            .filter(|w| w.state == State::Live && !w.kind.reproducible())
            .filter_map(|w| archive::cache_of(store, Path::new(&w.path)))
            .collect();
        let mut candidates: Vec<&Workspace> = registry
            .workspaces
            .values()
            .filter(|w| w.state == State::Live)
            .collect();
        candidates.sort_by_key(|w| (rank(w), w.last_used_ms, w.name.clone()));
        for w in candidates {
            if free >= policy.high_water {
                break;
            }
            let idle = now.saturating_sub(w.last_used_ms);
            let reason = if idle < policy.min_age_ms {
                Some(format!(
                    "used {} ago, inside min_age {}",
                    age(idle),
                    age(policy.min_age_ms)
                ))
            } else if w.kind == Kind::Cache
                && std::fs::canonicalize(&w.path).is_ok_and(|p| bases.contains(&p))
            {
                Some("a lane on this host was cloned from it".to_string())
            } else {
                match evict(
                    store,
                    &call.held,
                    &w.name,
                    false,
                    policy.untracked_cap,
                    !dry_run,
                ) {
                    Ok(Ok(done)) => {
                        free = after(free, &done)?;
                        evicted.push(done);
                        None
                    }
                    Ok(Err(reason)) => Some(reason),
                    Err(e) => Some(format!("{e:#}")),
                }
            };
            if let Some(reason) = reason {
                spared.push(json!({"name": w.name, "reason": reason}));
            }
        }
    }

    // The archives: past their age, or over the budget, the oldest go first.
    let registry = store.load()?;
    let mut archives: Vec<(&String, &Archive)> = registry.archives.iter().collect();
    archives.sort_by_key(|(key, a)| (a.created_ms, key.as_str()));
    let mut total: u64 = archives.iter().map(|(_, a)| a.bytes).sum();
    let mut purged = Vec::new();
    for (key, a) in archives {
        let old = now.saturating_sub(a.created_ms) > policy.archive_max_age_ms;
        if !old && total <= policy.archive_budget {
            continue;
        }
        let why = match old {
            true => format!("older than {}", age(policy.archive_max_age_ms)),
            false => format!("archives over the {} budget", size(policy.archive_budget)),
        };
        let name = archive_ref(&a.workspace, key);
        if registry
            .workspaces
            .get(&a.workspace)
            .is_some_and(|w| w.pinned)
        {
            spared.push(json!({"name": name, "reason": "pinned"}));
            continue;
        }
        if !dry_run {
            let Some(_lock) = store.take(&a.workspace)? else {
                spared.push(json!({"name": name, "reason": InUse::Held.to_string()}));
                continue;
            };
            drop_archive(store, key, a)?;
        }
        total -= a.bytes;
        let done = json!({"name": name, "freed_bytes": a.bytes, "reason": why,
            "action": if dry_run { "would purge" } else { "purged" }});
        free = after(free, &done)?;
        purged.push(done);
    }

    let short = policy.floor.is_some_and(|floor| free < floor);
    let text = notice_text(
        policy,
        store,
        free,
        &store.load()?,
        &evicted,
        &purged,
        &spared,
        now,
    );
    let notice = match (dry_run, short) {
        (true, true) => "would write",
        (true, false) => "none",
        (false, true) => write_notice(&host.notice, store, &text)?,
        (false, false) => clear_notice(&host.notice, store)?,
    };
    Ok(
        json!({"host": policy.host, "dry_run": dry_run, "free_bytes_before": before,
        "free_bytes": free, "high_water_bytes": policy.high_water, "floor_bytes": policy.floor,
        "evicted": evicted, "archives_purged": purged, "spared": spared, "notice": notice,
        "notice_path": host.notice}),
    )
}

/// The line of a notice that says which host root wrote it.
fn root_line(store: &Store) -> String {
    format!("- root: {}", store.root().display())
}
/// Whether the notice at `path` is another root's: a second fleetq on the machine (a test
/// daemon, say) must not overwrite or remove the real one.
fn foreign(path: &Path, store: &Store) -> bool {
    std::fs::read_to_string(path)
        .is_ok_and(|text| !text.lines().any(|line| line == root_line(store)))
}
fn write_notice(path: &Path, store: &Store, text: &str) -> Result<&'static str> {
    if foreign(path, store) {
        return Ok("kept: another fleetq root wrote it");
    }
    let dir = path.parent().context("notice directory")?;
    std::fs::create_dir_all(dir)?;
    let temp = dir.join(format!(".NEEDS-DISK.{}", uuid::Uuid::new_v4()));
    let written = std::fs::write(&temp, text).and_then(|()| std::fs::rename(&temp, path));
    if written.is_err() {
        let _ = std::fs::remove_file(&temp);
    }
    written.with_context(|| format!("write {}", path.display()))?;
    Ok("written")
}
fn clear_notice(path: &Path, store: &Store) -> Result<&'static str> {
    if !path.exists() {
        return Ok("none");
    }
    if foreign(path, store) {
        return Ok("kept: another fleetq root wrote it");
    }
    std::fs::remove_file(path).with_context(|| format!("remove {}", path.display()))?;
    Ok("removed")
}

/// The NEEDS-DISK notice. board-gen reads it: the first line is the summary, and the
/// headings and the `- key: value` lines keep their names.
#[allow(clippy::too_many_arguments)]
fn notice_text(
    policy: &Policy,
    store: &Store,
    free: u64,
    registry: &Registry,
    evicted: &[Value],
    purged: &[Value],
    spared: &[Value],
    now: u64,
) -> String {
    let floor = policy.floor.unwrap_or(0);
    let at = humantime::format_rfc3339_seconds(
        std::time::UNIX_EPOCH + std::time::Duration::from_secs(now / 1000),
    );
    let mut out = format!(
        "fleetq: {host} needs disk: {free} free, below the {floor} floor; {short} more needed\n\n\
         # fleetq NEEDS-DISK: {host}\n\n\
         - host: {host}\n{root}\n- written: {at}\n- free: {free}\n\
         - floor (min_free_disk): {floor}\n- high water (disk_high_water): {high}\n\
         - needed to reach the floor: {short}\n- needed to reach the high water: {more}\n\n\
         Jobs are held on this host until free disk is back above the floor. fleetq removes\n\
         this file when it is.\n",
        host = policy.host,
        root = root_line(store),
        free = size(free),
        floor = size(floor),
        high = size(policy.high_water),
        short = size(floor.saturating_sub(free)),
        more = size(policy.high_water.saturating_sub(free)),
    );
    out.push_str("\n## Top users\n\n| workspace | kind | owner | size | idle | state |\n|---|---|---|---|---|---|\n");
    let mut live: Vec<&Workspace> = registry
        .workspaces
        .values()
        .filter(|w| w.state == State::Live)
        .collect();
    live.sort_by_key(|w| (std::cmp::Reverse(w.size_bytes.unwrap_or(0)), w.name.clone()));
    for w in live.iter().take(NOTICE_TOP) {
        out.push_str(&format!(
            "| {} | {} | {} | {} | {} | {} |\n",
            w.name,
            serde_json::to_value(w.kind)
                .ok()
                .and_then(|k| k.as_str().map(String::from))
                .unwrap_or_default(),
            w.owner,
            w.size_bytes.map_or("not measured".into(), size),
            age(now.saturating_sub(w.last_used_ms)),
            if w.pinned { "live, pinned" } else { "live" },
        ));
    }
    let archived: u64 = registry.archives.values().map(|a| a.bytes).sum();
    out.push_str(&format!(
        "\n{} archives take {} (budget {}).\n",
        registry.archives.len(),
        size(archived),
        size(policy.archive_budget)
    ));
    let list =
        |out: &mut String, rows: &[Value], line: &dyn Fn(&Value) -> String| match rows.is_empty() {
            true => out.push_str("- nothing\n"),
            false => rows.iter().for_each(|r| out.push_str(&line(r))),
        };
    let text = |v: &Value| v.as_str().unwrap_or("?").to_string();
    out.push_str("\n## What GC did\n\n");
    let done: Vec<Value> = evicted.iter().chain(purged).cloned().collect();
    list(&mut out, &done, &|r| {
        format!(
            "- {} {}: {} freed\n",
            text(&r["action"]),
            text(&r["name"]),
            size(r["freed_bytes"].as_u64().unwrap_or(0))
        )
    });
    out.push_str("\n## What GC could not evict\n\n");
    list(&mut out, spared, &|r| {
        format!("- {}: {}\n", text(&r["name"]), text(&r["reason"]))
    });
    out.push_str(
        "\n## What it needs\n\n\
         - `fleetq workspaces --host <host>` shows every workspace; `fleetq clean <name>` archives one.\n\
         - `fleetq unpin <name>` lets GC take a pinned workspace; a lower `min_age` lets it take recent ones.\n\
         - Disk used outside fleetq's workspaces is not fleetq's to free.\n",
    );
    out
}

/// Every archive on the host, oldest first.
pub fn archives(store: &Store, owners: &[String]) -> Result<Value> {
    let registry = store.load()?;
    let mut rows: Vec<(&String, &Archive)> = registry
        .archives
        .iter()
        .filter(|(_, a)| owners.is_empty() || owners.contains(&a.owner))
        .collect();
    rows.sort_by_key(|(key, a)| (a.created_ms, key.as_str()));
    let rows: Vec<Value> = rows
        .into_iter()
        .map(|(key, a)| {
            let workspace = registry.workspaces.get(&a.workspace);
            json!({"name": archive_ref(&a.workspace, key), "workspace": a.workspace,
            "archive": key, "owner": a.owner, "bytes": a.bytes, "created_ms": a.created_ms,
            "path": a.path, "pinned": workspace.is_some_and(|w| w.pinned),
            // The archive its workspace would restore from by plain name.
            "current": workspace.is_some_and(
                |w| matches!(&w.state, State::Archived { archive } if archive == key)
            )})
        })
        .collect();
    Ok(json!({"root": store.root(), "archives": rows}))
}

fn modified(path: &Path) -> Option<u64> {
    let at = std::fs::symlink_metadata(path).ok()?.modified().ok()?;
    Some(at.duration_since(std::time::UNIX_EPOCH).ok()?.as_millis() as u64)
}

/// Register the lane directories directly under `dir` that the registry lacks. Only the
/// entries of `dir` and each one's `.git/HEAD` and `.git/index` are looked at; a symlink
/// is never followed. A lane something is using is registered pinned.
#[allow(clippy::too_many_arguments)]
pub fn adopt(
    store: &Store,
    held: &[String],
    home: &Path,
    dir: &str,
    repo: &str,
    setup: &[String],
    results: &[String],
    dry_run: bool,
) -> Result<Value> {
    let asked = match dir.strip_prefix("~/") {
        Some(rest) => home.join(rest),
        None => home.join(dir),
    };
    let Ok(base) = std::fs::canonicalize(&asked) else {
        return Ok(json!({"not_found": dir}));
    };
    if !base.is_dir() {
        return Ok(json!({"not_found": dir}));
    }
    let registry = store.load()?;
    let known: Vec<PathBuf> = registry
        .workspaces
        .values()
        .filter_map(|w| std::fs::canonicalize(&w.path).ok())
        .collect();
    let cwds = process_cwds();
    let mut entries: Vec<PathBuf> = std::fs::read_dir(&base)?
        .flatten()
        .map(|e| e.path())
        .collect();
    entries.sort();
    let (mut adopted, mut kept, mut skipped) = (Vec::new(), Vec::new(), Vec::new());
    let mut new = Vec::new();
    for path in entries {
        let file = path
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_default();
        let is_dir = std::fs::symlink_metadata(&path).is_ok_and(|m| m.is_dir());
        if !is_dir {
            skipped.push(
                json!({"path": path, "reason": "not a directory (a symlink is not followed)"}),
            );
            continue;
        }
        if std::fs::symlink_metadata(path.join(".git")).is_err() {
            skipped.push(json!({"path": path, "reason": "not a git checkout"}));
            continue;
        }
        let name = lane_name(repo, &file);
        if known.contains(&path) || registry.workspaces.contains_key(&name) {
            kept.push(json!({"name": name, "path": path, "reason": "already registered"}));
            continue;
        }
        let last_used_ms = [
            path.clone(),
            path.join(".git/HEAD"),
            path.join(".git/index"),
        ]
        .iter()
        .filter_map(|p| modified(p))
        .max()
        .unwrap_or_else(wall_ms);
        let busy = if held.contains(&name) {
            Some(InUse::Daemon.to_string())
        } else if store.hold_exclusive(&name)?.is_none() {
            Some(InUse::Held.to_string())
        } else {
            cwds.iter()
                .find(|(_, cwd)| cwd.starts_with(&path))
                .map(|(pid, _)| InUse::Cwd(*pid).to_string())
        };
        adopted.push(
            json!({"name": name, "path": path, "last_used_ms": last_used_ms,
            "pinned": busy.is_some(), "pinned_because": busy}),
        );
        new.push(Workspace {
            name,
            kind: Kind::Adopted,
            path: path.to_string_lossy().into_owned(),
            repo: None,
            owner: UNKNOWN_OWNER.into(),
            size_bytes: None,
            measured_at_ms: None,
            last_used_ms,
            pinned: busy.is_some(),
            state: State::Live,
            setup: setup.to_vec(),
            results: results.to_vec(),
        });
    }
    if !dry_run {
        store.update(|r| {
            for w in new {
                r.workspaces.entry(w.name.clone()).or_insert(w);
            }
            Ok(())
        })?;
    }
    Ok(
        json!({"dir": base, "dry_run": dry_run, "adopted": adopted, "kept": kept, "skipped": skipped}),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::{
        atomic::{AtomicU64, Ordering},
        Arc,
    };

    const DAY: u64 = 24 * 3_600_000;
    const MIB: u64 = 1 << 20;

    fn sh(dir: &Path, script: &str) {
        let out = std::process::Command::new("/bin/sh")
            .arg("-ec")
            .arg(script)
            .current_dir(dir)
            .env("GIT_AUTHOR_NAME", "t")
            .env("GIT_AUTHOR_EMAIL", "t@t")
            .env("GIT_COMMITTER_NAME", "t")
            .env("GIT_COMMITTER_EMAIL", "t@t")
            .output()
            .unwrap();
        assert!(
            out.status.success(),
            "{script}: {}",
            String::from_utf8_lossy(&out.stderr)
        );
    }

    struct Fixture {
        _tmp: tempfile::TempDir,
        top: PathBuf,
        store: Store,
        /// What the host reports as free disk.
        free: Arc<AtomicU64>,
        host: Host,
    }
    impl Fixture {
        /// A host root whose free disk is whatever `free` says.
        fn new() -> Self {
            let tmp = tempfile::tempdir().unwrap();
            let top = std::fs::canonicalize(tmp.path()).unwrap();
            let store = Store::new(&top.join("root")).unwrap();
            let free = Arc::new(AtomicU64::new(u64::MAX));
            let reported = free.clone();
            let host = Host {
                free: Box::new(move || Ok(reported.load(Ordering::SeqCst))),
                notice: top.join("home/fleetq/NEEDS-DISK"),
            };
            Self {
                _tmp: tmp,
                top,
                store,
                free,
                host,
            }
        }
        /// Free disk is `capacity` less what the fixture's directories take, so an
        /// eviction really raises it.
        fn measured(&mut self, capacity: u64) {
            let top = self.top.clone();
            self.host.free = Box::new(move || Ok(capacity.saturating_sub(disk_usage(&top))));
        }
        /// Register a workspace last used `idle_days` ago: a 2 MiB directory, and for a
        /// lane a git checkout whose bulk is ignored.
        fn add(&self, name: &str, kind: Kind, owner: &str, idle_days: u64) -> PathBuf {
            let leaf = name.rsplit('/').next().unwrap();
            let path = match kind {
                Kind::Cache => self.store.root().join(format!("repos/{leaf}.git")),
                Kind::Job => self.store.root().join(format!("jobs/{leaf}")),
                _ => self.top.join(format!("lanes/{leaf}")),
            };
            std::fs::create_dir_all(&path).unwrap();
            if !kind.reproducible() {
                sh(
                    &path,
                    "git init -q -b main . && echo bulk/ > .gitignore && git add -A && git commit -qm base && mkdir bulk",
                );
                std::fs::write(path.join("bulk/data"), vec![7u8; 2 * MIB as usize]).unwrap();
            } else {
                std::fs::write(path.join("data"), vec![7u8; 2 * MIB as usize]).unwrap();
            }
            let w = Workspace {
                name: name.into(),
                kind,
                path: path.to_string_lossy().into_owned(),
                repo: None,
                owner: owner.into(),
                size_bytes: Some(2 * MIB),
                measured_at_ms: Some(wall_ms()),
                last_used_ms: wall_ms() - idle_days * DAY,
                pinned: false,
                state: State::Live,
                setup: Vec::new(),
                results: Vec::new(),
            };
            self.store
                .update(|r| {
                    r.workspaces.insert(w.name.clone(), w.clone());
                    Ok(())
                })
                .unwrap();
            path
        }
        fn gc(&self, policy: &Policy, held: &[&str], dry_run: bool) -> Value {
            let call = Call {
                op: Op::Gc {
                    dry_run,
                    scheduled: false,
                },
                held: held.iter().map(|h| h.to_string()).collect(),
                env: Default::default(),
                policy: policy.clone(),
            };
            run(&self.store, &call, dry_run, &self.host).unwrap()
        }
    }
    fn policy() -> Policy {
        Policy {
            host: "mini".into(),
            ..Default::default()
        }
    }
    fn names(rows: &Value) -> Vec<String> {
        rows.as_array()
            .unwrap()
            .iter()
            .map(|r| r["name"].as_str().unwrap().to_string())
            .collect()
    }
    fn reason(run: &Value, name: &str) -> String {
        run["spared"]
            .as_array()
            .unwrap()
            .iter()
            .find(|r| r["name"] == name)
            .unwrap_or_else(|| panic!("{name} not spared in {run}"))["reason"]
            .as_str()
            .unwrap()
            .to_string()
    }

    #[test]
    fn gc_never_touches_what_is_in_use_pinned_or_recent() {
        let f = Fixture::new();
        f.free.store(0, Ordering::SeqCst);
        let pinned = f.add("cache/pinned", Kind::Cache, "pane=a", 10);
        let serving = f.add("job/serving", Kind::Job, "pane=a", 10);
        let recent = f.add("demo/recent", Kind::Lane, "pane=a", 1);
        let locked = f.add("demo/locked", Kind::Lane, "pane=a", 10);
        let entered = f.add("demo/entered", Kind::Adopted, UNKNOWN_OWNER, 10);
        f.store
            .update(|r| {
                r.workspaces.get_mut("cache/pinned").unwrap().pinned = true;
                Ok(())
            })
            .unwrap();
        std::fs::write(locked.join(".fleetq-lock"), "").unwrap();
        let mut sleeper = std::process::Command::new("sleep")
            .arg("30")
            .current_dir(&entered)
            .spawn()
            .unwrap();
        std::thread::sleep(std::time::Duration::from_millis(200));
        let run = f.gc(&policy(), &["job/serving"], false);
        sleeper.kill().unwrap();
        sleeper.wait().unwrap();
        assert_eq!(run["evicted"], json!([]), "{run}");
        for path in [&pinned, &serving, &recent, &locked, &entered] {
            assert!(path.exists(), "{} was evicted", path.display());
        }
        assert_eq!(reason(&run, "cache/pinned"), "pinned");
        assert_eq!(
            reason(&run, "job/serving"),
            "in use: a job the daemon keeps uses it"
        );
        assert_eq!(
            reason(&run, "demo/recent"),
            "used 1d ago, inside min_age 3d"
        );
        assert_eq!(
            reason(&run, "demo/locked"),
            "in use: lock file .fleetq-lock"
        );
        assert!(reason(&run, "demo/entered").contains("working directory inside"));
    }

    #[test]
    fn gc_evicts_caches_then_job_dirs_then_unowned_lanes_oldest_first_and_stops_at_the_mark() {
        let mut f = Fixture::new();
        // Registered newest first, so the order is not the order of arrival.
        let owned = f.add("demo/owned", Kind::Lane, "pane=a", 30);
        let legacy = f.add("demo/legacy", Kind::Adopted, UNKNOWN_OWNER, 10);
        let job = f.add("job/left", Kind::Job, "pane=a", 40);
        let newer = f.add("cache/newer", Kind::Cache, "pane=a", 5);
        let older = f.add("cache/older", Kind::Cache, "pane=a", 9);
        // 5 MiB short of the mark: three 2 MiB evictions bring it back.
        let mut p = policy();
        p.high_water = 100 * MIB;
        f.measured(disk_usage(&f.top) + p.high_water - 5 * MIB);
        let run = f.gc(&p, &[], false);
        assert_eq!(
            names(&run["evicted"]),
            ["cache/older", "cache/newer", "job/left"],
            "{run}"
        );
        assert!(!older.exists() && !newer.exists() && !job.exists());
        assert!(legacy.exists() && owned.exists(), "GC went past the mark");
        assert!(run["free_bytes"].as_u64().unwrap() >= p.high_water);
        // Short again: the lane nobody owns goes before the owned one, and is archived.
        p.high_water += 2 * MIB;
        let run = f.gc(&p, &[], false);
        assert_eq!(names(&run["evicted"]), ["demo/legacy"], "{run}");
        assert_eq!(run["evicted"][0]["action"], "archived");
        assert!(!legacy.exists() && owned.exists());
        let registry = f.store.load().unwrap();
        assert!(matches!(
            registry.workspaces["demo/legacy"].state,
            State::Archived { .. }
        ));
        assert_eq!(registry.archives.len(), 1);
    }

    #[test]
    fn a_dry_run_reports_what_gc_would_do_and_changes_nothing() {
        let f = Fixture::new();
        let cache = f.add("cache/old", Kind::Cache, "pane=a", 9);
        let lane = f.add("demo/idle", Kind::Lane, "pane=a", 9);
        let mut p = policy();
        p.high_water = 100 * MIB;
        p.floor = Some(50 * MIB);
        f.free.store(MIB, Ordering::SeqCst);
        let before = std::fs::read(f.store.root().join(REGISTRY)).unwrap();
        let run = f.gc(&p, &[], true);
        assert_eq!(names(&run["evicted"]), ["cache/old", "demo/idle"], "{run}");
        assert_eq!(run["evicted"][0]["action"], "would purge");
        assert_eq!(run["evicted"][1]["action"], "would archive");
        // The last measured sizes stand in for what an eviction would free.
        assert_eq!(run["free_bytes"], 5 * MIB);
        assert_eq!(run["notice"], "would write");
        assert!(cache.exists() && lane.exists() && !f.host.notice.exists());
        assert_eq!(
            std::fs::read(f.store.root().join(REGISTRY)).unwrap(),
            before
        );
    }

    #[test]
    fn the_notice_is_written_only_below_the_floor_and_removed_once_above() {
        let f = Fixture::new();
        f.add("demo/kept", Kind::Lane, "pane=a", 9);
        f.store
            .update(|r| {
                r.workspaces.get_mut("demo/kept").unwrap().pinned = true;
                Ok(())
            })
            .unwrap();
        let mut p = policy();
        p.high_water = 100 * MIB;
        p.floor = Some(10 * MIB);
        // Below the high water with nothing GC may take, but above the floor: no notice.
        f.free.store(20 * MIB, Ordering::SeqCst);
        assert_eq!(f.gc(&p, &[], false)["notice"], "none");
        assert!(!f.host.notice.exists());
        f.free.store(4 * MIB, Ordering::SeqCst);
        assert_eq!(f.gc(&p, &[], false)["notice"], "written");
        let text = std::fs::read_to_string(&f.host.notice).unwrap();
        assert_eq!(
            text.lines().next().unwrap(),
            "fleetq: mini needs disk: 4.0 MiB free, below the 10.0 MiB floor; 6.0 MiB more needed"
        );
        assert!(text.contains("- demo/kept: pinned\n"), "{text}");
        f.free.store(20 * MIB, Ordering::SeqCst);
        assert_eq!(f.gc(&p, &[], false)["notice"], "removed");
        assert!(!f.host.notice.exists());
    }

    #[test]
    fn a_notice_another_root_wrote_is_left_alone() {
        let f = Fixture::new();
        let mut p = policy();
        p.floor = Some(10 * MIB);
        let theirs = "fleetq: mini needs disk\n\n- root: /somewhere/else\n";
        std::fs::create_dir_all(f.host.notice.parent().unwrap()).unwrap();
        std::fs::write(&f.host.notice, theirs).unwrap();
        for free in [MIB, 20 * MIB] {
            f.free.store(free, Ordering::SeqCst);
            let run = f.gc(&p, &[], false);
            assert_eq!(run["notice"], "kept: another fleetq root wrote it");
            assert_eq!(std::fs::read_to_string(&f.host.notice).unwrap(), theirs);
        }
    }

    #[test]
    fn the_notice_format_is_stable() {
        let f = Fixture::new();
        let now = 1_796_000_000_000;
        let lane = |name: &str, kind, owner: &str, size, idle_days: u64, pinned| Workspace {
            name: name.into(),
            kind,
            path: format!("/lanes/{name}"),
            repo: None,
            owner: owner.into(),
            size_bytes: size,
            measured_at_ms: None,
            last_used_ms: now - idle_days * DAY,
            pinned,
            state: State::Live,
            setup: Vec::new(),
            results: Vec::new(),
        };
        let mut registry = Registry::default();
        for w in [
            lane(
                "om/arena",
                Kind::Lane,
                "pane=arena",
                Some(31 << 30),
                0,
                true,
            ),
            lane(
                "om/legacy-7",
                Kind::Adopted,
                UNKNOWN_OWNER,
                Some(12 << 30),
                2,
                false,
            ),
            lane("cache/0123abcd", Kind::Cache, "pane=build", None, 1, false),
        ] {
            registry.workspaces.insert(w.name.clone(), w);
        }
        registry.archives.insert(
            "om/old-20261201T000000Z.tar.zst".into(),
            Archive {
                workspace: "om/old".into(),
                path: "/lanes/old".into(),
                bytes: 3 << 30,
                created_ms: now,
                owner: "pane=x".into(),
                base: None,
                anchor: None,
            },
        );
        let policy = Policy {
            host: "mini".into(),
            floor: Some(15 << 30),
            ..Default::default()
        };
        let text = notice_text(
            &policy,
            &f.store,
            (32 << 30) / 10,
            &registry,
            &[json!({"name": "om/idle", "action": "archived", "freed_bytes": 9u64 << 30})],
            &[
                json!({"name": "om/old@20261101T000000Z", "action": "purged", "freed_bytes": 1u64 << 30}),
            ],
            &[
                json!({"name": "om/arena", "reason": "pinned"}),
                json!({"name": "om/legacy-7", "reason": "used 2d ago, inside min_age 3d"}),
            ],
            now,
        );
        let expected = format!(
            "fleetq: mini needs disk: 3.2 GiB free, below the 15.0 GiB floor; 11.8 GiB more needed

# fleetq NEEDS-DISK: mini

- host: mini
- root: {root}
- written: 2026-11-30T00:53:20Z
- free: 3.2 GiB
- floor (min_free_disk): 15.0 GiB
- high water (disk_high_water): 50.0 GiB
- needed to reach the floor: 11.8 GiB
- needed to reach the high water: 46.8 GiB

Jobs are held on this host until free disk is back above the floor. fleetq removes
this file when it is.

## Top users

| workspace | kind | owner | size | idle | state |
|---|---|---|---|---|---|
| om/arena | lane | pane=arena | 31.0 GiB | 0s | live, pinned |
| om/legacy-7 | adopted | unknown | 12.0 GiB | 2d | live |
| cache/0123abcd | cache | pane=build | not measured | 1d | live |

1 archives take 3.0 GiB (budget 20.0 GiB).

## What GC did

- archived om/idle: 9.0 GiB freed
- purged om/old@20261101T000000Z: 1.0 GiB freed

## What GC could not evict

- om/arena: pinned
- om/legacy-7: used 2d ago, inside min_age 3d

## What it needs

- `fleetq workspaces --host <host>` shows every workspace; `fleetq clean <name>` archives one.
- `fleetq unpin <name>` lets GC take a pinned workspace; a lower `min_age` lets it take recent ones.
- Disk used outside fleetq's workspaces is not fleetq's to free.
",
            root = f.store.root().display()
        );
        assert_eq!(text, expected);
    }

    #[test]
    fn archives_past_their_age_or_over_the_budget_are_purged_oldest_first() {
        let f = Fixture::new();
        let now = wall_ms();
        // Oldest to newest; 1 MiB each.
        for (stamp, age_days, workspace) in [
            ("a", 40, "demo/one"),
            ("b", 20, "demo/one"),
            ("c", 10, "demo/kept"),
            ("d", 5, "demo/two"),
            ("e", 1, "demo/two"),
        ] {
            let key = format!("{workspace}-{stamp}.tar.zst");
            let file = f.store.archive_file(&key);
            std::fs::create_dir_all(file.parent().unwrap()).unwrap();
            std::fs::write(&file, vec![0u8; MIB as usize]).unwrap();
            f.store
                .update(|r| {
                    r.archives.insert(
                        key.clone(),
                        Archive {
                            workspace: workspace.into(),
                            path: format!("/gone/{workspace}"),
                            bytes: MIB,
                            created_ms: now - age_days * DAY,
                            owner: "pane=a".into(),
                            base: None,
                            anchor: None,
                        },
                    );
                    Ok(())
                })
                .unwrap();
        }
        f.add("demo/kept", Kind::Lane, "pane=a", 0);
        f.store
            .update(|r| {
                r.workspaces.get_mut("demo/kept").unwrap().pinned = true;
                Ok(())
            })
            .unwrap();
        let mut p = policy();
        p.archive_max_age_ms = 30 * DAY;
        p.archive_budget = 3 * MIB;
        let run = f.gc(&p, &[], false);
        // `a` for its age; then four remain over a budget of three, and the oldest goes.
        assert_eq!(
            names(&run["archives_purged"]),
            ["demo/one@a", "demo/one@b"],
            "{run}"
        );
        assert!(run["archives_purged"][0]["reason"]
            .as_str()
            .unwrap()
            .starts_with("older than"));
        assert!(run["archives_purged"][1]["reason"]
            .as_str()
            .unwrap()
            .contains("budget"));
        let left: Vec<String> = f.store.load().unwrap().archives.into_keys().collect();
        assert_eq!(
            left,
            [
                "demo/kept-c.tar.zst",
                "demo/two-d.tar.zst",
                "demo/two-e.tar.zst"
            ]
        );
        assert!(!f.store.archive_file("demo/one-a.tar.zst").exists());
        assert!(f.store.archive_file("demo/two-d.tar.zst").exists());
        // A pinned workspace keeps its archive even over the budget.
        p.archive_budget = 2 * MIB;
        let run = f.gc(&p, &[], false);
        assert_eq!(names(&run["archives_purged"]), ["demo/two@d"], "{run}");
        assert_eq!(reason(&run, "demo/kept@c"), "pinned");
        assert_eq!(
            names(&archives(&f.store, &[]).unwrap()["archives"]),
            ["demo/kept@c", "demo/two@e"]
        );
    }

    /// A legacy lane root under a home: lanes `a` and `b` (git checkouts), `c` (no git),
    /// and a symlink to a checkout outside the root.
    fn legacy(f: &Fixture) -> PathBuf {
        let root = f.top.join("home/legacy");
        for lane in ["a", "b"] {
            std::fs::create_dir_all(root.join(lane).join(".git")).unwrap();
            std::fs::write(root.join(lane).join(".git/HEAD"), "ref: refs/heads/main\n").unwrap();
            std::fs::write(root.join(lane).join(".git/index"), "").unwrap();
        }
        std::fs::create_dir_all(root.join("c")).unwrap();
        std::fs::create_dir_all(f.top.join("outside/secret/.git")).unwrap();
        std::os::unix::fs::symlink(f.top.join("outside/secret"), root.join("link")).unwrap();
        root
    }
    fn set_modified(path: &Path, ms: u64) {
        std::fs::File::open(path)
            .unwrap()
            .set_modified(std::time::UNIX_EPOCH + std::time::Duration::from_millis(ms))
            .unwrap();
    }
    fn adopt_in(f: &Fixture, held: &[String], dry_run: bool) -> Value {
        adopt(
            &f.store,
            held,
            &f.top.join("home"),
            "legacy",
            "om",
            &["bun install".to_string()],
            &[".eval-artifacts".to_string()],
            dry_run,
        )
        .unwrap()
    }

    #[test]
    fn adopt_registers_the_lanes_the_registry_lacks_once_and_reads_nothing_outside() {
        let f = Fixture::new();
        let root = legacy(&f);
        let day_ago = wall_ms() / 1000 * 1000 - DAY;
        set_modified(&root.join("a"), day_ago - 9 * DAY);
        set_modified(&root.join("a/.git/HEAD"), day_ago - 5 * DAY);
        set_modified(&root.join("a/.git/index"), day_ago);
        // fleetq already tracks `b`, under its own name and owner.
        let tracked = Workspace {
            name: "om/night".into(),
            kind: Kind::Lane,
            path: root.join("b").to_string_lossy().into_owned(),
            repo: None,
            owner: "pane=night".into(),
            size_bytes: None,
            measured_at_ms: None,
            last_used_ms: 42,
            pinned: false,
            state: State::Live,
            setup: Vec::new(),
            results: Vec::new(),
        };
        f.store
            .update(|r| {
                r.workspaces.insert(tracked.name.clone(), tracked.clone());
                Ok(())
            })
            .unwrap();
        let before = std::fs::read(f.store.root().join(REGISTRY)).unwrap();
        let preview = adopt_in(&f, &[], true);
        assert_eq!(names(&preview["adopted"]), ["om/a"], "{preview}");
        assert_eq!(
            std::fs::read(f.store.root().join(REGISTRY)).unwrap(),
            before
        );

        let done = adopt_in(&f, &[], false);
        assert_eq!(names(&done["adopted"]), ["om/a"], "{done}");
        assert_eq!(done["kept"][0]["name"], "om/b");
        let skipped: Vec<&str> = done["skipped"]
            .as_array()
            .unwrap()
            .iter()
            .map(|s| s["reason"].as_str().unwrap())
            .collect();
        assert_eq!(
            skipped,
            [
                "not a git checkout",
                "not a directory (a symlink is not followed)"
            ]
        );
        let registry = f.store.load().unwrap();
        let a = &registry.workspaces["om/a"];
        assert_eq!(
            (a.kind, a.owner.as_str(), a.pinned),
            (Kind::Adopted, UNKNOWN_OWNER, false)
        );
        assert_eq!(
            a.last_used_ms, day_ago,
            "the newest of the dir, HEAD and index"
        );
        assert_eq!(a.results, [".eval-artifacts"]);
        assert_eq!(registry.workspaces["om/night"], tracked);
        assert_eq!(registry.workspaces.len(), 2);
        assert!(!registry
            .workspaces
            .values()
            .any(|w| w.path.contains("outside")));
        // Again: nothing new, and the registry is byte for byte what it was.
        let after = std::fs::read(f.store.root().join(REGISTRY)).unwrap();
        let again = adopt_in(&f, &[], false);
        assert_eq!(again["adopted"], json!([]), "{again}");
        assert_eq!(std::fs::read(f.store.root().join(REGISTRY)).unwrap(), after);
    }

    #[test]
    fn adopt_pins_a_lane_that_is_in_use_and_gc_then_leaves_it() {
        let f = Fixture::new();
        let root = legacy(&f);
        for lane in ["a", "b"] {
            set_modified(&root.join(lane).join(".git/index"), wall_ms() - 10 * DAY);
            set_modified(&root.join(lane).join(".git/HEAD"), wall_ms() - 10 * DAY);
            set_modified(&root.join(lane), wall_ms() - 10 * DAY);
        }
        let mut sleeper = std::process::Command::new("sleep")
            .arg("30")
            .current_dir(root.join("a"))
            .spawn()
            .unwrap();
        std::thread::sleep(std::time::Duration::from_millis(200));
        let done = adopt_in(&f, &["om/b".to_string()], false);
        sleeper.kill().unwrap();
        sleeper.wait().unwrap();
        assert_eq!(names(&done["adopted"]), ["om/a", "om/b"], "{done}");
        assert!(done["adopted"][0]["pinned_because"]
            .as_str()
            .unwrap()
            .contains("working directory inside"));
        assert_eq!(
            done["adopted"][1]["pinned_because"],
            "in use: a job the daemon keeps uses it"
        );
        let registry = f.store.load().unwrap();
        assert!(registry.workspaces["om/a"].pinned && registry.workspaces["om/b"].pinned);
        f.free.store(0, Ordering::SeqCst);
        let run = f.gc(&policy(), &[], false);
        assert_eq!(run["evicted"], json!([]));
        assert!(root.join("a").exists() && root.join("b").exists());
    }
}
