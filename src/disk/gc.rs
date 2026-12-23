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

/// Tells the device a path is on.
pub type DeviceOf = dyn Fn(&Path) -> Option<u64>;

/// What GC needs from the machine. Tests supply their own.
pub struct Host {
    /// Free bytes on the file system the workspaces are on.
    pub free: Box<dyn Fn() -> Result<u64>>,
    /// The device a path is on; `None` when it cannot be read.
    pub device: Box<DeviceOf>,
    pub notice: PathBuf,
}
impl Host {
    pub fn real(store: &Store) -> Result<Self> {
        use std::os::unix::fs::MetadataExt;
        let root = store.root().to_path_buf();
        let home = std::env::var_os("HOME").context("no HOME for the NEEDS-DISK notice")?;
        Ok(Self {
            free: Box::new(move || free_disk(&root)),
            device: Box::new(|path| std::fs::metadata(path).ok().map(|m| m.dev())),
            notice: PathBuf::from(home).join(NOTICE),
        })
    }
}

/// The lock that keeps a host root to one GC run at a time.
const GC_LOCK: &str = "gc.lock";
/// How many entries a look for recent changes in an adopted lane may visit.
const WALK_LIMIT: usize = 50_000;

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
        Kind::Unknown(_) => 4,
    }
}

/// A repo cache named after one check rather than after its repository: no check syncs
/// into it again.
fn superseded_cache(w: &Workspace) -> bool {
    w.kind == Kind::Cache
        && w.repo.as_deref().is_some_and(|url| {
            w.name != crate::disk::cache_name(&crate::checks::repo_cache_stem(url))
        })
}

/// Bytes of the archives that count against the budget: a pinned workspace's archives
/// are kept whatever they take, so they are not GC's to weigh.
fn budgeted(registry: &Registry, gone: &[String]) -> u64 {
    registry
        .archives
        .iter()
        .filter(|(key, a)| {
            !gone.contains(key)
                && !registry
                    .workspaces
                    .get(&a.workspace)
                    .is_some_and(|w| w.pinned)
        })
        .map(|(_, a)| a.bytes)
        .sum()
}

/// The invariant, in one place: unattended GC never destroys the only copy of uncommitted
/// work. Why GC must keep the archive `key`, or `None` when the archive holds nothing
/// that exists nowhere else: no diff, no untracked or result files, and every commit and
/// ref it carries is in a repo cache on this host now.
///
/// What the registry says about the workspace does not enter into it. A lane that is
/// live again may be a fresh clone made over the eviction, with its work still only in
/// the archive. An archive that holds work is purged only by an operator, by name.
fn keeps_archive(
    store: &Store,
    registry: &Registry,
    key: &str,
    policy: &Policy,
    now: u64,
) -> Option<String> {
    let a = registry.archives.get(key)?;
    if registry
        .workspaces
        .get(&a.workspace)
        .is_some_and(|w| w.pinned)
    {
        return Some("pinned".into());
    }
    let made = now.saturating_sub(a.created_ms);
    if made < policy.min_age_ms {
        return Some(format!(
            "made {} ago, inside min_age {}",
            age(made),
            age(policy.min_age_ms)
        ));
    }
    let by_name = "restore it, or purge it by name";
    let Some(content) = &a.content else {
        return Some(format!(
            "it may hold uncommitted work (made before v0.1.7 recorded what is in an archive): {by_name}"
        ));
    };
    if content.diff_bytes > 0 || content.files > 0 {
        return Some(format!(
            "it holds uncommitted work ({} bytes of changes, {} untracked or result files): {by_name}",
            content.diff_bytes, content.files
        ));
    }
    // The cache the archive builds on, or for an archive that stands alone any cache here.
    let caches: Vec<PathBuf> = match &a.base {
        Some(base) => vec![PathBuf::from(base)],
        None => std::fs::read_dir(store.root().join("repos"))
            .into_iter()
            .flatten()
            .flatten()
            .map(|e| e.path())
            .collect(),
    };
    // Reachable from a job's ref, so the caller's repository has every one of them. A
    // commit this archive's own anchor keeps alive, or that someone pushed, is not that.
    let tips: std::collections::BTreeSet<String> = content.tips.iter().cloned().collect();
    let in_a_cache = caches
        .iter()
        .filter(|c| c.is_dir())
        .any(|cache| archive::covered(cache, &tips));
    (!in_a_cache).then(|| format!("it holds commits no repo cache on this host has: {by_name}"))
}

/// The directories a look for recent edits does not enter: git's own, and bulk that is
/// built or installed, not written by hand.
const NOT_WALKED: &[&str] = &[
    ".git",
    "node_modules",
    "target",
    "dist",
    ".venv",
    "build",
    ".next",
];

/// The newest change under `path`, or `None` when the lane has more than `limit` entries
/// outside `NOT_WALKED`: too large to tell, which must not read as idle. fleetq sees no
/// use of an adopted lane, so its files say whether someone still works in it.
fn newest_change(path: &Path, limit: usize) -> Option<u64> {
    let mut newest = [
        path.to_path_buf(),
        path.join(".git/HEAD"),
        path.join(".git/index"),
    ]
    .iter()
    .filter_map(|p| modified(p))
    .max()
    .unwrap_or(0);
    let mut dirs = vec![path.to_path_buf()];
    let mut seen = 0;
    while let Some(dir) = dirs.pop() {
        for entry in std::fs::read_dir(&dir).into_iter().flatten().flatten() {
            seen += 1;
            if seen > limit {
                return None;
            }
            let Ok(meta) = entry.metadata() else { continue };
            if meta.is_dir() {
                if !NOT_WALKED.iter().any(|skip| entry.file_name() == *skip) {
                    dirs.push(entry.path());
                }
                continue;
            }
            newest = newest.max(modified(&entry.path()).unwrap_or(0));
        }
    }
    Some(newest)
}

/// Why GC leaves the live workspace `w` alone, by its own rules (clean's rules come on
/// top). `registry` is the registry as it is now. The cheap checks come first; the look
/// through an adopted lane's files is last, and with `remember` what it finds becomes the
/// lane's last use, so a lane with a recent edit is not walked again until that ages.
#[allow(clippy::too_many_arguments)]
fn spares(
    store: &Store,
    registry: &Registry,
    w: &Workspace,
    policy: &Policy,
    host: &Host,
    now: u64,
    remember: bool,
) -> Option<String> {
    let (min_age, key) = match w.kind {
        Kind::Unknown(_) => return Some("a kind this fleetq does not know".into()),
        Kind::Adopted => (policy.adopted_min_age_ms, "adopted_min_age"),
        _ => (policy.min_age_ms, "min_age"),
    };
    if !w.kind.reproducible() && budgeted(registry, &[]) >= policy.archive_budget {
        return Some(format!(
            "the {} archive budget is full of archives GC may not purge: restore or purge \
             some, or raise archive_budget",
            size(policy.archive_budget)
        ));
    }
    let path = Path::new(&w.path);
    if (host.device)(path) != (host.device)(store.root()) {
        return Some(
            "on another volume than the fleetq root: evicting it frees nothing here".into(),
        );
    }
    if w.kind == Kind::Cache {
        // Purged first, a cache would make the archive of a lane cloned from it carry
        // the whole history.
        let real = std::fs::canonicalize(path).ok();
        let base_of_a_lane = registry
            .workspaces
            .values()
            .filter(|l| l.state == State::Live && !l.kind.reproducible())
            .filter_map(|l| archive::cache_of(store, Path::new(&l.path)))
            .any(|base| Some(&base) == real.as_ref());
        if base_of_a_lane {
            return Some("a lane on this host was cloned from it".into());
        }
    }
    let idle = now.saturating_sub(w.last_used_ms);
    if idle < min_age {
        return Some(format!(
            "used {} ago, inside {key} {}",
            age(idle),
            age(min_age)
        ));
    }
    if w.kind == Kind::Adopted {
        let Some(newest) = newest_change(path, WALK_LIMIT) else {
            return Some(format!(
                "too large to tell whether it is still edited (over {WALK_LIMIT} files): \
                 clean it by name"
            ));
        };
        let changed = now.saturating_sub(newest);
        if changed < min_age {
            if remember && newest > w.last_used_ms {
                let noted = store.update(|r| {
                    if let Some(w) = r.workspaces.get_mut(&w.name) {
                        w.last_used_ms = w.last_used_ms.max(newest);
                    }
                    Ok(())
                });
                if let Err(e) = noted {
                    eprintln!("fleetq: noting the last change of {}: {e:#}", w.name);
                }
            }
            return Some(format!(
                "a file in it changed {} ago, inside {key} {}",
                age(changed),
                age(min_age)
            ));
        }
    }
    // Last, since it asks git several questions: would the archive hold everything?
    if !w.kind.reproducible() {
        if let Ok(gaps) = archive::gaps(store, w, policy.untracked_cap, &policy.bulk) {
            if !gaps.is_empty() {
                return Some(leaves_out(&gaps, &w.name));
            }
        }
    }
    None
}

pub fn run(store: &Store, call: &Call, dry_run: bool, host: &Host) -> Result<Value> {
    let policy = &call.policy;
    let now = wall_ms();
    // One run per root: a second one would race the first for the same workspaces.
    let _running = match dry_run {
        true => None,
        false => match try_flock(&store.root().join(GC_LOCK), libc::LOCK_EX, TAKE_PATIENCE)? {
            Some(lock) => Some(lock),
            None => bail!("GC is already running on this host"),
        },
    };
    let before = (host.free)()?;
    let mut free = before;
    // What went wrong on the way. A run reports what it did even when a step failed.
    let mut errors: Vec<String> = Vec::new();
    let (mut evicted, mut spared, mut purged) = (Vec::new(), Vec::new(), Vec::new());
    if !dry_run {
        errors.extend(finish_removals(store));
    }

    // The archives first, so a lane evicted below has the room they leave. Only
    // superseded archives go: past their age, or the oldest while over the budget.
    let mut keys: Vec<(u64, String)> = store
        .load()?
        .archives
        .iter()
        .map(|(key, a)| (a.created_ms, key.clone()))
        .collect();
    keys.sort();
    let mut gone: Vec<String> = Vec::new();
    for (_, key) in keys {
        // Decided on the registry as it is now, and again once the workspace is held.
        let due =
            |registry: &Registry, gone: &[String]| -> Option<std::result::Result<String, String>> {
                let a = registry.archives.get(&key)?;
                let old = now.saturating_sub(a.created_ms) > policy.archive_max_age_ms;
                let over = budgeted(registry, gone) > policy.archive_budget;
                let why = match (old, over) {
                    (true, _) => format!("older than {}", age(policy.archive_max_age_ms)),
                    (false, true) => {
                        format!("archives over the {} budget", size(policy.archive_budget))
                    }
                    (false, false) => return None,
                };
                Some(match keeps_archive(store, registry, &key, policy, now) {
                    Some(kept) => Err(kept),
                    None => Ok(why),
                })
            };
        let registry = store.load()?;
        let Some(a) = registry.archives.get(&key).cloned() else {
            continue;
        };
        let name = archive_ref(&a.workspace, &key);
        let why = match due(&registry, &gone) {
            None => continue,
            Some(Err(kept)) => {
                spared.push(json!({"name": name, "reason": kept}));
                continue;
            }
            Some(Ok(why)) => why,
        };
        if !dry_run {
            let Some(_lock) = store.take(&a.workspace)? else {
                spared.push(json!({"name": name, "reason": InUse::Held.to_string()}));
                continue;
            };
            // A pin or a restore may have landed since the run began.
            match due(&store.load()?, &gone) {
                Some(Ok(_)) => {}
                Some(Err(kept)) => {
                    spared.push(json!({"name": name, "reason": kept}));
                    continue;
                }
                None => continue,
            }
            if let Err(e) = drop_archive(store, &key, &a) {
                errors.push(format!("purging {name}: {e:#}"));
                continue;
            }
        }
        gone.push(key);
        purged.push(json!({"name": name, "freed_bytes": a.bytes, "reason": why,
            "action": if dry_run { "would purge" } else { "purged" }}));
    }
    let purged_bytes: u64 = purged
        .iter()
        .filter_map(|p| p["freed_bytes"].as_u64())
        .sum();
    // The free space after a step: probed, or in a dry run reckoned from the gain. A
    // probe that fails keeps the last figure, so the run goes on to report.
    let probe = |free: u64, gain: u64, errors: &mut Vec<String>| -> u64 {
        if dry_run {
            return free + gain;
        }
        (host.free)().unwrap_or_else(|e| {
            errors.push(format!("reading free disk: {e:#}"));
            free
        })
    };
    free = probe(free, purged_bytes, &mut errors);

    // Caches no check uses any more. Before one cache per repository, every check had a
    // cache of its own on its host; each such cache goes once idle past min_age, whatever
    // the free disk. A cache whose repository is unknown waits for the high-water pass.
    let registry = store.load()?;
    let superseded = registry
        .workspaces
        .values()
        .filter(|w| w.state == State::Live && superseded_cache(w));
    let rules = |registry: &Registry, w: &Workspace| {
        spares(store, registry, w, policy, host, now, !dry_run)
    };
    for w in superseded {
        if w.pinned || rules(&registry, w).is_some() {
            continue;
        }
        match evict(
            store,
            &call.held,
            &w.name,
            false,
            policy,
            !dry_run,
            Some(&rules),
        ) {
            Ok(Ok(done)) => {
                let gain = done["freed_bytes"].as_u64().unwrap_or(0);
                free = probe(free, gain, &mut errors);
                evicted.push(done);
            }
            Ok(Err(reason)) => spared.push(json!({"name": w.name, "reason": reason})),
            Err(e) => errors.push(format!("evicting {}: {e:#}", w.name)),
        }
    }

    // Below the high water: evict until free disk is back above it, or until what was
    // freed covers the shortfall. The second bound holds where free space does not rise
    // when files go (a volume snapshot keeps their blocks).
    let shortfall = policy.high_water.saturating_sub(free);
    let mut gained = 0u64;
    if shortfall > 0 {
        let registry = store.load()?;
        let mut candidates: Vec<&Workspace> = registry
            .workspaces
            .values()
            .filter(|w| w.state == State::Live)
            .collect();
        candidates.sort_by_key(|w| (rank(w), w.last_used_ms, w.name.clone()));
        let rules = |registry: &Registry, w: &Workspace| {
            spares(store, registry, w, policy, host, now, !dry_run)
        };
        for w in candidates {
            if free >= policy.high_water || gained >= shortfall {
                break;
            }
            // Checked here to spare the lock, and again inside `evict` once it is held.
            let outcome = match rules(&registry, w) {
                Some(reason) if !w.pinned => Ok(Err(reason)),
                _ => evict(
                    store,
                    &call.held,
                    &w.name,
                    false,
                    policy,
                    !dry_run,
                    Some(&rules),
                ),
            };
            match outcome {
                Ok(Ok(done)) => {
                    let gain = done["freed_bytes"].as_u64().unwrap_or(0);
                    gained += gain;
                    free = probe(free, gain, &mut errors);
                    evicted.push(done);
                }
                Ok(Err(reason)) => spared.push(json!({"name": w.name, "reason": reason})),
                Err(e) => spared.push(json!({"name": w.name, "reason": format!("{e:#}")})),
            }
        }
    }

    let short = policy.floor.is_some_and(|floor| free < floor);
    let notice = match (dry_run, short) {
        (true, true) => "would write".to_string(),
        (true, false) => "none".to_string(),
        (false, short) => {
            // Best effort: on a full disk the notice itself may not fit, and the run
            // still has its evictions to report.
            let done = match short {
                true => store.load().and_then(|registry| {
                    let text = notice_text(
                        policy, store, free, &registry, &evicted, &purged, &spared, now,
                    );
                    write_notice(&host.notice, store, &text)
                }),
                false => clear_notice(&host.notice, store),
            };
            match done {
                Ok(state) => state.to_string(),
                Err(e) => {
                    errors.push(format!("the NEEDS-DISK notice: {e:#}"));
                    "failed".to_string()
                }
            }
        }
    };
    Ok(
        json!({"host": policy.host, "dry_run": dry_run, "free_bytes_before": before,
        "free_bytes": free, "high_water_bytes": policy.high_water, "floor_bytes": policy.floor,
        "evicted": evicted, "archives_purged": purged, "spared": spared, "notice": notice,
        "notice_path": host.notice, "errors": errors}),
    )
}

/// The line of a notice that says which host root wrote it.
fn root_line(store: &Store) -> String {
    format!("- root: {}", store.root().display())
}
/// Whether the notice at `path` is another root's: a second fleetq on the machine (a test
/// daemon, say) must not overwrite or remove the real one.
fn foreign(path: &Path, store: &Store) -> bool {
    match std::fs::read_to_string(path) {
        Ok(text) => !text.lines().any(|line| line == root_line(store)),
        // No notice is nobody's. One that cannot be read is not known to be ours.
        Err(e) => !matches!(
            e.kind(),
            std::io::ErrorKind::NotFound | std::io::ErrorKind::NotADirectory
        ),
    }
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
    if std::fs::symlink_metadata(path).is_err() {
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
            w.kind.name(),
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

/// One `fleetq adopt`: the directory to look under and what its lanes get.
pub struct Adoption<'a> {
    /// The host user's home, which a relative `dir` is under.
    pub home: &'a Path,
    pub dir: &'a str,
    pub repo: &'a str,
    pub setup: &'a [String],
    pub results: &'a [String],
    /// Each configured repo's `lanes.root`, by repo name.
    pub roots: &'a BTreeMap<String, String>,
    pub dry_run: bool,
    pub force: bool,
}

/// Register the lane directories directly under the directory that the registry lacks.
/// Only its own entries are listed, and a symlink is never followed; inside a lane only
/// file times are read. A lane something is using is registered pinned.
pub fn adopt(store: &Store, held: &[String], adoption: &Adoption) -> Result<Value> {
    let Adoption {
        home,
        dir,
        repo,
        setup,
        results,
        roots,
        dry_run,
        force,
    } = *adoption;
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
    // A directory that holds the home directory or fleetq's own root holds far more than
    // lanes: people's checkouts would be registered for GC to archive.
    for (what, inside) in [
        ("the home directory", home),
        ("the fleetq root", store.root()),
    ] {
        let inside = std::fs::canonicalize(inside).unwrap_or_else(|_| inside.to_path_buf());
        ensure!(
            force || !inside.starts_with(&base),
            "{} is or holds {what}, so it is not a lane root; --force adopts it anyway",
            base.display()
        );
    }
    // Only the repo's own lane root is adopted without --force: any other directory may
    // hold checkouts people work in. Compared as directories on this host, so a relative
    // root, `~/root` and the absolute path all name the same place.
    if !force {
        let place = |root: &str| {
            std::fs::canonicalize(match root.strip_prefix("~/") {
                Some(rest) => home.join(rest),
                None => home.join(root),
            })
            .ok()
        };
        let own = roots.get(repo);
        if own.and_then(|root| place(root)).as_ref() != Some(&base) {
            match roots.iter().find(|(_, root)| place(root).as_ref() == Some(&base)) {
                Some((other, _)) => bail!(
                    "{dir} is the lanes.root of repo {other}, not {repo}: adopt it with --repo {other}"
                ),
                None => bail!(
                    "{dir} is not the lanes.root of repo {repo} ({}); --force adopts it anyway",
                    own.map_or("it has none", String::as_str)
                ),
            }
        }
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
        // Two directory names can make one workspace name (`a b` and `a_b`).
        if let Some(first) = new.iter().find(|w: &&Workspace| w.name == name) {
            skipped.push(json!({"path": path, "reason":
                format!("its name {name} is already taken by {}", first.path)}));
            continue;
        }
        // The newest of the directory, HEAD, the index and the files in the lane: an
        // edit in a subdirectory changes none of the first three.
        // A lane too large to look through counts as used now.
        let last_used_ms = match newest_change(&path, WALK_LIMIT) {
            Some(newest) if newest > 0 => newest,
            _ => wall_ms(),
        };
        let busy = if held.contains(&name) {
            Some(InUse::Daemon.to_string())
        } else if store.cleaning(&name)? {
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
            removing: false,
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
    use std::os::unix::fs::PermissionsExt;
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
            // No detached maintenance that changes the checkout behind the test.
            .env("GIT_CONFIG_COUNT", "2")
            .env("GIT_CONFIG_KEY_0", "gc.auto")
            .env("GIT_CONFIG_VALUE_0", "0")
            .env("GIT_CONFIG_KEY_1", "maintenance.auto")
            .env("GIT_CONFIG_VALUE_1", "false")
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
                device: Box::new(|_| Some(1)),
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
                    "git init -q -b main . && echo node_modules/ > .gitignore && git add -A && git commit -qm base && mkdir node_modules",
                );
                std::fs::write(path.join("node_modules/data"), vec![7u8; 2 * MIB as usize])
                    .unwrap();
            } else {
                std::fs::write(path.join("data"), vec![7u8; 2 * MIB as usize]).unwrap();
            }
            // Nothing in it changed since it was last used.
            backdate(&path, wall_ms() - idle_days * DAY);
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
                removing: false,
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
    /// Set the change time of `path` and everything under it. git leaves short-lived
    /// files in a fresh checkout (`.git/*.lock`, temporary objects) that can be gone
    /// between the listing and the visit: an entry that vanished is passed over.
    fn backdate(path: &Path, ms: u64) {
        let gone = |e: &std::io::Error| e.kind() == std::io::ErrorKind::NotFound;
        if path.is_dir() && !path.is_symlink() {
            match std::fs::read_dir(path) {
                Ok(entries) => entries
                    .flatten()
                    .for_each(|entry| backdate(&entry.path(), ms)),
                Err(e) if gone(&e) => return,
                Err(e) => panic!("list {}: {e}", path.display()),
            }
        }
        if !path.is_symlink() {
            match try_set_modified(path, ms) {
                Err(e) if !gone(&e) => panic!("backdate {}: {e}", path.display()),
                _ => {}
            }
        }
    }
    /// Every path under `dir`, for "nothing was created or removed".
    fn tree(dir: &Path) -> Vec<PathBuf> {
        let mut out = Vec::new();
        for entry in std::fs::read_dir(dir).into_iter().flatten().flatten() {
            out.push(entry.path());
            if entry.path().is_dir() && !entry.path().is_symlink() {
                out.extend(tree(&entry.path()));
            }
        }
        out.sort();
        out
    }
    /// A repo cache on the host with one commit: its path and the commit.
    fn repo_cache(f: &Fixture) -> (PathBuf, String) {
        let cache = f.store.root().join("repos/base.git");
        std::fs::create_dir_all(f.top.join("src")).unwrap();
        sh(
            &f.top.join("src"),
            "git init -q -b main . && echo x > f && git add -A && git commit -qm base",
        );
        sh(
            &f.top,
            "git init -q --bare root/repos/base.git && git -C root/repos/base.git fetch -q ../../../src HEAD:refs/fleetq/j0",
        );
        let out = std::process::Command::new("git")
            .arg("-C")
            .arg(&cache)
            .args(["rev-parse", "refs/fleetq/j0"])
            .output()
            .unwrap();
        (
            cache,
            String::from_utf8(out.stdout).unwrap().trim().to_string(),
        )
    }
    /// What a test archive is recorded to hold.
    enum Holds {
        /// A diff and files: work that exists nowhere else.
        Work,
        /// No diff, no files, and its one commit is in this cache.
        Nothing(PathBuf, String),
        /// Made before contents were recorded.
        Unrecorded,
    }
    /// Record a 1 MiB archive of `workspace` made `age_days` ago.
    fn add_archive(
        f: &Fixture,
        workspace: &str,
        stamp: &str,
        age_days: u64,
        holds: Holds,
    ) -> PathBuf {
        let key = format!("{workspace}-{stamp}.tar.zst");
        let file = f.store.archive_file(&key);
        std::fs::create_dir_all(file.parent().unwrap()).unwrap();
        std::fs::write(&file, vec![0u8; MIB as usize]).unwrap();
        let (base, content) = match holds {
            Holds::Work => (
                None,
                Some(Content {
                    diff_bytes: 120,
                    files: 2,
                    tips: Vec::new(),
                }),
            ),
            Holds::Nothing(cache, tip) => (
                Some(cache.to_string_lossy().into_owned()),
                Some(Content {
                    diff_bytes: 0,
                    files: 0,
                    tips: vec![tip],
                }),
            ),
            Holds::Unrecorded => (None, None),
        };
        f.store
            .update(|r| {
                r.archives.insert(
                    key.clone(),
                    Archive {
                        workspace: workspace.into(),
                        path: format!("/gone/{workspace}"),
                        bytes: MIB,
                        created_ms: wall_ms() - age_days * DAY,
                        owner: "pane=a".into(),
                        base,
                        anchor: None,
                        content,
                    },
                );
                Ok(())
            })
            .unwrap();
        file
    }
    /// Change the registered workspace `name`.
    fn set(f: &Fixture, name: &str, change: impl FnOnce(&mut Workspace)) {
        f.store
            .update(|r| {
                change(r.workspaces.get_mut(name).unwrap());
                Ok(())
            })
            .unwrap();
    }
    fn policy() -> Policy {
        Policy {
            host: "host-a".into(),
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
    fn gc_never_evicts_the_directory_of_a_live_rerun() {
        let f = Fixture::new();
        f.free.store(0, Ordering::SeqCst);
        let live = f.add("job/j9.rerun-1", Kind::Job, "pane=a", 10);
        let idle = f.add("job/gone.rerun-1", Kind::Job, "pane=a", 10);
        // The daemon holds a rerun under the name of its own directory.
        let run = f.gc(&policy(), &["job/j9.rerun-1"], false);
        assert_eq!(names(&run["evicted"]), ["job/gone.rerun-1"], "{run}");
        assert!(live.exists() && !idle.exists());
    }

    #[test]
    fn gc_never_touches_what_is_in_use_pinned_or_recent() {
        let f = Fixture::new();
        f.free.store(0, Ordering::SeqCst);
        let pinned = f.add("cache/pinned", Kind::Cache, "pane=a", 10);
        let serving = f.add("job/serving", Kind::Job, "pane=a", 10);
        let recent = f.add("demo/recent", Kind::Lane, "pane=a", 1);
        let locked = f.add("demo/locked", Kind::Lane, "pane=a", 10);
        let entered = f.add("demo/entered", Kind::Adopted, UNKNOWN_OWNER, 20);
        // Adopted lanes wait longer: fleetq cannot see their use.
        let adopted = f.add("demo/adopted", Kind::Adopted, UNKNOWN_OWNER, 10);
        // And one thing nothing protects, so the run is known to evict at all.
        let free_to_go = f.add("cache/idle", Kind::Cache, "pane=a", 10);
        set(&f, "cache/pinned", |w| w.pinned = true);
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
        assert_eq!(names(&run["evicted"]), ["cache/idle"], "{run}");
        assert!(!free_to_go.exists());
        for path in [&pinned, &serving, &recent, &locked, &entered, &adopted] {
            assert!(path.exists(), "{} was evicted", path.display());
        }
        assert_eq!(
            reason(&run, "demo/adopted"),
            "used 10d ago, inside adopted_min_age 14d"
        );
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
        let legacy = f.add("demo/legacy", Kind::Adopted, UNKNOWN_OWNER, 20);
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
    fn a_cache_no_check_uses_any_more_is_evicted_once_idle_even_with_disk_to_spare() {
        // Free disk is far above the mark: only superseded caches may go.
        let f = Fixture::new();
        let url = "example.com/acme/web";
        let with_repo = |name: &str| {
            f.store
                .update(|r| {
                    r.workspaces.get_mut(name).unwrap().repo = Some(url.into());
                    Ok(())
                })
                .unwrap()
        };
        let current = format!("cache/{}", crate::checks::repo_cache_stem(url));
        let old = f.add("cache/0123456789abcdef", Kind::Cache, "pane=a", 9);
        with_repo("cache/0123456789abcdef");
        let recent = f.add("cache/fedcba9876543210", Kind::Cache, "pane=a", 1);
        with_repo("cache/fedcba9876543210");
        let live = f.add(&current, Kind::Cache, "pane=a", 9);
        with_repo(&current);
        let unknown = f.add("cache/aaaaaaaaaaaaaaaa", Kind::Cache, "pane=a", 9);
        let run = f.gc(&policy(), &[], false);
        assert_eq!(names(&run["evicted"]), ["cache/0123456789abcdef"], "{run}");
        assert!(!old.exists(), "the superseded cache is gone");
        assert!(recent.exists(), "one used within min_age stays");
        assert!(live.exists(), "the repository's own cache stays");
        assert!(
            unknown.exists(),
            "a cache whose repository is unknown stays"
        );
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
        // An archive GC would purge: it holds no work and is past its age.
        let (base, tip) = repo_cache(&f);
        let old = add_archive(&f, "demo/idle", "old", 40, Holds::Nothing(base, tip));
        let before = std::fs::read(f.store.root().join(REGISTRY)).unwrap();
        let files = tree(&f.top);
        let run = f.gc(&p, &[], true);
        assert_eq!(names(&run["archives_purged"]), ["demo/idle@old"], "{run}");
        assert_eq!(run["archives_purged"][0]["action"], "would purge");
        assert!(old.exists(), "a dry run purged an archive");
        assert_eq!(tree(&f.top), files, "a dry run created or removed a file");
        assert_eq!(names(&run["evicted"]), ["cache/old", "demo/idle"], "{run}");
        assert_eq!(run["evicted"][0]["action"], "would purge");
        assert_eq!(run["evicted"][1]["action"], "would archive");
        // The last measured sizes stand in for what an eviction would free.
        assert_eq!(run["free_bytes"], 6 * MIB);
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
            "fleetq: host-a needs disk: 4.0 MiB free, below the 10.0 MiB floor; 6.0 MiB more needed"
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
        let theirs = "fleetq: host-a needs disk\n\n- root: /somewhere/else\n";
        std::fs::create_dir_all(f.host.notice.parent().unwrap()).unwrap();
        std::fs::write(&f.host.notice, theirs).unwrap();
        for free in [MIB, 20 * MIB] {
            f.free.store(free, Ordering::SeqCst);
            let run = f.gc(&p, &[], false);
            assert_eq!(run["notice"], "kept: another fleetq root wrote it");
            assert_eq!(std::fs::read_to_string(&f.host.notice).unwrap(), theirs);
        }
        // A notice that cannot be read is not known to be ours either.
        std::fs::remove_file(&f.host.notice).unwrap();
        std::fs::create_dir(&f.host.notice).unwrap();
        f.free.store(20 * MIB, Ordering::SeqCst);
        assert_eq!(
            f.gc(&p, &[], false)["notice"],
            "kept: another fleetq root wrote it"
        );
        assert!(f.host.notice.is_dir());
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
            removing: false,
            setup: Vec::new(),
            results: Vec::new(),
        };
        let mut registry = Registry::default();
        for w in [
            lane(
                "web/nightly",
                Kind::Lane,
                "pane=nightly",
                Some(31 << 30),
                0,
                true,
            ),
            lane(
                "web/legacy-7",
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
            "web/old-20261201T000000Z.tar.zst".into(),
            Archive {
                workspace: "web/old".into(),
                path: "/lanes/old".into(),
                bytes: 3 << 30,
                created_ms: now,
                owner: "pane=x".into(),
                base: None,
                anchor: None,
                content: None,
            },
        );
        let policy = Policy {
            host: "host-a".into(),
            floor: Some(15 << 30),
            ..Default::default()
        };
        let text = notice_text(
            &policy,
            &f.store,
            (32 << 30) / 10,
            &registry,
            &[json!({"name": "web/idle", "action": "archived", "freed_bytes": 9u64 << 30})],
            &[
                json!({"name": "web/old@20261101T000000Z", "action": "purged", "freed_bytes": 1u64 << 30}),
            ],
            &[
                json!({"name": "web/nightly", "reason": "pinned"}),
                json!({"name": "web/legacy-7", "reason": "used 2d ago, inside min_age 3d"}),
            ],
            now,
        );
        let expected = format!(
            "fleetq: host-a needs disk: 3.2 GiB free, below the 15.0 GiB floor; 11.8 GiB more needed

# fleetq NEEDS-DISK: host-a

- host: host-a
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
| web/nightly | lane | pane=nightly | 31.0 GiB | 0s | live, pinned |
| web/legacy-7 | adopted | unknown | 12.0 GiB | 2d | live |
| cache/0123abcd | cache | pane=build | not measured | 1d | live |

1 archives take 3.0 GiB (budget 20.0 GiB).

## What GC did

- archived web/idle: 9.0 GiB freed
- purged web/old@20261101T000000Z: 1.0 GiB freed

## What GC could not evict

- web/nightly: pinned
- web/legacy-7: used 2d ago, inside min_age 3d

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
    fn gc_purges_only_archives_that_hold_no_work_oldest_first() {
        let f = Fixture::new();
        let (base, tip) = repo_cache(&f);
        let nothing = || Holds::Nothing(base.clone(), tip.clone());
        // Every lane is live again: what the registry says about a lane decides nothing.
        let work = add_archive(&f, "demo/one", "a", 40, Holds::Work);
        let old = add_archive(&f, "demo/one", "b", 35, nothing());
        let unrecorded = add_archive(&f, "demo/two", "c", 20, Holds::Unrecorded);
        let over = add_archive(&f, "demo/two", "d", 10, nothing());
        let lost = "0123456789012345678901234567890123456789".to_string();
        let uncached = add_archive(&f, "demo/two", "e", 8, Holds::Nothing(base.clone(), lost));
        let young = add_archive(&f, "demo/two", "g", 1, nothing());
        add_archive(&f, "demo/kept", "p", 9, nothing());
        for name in ["demo/one", "demo/two", "demo/kept"] {
            f.add(name, Kind::Lane, "pane=a", 0);
        }
        set(&f, "demo/kept", |w| w.pinned = true);
        let mut p = policy();
        p.archive_max_age_ms = 30 * DAY;
        p.archive_budget = MIB;
        let run = f.gc(&p, &[], false);
        // `b` for its age, then `d`, the oldest left that holds nothing, for the budget.
        assert_eq!(
            names(&run["archives_purged"]),
            ["demo/one@b", "demo/two@d"],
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
        assert!(!old.exists() && !over.exists());
        // Past the age and over the budget, and still there: each may be the only copy.
        assert!(work.exists() && unrecorded.exists() && uncached.exists() && young.exists());
        assert_eq!(
            reason(&run, "demo/one@a"),
            "it holds uncommitted work (120 bytes of changes, 2 untracked or result files): \
             restore it, or purge it by name"
        );
        assert!(reason(&run, "demo/two@c").starts_with("it may hold uncommitted work"));
        assert_eq!(
            reason(&run, "demo/two@e"),
            "it holds commits no repo cache on this host has: restore it, or purge it by name"
        );
        assert_eq!(reason(&run, "demo/two@g"), "made 1d ago, inside min_age 3d");
        assert_eq!(reason(&run, "demo/kept@p"), "pinned");
    }

    #[test]
    fn a_pinned_workspaces_archives_do_not_count_against_the_budget() {
        let f = Fixture::new();
        let (base, tip) = repo_cache(&f);
        let nothing = || Holds::Nothing(base.clone(), tip.clone());
        add_archive(&f, "demo/kept", "p1", 10, nothing());
        add_archive(&f, "demo/kept", "p2", 9, nothing());
        // GC could purge this one, and would if the pinned ones counted.
        let spare = add_archive(&f, "demo/two", "s", 10, nothing());
        for name in ["demo/two", "demo/kept"] {
            f.add(name, Kind::Lane, "pane=a", 0);
        }
        set(&f, "demo/kept", |w| w.pinned = true);
        let mut p = policy();
        // The pinned archives alone are over this; the one unpinned archive is within it.
        p.archive_budget = MIB;
        let run = f.gc(&p, &[], false);
        assert_eq!(run["archives_purged"], json!([]), "{run}");
        assert!(spare.exists());
    }

    #[test]
    fn gc_never_purges_the_archive_it_made_and_stops_archiving_when_the_budget_is_full() {
        let f = Fixture::new();
        let first = f.add("demo/first", Kind::Lane, "pane=a", 30);
        let second = f.add("demo/second", Kind::Lane, "pane=a", 20);
        f.free.store(0, Ordering::SeqCst);
        let mut p = policy();
        // Any archive at all is over this budget.
        p.archive_budget = 1;
        p.floor = Some(MIB);
        let run = f.gc(&p, &[], false);
        assert_eq!(names(&run["evicted"]), ["demo/first"], "{run}");
        assert_eq!(run["archives_purged"], json!([]), "{run}");
        assert!(!first.exists() && second.exists());
        assert!(
            reason(&run, "demo/second").contains("archive budget is full"),
            "{run}"
        );
        // Run after run, over the budget and past every age: the archive holds commits
        // that are in no cache, so it stays and the lane can be restored.
        p.archive_max_age_ms = 0;
        p.min_age_ms = 0;
        let run = f.gc(&p, &[], false);
        assert_eq!(run["archives_purged"], json!([]), "{run}");
        let registry = f.store.load().unwrap();
        let State::Archived { archive } = &registry.workspaces["demo/first"].state else {
            panic!("demo/first lost its archive: {registry:?}");
        };
        assert!(f.store.archive_file(archive).exists());
        assert!(second.exists());
        // The notice says why GC is stuck.
        let text = std::fs::read_to_string(&f.host.notice).unwrap();
        assert!(text.contains("archive budget is full"), "{text}");
        assert!(
            text.contains("demo/first@")
                && text.contains("it holds commits no repo cache on this host has"),
            "{text}"
        );
    }

    #[test]
    fn a_workspace_used_while_gc_runs_is_spared() {
        let mut f = Fixture::new();
        f.add("cache/first", Kind::Cache, "pane=a", 20);
        let lane = f.add("demo/next", Kind::Lane, "pane=a", 10);
        // A job uses the lane while GC is busy with the cache: seen by the free-disk
        // probe that follows the first eviction.
        let (store, probes) = (f.store.clone(), Arc::new(AtomicU64::new(0)));
        f.host.free = Box::new(move || {
            if probes.fetch_add(1, Ordering::SeqCst) == 2 {
                store.update(|r| {
                    r.workspaces.get_mut("demo/next").unwrap().last_used_ms = wall_ms();
                    Ok(())
                })?;
            }
            Ok(0)
        });
        let run = f.gc(&policy(), &[], false);
        assert_eq!(names(&run["evicted"]), ["cache/first"], "{run}");
        assert_eq!(reason(&run, "demo/next"), "used 0s ago, inside min_age 3d");
        assert!(lane.exists());
    }

    #[test]
    fn a_pin_that_lands_while_gc_waits_for_an_archive_is_honoured() {
        let f = Fixture::new();
        let (base, tip) = repo_cache(&f);
        let file = add_archive(&f, "demo/two", "old", 40, Holds::Nothing(base, tip));
        f.add("demo/two", Kind::Lane, "pane=a", 0);
        // GC decides to purge, then waits for the registry lock held here.
        let registry = flock(&f.store.root().join(REGISTRY_LOCK), libc::LOCK_EX)
            .unwrap()
            .unwrap();
        let (store, notice) = (f.store.clone(), f.host.notice.clone());
        let gc = std::thread::spawn(move || {
            let host = Host {
                free: Box::new(|| Ok(u64::MAX)),
                device: Box::new(|_| Some(1)),
                notice,
            };
            let call = Call {
                op: Op::Gc {
                    dry_run: false,
                    scheduled: false,
                },
                held: Vec::new(),
                env: Default::default(),
                policy: policy(),
            };
            run(&store, &call, false, &host).unwrap()
        });
        std::thread::sleep(std::time::Duration::from_millis(400));
        let mut pinned = f.store.load().unwrap();
        pinned.workspaces.get_mut("demo/two").unwrap().pinned = true;
        crate::native::atomic_json(&f.store.root().join(REGISTRY), &pinned).unwrap();
        drop(registry);
        let run = gc.join().unwrap();
        assert_eq!(run["archives_purged"], json!([]), "{run}");
        assert_eq!(reason(&run, "demo/two@old"), "pinned");
        assert!(file.exists());
    }

    #[test]
    fn gc_stops_once_what_it_freed_covers_the_shortfall_even_if_free_disk_does_not_rise() {
        let f = Fixture::new();
        let caches: Vec<PathBuf> = ["a", "b", "c"]
            .iter()
            .enumerate()
            .map(|(i, n)| f.add(&format!("cache/{n}"), Kind::Cache, "pane=a", 30 - i as u64))
            .collect();
        let mut p = policy();
        p.high_water = 100 * MIB;
        // 3 MiB short, and the figure never moves (a volume snapshot keeps the blocks).
        f.free.store(p.high_water - 3 * MIB, Ordering::SeqCst);
        let run = f.gc(&p, &[], false);
        assert_eq!(names(&run["evicted"]), ["cache/a", "cache/b"], "{run}");
        assert!(caches[2].exists(), "GC went on past the shortfall");
    }

    #[test]
    fn a_workspace_on_another_volume_is_spared() {
        let mut f = Fixture::new();
        let far = f.add("demo/elsewhere", Kind::Lane, "pane=a", 30);
        let near = f.add("demo/here", Kind::Lane, "pane=a", 20);
        f.host.device = Box::new(|path| Some(u64::from(path.ends_with("elsewhere"))));
        f.free.store(0, Ordering::SeqCst);
        let run = f.gc(&policy(), &[], false);
        assert_eq!(names(&run["evicted"]), ["demo/here"], "{run}");
        assert!(reason(&run, "demo/elsewhere").starts_with("on another volume"));
        assert!(far.exists() && !near.exists());
    }

    #[test]
    fn one_gc_runs_on_a_root_at_a_time() {
        let f = Fixture::new();
        let cache = f.add("cache/idle", Kind::Cache, "pane=a", 30);
        f.free.store(0, Ordering::SeqCst);
        let running = flock(&f.store.root().join(GC_LOCK), libc::LOCK_EX | libc::LOCK_NB)
            .unwrap()
            .unwrap();
        let call = Call {
            op: Op::Gc {
                dry_run: false,
                scheduled: false,
            },
            held: Vec::new(),
            env: Default::default(),
            policy: policy(),
        };
        let second = run(&f.store, &call, false, &f.host);
        assert_eq!(
            second.unwrap_err().to_string(),
            "GC is already running on this host"
        );
        assert!(cache.exists());
        // A dry run only looks, so it need not wait.
        assert_eq!(
            names(&f.gc(&policy(), &[], true)["evicted"]),
            ["cache/idle"]
        );
        drop(running);
        assert_eq!(
            names(&f.gc(&policy(), &[], false)["evicted"]),
            ["cache/idle"]
        );
    }

    #[test]
    fn a_run_reports_what_it_did_when_the_notice_or_the_probe_fails() {
        let mut f = Fixture::new();
        let cache = f.add("cache/idle", Kind::Cache, "pane=a", 30);
        f.add("cache/kept", Kind::Cache, "pane=a", 20);
        set(&f, "cache/kept", |w| w.pinned = true);
        // The notice cannot be written (its directory is a file), and the probe fails
        // after its first answer: what a full disk does.
        std::fs::create_dir_all(f.top.join("home")).unwrap();
        std::fs::write(f.top.join("home/fleetq"), "").unwrap();
        let probes = AtomicU64::new(0);
        f.host.free = Box::new(move || match probes.fetch_add(1, Ordering::SeqCst) {
            0 => Ok(0),
            _ => anyhow::bail!("statvfs: input/output error"),
        });
        let mut p = policy();
        p.floor = Some(MIB);
        let run = f.gc(&p, &[], false);
        assert_eq!(names(&run["evicted"]), ["cache/idle"], "{run}");
        assert!(!cache.exists());
        assert_eq!(run["notice"], "failed");
        let errors: Vec<&str> = run["errors"]
            .as_array()
            .unwrap()
            .iter()
            .map(|e| e.as_str().unwrap())
            .collect();
        assert!(
            errors.iter().any(|e| e.starts_with("reading free disk")),
            "{errors:?}"
        );
        assert!(
            errors
                .iter()
                .any(|e| e.starts_with("the NEEDS-DISK notice")),
            "{errors:?}"
        );
    }

    #[test]
    fn an_interrupted_eviction_is_archived_not_live_and_the_next_run_finishes_it() {
        let f = Fixture::new();
        let lane = f.add("demo/idle", Kind::Lane, "pane=a", 30);
        let w = f.store.load().unwrap().workspaces["demo/idle"].clone();
        // The lane's directory cannot be unlinked: the removal fails part way.
        let parent = lane.parent().unwrap();
        let locked = std::fs::Permissions::from_mode(0o555);
        std::fs::set_permissions(parent, locked).unwrap();
        let failed = archive_lane(&f.store, &w, &policy(), false);
        std::fs::set_permissions(parent, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert!(failed.is_err());
        let now = f.store.load().unwrap().workspaces["demo/idle"].clone();
        assert!(
            matches!(now.state, State::Archived { .. }) && now.removing,
            "a half-removed lane must not read as live: {now:?}"
        );
        assert!(lane.exists());
        f.gc(&policy(), &[], false);
        assert!(!lane.exists(), "the next run finishes the removal");
        assert!(!f.store.load().unwrap().workspaces["demo/idle"].removing);
        // A process working in what is left keeps it, and that does not stop the others.
        let half_evicted = |name: &str| {
            let path = f.add(name, Kind::Lane, "pane=a", 30);
            let w = f.store.load().unwrap().workspaces[name].clone();
            let made = archive::create(&f.store, &w).unwrap();
            f.store
                .update(|r| {
                    r.archives.insert(made.key.clone(), made.record.clone());
                    let w = r.workspaces.get_mut(name).unwrap();
                    w.state = State::Archived {
                        archive: made.key.clone(),
                    };
                    w.removing = true;
                    Ok(())
                })
                .unwrap();
            path
        };
        let (entered, plain) = (half_evicted("demo/a-entered"), half_evicted("demo/b-plain"));
        let mut sleeper = std::process::Command::new("sleep")
            .arg("30")
            .current_dir(&entered)
            .spawn()
            .unwrap();
        std::thread::sleep(std::time::Duration::from_millis(200));
        let run = f.gc(&policy(), &[], false);
        sleeper.kill().unwrap();
        sleeper.wait().unwrap();
        assert!(
            entered.exists(),
            "a leftover a process works in was removed"
        );
        assert!(!plain.exists(), "one stuck removal stopped the next");
        assert!(
            run["errors"][0]
                .as_str()
                .unwrap()
                .starts_with("finishing the eviction of demo/a-entered: in use: process"),
            "{run}"
        );
        // Without the mark, a directory at an archived lane's path is someone's: it stays.
        std::fs::create_dir_all(lane.join("theirs")).unwrap();
        f.gc(&policy(), &[], false);
        assert!(lane.join("theirs").exists());
    }

    #[test]
    fn an_adopted_lane_someone_still_edits_is_spared() {
        let f = Fixture::new();
        // Registered long ago and never used through fleetq, but a file in it is new.
        let edited = f.add("demo/edited", Kind::Adopted, UNKNOWN_OWNER, 60);
        let idle = f.add("demo/idle", Kind::Adopted, UNKNOWN_OWNER, 60);
        std::fs::create_dir_all(edited.join("src")).unwrap();
        std::fs::write(edited.join("src/wip.rs"), "").unwrap();
        backdate(&edited, wall_ms() - 60 * DAY);
        set_modified(&edited.join("src/wip.rs"), wall_ms() - 2 * DAY);
        f.free.store(0, Ordering::SeqCst);
        let run = f.gc(&policy(), &[], false);
        assert_eq!(names(&run["evicted"]), ["demo/idle"], "{run}");
        assert_eq!(
            reason(&run, "demo/edited"),
            "a file in it changed 2d ago, inside adopted_min_age 14d"
        );
        assert!(edited.exists() && !idle.exists());
        // What the look found is the lane's last use now, so the next run need not look.
        let noted = f.store.load().unwrap().workspaces["demo/edited"].last_used_ms;
        assert_eq!(noted, modified(&edited.join("src/wip.rs")).unwrap());
        let run = f.gc(&policy(), &[], false);
        assert_eq!(
            reason(&run, "demo/edited"),
            "used 2d ago, inside adopted_min_age 14d"
        );
    }

    #[test]
    fn the_cheap_rules_come_before_the_look_through_a_lanes_files() {
        let f = Fixture::new();
        let edited = f.add("demo/edited", Kind::Adopted, UNKNOWN_OWNER, 60);
        std::fs::write(edited.join("wip.rs"), "").unwrap();
        add_archive(&f, "demo/other", "a", 10, Holds::Work);
        f.free.store(0, Ordering::SeqCst);
        let mut p = policy();
        p.archive_budget = 1;
        // The full budget already decides it: the lane's files are not looked at.
        let run = f.gc(&p, &[], false);
        assert!(
            reason(&run, "demo/edited").contains("archive budget is full"),
            "{run}"
        );
    }

    #[test]
    fn a_lane_too_large_to_look_through_is_not_taken_for_idle() {
        let f = Fixture::new();
        let lane = f.add("demo/big", Kind::Adopted, UNKNOWN_OWNER, 60);
        for i in 0..6 {
            std::fs::write(lane.join(format!("file-{i}")), "").unwrap();
        }
        // Built or installed trees are not written by hand: their times say nothing.
        std::fs::create_dir_all(lane.join("target/debug")).unwrap();
        std::fs::write(lane.join("target/debug/out"), "").unwrap();
        std::fs::create_dir_all(lane.join(".venv")).unwrap();
        std::fs::write(lane.join(".venv/bin"), "").unwrap();
        backdate(&lane, wall_ms() - 60 * DAY);
        let old = modified(&lane).unwrap();
        set_modified(&lane.join("target/debug/out"), wall_ms());
        set_modified(&lane.join(".venv/bin"), wall_ms());
        assert_eq!(newest_change(&lane, WALK_LIMIT), Some(old));
        // Past the limit there is no answer, and no answer is not "idle".
        assert_eq!(newest_change(&lane, 3), None);
    }

    #[test]
    fn a_kind_from_a_newer_fleetq_is_kept_and_never_evicted() {
        let f = Fixture::new();
        let path = f.add("demo/odd", Kind::Lane, "pane=a", 30);
        let file = f.store.root().join(REGISTRY);
        let text = std::fs::read_to_string(&file)
            .unwrap()
            .replace("\"kind\":\"lane\"", "\"kind\":\"snapshot\"");
        std::fs::write(&file, text).unwrap();
        assert_eq!(
            f.store.load().unwrap().workspaces["demo/odd"].kind,
            Kind::Unknown("snapshot")
        );
        // Written back, the registry still says what the newer fleetq wrote.
        set(&f, "demo/odd", |w| w.pinned = false);
        set(&f, "demo/odd", |w| w.last_used_ms -= 1);
        assert!(std::fs::read_to_string(&file)
            .unwrap()
            .contains("\"kind\":\"snapshot\""));
        f.free.store(0, Ordering::SeqCst);
        let run = f.gc(&policy(), &[], false);
        assert_eq!(reason(&run, "demo/odd"), "a kind this fleetq does not know");
        assert!(path.exists());
    }

    #[test]
    fn a_checkout_with_linked_worktrees_is_in_use() {
        let f = Fixture::new();
        let lane = f.add("demo/main", Kind::Lane, "pane=a", 30);
        sh(&lane, "git worktree add -q ../main-wt HEAD 2>/dev/null");
        backdate(&lane, wall_ms() - 30 * DAY);
        f.free.store(0, Ordering::SeqCst);
        let run = f.gc(&policy(), &[], false);
        assert_eq!(
            reason(&run, "demo/main"),
            "in use: it has linked git worktrees"
        );
        assert!(lane.exists());
    }

    /// A legacy lane root under a home: lanes `a` and `b` (git checkouts), `c` (no git),
    /// and a symlink to a checkout outside the root.
    fn legacy(f: &Fixture) -> PathBuf {
        let root = f.top.join("home/legacy");
        for lane in ["a", "b"] {
            std::fs::create_dir_all(root.join(lane)).unwrap();
            sh(
                &root.join(lane),
                "git init -q -b main . && echo x > tracked && git add -A && git commit -qm base",
            );
        }
        std::fs::create_dir_all(root.join("c")).unwrap();
        std::fs::create_dir_all(f.top.join("outside/secret/.git")).unwrap();
        std::os::unix::fs::symlink(f.top.join("outside/secret"), root.join("link")).unwrap();
        root
    }
    fn try_set_modified(path: &Path, ms: u64) -> std::io::Result<()> {
        std::fs::File::open(path)?
            .set_modified(std::time::UNIX_EPOCH + std::time::Duration::from_millis(ms))
    }
    /// For a file the test names: it must be there.
    fn set_modified(path: &Path, ms: u64) {
        try_set_modified(path, ms).unwrap();
    }
    fn adopt_dir(
        f: &Fixture,
        dir: &str,
        held: &[String],
        dry_run: bool,
        force: bool,
    ) -> Result<Value> {
        adopt(
            &f.store,
            held,
            &Adoption {
                home: &f.top.join("home"),
                dir,
                repo: "web",
                setup: &["bun install".to_string()],
                results: &[".eval-artifacts".to_string()],
                roots: &BTreeMap::from([
                    ("web".to_string(), "legacy".to_string()),
                    ("eval".to_string(), "~/eval-lanes/".to_string()),
                ]),
                dry_run,
                force,
            },
        )
    }
    fn adopt_in(f: &Fixture, held: &[String], dry_run: bool) -> Value {
        adopt_dir(f, "legacy", held, dry_run, false).unwrap()
    }

    #[test]
    fn adopt_registers_the_lanes_the_registry_lacks_once_and_reads_nothing_outside() {
        let f = Fixture::new();
        let root = legacy(&f);
        let day_ago = wall_ms() / 1000 * 1000 - DAY;
        // An edit deep in the lane is newer than the directory, HEAD and the index.
        std::fs::create_dir_all(root.join("a/src/deep")).unwrap();
        std::fs::write(root.join("a/src/deep/wip.rs"), "").unwrap();
        backdate(&root.join("a"), day_ago - 9 * DAY);
        set_modified(&root.join("a/.git/HEAD"), day_ago - 5 * DAY);
        set_modified(&root.join("a/.git/index"), day_ago - 2 * DAY);
        set_modified(&root.join("a/src/deep/wip.rs"), day_ago);
        // fleetq already tracks `b`, under its own name and owner.
        let tracked = Workspace {
            name: "web/night".into(),
            kind: Kind::Lane,
            path: root.join("b").to_string_lossy().into_owned(),
            repo: None,
            owner: "pane=night".into(),
            size_bytes: None,
            measured_at_ms: None,
            last_used_ms: 42,
            pinned: false,
            state: State::Live,
            removing: false,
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
        assert_eq!(names(&preview["adopted"]), ["web/a"], "{preview}");
        assert_eq!(
            std::fs::read(f.store.root().join(REGISTRY)).unwrap(),
            before
        );

        let done = adopt_in(&f, &[], false);
        assert_eq!(names(&done["adopted"]), ["web/a"], "{done}");
        assert_eq!(done["kept"][0]["name"], "web/b");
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
        let a = &registry.workspaces["web/a"];
        assert_eq!(
            (a.kind, a.owner.as_str(), a.pinned),
            (Kind::Adopted, UNKNOWN_OWNER, false)
        );
        assert_eq!(
            a.last_used_ms, day_ago,
            "the newest of the dir, HEAD, the index and the lane's files"
        );
        assert_eq!(a.results, [".eval-artifacts"]);
        assert_eq!(registry.workspaces["web/night"], tracked);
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
        // A third lane nothing uses: GC is able to archive these lanes, and does this one.
        std::fs::create_dir_all(root.join("idle")).unwrap();
        sh(
            &root.join("idle"),
            "git init -q -b main . && echo x > tracked && git add -A && git commit -qm base",
        );
        backdate(&root, wall_ms() - 20 * DAY);
        let mut sleeper = std::process::Command::new("sleep")
            .arg("30")
            .current_dir(root.join("a"))
            .spawn()
            .unwrap();
        std::thread::sleep(std::time::Duration::from_millis(200));
        let done = adopt_in(&f, &["web/b".to_string()], false);
        sleeper.kill().unwrap();
        sleeper.wait().unwrap();
        assert_eq!(
            names(&done["adopted"]),
            ["web/a", "web/b", "web/idle"],
            "{done}"
        );
        assert!(done["adopted"][0]["pinned_because"]
            .as_str()
            .unwrap()
            .contains("working directory inside"));
        assert_eq!(
            done["adopted"][1]["pinned_because"],
            "in use: a job the daemon keeps uses it"
        );
        assert_eq!(done["adopted"][2]["pinned"], false);
        f.free.store(0, Ordering::SeqCst);
        let run = f.gc(&policy(), &[], false);
        assert_eq!(names(&run["evicted"]), ["web/idle"], "{run}");
        assert_eq!(reason(&run, "web/a"), "pinned");
        assert_eq!(reason(&run, "web/b"), "pinned");
        assert!(root.join("a").exists() && root.join("b").exists() && !root.join("idle").exists());
    }

    #[test]
    fn adopt_refuses_a_directory_that_holds_the_home_or_the_fleetq_root() {
        let f = Fixture::new();
        legacy(&f);
        // The home itself, the fleetq root, and their common parent.
        for dir in [".", "../root", ".."] {
            let refused = adopt_dir(&f, dir, &[], false, false)
                .unwrap_err()
                .to_string();
            assert!(refused.contains("is not a lane root"), "{dir}: {refused}");
        }
        assert!(f.store.load().unwrap().workspaces.is_empty());
        let forced = adopt_dir(&f, ".", &[], true, true).unwrap();
        assert_eq!(forced["dry_run"], true);
    }

    #[test]
    fn only_the_repos_own_lane_root_is_adopted_without_force() {
        let f = Fixture::new();
        legacy(&f);
        for dir in ["eval-lanes", "projects"] {
            std::fs::create_dir_all(f.top.join("home").join(dir)).unwrap();
        }
        let refused = |dir: &str| {
            adopt_dir(&f, dir, &[], true, false)
                .unwrap_err()
                .to_string()
        };
        assert_eq!(
            refused("eval-lanes"),
            "eval-lanes is the lanes.root of repo eval, not web: adopt it with --repo eval"
        );
        assert_eq!(
            refused("projects"),
            "projects is not the lanes.root of repo web (legacy); --force adopts it anyway"
        );
        assert!(adopt_dir(&f, "projects", &[], true, true).is_ok());
        // The same place, however it is written.
        let absolute = f.top.join("home/legacy");
        for dir in ["legacy", "~/legacy/", absolute.to_str().unwrap()] {
            let done = adopt_dir(&f, dir, &[], true, false).unwrap();
            assert_eq!(names(&done["adopted"]), ["web/a", "web/b"], "{dir}");
        }
    }

    #[test]
    fn two_directories_that_make_one_name_are_not_both_adopted() {
        let f = Fixture::new();
        let root = f.top.join("home/legacy");
        for lane in ["a b", "a_b"] {
            std::fs::create_dir_all(root.join(lane).join(".git")).unwrap();
        }
        let done = adopt_in(&f, &[], false);
        assert_eq!(names(&done["adopted"]), ["web/a_b"], "{done}");
        assert!(
            done["skipped"][0]["reason"]
                .as_str()
                .unwrap()
                .contains("already taken"),
            "{done}"
        );
        assert!(f.store.load().unwrap().workspaces["web/a_b"]
            .path
            .ends_with("a b"));
    }
}
