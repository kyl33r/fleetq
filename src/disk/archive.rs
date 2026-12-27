//! Evicting a lane archives it: `<root>/archives/<name>-<time>.tar.zst` holds what the
//! working copy had that nothing else can rebuild.
//!
//! - `manifest.json`: HEAD, branch, refs, the owner, the repo setup to rerun, what was
//!   skipped, and the ignored paths that were dropped (names only).
//! - `repo.bundle`: the commits the host's repo cache lacks. The commits it builds on are
//!   kept alive in the cache by refs under the manifest's `anchor`.
//! - `diff.patch`: `git diff --binary HEAD`.
//! - `files/`: untracked, non-ignored files up to a total size cap, and the workspace's
//!   result paths in full.
//!
//! Ignored files (`node_modules`, `dist`, build caches) are never read.

use super::{Archive, Content, Store, Workspace};
use crate::model::wall_ms;
use anyhow::{ensure, Context, Result};
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    fs::File,
    io::{Read, Write},
    path::{Component, Path, PathBuf},
    process::{Command, Stdio},
};

/// Untracked files are archived up to this many bytes in total; the rest are listed.
pub const UNTRACKED_CAP: u64 = 64 << 20;
/// Ignored paths named in the manifest; more are only counted.
const IGNORED_LISTED: usize = 2000;
const MANIFEST: &str = "manifest.json";
const BUNDLE: &str = "repo.bundle";
const DIFF: &str = "diff.patch";
const FILES: &str = "files";

/// The diff an archive stores and a restore must reproduce. Full blob ids and fixed
/// prefixes keep it the same text in any clone.
const DIFF_ARGS: &[&str] = &[
    "diff",
    "--binary",
    "--full-index",
    "--no-ext-diff",
    "--no-textconv",
    "--no-renames",
    "--src-prefix=a/",
    "--dst-prefix=b/",
    "HEAD",
];

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Skipped {
    pub path: String,
    pub bytes: u64,
    pub reason: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct Manifest {
    pub workspace: String,
    pub path: String,
    pub owner: String,
    #[serde(default)]
    pub repo: Option<String>,
    pub created_ms: u64,
    pub head: String,
    /// The branch HEAD was on; `None` for a detached HEAD.
    #[serde(default)]
    pub branch: Option<String>,
    pub refs: BTreeMap<String, String>,
    #[serde(default)]
    pub base: Option<String>,
    #[serde(default)]
    pub anchor: Option<String>,
    pub bundle: bool,
    /// Untracked files archived under `files/`.
    pub files: usize,
    /// Untracked files left out, each with why.
    pub skipped: Vec<Skipped>,
    /// Result paths archived in full.
    pub results: Vec<String>,
    /// Ignored paths that were dropped, by name.
    pub ignored: Vec<String>,
    /// Ignored paths beyond those listed.
    pub ignored_more: usize,
    /// The repo's setup steps, rerun after a restore.
    pub setup: Vec<String>,
}

fn git(dir: &Path, args: &[&str], input: Option<&[u8]>) -> Result<Vec<u8>> {
    let mut child = Command::new("git")
        // Looking at a checkout must not take its index.lock to save a refreshed index:
        // a check, a dry run included, would then get in the way of whoever works there.
        .arg("--no-optional-locks")
        .arg("-C")
        .arg(dir)
        .args(args)
        .stdin(if input.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .context("start git")?;
    let mut stdin = child.stdin.take();
    let out = std::thread::scope(|scope| {
        // Fed from a second thread, so a child that answers while it reads cannot block.
        scope.spawn(move || {
            if let (Some(mut pipe), Some(bytes)) = (stdin.take(), input) {
                let _ = pipe.write_all(bytes);
            }
        });
        child.wait_with_output()
    })?;
    ensure!(
        out.status.success(),
        "git {} in {}: {}",
        args.join(" "),
        dir.display(),
        String::from_utf8_lossy(&out.stderr).trim()
    );
    Ok(out.stdout)
}
fn text(bytes: Vec<u8>) -> String {
    String::from_utf8_lossy(&bytes).trim().to_string()
}
fn lines(bytes: &[u8]) -> Vec<String> {
    String::from_utf8_lossy(bytes)
        .lines()
        .map(str::to_string)
        .filter(|l| !l.is_empty())
        .collect()
}
/// NUL-separated paths from `git ls-files -z`, byte for byte: a file name need not be UTF-8.
fn paths(bytes: &[u8]) -> Vec<PathBuf> {
    use std::os::unix::ffi::OsStrExt;
    bytes
        .split(|b| *b == 0)
        .filter(|p| !p.is_empty())
        .map(|p| PathBuf::from(std::ffi::OsStr::from_bytes(p)))
        .collect()
}
fn shown(path: &Path) -> String {
    path.to_string_lossy().into_owned()
}
/// Whether a directory above `rel` inside `base` is a symlink: a path through it leads
/// outside `base`.
fn under_symlink(base: &Path, rel: &Path) -> bool {
    rel.ancestors()
        .skip(1)
        .filter(|a| !a.as_os_str().is_empty())
        .any(|a| std::fs::symlink_metadata(base.join(a)).is_ok_and(|m| m.is_symlink()))
}
/// Create `dir` and its missing parents for this user only: archives hold a workspace's
/// diff and untracked files.
fn private_dirs(dir: &Path) -> Result<()> {
    std::os::unix::fs::DirBuilderExt::mode(std::fs::DirBuilder::new().recursive(true), 0o700)
        .create(dir)
        .with_context(|| format!("create {}", dir.display()))
}

/// Of `ids`, the commits (or tags) the repository in `dir` has.
pub(super) fn present(dir: &Path, ids: &BTreeSet<String>) -> Result<BTreeSet<String>> {
    if ids.is_empty() {
        return Ok(BTreeSet::new());
    }
    let input = ids.iter().map(|s| format!("{s}\n")).collect::<String>();
    let out = git(dir, &["cat-file", "--batch-check"], Some(input.as_bytes()))?;
    Ok(lines(&out)
        .iter()
        .filter_map(|l| {
            let mut parts = l.split(' ');
            let (id, kind) = (parts.next()?, parts.next()?);
            matches!(kind, "commit" | "tag").then(|| id.to_string())
        })
        .collect())
}

/// The host repo cache `lane` was cloned from, when it is one of this root's caches.
pub(super) fn cache_of(store: &Store, lane: &Path) -> Option<PathBuf> {
    let url = text(git(lane, &["config", "--get", "remote.origin.url"], None).ok()?);
    let cache = std::fs::canonicalize(url).ok()?;
    (cache.parent()? == store.root().join("repos")).then_some(cache)
}

fn stamp(ms: u64) -> String {
    let at = std::time::UNIX_EPOCH + std::time::Duration::from_secs(ms / 1000);
    humantime::format_rfc3339_seconds(at)
        .to_string()
        .replace(['-', ':'], "")
}

/// Every file and symlink under `path` (itself included when it is one), relative to `base`.
fn files_under(base: &Path, path: &Path, out: &mut BTreeSet<PathBuf>) {
    let Ok(meta) = std::fs::symlink_metadata(path) else {
        return;
    };
    if meta.is_dir() {
        for entry in std::fs::read_dir(path).into_iter().flatten().flatten() {
            files_under(base, &entry.path(), out);
        }
    } else if let Ok(rel) = path.strip_prefix(base) {
        out.insert(rel.to_path_buf());
    }
}

/// The refs fleetq itself writes into a repo cache: `refs/fleetq/<job>` for the commit a
/// job was sent with (the caller's repository has it), and under `refs/fleetq-archive/`
/// what archives keep alive. Any other ref was pushed there by someone working in a lane.
const JOB_REFS: &str = "refs/fleetq/";
const ANCHOR_REFS: &str = "refs/fleetq-archive/";

/// The refs in `cache` that fleetq did not write. A cache with such refs holds work that
/// may exist nowhere else, so it is not something to delete and make again.
///
/// When the refs of what looks like a repository cannot be read (a damaged packed-refs,
/// git refusing the directory, no git at all) that is an error, not "none": the caller
/// must keep the cache. Only a directory with no `HEAD`, `objects` or `refs` has no refs.
pub fn foreign_refs(cache: &Path) -> Result<Vec<String>> {
    match git(cache, &["for-each-ref", "--format=%(refname)"], None) {
        Ok(out) => Ok(lines(&out)
            .into_iter()
            .filter(|r| !r.starts_with(JOB_REFS) && !r.starts_with(ANCHOR_REFS))
            .collect()),
        Err(e)
            if ["HEAD", "objects", "refs"]
                .iter()
                .any(|p| cache.join(p).exists()) =>
        {
            Err(e.context("its refs could not be read"))
        }
        Err(_) => Ok(Vec::new()),
    }
}

/// Whether every one of `tips` is a commit reachable from a job ref in `cache`: a commit
/// the caller's repository has. Reachable, not merely present: an object kept alive only
/// by an archive's own anchor, or by a ref someone pushed, does not count.
pub(super) fn covered(cache: &Path, tips: &BTreeSet<String>) -> bool {
    if tips.is_empty() {
        return false;
    }
    let input: String = tips.iter().map(|t| format!("{t}\n")).collect();
    let all_commits = git(
        cache,
        &["cat-file", "--batch-check"],
        Some(input.as_bytes()),
    )
    .is_ok_and(|out| {
        let kinds = lines(&out);
        kinds.len() == tips.len() && kinds.iter().all(|l| l.split(' ').nth(1) == Some("commit"))
    });
    all_commits
        && git(
            cache,
            &["rev-list", "--stdin", "--not", "--glob=refs/fleetq/*"],
            Some(input.as_bytes()),
        )
        .is_ok_and(|beyond| beyond.is_empty())
}

/// Names of ignored paths that are built or installed, never written by hand: dropping
/// them loses nothing.
const BULK: &[&str] = &[
    "node_modules",
    "target",
    "dist",
    "build",
    ".venv",
    ".next",
    "__pycache__",
    ".pytest_cache",
    ".mypy_cache",
    ".ruff_cache",
    ".turbo",
    ".eslintcache",
    ".DS_Store",
];

/// What an archive of the lane `w` would leave out: work that would be gone with the
/// working copy. Unattended eviction spares a lane with any; `fleetq clean <name>` goes
/// ahead and reports them.
pub fn gaps(store: &Store, w: &Workspace, cap: u64, bulk: &[String]) -> Result<Vec<String>> {
    let lane = Path::new(&w.path);
    let mut gaps: Vec<String> = plan(lane, w, cap)?
        .skipped
        .into_iter()
        .map(|s| format!("{} ({})", s.path, s.reason))
        .collect();
    // Ignored paths are never archived. Only recognised bulk may go without a word.
    let recognised = |p: &Path| {
        p.components().any(|c| {
            let name = c.as_os_str().to_string_lossy();
            BULK.contains(&name.as_ref())
                || bulk.iter().any(|b| *b == name)
                || name.ends_with(".pyc")
        })
    };
    for p in paths(&git(
        lane,
        &[
            "ls-files",
            "--others",
            "--ignored",
            "--exclude-standard",
            "--directory",
            "-z",
        ],
        None,
    )?) {
        if !w.results.iter().any(|r| p.starts_with(r)) && !recognised(&p) {
            gaps.push(format!("{} (ignored, so not archived)", shown(&p)));
        }
    }
    // Edits git is told not to look at are not in the diff.
    let unseen = lines(&git(lane, &["ls-files", "-v"], None)?)
        .iter()
        .filter(|l| l.starts_with(|c: char| c.is_ascii_lowercase() || c == 'S'))
        .count();
    if unseen > 0 {
        gaps.push(format!(
            "{unseen} tracked files marked skip-worktree or assume-unchanged (their edits are not in the diff)"
        ));
    }
    // A submodule is its own repository: its changes and commits are not in this one's diff.
    if lane.join(".gitmodules").exists() {
        match git(lane, &["submodule", "status", "--recursive"], None) {
            Ok(status) => {
                for line in lines(&status) {
                    let Some(sub) = line.get(1..).and_then(|l| l.split(' ').nth(1)) else {
                        continue;
                    };
                    if line.starts_with('-') {
                        continue;
                    }
                    let dir = lane.join(sub);
                    let dirty = git(&dir, &["status", "--porcelain"], None)
                        .map_or(true, |out| !out.is_empty());
                    let unpushed = git(
                        &dir,
                        &["rev-list", "-n", "1", "HEAD", "--not", "--remotes"],
                        None,
                    )
                    .map_or(true, |out| !out.is_empty());
                    if dirty || unpushed {
                        gaps.push(format!(
                            "submodule {sub} ({})",
                            if dirty {
                                "uncommitted changes"
                            } else {
                                "commits not on its remote"
                            }
                        ));
                    }
                }
            }
            Err(_) => gaps.push("submodules (their state could not be read)".into()),
        }
    }
    // Commits only the reflog still reaches are not in the bundle.
    let lost: BTreeSet<String> = lines(&git(
        lane,
        &["rev-list", "--reflog", "--not", "--all", "HEAD"],
        None,
    )?)
    .into_iter()
    .collect();
    if !lost.is_empty() && !cache_of(store, lane).is_some_and(|cache| covered(&cache, &lost)) {
        gaps.push(format!(
            "{} commits reachable only from the reflog (this does not pass with time: GC \
             never takes this lane)",
            lost.len()
        ));
    }
    Ok(gaps)
}

/// Which files an archive of `lane` takes, and which untracked files it leaves out.
struct Plan {
    /// Result files and the untracked files within the cap, relative to the lane.
    keep: BTreeSet<PathBuf>,
    skipped: Vec<Skipped>,
    /// How many of `keep` are untracked files.
    untracked: usize,
}

fn plan(lane: &Path, w: &Workspace, cap: u64) -> Result<Plan> {
    // Result paths first: they are archived whole, ignored or not.
    let mut results = BTreeSet::new();
    let mut skipped = Vec::new();
    for p in &w.results {
        // Through a symlink the path is outside the lane: not this workspace's to
        // archive, and a restore would write back through the link.
        if under_symlink(lane, Path::new(p)) {
            skipped.push(Skipped {
                path: p.clone(),
                bytes: 0,
                reason: "under a symlinked directory".into(),
            });
            continue;
        }
        files_under(lane, &lane.join(p), &mut results);
    }
    let mut keep: BTreeSet<PathBuf> = results.clone();
    let mut total = 0u64;
    let mut untracked = 0;
    for p in paths(&git(
        lane,
        &["ls-files", "--others", "--exclude-standard", "-z"],
        None,
    )?) {
        if keep.contains(&p) {
            continue;
        }
        let Ok(meta) = std::fs::symlink_metadata(lane.join(&p)) else {
            continue;
        };
        let skip = |reason: &str| Skipped {
            path: shown(&p),
            bytes: meta.len(),
            reason: reason.into(),
        };
        if meta.is_dir() {
            skipped.push(skip("a nested repository"));
        } else if !meta.is_file() && !meta.is_symlink() {
            skipped.push(skip("not a regular file"));
        } else if total + meta.len() > cap {
            skipped.push(skip(&format!(
                "over the {} MiB cap on untracked files",
                cap >> 20
            )));
        } else {
            total += meta.len();
            untracked += 1;
            keep.insert(p);
        }
    }
    Ok(Plan {
        keep,
        skipped,
        untracked,
    })
}

/// Archive the lane `w`. The working copy is left as it is; the caller removes it.
pub fn create(store: &Store, w: &Workspace) -> Result<Created> {
    create_capped(store, w, UNTRACKED_CAP)
}

/// A finished archive file, not yet in the registry.
pub struct Created {
    /// The file's path under `<root>/archives`.
    pub key: String,
    pub record: Archive,
    /// Keeps the repo cache the archive builds on from being cleaned. Hold it until the
    /// record is in the registry, which keeps the cache from then on.
    pub cache_hold: Option<File>,
}

pub fn create_capped(store: &Store, w: &Workspace, cap: u64) -> Result<Created> {
    let lane = Path::new(&w.path);
    ensure!(
        lane.join(".git").exists(),
        "{} is not a git checkout, so it cannot be archived; --purge deletes it",
        w.path
    );
    let head = text(
        git(
            lane,
            &["rev-parse", "--verify", "-q", "HEAD^{commit}"],
            None,
        )
        .context("no commit is checked out, so there is nothing to archive; --purge deletes it")?,
    );
    let branch = git(lane, &["symbolic-ref", "-q", "--short", "HEAD"], None)
        .ok()
        .map(text)
        .filter(|b| !b.is_empty());
    let refs: BTreeMap<String, String> = lines(&git(
        lane,
        &["for-each-ref", "--format=%(objectname) %(refname)"],
        None,
    )?)
    .iter()
    .filter_map(|l| l.split_once(' '))
    .filter(|(_, name)| !name.starts_with("refs/remotes/"))
    .map(|(id, name)| (name.to_string(), id.to_string()))
    .collect();
    let created_ms = wall_ms();
    let key = {
        let base = format!("{}-{}", w.name, stamp(created_ms));
        let mut key = format!("{base}.tar.zst");
        let mut n = 1;
        while store.archive_file(&key).exists() {
            n += 1;
            key = format!("{base}-{n}.tar.zst");
        }
        key
    };
    let file = store.archive_file(&key);
    private_dirs(file.parent().context("archive directory")?)?;
    let scratch = Scratch::new(&file)?;

    // The bundle: what HEAD and the refs reach that the cache's refs do not. The cache is
    // held while the archive is made; a cache that a clean holds is not built on, and the
    // bundle then carries everything.
    let (base, cache_hold) = match cache_of(store, lane) {
        Some(cache) => {
            let stem = cache.file_stem().and_then(|s| s.to_str()).unwrap_or("");
            match store.share(&super::cache_name(stem))? {
                Some(hold) if cache.is_dir() => (Some(cache), Some(hold)),
                _ => (None, None),
            }
        }
        None => (None, None),
    };
    let tips: BTreeSet<String> = refs.values().cloned().chain([head.clone()]).collect();
    let basis = match &base {
        Some(cache) => {
            let cache_tips = lines(&git(
                cache,
                &["for-each-ref", "--format=%(objectname)"],
                None,
            )?)
            .into_iter()
            .collect();
            present(lane, &cache_tips)?
        }
        None => BTreeSet::new(),
    };
    let mut range: String = tips.iter().map(|t| format!("{t}\n")).collect();
    range.push_str("--not\n");
    range.extend(basis.iter().map(|b| format!("{b}\n")));
    let walked = lines(&git(
        lane,
        &["rev-list", "--boundary", "--stdin"],
        Some(range.as_bytes()),
    )?);
    let boundary: BTreeSet<String> = walked
        .iter()
        .filter_map(|l| l.strip_prefix('-'))
        .map(String::from)
        .collect();
    // Objects the cache has need no bundle. A ref can point at one no commit walk shows:
    // an annotated tag made in the lane, on a commit the cache already has.
    let in_cache = match &base {
        Some(cache) => present(cache, &tips)?,
        None => BTreeSet::new(),
    };
    let bundle = walked.iter().any(|l| !l.starts_with('-')) || in_cache != tips;
    let bundle_file = scratch.0.join(BUNDLE);
    let mut bundled = BTreeSet::new();
    if bundle {
        let mut args: Vec<String> = ["bundle", "create", "-q"].map(String::from).to_vec();
        args.push(bundle_file.to_string_lossy().into_owned());
        args.push("HEAD".into());
        args.extend(refs.keys().cloned());
        args.extend(boundary.union(&in_cache).map(|b| format!("^{b}")));
        git(
            lane,
            &args.iter().map(String::as_str).collect::<Vec<_>>(),
            None,
        )?;
        let bundle_s = bundle_file.to_str().context("bundle path")?;
        // In the repository a restore starts from: what the bundle builds on must be there.
        git(
            base.as_deref().unwrap_or(lane),
            &["bundle", "verify", "-q", bundle_s],
            None,
        )
        .context("the bundle would not restore")?;
        bundled = lines(&git(lane, &["bundle", "list-heads", bundle_s], None)?)
            .iter()
            .filter_map(|l| l.split(' ').next().map(String::from))
            .collect();
    }
    // Before the working copy can go: every ref and HEAD must come back from the cache
    // or the bundle.
    let lost: Vec<&String> = tips
        .iter()
        .filter(|t| !in_cache.contains(*t) && !bundled.contains(*t))
        .collect();
    ensure!(
        lost.is_empty(),
        "the archive would not hold {lost:?}, which a ref or HEAD points at"
    );
    // Keep what the bundle builds on, and the tips the cache already has, alive in the cache.
    let anchor = match &base {
        Some(cache) => {
            let prefix = format!("refs/fleetq-archive/{}", uuid::Uuid::new_v4());
            let keep = present(cache, &boundary.union(&tips).cloned().collect())?;
            let missing: Vec<&String> = boundary.difference(&keep).collect();
            ensure!(
                missing.is_empty(),
                "the repo cache lacks commits the archive would build on: {missing:?}"
            );
            let updates: String = keep
                .iter()
                .enumerate()
                .map(|(i, id)| format!("update {prefix}/{i} {id}\n"))
                .collect();
            git(cache, &["update-ref", "--stdin"], Some(updates.as_bytes()))?;
            Some(prefix)
        }
        None => None,
    };
    let record = Archive {
        workspace: w.name.clone(),
        path: w.path.clone(),
        bytes: 0,
        created_ms,
        owner: w.owner.clone(),
        base: base.map(|b| b.to_string_lossy().into_owned()),
        anchor,
        content: None,
    };
    let written = write(
        &scratch, &file, lane, w, &record, head, branch, refs, bundle, cap,
    );
    match written {
        Ok((bytes, content)) => Ok(Created {
            key,
            record: Archive {
                bytes,
                content: Some(content),
                ..record
            },
            cache_hold,
        }),
        Err(e) => {
            release(&record);
            Err(e)
        }
    }
}

/// A directory next to an archive for the pieces being packed or unpacked.
struct Scratch(PathBuf);
impl Scratch {
    fn new(archive: &Path) -> Result<Self> {
        let dir = archive
            .parent()
            .context("archive directory")?
            .join(format!(".work-{}", uuid::Uuid::new_v4()));
        // Private: it holds a workspace's diff while an archive is packed or unpacked.
        std::os::unix::fs::DirBuilderExt::mode(&mut std::fs::DirBuilder::new(), 0o700)
            .create(&dir)?;
        Ok(Self(dir))
    }
}
impl Drop for Scratch {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

#[allow(clippy::too_many_arguments)]
fn write(
    scratch: &Scratch,
    file: &Path,
    lane: &Path,
    w: &Workspace,
    record: &Archive,
    head: String,
    branch: Option<String>,
    refs: BTreeMap<String, String>,
    bundle: bool,
    cap: u64,
) -> Result<(u64, Content)> {
    let diff = git(lane, DIFF_ARGS, None)?;
    let tips: BTreeSet<String> = refs.values().cloned().chain([head.clone()]).collect();
    let Plan {
        keep,
        skipped,
        untracked,
    } = plan(lane, w, cap)?;
    let in_results = |p: &Path| w.results.iter().any(|r| p.starts_with(r));
    let mut ignored: Vec<String> = paths(&git(
        lane,
        &[
            "ls-files",
            "--others",
            "--ignored",
            "--exclude-standard",
            "--directory",
            "-z",
        ],
        None,
    )?)
    .into_iter()
    .filter(|p| !in_results(p))
    .map(|p| shown(&p))
    .collect();
    let ignored_more = ignored.len().saturating_sub(IGNORED_LISTED);
    ignored.truncate(IGNORED_LISTED);
    let manifest = Manifest {
        workspace: w.name.clone(),
        path: w.path.clone(),
        owner: w.owner.clone(),
        repo: w.repo.clone(),
        created_ms: record.created_ms,
        head,
        branch,
        refs,
        base: record.base.clone(),
        anchor: record.anchor.clone(),
        bundle,
        files: untracked,
        skipped,
        results: w.results.clone(),
        ignored,
        ignored_more,
        setup: w.setup.clone(),
    };

    let partial = scratch.0.join("archive");
    let out = std::os::unix::fs::OpenOptionsExt::mode(
        std::fs::OpenOptions::new().write(true).create_new(true),
        0o600,
    )
    .open(&partial)?;
    let mut tar = tar::Builder::new(zstd::Encoder::new(out, 3)?);
    tar.follow_symlinks(false);
    let mut put = |name: &str, bytes: &[u8]| -> Result<()> {
        let mut header = tar::Header::new_gnu();
        header.set_size(bytes.len() as u64);
        header.set_mode(0o600);
        header.set_mtime(record.created_ms / 1000);
        tar.append_data(&mut header, name, bytes)?;
        Ok(())
    };
    put(MANIFEST, &serde_json::to_vec_pretty(&manifest)?)?;
    put(DIFF, &diff)?;
    if bundle {
        tar.append_path_with_name(scratch.0.join(BUNDLE), BUNDLE)?;
    }
    for p in &keep {
        tar.append_path_with_name(lane.join(p), Path::new(FILES).join(p))
            .with_context(|| format!("archive {}", p.display()))?;
    }
    let out = tar.into_inner()?.finish()?;
    out.sync_all()?;
    std::fs::rename(&partial, file)?;
    let content = Content {
        diff_bytes: diff.len() as u64,
        files: keep.len(),
        tips: tips.into_iter().collect(),
    };
    Ok((std::fs::metadata(file)?.len(), content))
}

/// Drop the refs that keep an archive's base commits alive in its repo cache.
pub fn release(archive: &Archive) {
    let (Some(base), Some(anchor)) = (&archive.base, &archive.anchor) else {
        return;
    };
    let base = Path::new(base);
    let Ok(refs) = git(base, &["for-each-ref", "--format=%(refname)", anchor], None) else {
        return;
    };
    let deletes: String = lines(&refs)
        .iter()
        .map(|r| format!("delete {r}\n"))
        .collect();
    let _ = git(base, &["update-ref", "--stdin"], Some(deletes.as_bytes()));
}

pub struct Restored {
    pub manifest: Manifest,
    /// Files copied back from `files/`.
    pub files: usize,
    /// `ok`, `none`, `skipped`, or `failed: …` with the step and its last output line.
    pub setup: String,
}

/// Rebuild the working copy at `dest` from `archive`: clone from the cache, add the
/// bundle, check out HEAD, apply the diff, copy the files back, check the result against
/// the manifest, then rerun the repo's setup. A failed rebuild leaves nothing at `dest`.
pub fn restore(
    archive: &Path,
    dest: &Path,
    setup: bool,
    env: &BTreeMap<String, String>,
) -> Result<Restored> {
    let empty = match std::fs::read_dir(dest) {
        Ok(mut entries) => entries.next().is_none(),
        Err(_) => std::fs::symlink_metadata(dest).is_err(),
    };
    ensure!(
        empty,
        "{} exists; clean that working copy before restoring over it",
        dest.display()
    );
    let rebuilt = rebuild(archive, dest);
    if rebuilt.is_err() {
        let _ = std::fs::remove_dir_all(dest);
    }
    let (manifest, files) = rebuilt?;
    let setup = if !setup {
        "skipped".to_string()
    } else if manifest.setup.is_empty() {
        "none".to_string()
    } else {
        run_setup(&manifest.setup, dest, env)
    };
    Ok(Restored {
        manifest,
        files,
        setup,
    })
}

fn rebuild(archive: &Path, dest: &Path) -> Result<(Manifest, usize)> {
    let scratch = Scratch::new(archive)?;
    let mut tar = tar::Archive::new(zstd::Decoder::new(
        File::open(archive).with_context(|| format!("open {}", archive.display()))?,
    )?);
    let mut manifest: Option<Manifest> = None;
    let mut checked_out = false;
    let mut files = 0;
    for entry in tar.entries()? {
        let mut entry = entry?;
        let path = entry.path()?.into_owned();
        if path == Path::new(MANIFEST) {
            let mut bytes = Vec::new();
            entry.read_to_end(&mut bytes)?;
            manifest = Some(serde_json::from_slice(&bytes).context("archive manifest")?);
        } else if path == Path::new(DIFF) || path == Path::new(BUNDLE) {
            entry.unpack(scratch.0.join(&path))?;
        } else {
            let rel = path
                .strip_prefix(FILES)
                .ok()
                .filter(|rel| rel.components().all(|c| matches!(c, Component::Normal(_))))
                .with_context(|| format!("unexpected archive entry {}", path.display()))?;
            let m = manifest.as_ref().context("archive has no manifest")?;
            if !checked_out {
                check_out(m, &scratch, dest)?;
                checked_out = true;
            }
            ensure!(
                !under_symlink(dest, rel),
                "archive entry {} would be written through a symlink, outside the workspace",
                rel.display()
            );
            let target = dest.join(rel);
            std::fs::create_dir_all(target.parent().context("file parent")?)?;
            entry.unpack(&target)?;
            files += 1;
        }
    }
    let manifest = manifest.context("archive has no manifest")?;
    if !checked_out {
        check_out(&manifest, &scratch, dest)?;
    }
    let head = text(git(dest, &["rev-parse", "HEAD"], None)?);
    ensure!(
        head == manifest.head,
        "restored HEAD is {head}, the archive recorded {}",
        manifest.head
    );
    ensure!(
        git(dest, DIFF_ARGS, None)? == std::fs::read(scratch.0.join(DIFF))?,
        "the restored working copy does not reproduce the archived diff"
    );
    Ok((manifest, files))
}

fn check_out(m: &Manifest, scratch: &Scratch, dest: &Path) -> Result<()> {
    let parent = dest.parent().context("workspace parent")?;
    std::fs::create_dir_all(parent)?;
    let dest_s = dest.to_str().context("non-UTF8 workspace path")?;
    match &m.base {
        Some(base) => {
            ensure!(
                Path::new(base).is_dir(),
                "the repo cache {base} that this archive builds on is gone"
            );
            git(
                parent,
                &["clone", "-q", "--no-checkout", base, dest_s],
                None,
            )?;
            if let Some(anchor) = &m.anchor {
                let refspec = format!("+{anchor}/*:{anchor}/*");
                git(dest, &["fetch", "-q", base, &refspec], None)?;
            }
        }
        None => {
            git(parent, &["init", "-q", dest_s], None)?;
        }
    }
    if m.bundle {
        let bundle = scratch.0.join(BUNDLE);
        git(
            dest,
            &[
                "bundle",
                "unbundle",
                bundle.to_str().context("bundle path")?,
            ],
            None,
        )?;
    }
    let updates: String = m
        .refs
        .iter()
        .map(|(name, id)| format!("update {name} {id}\n"))
        .collect();
    git(dest, &["update-ref", "--stdin"], Some(updates.as_bytes()))?;
    match &m.branch {
        Some(branch) if m.refs.contains_key(&format!("refs/heads/{branch}")) => {
            git(dest, &["checkout", "-q", branch], None)?
        }
        _ => git(dest, &["checkout", "-q", "--detach", &m.head], None)?,
    };
    // Only the archived refs remain: not the clone's own branch, not the anchors.
    let extra: String = lines(&git(dest, &["for-each-ref", "--format=%(refname)"], None)?)
        .iter()
        .filter(|r| !r.starts_with("refs/remotes/") && !m.refs.contains_key(*r))
        .map(|r| format!("delete {r}\n"))
        .collect();
    git(dest, &["update-ref", "--stdin"], Some(extra.as_bytes()))?;
    let diff = scratch.0.join(DIFF);
    if std::fs::metadata(&diff).is_ok_and(|d| d.len() > 0) {
        // --index: a file that was added but not committed is in the diff, and must be
        // known to git again or it would come back as untracked.
        git(
            dest,
            &[
                "apply",
                "--index",
                "--whitespace=nowarn",
                diff.to_str().context("diff path")?,
            ],
            None,
        )?;
    }
    Ok(())
}

fn run_setup(steps: &[String], dest: &Path, env: &BTreeMap<String, String>) -> String {
    for step in steps {
        let out = Command::new("/bin/sh")
            .arg("-c")
            .arg(step)
            .current_dir(dest)
            .envs(env)
            .stdin(Stdio::null())
            .output();
        match out {
            Ok(o) if o.status.success() => {}
            Ok(o) => {
                let err = String::from_utf8_lossy(&o.stderr);
                return format!(
                    "failed: {step}: {}: {}",
                    o.status,
                    err.lines().last().unwrap_or("").trim()
                );
            }
            Err(e) => return format!("failed: {step}: {e}"),
        }
    }
    "ok".into()
}

#[cfg(test)]
mod tests {
    use super::super::{run, Call, Kind, Op, State};
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    fn sh(dir: &Path, script: &str) {
        let out = Command::new("/bin/sh")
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
    fn call(root: &Path, op: Op) -> serde_json::Value {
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
    /// Archive `demo/l1` and remove its working copy, as an eviction does.
    fn archive(h: &Host) -> serde_json::Value {
        let store = Store::new(&h.root).unwrap();
        let lane = store.load().unwrap().workspaces["demo/l1"].clone();
        super::super::archive_lane(&store, &lane, &super::super::Policy::default(), false)
            .unwrap()
            .unwrap()
    }
    fn restore_op(no_setup: bool) -> Op {
        Op::Restore {
            name: "demo/l1".into(),
            no_setup,
        }
    }
    fn clean(names: &[&str], owners: &[&str]) -> Op {
        Op::Clean {
            names: names.iter().map(|n| n.to_string()).collect(),
            owners: owners.iter().map(|o| o.to_string()).collect(),
            older_than_ms: None,
            purge: false,
        }
    }

    /// What a round trip must reproduce: HEAD, the diff against it, and every untracked,
    /// non-ignored file with its bytes, mode and link target.
    #[derive(Debug, PartialEq)]
    struct Snapshot {
        head: String,
        branch: Option<String>,
        diff: Vec<u8>,
        untracked: BTreeMap<PathBuf, (Vec<u8>, u32, Option<PathBuf>)>,
    }
    fn snapshot(lane: &Path) -> Snapshot {
        let untracked = paths(
            &git(
                lane,
                &["ls-files", "--others", "--exclude-standard", "-z"],
                None,
            )
            .unwrap(),
        )
        .into_iter()
        .map(|p| {
            let file = lane.join(&p);
            let meta = std::fs::symlink_metadata(&file).unwrap();
            let entry = if meta.is_symlink() {
                (Vec::new(), 0, Some(std::fs::read_link(&file).unwrap()))
            } else {
                (
                    std::fs::read(&file).unwrap(),
                    meta.permissions().mode() & 0o777,
                    None,
                )
            };
            (p, entry)
        })
        .collect();
        Snapshot {
            head: text(git(lane, &["rev-parse", "HEAD"], None).unwrap()),
            branch: git(lane, &["symbolic-ref", "-q", "--short", "HEAD"], None)
                .ok()
                .map(text),
            diff: git(lane, &["diff", "--binary", "HEAD"], None).unwrap(),
            untracked,
        }
    }

    struct Host {
        _tmp: tempfile::TempDir,
        top: PathBuf,
        root: PathBuf,
        cache: PathBuf,
        lane: PathBuf,
    }
    /// A host root with a repo cache and a lane cloned from it the way `lane_script` does,
    /// registered as `demo/l1`.
    fn host() -> Host {
        let tmp = tempfile::tempdir().unwrap();
        let top = std::fs::canonicalize(tmp.path()).unwrap();
        let (src, root, lane) = (top.join("src"), top.join("root"), top.join("lanes/l1"));
        let cache = root.join("repos/demo.git");
        std::fs::create_dir_all(&src).unwrap();
        std::fs::create_dir_all(root.join("repos")).unwrap();
        std::fs::create_dir_all(top.join("lanes")).unwrap();
        std::fs::write(src.join("image.bin"), [0u8, 159, 146, 150, 255, 0, 10, 13]).unwrap();
        sh(
            &src,
            "git init -q -b main . && printf 'one\\ntwo\\n' > text.txt && echo gone > removed.txt
             echo '#!/bin/sh' > tool.sh
             printf 'node_modules/\\ndist/\\n.env\\n.eval-artifacts/\\n.setup-ran\\n' > .gitignore
             git add -A && git commit -qm base",
        );
        sh(
            &top,
            "git init -q --bare root/repos/demo.git
             git -C root/repos/demo.git fetch -q ../../../src '+HEAD:refs/fleetq/j1'",
        );
        clone_lane(&top);
        let store = Store::new(&root).unwrap();
        store
            .update(|r| {
                r.workspaces.insert(
                    "demo/l1".into(),
                    Workspace {
                        name: "demo/l1".into(),
                        kind: Kind::Lane,
                        path: lane.to_string_lossy().into_owned(),
                        repo: Some("example.com/acme/demo".into()),
                        owner: "pane=build".into(),
                        size_bytes: None,
                        measured_at_ms: None,
                        last_used_ms: wall_ms(),
                        pinned: false,
                        state: State::Live,
                        removing: false,
                        setup: vec!["echo again > .setup-ran".into()],
                        results: vec![".eval-artifacts".into()],
                    },
                );
                Ok(())
            })
            .unwrap();
        Host {
            _tmp: tmp,
            top,
            root,
            cache,
            lane,
        }
    }
    /// Clone the lane from the cache, as a lane job's script does.
    fn clone_lane(top: &Path) {
        sh(
            top,
            "git clone -q --no-checkout root/repos/demo.git lanes/l1 2>/dev/null
             git -C lanes/l1 fetch -q ../../root/repos/demo.git refs/fleetq/j1
             git -C lanes/l1 checkout -qf --detach FETCH_HEAD",
        );
    }
    /// Clone the lane from the cache at `reference`.
    fn clone_lane_at(top: &Path, reference: &str) {
        sh(
            top,
            &format!(
                "git clone -q --no-checkout root/repos/demo.git lanes/l1 2>/dev/null
                 git -C lanes/l1 fetch -q ../../root/repos/demo.git {reference}
                 git -C lanes/l1 checkout -qf --detach FETCH_HEAD"
            ),
        );
    }
    /// A job starts in lane `demo/l1`: its supervisor claims the lane and lets go.
    fn job_uses_the_lane(h: &Host) {
        let job_dir = h.root.join("jobs/j2");
        std::fs::create_dir_all(&job_dir).unwrap();
        let spec = crate::model::RunSpec {
            id: "j2".into(),
            context: crate::model::Context {
                command: crate::model::CommandSpec::Exec {
                    argv: vec!["true".into()],
                },
                cwd: "/".into(),
                env: BTreeMap::from([("HOME".to_string(), h.top.to_string_lossy().into_owned())]),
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
            workspace: Some(super::super::Usage {
                owner: "pane=build".into(),
                repo: None,
                lane: Some(super::super::LaneUse {
                    name: "demo/l1".into(),
                    root: "lanes".into(),
                    dir: "l1".into(),
                    setup: Vec::new(),
                    results: Vec::new(),
                }),
            }),
            relay: false,
            pause_budget_ms: None,
            rerun: 0,
            keepalive: false,
        };
        super::super::begin(&job_dir, &spec)
            .unwrap()
            .unwrap()
            .end()
            .unwrap();
    }
    fn archive_refs(h: &Host) -> String {
        text(git(&h.cache, &["for-each-ref", "refs/fleetq-archive"], None).unwrap())
    }
    fn mode(path: &Path) -> u32 {
        std::fs::metadata(path).unwrap().permissions().mode() & 0o777
    }
    /// Work in the lane: a commit the cache lacks, every kind of tracked change, untracked
    /// files of every kind, ignored bulk and a result store.
    fn dirty(lane: &Path) {
        sh(
            lane,
            "echo local > local.txt && git add local.txt && git commit -qm 'made in the lane'
             printf 'one\\nTWO\\nthree\\n' > text.txt
             printf '\\000\\001\\377changed\\000' > image.bin
             rm removed.txt
             chmod +x tool.sh
             echo staged > staged.txt && git add staged.txt
             mkdir -p 'notes dir/deep' node_modules/pkg dist .eval-artifacts
             echo untracked > 'notes dir/deep/plain text.txt'
             printf '\\000\\377\\376binary\\000' > blob.dat
             : > empty
             printf '#!/bin/sh\\necho hi\\n' > run.sh && chmod 755 run.sh
             ln -s text.txt link
             echo bulk > node_modules/pkg/index.js
             echo built > dist/out.js
             echo SECRET=1 > .env
             echo '{\"score\":1}' > .eval-artifacts/run.json",
        );
    }
    fn entries(archive: &Path) -> (Manifest, Vec<String>) {
        let mut tar = tar::Archive::new(zstd::Decoder::new(File::open(archive).unwrap()).unwrap());
        let mut manifest = None;
        let mut names = Vec::new();
        for entry in tar.entries().unwrap() {
            let mut entry = entry.unwrap();
            let name = entry.path().unwrap().to_string_lossy().into_owned();
            if name == MANIFEST {
                let mut bytes = Vec::new();
                entry.read_to_end(&mut bytes).unwrap();
                manifest = Some(serde_json::from_slice(&bytes).unwrap());
            }
            names.push(name);
        }
        (manifest.unwrap(), names)
    }

    #[test]
    fn archive_then_restore_reproduces_head_diff_and_untracked_files_byte_for_byte() {
        let h = host();
        dirty(&h.lane);
        let before = snapshot(&h.lane);
        assert!(!before.diff.is_empty() && before.untracked.len() >= 5);
        let results = std::fs::read(h.lane.join(".eval-artifacts/run.json")).unwrap();

        let archived = archive(&h);
        assert!(!h.lane.exists(), "the working copy is gone once archived");
        let file = h
            .root
            .join("archives")
            .join(archived["archive"].as_str().unwrap());
        let (manifest, names) = entries(&file);
        assert_eq!(manifest.head, before.head);
        assert!(
            manifest.bundle,
            "the lane's own commit travels in the bundle"
        );
        let listing = call(&h.root, Op::List { owners: vec![] });
        assert_eq!(listing["workspaces"][0]["state"], "archived", "{listing}");

        let restored = call(&h.root, restore_op(false));
        assert_eq!(restored["setup"], "ok", "{restored}");
        assert_eq!(snapshot(&h.lane), before);
        assert_eq!(
            std::fs::read(h.lane.join(".eval-artifacts/run.json")).unwrap(),
            results,
            "result paths come back although they are ignored"
        );
        assert_eq!(
            std::fs::read_to_string(h.lane.join(".setup-ran")).unwrap(),
            "again\n",
            "the repo's setup ran in the restored copy"
        );
        // Ignored bulk was never in the archive, so only setup could bring it back.
        for gone in ["node_modules", "dist", ".env"] {
            assert!(!h.lane.join(gone).exists(), "{gone} was restored");
            assert!(
                !names.iter().any(|n| n.contains(gone)),
                "{gone} is in the archive: {names:?}"
            );
        }
        assert!(!file.exists(), "a restored archive is removed");
        let listing = call(&h.root, Op::List { owners: vec![] });
        assert_eq!(listing["workspaces"][0]["state"], "live", "{listing}");
        assert_eq!(
            text(git(&h.cache, &["for-each-ref", "refs/fleetq-archive"], None).unwrap()),
            "",
            "the cache no longer keeps commits for the archive"
        );
    }

    #[test]
    fn ignored_bulk_is_listed_by_name_and_never_archived() {
        let h = host();
        dirty(&h.lane);
        let archived = archive(&h);
        let (manifest, names) = entries(
            &h.root
                .join("archives")
                .join(archived["archive"].as_str().unwrap()),
        );
        for bulk in ["node_modules/", "dist/", ".env"] {
            assert!(
                manifest.ignored.iter().any(|p| p == bulk),
                "{bulk} missing from {:?}",
                manifest.ignored
            );
        }
        assert!(
            !manifest
                .ignored
                .iter()
                .any(|p| p.starts_with(".eval-artifacts")),
            "a result path is archived, not dropped"
        );
        assert!(names.contains(&"files/.eval-artifacts/run.json".to_string()));
        assert!(names.contains(&"files/notes dir/deep/plain text.txt".to_string()));
        assert!(
            !names
                .iter()
                .any(|n| n.contains("node_modules") || n.contains("dist/") || n.ends_with(".env")),
            "{names:?}"
        );
    }

    #[test]
    fn untracked_files_over_the_cap_are_listed_as_skipped() {
        let h = host();
        std::fs::write(h.lane.join("a-small"), vec![1u8; 100]).unwrap();
        std::fs::write(h.lane.join("b-large"), vec![2u8; 5000]).unwrap();
        std::fs::write(h.lane.join("c-small"), vec![3u8; 100]).unwrap();
        let store = Store::new(&h.root).unwrap();
        let w = store.load().unwrap().workspaces["demo/l1"].clone();
        let key = create_capped(&store, &w, 1000).unwrap().key;
        let (manifest, names) = entries(&store.archive_file(&key));
        assert_eq!(manifest.files, 2);
        assert_eq!(manifest.skipped.len(), 1, "{:?}", manifest.skipped);
        assert_eq!(manifest.skipped[0].path, "b-large");
        assert_eq!(manifest.skipped[0].bytes, 5000);
        assert!(
            names.contains(&"files/c-small".to_string())
                && !names.contains(&"files/b-large".to_string())
        );
    }

    #[test]
    fn an_archive_keeps_the_commits_it_builds_on_alive_in_the_cache() {
        let h = host();
        let archived = archive(&h);
        let (manifest, _) = entries(
            &h.root
                .join("archives")
                .join(archived["archive"].as_str().unwrap()),
        );
        // Nothing local: every commit is in the cache, so no bundle is needed.
        assert!(!manifest.bundle);
        // The job ref that brought the commit goes away, and git may then drop the commit.
        sh(
            &h.cache,
            "git update-ref -d refs/fleetq/j1 && git gc -q --prune=now",
        );
        call(&h.root, restore_op(true));
        assert_eq!(
            text(git(&h.lane, &["rev-parse", "HEAD"], None).unwrap()),
            manifest.head
        );
        assert_eq!(
            std::fs::read(h.lane.join("text.txt")).unwrap(),
            b"one\ntwo\n"
        );
    }

    #[test]
    fn a_failed_restore_leaves_no_working_copy_and_keeps_the_archive() {
        let h = host();
        dirty(&h.lane);
        let archived = archive(&h);
        let file = h
            .root
            .join("archives")
            .join(archived["archive"].as_str().unwrap());
        let restore = || {
            run(
                &h.root,
                &Call {
                    op: restore_op(true),
                    held: vec![],
                    env: Default::default(),
                    policy: Default::default(),
                },
            )
        };
        std::fs::rename(&h.cache, h.root.join("repos/moved.git")).unwrap();
        assert!(
            format!("{:#}", restore().unwrap_err()).contains("is gone"),
            "a restore without its cache says so"
        );
        std::fs::rename(h.root.join("repos/moved.git"), &h.cache).unwrap();
        // The cache lost the commit the bundle builds on: the clone works, the rest cannot.
        sh(
            &h.cache,
            "git for-each-ref --format='delete %(refname)' | git update-ref --stdin
             git gc -q --prune=now",
        );
        assert!(restore().is_err());
        assert!(!h.lane.exists() && file.exists());
        // An existing working copy is never restored over.
        std::fs::create_dir_all(&h.lane).unwrap();
        std::fs::write(h.lane.join("mine"), "x").unwrap();
        assert!(format!("{:#}", restore().unwrap_err()).contains("exists"));
        assert_eq!(std::fs::read_to_string(h.lane.join("mine")).unwrap(), "x");
    }

    #[test]
    fn clean_archives_a_lane_and_spares_the_cache_its_archive_builds_on() {
        let h = host();
        Store::new(&h.root)
            .unwrap()
            .update(|r| {
                r.workspaces.insert(
                    "cache/demo".into(),
                    Workspace {
                        name: "cache/demo".into(),
                        kind: Kind::Cache,
                        path: h.cache.to_string_lossy().into_owned(),
                        setup: vec![],
                        results: vec![],
                        ..r.workspaces["demo/l1"].clone()
                    },
                );
                Ok(())
            })
            .unwrap();
        // One sweep over the owner's lane and cache: the lane is archived, and the cache
        // its archive builds on stays.
        let swept = call(&h.root, clean(&[], &["pane=build"]));
        assert_eq!(swept["cleaned"].as_array().unwrap().len(), 1, "{swept}");
        assert_eq!(swept["cleaned"][0]["action"], "archived", "{swept}");
        assert_eq!(
            swept["archived_bytes"],
            swept["cleaned"][0]["archive_bytes"]
        );
        assert!(swept["measured_freed_bytes"].is_u64(), "{swept}");
        assert!(!h.lane.exists());
        assert_eq!(swept["refused"][0]["name"], "cache/demo", "{swept}");
        assert!(
            swept["refused"][0]["reason"]
                .as_str()
                .unwrap()
                .contains("restores from it"),
            "{swept}"
        );
        assert!(h.cache.exists());
        let again = call(&h.root, clean(&["demo/l1"], &[]));
        assert_eq!(again["refused"][0]["reason"], "already archived", "{again}");
        // With the archive restored, the cache is an ordinary cache again.
        call(&h.root, restore_op(true));
        let purged = call(&h.root, clean(&["cache/demo"], &[]));
        assert_eq!(purged["cleaned"][0]["action"], "purged", "{purged}");
        assert!(!h.cache.exists());
    }

    #[test]
    fn purging_an_archived_lane_deletes_its_archive() {
        let h = host();
        let archived = archive(&h);
        let file = h
            .root
            .join("archives")
            .join(archived["archive"].as_str().unwrap());
        let purged = call(
            &h.root,
            Op::Clean {
                names: vec!["demo/l1".into()],
                owners: vec![],
                older_than_ms: None,
                purge: true,
            },
        );
        assert_eq!(purged["cleaned"][0]["action"], "purged", "{purged}");
        assert_eq!(purged["freed_bytes"], archived["archive_bytes"]);
        assert!(!file.exists());
        assert_eq!(
            text(git(&h.cache, &["for-each-ref", "refs/fleetq-archive"], None).unwrap()),
            ""
        );
        let listing = call(&h.root, Op::List { owners: vec![] });
        assert_eq!(listing["workspaces"][0]["state"], "purged", "{listing}");
        assert_eq!(call(&h.root, restore_op(true))["not_found"], "demo/l1");
    }

    #[test]
    fn an_archive_stays_reachable_after_a_job_reuses_the_lane() {
        let h = host();
        dirty(&h.lane);
        let before = snapshot(&h.lane);
        let first = archive(&h);
        let first_ref = super::super::archive_ref("demo/l1", first["archive"].as_str().unwrap());
        // A job reuses the name: a fresh clone, and the record is live again.
        clone_lane(&h.top);
        job_uses_the_lane(&h);
        let listing = call(&h.root, Op::List { owners: vec![] });
        let rows = listing["workspaces"].as_array().unwrap();
        let orphan = rows.iter().find(|w| w["name"] == first_ref.as_str());
        assert_eq!(orphan.unwrap()["kind"], "archive", "{listing}");
        assert!(rows
            .iter()
            .any(|w| w["name"] == "demo/l1" && w["state"] == "live"));
        // A second archive of the name does not hide the first.
        let second = archive(&h);
        assert_ne!(first["archive"], second["archive"]);
        let restored = call(
            &h.root,
            Op::Restore {
                name: first_ref.clone(),
                no_setup: true,
            },
        );
        assert_eq!(restored["archive"], first["archive"], "{restored}");
        assert_eq!(snapshot(&h.lane), before);
        // Purging the lane drops every archive of it, and what each kept in the cache.
        assert!(!archive_refs(&h).is_empty());
        let purged = call(
            &h.root,
            Op::Clean {
                names: vec!["demo/l1".into()],
                owners: vec![],
                older_than_ms: None,
                purge: true,
            },
        );
        assert_eq!(purged["cleaned"][0]["action"], "purged", "{purged}");
        assert!(!h.lane.exists());
        assert!(!h
            .root
            .join("archives")
            .join(second["archive"].as_str().unwrap())
            .exists());
        assert_eq!(archive_refs(&h), "");
        let listing = call(&h.root, Op::List { owners: vec![] });
        assert!(
            listing["workspaces"]
                .as_array()
                .unwrap()
                .iter()
                .all(|w| w["kind"] != "archive"),
            "{listing}"
        );
    }

    /// Run GC on the host as if it had `free` bytes free, with `change` applied to a
    /// policy under which nothing is too recent.
    fn run_gc(
        h: &Host,
        free: u64,
        change: impl FnOnce(&mut super::super::Policy),
    ) -> serde_json::Value {
        let machine = super::super::gc::Host {
            free: Box::new(move || Ok(free)),
            device: Box::new(|_| Some(1)),
            notice: h.top.join("NEEDS-DISK"),
        };
        let mut policy = super::super::Policy {
            min_age_ms: 0,
            ..Default::default()
        };
        change(&mut policy);
        let call = Call {
            op: Op::Gc {
                dry_run: false,
                scheduled: false,
            },
            held: Vec::new(),
            env: Default::default(),
            policy,
        };
        super::super::gc::run(&Store::new(&h.root).unwrap(), &call, false, &machine).unwrap()
    }
    /// GC with every archive over the budget and past every age: it purges what it may.
    fn gc_at_its_most_eager(h: &Host) -> serde_json::Value {
        run_gc(h, u64::MAX, |p| {
            p.archive_budget = 1;
            p.archive_max_age_ms = 0;
        })
    }
    fn spared_reason(run: &serde_json::Value) -> String {
        run["spared"][0]["reason"]
            .as_str()
            .unwrap_or("")
            .to_string()
    }

    #[test]
    fn gc_spares_a_lane_whose_archive_would_leave_work_out_and_clean_says_what_it_drops() {
        // Each: what is in the lane, and how the gap is named.
        let cases: [(&str, &str); 6] = [
            (
                "head -c 3000 /dev/zero > big.bin",
                "big.bin (over the 0 MiB cap on untracked files)",
            ),
            (
                "git init -q nested && git -C nested commit -q --allow-empty -m inner",
                "nested/ (a nested repository)",
            ),
            (
                "echo .env.local >> .git/info/exclude && echo TOKEN=1 > .env.local",
                ".env.local (ignored, so not archived)",
            ),
            (
                "git update-index --skip-worktree text.txt && echo hidden >> text.txt",
                "1 tracked files marked skip-worktree or assume-unchanged",
            ),
            (
                "echo more > more.txt && git add more.txt && git commit -qm local && git checkout -q --detach HEAD~1",
                "1 commits reachable only from the reflog",
            ),
            (
                "git init -q ../../sub && git -C ../../sub commit -q --allow-empty -m s
                 git -c protocol.file.allow=always submodule add -q \"$PWD/../../sub\" sub 2>/dev/null
                 git commit -qm 'add sub' && echo change > sub/wip",
                "submodule sub (uncommitted changes)",
            ),
        ];
        for (make, gap) in cases {
            let h = host();
            sh(&h.lane, make);
            // Low on disk, the lane idle long enough: GC would archive it, but for the gap.
            let gc = run_gc(&h, 0, |p| p.untracked_cap = 1000);
            assert_eq!(gc["evicted"], serde_json::json!([]), "{gap}: {gc}");
            let reason = spared_reason(&gc);
            assert!(
                reason.starts_with(&format!("its archive would leave out {gap}")),
                "{gap}: {reason}"
            );
            assert!(h.lane.exists(), "{gap}: the lane was evicted");
            // An operator who names the lane gets the archive, and is told what went.
            let cleaned = run(
                &h.root,
                &Call {
                    op: clean(&["demo/l1"], &[]),
                    held: Vec::new(),
                    env: Default::default(),
                    policy: super::super::Policy {
                        untracked_cap: 1000,
                        ..Default::default()
                    },
                },
            )
            .unwrap();
            assert_eq!(
                cleaned["cleaned"][0]["action"], "archived",
                "{gap}: {cleaned}"
            );
            let dropped = cleaned["cleaned"][0]["dropped"].as_array().unwrap();
            assert!(
                dropped.iter().any(|d| d.as_str().unwrap().starts_with(gap)),
                "{gap}: {dropped:?}"
            );
        }
    }

    #[test]
    fn a_file_that_appears_after_gc_looked_at_the_lane_keeps_the_lane() {
        let h = host();
        let store = Store::new(&h.root).unwrap();
        // GC's rules pass, and then, before the archive is made, something with no
        // fleetq lock writes a file the archive will not hold.
        let lane = h.lane.clone();
        let passes_then_a_file_lands = move |_: &super::super::Registry, _: &Workspace| {
            sh(
                &lane,
                "echo .env.local >> .git/info/exclude && echo TOKEN=1 > .env.local",
            );
            None
        };
        let outcome = super::super::evict(
            &store,
            &[],
            "demo/l1",
            false,
            &super::super::Policy::default(),
            true,
            Some(&passes_then_a_file_lands),
        )
        .unwrap();
        let reason = outcome.unwrap_err();
        assert!(
            reason.starts_with("its archive would leave out .env.local"),
            "{reason}"
        );
        assert_eq!(
            std::fs::read_to_string(h.lane.join(".env.local")).unwrap(),
            "TOKEN=1\n"
        );
        // The archive that was started is undone: no file, no refs, no record.
        let mut left = BTreeSet::new();
        files_under(&h.root, &h.root.join("archives"), &mut left);
        assert!(left.is_empty(), "{left:?}");
        assert_eq!(archive_refs(&h), "");
        let registry = store.load().unwrap();
        assert!(registry.archives.is_empty());
        assert_eq!(registry.workspaces["demo/l1"].state, State::Live);
    }

    #[test]
    fn a_cache_whose_refs_cannot_be_read_is_spared() {
        let h = host();
        Store::new(&h.root)
            .unwrap()
            .update(|r| {
                r.workspaces.insert(
                    "cache/demo".into(),
                    Workspace {
                        name: "cache/demo".into(),
                        kind: Kind::Cache,
                        path: h.cache.to_string_lossy().into_owned(),
                        setup: vec![],
                        results: vec![],
                        last_used_ms: 0,
                        ..r.workspaces["demo/l1"].clone()
                    },
                );
                Ok(())
            })
            .unwrap();
        std::fs::remove_dir_all(&h.lane).unwrap();
        // The cache may hold a pushed branch; a damaged packed-refs hides whether it does.
        std::fs::write(h.cache.join("packed-refs"), "this is not a ref line\n").unwrap();
        assert!(foreign_refs(&h.cache).is_err());
        let refused = call(&h.root, clean(&["cache/demo"], &[]));
        let reason = refused["refused"][0]["reason"].as_str().unwrap();
        assert!(
            reason.starts_with("its refs could not be read") && reason.contains("--purge"),
            "{refused}"
        );
        let run = run_gc(&h, 0, |_| {});
        assert!(
            spared_reason(&run).starts_with("its refs could not be read"),
            "{run}"
        );
        assert!(h.cache.exists());
        // A directory that is no repository at all has no refs to lose.
        let plain = h.top.join("plain");
        std::fs::create_dir_all(&plain).unwrap();
        assert_eq!(foreign_refs(&plain).unwrap(), Vec::<String>::new());
    }

    #[test]
    fn looking_at_a_lane_does_not_rewrite_an_index() {
        let h = host();
        sh(
            &h.lane,
            "git init -q ../../sub && echo x > ../../sub/f && git -C ../../sub add f
             git -C ../../sub commit -qm s
             git -c protocol.file.allow=always submodule add -q \"$PWD/../../sub\" sub 2>/dev/null
             git commit -qm 'add sub'",
        );
        let sub = h.lane.join("sub");
        let index = sub.join(text(
            git(&sub, &["rev-parse", "--git-path", "index"], None).unwrap(),
        ));
        // The file's time no longer matches the index: git would refresh the index, and
        // write it back if it may take the lock.
        let long_ago = std::time::UNIX_EPOCH + std::time::Duration::from_secs(946_684_800);
        std::fs::write(sub.join("f"), "x\n").unwrap();
        File::open(&index).unwrap().set_modified(long_ago).unwrap();
        let store = Store::new(&h.root).unwrap();
        let lane = store.load().unwrap().workspaces["demo/l1"].clone();
        gaps(&store, &lane, UNTRACKED_CAP, &[]).unwrap();
        assert_eq!(
            std::fs::metadata(&index).unwrap().modified().unwrap(),
            long_ago,
            "the check wrote the submodule's index"
        );
    }

    #[test]
    fn gc_archives_a_lane_whose_only_ignored_files_are_bulk_and_results() {
        let h = host();
        sh(
            &h.lane,
            "mkdir -p node_modules/pkg dist .eval-artifacts coverage
             echo bulk > node_modules/pkg/index.js && echo built > dist/out.js
             echo coverage/ >> .git/info/exclude && echo report > coverage/lcov
             echo score > .eval-artifacts/run.json && echo note > notes.txt",
        );
        // `coverage` is not built in: this host's configuration names it as bulk.
        let unnamed = run_gc(&h, 0, |_| {});
        assert!(spared_reason(&unnamed).contains("coverage/ (ignored, so not archived)"));
        let run = run_gc(&h, 0, |p| p.bulk = vec!["coverage".into()]);
        assert_eq!(run["evicted"][0]["action"], "archived", "{run}");
        assert_eq!(run["evicted"][0]["dropped"], serde_json::json!([]));
        assert!(!h.lane.exists());
    }

    #[test]
    fn an_archive_whose_commit_only_its_own_anchor_keeps_alive_is_not_purged() {
        let h = host();
        let archived = archive(&h);
        // The job's ref goes. The commit is still in the cache, but only the archive's
        // anchor keeps it there, and purging the archive would let it go.
        sh(&h.cache, "git update-ref -d refs/fleetq/j1");
        let run = gc_at_its_most_eager(&h);
        assert_eq!(run["archives_purged"], serde_json::json!([]), "{run}");
        assert!(spared_reason(&run).starts_with("it holds commits no repo cache"));
        assert!(h
            .root
            .join("archives")
            .join(archived["archive"].as_str().unwrap())
            .exists());
    }

    #[test]
    fn work_pushed_to_a_cache_keeps_the_cache_and_the_archive_built_on_it() {
        let h = host();
        // Someone pushed a branch from the lane to its origin, the cache: the only ref
        // that reaches the commit now.
        sh(
            &h.cache,
            "git update-ref refs/heads/feature refs/fleetq/j1 && git update-ref -d refs/fleetq/j1",
        );
        Store::new(&h.root)
            .unwrap()
            .update(|r| {
                r.workspaces.insert(
                    "cache/demo".into(),
                    Workspace {
                        name: "cache/demo".into(),
                        kind: Kind::Cache,
                        path: h.cache.to_string_lossy().into_owned(),
                        setup: vec![],
                        results: vec![],
                        last_used_ms: 0,
                        ..r.workspaces["demo/l1"].clone()
                    },
                );
                Ok(())
            })
            .unwrap();
        std::fs::remove_dir_all(&h.lane).unwrap();
        // The cache is not something to delete and make again: GC and a plain clean spare it.
        let run = run_gc(&h, 0, |_| {});
        let kept = "it holds 1 refs fleetq did not write (refs/heads/feature)";
        assert!(spared_reason(&run).starts_with(kept), "{run}");
        let refused = call(&h.root, clean(&["cache/demo"], &[]));
        assert!(
            refused["refused"][0]["reason"]
                .as_str()
                .unwrap()
                .starts_with(kept),
            "{refused}"
        );
        assert!(h.cache.exists());
        // An archive whose commit only that branch reaches holds the only durable copy.
        clone_lane_at(&h.top, "refs/heads/feature");
        archive(&h);
        let run = gc_at_its_most_eager(&h);
        assert_eq!(run["archives_purged"], serde_json::json!([]), "{run}");
        assert!(run["spared"].as_array().unwrap().iter().any(|s| s["reason"]
            .as_str()
            .unwrap()
            .starts_with("it holds commits no repo cache")));
    }

    #[test]
    fn a_job_sent_to_an_archived_lane_starts_fresh_and_leaves_the_archive_intact() {
        let h = host();
        dirty(&h.lane);
        let before = snapshot(&h.lane);
        let archived = archive(&h);
        let file = h
            .root
            .join("archives")
            .join(archived["archive"].as_str().unwrap());
        job_uses_the_lane(&h);
        clone_lane(&h.top);
        // The lane is live again over a fresh clone. Its work is only in the archive,
        // which GC must not take however full the budget or old the archive.
        let run = gc_at_its_most_eager(&h);
        assert_eq!(run["archives_purged"], serde_json::json!([]), "{run}");
        assert!(
            run["spared"][0]["reason"]
                .as_str()
                .unwrap()
                .starts_with("it holds uncommitted work"),
            "{run}"
        );
        assert!(file.exists());
        // And an operator can still get the work back.
        std::fs::remove_dir_all(&h.lane).unwrap();
        call(&h.root, restore_op(true));
        assert_eq!(snapshot(&h.lane), before);
    }

    #[test]
    fn an_archive_with_no_work_whose_commits_are_in_the_cache_is_purged_by_gc() {
        let h = host();
        // Nothing uncommitted, nothing untracked, and HEAD came from the cache.
        let archived = archive(&h);
        let file = h
            .root
            .join("archives")
            .join(archived["archive"].as_str().unwrap());
        let run = gc_at_its_most_eager(&h);
        assert_eq!(
            run["archives_purged"][0]["action"], "purged",
            "nothing is lost with this archive: {run}"
        );
        assert!(!file.exists());
        assert_eq!(archive_refs(&h), "");
    }

    #[test]
    fn one_archive_is_purged_by_its_own_name() {
        let h = host();
        let first = archive(&h);
        let first_ref = super::super::archive_ref("demo/l1", first["archive"].as_str().unwrap());
        let kept = call(&h.root, clean(&[&first_ref], &[]));
        assert!(
            kept["refused"][0]["reason"]
                .as_str()
                .unwrap()
                .contains("--purge"),
            "{kept}"
        );
        let purged = call(
            &h.root,
            Op::Clean {
                names: vec![first_ref],
                owners: vec![],
                older_than_ms: None,
                purge: true,
            },
        );
        assert_eq!(purged["freed_bytes"], first["archive_bytes"], "{purged}");
        assert_eq!(archive_refs(&h), "");
        let listing = call(&h.root, Op::List { owners: vec![] });
        assert_eq!(listing["workspaces"][0]["state"], "purged", "{listing}");
    }

    #[test]
    fn a_tag_object_made_in_the_lane_comes_back() {
        let h = host();
        // An annotated tag on a commit the cache has: no commit is new, the tag object is.
        sh(&h.lane, "git tag -a v1 -m release");
        let tag = text(git(&h.lane, &["rev-parse", "refs/tags/v1"], None).unwrap());
        let archived = archive(&h);
        let (manifest, _) = entries(
            &h.root
                .join("archives")
                .join(archived["archive"].as_str().unwrap()),
        );
        assert!(manifest.bundle, "the tag object needs the bundle");
        call(&h.root, restore_op(true));
        assert_eq!(
            text(git(&h.lane, &["rev-parse", "refs/tags/v1"], None).unwrap()),
            tag
        );
        assert_eq!(
            text(git(&h.lane, &["cat-file", "-t", &tag], None).unwrap()),
            "tag"
        );
    }

    #[test]
    fn the_cache_is_held_while_an_archive_is_made_on_it() {
        let h = host();
        let store = Store::new(&h.root).unwrap();
        let lane = store.load().unwrap().workspaces["demo/l1"].clone();
        let made = create(&store, &lane).unwrap();
        assert!(made.record.base.is_some());
        assert!(
            store.take("cache/demo").unwrap().is_none(),
            "a clean of the cache must wait for the archive's record"
        );
        drop(made.cache_hold);
        assert!(store.take("cache/demo").unwrap().is_some());
    }

    #[test]
    fn an_archive_made_while_its_cache_is_being_cleaned_stands_alone() {
        let h = host();
        dirty(&h.lane);
        let before = snapshot(&h.lane);
        let store = Store::new(&h.root).unwrap();
        // A clean has taken the cache and is about to remove it.
        let cleaning = store.take("cache/demo").unwrap().unwrap();
        let archived = archive(&h);
        let (manifest, _) = entries(
            &h.root
                .join("archives")
                .join(archived["archive"].as_str().unwrap()),
        );
        assert_eq!(
            manifest.base, None,
            "the archive must not build on that cache"
        );
        std::fs::remove_dir_all(&h.cache).unwrap();
        drop(cleaning);
        call(&h.root, restore_op(true));
        assert_eq!(snapshot(&h.lane), before);
    }

    #[test]
    fn an_archive_that_cannot_be_recorded_leaves_nothing_behind() {
        let h = host();
        dirty(&h.lane);
        let store = Store::new(&h.root).unwrap();
        let lane = store.load().unwrap().workspaces["demo/l1"].clone();
        // The registry cannot be read or written: what a full disk does to the update.
        std::fs::write(h.root.join(super::super::REGISTRY), "{").unwrap();
        assert!(
            super::super::archive_lane(&store, &lane, &super::super::Policy::default(), false)
                .is_err()
        );
        assert!(h.lane.join("notes dir/deep/plain text.txt").exists());
        let mut left = BTreeSet::new();
        files_under(&h.root, &h.root.join("archives"), &mut left);
        assert!(left.is_empty(), "{left:?}");
        assert_eq!(archive_refs(&h), "");
    }

    #[test]
    fn archives_are_readable_by_their_owner_only() {
        let h = host();
        let archived = archive(&h);
        let file = h
            .root
            .join("archives")
            .join(archived["archive"].as_str().unwrap());
        assert_eq!(mode(&file), 0o600);
        assert_eq!(mode(file.parent().unwrap()), 0o700);
        assert_eq!(mode(&h.root.join("archives")), 0o700);
    }

    #[test]
    fn result_paths_under_a_symlink_are_skipped_not_archived() {
        let h = host();
        std::fs::create_dir_all(h.top.join("shared/results")).unwrap();
        std::fs::write(h.top.join("shared/results/other.json"), "theirs").unwrap();
        std::os::unix::fs::symlink(h.top.join("shared"), h.lane.join("out")).unwrap();
        let store = Store::new(&h.root).unwrap();
        let mut lane = store.load().unwrap().workspaces["demo/l1"].clone();
        lane.results = vec!["out/results".into()];
        let key = create(&store, &lane).unwrap().key;
        let (manifest, names) = entries(&store.archive_file(&key));
        assert!(
            manifest
                .skipped
                .iter()
                .any(|s| s.path == "out/results" && s.reason.contains("symlink")),
            "{:?}",
            manifest.skipped
        );
        assert!(!names.iter().any(|n| n.contains("other.json")), "{names:?}");
    }

    #[test]
    fn a_restore_never_writes_through_a_symlink() {
        let h = host();
        let store = Store::new(&h.root).unwrap();
        let lane = store.load().unwrap().workspaces["demo/l1"].clone();
        let key = create(&store, &lane).unwrap().key;
        let (manifest, _) = entries(&store.archive_file(&key));
        // An archive whose files leave the lane: a symlink, then a file under it.
        let outside = h.top.join("outside");
        std::fs::create_dir_all(&outside).unwrap();
        let crafted = h.root.join("archives/crafted.tar.zst");
        let mut tar =
            tar::Builder::new(zstd::Encoder::new(File::create(&crafted).unwrap(), 3).unwrap());
        let mut put = |name: &str, bytes: &[u8]| {
            let mut header = tar::Header::new_gnu();
            header.set_size(bytes.len() as u64);
            header.set_mode(0o644);
            tar.append_data(&mut header, name, bytes).unwrap();
        };
        put(MANIFEST, &serde_json::to_vec(&manifest).unwrap());
        put(DIFF, b"");
        let mut link = tar::Header::new_gnu();
        link.set_entry_type(tar::EntryType::Symlink);
        link.set_size(0);
        tar.append_link(&mut link, "files/out", &outside).unwrap();
        let mut header = tar::Header::new_gnu();
        header.set_size(5);
        header.set_mode(0o644);
        tar.append_data(&mut header, "files/out/pwned", &b"pwned"[..])
            .unwrap();
        tar.into_inner().unwrap().finish().unwrap();

        std::fs::remove_dir_all(&h.lane).unwrap();
        let refused = restore(&crafted, &h.lane, false, &BTreeMap::new());
        assert!(
            format!("{:#}", refused.err().unwrap()).contains("through a symlink"),
            "the restore must name the escape"
        );
        assert!(!outside.join("pwned").exists());
        assert!(!h.lane.exists());
    }

    #[test]
    fn file_names_from_git_are_kept_byte_for_byte() {
        use std::os::unix::ffi::OsStrExt;
        let listed = paths(b"plain\0caf\xe9.txt\0");
        assert_eq!(listed.len(), 2);
        assert_eq!(listed[1].as_os_str().as_bytes(), b"caf\xe9.txt");
    }

    /// macOS file systems refuse names that are not UTF-8, so only Linux can hold one.
    #[cfg(target_os = "linux")]
    #[test]
    fn an_untracked_file_whose_name_is_not_utf8_is_archived_and_restored() {
        use std::os::unix::ffi::OsStrExt;
        let h = host();
        let name = std::ffi::OsStr::from_bytes(b"caf\xe9.txt");
        std::fs::write(h.lane.join(name), "latin-1 name").unwrap();
        archive(&h);
        call(&h.root, restore_op(true));
        assert_eq!(
            std::fs::read_to_string(h.lane.join(name)).unwrap(),
            "latin-1 name"
        );
    }
}
