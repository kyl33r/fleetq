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

use super::{Archive, Store, Workspace};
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
/// NUL-separated paths from `git ls-files -z`.
fn paths(bytes: &[u8]) -> Vec<String> {
    bytes
        .split(|b| *b == 0)
        .filter(|p| !p.is_empty())
        .map(|p| String::from_utf8_lossy(p).into_owned())
        .collect()
}

/// Of `ids`, the commits (or tags) the repository in `dir` has.
fn present(dir: &Path, ids: &BTreeSet<String>) -> Result<BTreeSet<String>> {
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
fn cache_of(store: &Store, lane: &Path) -> Option<PathBuf> {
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
fn files_under(base: &Path, path: &Path, out: &mut BTreeSet<String>) {
    let Ok(meta) = std::fs::symlink_metadata(path) else {
        return;
    };
    if meta.is_dir() {
        for entry in std::fs::read_dir(path).into_iter().flatten().flatten() {
            files_under(base, &entry.path(), out);
        }
    } else if let Some(rel) = path.strip_prefix(base).ok().and_then(Path::to_str) {
        out.insert(rel.to_string());
    }
}

/// Archive the lane `w`. The working copy is left as it is; the caller removes it.
pub fn create(store: &Store, w: &Workspace) -> Result<(String, Archive)> {
    create_capped(store, w, UNTRACKED_CAP)
}

pub(super) fn create_capped(store: &Store, w: &Workspace, cap: u64) -> Result<(String, Archive)> {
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
    std::fs::create_dir_all(file.parent().context("archive directory")?)?;
    let scratch = Scratch::new(&file)?;

    // The bundle: what HEAD and the refs reach that the cache's refs do not.
    let base = cache_of(store, lane);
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
    let bundle = walked.iter().any(|l| !l.starts_with('-'));
    let bundle_file = scratch.0.join(BUNDLE);
    if bundle {
        let mut args: Vec<String> = ["bundle", "create", "-q"].map(String::from).to_vec();
        args.push(bundle_file.to_string_lossy().into_owned());
        args.push("HEAD".into());
        args.extend(refs.keys().cloned());
        args.extend(boundary.iter().map(|b| format!("^{b}")));
        git(
            lane,
            &args.iter().map(String::as_str).collect::<Vec<_>>(),
            None,
        )?;
    }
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
    };
    let written = write(
        &scratch, &file, lane, w, &record, head, branch, refs, bundle, cap,
    );
    match written {
        Ok(bytes) => Ok((key, Archive { bytes, ..record })),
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
) -> Result<u64> {
    let diff = git(lane, DIFF_ARGS, None)?;
    // Result paths first: they are archived whole, ignored or not.
    let mut results = BTreeSet::new();
    for p in &w.results {
        files_under(lane, &lane.join(p), &mut results);
    }
    let in_results = |p: &str| {
        w.results
            .iter()
            .any(|r| Path::new(p.trim_end_matches('/')).starts_with(r))
    };
    let mut keep: BTreeSet<String> = results.clone();
    let mut skipped = Vec::new();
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
            path: p.clone(),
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
    let mut tar = tar::Builder::new(zstd::Encoder::new(File::create(&partial)?, 3)?);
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
            .with_context(|| format!("archive {p}"))?;
    }
    let out = tar.into_inner()?.finish()?;
    out.sync_all()?;
    std::fs::rename(&partial, file)?;
    Ok(std::fs::metadata(file)?.len())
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
            },
        )
        .unwrap()
    }
    /// Archive `demo/l1` and remove its working copy, as an eviction does.
    fn archive(h: &Host) -> serde_json::Value {
        let store = Store::new(&h.root).unwrap();
        let lane = store.load().unwrap().workspaces["demo/l1"].clone();
        super::super::archive_lane(&store, &lane).unwrap()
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
        untracked: BTreeMap<String, (Vec<u8>, u32, Option<PathBuf>)>,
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
             git -C root/repos/demo.git fetch -q ../../../src '+HEAD:refs/fleetq/j1'
             git clone -q --no-checkout root/repos/demo.git lanes/l1 2>/dev/null
             git -C lanes/l1 fetch -q ../../root/repos/demo.git refs/fleetq/j1
             git -C lanes/l1 checkout -qf --detach FETCH_HEAD",
        );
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
                        setup: vec!["echo again > .setup-ran".into()],
                        results: vec![".eval-artifacts".into()],
                    },
                );
                Ok(())
            })
            .unwrap();
        Host {
            _tmp: tmp,
            root,
            cache,
            lane,
        }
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
        let (key, _) = create_capped(&store, &w, 1000).unwrap();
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
}
