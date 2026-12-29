//! A job's source: a directory or a git revision, packed when the job is submitted and
//! unpacked into the job's own directory on whichever host it runs on. The caller no
//! longer copies a tree to every host a job might be placed on.
//!
//! - A directory inside a git work tree ships what git would commit now: tracked files as
//!   they are on disk, and untracked files that are not ignored (no `node_modules`, no
//!   build output). It goes through a temporary index and `git archive`, so the
//!   repository's own index and HEAD are untouched.
//! - Any other directory ships every file under it.
//! - A git revision of the repository at the job's `cwd` ships that commit's tree.

use anyhow::{bail, ensure, Context, Result};
use serde::{Deserialize, Serialize};
use std::{
    path::{Path, PathBuf},
    process::Command,
};

/// The packed source in a job's directory on the coordinator, kept until the job ends.
pub const ARCHIVE: &str = "source.tar.gz";
/// Where a job's source is unpacked, inside its run directory.
pub const UNPACKED: &str = "src";
/// The largest packed source a job may carry.
pub const MAX_BYTES: u64 = 1 << 30;

/// What a job carries, as its status shows it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct JobSource {
    /// In words: `git work tree /home/me/web`, `directory /tmp/x`, `main at 1a2b3c4d`.
    pub what: String,
    /// The packed size.
    pub bytes: u64,
}

/// A packed source waiting to be handed to its job.
#[derive(Debug)]
pub struct Packed {
    pub path: PathBuf,
    pub source: JobSource,
}
impl Packed {
    /// Give the archive to the job whose directory is `dir`.
    pub fn place(&self, dir: &Path) -> Result<()> {
        crate::native::private_dir(dir)?;
        let to = dir.join(ARCHIVE);
        if std::fs::rename(&self.path, &to).is_err() {
            std::fs::copy(&self.path, &to).context("copy the job's source")?;
            let _ = std::fs::remove_file(&self.path);
        }
        Ok(())
    }
    /// Drop an archive no job took (a refused or repeated submission).
    pub fn discard(self) {
        let _ = std::fs::remove_file(&self.path);
    }
}

/// Pack `source` (a directory, or a git revision of the repository at `cwd`) into a new
/// archive under `staging`.
pub fn pack(cwd: &Path, source: &str, staging: &Path) -> Result<Packed> {
    ensure!(!source.is_empty(), "source is empty");
    crate::native::private_dir(staging)?;
    let path = staging.join(format!("{}.tar.gz", uuid::Uuid::new_v4()));
    let dir = cwd.join(source);
    let packed = if dir.is_dir() {
        let dir = dir
            .canonicalize()
            .with_context(|| format!("source {}", dir.display()))?;
        pack_dir(&dir, &path, staging)
    } else {
        pack_revision(cwd, source, &path)
    };
    let what = match packed {
        Ok(what) => what,
        Err(e) => {
            let _ = std::fs::remove_file(&path);
            return Err(e);
        }
    };
    let bytes = std::fs::metadata(&path).context("the packed source")?.len();
    if bytes > MAX_BYTES {
        let _ = std::fs::remove_file(&path);
        bail!(
            "source {what} is {} packed, over the {} limit: ship a smaller tree",
            gib(bytes),
            gib(MAX_BYTES)
        );
    }
    Ok(Packed {
        path,
        source: JobSource { what, bytes },
    })
}

fn gib(bytes: u64) -> String {
    format!("{:.1} GiB", bytes as f64 / (1u64 << 30) as f64)
}

fn pack_dir(dir: &Path, out: &Path, staging: &Path) -> Result<String> {
    let d = dir.to_string_lossy();
    let top = match git(&d, &["rev-parse", "--show-toplevel"], &[]) {
        Ok(top) => top,
        Err(_) => {
            plain_tar(dir, out)?;
            return Ok(format!("directory {d}"));
        }
    };
    // `git add -A` into a temporary index, seeded from the real one so unchanged files
    // are not hashed again; the repository's own index is never written.
    let index = staging.join(format!("index-{}", uuid::Uuid::new_v4()));
    let real = git(
        &d,
        &["rev-parse", "--path-format=absolute", "--git-path", "index"],
        &[],
    )?;
    if Path::new(&real).exists() {
        std::fs::copy(&real, &index).context("copy the git index")?;
    }
    let env = [("GIT_INDEX_FILE", index.to_string_lossy().into_owned())];
    let tree = git(&top, &["add", "-A"], &env).and_then(|_| git(&top, &["write-tree"], &env));
    let _ = std::fs::remove_file(&index);
    let tree = tree.context("snapshot the work tree")?;
    let prefix = git(&d, &["rev-parse", "--show-prefix"], &[])?;
    let treeish = format!("{tree}:{}", prefix.trim_end_matches('/'));
    archive(&top, &treeish, out)?;
    Ok(format!("git work tree {d}"))
}

fn pack_revision(cwd: &Path, revision: &str, out: &Path) -> Result<String> {
    let c = cwd.to_string_lossy();
    let commit = git(
        &c,
        &[
            "rev-parse",
            "--verify",
            "--quiet",
            &format!("{revision}^{{commit}}"),
        ],
        &[],
    )
    .map_err(|_| {
        anyhow::anyhow!("source {revision:?} is neither a directory nor a git revision in {c}")
    })?;
    archive(&c, &commit, out)?;
    Ok(format!("{revision} at {}", &commit[..commit.len().min(8)]))
}

fn archive(repo: &str, treeish: &str, out: &Path) -> Result<()> {
    git(
        repo,
        &[
            "archive",
            "--format=tar.gz",
            "-o",
            &out.to_string_lossy(),
            treeish,
        ],
        &[],
    )
    .map(|_| ())
}

/// Every file under `dir`. macOS tar leaves out extended attributes and AppleDouble
/// files, which another host's tar would warn about or unpack as `._name`.
fn plain_tar(dir: &Path, out: &Path) -> Result<()> {
    let mut tar = Command::new("tar");
    if cfg!(target_os = "macos") {
        tar.env("COPYFILE_DISABLE", "1")
            .args(["--no-mac-metadata", "--no-xattrs"]);
    }
    let result = tar
        .arg("-czf")
        .arg(out)
        .arg("-C")
        .arg(dir)
        .arg(".")
        .output();
    let result = result.context("start tar")?;
    ensure!(
        result.status.success(),
        "tar {}: {}",
        dir.display(),
        String::from_utf8_lossy(&result.stderr).trim()
    );
    Ok(())
}

/// Unpack a job's archive into `into`, which is created fresh.
pub fn unpack(archive: &Path, into: &Path) -> Result<()> {
    if into.exists() {
        std::fs::remove_dir_all(into).context("clear the source directory")?;
    }
    crate::native::private_dir(into)?;
    let out = Command::new("tar")
        .arg("-xzf")
        .arg(archive)
        .arg("-C")
        .arg(into)
        .output()
        .context("start tar")?;
    ensure!(
        out.status.success(),
        "unpack the job's source: {}",
        String::from_utf8_lossy(&out.stderr).trim()
    );
    Ok(())
}

/// The shell step that unpacks an archive arriving on stdin into `dir`, on a host.
pub fn unpack_command(dir: &str) -> String {
    let d = crate::hosts::shell_word(dir);
    format!("rm -rf {d} && mkdir -p {d} && tar -xzf - -C {d}")
}

fn git(dir: &str, args: &[&str], env: &[(&str, String)]) -> Result<String> {
    let out = Command::new("git")
        .arg("-C")
        .arg(dir)
        .args(args)
        .envs(env.iter().map(|(k, v)| (k, v)))
        .output()
        .context("start git")?;
    ensure!(
        out.status.success(),
        "git {}: {}",
        args.first().unwrap_or(&""),
        String::from_utf8_lossy(&out.stderr).trim()
    );
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sh(dir: &Path, script: &str) {
        let ok = Command::new("/bin/sh")
            .arg("-c")
            .arg(script)
            .current_dir(dir)
            .env("GIT_AUTHOR_NAME", "t")
            .env("GIT_AUTHOR_EMAIL", "t@t")
            .env("GIT_COMMITTER_NAME", "t")
            .env("GIT_COMMITTER_EMAIL", "t@t")
            .status()
            .unwrap()
            .success();
        assert!(ok, "{script}");
    }

    fn files(dir: &Path) -> Vec<String> {
        let mut found = Vec::new();
        let mut stack = vec![dir.to_path_buf()];
        while let Some(d) = stack.pop() {
            for e in std::fs::read_dir(&d).unwrap() {
                let p = e.unwrap().path();
                if p.is_dir() {
                    stack.push(p);
                } else {
                    let rel = p.strip_prefix(dir).unwrap().to_string_lossy().into_owned();
                    found.push(rel);
                }
            }
        }
        found.sort();
        found
    }

    fn repo(root: &Path) -> PathBuf {
        let r = root.join("repo");
        std::fs::create_dir(&r).unwrap();
        sh(
            &r,
            "git init -q -b main && mkdir -p sub node_modules && echo one > a && echo x > sub/s \
             && echo dep > node_modules/d && printf 'node_modules\\n*.log\\n' > .gitignore \
             && git add -A && git commit -qm one && echo two > a && echo new > b && echo l > c.log",
        );
        r
    }

    #[test]
    fn a_work_tree_ships_what_git_would_commit_now_and_leaves_the_repository_alone() {
        let tmp = tempfile::tempdir().unwrap();
        let r = repo(tmp.path());
        let index_before = std::fs::read(r.join(".git/index")).unwrap();
        let packed = pack(&r, ".", &tmp.path().join("staging")).unwrap();
        assert!(
            packed.source.what.starts_with("git work tree "),
            "{:?}",
            packed.source
        );
        let out = tmp.path().join("out");
        unpack(&packed.path, &out).unwrap();
        assert_eq!(files(&out), [".gitignore", "a", "b", "sub/s"]);
        assert_eq!(std::fs::read_to_string(out.join("a")).unwrap(), "two\n");
        assert_eq!(std::fs::read(r.join(".git/index")).unwrap(), index_before);
        let status = git(&r.to_string_lossy(), &["status", "--porcelain"], &[]).unwrap();
        assert_eq!(
            status, "M a\n?? b",
            "the work tree and its index are unchanged"
        );
        assert_eq!(
            std::fs::read_dir(tmp.path().join("staging"))
                .unwrap()
                .count(),
            1
        );
    }

    #[test]
    fn a_subdirectory_ships_only_itself() {
        let tmp = tempfile::tempdir().unwrap();
        let r = repo(tmp.path());
        let packed = pack(&r, "sub", &tmp.path().join("staging")).unwrap();
        let out = tmp.path().join("out");
        unpack(&packed.path, &out).unwrap();
        assert_eq!(files(&out), ["s"]);
    }

    #[test]
    fn a_revision_ships_its_commit_and_a_plain_directory_ships_every_file() {
        let tmp = tempfile::tempdir().unwrap();
        let r = repo(tmp.path());
        let staging = tmp.path().join("staging");
        let packed = pack(&r, "HEAD", &staging).unwrap();
        assert!(
            packed.source.what.starts_with("HEAD at "),
            "{:?}",
            packed.source
        );
        let out = tmp.path().join("out");
        unpack(&packed.path, &out).unwrap();
        assert_eq!(files(&out), [".gitignore", "a", "sub/s"]);
        assert_eq!(std::fs::read_to_string(out.join("a")).unwrap(), "one\n");

        let plain = tmp.path().join("plain");
        std::fs::create_dir_all(plain.join("deep")).unwrap();
        std::fs::write(plain.join("deep/f"), "f").unwrap();
        let packed = pack(tmp.path(), "plain", &staging).unwrap();
        assert!(packed.source.what.starts_with("directory "));
        unpack(&packed.path, &out).unwrap();
        assert_eq!(
            files(&out),
            ["deep/f"],
            "unpacking replaces the earlier copy"
        );

        let missing = pack(&r, "no-such-branch", &staging).unwrap_err();
        assert!(
            missing
                .to_string()
                .contains("neither a directory nor a git revision"),
            "{missing:#}"
        );
        assert_eq!(
            std::fs::read_dir(&staging).unwrap().count(),
            2,
            "a failed pack leaves nothing behind"
        );
    }

    #[test]
    fn a_placed_archive_moves_into_the_job_directory() {
        let tmp = tempfile::tempdir().unwrap();
        let r = repo(tmp.path());
        let packed = pack(&r, "HEAD", &tmp.path().join("staging")).unwrap();
        let job = tmp.path().join("jobs/1");
        packed.place(&job).unwrap();
        assert!(job.join(ARCHIVE).is_file() && !packed.path.exists());
        assert_eq!(
            unpack_command("/w/j 1/src"),
            "rm -rf '/w/j 1/src' && mkdir -p '/w/j 1/src' && tar -xzf - -C '/w/j 1/src'"
        );
    }
}
