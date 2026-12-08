//! Intent-level checks: `check {repo, commit, what}`. What each intent runs is per-repo
//! configuration (`[[repos]]`). A check job's command is a generated script that checks
//! the commit out into a per-run git worktree (from a per-host bare cache), runs the
//! repo's setup and the check, then removes the worktree.

use anyhow::{bail, ensure, Context, Result};
use regex::Regex;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, path::Path, process::Command};

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct CheckConfig {
    /// Shell command run in the worktree. `{files}` expands to the quoted file list.
    pub run: String,
    /// Output parser: tsc, bun, cargo or generic.
    #[serde(default)]
    pub parser: Parser,
    #[serde(default)]
    pub heavy: bool,
    /// A test list longer than this makes the job heavy.
    #[serde(default)]
    pub heavy_over: Option<usize>,
    #[serde(default)]
    pub timeout: Option<String>,
    #[serde(default)]
    pub memory: Option<String>,
    /// Memory when the check runs as heavy (for example a test list over `heavy_over`).
    #[serde(default)]
    pub memory_heavy: Option<String>,
}
/// How a check's output is read into failures.
#[derive(Debug, Clone, Copy, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Parser {
    Tsc,
    Bun,
    Cargo,
    #[default]
    Generic,
}
impl Parser {
    /// Failures have keys that survive line shifts, so a baseline can be compared.
    pub fn has_stable_keys(self) -> bool {
        self != Self::Generic
    }
    /// Failing test files can be re-run on their own (flaky detection).
    pub fn reruns_failures(self) -> bool {
        matches!(self, Self::Bun | Self::Cargo)
    }
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct RepoConfig {
    pub name: String,
    /// Regex over the normalized origin URL (`github.com/acme/web`).
    #[serde(rename = "match")]
    pub matches: String,
    /// Base branch for baselines and touched tests.
    #[serde(default = "default_base")]
    pub base: String,
    /// Run once per worktree before the check (for example dependency install).
    #[serde(default)]
    pub setup: Vec<String>,
    /// Labels every check of this repo carries (placement rules match them).
    #[serde(default)]
    pub labels: Vec<String>,
    #[serde(default)]
    pub checks: BTreeMap<String, CheckConfig>,
    /// `tests:touched` maps a changed file to tests with these patterns
    /// (`{dir}`, `{stem}`, `{ext}`); a changed test file is always included.
    #[serde(default)]
    pub touched: Vec<String>,
    /// Which check `tests:[files]` and `tests:touched` use.
    #[serde(default = "default_tests")]
    pub tests_check: String,
}
fn default_base() -> String {
    "origin/main".into()
}
fn default_tests() -> String {
    "tests".into()
}

impl RepoConfig {
    pub fn validate(&self) -> Result<()> {
        Regex::new(&self.matches).with_context(|| format!("repos {}: match", self.name))?;
        for (name, c) in &self.checks {
            for (field, v) in [
                ("timeout", &c.timeout),
                ("memory", &c.memory),
                ("memory_heavy", &c.memory_heavy),
            ] {
                if let Some(v) = v {
                    let ok = if field == "timeout" {
                        crate::config::duration(v).map(|_| ())
                    } else {
                        crate::config::bytes(v).map(|_| ())
                    };
                    ok.with_context(|| format!("repos {}: checks.{name}.{field}", self.name))?;
                }
            }
        }
        Ok(())
    }
    pub fn find<'a>(repos: &'a [RepoConfig], url: &str) -> Option<&'a RepoConfig> {
        repos
            .iter()
            .find(|r| Regex::new(&r.matches).is_ok_and(|re| re.is_match(url)))
    }
}

/// What to check.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum What {
    /// A configured check by name (`typecheck`, `lint`, ...).
    Named {
        name: String,
    },
    Tests {
        files: Vec<String>,
    },
    TestsTouched,
    /// Any command, run in the checked-out worktree after the repo's setup.
    Run {
        command: String,
    },
}
impl What {
    /// `typecheck`, `lint`, `tests:a.ts,b.ts`, `tests:touched`.
    pub fn parse(s: &str) -> Result<Self> {
        Ok(match s.split_once(':') {
            Some(("run", command)) if !command.trim().is_empty() => Self::Run {
                command: command.into(),
            },
            Some(("tests", "touched")) => Self::TestsTouched,
            Some(("tests", files)) => Self::Tests {
                files: files
                    .split(',')
                    .filter(|f| !f.is_empty())
                    .map(String::from)
                    .collect(),
            },
            None if !s.is_empty() => Self::Named { name: s.into() },
            _ => bail!("what must be a check name, tests:<files> or tests:touched"),
        })
    }
    pub fn label(&self) -> String {
        match self {
            Self::Named { name } => name.clone(),
            Self::Tests { .. } => "tests".into(),
            Self::TestsTouched => "tests:touched".into(),
            Self::Run { .. } => "run".into(),
        }
    }
}

/// The temporary ref a check job fetches its commit through.
pub fn job_ref(id: &str) -> String {
    format!("refs/fleetq/{id}")
}

/// Facts about the caller's repository at one commit.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RepoAt {
    pub path: String,
    /// Normalized origin (`github.com/acme/web`), or the path when there is no origin.
    pub url: String,
    pub commit: String,
    pub tree: String,
}

/// Run git in `path`; the trimmed stdout, or an error carrying git's stderr.
pub(crate) fn git(path: &str, args: &[&str]) -> Result<String> {
    let out = Command::new("git")
        .arg("-C")
        .arg(path)
        .args(args)
        .output()?;
    ensure!(
        out.status.success(),
        "git {}: {}",
        args.join(" "),
        String::from_utf8_lossy(&out.stderr).trim()
    );
    Ok(String::from_utf8(out.stdout)?.trim().to_string())
}

/// `git@github.com:acme/web.git`, `https://github.com/acme/web` → `github.com/acme/web`.
pub fn normalize_url(raw: &str) -> String {
    let s = raw.trim().trim_end_matches('/').trim_end_matches(".git");
    let s = s.split_once("://").map_or(s, |(_, rest)| rest);
    let s = s.rsplit_once('@').map_or(s, |(_, rest)| rest);
    s.replacen(':', "/", 1)
}

pub fn resolve_repo(path: &str, commit: Option<&str>) -> Result<RepoAt> {
    let top = git(path, &["rev-parse", "--show-toplevel"])?;
    let commit = git(
        &top,
        &[
            "rev-parse",
            "--verify",
            &format!("{}^{{commit}}", commit.unwrap_or("HEAD")),
        ],
    )?;
    let tree = git(&top, &["rev-parse", &format!("{commit}^{{tree}}")])?;
    let url = git(&top, &["remote", "get-url", "origin"])
        .map(|u| normalize_url(&u))
        .unwrap_or_else(|_| top.clone());
    Ok(RepoAt {
        path: top,
        url,
        commit,
        tree,
    })
}

pub fn merge_base(repo: &RepoAt, base: &str) -> Result<String> {
    git(&repo.path, &["merge-base", &repo.commit, base])
}

/// Test files for `tests:touched`: changed test files plus mapped tests that exist at the commit.
pub fn touched_tests(repo: &RepoAt, cfg: &RepoConfig) -> Result<Vec<String>> {
    let base = merge_base(repo, &cfg.base)?;
    let changed = git(&repo.path, &["diff", "--name-only", &base, &repo.commit])?;
    let exists = |p: &str| {
        git(
            &repo.path,
            &["cat-file", "-e", &format!("{}:{p}", repo.commit)],
        )
        .is_ok()
    };
    let mut out: Vec<String> = Vec::new();
    for file in changed.lines().filter(|l| !l.is_empty()) {
        let p = Path::new(file);
        let stem = p.file_stem().and_then(|s| s.to_str()).unwrap_or("");
        let is_test = stem.ends_with(".test") || stem.ends_with("_test") || stem.ends_with(".spec");
        if is_test && exists(file) {
            out.push(file.into());
            continue;
        }
        let dir = p.parent().and_then(|d| d.to_str()).unwrap_or("");
        let ext = p.extension().and_then(|s| s.to_str()).unwrap_or("");
        for pattern in &cfg.touched {
            let candidate = pattern
                .replace("{dir}", dir)
                .replace("{stem}", stem)
                .replace("{ext}", ext)
                .trim_start_matches('/')
                .to_string();
            if exists(&candidate) {
                out.push(candidate);
            }
        }
    }
    out.sort();
    out.dedup();
    Ok(out)
}

/// A resolved check: everything the daemon needs to queue it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Plan {
    pub repo: RepoAt,
    pub repo_name: String,
    pub check: String,
    pub files: Vec<String>,
    pub parser: Parser,
    pub heavy: bool,
    pub timeout_ms: Option<u64>,
    pub memory_bytes: Option<u64>,
    pub labels: Vec<String>,
    pub script: String,
    /// Dedupe key: same repo, tree, check, files and configuration ⇒ same result.
    pub key: String,
}

fn quote(s: &str) -> String {
    format!("'{}'", s.replace('\'', "'\\''"))
}

pub fn plan(repo: RepoAt, cfg: &RepoConfig, what: &What) -> Result<Plan> {
    let run_check;
    let (check, files) = match what {
        What::Named { name } => (name.clone(), Vec::new()),
        What::Tests { files } => (cfg.tests_check.clone(), files.clone()),
        What::TestsTouched => (cfg.tests_check.clone(), touched_tests(&repo, cfg)?),
        // The command is part of the dedupe key through `files`.
        What::Run { command } => ("run".to_string(), vec![command.clone()]),
    };
    let c = match what {
        What::Run { command } => {
            run_check = CheckConfig {
                run: command.clone(),
                parser: Parser::Generic,
                heavy: false,
                heavy_over: None,
                timeout: None,
                memory: None,
                memory_heavy: None,
            };
            &run_check
        }
        _ => cfg
            .checks
            .get(&check)
            .with_context(|| format!("repo {} has no check named {check:?}", cfg.name))?,
    };
    for f in files.iter().filter(|_| !matches!(what, What::Run { .. })) {
        ensure!(
            !f.starts_with('/') && !f.split('/').any(|p| p == ".."),
            "test file {f:?} must be relative to the repository root"
        );
    }
    let file_args = match what {
        What::Run { .. } => String::new(),
        _ => files.iter().map(|f| quote(f)).collect::<Vec<_>>().join(" "),
    };
    let command = c.run.replace("{files}", &file_args);
    let heavy = c.heavy || c.heavy_over.is_some_and(|n| files.len() > n);
    let script = checkout_script(&cfg.setup, &command);
    let mut hasher = Sha256::new();
    for part in [
        &repo.url,
        &repo.tree,
        &check,
        &files.join("\n"),
        &serde_json::to_string(cfg)?,
    ] {
        hasher.update(part.as_bytes());
        hasher.update([0]);
    }
    let key = format!("{:x}", hasher.finalize())[..32].to_string();
    Ok(Plan {
        repo_name: cfg.name.clone(),
        check,
        files,
        parser: c.parser,
        heavy,
        timeout_ms: c
            .timeout
            .as_deref()
            .map(crate::config::duration)
            .transpose()?,
        memory_bytes: match (heavy, &c.memory_heavy) {
            (true, Some(m)) => Some(crate::config::bytes(m)?),
            _ => c.memory.as_deref().map(crate::config::bytes).transpose()?,
        },
        labels: cfg.labels.clone(),
        script,
        key,
        repo,
    })
}

/// Printed (on stderr) just before the check's own command runs: output without it
/// failed in sync, checkout or setup.
pub const CHECK_MARKER: &str = "== check: ";

/// Where a failed check failed, from its output.
pub fn failed_in(output: &str) -> crate::model::FailedIn {
    if output.lines().any(|l| l.starts_with(CHECK_MARKER)) {
        crate::model::FailedIn::Check
    } else {
        crate::model::FailedIn::Setup
    }
}

/// The job command. Expects `FLEETQ_REPO_CACHE` (a bare repository on the running host),
/// `FLEETQ_COMMIT`, and optionally `FLEETQ_SOURCE` + `FLEETQ_REF` to fetch the commit from.
pub fn checkout_script(setup: &[String], command: &str) -> String {
    let mut s = String::from(
        r#"set -eu
cache="$FLEETQ_REPO_CACHE"
[ -d "$cache" ] || git init -q --bare "$cache"
if [ -n "${FLEETQ_SOURCE:-}" ]; then git -C "$cache" fetch -q "$FLEETQ_SOURCE" "+$FLEETQ_REF:$FLEETQ_REF"; fi
wt="$PWD/wt"
git -C "$cache" worktree add -q --detach "$wt" "$FLEETQ_COMMIT"
trap 'cd /; git -C "$cache" worktree remove --force "$wt" >/dev/null 2>&1 || rm -rf "$wt"' EXIT
cd "$wt"
"#,
    );
    for step in setup {
        s.push_str(&format!(
            "printf '%s\\n' {} >&2\n{step}\n",
            quote(&format!("== setup: {step}"))
        ));
    }
    s.push_str(&format!(
        "printf '%s\\n' {} >&2\n{command}\n",
        quote(&format!("{CHECK_MARKER}{command}"))
    ));
    s
}

#[cfg(test)]
mod tests {
    use super::*;

    fn repo_cfg() -> RepoConfig {
        toml::from_str(
            r#"
            name = "web"
            match = "github.com/acme/web"
            setup = ["bun install --frozen-lockfile"]
            touched = ["{dir}/{stem}.test.ts"]
            [checks.typecheck]
            run = "bun run typecheck"
            parser = "tsc"
            heavy = true
            timeout = "45m"
            [checks.tests]
            run = "bun test {files}"
            parser = "bun"
            heavy_over = 1
            memory = "4GiB"
            memory_heavy = "14GiB"
            "#,
        )
        .unwrap()
    }
    fn at() -> RepoAt {
        RepoAt {
            path: "/r".into(),
            url: "github.com/acme/web".into(),
            commit: "c0".into(),
            tree: "t0".into(),
        }
    }

    #[test]
    fn urls_normalize_across_forms() {
        for u in [
            "git@github.com:acme/web.git",
            "https://github.com/acme/web",
            "ssh://git@github.com/acme/web.git/",
        ] {
            assert_eq!(normalize_url(u), "github.com/acme/web", "{u}");
        }
    }

    #[test]
    fn what_parses_intents() {
        assert_eq!(
            What::parse("typecheck").unwrap(),
            What::Named {
                name: "typecheck".into()
            }
        );
        assert_eq!(What::parse("tests:touched").unwrap(), What::TestsTouched);
        assert_eq!(
            What::parse("tests:a.test.ts,b.test.ts").unwrap(),
            What::Tests {
                files: vec!["a.test.ts".into(), "b.test.ts".into()]
            }
        );
        assert!(What::parse("").is_err());
        assert_eq!(
            What::parse("run:make docs").unwrap(),
            What::Run {
                command: "make docs".into()
            }
        );
    }

    #[test]
    fn plans_resolve_commands_classes_and_stable_keys() {
        let cfg = repo_cfg();
        let p = plan(
            at(),
            &cfg,
            &What::Named {
                name: "typecheck".into(),
            },
        )
        .unwrap();
        assert!(p.heavy && p.parser == Parser::Tsc && p.timeout_ms == Some(45 * 60_000));
        assert!(
            p.script.contains("bun install --frozen-lockfile")
                && p.script.contains("bun run typecheck")
        );
        let t = plan(
            at(),
            &cfg,
            &What::Tests {
                files: vec!["a b.test.ts".into(), "c.test.ts".into()],
            },
        )
        .unwrap();
        assert!(t.heavy, "more files than heavy_over");
        assert_eq!(
            t.memory_bytes,
            Some(14 << 30),
            "a heavy test list gets memory_heavy"
        );
        assert!(t.script.contains("bun test 'a b.test.ts' 'c.test.ts'"));
        // A hostile file name is quoted in the command and never expanded in progress output.
        let evil = plan(
            at(),
            &cfg,
            &What::Tests {
                files: vec!["$(touch pwned).test.ts".into()],
            },
        )
        .unwrap();
        assert!(!evil.script.contains("\"== check"), "{}", evil.script);
        assert!(evil.script.contains("'$(touch pwned).test.ts'"));
        let again = plan(
            at(),
            &cfg,
            &What::Named {
                name: "typecheck".into(),
            },
        )
        .unwrap();
        assert_eq!(p.key, again.key);
        let mut other = at();
        other.tree = "t1".into();
        assert_ne!(
            p.key,
            plan(
                other,
                &cfg,
                &What::Named {
                    name: "typecheck".into()
                }
            )
            .unwrap()
            .key
        );
        assert!(plan(
            at(),
            &cfg,
            &What::Named {
                name: "lint".into()
            }
        )
        .is_err());
        assert!(plan(
            at(),
            &cfg,
            &What::Tests {
                files: vec!["../x".into()]
            }
        )
        .is_err());
    }

    #[test]
    fn touched_tests_map_changes_in_a_real_repo() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().to_str().unwrap();
        let run = |args: &[&str]| {
            let ok = Command::new("git")
                .arg("-C")
                .arg(p)
                .args(args)
                .output()
                .unwrap();
            assert!(
                ok.status.success(),
                "{args:?}: {}",
                String::from_utf8_lossy(&ok.stderr)
            );
        };
        run(&["init", "-q", "-b", "main"]);
        run(&["config", "user.email", "t@t"]);
        run(&["config", "user.name", "t"]);
        std::fs::create_dir_all(dir.path().join("src")).unwrap();
        for f in ["src/a.ts", "src/a.test.ts", "src/b.ts"] {
            std::fs::write(dir.path().join(f), "x").unwrap();
        }
        run(&["add", "-A"]);
        run(&["commit", "-qm", "base"]);
        run(&["branch", "base"]);
        std::fs::write(dir.path().join("src/a.ts"), "y").unwrap();
        std::fs::write(dir.path().join("src/b.ts"), "y").unwrap();
        run(&["commit", "-qam", "change"]);
        let mut cfg = repo_cfg();
        cfg.base = "base".into();
        let repo = resolve_repo(p, None).unwrap();
        assert_eq!(touched_tests(&repo, &cfg).unwrap(), ["src/a.test.ts"]);
    }
}
