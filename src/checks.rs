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
    /// Named, persistent checkouts (`check --lane <name>`) for work that keeps state
    /// between jobs or that other jobs point at by path.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lanes: Option<LaneConfig>,
    /// Tool versions the checkout pins, verified before setup: a host whose tool differs
    /// fails the check as a setup failure, with both versions in the log.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub toolchain: Vec<ToolchainCheck>,
    /// Variables the setup steps get from the running host's `setup_env_from`, and only
    /// they: the values are unset before the check runs. A host without one leaves it
    /// unset, so setup can fall back (`if [ -n "${NPM_TOKEN:-}" ]; then …; else …; fi`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub setup_env: Vec<String>,
    /// Memory cap for `run:` checks without `--mem` (default: the daemon's default).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub run_memory: Option<String>,
}

/// Job variables carrying a host's `setup_env_from` commands (`<prefix><NAME>`).
pub const ENV_FROM_PREFIX: &str = "FLEETQ_ENV_FROM_";
/// The `setup_env` names a check asks the host for, space-separated.
pub const SETUP_ENV_NAMES: &str = "FLEETQ_SETUP_ENV";

/// A shell variable name that setup_env may set and later unset: not one the shell or the
/// job's own environment depends on.
pub fn setup_env_name_ok(name: &str) -> bool {
    !name.is_empty()
        && !name.starts_with(|c: char| c.is_ascii_digit())
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
        && !name.starts_with("FLEETQ_")
        && ![
            "PATH",
            "HOME",
            "USER",
            "LOGNAME",
            "SHELL",
            "IFS",
            "PWD",
            "OLDPWD",
            "TMPDIR",
            "LANG",
            "PS4",
            "ENV",
            "BASH_ENV",
            "SHELLOPTS",
            "CDPATH",
        ]
        .contains(&name)
}

/// One pinned tool: the first line of `version_file` (in the checkout) must equal the
/// output of `command`. A checkout without the file is not checked.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ToolchainCheck {
    pub name: String,
    pub version_file: String,
    pub command: String,
}

/// Where a repo's lanes live on a host and what a lane keeps between jobs.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct LaneConfig {
    /// Directory holding the lanes, relative to the host's home (or absolute).
    pub root: String,
    /// Untracked paths moved out of a lane before it is cleaned, into
    /// `stash_dir/<lane>-<time>/`: each job starts clean and no run's output is lost.
    #[serde(default)]
    pub stash: Vec<String>,
    /// Where stashed paths go. Default: `stash` next to `root`.
    #[serde(default)]
    pub stash_dir: Option<String>,
    /// Untracked paths the clean keeps in place (default: `node_modules`).
    #[serde(default = "default_keep")]
    pub keep: Vec<String>,
}
fn default_keep() -> Vec<String> {
    vec!["node_modules".into()]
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
        for name in &self.setup_env {
            ensure!(
                setup_env_name_ok(name),
                "repos {}: setup_env {name:?} is not a usable variable name",
                self.name
            );
        }
        for t in &self.toolchain {
            ensure!(
                !t.name.is_empty() && !t.command.is_empty() && !t.version_file.is_empty(),
                "repos {}: toolchain entries need name, version_file and command",
                self.name
            );
        }
        if let Some(l) = &self.lanes {
            ensure!(
                !l.root.is_empty(),
                "repos {}: lanes.root is empty",
                self.name
            );
            for p in l.stash.iter().chain(&l.keep) {
                ensure!(
                    !p.is_empty() && !p.starts_with('/') && !p.split('/').any(|c| c == ".."),
                    "repos {}: lanes path {p:?} must be relative, inside the lane",
                    self.name
                );
            }
        }
        if let Some(m) = &self.run_memory {
            crate::config::bytes(m)
                .with_context(|| format!("repos {}: run_memory {m:?}", self.name))?;
        }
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

/// Why a repository cannot be checked when no `[[repos]]` entry matches it: the entries
/// there are, the file to add one to and a starter entry for this repository.
pub fn unknown_repo(repos: &[RepoConfig], url: &str, config: Option<&Path>) -> String {
    let known = if repos.is_empty() {
        "none configured".to_string()
    } else {
        let names: Vec<&str> = repos.iter().map(|r| r.name.as_str()).collect();
        format!("configured: {}", names.join(", "))
    };
    let tail: Vec<&str> = url.rsplit('/').filter(|s| !s.is_empty()).take(2).collect();
    let name = tail.first().copied().unwrap_or("repo");
    let matches = tail
        .iter()
        .rev()
        .map(|s| regex::escape(s))
        .collect::<Vec<_>>()
        .join("/");
    let whereto = match config {
        Some(p) => format!("add it to {}, then run `fleetq reload`", p.display()),
        None => "the daemon has no configuration file: start it with --config <file> holding"
            .to_string(),
    };
    format!(
        "no [[repos]] entry matches {url} ({known})\n{whereto}:\n\n[[repos]]\nname = \"{name}\"\nmatch = '.*/{matches}'\nbase = \"origin/main\"\n[repos.checks.tests]\nrun = \"<test command> {{files}}\""
    )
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

/// The name (without `.git`) of the repo cache a check with dedupe key `key` uses, on
/// every host.
/// The name of a repository's cache on a host: one per repository, so each sync after
/// the first is an incremental bundle.
pub fn repo_cache_stem(url: &str) -> String {
    let digest = Sha256::digest(url.as_bytes());
    format!("{digest:x}")[..16].to_string()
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
    /// The check's own command (inside `script`).
    pub command: String,
    /// Dedupe key: same repo, tree, check, files and configuration ⇒ same result.
    pub key: String,
    /// The named lane the check runs in, if any.
    pub lane: Option<String>,
}

impl Plan {
    /// The stem of the host cache this check syncs its commit into.
    pub fn cache_stem(&self) -> String {
        repo_cache_stem(&self.repo.url)
    }
    /// Run in the repo's lane `name` instead of a fresh worktree.
    pub fn in_lane(mut self, cfg: &RepoConfig, name: &str) -> Result<Self> {
        let lanes = cfg
            .lanes
            .as_ref()
            .with_context(|| format!("repo {} has no [repos.lanes]", cfg.name))?;
        ensure!(
            !name.is_empty()
                && !name.starts_with('.')
                && name
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || "._-".contains(c)),
            "lane name {name:?}: use letters, digits, '.', '_' and '-'"
        );
        self.script = lane_script(lanes, name, cfg, &self.command);
        self.key = format!("{}-lane-{name}", &self.key[..16]);
        self.lane = Some(name.into());
        Ok(self)
    }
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
                memory: cfg.run_memory.clone(),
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
    let script = checkout_script(cfg, &command);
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
        command,
        key,
        lane: None,
        repo,
    })
}

/// Printed (on stderr) just before the check's own command runs: output without it
/// failed in sync, checkout or setup.
pub const CHECK_MARKER: &str = "== check: ";

/// Where a failed check failed, from its output and exit code. Exit 127 is the shell's
/// "command not found": a missing tool is the host's problem even inside the check.
pub fn failed_in(stderr: impl std::io::BufRead, exit_code: Option<i32>) -> crate::model::FailedIn {
    let reached_check = || {
        stderr
            .split(b'\n')
            .map_while(|l| l.ok())
            .any(|l| l.starts_with(CHECK_MARKER.as_bytes()))
    };
    if exit_code != Some(127) && reached_check() {
        crate::model::FailedIn::Check
    } else {
        crate::model::FailedIn::Setup
    }
}

/// The job command. A retry runs in its killed attempt's directory, so the worktree that
/// attempt left there (on disk, or only registered and locked) is cleared first.
/// Expects `FLEETQ_REPO_CACHE` (a bare repository on the running host),
/// `FLEETQ_COMMIT`, and optionally `FLEETQ_SOURCE` + `FLEETQ_REF` to fetch the commit from.
pub fn checkout_script(cfg: &RepoConfig, command: &str) -> String {
    let mut s = String::from(CACHE_PREAMBLE);
    s.push_str(
        r#"wt="$PWD/wt"
rm -rf "$wt"
cache_lock
git -C "$cache" worktree prune || true
git -C "$cache" worktree add -q -f -f --detach "$wt" "$FLEETQ_COMMIT" || { cache_unlock; exit 1; }
cache_unlock
trap 'cd /; cache_lock; git -C "$cache" worktree remove --force "$wt" >/dev/null 2>&1 || { rm -rf "$wt"; git -C "$cache" worktree prune; }; cache_unlock' EXIT
cd "$wt"
"#,
    );
    push_steps(&mut s, cfg, command);
    s
}

// One cache serves every check of its repository on the host, so its worktree list is
// changed under a lock: a directory, which macOS and Linux both make atomically. A lock
// left by a killed job is broken after 5 minutes.
const CACHE_PREAMBLE: &str = r#"set -eu
cache="$FLEETQ_REPO_CACHE"
[ -d "$cache" ] || git init -q --bare "$cache"
cache_lock() {
  n=0
  until mkdir "$cache/fleetq-worktree.lock" 2>/dev/null; do
    n=$((n + 1))
    if [ "$n" -ge 3000 ]; then rm -rf "$cache/fleetq-worktree.lock"; n=0; fi
    sleep 0.1
  done
}
cache_unlock() { rmdir "$cache/fleetq-worktree.lock" 2>/dev/null || true; }
if [ -n "${FLEETQ_SOURCE:-}" ]; then git -C "$cache" fetch -q "$FLEETQ_SOURCE" "+$FLEETQ_REF:$FLEETQ_REF"; fi
cache_lock
git -C "$cache" worktree prune || true
cache_unlock
"#;

/// The job command for a lane: a persistent clone under the lane root, moved to the
/// commit, its stash paths moved aside and everything else untracked (but `keep`)
/// cleaned. An existing clone from elsewhere is reused: the commit is fetched from the
/// cache by path.
pub fn lane_script(lanes: &LaneConfig, name: &str, cfg: &RepoConfig, command: &str) -> String {
    let under_home = |p: &str| {
        if p.starts_with('/') || p.starts_with("~/") {
            crate::hosts::shell_word(p)
        } else {
            format!("\"$HOME\"/{}", crate::hosts::shell_word(p))
        }
    };
    let root = under_home(&lanes.root);
    let stash_dir = match &lanes.stash_dir {
        Some(d) => under_home(d),
        None => format!("\"$(dirname {root})\"/stash"),
    };
    let mut s = String::from(CACHE_PREAMBLE);
    s.push_str(&format!(
        r#"lane={root}/{name}
mkdir -p {root}
[ -d "$lane/.git" ] || git clone -q --no-checkout "$cache" "$lane"
git -C "$lane" fetch -q "$cache" "$FLEETQ_REF"
git -C "$lane" checkout -qf --detach "$FLEETQ_COMMIT"
stash={stash_dir}/{name}-$(date +%Y%m%dT%H%M%S)
for s in {stash}; do
  if [ -n "$s" ] && [ -e "$lane/$s" ]; then mkdir -p "$stash/$(dirname "$s")"; mv "$lane/$s" "$stash/$s"; fi
done
if [ -d "$stash" ]; then printf '== run stores moved to %s\n' "$stash" >&2; fi
git -C "$lane" clean -fdxq{keep}
cd "$lane"
"#,
        name = quote(name),
        // An empty word keeps the loop valid when nothing is stashed.
        stash = std::iter::once("''".to_string())
            .chain(lanes.stash.iter().map(|p| quote(p)))
            .collect::<Vec<_>>()
            .join(" "),
        keep = lanes
            .keep
            .iter()
            .map(|k| format!(" -e {}", quote(k)))
            .collect::<String>(),
    ));
    push_steps(&mut s, cfg, command);
    s
}

/// The toolchain checks, setup and the check, in a subshell whose status is the job's:
/// some shells (macOS /bin/sh) exit 0 after an expansion error when an EXIT trap runs.
fn push_steps(s: &mut String, cfg: &RepoConfig, command: &str) {
    s.push_str("set +e\n(\nset -eu\n");
    for t in &cfg.toolchain {
        s.push_str(&format!(
            r#"if [ -f {file} ]; then
  want=$(head -n 1 {file} | tr -d ' \r')
  have=$({command} 2>/dev/null | head -n 1 | tr -d ' \r' || true)
  if [ "$want" != "$have" ]; then
    printf '== toolchain: %s is %s here, but %s pins %s\n' {name} "${{have:-missing}}" {file} "$want" >&2
    exit 1
  fi
fi
"#,
            file = quote(&t.version_file),
            name = quote(&t.name),
            command = t.command,
        ));
    }
    if !cfg.setup_env.is_empty() {
        // Never traced: the values must not reach the log.
        s.push_str("set +x\n");
    }
    for name in &cfg.setup_env {
        s.push_str(&format!(
            r#"unset {name}
if [ -n "${{{p}{name}:-}}" ]; then
  {name}=$(/bin/sh -c "${p}{name}" 2>/dev/null) || {name}=
  if [ -n "${name}" ]; then export {name}; else unset {name}; printf '== setup_env: {name} unavailable on this host\n' >&2; fi
fi
"#,
            p = ENV_FROM_PREFIX
        ));
    }
    for step in &cfg.setup {
        s.push_str(&format!(
            "printf '%s\\n' {} >&2\n{step}\n",
            quote(&format!("== setup: {step}"))
        ));
    }
    for name in &cfg.setup_env {
        s.push_str(&format!("unset {name} {ENV_FROM_PREFIX}{name}\n"));
    }
    s.push_str(&format!(
        "printf '%s\\n' {} >&2\n{command}\n",
        quote(&format!("{CHECK_MARKER}{command}"))
    ));
    s.push_str(")\nexit $?\n");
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
    fn checks_of_one_repository_at_different_commits_share_one_cache() {
        let cfg = repo_cfg();
        let lint = What::Named {
            name: "typecheck".into(),
        };
        let mut later = at();
        later.commit = "c1".into();
        later.tree = "t1".into();
        let first = plan(at(), &cfg, &lint).unwrap();
        let second = plan(later, &cfg, &lint).unwrap();
        assert_ne!(first.key, second.key, "two different checks");
        assert_eq!(first.cache_stem(), second.cache_stem());
        assert_eq!(first.cache_stem(), repo_cache_stem("github.com/acme/web"));
        let mut other = at();
        other.url = "github.com/acme/api".into();
        assert_ne!(
            plan(other, &cfg, &lint).unwrap().cache_stem(),
            first.cache_stem()
        );
    }

    #[test]
    fn an_unknown_repository_names_the_file_to_add_it_to_and_an_entry_that_matches_it() {
        let config = Path::new("/home/me/.config/fleetq/config.toml");
        let message = unknown_repo(&[repo_cfg()], "github.com/acme/my.api", Some(config));
        assert!(message
            .starts_with("no [[repos]] entry matches github.com/acme/my.api (configured: web)\n"));
        assert!(message
            .contains("add it to /home/me/.config/fleetq/config.toml, then run `fleetq reload`"));
        let entry = message.split_once("\n\n").unwrap().1;
        let parsed: toml::Value = toml::from_str(entry).unwrap();
        let added: RepoConfig = parsed["repos"][0].clone().try_into().unwrap();
        assert_eq!(added.name, "my.api");
        assert!(RepoConfig::find(std::slice::from_ref(&added), "github.com/acme/my.api").is_some());
        assert!(RepoConfig::find(&[added], "github.com/acme/myXapi").is_none());
        let bare = unknown_repo(&[], "/srv/scratch", None);
        assert!(bare.contains("(none configured)"));
        assert!(bare.contains("start it with --config <file> holding:"));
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
        let run = What::Run {
            command: "make docs".into(),
        };
        assert_eq!(plan(at(), &cfg, &run).unwrap().memory_bytes, None);
        let mut sized = repo_cfg();
        sized.run_memory = Some("8GiB".into());
        assert_eq!(
            plan(at(), &sized, &run).unwrap().memory_bytes,
            Some(8 << 30),
            "a run check takes the repo's run_memory"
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
    fn a_retry_checks_out_over_the_worktree_its_killed_attempt_left() {
        let dir = tempfile::tempdir().unwrap();
        let git = |args: &[&str]| {
            let out = Command::new("git").args(args).output().unwrap();
            assert!(
                out.status.success(),
                "{args:?}: {}",
                String::from_utf8_lossy(&out.stderr)
            );
        };
        let src = dir.path().join("src");
        let cache = dir.path().join("cache.git");
        let work = dir.path().join("job/work");
        let (src_s, cache_s) = (src.to_str().unwrap(), cache.to_str().unwrap());
        git(&["init", "-q", src_s]);
        git(&[
            "-C",
            src_s,
            "-c",
            "user.name=t",
            "-c",
            "user.email=t@t",
            "commit",
            "-q",
            "--allow-empty",
            "-m",
            "x",
        ]);
        git(&["clone", "-q", "--bare", src_s, cache_s]);
        std::fs::create_dir_all(&work).unwrap();
        let wt = work.join("wt");
        let script = checkout_script(
            &toml::from_str("name = \"web\"\nmatch = \"x\"").unwrap(),
            "test -f .git",
        );
        let attempt = || {
            Command::new("sh")
                .arg("-c")
                .arg(&script)
                .current_dir(&work)
                .env("FLEETQ_REPO_CACHE", &cache)
                .env("FLEETQ_COMMIT", "HEAD")
                .output()
                .unwrap()
        };
        // Killed mid-run: the worktree is still on disk and registered.
        git(&[
            "-C",
            cache_s,
            "worktree",
            "add",
            "-q",
            "--detach",
            wt.to_str().unwrap(),
            "HEAD",
        ]);
        let out = attempt();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        // Killed during cleanup: the directory is gone but still registered (and locked).
        git(&[
            "-C",
            cache_s,
            "worktree",
            "add",
            "-q",
            "--detach",
            wt.to_str().unwrap(),
            "HEAD",
        ]);
        git(&["-C", cache_s, "worktree", "lock", wt.to_str().unwrap()]);
        std::fs::remove_dir_all(&wt).unwrap();
        let out = attempt();
        assert!(
            out.status.success(),
            "{}",
            String::from_utf8_lossy(&out.stderr)
        );
        assert!(!wt.exists(), "the worktree is removed after the check");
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
