//! Per-host job hooks: shell commands a host runs when a matching job starts and ends,
//! with the job's facts in the environment. For example, write a lock file while a
//! high-priority job runs, so other tools on that host can yield to it.
//!
//! ```toml
//! [[hosts.hooks]]
//! name = "priority-lock"
//! when = { priority = "high" }
//! on_start = 'echo "$FLEETQ_PID $FLEETQ_STARTED $FLEETQ_WHAT" > ~/locks/"$FLEETQ_JOB_ID".lock'
//! on_end = 'rm -f ~/locks/"$FLEETQ_JOB_ID".lock'
//! ```
//!
//! Hooks run on the host that runs the job, inside its supervisor: `on_start` once the job
//! has started (FLEETQ_PID is its process), `on_end` after it ended and its tree is gone.
//! They are bounded (10 s) and can never fail the job; their output goes to the job's
//! supervisor log. `on_end` should be idempotent: if a supervisor is lost, the daemon runs
//! it again on the host.
//!
//! `at = "dispatch"` runs `on_start` as soon as a remote job is placed, before its commit
//! is synced and its setup runs, in a holder process on the host (`fleetq __hold`) that
//! lives until the job ends: FLEETQ_PID is that holder, so "a live pid" means "this job is
//! dispatched and not finished". The holder runs `on_end` when the job ends, or when its
//! ssh connection drops (FLEETQ_STATE=interrupted). On the local host, dispatch is start.

use crate::{model::Job, rules::WhenConfig};
use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    io::BufRead,
    process::{Command, Stdio},
    time::{Duration, Instant},
};

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct HookConfig {
    pub name: String,
    #[serde(default)]
    pub when: WhenConfig,
    #[serde(default)]
    pub at: HookAt,
    #[serde(default)]
    pub on_start: Option<String>,
    #[serde(default)]
    pub on_end: Option<String>,
}

/// When `on_start` runs: once the job's process started, or as soon as it is dispatched.
#[derive(Debug, Clone, Copy, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum HookAt {
    #[default]
    Start,
    Dispatch,
}
impl HookAt {
    fn is_start(&self) -> bool {
        *self == Self::Start
    }
}

/// A hook chosen for one job, carried in its run spec to the host.
#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Default)]
pub struct HookSpec {
    pub name: String,
    #[serde(default, skip_serializing_if = "HookAt::is_start")]
    pub at: HookAt,
    #[serde(default)]
    pub on_start: Option<String>,
    #[serde(default)]
    pub on_end: Option<String>,
}

const HOOK_TIMEOUT: Duration = Duration::from_secs(10);

/// The job's facts as hook environment. A `key=value` label also becomes
/// `FLEETQ_LABEL_<KEY>=value` (key upper-cased, other characters as `_`).
pub fn job_env(job: &Job, host: &str) -> BTreeMap<String, String> {
    let mut env = BTreeMap::from([
        ("FLEETQ_JOB_ID".to_string(), job.id.clone()),
        ("FLEETQ_HOST".into(), host.into()),
        (
            "FLEETQ_PRIORITY".into(),
            serde_json::to_value(job.priority)
                .ok()
                .and_then(|v| v.as_str().map(String::from))
                .unwrap_or_default(),
        ),
        ("FLEETQ_KIND".into(), job.kind().into()),
        ("FLEETQ_LABELS".into(), job.labels.join(",")),
        (
            "FLEETQ_SESSION".into(),
            job.session.clone().unwrap_or_default(),
        ),
        ("FLEETQ_REPO".into(), job.repo.clone().unwrap_or_default()),
        ("FLEETQ_ATTEMPT".into(), job.attempt.to_string()),
    ]);
    let what = match &job.check {
        Some(c) => format!(
            "{} {}@{}",
            job.kind(),
            c.repo_name,
            &c.commit[..c.commit.len().min(9)]
        ),
        None => job.kind().to_string(),
    };
    env.insert("FLEETQ_WHAT".into(), what);
    for label in &job.labels {
        if let Some((k, v)) = label.split_once('=') {
            let key: String = k
                .chars()
                .map(|c| {
                    if c.is_ascii_alphanumeric() {
                        c.to_ascii_uppercase()
                    } else {
                        '_'
                    }
                })
                .collect();
            env.insert(format!("FLEETQ_LABEL_{key}"), v.into());
        }
    }
    env
}

/// The hooks of `host` that apply to `job`.
pub fn for_job(host: &crate::hosts::HostConfig, job: &Job) -> Vec<HookSpec> {
    host.hooks
        .iter()
        .filter(|h| crate::rules::when_matches(&h.when, job).unwrap_or(false))
        .map(|h| HookSpec {
            name: h.name.clone(),
            at: h.at,
            on_start: h.on_start.clone(),
            on_end: h.on_end.clone(),
        })
        .collect()
}

/// A neutral job, for validating `when` matchers at load.
pub fn probe_job() -> Job {
    serde_json::from_value(serde_json::json!({
        "id": "probe", "sequence": 0, "state": "queued", "emergency": false,
        "requested_timeout_ms": 1, "queue_limit_ms": 1, "max_memory_bytes": 1,
        "submitted_at_ms": 0, "started_at_ms": null, "cancellation_requested": false,
        "stats": {"sampled_at_ms": 0, "rss_bytes": 0, "footprint_bytes": 0,
                  "peak_sampled_rss_bytes": 0, "peak_sampled_footprint_bytes": 0,
                  "sampled_process_count": 0},
        "outcome": null
    }))
    .expect("probe job")
}

/// `2026-12-05T13:00:56Z` from Unix milliseconds.
pub fn iso_utc(ms: u64) -> String {
    let secs = ms / 1000;
    let (days, rem) = ((secs / 86_400) as i64, secs % 86_400);
    // Civil date from days since 1970-01-01 (Howard Hinnant's algorithm).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60
    )
}

/// Run one hook command with `env` added. Never fails: problems are reported on stderr.
pub fn run(name: &str, phase: &str, command: &str, env: &BTreeMap<String, String>) {
    let child = Command::new("/bin/sh")
        .arg("-c")
        .arg(command)
        .envs(env)
        .stdin(Stdio::null())
        .spawn();
    let mut child = match child {
        Ok(c) => c,
        Err(e) => {
            eprintln!("fleetq: hook {name} {phase}: {e}");
            return;
        }
    };
    let deadline = Instant::now() + HOOK_TIMEOUT;
    loop {
        match child.try_wait() {
            Ok(Some(status)) if status.success() => return,
            Ok(Some(status)) => {
                eprintln!("fleetq: hook {name} {phase} exited with {status}");
                return;
            }
            Ok(None) if Instant::now() < deadline => std::thread::sleep(Duration::from_millis(20)),
            _ => {
                let _ = child.kill();
                let _ = child.wait();
                eprintln!(
                    "fleetq: hook {name} {phase} timed out after {}s",
                    HOOK_TIMEOUT.as_secs()
                );
                return;
            }
        }
    }
}

/// Run every hook's `on_start`, with the job's process and start time added.
pub fn start(hooks: &[HookSpec], env: &BTreeMap<String, String>, pid: i32, started_ms: u64) {
    let mut env = env.clone();
    env.insert("FLEETQ_PID".into(), pid.to_string());
    env.insert("FLEETQ_STARTED".into(), iso_utc(started_ms));
    for h in hooks {
        if let Some(cmd) = &h.on_start {
            run(&h.name, "on_start", cmd, &env);
        }
    }
}

/// Run every hook's `on_end`, with the job's final state added.
pub fn end(hooks: &[HookSpec], env: &BTreeMap<String, String>, state: &str) {
    let mut env = env.clone();
    env.insert("FLEETQ_STATE".into(), state.into());
    for h in hooks {
        if let Some(cmd) = &h.on_end {
            run(&h.name, "on_end", cmd, &env);
        }
    }
}

/// What a dispatch holder needs: the hooks it runs and the job facts they see.
#[derive(Debug, Deserialize, Serialize)]
pub struct HoldSpec {
    pub hooks: Vec<HookSpec>,
    pub env: BTreeMap<String, String>,
}

/// The line `fleetq __hold` prints once its hooks' `on_start` ran.
pub const HELD: &str = "held";

/// `fleetq __hold`: read a [`HoldSpec`] line from stdin, run `on_start` with this process
/// as FLEETQ_PID, print [`HELD`], then wait for the job's final state as the next line.
/// End of input without one (the caller or its connection is gone) means `interrupted`.
pub fn hold() -> Result<i32> {
    // The connection closing must not stop the holder before it runs `on_end`.
    unsafe {
        libc::signal(libc::SIGHUP, libc::SIG_IGN);
    }
    let mut lines = std::io::stdin().lock().lines();
    let spec: HoldSpec =
        serde_json::from_str(&lines.next().context("no hold spec")??).context("hold spec")?;
    // Stdout carries only the acknowledgement: the hooks' own output goes to stderr.
    let ack = unsafe { libc::dup(1) };
    anyhow::ensure!(ack >= 0, "dup stdout: {}", std::io::Error::last_os_error());
    unsafe {
        libc::dup2(2, 1);
    }
    start(
        &spec.hooks,
        &spec.env,
        std::process::id() as i32,
        crate::model::wall_ms(),
    );
    {
        use std::{io::Write, os::fd::FromRawFd};
        let mut ack = unsafe { std::fs::File::from_raw_fd(ack) };
        let _ = writeln!(ack, "{HELD}");
    }
    let state = match lines.next() {
        Some(Ok(s)) if !s.trim().is_empty() => s.trim().to_string(),
        _ => {
            // Nobody reads our output any more: keep writes from failing the holder or
            // its hooks.
            if let Ok(null) = std::fs::OpenOptions::new().write(true).open("/dev/null") {
                use std::os::fd::AsRawFd;
                for fd in [1, 2] {
                    unsafe {
                        libc::dup2(null.as_raw_fd(), fd);
                    }
                }
            }
            "interrupted".into()
        }
    };
    end(&spec.hooks, &spec.env, &state);
    Ok(0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn iso_dates_are_correct() {
        assert_eq!(iso_utc(0), "1970-01-01T00:00:00Z");
        assert_eq!(iso_utc(951_782_400_000), "2000-02-29T00:00:00Z");
        assert_eq!(iso_utc(1_796_389_256_000), "2026-12-04T13:00:56Z");
    }

    #[test]
    fn hooks_see_job_facts_and_cannot_hang() {
        let dir = tempfile::tempdir().unwrap();
        let out = dir.path().join("lock");
        let env = BTreeMap::from([
            ("FLEETQ_JOB_ID".to_string(), "j1".to_string()),
            ("FLEETQ_LABEL_PANE".to_string(), "tui".to_string()),
        ]);
        let hooks = [HookSpec {
            name: "lock".into(),
            at: HookAt::Start,
            on_start: Some(format!(
                "printf '%s %s %s' \"$FLEETQ_LABEL_PANE\" \"$FLEETQ_PID\" \"$FLEETQ_STARTED\" > {}",
                out.display()
            )),
            on_end: Some(format!("rm -f {}", out.display())),
        }];
        start(&hooks, &env, 4242, 0);
        assert_eq!(
            std::fs::read_to_string(&out).unwrap(),
            "tui 4242 1970-01-01T00:00:00Z"
        );
        end(&hooks, &env, "succeeded");
        assert!(!out.exists());
        // A failing hook is reported, not fatal.
        run("broken", "on_start", "exit 3", &env);
    }
}
