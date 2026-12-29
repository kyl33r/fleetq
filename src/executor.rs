//! How a job is executed on its host. The daemon always runs a local supervisor; the
//! executor decides what that supervisor runs and whose outcome counts.
//!
//! - `Local`: the supervisor runs the job itself.
//! - `Ssh`: the supervisor runs `fleetq __remote`, which starts the job under a supervisor
//!   on the host over plain ssh and fetches the outcome the host reported.

use crate::{
    hosts::HostConfig,
    model::{CommandSpec, Context, JobState, Outcome, RunSpec},
    remote::{REMOTE_RESULT, REMOTE_SPEC},
};
use anyhow::Result;
use std::path::Path;

pub trait Executor {
    /// The spec the local supervisor runs for `job` (written to `dir/spec.json`).
    fn supervised_spec(&self, dir: &Path, job: RunSpec) -> Result<RunSpec>;
    /// The job's outcome, given what the local supervisor reported.
    fn outcome(&self, _dir: &Path, supervised: Outcome) -> Outcome {
        supervised
    }
}

/// The executor for a job placed on `host` (None or a local host: run here).
pub fn for_host(host: Option<&HostConfig>) -> Box<dyn Executor> {
    match host {
        Some(h) if !h.is_local() => Box::new(Ssh(h.clone())),
        _ => Box::new(Local),
    }
}

pub struct Local;
impl Executor for Local {
    fn supervised_spec(&self, _dir: &Path, job: RunSpec) -> Result<RunSpec> {
        Ok(job)
    }
}

/// A remote host reached over ssh.
pub struct Ssh(pub HostConfig);
impl Executor for Ssh {
    /// The job's real spec goes to the host; the local spec only supervises the helper.
    fn supervised_spec(&self, dir: &Path, job: RunSpec) -> Result<RunSpec> {
        crate::native::atomic_json(&dir.join(REMOTE_SPEC), &job)?;
        let exe = std::env::current_exe()?
            .into_os_string()
            .into_string()
            .map_err(|_| anyhow::anyhow!("non-UTF8 executable path"))?;
        // The helper needs only what ssh needs from the daemon's own environment.
        let mut names = vec!["PATH", "HOME", "USER", "LOGNAME", "SSH_AUTH_SOCK", "LANG"];
        // The liveness windows a test shortens are read by the helper and by the host.
        if cfg!(feature = "test-seams") {
            names.extend([
                crate::remote::LINK_SILENCE_SEAM,
                crate::supervisor::HEARTBEAT_LOSS_SEAM,
            ]);
        }
        let env = names
            .iter()
            .filter_map(|k| std::env::var(k).ok().map(|v| (k.to_string(), v)))
            .collect();
        Ok(RunSpec {
            id: job.id.clone(),
            context: Context {
                command: CommandSpec::Exec {
                    argv: vec![
                        exe,
                        "__remote".into(),
                        serde_json::to_string(&self.0)?,
                        dir.to_string_lossy().into_owned(),
                    ],
                },
                cwd: dir.to_string_lossy().into_owned(),
                env,
                umask: Some(0o077),
            },
            // Room to upload, start and fetch around the remote job's own deadline.
            timeout_ms: job.timeout_ms.saturating_add(120_000),
            // The helper bundles the commit for the host: the first sync of a large
            // repository (full history) can take gigabytes in git.
            memory_bytes: 4 << 30,
            monitor_ms: job.monitor_ms.max(200),
            log_cap_bytes: job.log_cap_bytes,
            stall_after_ms: None,
            stall_min_cpu_ms: 0,
            stall_requires_pressure: true,
            stall_class: None,
            hooks: Vec::new(),
            hook_env: Default::default(),
            // The job's lane and cache are on the host; this side keeps only its own directory.
            workspace: job.workspace.as_ref().map(|u| crate::disk::Usage {
                lane: None,
                ..u.clone()
            }),
            relay: true,
            pause_budget_ms: job.pause_budget_ms,
            rerun: job.rerun,
            keepalive: false,
            detach_on_eof: false,
            sync_timeout_ms: None,
            source: None,
        })
    }
    /// The outcome the host reported, when the helper fetched one. A limit the local
    /// supervisor put on the helper is passed to the host as a cancel, so the host reports
    /// `Cancelled`; the limit's own state and message stand instead.
    fn outcome(&self, dir: &Path, supervised: Outcome) -> Outcome {
        let Some(host) = std::fs::read(dir.join(REMOTE_RESULT))
            .ok()
            .and_then(|b| serde_json::from_slice::<Outcome>(&b).ok())
        else {
            return supervised;
        };
        let helper_stopped = !matches!(
            supervised.state,
            JobState::Cancelled | JobState::Succeeded | JobState::Failed
        );
        if host.state == JobState::Cancelled && helper_stopped {
            return Outcome {
                state: supervised.state,
                message: supervised.message,
                ..host
            };
        }
        host
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn host_reported(dir: &Path, state: JobState, message: &str) {
        let o = Outcome {
            state,
            elapsed_ms: 7,
            ..Outcome::interrupted(message)
        };
        std::fs::write(dir.join(REMOTE_RESULT), serde_json::to_vec(&o).unwrap()).unwrap();
    }

    fn supervised(state: JobState, message: &str) -> Outcome {
        Outcome {
            state,
            ..Outcome::interrupted(message)
        }
    }

    #[test]
    fn a_limit_the_helper_hit_is_not_reported_as_a_client_cancel() {
        let dir = tempfile::tempdir().unwrap();
        let ssh = Ssh(HostConfig::local("host-a", 1));
        host_reported(dir.path(), JobState::Cancelled, "withdrawn by client");
        for state in [
            JobState::TimedOut,
            JobState::MemoryExceeded,
            JobState::MonitoringFailed,
            JobState::OomKilled,
        ] {
            let o = ssh.outcome(dir.path(), supervised(state, "the helper's limit"));
            assert_eq!(o.state, state);
            assert_eq!(o.message.as_deref(), Some("the helper's limit"));
            assert_eq!(o.elapsed_ms, 7, "the host's figures stay");
        }
    }

    #[test]
    fn the_host_outcome_counts_otherwise() {
        let dir = tempfile::tempdir().unwrap();
        let ssh = Ssh(HostConfig::local("host-a", 1));
        host_reported(dir.path(), JobState::Cancelled, "withdrawn by client");
        let o = ssh.outcome(
            dir.path(),
            supervised(JobState::Cancelled, "withdrawn by client"),
        );
        assert_eq!(o.state, JobState::Cancelled);
        host_reported(
            dir.path(),
            JobState::TimedOut,
            "queue wall-clock limit exceeded",
        );
        let o = ssh.outcome(dir.path(), supervised(JobState::Failed, "helper exited 1"));
        assert_eq!(o.state, JobState::TimedOut);
        assert_eq!(
            o.message.as_deref(),
            Some("queue wall-clock limit exceeded")
        );
    }
}
