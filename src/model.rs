use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Default)]
#[serde(rename_all = "snake_case")]
pub enum MaintenanceMode {
    #[default]
    Running,
    Paused,
    FinishAccepted,
}

#[derive(Debug)]
pub struct MaintenanceError;
impl std::fmt::Display for MaintenanceError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("admission closed for maintenance; this submission was not accepted; retry the same token after resume")
    }
}
impl std::error::Error for MaintenanceError {}

pub fn wall_ms() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum CommandSpec {
    Exec { argv: Vec<String> },
    Shell { command: String, shell: String },
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Context {
    pub command: CommandSpec,
    pub cwd: String,
    pub env: BTreeMap<String, String>,
    #[serde(default)]
    pub umask: Option<u32>,
}
/// Stands in for an environment value removed from a finished job's records.
pub const REDACTED_ENV_VALUE: &str = "<redacted>";
impl Context {
    /// Replace every environment value, keeping the names. Returns whether
    /// anything changed, so already-redacted records are not rewritten.
    pub fn redact_env(&mut self) -> bool {
        let mut changed = false;
        for value in self.env.values_mut() {
            if value != REDACTED_ENV_VALUE {
                *value = REDACTED_ENV_VALUE.into();
                changed = true;
            }
        }
        changed
    }
}
/// Submission priority. Ordering is High first; `Ord` follows declaration order.
#[derive(
    Debug,
    Clone,
    Copy,
    Serialize,
    Deserialize,
    PartialEq,
    Eq,
    PartialOrd,
    Ord,
    Hash,
    Default,
    rmcp::schemars::JsonSchema,
)]
#[schemars(crate = "rmcp::schemars")]
#[serde(rename_all = "snake_case")]
pub enum Priority {
    High,
    #[default]
    Normal,
    Low,
}
impl Priority {
    pub const ALL: [Priority; 3] = [Self::High, Self::Normal, Self::Low];
    /// One level more urgent (High stays High).
    pub fn raised(self) -> Self {
        match self {
            Self::Low => Self::Normal,
            _ => Self::High,
        }
    }
}

/// Public job state. Serialized as its snake_case name, so the wire format
/// is unchanged from the string states it replaces.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum JobState {
    Queued,
    Starting,
    Running,
    Cancelling,
    Succeeded,
    Failed,
    TimedOut,
    MemoryExceeded,
    Cancelled,
    SpawnFailed,
    MonitoringFailed,
    Interrupted,
    /// Little CPU progress for the stall window while memory was under pressure.
    Stalled,
    /// Killed by the kernel OOM killer.
    OomKilled,
}
impl JobState {
    pub const ALL: [JobState; 14] = [
        Self::Queued,
        Self::Starting,
        Self::Running,
        Self::Cancelling,
        Self::Succeeded,
        Self::Failed,
        Self::TimedOut,
        Self::MemoryExceeded,
        Self::Cancelled,
        Self::SpawnFailed,
        Self::MonitoringFailed,
        Self::Interrupted,
        Self::Stalled,
        Self::OomKilled,
    ];
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Queued => "queued",
            Self::Starting => "starting",
            Self::Running => "running",
            Self::Cancelling => "cancelling",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::TimedOut => "timed_out",
            Self::MemoryExceeded => "memory_exceeded",
            Self::Cancelled => "cancelled",
            Self::SpawnFailed => "spawn_failed",
            Self::MonitoringFailed => "monitoring_failed",
            Self::Interrupted => "interrupted",
            Self::Stalled => "stalled",
            Self::OomKilled => "oom_killed",
        }
    }
    pub fn parse(s: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|state| state.as_str() == s)
    }
    pub fn is_active(self) -> bool {
        matches!(self, Self::Starting | Self::Running | Self::Cancelling)
    }
    pub fn is_terminal(self) -> bool {
        self != Self::Queued && !self.is_active()
    }
    /// Process exit code a waiting client reports for this terminal state.
    /// `Failed` uses the command's own code, so it is not decided here.
    pub fn exit_code(self) -> Option<i32> {
        match self {
            Self::Succeeded => Some(0),
            Self::TimedOut => Some(124),
            Self::MemoryExceeded => Some(125),
            Self::MonitoringFailed => Some(126),
            Self::SpawnFailed => Some(127),
            Self::Cancelled => Some(130),
            Self::Interrupted => Some(131),
            Self::Stalled => Some(132),
            Self::OomKilled => Some(133),
            _ => None,
        }
    }
}
impl std::fmt::Display for JobState {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.as_str())
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct Stats {
    pub sampled_at_ms: u64,
    pub rss_bytes: u64,
    pub footprint_bytes: u64,
    pub peak_sampled_rss_bytes: u64,
    pub peak_sampled_footprint_bytes: u64,
    pub sampled_process_count: usize,
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Outcome {
    pub state: JobState,
    pub exit_code: Option<i32>,
    pub signal: Option<i32>,
    pub message: Option<String>,
    pub finished_at_ms: u64,
    pub elapsed_ms: u64,
    pub command_user_cpu_seconds: f64,
    pub command_system_cpu_seconds: f64,
    pub command_max_rss_bytes: u64,
    pub stdout_truncated: bool,
    pub stderr_truncated: bool,
    pub stats: Stats,
    /// The job never started (a clean or restore held its workspace): queue it again.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub requeue: bool,
    /// The attempt ended because the connection to its host was lost. Nobody can say
    /// from here whether the run has ended there, so it is never retried by itself: a
    /// retry could run beside it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub link_lost: bool,
    /// Time a memory pool held the job stopped. It is not part of `elapsed_ms`.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub paused_ms: u64,
}
fn is_zero(n: &u64) -> bool {
    *n == 0
}
impl Outcome {
    /// The watchdog may run the job again after this outcome: it killed the attempt
    /// itself, so the attempt is known to be over.
    pub fn retryable(&self) -> bool {
        self.state.is_watchdog_kill() && !self.link_lost
    }
    pub fn interrupted(message: &str) -> Self {
        Self {
            state: JobState::Interrupted,
            exit_code: None,
            signal: None,
            message: Some(message.into()),
            finished_at_ms: wall_ms(),
            elapsed_ms: 0,
            command_user_cpu_seconds: 0.0,
            command_system_cpu_seconds: 0.0,
            command_max_rss_bytes: 0,
            stdout_truncated: false,
            stderr_truncated: false,
            stats: Stats::default(),
            requeue: false,
            link_lost: false,
            paused_ms: 0,
        }
    }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Job {
    pub id: String,
    pub sequence: u64,
    pub state: JobState,
    pub emergency: bool,
    pub requested_timeout_ms: u64,
    pub queue_limit_ms: u64,
    pub max_memory_bytes: u64,
    pub submitted_at_ms: u64,
    pub started_at_ms: Option<u64>,
    pub cancellation_requested: bool,
    pub stats: Stats,
    pub outcome: Option<Outcome>,
    /// Terminal job whose process tree could not be confirmed gone. Its memory
    /// stays reserved until a later cleanup attempt confirms it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub reservation_quarantined: bool,
    #[serde(default)]
    pub priority: Priority,
    /// Free-form tags from the submitter; placement rules can match them.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub labels: Vec<String>,
    /// The submitting agent session. Jobs of a session whose heartbeat stops are cancelled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session: Option<String>,
    /// Keep running when the session expires (queued jobs are still withdrawn).
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub keep: bool,
    /// 1-based attempt number of the current or last run.
    #[serde(default = "one")]
    pub attempt: u32,
    /// Attempts allowed. A watchdog kill (timeout, memory, stall, OOM) with attempts
    /// left re-queues the same job at low priority instead of finishing it.
    #[serde(default = "one")]
    pub max_attempts: u32,
    /// Earlier attempts that were killed and retried.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub history: Vec<AttemptRecord>,
    /// `check:<what>` for intent-level checks; None is a raw `run` job.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// Repository identity for checks (normalized origin URL).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub repo: Option<String>,
    /// The host the job runs or ran on.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host: Option<String>,
    /// Run only on this host (a flaky re-run goes where the failure happened).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pin_host: Option<String>,
    /// Set for intent-level checks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub check: Option<CheckMeta>,
    /// Memory mode, expected peak and what a shared pool did to the job.
    #[serde(default)]
    pub memory: crate::memory::JobMemory,
    /// The stall class the submitter asked for, and the one the job ran under.
    #[serde(default, skip_serializing_if = "JobStall::is_empty")]
    pub stall: JobStall,
    /// The source shipped with the job (`submit --source`), unpacked where it runs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<crate::source::JobSource>,
    #[serde(skip)]
    pub helper_pid: Option<i32>,
    #[serde(skip)]
    pub helper_token: Option<u64>,
}
/// A job's stall class: what its submitter asked for, and what it ran under.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
pub struct JobStall {
    /// The class named at submit; None leaves it to the rules.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requested: Option<String>,
    /// The class of the current or last run, chosen at launch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ran_under: Option<StallChoice>,
}
impl JobStall {
    pub fn is_empty(&self) -> bool {
        self.requested.is_none() && self.ran_under.is_none()
    }
}

/// The stall class a run is watched under, and what chose it: `submit`, `rule:<name>` or
/// `default`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StallChoice {
    pub class: String,
    pub source: String,
}

/// What a check job checks, and its related jobs (baseline run, flaky re-run).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct CheckMeta {
    pub key: String,
    pub repo_name: String,
    /// The caller's repository on the coordinator. Persisted (cleanup and follow-ups
    /// need it after a restart) but left out of API replies.
    #[serde(default)]
    pub repo_path: String,
    pub commit: String,
    pub tree: String,
    pub check: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub files: Vec<String>,
    pub parser: crate::checks::Parser,
    /// Compare failures with the same check on the merge base.
    #[serde(default)]
    pub want_baseline: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub baseline_commit: Option<String>,
    /// The baseline run's job id, once started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub baseline: Option<String>,
    /// For a baseline or re-run job: the job it serves.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub for_job: Option<String>,
    /// The re-run of failing tests (flaky detection), once started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rerun: Option<String>,
    /// For a failed check: whether it failed before its command ran (sync, checkout or
    /// setup) or in the command itself. Only a check's own verdict is reused.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failed_in: Option<FailedIn>,
    /// The named, persistent checkout the check runs in (see `[repos.lanes]`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lane: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum FailedIn {
    Setup,
    Check,
}

/// The label that makes a job count against a host's `heavy_runners`.
pub const HEAVY_LABEL: &str = "heavy";

fn one() -> u32 {
    1
}

/// One finished attempt of a retried job.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct AttemptRecord {
    pub attempt: u32,
    pub state: JobState,
    pub message: Option<String>,
    pub elapsed_ms: u64,
    pub peak_rss_bytes: u64,
    pub finished_at_ms: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub host: Option<String>,
}

impl JobState {
    /// Kills the watchdog makes; only these are retried.
    pub fn is_watchdog_kill(self) -> bool {
        matches!(
            self,
            Self::TimedOut | Self::MemoryExceeded | Self::Stalled | Self::OomKilled
        )
    }
}

impl Job {
    /// The job as API replies show it: without coordinator-local paths.
    pub fn public_view(&self) -> serde_json::Result<serde_json::Value> {
        let mut v = serde_json::to_value(self)?;
        if let Some(check) = v.get_mut("check").and_then(|c| c.as_object_mut()) {
            check.remove("repo_path");
        }
        Ok(v)
    }
    pub fn queued(&self) -> bool {
        self.state == JobState::Queued
    }
    pub fn kind(&self) -> &str {
        self.kind.as_deref().unwrap_or("run")
    }
    /// `repo/lane` for a check that runs in a lane: one job per lane at a time.
    pub fn lane_key(&self) -> Option<String> {
        let c = self.check.as_ref()?;
        Some(format!("{}/{}", c.repo_name, c.lane.as_deref()?))
    }
    /// Heavy jobs count against a host's `heavy_runners`.
    pub fn heavy(&self) -> bool {
        self.labels.iter().any(|l| l == HEAVY_LABEL)
    }
    pub fn active(&self) -> bool {
        self.state.is_active()
    }
    pub fn terminal(&self) -> bool {
        !self.queued() && !self.active()
    }
    /// Counts against the memory budget: running work, or a terminal job
    /// whose processes may still be alive.
    pub fn holds_reservation(&self) -> bool {
        self.active() || self.reservation_quarantined
    }
    /// This run shares its host's pool, so it reserves nothing.
    pub fn shares_pool(&self) -> bool {
        self.memory.mode == Some(crate::memory::MemoryMode::Shared)
    }
    /// The pool may kill this job and run it again: the submitter allowed a retry, the
    /// job carries no credentials, and no label forbids it.
    pub fn restartable(&self) -> bool {
        self.max_attempts > 1
            && !self.memory.carries_secrets
            && !self
                .labels
                .iter()
                .any(|l| crate::memory::NO_RESTART_LABELS.contains(&l.as_str()))
    }
    /// What the job holds against a reserving host's budget. A run that started in a
    /// shared pool has no cap, so on a host that now reserves it counts at what it is
    /// expected to reach, or already has.
    pub fn reservation_bytes(&self) -> u64 {
        if self.shares_pool() {
            self.memory
                .expected_bytes
                .unwrap_or(self.max_memory_bytes)
                .max(self.stats.footprint_bytes)
        } else {
            self.max_memory_bytes
        }
    }
}
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunSpec {
    pub id: String,
    pub context: Context,
    pub timeout_ms: u64,
    pub memory_bytes: u64,
    pub monitor_ms: u64,
    pub log_cap_bytes: u64,
    /// Stall window; None disables stall detection.
    #[serde(default)]
    pub stall_after_ms: Option<u64>,
    /// CPU the tree must burn per stall window to count as progress.
    #[serde(default)]
    pub stall_min_cpu_ms: u64,
    /// Require host memory pressure before calling a flat job stalled.
    #[serde(default)]
    pub stall_requires_pressure: bool,
    /// The stall class these settings come from, and what chose it, for the stop message.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub stall_class: Option<StallChoice>,
    /// Host hooks to run when the job starts and ends, and the job facts they see.
    #[serde(default)]
    pub hooks: Vec<crate::hooks::HookSpec>,
    #[serde(default)]
    pub hook_env: BTreeMap<String, String>,
    /// What the job uses on its host (its owner, its lane), for the host's workspace registry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace: Option<crate::disk::Usage>,
    /// The command is the `__remote` helper of a job on another host. The helper passes
    /// pause and resume on to that host's supervisor and brings its samples back.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub relay: bool,
    /// The most pause time left out of the job's clocks; beyond it they run again.
    /// None: a job no pool pauses.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pause_budget_ms: Option<u64>,
    /// How often a memory pool killed and requeued the job before this run. Each such
    /// run has its own directory on a remote host.
    #[serde(default, skip_serializing_if = "is_zero_u32")]
    pub rerun: u32,
    /// Report `alive` every few seconds. Only the helper of a remote job asks its
    /// host's supervisor for this; a daemon reading a local supervisor's events gets
    /// nothing a daemon before v0.1.8 would not know.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub keepalive: bool,
    /// A closed control channel means the session watching the job dropped, not that
    /// the job should end: the job runs on, and `cancel` in its directory stops it. Only
    /// the helper of a remote job asks this of its host's supervisor.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub detach_on_eof: bool,
    /// For a remote check: the longest its commit may take to reach the host. None: no
    /// limit of its own.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sync_timeout_ms: Option<u64>,
    /// The job's packed source on this machine. Whoever starts the job unpacks it and
    /// starts the job in it: the local supervisor into `context.cwd`, or for a remote job
    /// the helper, into the job's directory on the host.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source: Option<String>,
}
fn is_zero_u32(n: &u32) -> bool {
    *n == 0
}
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "event", rename_all = "snake_case")]
pub enum RunnerEvent {
    Started {
        at_ms: u64,
        pid: i32,
        token: u64,
    },
    Sample {
        stats: Stats,
        stdout_truncated: bool,
        stderr_truncated: bool,
    },
    /// The supervisor is alive. Sent every few seconds from before the launch gate to
    /// after the end hooks, which is when it has nothing else to say.
    Alive,
    /// The job's tree is stopped for a memory pool (true), or runs again (false).
    Paused {
        paused: bool,
        /// The pause request this confirms.
        #[serde(default)]
        seq: Option<u8>,
    },
}
#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case", deny_unknown_fields)]
pub enum Request {
    Submit {
        token: String,
        context: Context,
        timeout_ms: Option<u64>,
        max_memory_bytes: Option<u64>,
        #[serde(default)]
        emergency: bool,
        #[serde(default)]
        env_overrides: BTreeMap<String, String>,
        #[serde(default)]
        priority: Priority,
        #[serde(default)]
        labels: Vec<String>,
        #[serde(default)]
        session: Option<String>,
        #[serde(default)]
        keep: bool,
        /// Retry once after a watchdog kill (default true).
        #[serde(default)]
        retry: Option<bool>,
        /// `reserved` or `shared` for this job; default: the mode of the host it runs on.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        memory_mode: Option<crate::memory::MemoryMode>,
        /// The stall class to run under (`[stall_classes]`, or the built-in `wait`);
        /// default: the first matching rule's, else `default`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        stall_class: Option<String>,
        /// Ship this with the job: a directory, or a git revision of the repository at
        /// `context.cwd`. It is packed now and the job starts in an unpacked copy of it on
        /// the host it runs on.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        source: Option<String>,
    },
    Status {
        id: String,
    },
    Jobs {
        #[serde(default)]
        all: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        cursor: Option<String>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        limit: Option<usize>,
    },
    Queues {},
    /// Hold waiting jobs by default; optionally finish all accepted work.
    Drain {
        #[serde(default)]
        all: bool,
    },
    Resume {},
    Maintenance {},
    Cancel {
        id: String,
    },
    /// Cancel every unfinished job of a session.
    CancelSession {
        session: String,
    },
    /// Mark a session alive. Any submit with a session also counts.
    Heartbeat {
        session: String,
    },
    /// Queue an intent-level check of a repository at a commit.
    Check {
        /// The caller's repository (any path inside its worktree).
        repo_path: String,
        #[serde(default)]
        commit: Option<String>,
        /// A check name, `tests:<file,file>` or `tests:touched`.
        what: String,
        #[serde(default)]
        priority: Priority,
        #[serde(default)]
        labels: Vec<String>,
        #[serde(default)]
        session: Option<String>,
        #[serde(default)]
        keep: bool,
        /// Compare failures with the base commit (default true).
        #[serde(default)]
        baseline: Option<bool>,
        /// Run again even when a finished result for this check is cached.
        #[serde(default)]
        fresh: bool,
        /// Run in this named, persistent checkout of the repo (never cached or joined).
        #[serde(default)]
        lane: Option<String>,
        /// Override the check's class: true heavy, false light.
        #[serde(default)]
        heavy: Option<bool>,
        #[serde(default)]
        timeout_ms: Option<u64>,
        #[serde(default)]
        max_memory_bytes: Option<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        memory_mode: Option<crate::memory::MemoryMode>,
    },
    /// A job's shaped result: suites, failures, baseline comparison, flaky tests.
    Result {
        id: String,
    },
    /// Replay recent jobs under another configuration's rules and report what would change.
    Simulate {
        /// Path of the candidate daemon configuration (TOML).
        config: String,
        #[serde(default)]
        limit: Option<usize>,
    },
    /// Stage by stage, why a job is waiting or where it would run.
    Explain {
        id: String,
    },
    /// The most recent watchdog kills, newest last.
    Failures {
        #[serde(default)]
        limit: Option<usize>,
    },
    Reload {},
    Logs {
        id: String,
        stream: String,
        #[serde(default)]
        offset: u64,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        max_bytes: Option<u64>,
    },
    /// The hosts' workspace registries: list, pin, clean, restore.
    Disk {
        /// Only this host. Default: every host.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        host: Option<String>,
        action: crate::disk::Op,
    },
    /// Run a short command on a host now, outside the queue (see `probe`).
    Probe {
        /// A host by name. Default: the local machine.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        host: Option<String>,
        argv: Vec<String>,
        /// Whose probe it is, for the per-owner limits and the record.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        session: Option<String>,
    },
}
#[derive(Debug, Serialize, Deserialize)]
pub struct Envelope {
    pub version: u32,
    #[serde(flatten)]
    pub request: Request,
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn wire_roundtrip_and_reject_unknown_operation_fields() {
        let wire = r#"{"version":1,"op":"queues"}"#;
        let e: Envelope = serde_json::from_str(wire).unwrap();
        assert_eq!(serde_json::to_string(&e).unwrap(), wire);
        assert!(
            serde_json::from_str::<Envelope>(r#"{"version":1,"op":"queues","surprise":true}"#)
                .is_err()
        );
        assert!(serde_json::from_str::<Envelope>(
            r#"{"version":1,"op":"status","id":"x","surprise":true}"#
        )
        .is_err());
    }
    #[test]
    fn a_probe_request_names_its_host_and_command_and_nothing_else() {
        let wire = r#"{"version":1,"op":"probe","host":"host-a","argv":["uptime"],"session":"s"}"#;
        let e: Envelope = serde_json::from_str(wire).unwrap();
        assert_eq!(serde_json::to_string(&e).unwrap(), wire);
        assert!(serde_json::from_str::<Envelope>(
            r#"{"version":1,"op":"probe","argv":["uptime"],"timeout_ms":5}"#
        )
        .is_err());
    }
    #[test]
    fn env_redaction_keeps_names_and_is_idempotent() {
        let mut ctx = Context {
            command: CommandSpec::Exec {
                argv: vec!["/usr/bin/true".into()],
            },
            cwd: "/".into(),
            env: BTreeMap::from([
                ("API_KEY".into(), "secret".into()),
                ("PATH".into(), "/usr/bin".into()),
            ]),
            umask: None,
        };
        assert!(ctx.redact_env());
        assert_eq!(
            ctx.env.keys().collect::<Vec<_>>(),
            ["API_KEY", "PATH"].iter().collect::<Vec<_>>()
        );
        assert!(ctx.env.values().all(|v| v == REDACTED_ENV_VALUE));
        assert!(!ctx.redact_env());
    }
}
#[derive(Debug, Serialize, Deserialize)]
pub struct ApiError {
    pub code: String,
    pub message: String,
}
#[derive(Debug, Serialize, Deserialize)]
pub struct Response {
    pub version: u32,
    pub ok: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data: Option<serde_json::Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub error: Option<ApiError>,
}
impl Response {
    pub fn success(value: serde_json::Value) -> Self {
        Self {
            version: 1,
            ok: true,
            data: Some(value),
            error: None,
        }
    }
    pub fn error(code: &str, message: impl Into<String>) -> Self {
        Self {
            version: 1,
            ok: false,
            data: None,
            error: Some(ApiError {
                code: code.into(),
                message: message.into(),
            }),
        }
    }
}
