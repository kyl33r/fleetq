//! Memory modes. `reserved`: a job reserves its declared memory against the host's
//! `memory_cap`. `shared`: the host's jobs share one measured pool; the daemon admits by
//! measured use plus the growth still expected of running jobs, pauses jobs at the
//! high-water mark, resumes them at the low-water mark, and at the critical mark kills a
//! restartable job and puts it back at the head of the queue.
//!
//! This module is the policy only: it sees a pool and its jobs and returns one decision.
//! The daemon measures, signals and requeues.

use crate::model::{CommandSpec, Priority};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, VecDeque};

const GIB: f64 = (1u64 << 30) as f64;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MemoryMode {
    #[default]
    Reserved,
    Shared,
}
impl MemoryMode {
    pub fn parse(s: &str) -> anyhow::Result<Self> {
        match s {
            "reserved" => Ok(Self::Reserved),
            "shared" => Ok(Self::Shared),
            _ => anyhow::bail!("memory mode must be reserved or shared"),
        }
    }
}

/// The host's own view of memory pressure (macOS `kern.memorystatus_vm_pressure_level`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Pressure {
    #[default]
    Normal,
    Warn,
    Critical,
}

/// Jobs with one of these labels are never killed by the pool, only paused.
pub const NO_RESTART_LABELS: [&str; 3] = ["no-restart", "push", "credentials"];

/// Why and since when the pool holds a job stopped.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Paused {
    pub at_ms: u64,
    pub reason: String,
}

/// A job's memory accounting.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct JobMemory {
    /// The mode asked for at submission. None: the host's mode.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requested_mode: Option<MemoryMode>,
    /// The mode the current run started under. It holds until the run ends, whatever a
    /// reload changes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<MemoryMode>,
    /// The submitter or the check's configuration named a size. False: `max_memory_bytes`
    /// is the daemon default, which a shared pool neither enforces nor uses as a hint.
    #[serde(default)]
    pub declared: bool,
    /// Runs with the same key (kind, repository, command) share a peak history.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    /// The peak a shared pool expects of this job: history, else the declared size, else
    /// the daemon's `default_expected_memory`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expected_bytes: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub paused: Option<Paused>,
    /// The pool asked the job's supervisor to pause it and waits for the confirmation.
    #[serde(skip)]
    pub pause_request: Option<PauseRequest>,
    /// The supervisor never confirmed a pause (an older fleetq on the host, say), so the
    /// pool no longer tries to pause this run.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub unpausable: bool,
    /// When the pool last let this run continue.
    #[serde(skip)]
    pub resumed_at_ms: Option<u64>,
    /// When the pool let this run continue because it had been paused for `max_pause`.
    #[serde(skip)]
    pub released_at_ms: Option<u64>,
    /// The job carries credentials the daemon let through, so the pool never reruns it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub carries_secrets: bool,
    /// Killed by the pool and queued again: it starts before every other queued job.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub front: bool,
    /// The host of each earlier run that was killed, by the pool or by the watchdog, in
    /// order. Run `n` had its own directory there, which may still hold its logs.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub killed_on: Vec<Option<String>>,
    /// How often the pool killed and requeued this job. These are not attempts.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub pool_requeues: u32,
    /// The pool asked this run's supervisor to stop it; its end is a requeue.
    #[serde(skip)]
    pub pool_kill: bool,
    /// A front job goes back to its ordinary place in the queue at this time: no job
    /// holds its hosts against all other work for good.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub front_until_ms: Option<u64>,
    /// The number of the last pause request sent for this run.
    #[serde(skip)]
    pub pause_seq: u8,
}

/// A pause sent to a supervisor and not yet confirmed.
#[derive(Debug, Clone, PartialEq)]
pub struct PauseRequest {
    pub reason: String,
    pub asked_at_ms: u64,
    /// The request's number (0..=9), which the confirmation repeats: a confirmation of
    /// an earlier request is not taken for this one.
    pub seq: u8,
}
/// How long a supervisor has to confirm a pause before the run counts as unpausable. A
/// remote one answers through a helper that polls and an ssh channel.
pub const PAUSE_ACK_MS: u64 = 15_000;
/// How many of the latest probes the baseline is the lowest of.
pub const BASELINE_PROBES: usize = 5;
/// How often the pool may kill and requeue one job. The next kill fails it.
pub const MAX_POOL_REQUEUES: u32 = 2;
fn is_zero(n: &u32) -> bool {
    *n == 0
}

/// One host's pool at one probe.
#[derive(Debug, Clone, PartialEq, Serialize)]
pub struct Pool {
    /// What shared jobs may use: the configured size less running reservations.
    pub size_bytes: u64,
    pub configured_bytes: u64,
    /// Carved out by reserved jobs running on this host.
    pub reserved_bytes: u64,
    /// Measured host use (physical less available), without the reserved jobs' own
    /// footprint. None until the host is probed.
    pub used_bytes: Option<u64>,
    /// What running shared jobs are still expected to grow by.
    pub growth_bytes: u64,
    /// What the host uses apart from fleetq's jobs: measured use less the jobs' own
    /// footprints, at its lowest over the last few probes.
    pub baseline_bytes: u64,
    pub low_water: f64,
    pub high_water: f64,
    pub critical: f64,
    pub pressure: Pressure,
    pub kill_requeue: bool,
    /// The longest the pool holds one job stopped before it lets the job run again.
    pub max_pause_ms: u64,
    /// Jobs the pool holds stopped, oldest pause first.
    pub paused: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Level {
    Low,
    Between,
    High,
    Critical,
}

impl Pool {
    fn mark(&self, fraction: f64) -> u64 {
        (self.size_bytes as f64 * fraction) as u64
    }
    fn level(&self, used: u64) -> Level {
        if used >= self.mark(self.critical) || self.pressure == Pressure::Critical {
            Level::Critical
        } else if used >= self.mark(self.high_water) || self.pressure == Pressure::Warn {
            Level::High
        } else if used <= self.mark(self.low_water) {
            Level::Low
        } else {
            Level::Between
        }
    }
    /// Rule 1: a job that needs `need` bytes starts when measured use, expected growth and
    /// the job itself stay under the high-water mark. Err says why it waits.
    pub fn admits(&self, need: u64) -> Result<(), String> {
        let Some(used) = self.used_bytes else {
            return Err("pool not measured yet".into());
        };
        if !self.paused.is_empty() {
            return Err(format!(
                "{} paused job(s) resume before a queued job starts",
                self.paused.len()
            ));
        }
        if self.pressure != Pressure::Normal {
            return Err(format!("host memory pressure is {:?}", self.pressure).to_lowercase());
        }
        let high = self.mark(self.high_water);
        if used.saturating_add(self.growth_bytes).saturating_add(need) <= high {
            return Ok(());
        }
        Err(format!(
            "used {:.1} + growth {:.1} + this job {:.1} GiB exceeds high-water {:.1} GiB ({:.0}% of {:.1} GiB)",
            used as f64 / GIB,
            self.growth_bytes as f64 / GIB,
            need as f64 / GIB,
            high as f64 / GIB,
            self.high_water * 100.0,
            self.size_bytes as f64 / GIB,
        ))
    }
    /// `used 26.1 + growth 0.5 of 28.0 GiB, pressure normal`.
    pub fn figures(&self) -> String {
        format!(
            "used {:.1} + growth {:.1} of {:.1} GiB, pressure {}",
            self.used_bytes.unwrap_or(0) as f64 / GIB,
            self.growth_bytes as f64 / GIB,
            self.size_bytes as f64 / GIB,
            format!("{:?}", self.pressure).to_lowercase()
        )
    }
    /// A job that expects `need` bytes can start here once no other job of the pool
    /// runs: what the rest of the host uses stays.
    pub fn can_ever_fit(&self, need: u64) -> bool {
        self.baseline_bytes.saturating_add(need)
            <= (self.configured_bytes as f64 * self.high_water) as u64
    }
    /// `pool at 93% of 28.0 GiB`, or the pressure level when that is what tripped.
    pub fn describe(&self) -> String {
        let used = self.used_bytes.unwrap_or(0);
        if self.pressure != Pressure::Normal && used < self.mark(self.high_water) {
            return format!("host memory pressure {:?}", self.pressure).to_lowercase();
        }
        format!(
            "pool at {:.0}% of {:.1} GiB",
            used as f64 * 100.0 / self.size_bytes.max(1) as f64,
            self.size_bytes as f64 / GIB
        )
    }
}

/// A shared job on the pool's host, as the policy sees it.
#[derive(Debug, Clone)]
pub struct PoolJob {
    pub id: String,
    pub priority: Priority,
    pub started_at_ms: u64,
    pub emergency: bool,
    pub paused_at_ms: Option<u64>,
    /// The pool can pause it: its supervisor confirms pauses and none is pending.
    pub pausable: bool,
    /// When the pool last resumed it, and when it last did so for `max_pause`.
    pub resumed_at_ms: Option<u64>,
    pub released_at_ms: Option<u64>,
    /// May be killed and run again: it has a retry left, carries no credentials and has
    /// no `push`, `credentials` or `no-restart` label.
    pub restartable: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    Pause(String),
    Resume(String),
    /// Resume a job the pool cannot go on holding: it has been paused for `max_pause`,
    /// or every shared job is stopped over the high-water mark. Paused again within
    /// `max_pause`, such a job is rerun if it may be.
    Release(String),
    /// Kill, then requeue at the head without counting an attempt.
    Kill(String),
}

/// What the pool knows beyond its own figures at one probe.
#[derive(Debug, Clone, Copy)]
pub struct Tick {
    /// Use measured at the probe before, so pausing repeats only while use still rises.
    pub previous_used: Option<u64>,
    pub now_ms: u64,
    /// False while a job the pool killed is still being reaped, and for one probe after:
    /// its memory is not back yet, and a second kill would be for the same bytes.
    pub may_kill: bool,
}

/// The job that has been paused for `max_pause`, oldest first. A stopped job keeps its
/// memory and its clocks stand still, so no pause lasts longer, whatever the marks say
/// and whether or not the pool can be measured.
pub fn overdue(jobs: &[PoolJob], max_pause_ms: u64, now_ms: u64) -> Option<&PoolJob> {
    jobs.iter()
        .filter(|j| j.paused_at_ms.is_some())
        .min_by_key(|j| j.paused_at_ms)
        .filter(|j| now_ms.saturating_sub(j.paused_at_ms.unwrap_or(now_ms)) >= max_pause_ms)
}

/// The one thing to do for this pool at this probe.
pub fn decide(pool: &Pool, jobs: &[PoolJob], tick: Tick) -> Option<Action> {
    let used = pool.used_bytes?;
    let oldest = jobs
        .iter()
        .filter(|j| j.paused_at_ms.is_some())
        .min_by_key(|j| j.paused_at_ms);
    let any_paused = oldest.is_some();
    let running = jobs.iter().filter(|j| j.paused_at_ms.is_none()).count();
    let released = |j: &PoolJob| {
        j.released_at_ms
            .is_some_and(|t| tick.now_ms.saturating_sub(t) < pool.max_pause_ms)
    };
    // Only these are ever killed. Every other job is at most paused.
    let killable = |j: &PoolJob| pool.kill_requeue && j.restartable && !j.emergency;
    // Lowest priority first, then the newest; never an emergency job. The last running
    // job is left alone while others are paused: with every job stopped nothing could
    // finish. A job released a short while ago cannot be held again: it is rerun if it
    // may be, and passed over if not.
    let pause_victim = |also_resumed: bool| {
        if any_paused && running <= 1 {
            return None;
        }
        let mut candidates: Vec<&PoolJob> = jobs
            .iter()
            .filter(|j| j.paused_at_ms.is_none() && !j.emergency && j.pausable)
            .filter(|j| also_resumed || j.resumed_at_ms.is_none())
            .collect();
        candidates.sort_by_key(|j| std::cmp::Reverse((j.priority, j.started_at_ms)));
        let j = candidates
            .into_iter()
            .find(|j| !released(j) || killable(j))?;
        match released(j) {
            false => Some(Action::Pause(j.id.clone())),
            true if tick.may_kill => Some(Action::Kill(j.id.clone())),
            true => None,
        }
    };
    match pool.level(used) {
        Level::Critical => {
            let lowering = tick.previous_used.is_some_and(|p| used < p);
            let victim = pause_victim(true);
            if tick.may_kill && !lowering && (any_paused || victim.is_none()) {
                let newest = jobs
                    .iter()
                    .filter(|j| killable(j))
                    .max_by_key(|j| j.started_at_ms);
                if let Some(j) = newest {
                    return Some(Action::Kill(j.id.clone()));
                }
            }
            victim
        }
        // With every shared job stopped nothing the pool controls can lower use.
        Level::High if running == 0 => oldest.map(|j| Action::Release(j.id.clone())),
        Level::High => {
            let rising = tick.previous_used.is_none_or(|p| used > p);
            if rising {
                pause_victim(true)
            } else if !any_paused {
                // Flat use over the mark (host pressure, say): pause once. A job the
                // pool already resumed is paused again only while use rises.
                pause_victim(false)
            } else {
                None
            }
        }
        Level::Low => oldest.map(|j| Action::Resume(j.id.clone())),
        Level::Between if running == 0 => oldest.map(|j| Action::Resume(j.id.clone())),
        Level::Between => None,
    }
}

/// How often a job the pool resumed may be paused again is bounded by rising use; how
/// long one pause may last is `max_pause`. The frozen clocks of a paused job are bounded
/// too: at most this many pauses' worth of time is left out of its timeout.
pub const PAUSE_BUDGET_FACTOR: u64 = 2;

/// Peak memory of past runs, per job key.
#[derive(Debug, Default)]
pub struct PeakHistory(HashMap<String, VecDeque<u64>>);
impl PeakHistory {
    const KEPT: usize = 10;
    pub fn record(&mut self, key: &str, peak_bytes: u64) {
        if peak_bytes == 0 {
            return;
        }
        let peaks = self.0.entry(key.into()).or_default();
        peaks.push_back(peak_bytes);
        if peaks.len() > Self::KEPT {
            peaks.pop_front();
        }
    }
    /// The largest of the recent peaks: a job is expected to need what it needed at worst.
    pub fn estimate(&self, key: &str) -> Option<u64> {
        self.0.get(key)?.iter().copied().max()
    }
}

/// The history key of a job: its kind, where it runs from (the check's repository, or
/// the working directory of a raw job), who owns it (its `pane=` label), and the shape of
/// its command. A wrapper's job, whose command is one encoded script, is keyed by that
/// script and its pane: the same script learns, another script is other work.
pub fn history_key(kind: &str, place: &str, labels: &[String], command: &str) -> String {
    use sha2::{Digest, Sha256};
    let owner = labels
        .iter()
        .find(|l| l.starts_with("pane="))
        .map_or("", String::as_str);
    let mut h = Sha256::new();
    for part in [kind, place, owner, &command_shape(command)] {
        h.update(part.as_bytes());
        h.update([0]);
    }
    h.finalize()[..8]
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
}

/// A command with each word that names one run replaced by `*`: a uuid, a word of 8
/// or more hex digits or digits (a hash, a pid, a date), and a path under a temporary
/// directory. `--flag=value` is judged by its value. Every other word stays, an encoded
/// script too: two different scripts are different work.
pub fn command_shape(command: &str) -> String {
    let hex_id = |w: &str| w.len() >= 8 && w.chars().all(|c| c.is_ascii_hexdigit());
    let uuid = |w: &str| {
        let parts: Vec<&str> = w.split('-').collect();
        parts.iter().map(|p| p.len()).eq([8, 4, 4, 4, 12])
            && parts
                .iter()
                .all(|p| p.chars().all(|c| c.is_ascii_hexdigit()))
    };
    let temporary = |w: &str| {
        ["/tmp/", "/private/tmp/", "/var/tmp/", "/var/folders/"]
            .iter()
            .any(|dir| w.starts_with(dir))
    };
    command
        .split_whitespace()
        .map(|word| {
            let (flag, value) = match word.split_once('=') {
                Some((flag, value)) if flag.starts_with('-') => (Some(flag), value),
                _ => (None, word),
            };
            match (hex_id(value) || uuid(value) || temporary(value), flag) {
                (false, _) => word.to_string(),
                (true, Some(flag)) => format!("{flag}=*"),
                (true, None) => "*".into(),
            }
        })
        .collect::<Vec<_>>()
        .join(" ")
}

/// A job's command as one line, for its history key.
pub fn command_line(command: &CommandSpec) -> String {
    match command {
        CommandSpec::Exec { argv } => argv.join(" "),
        CommandSpec::Shell { command, .. } => command.clone(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const G: u64 = 1 << 30;

    fn pool(used: u64) -> Pool {
        Pool {
            size_bytes: 100 * G,
            configured_bytes: 100 * G,
            reserved_bytes: 0,
            used_bytes: Some(used),
            growth_bytes: 0,
            low_water: 0.75,
            high_water: 0.90,
            critical: 0.97,
            pressure: Pressure::Normal,
            kill_requeue: true,
            max_pause_ms: 600_000,
            baseline_bytes: 0,
            paused: Vec::new(),
        }
    }
    const NOW: u64 = 1_000_000;
    fn d(pool: &Pool, jobs: &[PoolJob], previous_used: Option<u64>) -> Option<Action> {
        let tick = Tick {
            previous_used,
            now_ms: NOW,
            may_kill: true,
        };
        decide(pool, jobs, tick)
    }
    fn job(id: &str, started_at_ms: u64) -> PoolJob {
        PoolJob {
            id: id.into(),
            priority: Priority::Normal,
            started_at_ms,
            emergency: false,
            paused_at_ms: None,
            pausable: true,
            resumed_at_ms: None,
            released_at_ms: None,
            restartable: true,
        }
    }
    /// Paused `ago` ms before NOW.
    fn paused(id: &str, started_at_ms: u64, ago: u64) -> PoolJob {
        PoolJob {
            paused_at_ms: Some(NOW - ago),
            ..job(id, started_at_ms)
        }
    }

    #[test]
    fn admission_counts_the_growth_of_ramping_jobs() {
        // Two jobs that each expect 30 GiB have just started and use nothing yet. Measured
        // use alone would admit a third; their expected growth does not.
        let mut p = pool(20 * G);
        p.growth_bytes = 60 * G;
        assert!(p.admits(10 * G).is_ok());
        let refused = p.admits(11 * G).unwrap_err();
        assert!(refused.contains("growth 60.0"), "{refused}");
        p.growth_bytes = 0;
        assert!(p.admits(70 * G).is_ok());
    }

    #[test]
    fn nothing_is_admitted_unmeasured_under_pressure_or_before_paused_jobs() {
        let mut p = pool(0);
        p.used_bytes = None;
        assert!(p.admits(1).unwrap_err().contains("not measured"));
        let mut p = pool(0);
        p.pressure = Pressure::Warn;
        assert!(p.admits(1).unwrap_err().contains("pressure is warn"));
        let mut p = pool(0);
        p.paused = vec!["a".into()];
        assert!(p.admits(1).unwrap_err().contains("resume before"));
    }

    #[test]
    fn high_water_pauses_the_lowest_priority_then_newest_job_never_an_emergency() {
        let mut low = job("low-old", 1);
        low.priority = Priority::Low;
        let mut urgent = job("emergency-newest", 9);
        urgent.emergency = true;
        let jobs = [job("old", 2), low, job("new", 5), urgent];
        assert_eq!(
            d(&pool(90 * G), &jobs, None),
            Some(Action::Pause("low-old".into()))
        );
        assert_eq!(
            d(&pool(90 * G), &[jobs[0].clone(), jobs[2].clone()], None),
            Some(Action::Pause("new".into()))
        );
        assert_eq!(d(&pool(90 * G), &jobs[3..], None), None);
        assert_eq!(d(&pool(89 * G), &jobs, None), None);
    }

    #[test]
    fn pausing_repeats_only_while_use_still_rises() {
        let jobs = [job("a", 1), job("b", 2), paused("c", 3, 10)];
        assert_eq!(
            d(&pool(92 * G), &jobs, Some(91 * G)),
            Some(Action::Pause("b".into()))
        );
        assert_eq!(d(&pool(92 * G), &jobs, Some(92 * G)), None);
    }

    #[test]
    fn the_last_running_job_is_not_paused_while_others_are() {
        let jobs = [job("a", 1), paused("b", 2, 10)];
        assert_eq!(d(&pool(93 * G), &jobs, Some(91 * G)), None);
    }

    #[test]
    fn low_water_resumes_the_oldest_pause_first() {
        let jobs = [job("a", 1), paused("b", 2, 10), paused("c", 3, 20)];
        assert_eq!(
            d(&pool(75 * G), &jobs, Some(80 * G)),
            Some(Action::Resume("c".into()))
        );
        // Between the marks a paused job waits while another job still runs.
        assert_eq!(d(&pool(80 * G), &jobs, Some(80 * G)), None);
        // With nothing running it resumes under the high-water mark.
        assert_eq!(
            d(&pool(80 * G), &jobs[1..], Some(80 * G)),
            Some(Action::Resume("c".into()))
        );
    }

    #[test]
    fn critical_pauses_first_then_kills_the_newest_restartable_job() {
        let mut push = job("push-newest", 9);
        push.restartable = false;
        let jobs = [job("old", 1), job("new", 5), push.clone()];
        // First the pool pauses: the newest job, whatever its labels.
        assert_eq!(
            d(&pool(98 * G), &jobs, None),
            Some(Action::Pause("push-newest".into()))
        );
        // Pausing did not lower use: the newest restartable job is killed, not the push job.
        push.paused_at_ms = Some(NOW - 10);
        let jobs = [job("old", 1), job("new", 5), push.clone()];
        assert_eq!(
            d(&pool(98 * G), &jobs, Some(98 * G)),
            Some(Action::Kill("new".into()))
        );
        // Use is falling: give the pause time.
        assert_eq!(
            d(&pool(98 * G), &jobs, Some(99 * G)),
            Some(Action::Pause("new".into()))
        );
        // Only unrestartable jobs: paused, never killed.
        assert_eq!(d(&pool(98 * G), &[push], Some(98 * G)), None);
        let mut off = pool(98 * G);
        off.kill_requeue = false;
        assert_eq!(
            d(&off, &jobs, Some(98 * G)),
            Some(Action::Pause("new".into()))
        );
    }

    #[test]
    fn host_pressure_counts_as_the_marks_even_with_memory_showing_free() {
        let mut p = pool(10 * G);
        p.pressure = Pressure::Warn;
        assert_eq!(d(&p, &[job("a", 1)], None), Some(Action::Pause("a".into())));
        assert_eq!(p.describe(), "host memory pressure warn");
        p.pressure = Pressure::Critical;
        assert_eq!(
            d(&p, &[paused("a", 1, 5)], Some(10 * G)),
            Some(Action::Kill("a".into()))
        );
    }

    #[test]
    fn history_estimates_the_largest_recent_peak_per_key() {
        let key = |place: &str, labels: &[&str], command: &str| {
            let labels: Vec<String> = labels.iter().map(|l| l.to_string()).collect();
            history_key("run", place, &labels, command)
        };
        let a = key("/repo", &[], "make test");
        assert_ne!(a, key("/repo", &[], "make docs"));
        // The same command in another repository, or for another pane, is other work.
        assert_ne!(a, key("/other", &[], "make test"));
        assert_ne!(a, key("/repo", &["pane=build"], "make test"));
        assert_eq!(a, key("/repo", &["heavy"], "make test"));
        // A wrapper's encoded script is its work: the same script again is the same
        // key, another script is not, whatever digits the encoding happens to hold.
        let script = |payload: &str| format!("bash -c echo {payload} | base64 -d | bash");
        let (one, other) = (
            script("ZWNobyBoZWxsbyB3b3JsZCBmcm9tIGEgc2NyaXB0Cg=="),
            script("bHMgLWxhIC90bXAgJiYgZWNobyBkb25lIHdpdGggaXQK"),
        );
        let web = |command: &str| key("/repo", &["pane=web"], command);
        assert_eq!(web(&one), web(&one));
        assert_ne!(web(&one), web(&other));
        assert_ne!(web(&one), key("/repo", &["pane=x"], &one));
        // Only what names one run is dropped.
        assert_eq!(
            command_shape(
                "run 3f9a1c2b7d tests/a.rs 20261209 --out=/tmp/jq-1/x --id=6f1c2a44-9b0e-4c1d-8a77-0123456789ab deadbeef.rs"
            ),
            "run * tests/a.rs * --out=* --id=* deadbeef.rs"
        );
        let mut h = PeakHistory::default();
        assert_eq!(h.estimate(&a), None);
        h.record(&a, 3 * G);
        h.record(&a, 2 * G);
        h.record(&a, 0);
        assert_eq!(h.estimate(&a), Some(3 * G));
        for _ in 0..PeakHistory::KEPT {
            h.record(&a, G);
        }
        assert_eq!(h.estimate(&a), Some(G));
    }

    #[test]
    fn no_pause_outlasts_max_pause() {
        let jobs = [
            job("a", 1),
            paused("new", 2, 10),
            paused("held", 3, 600_000),
        ];
        let id = |j: Option<&PoolJob>| j.map(|j| j.id.clone());
        assert_eq!(id(overdue(&jobs, 600_000, NOW)).as_deref(), Some("held"));
        assert_eq!(id(overdue(&jobs[..2], 600_000, NOW)), None);
    }

    #[test]
    fn a_released_job_is_rerun_if_it_may_be_and_never_killed_if_not() {
        // Released a minute ago and use rises again: it is rerun, not paused again.
        let mut again = job("again", 5);
        again.resumed_at_ms = Some(NOW - 60_000);
        again.released_at_ms = Some(NOW - 60_000);
        let jobs = [job("old", 1), again.clone()];
        let rising = |pool: &Pool, jobs: &[PoolJob]| d(pool, jobs, Some(91 * G));
        assert_eq!(
            rising(&pool(92 * G), &jobs),
            Some(Action::Kill("again".into()))
        );
        // No kill while another is still being reaped: wait.
        let held = Tick {
            previous_used: Some(91 * G),
            now_ms: NOW,
            may_kill: false,
        };
        assert_eq!(decide(&pool(92 * G), &jobs, held), None);
        // A push job is never killed: it runs on, and the next candidate is paused.
        let mut push = again.clone();
        push.restartable = false;
        assert_eq!(
            rising(&pool(92 * G), &[job("old", 1), push.clone()]),
            Some(Action::Pause("old".into()))
        );
        // With no other candidate the pool waits, at the critical mark too.
        assert_eq!(rising(&pool(92 * G), std::slice::from_ref(&push)), None);
        assert_eq!(rising(&pool(98 * G), std::slice::from_ref(&push)), None);
        // The same for any job where kill_requeue is off.
        let mut off = pool(92 * G);
        off.kill_requeue = false;
        assert_eq!(rising(&off, &jobs), Some(Action::Pause("old".into())));
        assert_eq!(rising(&off, std::slice::from_ref(&again)), None);
        // A release older than max_pause no longer counts: the job is paused as usual.
        again.released_at_ms = Some(NOW - 600_000);
        assert_eq!(
            rising(&pool(92 * G), &[job("old", 1), again]),
            Some(Action::Pause("again".into()))
        );
    }

    #[test]
    fn at_high_water_with_every_job_stopped_the_oldest_is_released_and_not_paused_on_flat_use() {
        let jobs = [paused("a", 1, 20), paused("b", 2, 10)];
        assert_eq!(
            d(&pool(93 * G), &jobs, Some(93 * G)),
            Some(Action::Release("a".into()))
        );
        // Host pressure with flat use: the released job runs on.
        let mut released = job("a", 1);
        released.resumed_at_ms = Some(NOW - 2_000);
        released.released_at_ms = Some(NOW - 2_000);
        let mut warn = pool(10 * G);
        warn.pressure = Pressure::Warn;
        assert_eq!(
            d(&warn, std::slice::from_ref(&released), Some(10 * G)),
            None
        );
        // A lone job whose use keeps rising does not flip between pause and resume:
        // it is rerun.
        assert_eq!(
            d(&pool(94 * G), &[released], Some(93 * G)),
            Some(Action::Kill("a".into()))
        );
    }

    #[test]
    fn a_job_that_does_not_confirm_pauses_is_passed_over() {
        let mut deaf = job("deaf", 9);
        deaf.pausable = false;
        assert_eq!(
            d(&pool(92 * G), &[job("a", 1), deaf.clone()], None),
            Some(Action::Pause("a".into()))
        );
        assert_eq!(d(&pool(92 * G), &[deaf], None), None);
    }

    #[test]
    fn no_second_kill_while_the_first_is_still_being_reaped() {
        let jobs = [job("a", 1), paused("b", 2, 10)];
        let tick = |may_kill| Tick {
            previous_used: Some(98 * G),
            now_ms: NOW,
            may_kill,
        };
        assert_eq!(
            decide(&pool(98 * G), &jobs, tick(true)),
            Some(Action::Kill("b".into()))
        );
        assert_eq!(decide(&pool(98 * G), &jobs, tick(false)), None);
    }

    #[test]
    fn a_job_fits_a_pool_only_under_its_high_water_mark() {
        assert!(pool(0).can_ever_fit(90 * G));
        assert!(!pool(0).can_ever_fit(90 * G + 1));
        // What the rest of the host uses does not go away when the pool is empty.
        let mut busy = pool(0);
        busy.baseline_bytes = 30 * G;
        assert!(busy.can_ever_fit(60 * G) && !busy.can_ever_fit(61 * G));
    }
}
