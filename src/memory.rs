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
    /// Killed by the pool and queued again: it starts before every other queued job.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub front: bool,
    /// How often the pool killed and requeued this job. These are not attempts.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub pool_requeues: u32,
    /// The pool asked this run's supervisor to stop it; its end is a requeue.
    #[serde(skip)]
    pub pool_kill: bool,
}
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
    pub low_water: f64,
    pub high_water: f64,
    pub critical: f64,
    pub pressure: Pressure,
    pub kill_requeue: bool,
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
    /// May be killed and run again (no `push`, `credentials` or `no-restart` label).
    pub restartable: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    Pause(String),
    Resume(String),
    /// Kill, then requeue at the head without counting an attempt.
    Kill(String),
}

/// The one thing to do for this pool at this probe. `previous_used` is the use measured
/// at the probe before, so pausing repeats only while use still rises.
pub fn decide(pool: &Pool, jobs: &[PoolJob], previous_used: Option<u64>) -> Option<Action> {
    let used = pool.used_bytes?;
    let oldest_paused = || {
        jobs.iter()
            .filter(|j| j.paused_at_ms.is_some())
            .min_by_key(|j| j.paused_at_ms)
            .map(|j| Action::Resume(j.id.clone()))
    };
    let any_paused = jobs.iter().any(|j| j.paused_at_ms.is_some());
    let running = jobs.iter().filter(|j| j.paused_at_ms.is_none()).count();
    // Lowest priority first, then the newest; never an emergency job. The last running
    // job is left alone while others are paused: with every job stopped nothing could
    // finish, and stopped jobs keep their memory.
    let pause_victim = || {
        if any_paused && running <= 1 {
            return None;
        }
        jobs.iter()
            .filter(|j| j.paused_at_ms.is_none() && !j.emergency)
            .max_by_key(|j| (j.priority, j.started_at_ms))
            .map(|j| Action::Pause(j.id.clone()))
    };
    match pool.level(used) {
        Level::Critical => {
            let lowering = previous_used.is_some_and(|p| used < p);
            let victim = pause_victim();
            if pool.kill_requeue && !lowering && (any_paused || victim.is_none()) {
                let kill = jobs
                    .iter()
                    .filter(|j| j.restartable && !j.emergency)
                    .max_by_key(|j| j.started_at_ms);
                if let Some(j) = kill {
                    return Some(Action::Kill(j.id.clone()));
                }
            }
            victim
        }
        Level::High => {
            let rising = previous_used.is_none_or(|p| used > p);
            if rising || !any_paused {
                pause_victim()
            } else {
                None
            }
        }
        Level::Low => oldest_paused(),
        // Under the high-water mark with every shared job stopped, nothing the pool
        // controls can bring use down to the low-water mark: let the oldest run.
        Level::Between if running == 0 => oldest_paused(),
        Level::Between => None,
    }
}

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

/// The history key of a job: its kind, repository and command.
/// A check is keyed without its script, which names the commit.
pub fn history_key(kind: &str, repo: Option<&str>, command: Option<&CommandSpec>) -> String {
    use sha2::{Digest, Sha256};
    let mut h = Sha256::new();
    h.update(kind.as_bytes());
    h.update([0]);
    h.update(repo.unwrap_or("").as_bytes());
    h.update([0]);
    if let Some(command) = command {
        h.update(serde_json::to_vec(command).unwrap_or_default());
    }
    h.finalize()[..8]
        .iter()
        .map(|b| format!("{b:02x}"))
        .collect()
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
            paused: Vec::new(),
        }
    }
    fn job(id: &str, started_at_ms: u64) -> PoolJob {
        PoolJob {
            id: id.into(),
            priority: Priority::Normal,
            started_at_ms,
            emergency: false,
            paused_at_ms: None,
            restartable: true,
        }
    }
    fn paused(id: &str, started_at_ms: u64, paused_at_ms: u64) -> PoolJob {
        PoolJob {
            paused_at_ms: Some(paused_at_ms),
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
            decide(&pool(90 * G), &jobs, None),
            Some(Action::Pause("low-old".into()))
        );
        assert_eq!(
            decide(&pool(90 * G), &[jobs[0].clone(), jobs[2].clone()], None),
            Some(Action::Pause("new".into()))
        );
        assert_eq!(decide(&pool(90 * G), &jobs[3..], None), None);
        assert_eq!(decide(&pool(89 * G), &jobs, None), None);
    }

    #[test]
    fn pausing_repeats_only_while_use_still_rises() {
        let jobs = [job("a", 1), job("b", 2), paused("c", 3, 10)];
        assert_eq!(
            decide(&pool(92 * G), &jobs, Some(91 * G)),
            Some(Action::Pause("b".into()))
        );
        assert_eq!(decide(&pool(92 * G), &jobs, Some(92 * G)), None);
    }

    #[test]
    fn the_last_running_job_is_not_paused_while_others_are() {
        let jobs = [job("a", 1), paused("b", 2, 10)];
        assert_eq!(decide(&pool(93 * G), &jobs, Some(91 * G)), None);
    }

    #[test]
    fn low_water_resumes_the_oldest_pause_first() {
        let jobs = [job("a", 1), paused("b", 2, 20), paused("c", 3, 10)];
        assert_eq!(
            decide(&pool(75 * G), &jobs, Some(80 * G)),
            Some(Action::Resume("c".into()))
        );
        // Between the marks a paused job waits while another job still runs.
        assert_eq!(decide(&pool(80 * G), &jobs, Some(80 * G)), None);
        // With nothing running it resumes under the high-water mark.
        assert_eq!(
            decide(&pool(80 * G), &jobs[1..], Some(80 * G)),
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
            decide(&pool(98 * G), &jobs, None),
            Some(Action::Pause("push-newest".into()))
        );
        // Pausing did not lower use: the newest restartable job is killed, not the push job.
        push.paused_at_ms = Some(10);
        let jobs = [job("old", 1), job("new", 5), push.clone()];
        assert_eq!(
            decide(&pool(98 * G), &jobs, Some(98 * G)),
            Some(Action::Kill("new".into()))
        );
        // Use is falling: give the pause time.
        assert_eq!(
            decide(&pool(98 * G), &jobs, Some(99 * G)),
            Some(Action::Pause("new".into()))
        );
        // Only unrestartable jobs: paused, never killed.
        assert_eq!(decide(&pool(98 * G), &[push], Some(98 * G)), None);
        let mut off = pool(98 * G);
        off.kill_requeue = false;
        assert_eq!(
            decide(&off, &jobs, Some(98 * G)),
            Some(Action::Pause("new".into()))
        );
    }

    #[test]
    fn host_pressure_counts_as_the_marks_even_with_memory_showing_free() {
        let mut p = pool(10 * G);
        p.pressure = Pressure::Warn;
        assert_eq!(
            decide(&p, &[job("a", 1)], None),
            Some(Action::Pause("a".into()))
        );
        assert_eq!(p.describe(), "host memory pressure warn");
        p.pressure = Pressure::Critical;
        assert_eq!(
            decide(&p, &[paused("a", 1, 5)], Some(10 * G)),
            Some(Action::Kill("a".into()))
        );
    }

    #[test]
    fn history_estimates_the_largest_recent_peak_per_key() {
        let argv = |a: &str| CommandSpec::Exec {
            argv: vec![a.into()],
        };
        let (a, b) = (
            history_key("run", None, Some(&argv("a"))),
            history_key("run", None, Some(&argv("b"))),
        );
        assert_ne!(a, b);
        assert_ne!(a, history_key("run", Some("repo"), Some(&argv("a"))));
        let mut h = PeakHistory::default();
        assert_eq!(h.estimate(&a), None);
        h.record(&a, 3 * G);
        h.record(&a, 2 * G);
        h.record(&a, 0);
        assert_eq!(h.estimate(&a), Some(3 * G));
        assert_eq!(h.estimate(&b), None);
        for _ in 0..PeakHistory::KEPT {
            h.record(&a, G);
        }
        assert_eq!(h.estimate(&a), Some(G));
    }
}
