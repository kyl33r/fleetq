//! Watchdog monitors the supervisor consults on every sample. Each monitor looks at one
//! observation of the job's process tree and may ask for the job to be stopped with a
//! terminal state and a reason. The supervisor then kills the whole tree with fleetq's
//! identity-checked cleanup.

use crate::{
    config::StallSettings,
    model::{JobState, StallChoice},
    process_tree::TreeSample,
};
use std::time::Duration;

pub type Stop = (JobState, String);

#[derive(Debug, Clone, Copy)]
pub struct Observation {
    pub elapsed: Duration,
    pub sample: TreeSample,
}

pub trait Monitor {
    /// Called on every sample while the job runs.
    fn observe(&mut self, obs: &Observation) -> Option<Stop>;
    /// Called once when the root exited by a signal, before the generic outcome is chosen.
    fn on_signal_exit(&mut self, _signal: i32) -> Option<Stop> {
        None
    }
}

/// The declared memory cap, over the sampled tree (physical footprint on macOS, RSS on Linux).
pub struct MemoryCap {
    pub cap_bytes: u64,
    pub metric: &'static str,
}
impl Monitor for MemoryCap {
    fn observe(&mut self, obs: &Observation) -> Option<Stop> {
        (obs.sample.footprint > self.cap_bytes).then(|| {
            (
                JobState::MemoryExceeded,
                format!("sampled process tree {} exceeded cap", self.metric),
            )
        })
    }
}

/// Whether the host is short of memory right now.
pub trait Pressure {
    fn under_pressure(&mut self) -> bool;
    /// Where the answer comes from, for the stop message.
    fn source(&self) -> &'static str;
}
/// For classes that stop a flat job whatever the host's memory says.
pub struct AlwaysPressure;
impl Pressure for AlwaysPressure {
    fn under_pressure(&mut self) -> bool {
        true
    }
    fn source(&self) -> &'static str {
        "not required by the class"
    }
}
/// A Linux host with no cgroup that sets `memory.high` has no pressure signal here, so a
/// flat job counts as pressured.
pub struct NoPressureSignal;
impl Pressure for NoPressureSignal {
    fn under_pressure(&mut self) -> bool {
        true
    }
    fn source(&self) -> &'static str {
        "assumed: this host has no cgroup with memory.high to measure it"
    }
}

/// A job whose tree burns less than `min_cpu` of CPU over `window` while the host is
/// under memory pressure is stalled (for example, throttled at a cgroup's memory.high
/// for hours). Idle-but-healthy jobs on an unpressured host are left alone.
pub struct Stall {
    pub window: Duration,
    pub min_cpu: Duration,
    pub pressure: Box<dyn Pressure>,
    /// The class these thresholds come from, and what chose it.
    pub class: Option<StallChoice>,
    window_start: Option<(Duration, u64)>,
    pressured: bool,
}
impl Stall {
    pub fn new(window: Duration, min_cpu: Duration, pressure: Box<dyn Pressure>) -> Self {
        Self {
            window,
            min_cpu,
            pressure,
            class: None,
            window_start: None,
            pressured: false,
        }
    }
    /// The monitor for a class's settings; None when the class has no stall watchdog.
    /// `pressure` is the host's source, used when the class requires pressure.
    pub fn for_class(
        settings: StallSettings,
        class: StallChoice,
        pressure: Box<dyn Pressure>,
    ) -> Option<Self> {
        let window = settings.after_ms?;
        let pressure: Box<dyn Pressure> = if settings.requires_pressure {
            pressure
        } else {
            Box::new(AlwaysPressure)
        };
        let mut stall = Self::new(
            Duration::from_millis(window),
            Duration::from_millis(settings.min_cpu_ms),
            pressure,
        );
        stall.class = Some(class);
        Some(stall)
    }
}
impl Monitor for Stall {
    fn observe(&mut self, obs: &Observation) -> Option<Stop> {
        let cpu = obs.sample.cpu_ms;
        let (start, start_cpu) = *self.window_start.get_or_insert((obs.elapsed, cpu));
        self.pressured |= self.pressure.under_pressure();
        if cpu.saturating_sub(start_cpu) >= self.min_cpu.as_millis() as u64 {
            // Progress: start a new window.
            self.window_start = Some((obs.elapsed, cpu));
            self.pressured = false;
            return None;
        }
        let quiet = obs.elapsed.saturating_sub(start);
        if quiet >= self.window && self.pressured {
            let class = match &self.class {
                Some(c) => format!("stall class {} ({})", c.class, c.source),
                None => "stall watchdog".into(),
            };
            return Some((
                JobState::Stalled,
                format!(
                    "{class}: {} ms of CPU in {} s, under stall_min_cpu {} ms per stall_after {} s; memory pressure {}",
                    cpu.saturating_sub(start_cpu),
                    quiet.as_secs(),
                    self.min_cpu.as_millis(),
                    self.window.as_secs(),
                    self.pressure.source()
                ),
            ));
        }
        None
    }
}

/// Attributes a SIGKILL to the kernel OOM killer when the cgroup's `oom_kill`
/// counter rose while the job ran.
pub struct OomAttribution {
    pub events: Box<dyn FnMut() -> Option<u64>>,
    pub baseline: Option<u64>,
}
impl Monitor for OomAttribution {
    fn observe(&mut self, _obs: &Observation) -> Option<Stop> {
        if self.baseline.is_none() {
            self.baseline = (self.events)();
        }
        None
    }
    fn on_signal_exit(&mut self, signal: i32) -> Option<Stop> {
        let (Some(before), Some(after)) = (self.baseline, (self.events)()) else {
            return None;
        };
        (signal == libc::SIGKILL && after > before).then(|| {
            (
                JobState::OomKilled,
                format!("killed by the kernel OOM killer (cgroup oom_kill {before} -> {after})"),
            )
        })
    }
}

/// Linux cgroup v2: the nearest cgroup at or above this process that sets `memory.high`
/// (a user slice, for example), else this process's own cgroup.
#[cfg(target_os = "linux")]
pub mod cgroup {
    use std::path::{Path, PathBuf};

    pub fn own_limit_dir() -> Option<PathBuf> {
        let raw = std::fs::read_to_string("/proc/self/cgroup").ok()?;
        let rel = raw.lines().find_map(|l| l.strip_prefix("0::"))?;
        let mut dir = Path::new("/sys/fs/cgroup").join(rel.trim_start_matches('/'));
        let own = dir.clone();
        loop {
            let high = std::fs::read_to_string(dir.join("memory.high")).unwrap_or_default();
            if !high.trim().is_empty() && high.trim() != "max" {
                return Some(dir);
            }
            if dir == Path::new("/sys/fs/cgroup") || !dir.pop() {
                return own.join("memory.events").exists().then_some(own);
            }
        }
    }
    pub fn event(dir: &Path, key: &str) -> Option<u64> {
        std::fs::read_to_string(dir.join("memory.events"))
            .ok()?
            .lines()
            .find_map(|l| l.strip_prefix(key)?.strip_prefix(' ')?.trim().parse().ok())
    }

    /// Pressure = the cgroup's `memory.events` `high` counter (throttling at
    /// memory.high) rose since the last check.
    pub struct HighEvents {
        pub dir: PathBuf,
        pub last: Option<u64>,
    }
    impl super::Pressure for HighEvents {
        fn under_pressure(&mut self) -> bool {
            let now = event(&self.dir, "high");
            let rose = matches!((self.last, now), (Some(a), Some(b)) if b > a);
            self.last = now;
            rose
        }
        fn source(&self) -> &'static str {
            "measured: the cgroup's memory.high throttling events rose"
        }
    }
}

/// macOS: the kernel's memory pressure level is warn (2) or critical (4).
#[cfg(target_os = "macos")]
pub struct MacPressure;
#[cfg(target_os = "macos")]
impl Pressure for MacPressure {
    fn under_pressure(&mut self) -> bool {
        pressure_level() != crate::memory::Pressure::Normal
    }
    fn source(&self) -> &'static str {
        "measured: the macOS memory pressure level was warn or critical"
    }
}

/// The kernel's memory pressure level: normal (1), warn (2) or critical (4) on macOS.
#[cfg(target_os = "macos")]
pub fn pressure_level() -> crate::memory::Pressure {
    let mut level: libc::c_int = 0;
    let mut size = std::mem::size_of::<libc::c_int>();
    let name = c"kern.memorystatus_vm_pressure_level";
    // SAFETY: sysctlbyname writes at most `size` bytes into `level`.
    let rc = unsafe {
        libc::sysctlbyname(
            name.as_ptr(),
            (&mut level as *mut libc::c_int).cast(),
            &mut size,
            std::ptr::null_mut(),
            0,
        )
    };
    match (rc, level) {
        (0, 4..) => crate::memory::Pressure::Critical,
        (0, 2..) => crate::memory::Pressure::Warn,
        _ => crate::memory::Pressure::Normal,
    }
}
/// Linux has no host-wide level here; a pool there goes by measured use alone.
#[cfg(target_os = "linux")]
pub fn pressure_level() -> crate::memory::Pressure {
    crate::memory::Pressure::Normal
}

/// The host's own pressure source: cgroup `high` events on Linux, the VM pressure level on macOS.
pub fn host_pressure() -> Box<dyn Pressure> {
    #[cfg(target_os = "linux")]
    {
        if let Some(dir) = cgroup::own_limit_dir() {
            return Box::new(cgroup::HighEvents { dir, last: None });
        }
        Box::new(NoPressureSignal)
    }
    #[cfg(target_os = "macos")]
    {
        Box::new(MacPressure)
    }
}

/// The cgroup `oom_kill` counter, where the platform has one.
pub fn oom_counter() -> Box<dyn FnMut() -> Option<u64>> {
    #[cfg(target_os = "linux")]
    {
        let dir = cgroup::own_limit_dir();
        Box::new(move || dir.as_deref().and_then(|d| cgroup::event(d, "oom_kill")))
    }
    #[cfg(target_os = "macos")]
    {
        Box::new(|| None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn obs(secs: u64, cpu_ms: u64, footprint: u64) -> Observation {
        Observation {
            elapsed: Duration::from_secs(secs),
            sample: TreeSample {
                rss: footprint,
                footprint,
                count: 1,
                cpu_ms,
            },
        }
    }
    struct Never;
    impl Pressure for Never {
        fn under_pressure(&mut self) -> bool {
            false
        }
        fn source(&self) -> &'static str {
            "never"
        }
    }

    #[test]
    fn memory_cap_stops_over_budget_trees() {
        let mut m = MemoryCap {
            cap_bytes: 100,
            metric: "rss",
        };
        assert!(m.observe(&obs(1, 0, 100)).is_none());
        assert_eq!(
            m.observe(&obs(1, 0, 101)).unwrap().0,
            JobState::MemoryExceeded
        );
    }

    #[test]
    fn a_flat_cpu_job_under_pressure_is_stalled_but_progress_resets_the_window() {
        let mut s = Stall::new(
            Duration::from_secs(60),
            Duration::from_secs(1),
            Box::new(AlwaysPressure),
        );
        assert!(s.observe(&obs(0, 0, 1)).is_none());
        assert!(s.observe(&obs(30, 500, 1)).is_none());
        // 2 s of CPU at 50 s: progress, new window from 50 s.
        assert!(s.observe(&obs(50, 2000, 1)).is_none());
        assert!(s.observe(&obs(100, 2100, 1)).is_none());
        let stop = s.observe(&obs(111, 2100, 1)).unwrap();
        assert_eq!(stop.0, JobState::Stalled);
    }

    #[test]
    fn an_idle_job_without_pressure_is_left_alone() {
        let mut s = Stall::new(
            Duration::from_secs(60),
            Duration::from_secs(1),
            Box::new(Never),
        );
        assert!(s.observe(&obs(0, 0, 1)).is_none());
        assert!(s.observe(&obs(3600, 0, 1)).is_none());
    }

    #[test]
    fn a_stall_stop_names_the_class_what_chose_it_the_thresholds_and_the_pressure_source() {
        let settings = StallSettings {
            after_ms: Some(300_000),
            min_cpu_ms: 1000,
            requires_pressure: true,
        };
        let class = StallChoice {
            class: "batch".into(),
            source: "rule:nightly".into(),
        };
        let mut s = Stall::for_class(settings, class, Box::new(NoPressureSignal)).unwrap();
        assert!(s.observe(&obs(0, 0, 1)).is_none());
        let (state, message) = s.observe(&obs(301, 12, 1)).unwrap();
        assert_eq!(state, JobState::Stalled);
        for part in [
            "stall class batch",
            "rule:nightly",
            "12 ms of CPU in 301 s",
            "stall_after 300 s",
            "stall_min_cpu 1000 ms",
            "no cgroup with memory.high",
        ] {
            assert!(message.contains(part), "{message:?} lacks {part:?}");
        }
    }

    #[test]
    fn oom_is_attributed_only_to_sigkill_with_a_rising_counter() {
        let counter = std::rc::Rc::new(std::cell::Cell::new(3u64));
        let c = counter.clone();
        let mut m = OomAttribution {
            events: Box::new(move || Some(c.get())),
            baseline: None,
        };
        m.observe(&obs(0, 0, 1));
        assert!(m.on_signal_exit(libc::SIGKILL).is_none());
        counter.set(4);
        assert!(m.on_signal_exit(libc::SIGTERM).is_none());
        assert_eq!(
            m.on_signal_exit(libc::SIGKILL).unwrap().0,
            JobState::OomKilled
        );
    }
}
