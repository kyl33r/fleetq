use crate::{
    env::EnvPolicy,
    hosts::HostConfig,
    memory::MemoryMode,
    model::{Job, StallChoice},
    rules::{Rule, RuleConfig},
};
use anyhow::{bail, ensure, Context, Result};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, path::Path};

pub fn duration(s: &str) -> Result<u64> {
    let d = humantime::parse_duration(s).context("invalid duration")?;
    let ms = u64::try_from(d.as_millis())?;
    ensure!(
        ms > 0 && ms <= 31_536_000_000,
        "duration must be 1ms..365days"
    );
    Ok(ms)
}

pub fn bytes(s: &str) -> Result<u64> {
    let s = s.trim();
    let split = s.find(|c: char| !c.is_ascii_digit()).unwrap_or(s.len());
    let n: u64 = s[..split].parse().context("memory size needs an integer")?;
    let unit = s[split..].trim().to_ascii_lowercase();
    let scale = match unit.as_str() {
        "" | "b" => 1,
        "kb" => 1000,
        "mb" => 1_000_000,
        "gb" => 1_000_000_000,
        "kib" => 1024,
        "mib" => 1_048_576,
        "gib" => 1_073_741_824,
        "tib" => 1_099_511_627_776,
        _ => bail!("size unit must be B, KB, MB, GB, KiB, MiB, GiB, or TiB"),
    };
    let result = n.checked_mul(scale).context("size overflow")?;
    ensure!(result > 0 && result <= i64::MAX as u64, "size out of range");
    Ok(result)
}

#[derive(Debug, Clone, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct FileConfig {
    pub queues: Vec<String>,
    pub default_timeout: String,
    pub default_max_memory: String,
    pub runners: Option<usize>,
    pub memory_cap: Option<String>,
    /// `reserved` (default): a job reserves its declared memory. `shared`: jobs share a
    /// measured pool per host. A host and a job can each override it.
    pub memory_mode: MemoryMode,
    /// What a shared pool expects of a job with no history and no declared memory.
    pub default_expected_memory: String,
    pub aging_after: String,
    pub monitor_interval: String,
    pub log_cap: String,
    pub retention: String,
    pub max_pending: usize,
    pub performance_while_running: bool,
    pub env: BTreeMap<String, String>,
    /// Names a job may inherit from its caller, beyond the built-in allowlist.
    pub env_allow: Vec<String>,
    /// Let credential-shaped values through. Only for hosts trusted with secrets.
    pub allow_secret_env: bool,
    /// A session with no heartbeat for this long loses its unfinished jobs.
    pub session_ttl: String,
    /// A waiting job is raised one priority level per this much waiting.
    pub priority_aging: String,
    /// Stall window: a job whose tree burns under `stall_min_cpu` in this long while
    /// memory is under pressure is stopped as `stalled`. "off" disables it.
    pub stall_after: String,
    pub stall_min_cpu: String,
    /// Without pressure, a flat-CPU job is waiting, not stalled. Set false to stop it anyway.
    pub stall_requires_pressure: bool,
    /// Named stall settings a job can run under instead of the global ones, chosen by a
    /// rule's `class` effect or at submit. Unset fields take the global values.
    pub stall_classes: BTreeMap<String, StallClassConfig>,
    /// The longest a remote check may take to sync its commit to its host (build and
    /// send the bundle). Past it the attempt ends as `timed_out`, a setup failure.
    pub sync_timeout: String,
    /// Attempts per job by default; a watchdog kill with attempts left is retried at low priority.
    pub max_attempts: u32,
    /// How often each host's workspaces are found and measured, in the background, and
    /// its GC runs.
    pub disk_scan_interval: String,
    /// Run GC on every host each `disk_scan_interval`. False: only `fleetq gc` runs it.
    /// Default: true for the daemon on its standard state directory, false for one
    /// started with another `--state-dir` (a development or test daemon shares the
    /// machine's lanes but not the standard daemon's locks).
    pub disk_gc: Option<bool>,
    /// Execution hosts. Empty: the local machine only, with `runners`.
    pub hosts: Vec<HostConfig>,
    /// Placement rules, evaluated as pipeline stages.
    pub rules: Vec<RuleConfig>,
    /// Repositories and what their intent-level checks run.
    pub repos: Vec<crate::checks::RepoConfig>,
}
impl Default for FileConfig {
    fn default() -> Self {
        Self {
            queues: ["1s", "5s", "10s", "20s", "60s", "300s", "600s"]
                .map(String::from)
                .to_vec(),
            default_timeout: "10s".into(),
            default_max_memory: "4GiB".into(),
            runners: None,
            memory_cap: None,
            memory_mode: MemoryMode::Reserved,
            default_expected_memory: "1GiB".into(),
            aging_after: "30s".into(),
            monitor_interval: "100ms".into(),
            log_cap: "16MiB".into(),
            retention: "7days".into(),
            max_pending: 10000,
            performance_while_running: false,
            env: BTreeMap::new(),
            env_allow: Vec::new(),
            allow_secret_env: false,
            session_ttl: "20m".into(),
            priority_aging: "20m".into(),
            stall_after: "5m".into(),
            stall_min_cpu: "1s".into(),
            stall_requires_pressure: true,
            stall_classes: BTreeMap::new(),
            sync_timeout: "15m".into(),
            max_attempts: 2,
            disk_scan_interval: "5m".into(),
            disk_gc: None,
            hosts: Vec::new(),
            rules: Vec::new(),
            repos: Vec::new(),
        }
    }
}

/// One `[stall_classes.<name>]` table.
#[derive(Debug, Clone, Default, Deserialize, PartialEq)]
#[serde(default, deny_unknown_fields)]
pub struct StallClassConfig {
    pub stall_after: Option<String>,
    pub stall_min_cpu: Option<String>,
    pub stall_requires_pressure: Option<bool>,
}

/// The class every job runs under unless a rule or its submitter picks another.
pub const DEFAULT_STALL_CLASS: &str = "default";
/// Built in: no stall watchdog, for idle work that waits on something else (a model, a
/// network). The queue's wall-clock limit still bounds it.
pub const WAIT_STALL_CLASS: &str = "wait";

/// The stall watchdog's thresholds for one class.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
pub struct StallSettings {
    /// None: no stall watchdog.
    pub after_ms: Option<u64>,
    pub min_cpu_ms: u64,
    pub requires_pressure: bool,
}

#[derive(Debug, Clone, Serialize)]
pub struct Config {
    pub queues_ms: Vec<u64>,
    pub default_timeout_ms: u64,
    pub default_memory_bytes: u64,
    pub runners: usize,
    pub memory_cap_bytes: u64,
    /// `memory_cap` was written in the configuration, not derived from physical memory.
    pub memory_cap_configured: bool,
    pub memory_mode: MemoryMode,
    pub default_expected_bytes: u64,
    pub aging_ms: u64,
    pub monitor_ms: u64,
    pub log_cap_bytes: u64,
    pub retention_ms: u64,
    pub max_pending: usize,
    pub performance_while_running: bool,
    #[serde(skip_serializing)]
    pub env: BTreeMap<String, String>,
    #[serde(skip_serializing)]
    pub env_policy: EnvPolicy,
    pub session_ttl_ms: u64,
    pub priority_aging_ms: u64,
    pub stall_after_ms: Option<u64>,
    pub stall_min_cpu_ms: u64,
    pub stall_requires_pressure: bool,
    /// Every class by name, `default` and `wait` included.
    pub stall_classes: BTreeMap<String, StallSettings>,
    pub sync_timeout_ms: u64,
    pub max_attempts: u32,
    pub disk_scan_ms: u64,
    pub disk_gc: Option<bool>,
    pub hosts: Vec<HostConfig>,
    /// Hosts were configured explicitly, so their live room is probed and enforced.
    pub probe_hosts: bool,
    #[serde(skip_serializing)]
    pub rules: Vec<Rule>,
    pub repos: Vec<crate::checks::RepoConfig>,
    pub cpu_count: usize,
    pub physical_memory_bytes: u64,
}
impl Config {
    pub fn load(path: Option<&Path>) -> Result<Self> {
        let raw: FileConfig = match path {
            Some(p) => toml::from_str(
                &std::fs::read_to_string(p).with_context(|| format!("read {}", p.display()))?,
            )?,
            None => FileConfig::default(),
        };
        let cpu_count = std::thread::available_parallelism()?.get();
        let physical_memory_bytes = crate::native::physical_memory()?;
        Self::resolve(raw, cpu_count, physical_memory_bytes)
    }
    pub fn resolve(raw: FileConfig, cpu_count: usize, physical_memory_bytes: u64) -> Result<Self> {
        let mut queues_ms = raw
            .queues
            .iter()
            .map(|s| duration(s))
            .collect::<Result<Vec<_>>>()?;
        ensure!(!queues_ms.is_empty(), "at least one queue is required");
        ensure!(queues_ms.len() <= 128, "at most 128 queues");
        queues_ms.sort_unstable();
        ensure!(
            !queues_ms.windows(2).any(|w| w[0] == w[1]),
            "queue limits must differ"
        );
        let default_timeout_ms = duration(&raw.default_timeout)?;
        ensure!(
            default_timeout_ms <= *queues_ms.last().unwrap(),
            "default timeout exceeds largest queue"
        );
        let runners = raw.runners.unwrap_or(cpu_count);
        ensure!(runners > 0, "runners must be positive");
        ensure!(raw.max_pending > 0, "max_pending must be positive");
        let memory_cap_bytes = raw
            .memory_cap
            .as_deref()
            .map(bytes)
            .transpose()?
            .unwrap_or(physical_memory_bytes / 4 * 3);
        let monitor_ms = duration(&raw.monitor_interval)?;
        ensure!(monitor_ms <= 1000, "monitor_interval must be <= 1s");
        for (k, v) in &raw.env {
            validate_env(k, v)?;
        }
        for name in &raw.env_allow {
            ensure!(
                !name.is_empty() && !name.contains(['=', '\0']),
                "invalid env_allow entry {name:?}"
            );
        }
        let global = StallSettings {
            after_ms: stall_after(&raw.stall_after).context("stall_after")?,
            min_cpu_ms: duration(&raw.stall_min_cpu).context("stall_min_cpu")?,
            requires_pressure: raw.stall_requires_pressure,
        };
        let stall_classes = resolve_stall_classes(&raw.stall_classes, global)?;
        for (i, r) in raw.rules.iter().enumerate() {
            if let Some(class) = &r.class {
                check_stall_class(&stall_classes, class).with_context(|| format!("rules[{i}]"))?;
            }
        }
        Ok(Self {
            queues_ms,
            default_timeout_ms,
            default_memory_bytes: bytes(&raw.default_max_memory)?,
            runners,
            memory_cap_bytes,
            memory_cap_configured: raw.memory_cap.is_some(),
            memory_mode: raw.memory_mode,
            default_expected_bytes: bytes(&raw.default_expected_memory)
                .context("default_expected_memory")?,
            aging_ms: duration(&raw.aging_after)?,
            monitor_ms,
            log_cap_bytes: bytes(&raw.log_cap)?,
            retention_ms: duration(&raw.retention)?,
            max_pending: raw.max_pending,
            performance_while_running: raw.performance_while_running,
            env: raw.env,
            env_policy: EnvPolicy::new(&raw.env_allow, raw.allow_secret_env),
            session_ttl_ms: duration(&raw.session_ttl)?,
            priority_aging_ms: duration(&raw.priority_aging)?,
            stall_after_ms: global.after_ms,
            stall_min_cpu_ms: global.min_cpu_ms,
            stall_requires_pressure: global.requires_pressure,
            stall_classes,
            sync_timeout_ms: duration(&raw.sync_timeout).context("sync_timeout")?,
            max_attempts: {
                ensure!(
                    (1..=2).contains(&raw.max_attempts),
                    "max_attempts must be 1 or 2 (one retry)"
                );
                raw.max_attempts
            },
            disk_scan_ms: duration(&raw.disk_scan_interval).context("disk_scan_interval")?,
            disk_gc: raw.disk_gc,
            hosts: {
                let mut hosts = if raw.hosts.is_empty() {
                    let mut local = HostConfig::local("local", runners);
                    // An explicit `runners` still limits a shared pool; the CPU-count
                    // default does not.
                    if raw.memory_mode == MemoryMode::Shared && raw.runners.is_none() {
                        local.runners = None;
                    }
                    vec![local]
                } else {
                    raw.hosts.clone()
                };
                for h in &mut hosts {
                    let mode = *h.memory_mode.get_or_insert(raw.memory_mode);
                    if mode == MemoryMode::Reserved {
                        h.runners
                            .get_or_insert(crate::hosts::RESERVED_DEFAULT_RUNNERS);
                    }
                }
                for (i, h) in hosts.iter().enumerate() {
                    h.validate().with_context(|| format!("hosts[{i}]"))?;
                    ensure!(
                        !hosts[..i].iter().any(|o| o.name == h.name),
                        "hosts[{i}]: duplicate host name {}",
                        h.name
                    );
                }
                ensure!(
                    hosts.iter().filter(|h| h.is_local()).count() <= 1,
                    "at most one host may omit ssh (the local machine)"
                );
                hosts
            },
            probe_hosts: !raw.hosts.is_empty(),
            repos: {
                for r in &raw.repos {
                    r.validate()?;
                }
                raw.repos.clone()
            },
            rules: {
                let names: Vec<String> = if raw.hosts.is_empty() {
                    vec!["local".into()]
                } else {
                    raw.hosts.iter().map(|h| h.name.clone()).collect()
                };
                crate::rules::compile(&raw.rules, &names)?
            },
            cpu_count,
            physical_memory_bytes,
        })
    }
    /// The stall class `job` runs under: the one it was submitted with, else the first
    /// rule with a `class` effect that matches it, else `default`.
    pub fn stall_choice(&self, job: &Job) -> StallChoice {
        // A class a reload removed while the job waited leaves the choice to the rules.
        if let Some(class) = job
            .stall
            .requested
            .as_ref()
            .filter(|c| self.stall_classes.contains_key(*c))
        {
            return StallChoice {
                class: class.clone(),
                source: "submit".into(),
            };
        }
        if let Some((rule, class)) = crate::rules::class_for(&self.rules, job) {
            return StallChoice {
                class: class.into(),
                source: format!("rule:{rule}"),
            };
        }
        StallChoice {
            class: DEFAULT_STALL_CLASS.into(),
            source: DEFAULT_STALL_CLASS.into(),
        }
    }
    /// A class's thresholds; `default` for a class this configuration no longer has
    /// (a reload removed it while the job waited).
    pub fn stall_settings(&self, class: &str) -> StallSettings {
        self.stall_classes
            .get(class)
            .or_else(|| self.stall_classes.get(DEFAULT_STALL_CLASS))
            .copied()
            .unwrap_or(StallSettings {
                after_ms: self.stall_after_ms,
                min_cpu_ms: self.stall_min_cpu_ms,
                requires_pressure: self.stall_requires_pressure,
            })
    }
    pub fn route(&self, requested: u64) -> Result<u64> {
        ensure!(requested > 0, "timeout must be positive");
        self.queues_ms
            .iter()
            .copied()
            .find(|q| *q >= requested)
            .context("timeout exceeds largest queue")
    }
    pub fn warn(&self) {
        if self.runners > self.cpu_count {
            eprintln!(
                "warning: {} runners exceed {} logical CPUs",
                self.runners, self.cpu_count
            );
        }
        if self.memory_cap_bytes > self.physical_memory_bytes {
            eprintln!(
                "warning: memory cap exceeds physical RAM; host memory exhaustion remains possible"
            );
        }
        if self.default_memory_bytes > self.memory_cap_bytes {
            eprintln!(
                "warning: default job memory exceeds admission budget; submit with a smaller cap"
            );
        }
    }
}
fn stall_after(s: &str) -> Result<Option<u64>> {
    Ok(match s {
        "off" => None,
        s => Some(duration(s)?),
    })
}

/// `default` (the global settings), the built-in `wait`, then the configured classes,
/// each filled in from the global settings. A configured `wait` replaces the built-in one;
/// `default` cannot be redefined, because the global settings are it.
/// `class` names a stall class in `classes`; the error lists the ones that do.
pub fn check_stall_class(classes: &BTreeMap<String, StallSettings>, class: &str) -> Result<()> {
    ensure!(
        classes.contains_key(class),
        "{class:?} is not a stall class ({})",
        classes.keys().cloned().collect::<Vec<_>>().join(", ")
    );
    Ok(())
}

fn resolve_stall_classes(
    raw: &BTreeMap<String, StallClassConfig>,
    global: StallSettings,
) -> Result<BTreeMap<String, StallSettings>> {
    let mut classes = BTreeMap::from([
        (DEFAULT_STALL_CLASS.to_string(), global),
        (
            WAIT_STALL_CLASS.to_string(),
            StallSettings {
                after_ms: None,
                ..global
            },
        ),
    ]);
    for (name, c) in raw {
        ensure!(
            name != DEFAULT_STALL_CLASS,
            "stall_classes.default: the global stall settings are the default class"
        );
        ensure!(
            !name.is_empty()
                && name
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || "-_".contains(c)),
            "stall_classes.{name}: a class name is letters, digits, - and _"
        );
        let settings =
            StallSettings {
                after_ms: match &c.stall_after {
                    Some(s) => stall_after(s)
                        .with_context(|| format!("stall_classes.{name}.stall_after"))?,
                    None => global.after_ms,
                },
                min_cpu_ms: match &c.stall_min_cpu {
                    Some(s) => duration(s)
                        .with_context(|| format!("stall_classes.{name}.stall_min_cpu"))?,
                    None => global.min_cpu_ms,
                },
                requires_pressure: c
                    .stall_requires_pressure
                    .unwrap_or(global.requires_pressure),
            };
        classes.insert(name.clone(), settings);
    }
    Ok(classes)
}

pub fn validate_env(k: &str, v: &str) -> Result<()> {
    ensure!(
        !k.is_empty() && !k.contains(['=', '\0']) && !v.contains('\0'),
        "invalid environment entry"
    );
    Ok(())
}

#[cfg(test)]
mod stall_class_tests {
    use super::*;
    use crate::{
        process_tree::TreeSample,
        watchdog::{AlwaysPressure, Monitor, Observation, Stall},
    };
    use std::time::Duration;

    fn idle_at(secs: u64) -> Observation {
        Observation {
            elapsed: Duration::from_secs(secs),
            sample: TreeSample {
                rss: 1,
                footprint: 1,
                count: 1,
                cpu_ms: 0,
            },
        }
    }

    /// Whether `job`, flat at 0 ms of CPU for 301 s on a host under memory pressure the
    /// whole time, is stopped as stalled under the class `cfg` gives it.
    fn stopped_when_idle(cfg: &Config, job: &Job) -> bool {
        let class = cfg.stall_choice(job);
        let Some(mut stall) = Stall::for_class(
            cfg.stall_settings(&class.class),
            class,
            Box::new(AlwaysPressure),
        ) else {
            return false;
        };
        stall.observe(&idle_at(0));
        stall.observe(&idle_at(301)).is_some()
    }

    #[test]
    fn a_wait_class_job_idle_past_the_window_under_pressure_is_not_stopped_but_a_default_one_is() {
        let raw: FileConfig = toml::from_str(
            r#"
            [[rules]]
            name = "model-bound"
            when = { labels = "model-bound" }
            class = "wait"
            "#,
        )
        .unwrap();
        let cfg = Config::resolve(raw, 8, 32 << 30).unwrap();
        let normal = crate::hooks::probe_job();
        let mut labelled = normal.clone();
        labelled.labels = vec!["model-bound".into()];
        let mut asked = normal.clone();
        asked.stall.requested = Some(WAIT_STALL_CLASS.into());

        assert!(
            stopped_when_idle(&cfg, &normal),
            "a default job idle 301 s is stalled"
        );
        assert!(
            !stopped_when_idle(&cfg, &labelled),
            "a job a rule puts in wait is left alone"
        );
        assert!(
            !stopped_when_idle(&cfg, &asked),
            "a job submitted as wait is left alone"
        );
        let source = |j: &Job| cfg.stall_choice(j).source;
        assert_eq!(source(&normal), "default");
        assert_eq!(source(&labelled), "rule:model-bound");
        assert_eq!(source(&asked), "submit");
    }

    #[test]
    fn a_configured_class_fills_unset_fields_from_the_global_settings() {
        let raw: FileConfig = toml::from_str(
            r#"
            stall_after = "10m"
            stall_min_cpu = "2s"
            [stall_classes.batch]
            stall_after = "1h"
            "#,
        )
        .unwrap();
        let cfg = Config::resolve(raw, 8, 32 << 30).unwrap();
        assert_eq!(
            cfg.stall_settings("batch"),
            StallSettings {
                after_ms: Some(3_600_000),
                min_cpu_ms: 2000,
                requires_pressure: true,
            }
        );
        assert_eq!(cfg.stall_settings("wait").after_ms, None);
        assert_eq!(cfg.stall_settings("default").after_ms, Some(600_000));
    }

    #[test]
    fn a_rule_naming_a_class_that_does_not_exist_is_refused_at_load() {
        let raw: FileConfig = toml::from_str(
            r#"
            [[rules]]
            name = "typo"
            when = { labels = "x" }
            class = "wiat"
            "#,
        )
        .unwrap();
        let err = Config::resolve(raw, 8, 32 << 30).unwrap_err();
        assert!(format!("{err:#}").contains("wiat"), "{err:#}");
    }
}

#[cfg(test)]
mod example_tests {
    use super::*;

    #[test]
    fn the_documented_fleet_example_is_valid() {
        let raw: FileConfig = toml::from_str(include_str!("../examples/fleet.toml")).unwrap();
        let cfg = Config::resolve(raw, 8, 32 << 30).unwrap();
        assert_eq!(cfg.hosts.len(), 2);
        assert_eq!(cfg.rules.len(), 4);
        assert_eq!(cfg.repos[0].checks.len(), 3);
    }
}
