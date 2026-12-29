//! Declarative placement rules (`[[rules]]` in the daemon TOML), compiled into pipeline
//! stages. A rule has a `when` matcher over job facts and one effect:
//!
//! - `require = { host = "...", tags = [...], os = "..." }`: hard constraint (Filter).
//! - `prefer = { host = "...", tags = [...], weight = 50 }`: soft preference (Score).
//! - `refuse = "reason"`: the job may not be queued at all (Admit).
//! - `class = "<stall class>"`: the job runs under that stall class (the first match wins).
//!
//! Strings in `when` are anchored regular expressions. Prefer labels over name patterns:
//! submitters attach `labels = ["personal"]` and rules match `labels = "personal"`.

use crate::{
    model::{Job, Priority},
    pipeline::{Admit, Filter, HostView, Score, Verdict},
};
use anyhow::{bail, ensure, Context, Result};
use regex::Regex;
use serde::Deserialize;
use std::{
    collections::HashMap,
    sync::{Arc, Mutex},
    time::{Duration, Instant},
};

#[derive(Debug, Clone, Default, Deserialize, serde::Serialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct WhenConfig {
    /// Matches when any label matches.
    pub labels: Option<String>,
    pub priority: Option<Priority>,
    pub session: Option<String>,
    /// Job kind: `run`, or `check:<what>` for intent-level checks.
    pub kind: Option<String>,
    pub repo: Option<String>,
}

#[derive(Debug, Clone, Default, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct HostMatchConfig {
    pub host: Option<String>,
    #[serde(default)]
    pub tags: Vec<String>,
    pub os: Option<String>,
    /// Only for `prefer`.
    #[serde(default)]
    pub weight: Option<i64>,
}

#[derive(Debug, Clone, Default, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct RuleConfig {
    pub name: Option<String>,
    #[serde(default)]
    pub when: WhenConfig,
    pub require: Option<HostMatchConfig>,
    pub prefer: Option<HostMatchConfig>,
    pub refuse: Option<String>,
    /// The stall class a matching job runs under (`[stall_classes]`, or the built-in `wait`).
    pub class: Option<String>,
    /// A custom stage: an external command that reads `{"v":1,"stage":..,"job":..,"host":..}`
    /// on stdin and prints `{"keep":true}` / `{"keep":false,"reason":".."}` (filter) or
    /// `{"score":n}` (score).
    pub external: Option<ExternalConfig>,
}

#[derive(Debug, Clone, Default, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct ExternalConfig {
    pub command: Vec<String>,
    pub stage: Stage,
    #[serde(default = "default_external_timeout")]
    pub timeout: String,
    /// When the command fails or times out: `closed` rejects (filter) or scores 0, `open` passes.
    #[serde(default)]
    pub fail: Fail,
}
#[derive(Debug, Clone, Copy, Default, Deserialize, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum Stage {
    #[default]
    Filter,
    Score,
}
#[derive(Debug, Clone, Copy, Default, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum Fail {
    #[default]
    Closed,
    Open,
}
fn default_external_timeout() -> String {
    "500ms".into()
}

#[derive(Debug, Clone)]
struct When {
    labels: Option<Regex>,
    priority: Option<Priority>,
    session: Option<Regex>,
    kind: Option<Regex>,
    repo: Option<Regex>,
}
impl When {
    fn matches(&self, j: &Job) -> bool {
        let text = |re: &Option<Regex>, value: Option<&str>| {
            re.as_ref()
                .is_none_or(|re| value.is_some_and(|v| re.is_match(v)))
        };
        self.labels
            .as_ref()
            .is_none_or(|re| j.labels.iter().any(|l| re.is_match(l)))
            && self.priority.is_none_or(|p| p == j.priority)
            && text(&self.session, j.session.as_deref())
            && text(&self.kind, Some(j.kind()))
            && text(&self.repo, j.repo.as_deref())
    }
}

#[derive(Debug, Clone)]
struct HostMatch {
    host: Option<Regex>,
    tags: Vec<String>,
    os: Option<String>,
}
impl HostMatch {
    fn matches(&self, h: &HostView) -> bool {
        self.host.as_ref().is_none_or(|re| re.is_match(&h.name))
            && self.tags.iter().all(|t| h.tags.contains(t))
            && self
                .os
                .as_ref()
                .is_none_or(|os| h.os.as_deref() == Some(os.as_str()))
    }
    fn describe(&self) -> String {
        let mut parts = Vec::new();
        if let Some(h) = &self.host {
            parts.push(format!(
                "host {}",
                h.as_str().trim_start_matches("^(?:").trim_end_matches(")$")
            ));
        }
        if !self.tags.is_empty() {
            parts.push(format!("tags {:?}", self.tags));
        }
        if let Some(os) = &self.os {
            parts.push(format!("os {os}"));
        }
        parts.join(", ")
    }
}

#[derive(Debug, Clone)]
enum Effect {
    Require(HostMatch),
    Prefer(HostMatch, i64),
    Refuse(String),
    External(External),
    Class(String),
}

/// Verdicts are cached per (job, host) for a few seconds so dispatch does not spawn a
/// process on every pass.
type VerdictCache = Arc<Mutex<HashMap<(String, String), (Instant, serde_json::Value)>>>;

#[derive(Debug, Clone)]
struct External {
    argv: Vec<String>,
    filter: bool,
    timeout: Duration,
    fail_open: bool,
    cache: VerdictCache,
}
impl External {
    fn ask(&self, job: &Job, host: &HostView) -> std::result::Result<serde_json::Value, String> {
        let key = (job.id.clone(), host.name.clone());
        if let Some((at, v)) = self.cache.lock().ok().and_then(|c| c.get(&key).cloned()) {
            if at.elapsed() < Duration::from_secs(10) {
                return Ok(v);
            }
        }
        let input = serde_json::json!({
            "v": 1,
            "stage": if self.filter { "filter" } else { "score" },
            "job": {"id": job.id, "kind": job.kind(), "labels": job.labels, "priority": job.priority,
                    "session": job.session, "repo": job.repo, "max_memory_bytes": job.max_memory_bytes,
                    "attempt": job.attempt},
            "host": {"name": host.name, "tags": host.tags, "os": host.os, "active": host.active,
                     "runners": host.runners, "facts": host.facts.as_ref().and_then(|f| f.as_ref().ok())},
        });
        let v = run_external(&self.argv, &input, self.timeout)?;
        if let Ok(mut c) = self.cache.lock() {
            c.retain(|_, (at, _)| at.elapsed() < Duration::from_secs(60));
            c.insert(key, (Instant::now(), v.clone()));
        }
        Ok(v)
    }
}

fn run_external(
    argv: &[String],
    input: &serde_json::Value,
    timeout: Duration,
) -> std::result::Result<serde_json::Value, String> {
    use std::io::{Read, Write};
    let mut child = std::process::Command::new(&argv[0])
        .args(&argv[1..])
        .stdin(std::process::Stdio::piped())
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::null())
        .spawn()
        .map_err(|e| format!("start {}: {e}", argv[0]))?;
    // Feed stdin and drain stdout on threads, so neither a command that never reads its
    // input nor one with large output can block past the deadline.
    let mut stdin = child.stdin.take().ok_or("no stdin")?;
    let payload = input.to_string();
    std::thread::spawn(move || {
        let _ = stdin.write_all(payload.as_bytes());
    });
    let stdout = child.stdout.take().ok_or("no stdout")?;
    let (tx, rx) = std::sync::mpsc::channel();
    std::thread::spawn(move || {
        let mut out = String::new();
        let _ = stdout.take(64 * 1024).read_to_string(&mut out);
        let _ = tx.send(out);
    });
    let deadline = Instant::now() + timeout;
    loop {
        match child.try_wait() {
            Ok(Some(_)) => break,
            Ok(None) if Instant::now() < deadline => std::thread::sleep(Duration::from_millis(5)),
            _ => {
                let _ = child.kill();
                let _ = child.wait();
                return Err(format!("timed out after {} ms", timeout.as_millis()));
            }
        }
    }
    let out = rx
        .recv_timeout(
            deadline.saturating_duration_since(Instant::now()) + Duration::from_millis(50),
        )
        .map_err(|_| "no output".to_string())?;
    serde_json::from_str(out.trim()).map_err(|e| format!("bad output {out:?}: {e}"))
}

#[derive(Debug, Clone)]
pub struct Rule {
    pub name: String,
    when: When,
    effect: Effect,
}

fn anchored(field: &str, pattern: &str) -> Result<Regex> {
    Regex::new(&format!("^(?:{pattern})$"))
        .with_context(|| format!("{field}: invalid regex {pattern:?}"))
}

/// Compile and validate rules. Errors name the rule (index and name) and the field.
pub fn compile(rules: &[RuleConfig], host_names: &[String]) -> Result<Vec<Rule>> {
    rules
        .iter()
        .enumerate()
        .map(|(i, r)| {
            let name = r.name.clone().unwrap_or_else(|| format!("rule[{i}]"));
            compile_one(r, &name, host_names).with_context(|| format!("rules[{i}] ({name})"))
        })
        .collect()
}

fn compile_when(w: &WhenConfig) -> Result<When> {
    let opt = |field: &str, v: &Option<String>| -> Result<Option<Regex>> {
        v.as_deref().map(|p| anchored(field, p)).transpose()
    };
    Ok(When {
        labels: opt("when.labels", &w.labels)?,
        priority: w.priority,
        session: opt("when.session", &w.session)?,
        kind: opt("when.kind", &w.kind)?,
        repo: opt("when.repo", &w.repo)?,
    })
}

/// Whether a job matches a `when` matcher (validated: errors name the field).
pub fn when_matches(w: &WhenConfig, job: &Job) -> Result<bool> {
    Ok(compile_when(w)?.matches(job))
}

fn compile_one(r: &RuleConfig, name: &str, host_names: &[String]) -> Result<Rule> {
    let opt = |field: &str, v: &Option<String>| -> Result<Option<Regex>> {
        v.as_deref().map(|p| anchored(field, p)).transpose()
    };
    let when = compile_when(&r.when)?;
    let host_match = |field: &str, m: &HostMatchConfig| -> Result<HostMatch> {
        let host = opt(&format!("{field}.host"), &m.host)?;
        if let Some(re) = &host {
            ensure!(
                host_names.iter().any(|h| re.is_match(h)),
                "{field}.host {:?} matches no configured host ({})",
                m.host.as_deref().unwrap_or_default(),
                host_names.join(", ")
            );
        }
        ensure!(
            m.host.is_some() || !m.tags.is_empty() || m.os.is_some(),
            "{field} needs host, tags or os"
        );
        Ok(HostMatch {
            host,
            tags: m.tags.clone(),
            os: m.os.clone(),
        })
    };
    let effects = [
        r.require.is_some(),
        r.prefer.is_some(),
        r.refuse.is_some(),
        r.external.is_some(),
        r.class.is_some(),
    ];
    ensure!(
        effects.iter().filter(|e| **e).count() == 1,
        "give exactly one of require, prefer, refuse, external or class"
    );
    let effect = if let Some(m) = &r.require {
        ensure!(m.weight.is_none(), "require.weight is only valid in prefer");
        Effect::Require(host_match("require", m)?)
    } else if let Some(m) = &r.prefer {
        let weight = m.weight.context("prefer.weight is required")?;
        ensure!(
            (-1000..=1000).contains(&weight),
            "prefer.weight must be -1000..1000"
        );
        Effect::Prefer(host_match("prefer", m)?, weight)
    } else if let Some(reason) = &r.refuse {
        ensure!(!reason.trim().is_empty(), "refuse needs a reason");
        Effect::Refuse(reason.clone())
    } else if let Some(x) = &r.external {
        ensure!(
            !x.command.is_empty() && !x.command[0].is_empty(),
            "external.command needs a program"
        );
        let timeout = crate::config::duration(&x.timeout).context("external.timeout")?;
        // Dispatch waits on external stages, so keep them short.
        ensure!(timeout <= 2_000, "external.timeout must be at most 2s");
        Effect::External(External {
            argv: x.command.clone(),
            filter: x.stage == Stage::Filter,
            timeout: Duration::from_millis(timeout),
            fail_open: x.fail == Fail::Open,
            cache: Default::default(),
        })
    } else if let Some(class) = &r.class {
        Effect::Class(class.clone())
    } else {
        bail!("unreachable")
    };
    Ok(Rule {
        name: name.into(),
        when,
        effect,
    })
}

/// The first rule with a `class` effect that matches `job`: its name and the class.
pub fn class_for<'a>(rules: &'a [Rule], job: &Job) -> Option<(&'a str, &'a str)> {
    rules.iter().find_map(|r| match &r.effect {
        Effect::Class(class) if r.when.matches(job) => Some((r.name.as_str(), class.as_str())),
        _ => None,
    })
}

/// The Filter, Score and Admit stages for a rule set.
#[derive(Debug, Clone)]
pub struct Rules(pub Vec<Rule>);

impl Filter for Rules {
    fn keep(&self, job: &Job, host: &HostView) -> Verdict {
        for r in &self.0 {
            if !r.when.matches(job) {
                continue;
            }
            match &r.effect {
                Effect::Require(m) if !m.matches(host) => {
                    return Verdict::reject(&r.name, format!("requires {}", m.describe()));
                }
                Effect::External(x) if x.filter => match x.ask(job, host) {
                    Ok(v) if v["keep"] == true => {}
                    Ok(v) => {
                        let reason = v["reason"].as_str().unwrap_or("rejected").to_string();
                        return Verdict::reject(&r.name, reason);
                    }
                    Err(_) if x.fail_open => {}
                    Err(e) => {
                        return Verdict::reject(&r.name, format!("external rule failed: {e}"))
                    }
                },
                _ => {}
            }
        }
        Verdict::Pass
    }
}
impl Score for Rules {
    fn score(&self, job: &Job, host: &HostView) -> i64 {
        self.0
            .iter()
            .filter(|r| r.when.matches(job))
            .filter_map(|r| match &r.effect {
                Effect::Prefer(m, w) if m.matches(host) => Some(*w),
                Effect::External(x) if !x.filter => x
                    .ask(job, host)
                    .ok()
                    .and_then(|v| v["score"].as_i64())
                    .map(|s| s.clamp(-1000, 1000)),
                _ => None,
            })
            .sum()
    }
}
impl Admit for Rules {
    fn admit(&self, job: &Job, _hosts: &[HostView]) -> Verdict {
        for r in &self.0 {
            if let Effect::Refuse(reason) = &r.effect {
                if r.when.matches(job) {
                    return Verdict::reject(&r.name, reason.clone());
                }
            }
        }
        Verdict::Pass
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::{JobState, Stats};

    fn job(labels: &[&str], priority: Priority) -> Job {
        Job {
            id: "j".into(),
            sequence: 1,
            state: JobState::Queued,
            emergency: false,
            requested_timeout_ms: 1000,
            queue_limit_ms: 1000,
            max_memory_bytes: 1,
            submitted_at_ms: 0,
            started_at_ms: None,
            cancellation_requested: false,
            stats: Stats::default(),
            outcome: None,
            reservation_quarantined: false,
            source: None,
            stall: Default::default(),
            priority,
            labels: labels.iter().map(|s| s.to_string()).collect(),
            session: None,
            keep: false,
            attempt: 1,
            max_attempts: 1,
            history: Vec::new(),
            kind: None,
            repo: Some("github.com/acme/web".into()),
            host: None,
            pin_host: None,
            check: None,
            helper_pid: None,
            helper_token: None,
            memory: Default::default(),
        }
    }
    fn host(name: &str, tags: &[&str]) -> HostView {
        HostView {
            name: name.into(),
            tags: tags.iter().map(|s| s.to_string()).collect(),
            ..HostView::local(0, 1 << 30, 2)
        }
    }
    fn rules(toml_text: &str) -> Result<Rules> {
        #[derive(Deserialize)]
        struct F {
            rules: Vec<RuleConfig>,
        }
        let f: F = toml::from_str(toml_text)?;
        Ok(Rules(compile(
            &f.rules,
            &["mac-a".into(), "linux-a".into()],
        )?))
    }

    #[test]
    fn require_pins_labelled_jobs_and_prefer_scores() {
        let r = rules(
            r#"
            [[rules]]
            name = "push-on-mac"
            when = { labels = "push|credentials" }
            require = { host = "mac-a" }
            [[rules]]
            name = "urgent-on-mac"
            when = { priority = "high" }
            prefer = { host = "mac-a", weight = 50 }
            [[rules]]
            when = { repo = "github.com/acme/.*" }
            prefer = { tags = ["fast"], weight = 5 }
            "#,
        )
        .unwrap();
        let (mac, linux) = (host("mac-a", &[]), host("linux-a", &["fast"]));
        let push = job(&["push"], Priority::Normal);
        assert!(r.keep(&push, &mac).passed());
        assert_eq!(
            r.keep(&push, &linux),
            Verdict::reject("push-on-mac", "requires host mac-a")
        );
        let urgent = job(&[], Priority::High);
        assert!(r.keep(&urgent, &linux).passed());
        assert_eq!((r.score(&urgent, &mac), r.score(&urgent, &linux)), (50, 5));
    }

    #[test]
    fn external_stages_filter_and_score_and_fail_closed() {
        let dir = tempfile::tempdir().unwrap();
        let script = dir.path().join("rule.sh");
        std::fs::write(
            &script,
            "#!/bin/sh\nin=$(cat)\ncase \"$in\" in *'\"name\":\"mac-a\"'*) echo '{\"keep\":false,\"reason\":\"mac is busy\"}';; *) echo '{\"keep\":true,\"score\":7}';; esac\n",
        )
        .unwrap();
        std::fs::set_permissions(&script, std::os::unix::fs::PermissionsExt::from_mode(0o755))
            .unwrap();
        let s = script.to_str().unwrap();
        let r = rules(&format!(
            "[[rules]]\nname=\"ext-filter\"\nexternal={{command=[\"{s}\"],stage=\"filter\",timeout=\"2s\"}}\n[[rules]]\nname=\"ext-score\"\nexternal={{command=[\"{s}\"],stage=\"score\",timeout=\"2s\"}}\n[[rules]]\nname=\"broken\"\nwhen={{labels=\"x\"}}\nexternal={{command=[\"/nonexistent\"],stage=\"filter\"}}"
        ))
        .unwrap();
        let j = job(&[], Priority::Normal);
        assert_eq!(
            r.keep(&j, &host("mac-a", &[])),
            Verdict::reject("ext-filter", "mac is busy")
        );
        assert!(r.keep(&j, &host("linux-a", &[])).passed());
        assert_eq!(r.score(&j, &host("linux-a", &[])), 7);
        let x = job(&["x"], Priority::Normal);
        match r.keep(&x, &host("linux-a", &[])) {
            Verdict::Reject { rule, reason } => {
                assert_eq!(rule, "broken");
                assert!(reason.starts_with("external rule failed"), "{reason}");
            }
            v => panic!("{v:?}"),
        }
    }

    #[test]
    fn refuse_rules_admit_nothing_matching() {
        let r = rules(
            r#"
            [[rules]]
            name = "no-billed"
            when = { labels = "billed" }
            refuse = "billed work needs a human"
            "#,
        )
        .unwrap();
        assert!(!r.admit(&job(&["billed"], Priority::Normal), &[]).passed());
        assert!(r
            .admit(&job(&["billing-docs"], Priority::Normal), &[])
            .passed());
    }

    #[test]
    fn validation_errors_name_the_rule_and_field() {
        let e = format!(
            "{:#}",
            rules("[[rules]]\nname=\"x\"\nwhen={labels=\"(\"}\nrequire={host=\"mac-a\"}")
                .unwrap_err()
        );
        assert!(
            e.contains("rules[0] (x)") && e.contains("when.labels"),
            "{e}"
        );
        let e = format!(
            "{:#}",
            rules("[[rules]]\nrequire={host=\"nowhere\"}").unwrap_err()
        );
        assert!(
            e.contains("rules[0]") && e.contains("matches no configured host"),
            "{e}"
        );
        assert!(rules("[[rules]]\nprefer={host=\"mac-a\"}").is_err());
        assert!(rules("[[rules]]\nrequire={host=\"mac-a\"}\nrefuse=\"x\"").is_err());
    }
}
