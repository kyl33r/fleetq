//! Declarative placement rules (`[[rules]]` in the daemon TOML), compiled into pipeline
//! stages. A rule has a `when` matcher over job facts and one effect:
//!
//! - `require = { host = "...", tags = [...], os = "..." }`: hard constraint (Filter).
//! - `prefer = { host = "...", tags = [...], weight = 50 }`: soft preference (Score).
//! - `refuse = "reason"`: the job may not be queued at all (Admit).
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

#[derive(Debug, Clone, Default, Deserialize, PartialEq)]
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

fn compile_one(r: &RuleConfig, name: &str, host_names: &[String]) -> Result<Rule> {
    let opt = |field: &str, v: &Option<String>| -> Result<Option<Regex>> {
        v.as_deref().map(|p| anchored(field, p)).transpose()
    };
    let when = When {
        labels: opt("when.labels", &r.when.labels)?,
        priority: r.when.priority,
        session: opt("when.session", &r.when.session)?,
        kind: opt("when.kind", &r.when.kind)?,
        repo: opt("when.repo", &r.when.repo)?,
    };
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
    let effects = [r.require.is_some(), r.prefer.is_some(), r.refuse.is_some()];
    ensure!(
        effects.iter().filter(|e| **e).count() == 1,
        "give exactly one of require, prefer or refuse"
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
    } else {
        bail!("unreachable")
    };
    Ok(Rule {
        name: name.into(),
        when,
        effect,
    })
}

/// The Filter, Score and Admit stages for a rule set.
#[derive(Debug, Clone)]
pub struct Rules(pub Vec<Rule>);

impl Filter for Rules {
    fn keep(&self, job: &Job, host: &HostView) -> Verdict {
        for r in &self.0 {
            if let Effect::Require(m) = &r.effect {
                if r.when.matches(job) && !m.matches(host) {
                    return Verdict::reject(&r.name, format!("requires {}", m.describe()));
                }
            }
        }
        Verdict::Pass
    }
}
impl Score for Rules {
    fn score(&self, job: &Job, host: &HostView) -> i64 {
        self.0
            .iter()
            .filter_map(|r| match &r.effect {
                Effect::Prefer(m, w) if r.when.matches(job) && m.matches(host) => Some(*w),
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
            check: None,
            helper_pid: None,
            helper_token: None,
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
