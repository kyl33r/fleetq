//! Result shaping: turning the facts about a finished (or waiting) job into the
//! agent-facing reply: a versioned JSON object with one quotable summary line and a
//! suggested next step. The daemon gathers the facts; a `Shaper` decides the form.

use crate::{
    model::{FailedIn, Job, JobState},
    parse::{tag_against_base, Failure, Parsed},
};
use serde_json::{json, Value};

/// What is known about the base-branch comparison for a check.
pub enum BaselineFacts {
    /// No baseline was requested or applies.
    None,
    /// Failures have no stable keys (generic output), so no comparison is possible.
    NotComparable,
    Pending {
        commit: Option<String>,
        id: String,
    },
    Done {
        commit: Option<String>,
        id: String,
        failures: Vec<Failure>,
    },
}

/// Everything a shaper needs about one job.
pub struct ResultFacts<'a> {
    pub job: &'a Job,
    pub parsed: Parsed,
    pub baseline: BaselineFacts,
    /// The flaky re-run of the failing tests passed.
    pub rerun_passed: bool,
    /// Where the logs are.
    pub log: Value,
    /// Queue position, for unfinished jobs.
    pub position: Value,
}

pub trait Shaper {
    fn shape(&self, facts: ResultFacts) -> Value;
}

/// A commit's short form for summaries.
pub fn short(sha: &str) -> &str {
    &sha[..sha.len().min(9)]
}

/// `TS2352 (src/x.ts:128)`: the failure's own label (a compiler code, or a test name)
/// and where it is, without repeating the file the key already names.
fn first_failure(f: &Failure) -> String {
    let label = match &f.file {
        Some(file) => f
            .key
            .strip_prefix(file.as_str())
            .map(|rest| rest.trim_start_matches(" > ").to_string())
            .unwrap_or_else(|| {
                f.key
                    .split_whitespace()
                    .next()
                    .unwrap_or(&f.key)
                    .to_string()
            }),
        // Test names and generic failures: the key is the label.
        None => f.key.clone(),
    };
    match (&f.file, f.line) {
        (Some(file), Some(line)) => format!("{label} ({file}:{line})"),
        (Some(file), None) => format!("{label} ({file})"),
        _ => label,
    }
}

/// The default shape: `{"v":1,"kind":"result"|"job","data":…,"summary":…,"guidance":…}`.
pub struct AgentShaper;

impl Shaper for AgentShaper {
    fn shape(&self, facts: ResultFacts) -> Value {
        let ResultFacts {
            job: j,
            mut parsed,
            baseline,
            rerun_passed,
            log,
            position,
        } = facts;
        let id = &j.id;
        let what = j.kind().trim_start_matches("check:").to_string();
        let target = j.check.as_ref().map_or(String::new(), |c| {
            format!(" ({}@{})", c.repo_name, short(&c.commit))
        });
        if !j.terminal() {
            return json!({"v":1,"kind":"job","data":{"id":id,"state":j.state,"position":position,"host":j.host},
                "summary": format!("{what} {}{target}", j.state),
                "guidance": format!("not finished; wait {id}, or do other work and check back")});
        }
        let (baseline, tail) = match baseline {
            BaselineFacts::None => (json!(null), String::new()),
            BaselineFacts::NotComparable => (
                json!({"state": "not_comparable", "reason": "generic output has no stable failure keys"}),
                String::new(),
            ),
            BaselineFacts::Pending { commit, id } => (
                json!({"commit": commit, "state": "pending", "id": id}),
                "baseline pending".into(),
            ),
            BaselineFacts::Done {
                commit,
                id,
                failures,
            } => {
                let (new, old) = tag_against_base(&mut parsed.failures, &failures);
                let on = commit.as_deref().map_or("base", short).to_string();
                (
                    json!({"commit": commit, "state": "done", "id": id, "new": new, "also_on_base": old}),
                    format!("{new} new, {old} also fail on {on}"),
                )
            }
        };
        let flaky: Vec<String> = if rerun_passed {
            parsed.failures.iter().map(|f| f.key.clone()).collect()
        } else {
            Vec::new()
        };
        let failed_in = j.check.as_ref().and_then(|c| c.failed_in);
        let status = match j.state {
            JobState::Succeeded => "passed",
            JobState::Failed if failed_in == Some(FailedIn::Setup) => "setup_failed",
            JobState::Failed if !flaky.is_empty() => "passed_flaky",
            JobState::Failed => "failed",
            other => other.as_str(),
        };
        let first = parsed.failures.first().map(first_failure);
        let n = parsed.failures.len();
        let summary = match status {
            "passed" => format!(
                "{what} passed{target} on {}",
                j.host.as_deref().unwrap_or("local")
            ),
            "passed_flaky" => format!("{what} passed on re-run: {n} flaky{target}"),
            "setup_failed" => format!(
                "{what} setup failed on {}{target}; the check did not run",
                j.host.as_deref().unwrap_or("local")
            ),
            "failed" => format!(
                "{what} failed: {n} failure{}{}{}{target}",
                if n == 1 { "" } else { "s" },
                first.map_or(String::new(), |f| format!(", first {f}")),
                if tail.is_empty() {
                    String::new()
                } else {
                    format!("; {tail}")
                }
            ),
            other => format!(
                "{what} {other} after {}s (attempt {}/{}){target}",
                j.outcome.as_ref().map_or(0, |o| o.elapsed_ms / 1000),
                j.attempt,
                j.max_attempts
            ),
        };
        let guidance = match status {
            "passed" => "nothing to do".to_string(),
            "passed_flaky" => "flaky tests; consider fixing or quarantining them".into(),
            "setup_failed" => {
                "fix the host or repo setup (see the log), then check again; this result is not reused".into()
            }
            "failed" if baseline["state"] == "pending" => format!(
                "fix the failures; wait {} for the baseline to see which are new",
                baseline["id"].as_str().unwrap_or("")
            ),
            "failed" if baseline["state"] == "done" => {
                "fix the failures marked new; also_on_base ones predate this change".into()
            }
            "failed" => "fix the failures".into(),
            _ => "the job was stopped; see the log, or raise --timeout / memory".into(),
        };
        json!({"v":1,"kind":"result","data":{
            "id": id, "state": j.state, "status": status, "host": j.host,
            "failed_in": failed_in, "attempts": j.attempt, "duration_s": j.outcome.as_ref().map(|o| o.elapsed_ms / 1000),
            "exit_code": j.outcome.as_ref().and_then(|o| o.exit_code),
            "check": j.public_view().ok().and_then(|v| v.get("check").cloned()), "suites": [{"name": what, "status": status, "count": n, "failures": parsed.failures}],
            "baseline": baseline, "flaky": flaky, "log": log},
            "summary": summary, "guidance": guidance})
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn failure(key: &str, file: Option<&str>, line: Option<u32>) -> Failure {
        Failure {
            key: key.into(),
            file: file.map(String::from),
            line,
            first_lines: String::new(),
            on_base: None,
        }
    }

    #[test]
    fn first_failure_names_the_label_and_place_once() {
        let tsc = failure(
            "TS2352 src/x.ts: Conversion of type",
            Some("src/x.ts"),
            Some(128),
        );
        assert_eq!(first_failure(&tsc), "TS2352 (src/x.ts:128)");
        let test = failure("src/a.test.ts > math > adds", Some("src/a.test.ts"), None);
        assert_eq!(first_failure(&test), "math > adds (src/a.test.ts)");
        let cargo = failure("a::b", None, None);
        assert_eq!(first_failure(&cargo), "a::b");
    }
}
