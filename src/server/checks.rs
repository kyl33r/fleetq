//! Intent-level checks: dedupe, enqueueing, baseline and flaky follow-ups, shaped results.

use super::*;

impl Server {
    /// A finished (passed or failed) or in-flight check with this key: (id, in_flight).
    pub(super) fn existing_check(&self, key: &str) -> Option<(String, bool)> {
        self.jobs
            .iter()
            .rev()
            .filter(|j| j.check.as_ref().is_some_and(|c| c.key == key))
            .find(|j| !j.terminal() || matches!(j.state, JobState::Succeeded | JobState::Failed))
            .map(|j| (j.id.clone(), !j.terminal()))
    }
    pub(super) fn enqueue_check(
        &mut self,
        plan: crate::checks::Plan,
        cfg: &crate::checks::RepoConfig,
        opts: CheckOptions,
    ) -> Result<String> {
        let id = uuid::Uuid::new_v4().to_string();
        let dir = self.dir(&id);
        native::private_dir(&dir)?;
        native::private_dir(&dir.join("work"))?;
        let reference = crate::checks::job_ref(&id);
        let git = |args: &[&str]| crate::checks::git(&plan.repo.path, args).map(|_| ());
        let cache = self
            .state
            .join("repos")
            .join(format!("{}.git", &plan.key[..16]));
        let mut env = self.job_env(std::env::vars().collect());
        for (k, v) in [
            ("JOBQ_REPO_CACHE", cache.to_string_lossy().into_owned()),
            ("JOBQ_SOURCE", plan.repo.path.clone()),
            ("JOBQ_REF", reference),
            ("JOBQ_COMMIT", plan.repo.commit.clone()),
        ] {
            env.insert(k.into(), v);
        }
        let context = Context {
            command: CommandSpec::Shell {
                command: plan.script.clone(),
                shell: "/bin/sh".into(),
            },
            cwd: dir.join("work").to_string_lossy().into_owned(),
            env,
            umask: Some(0o022),
        };
        let mut labels = plan.labels.clone();
        labels.extend(opts.labels);
        if plan.heavy {
            labels.push(crate::model::HEAVY_LABEL.into());
        }
        labels.sort();
        labels.dedup();
        let timeout = plan
            .timeout_ms
            .unwrap_or(self.cfg.default_timeout_ms)
            .min(*self.cfg.queues_ms.last().unwrap());
        let memory = plan
            .memory_bytes
            .unwrap_or(self.cfg.default_memory_bytes)
            .min(self.largest_memory_cap());
        let mut j = Job {
            id: id.clone(),
            sequence: 0,
            state: JobState::Queued,
            emergency: false,
            requested_timeout_ms: timeout,
            queue_limit_ms: self.cfg.route(timeout)?,
            max_memory_bytes: memory,
            submitted_at_ms: self.now(),
            started_at_ms: None,
            cancellation_requested: false,
            stats: Stats::default(),
            outcome: None,
            helper_pid: None,
            helper_token: None,
            reservation_quarantined: false,
            priority: opts.priority,
            labels,
            session: opts.session,
            keep: opts.keep,
            attempt: 1,
            max_attempts: self.cfg.max_attempts,
            history: Vec::new(),
            kind: Some(format!("check:{}", plan.check)),
            repo: Some(plan.repo.url.clone()),
            host: None,
            pin_host: opts.pin_host,
            check: Some(CheckMeta {
                key: plan.key.clone(),
                repo_name: cfg.name.clone(),
                repo_path: plan.repo.path.clone(),
                commit: plan.repo.commit.clone(),
                tree: plan.repo.tree.clone(),
                check: plan.check.clone(),
                files: plan.files.clone(),
                parser: plan.parser,
                want_baseline: opts.want_baseline,
                baseline_commit: None,
                baseline: None,
                for_job: opts.for_job,
                rerun: None,
            }),
        };
        if let crate::pipeline::Verdict::Reject { rule, reason } =
            self.pipeline().admit(&j, &self.host_views())
        {
            anyhow::bail!("refused by {rule}: {reason}");
        }
        // A ref the job (or the remote helper) fetches the commit through; removed when it ends.
        git(&[
            "update-ref",
            &crate::checks::job_ref(&id),
            &plan.repo.commit,
        ])?;
        if let Err(e) = self.store.insert(&mut j, &format!("check-{id}"), &context) {
            let _ = git(&["update-ref", "-d", &crate::checks::job_ref(&id)]);
            return Err(e);
        }
        self.jobs.push(j);
        Ok(id)
    }
    /// When a check ends: drop its source ref; after a failure, start the baseline run on
    /// the merge base and a re-run of the failing test files (flaky detection).
    pub(super) fn after_check(&mut self, i: usize) -> Result<()> {
        let Some(meta) = self.jobs[i].check.clone() else {
            return Ok(());
        };
        let id = self.jobs[i].id.clone();
        let _ = crate::checks::git(
            &meta.repo_path,
            &["update-ref", "-d", &crate::checks::job_ref(&id)],
        );
        if self.jobs[i].state != JobState::Failed || meta.for_job.is_some() {
            return Ok(());
        }
        let Some(cfg) = self
            .cfg
            .repos
            .iter()
            .find(|r| r.name == meta.repo_name)
            .cloned()
        else {
            return Ok(());
        };
        let follow = CheckOptions {
            pin_host: None,
            priority: Priority::Low,
            labels: Vec::new(),
            session: self.jobs[i].session.clone(),
            keep: self.jobs[i].keep,
            want_baseline: false,
            for_job: Some(id.clone()),
        };
        let mut meta_out = meta.clone();
        // Generic output has no stable failure keys, so a baseline could not be compared.
        let repo = crate::checks::resolve_repo(&meta.repo_path, Some(&meta.commit))?;
        if meta.want_baseline && meta.baseline.is_none() && meta.parser.has_stable_keys() {
            if let Ok(base) = crate::checks::merge_base(&repo, &cfg.base) {
                if base != meta.commit {
                    let base_repo = crate::checks::resolve_repo(&meta.repo_path, Some(&base))?;
                    let what = if meta.files.is_empty() {
                        crate::checks::What::Named {
                            name: meta.check.clone(),
                        }
                    } else {
                        crate::checks::What::Tests {
                            files: meta.files.clone(),
                        }
                    };
                    let plan = crate::checks::plan(base_repo, &cfg, &what)?;
                    let baseline = match self.existing_check(&plan.key) {
                        Some((existing, _)) => existing,
                        None => self.enqueue_check(plan, &cfg, follow.clone())?,
                    };
                    meta_out.baseline_commit = Some(base);
                    meta_out.baseline = Some(baseline);
                }
            }
        }
        let parsed = self.parse_job(&self.jobs[i]);
        if meta.parser.reruns_failures() && meta.rerun.is_none() && !parsed.failing_files.is_empty()
        {
            let plan = crate::checks::plan(
                repo,
                &cfg,
                &crate::checks::What::Tests {
                    files: parsed.failing_files,
                },
            )?;
            // Always a fresh run, on the same host: a cached result would not test flakiness.
            let same_host = CheckOptions {
                pin_host: self.jobs[i].host.clone(),
                ..follow
            };
            meta_out.rerun = Some(self.enqueue_check(plan, &cfg, same_host)?);
        }
        let i = self.index(&id)?;
        let mut j = self.jobs[i].clone();
        j.check = Some(meta_out);
        self.store.save(&j)?;
        self.jobs[i] = j;
        Ok(())
    }
    pub(super) fn job_output(&self, id: &str) -> String {
        let read = |s: &str| std::fs::read(self.dir(id).join(s)).unwrap_or_default();
        let mut out = String::from_utf8_lossy(&read("stdout")).into_owned();
        out.push('\n');
        out.push_str(&String::from_utf8_lossy(&read("stderr")));
        out
    }
    pub(super) fn parse_job(&self, j: &Job) -> crate::parse::Parsed {
        let parser = j
            .check
            .as_ref()
            .map_or(crate::checks::Parser::Generic, |c| c.parser);
        crate::parse::parse(
            parser,
            &self.job_output(&j.id),
            j.state == JobState::Succeeded,
        )
    }
    /// The agent-facing result: compact, versioned, with one quotable summary line.
    pub(super) fn shaped_result(&self, id: &str) -> Result<Value> {
        let j = &self.jobs[self.index(id)?];
        let what = j.kind().trim_start_matches("check:").to_string();
        let target = j.check.as_ref().map_or(String::new(), |c| {
            format!(" ({}@{})", c.repo_name, short(&c.commit))
        });
        let log =
            json!({"path": self.dir(id).join("stdout"), "stderr": self.dir(id).join("stderr")});
        if !j.terminal() {
            let pos = self.snapshot(id)?["position"].clone();
            return Ok(
                json!({"v":1,"kind":"job","data":{"id":id,"state":j.state,"position":pos,"host":j.host},
                "summary": format!("{what} {}{target}", j.state),
                "guidance": format!("not finished; wait {id}, or do other work and check back")}),
            );
        }
        let mut parsed = self.parse_job(j);
        let mut baseline = json!(null);
        let mut flaky: Vec<String> = Vec::new();
        let mut tail = String::new();
        if let Some(meta) = &j.check {
            if !meta.parser.has_stable_keys() && j.state == JobState::Failed {
                baseline = json!({"state": "not_comparable", "reason": "generic output has no stable failure keys"});
            }
            if let Some(b) = meta.baseline.as_deref().and_then(|b| self.index(b).ok()) {
                let bj = &self.jobs[b];
                if bj.terminal() {
                    let base = self.parse_job(bj);
                    let (new, old) =
                        crate::parse::tag_against_base(&mut parsed.failures, &base.failures);
                    baseline = json!({"commit": meta.baseline_commit, "state": "done", "id": bj.id, "new": new, "also_on_base": old});
                    tail = format!(
                        "{new} new, {old} also fail on {}",
                        meta.baseline_commit.as_deref().map_or("base", |c| short(c))
                    );
                } else {
                    baseline =
                        json!({"commit": meta.baseline_commit, "state": "pending", "id": bj.id});
                    tail = "baseline pending".into();
                }
            }
            if let Some(r) = meta.rerun.as_deref().and_then(|r| self.index(r).ok()) {
                if self.jobs[r].state == JobState::Succeeded {
                    flaky = parsed.failures.iter().map(|f| f.key.clone()).collect();
                }
            }
        }
        let status = match j.state {
            JobState::Succeeded => "passed",
            JobState::Failed if !flaky.is_empty() => "passed_flaky",
            JobState::Failed => "failed",
            other => other.as_str(),
        };
        let first = parsed.failures.first().map(|f| {
            let at = f.file.as_ref().map_or(String::new(), |file| match f.line {
                Some(l) => format!(" ({file}:{l})"),
                None => format!(" ({file})"),
            });
            format!("{}{at}", f.key.split(':').next().unwrap_or(&f.key))
        });
        let n = parsed.failures.len();
        let summary = match status {
            "passed" => format!(
                "{what} passed{target} on {}",
                j.host.as_deref().unwrap_or("local")
            ),
            "passed_flaky" => format!("{what} passed on re-run: {n} flaky{target}"),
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
            "failed" if baseline["state"] == "pending" => {
                format!(
                    "fix the failures; wait {} for the baseline to see which are new",
                    baseline["id"].as_str().unwrap_or("")
                )
            }
            "failed" => "fix the failures marked new; also_on_base ones predate this change".into(),
            _ => "the job was stopped; see the log, or raise --timeout / memory".into(),
        };
        Ok(json!({"v":1,"kind":"result","data":{
            "id": id, "state": j.state, "status": status, "host": j.host,
            "attempts": j.attempt, "duration_s": j.outcome.as_ref().map(|o| o.elapsed_ms / 1000),
            "exit_code": j.outcome.as_ref().and_then(|o| o.exit_code),
            "check": j.check, "suites": [{"name": what, "status": status, "count": n, "failures": parsed.failures}],
            "baseline": baseline, "flaky": flaky, "log": log},
            "summary": summary, "guidance": guidance}))
    }
}

/// A commit's short form for summaries.
pub(super) fn short(sha: &str) -> &str {
    &sha[..sha.len().min(9)]
}

#[derive(Clone)]
pub(super) struct CheckOptions {
    pub(super) pin_host: Option<String>,
    pub(super) priority: Priority,
    pub(super) labels: Vec<String>,
    pub(super) session: Option<String>,
    pub(super) keep: bool,
    pub(super) want_baseline: bool,
    pub(super) for_job: Option<String>,
}
