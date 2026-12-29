//! Intent-level checks: dedupe, enqueueing, baseline and flaky follow-ups, shaped results.

use super::*;
use crate::model::FailedIn;

impl Server {
    /// A passed, failed (in the check itself) or in-flight check with this key:
    /// (id, in_flight).
    pub(super) fn existing_check(&self, key: &str) -> Option<(String, bool)> {
        self.jobs
            .iter()
            .rev()
            .filter(|j| j.check.as_ref().is_some_and(|c| c.key == key))
            .find(|j| match j.state {
                JobState::Succeeded => true,
                // Only the check's own verdict says something about the commit; an
                // unclassified failure (recovered, or from an older daemon) runs again.
                JobState::Failed => {
                    j.check.as_ref().and_then(|c| c.failed_in) == Some(FailedIn::Check)
                }
                _ => !j.terminal(),
            })
            .map(|j| (j.id.clone(), !j.terminal()))
    }
    /// The cheap, in-loop half of a check request: validate and build its options.
    pub(super) fn begin_check(&mut self, request: Request) -> Result<CheckCall> {
        let Request::Check {
            repo_path,
            commit,
            what,
            priority,
            labels,
            session,
            keep,
            baseline,
            fresh,
            lane,
            heavy,
            timeout_ms,
            max_memory_bytes,
            memory_mode,
        } = request
        else {
            anyhow::bail!("not a check request");
        };
        validate_tags(&labels, session.as_deref())?;
        if let Some(s) = &session {
            self.touch_session(s);
        }
        Ok(CheckCall {
            repo_path,
            commit,
            what,
            fresh,
            opts: CheckOptions {
                pin_host: None,
                priority,
                labels,
                session,
                keep,
                want_baseline: baseline.unwrap_or(true) && lane.is_none(),
                for_job: None,
                heavy,
                timeout_ms,
                max_memory_bytes,
                memory_mode,
            },
            lane,
        })
    }
    /// Queue a prepared check, or answer with the existing run of the same check.
    pub(super) fn finish_check(&mut self, p: PreparedCheck) -> Result<Value> {
        // A lane job acts on shared state: it always runs, after any job before it.
        let existing = self
            .existing_check(&p.plan.key)
            .filter(|(_, in_flight)| p.plan.lane.is_none() && (*in_flight || !p.fresh));
        let (path, ref_id) = (p.plan.repo.path.clone(), p.id.clone());
        let (id, joined, cached) = match existing {
            Some((id, joined)) => {
                drop_ref(path, ref_id);
                (id, joined, !joined)
            }
            None => match self.insert_check(p.id, p.plan, &p.cfg, p.opts) {
                Ok(id) => (id, false, false),
                Err(e) => {
                    drop_ref(path, ref_id);
                    return Err(e);
                }
            },
        };
        let mut v = self.snapshot(&id)?;
        v["joined"] = json!(joined);
        v["cached"] = json!(cached);
        Ok(v)
    }
    /// Queue a follow-up check (baseline, re-run) from inside the loop.
    pub(super) fn enqueue_check(
        &mut self,
        plan: crate::checks::Plan,
        cfg: &crate::checks::RepoConfig,
        opts: CheckOptions,
    ) -> Result<String> {
        let id = uuid::Uuid::new_v4().to_string();
        create_ref(&plan, &id)?;
        let path = plan.repo.path.clone();
        self.insert_check(id.clone(), plan, cfg, opts)
            .inspect_err(|_| drop_ref(path, id))
    }
    /// Store a check whose source ref exists.
    fn insert_check(
        &mut self,
        id: String,
        plan: crate::checks::Plan,
        cfg: &crate::checks::RepoConfig,
        opts: CheckOptions,
    ) -> Result<String> {
        let dir = self.dir(&id);
        native::private_dir(&dir)?;
        native::private_dir(&dir.join("work"))?;
        let reference = crate::checks::job_ref(&id);
        let cache = self
            .state
            .join("repos")
            .join(format!("{}.git", plan.cache_stem()));
        let mut env = self.job_env(std::env::vars().collect());
        for (k, v) in [
            ("FLEETQ_REPO_CACHE", cache.to_string_lossy().into_owned()),
            ("FLEETQ_SOURCE", plan.repo.path.clone()),
            ("FLEETQ_REF", reference),
            ("FLEETQ_COMMIT", plan.repo.commit.clone()),
        ] {
            env.insert(k.into(), v);
        }
        if !cfg.setup_env.is_empty() {
            env.insert(
                crate::checks::SETUP_ENV_NAMES.into(),
                cfg.setup_env.join(" "),
            );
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
        // Rules and hooks can tell lane work apart (`when = { labels = "lane=.*" }`).
        labels.extend(plan.lane.as_ref().map(|l| format!("lane={l}")));
        labels.extend(opts.labels);
        let heavy = opts.heavy.unwrap_or(plan.heavy);
        if heavy {
            labels.push(crate::model::HEAVY_LABEL.into());
        } else {
            labels.retain(|l| l != crate::model::HEAVY_LABEL);
        }
        labels.sort();
        labels.dedup();
        let timeout = opts
            .timeout_ms
            .or(plan.timeout_ms)
            .unwrap_or(self.cfg.default_timeout_ms)
            .min(*self.cfg.queues_ms.last().unwrap());
        let declared = opts.max_memory_bytes.or(plan.memory_bytes).is_some();
        let memory = opts
            .max_memory_bytes
            .or(plan.memory_bytes)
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
            source: None,
            stall: Default::default(),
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
                failed_in: None,
                lane: plan.lane.clone(),
            }),
            memory: crate::memory::JobMemory {
                requested_mode: opts.memory_mode,
                declared,
                carries_secrets: self.cfg.env_policy.carries_secrets(&context.env),
                ..Default::default()
            },
        };
        // A named check is the same work whatever files it covers; a `run:` check is
        // told apart by the shape of its command.
        let command = if plan.check == "run" {
            plan.command.clone()
        } else {
            String::new()
        };
        j.memory.key = Some(crate::memory::history_key(
            &format!("check:{}", plan.check),
            &plan.repo.url,
            &j.labels,
            &command,
        ));
        j.memory.expected_bytes = Some(self.expected_memory(&j));
        if let crate::pipeline::Verdict::Reject { rule, reason } =
            self.pipeline().admit(&j, &self.host_views())
        {
            anyhow::bail!("refused by {rule}: {reason}");
        }
        self.store
            .insert(&mut j, &format!("check-{id}"), &context)?;
        self.jobs.push(j);
        Ok(id)
    }
    /// When a check ends: drop its source ref; after a failure, start the baseline run on
    /// the merge base and a re-run of the failing test files (flaky detection).
    pub(super) fn after_check(&mut self, i: usize) -> Result<()> {
        let Some(mut meta) = self.jobs[i].check.clone() else {
            return Ok(());
        };
        let id = self.jobs[i].id.clone();
        drop_ref(meta.repo_path.clone(), id.clone());
        if self.jobs[i].state != JobState::Failed {
            return Ok(());
        }
        // The check marker goes to stderr, before the check's command.
        let stderr = std::fs::File::open(self.dir(&id).join("stderr"))
            .map(std::io::BufReader::new)
            .ok();
        let exit_code = self.jobs[i].outcome.as_ref().and_then(|o| o.exit_code);
        let failed_in = match stderr {
            Some(r) => crate::checks::failed_in(r, exit_code),
            None => FailedIn::Setup,
        };
        meta.failed_in = Some(failed_in);
        self.jobs[i].check = Some(meta.clone());
        self.store.save(&self.jobs[i])?;
        // A setup failure would fail the same way again; a lane's next job may already
        // have moved it; a follow-up has no follow-ups.
        if failed_in == FailedIn::Setup || meta.lane.is_some() || meta.for_job.is_some() {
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
            heavy: None,
            timeout_ms: None,
            max_memory_bytes: None,
            memory_mode: self.jobs[i].memory.requested_mode,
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
    /// The agent-facing result: the daemon gathers the facts, the shaper decides the form.
    pub(super) fn shaped_result(&self, id: &str) -> Result<Value> {
        use crate::shape::{AgentShaper, BaselineFacts, ResultFacts, Shaper};
        let j = &self.jobs[self.index(id)?];
        let log =
            json!({"path": self.dir(id).join("stdout"), "stderr": self.dir(id).join("stderr")});
        let position = if j.terminal() {
            Value::Null
        } else {
            self.snapshot(id)?["position"].clone()
        };
        let mut baseline = BaselineFacts::None;
        let mut rerun_passed = false;
        if let Some(meta) = &j.check {
            if !meta.parser.has_stable_keys() && j.state == JobState::Failed {
                baseline = BaselineFacts::NotComparable;
            }
            if let Some(b) = meta.baseline.as_deref().and_then(|b| self.index(b).ok()) {
                let bj = &self.jobs[b];
                baseline = if bj.terminal() {
                    BaselineFacts::Done {
                        commit: meta.baseline_commit.clone(),
                        id: bj.id.clone(),
                        failures: self.parse_job(bj).failures,
                    }
                } else {
                    BaselineFacts::Pending {
                        commit: meta.baseline_commit.clone(),
                        id: bj.id.clone(),
                    }
                };
            }
            rerun_passed = meta
                .rerun
                .as_deref()
                .and_then(|r| self.index(r).ok())
                .is_some_and(|r| self.jobs[r].state == JobState::Succeeded);
        }
        let parsed = if j.terminal() {
            self.parse_job(j)
        } else {
            Default::default()
        };
        Ok(AgentShaper.shape(ResultFacts {
            job: j,
            parsed,
            baseline,
            rerun_passed,
            log,
            position,
        }))
    }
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
    pub(super) heavy: Option<bool>,
    pub(super) timeout_ms: Option<u64>,
    pub(super) max_memory_bytes: Option<u64>,
    pub(super) memory_mode: Option<crate::memory::MemoryMode>,
}

/// A check request after validation, before the git work.
pub(super) struct CheckCall {
    repo_path: String,
    commit: Option<String>,
    what: String,
    lane: Option<String>,
    fresh: bool,
    opts: CheckOptions,
}

/// A check whose repository work is done: planned, with its source ref created.
pub(super) struct PreparedCheck {
    id: String,
    plan: crate::checks::Plan,
    cfg: crate::checks::RepoConfig,
    fresh: bool,
    opts: CheckOptions,
}

/// The slow half of a check request: git in the caller's repository. It runs off the
/// daemon's loop (a worker thread per request), so a slow repository delays only its caller.
pub(super) fn prepare_check(
    repos: &[crate::checks::RepoConfig],
    config: Option<&std::path::Path>,
    c: CheckCall,
) -> Result<PreparedCheck> {
    let repo = crate::checks::resolve_repo(&c.repo_path, c.commit.as_deref())?;
    let cfg = crate::checks::RepoConfig::find(repos, &repo.url)
        .ok_or_else(|| anyhow::anyhow!(crate::checks::unknown_repo(repos, &repo.url, config)))?
        .clone();
    let mut plan = crate::checks::plan(repo, &cfg, &crate::checks::What::parse(&c.what)?)?;
    if let Some(name) = &c.lane {
        plan = plan.in_lane(&cfg, name)?;
    }
    let id = uuid::Uuid::new_v4().to_string();
    create_ref(&plan, &id)?;
    Ok(PreparedCheck {
        id,
        plan,
        cfg,
        fresh: c.fresh,
        opts: c.opts,
    })
}

/// The ref the job (or the remote helper) fetches the commit through; removed when it ends.
fn create_ref(plan: &crate::checks::Plan, id: &str) -> Result<()> {
    crate::checks::git(
        &plan.repo.path,
        &["update-ref", &crate::checks::job_ref(id), &plan.repo.commit],
    )
    .map(|_| ())
}

/// Remove a job's source ref without holding up the loop.
fn drop_ref(repo_path: String, id: String) {
    std::thread::spawn(move || {
        let _ = crate::checks::git(
            &repo_path,
            &["update-ref", "-d", &crate::checks::job_ref(&id)],
        );
    });
}
