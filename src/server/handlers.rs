//! Request handling: one arm per wire operation.

use super::*;

impl Server {
    pub(super) fn handle(&mut self, request: Request) -> Result<Value> {
        match request {
            Request::Submit {
                token,
                mut context,
                timeout_ms,
                max_memory_bytes,
                emergency,
                env_overrides,
                priority,
                labels,
                session,
                keep,
                retry,
            } => {
                ensure!(
                    !token.is_empty() && token.len() <= 256,
                    "token must be 1..256 bytes"
                );
                validate_tags(&labels, session.as_deref())?;
                if let Some(s) = &session {
                    self.touch_session(s);
                }
                if let Some(id) = self.store.token(&token)? {
                    return self.snapshot(&id);
                }
                if self.maintenance != MaintenanceMode::Running {
                    return Err(MaintenanceError.into());
                }
                ensure!(
                    self.jobs.iter().filter(|j| j.queued()).count() < self.cfg.max_pending,
                    "pending queue capacity exceeded"
                );
                let timeout = timeout_ms.unwrap_or(self.cfg.default_timeout_ms);
                let limit = self.cfg.route(timeout)?;
                let memory = max_memory_bytes.unwrap_or(self.cfg.default_memory_bytes);
                ensure!(
                    memory > 0 && memory <= self.largest_memory_cap(),
                    "job memory must be positive and fit some host's memory budget"
                );
                validate_context(&context)?;
                for (k, v) in &env_overrides {
                    crate::config::validate_env(k, v)?;
                    self.cfg.env_policy.check_override(k, v)?;
                }
                // The caller's captured environment is never stored as-is.
                context.env = self.job_env(std::mem::take(&mut context.env));
                context.env.extend(env_overrides);
                let mut j = Job {
                    id: uuid::Uuid::new_v4().to_string(),
                    sequence: 0,
                    state: JobState::Queued,
                    emergency,
                    requested_timeout_ms: timeout,
                    queue_limit_ms: limit,
                    max_memory_bytes: memory,
                    submitted_at_ms: self.now(),
                    started_at_ms: None,
                    cancellation_requested: false,
                    stats: Stats::default(),
                    outcome: None,
                    helper_pid: None,
                    helper_token: None,
                    reservation_quarantined: false,
                    priority,
                    labels,
                    session,
                    keep,
                    attempt: 1,
                    max_attempts: if retry.unwrap_or(true) {
                        self.cfg.max_attempts
                    } else {
                        1
                    },
                    history: Vec::new(),
                    kind: None,
                    repo: None,
                    host: None,
                    pin_host: None,
                    check: None,
                };
                if let crate::pipeline::Verdict::Reject { rule, reason } =
                    self.pipeline().admit(&j, &self.host_views())
                {
                    anyhow::bail!("refused by {rule}: {reason}");
                }
                self.store.insert(&mut j, &token, &context)?;
                let id = j.id.clone();
                self.jobs.push(j);
                self.snapshot(&id)
            }
            Request::Status { id } => self.snapshot(&id),
            Request::Jobs { all, cursor, limit } => {
                let paged = cursor.is_some() || limit.is_some();
                let limit = if paged {
                    limit.unwrap_or(25)
                } else {
                    usize::MAX
                };
                ensure!(!paged || (1..=100).contains(&limit), "limit must be 1..100");
                let after = match cursor {
                    Some(cursor) => {
                        ensure!(
                            !cursor.is_empty()
                                && cursor.len() <= 20
                                && cursor.bytes().all(|c| c.is_ascii_digit()),
                            "invalid job cursor"
                        );
                        cursor.parse::<u64>().context("invalid job cursor")?
                    }
                    None => 0,
                };
                let estimates = self.estimates();
                let mut selected: Vec<_> = self
                    .jobs
                    .iter()
                    .filter(|j| j.sequence > after && (all || !j.terminal()))
                    .take(limit.saturating_add(1))
                    .collect();
                let more = selected.len() > limit;
                selected.truncate(limit);
                let next_cursor = more.then(|| selected.last().unwrap().sequence.to_string());
                let rows: Vec<_> = selected
                    .into_iter()
                    .map(|j| json!({"job":j.public_view().unwrap_or_default(),"estimate":estimates.get(&j.id)}))
                    .collect();
                let mut result = json!({"snapshot_at_ms":self.now(),"jobs":rows,"maintenance":self.maintenance_status()});
                if paged {
                    result["next_cursor"] = json!(next_cursor);
                }
                Ok(result)
            }
            Request::Queues {} => {
                let estimates = self.estimates();
                let mut limits = self.cfg.queues_ms.clone();
                for j in self.jobs.iter().filter(|j| j.active() && !j.emergency) {
                    if !limits.contains(&j.queue_limit_ms) {
                        limits.push(j.queue_limit_ms);
                    }
                }
                limits.sort_unstable();
                let queues:Vec<_>=limits.iter().map(|q|json!({"limit_ms":q,"accepting":self.maintenance == MaintenanceMode::Running && self.cfg.queues_ms.contains(q),
                    "queued":self.jobs.iter().filter(|j|!j.emergency&&j.queued()&&j.queue_limit_ms==*q).count(),
                    "running":self.jobs.iter().filter(|j|!j.emergency&&j.active()&&j.queue_limit_ms==*q).count(),
                    "estimate": queue_estimate(&self.jobs,&estimates,|j|!j.emergency&&j.queue_limit_ms==*q)})).collect();
                let reserved: u64 = self
                    .jobs
                    .iter()
                    .filter(|j| j.holds_reservation())
                    .map(|j| j.max_memory_bytes)
                    .sum();
                let quarantined: Vec<_> = self
                    .jobs
                    .iter()
                    .filter(|j| j.reservation_quarantined)
                    .map(|j| &j.id)
                    .collect();
                Ok(
                    json!({"snapshot_at_ms":self.now(),"config":self.cfg,"ordinary":queues,"maintenance":self.maintenance_status(),"scheduling":self.scheduling,"memory_metric":native::MEMORY_METRIC,"power_profile":self.power.status(self.cfg.performance_while_running),
                    "emergency":{"queued":self.jobs.iter().filter(|j|j.emergency&&j.queued()).count(),"running":self.jobs.iter().filter(|j|j.emergency&&j.active()).count(),"estimate":queue_estimate(&self.jobs,&estimates,|j|j.emergency)},
                    "hosts": self.host_views().iter().map(|h| json!({"name":h.name,"tags":h.tags,"os":h.os,
                        "runners":h.runners,"active":h.active,"heavy_runners":h.heavy_runners,"active_heavy":h.active_heavy,
                        "free_memory_bytes":h.free_memory,
                        "queued_here":self.jobs.iter().filter(|j| j.queued() && self.pipeline().ranked_hosts(j, std::slice::from_ref(h)).len() == 1).count(),
                        "facts": h.facts.as_ref().map(|f| match f { Ok(f) => json!(f), Err(e) => json!({"error": e}) })})).collect::<Vec<_>>(),
                    "active_runners":self.runners.len(),"reserved_memory_bytes":reserved,"quarantined_jobs":quarantined,
                    "free_admission_memory_bytes":self.cfg.memory_cap_bytes.saturating_sub(reserved)}),
                )
            }
            Request::Drain { all } => {
                let mode = if all {
                    MaintenanceMode::FinishAccepted
                } else {
                    MaintenanceMode::Paused
                };
                // Commit before acknowledging or changing dispatch/admission.
                self.store.set_maintenance(mode)?;
                self.maintenance = mode;
                Ok(self.maintenance_status())
            }
            Request::Resume {} => {
                self.store.set_maintenance(MaintenanceMode::Running)?;
                self.maintenance = MaintenanceMode::Running;
                Ok(self.maintenance_status())
            }
            Request::Maintenance {} => Ok(self.maintenance_status()),
            Request::Cancel { id } => {
                self.cancel_job(&id)?;
                self.snapshot(&id)
            }
            Request::CancelSession { session } => {
                let ids: Vec<String> = self
                    .jobs
                    .iter()
                    .filter(|j| !j.terminal() && j.session.as_deref() == Some(session.as_str()))
                    .map(|j| j.id.clone())
                    .collect();
                for id in &ids {
                    self.cancel_job(id)?;
                }
                Ok(json!({"session":session,"cancelled":ids}))
            }
            Request::Check {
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
            } => {
                validate_tags(&labels, session.as_deref())?;
                if let Some(s) = &session {
                    self.touch_session(s);
                }
                let repo = crate::checks::resolve_repo(&repo_path, commit.as_deref())?;
                let cfg = crate::checks::RepoConfig::find(&self.cfg.repos, &repo.url)
                    .with_context(|| format!("no [[repos]] entry matches {}", repo.url))?
                    .clone();
                let mut plan =
                    crate::checks::plan(repo, &cfg, &crate::checks::What::parse(&what)?)?;
                if let Some(name) = &lane {
                    plan = plan.in_lane(&cfg, name)?;
                }
                // A lane job acts on shared state: it always runs, after any job before it.
                let existing = self
                    .existing_check(&plan.key)
                    .filter(|(_, in_flight)| lane.is_none() && (*in_flight || !fresh));
                if let Some((id, joined)) = existing {
                    let mut v = self.snapshot(&id)?;
                    v["joined"] = json!(joined);
                    v["cached"] = json!(!joined);
                    return Ok(v);
                }
                let id = self.enqueue_check(
                    plan,
                    &cfg,
                    CheckOptions {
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
                    },
                )?;
                let mut v = self.snapshot(&id)?;
                v["joined"] = json!(false);
                v["cached"] = json!(false);
                Ok(v)
            }
            Request::Result { id } => self.shaped_result(&id),
            Request::Simulate { config, limit } => {
                let candidate = Config::load(Some(Path::new(&config)))
                    .with_context(|| format!("candidate configuration {config}"))?;
                let hosts = self.host_views();
                let (before, after) = (self.pipeline(), Pipeline::with_rules(&candidate));
                let decide = |p: &Pipeline, j: &Job| {
                    let admit = match p.admit(j, &hosts) {
                        crate::pipeline::Verdict::Pass => json!("admitted"),
                        crate::pipeline::Verdict::Reject { rule, reason } => {
                            json!({"refused_by": rule, "reason": reason})
                        }
                    };
                    let ranked: Vec<&str> = p
                        .ranked_hosts(j, &hosts)
                        .into_iter()
                        .map(|i| hosts[i].name.as_str())
                        .collect();
                    json!({"admit": admit, "hosts": ranked})
                };
                let limit = limit.unwrap_or(200).clamp(1, 10_000);
                let mut changed = Vec::new();
                let mut seen = 0;
                for j in self.jobs.iter().rev().take(limit) {
                    seen += 1;
                    let (b, a) = (decide(&before, j), decide(&after, j));
                    if b != a {
                        changed.push(json!({"id": j.id, "kind": j.kind(), "labels": j.labels,
                            "priority": j.priority, "before": b, "after": a}));
                    }
                }
                Ok(
                    json!({"jobs": seen, "changed": changed.len(), "changes": changed,
                    "summary": format!("{} of {seen} recent jobs would be placed or admitted differently", changed.len())}),
                )
            }
            Request::Explain { id } => {
                let i = self.index(&id)?;
                let mut v = self.pipeline().explain(&self.jobs[i], &self.host_views());
                v["id"] = json!(id);
                v["state"] = json!(self.jobs[i].state);
                v["host"] = json!(self.jobs[i].host);
                Ok(v)
            }
            Request::Failures { limit } => {
                let limit = limit.unwrap_or(10).clamp(1, 1000);
                Ok(json!({"failures": self.recent_failures(limit)?}))
            }
            Request::Heartbeat { session } => {
                validate_tags(&[], Some(&session))?;
                self.touch_session(&session);
                Ok(json!({"session":session,"ttl_ms":self.cfg.session_ttl_ms}))
            }
            Request::Reload {} => {
                let cfg = Config::load(self.config_path.as_deref())?;
                let mut jobs = self.jobs.clone();
                reconcile(&mut jobs, &cfg)?;
                self.store.save_many(&jobs)?;
                self.jobs = jobs;
                self.cfg = cfg;
                self.pipeline = std::rc::Rc::new(Pipeline::with_rules(&self.cfg));
                self.facts.set_hosts(self.cfg.hosts.clone());
                self.cfg.warn();
                self.update_power();
                Ok(json!({"reloaded":true,"config":self.cfg}))
            }
            Request::Logs {
                id,
                stream,
                offset,
                max_bytes,
            } => {
                let max_bytes = max_bytes.unwrap_or(65536);
                ensure!(
                    (1..=65536).contains(&max_bytes),
                    "max_bytes must be 1..65536"
                );
                let j = &self.jobs[self.index(&id)?];
                ensure!(
                    matches!(stream.as_str(), "stdout" | "stderr"),
                    "stream must be stdout or stderr"
                );
                let path = self.dir(&id).join(&stream);
                let mut buf = Vec::new();
                let mut available_bytes = 0;
                if path.exists() {
                    let mut f = File::open(path)?;
                    available_bytes = f.metadata()?.len();
                    f.seek(SeekFrom::Start(offset))?;
                    // Read from one size snapshot even while the supervisor appends.
                    f.take(max_bytes.min(available_bytes.saturating_sub(offset)))
                        .read_to_end(&mut buf)?;
                }
                let truncated = j.outcome.as_ref().map_or_else(
                    || {
                        self.runners
                            .get(&id)
                            .is_some_and(|r| r.log_truncated[usize::from(stream == "stderr")])
                    },
                    |o| {
                        if stream == "stdout" {
                            o.stdout_truncated
                        } else {
                            o.stderr_truncated
                        }
                    },
                );
                Ok(
                    json!({"id":id,"stream":stream,"offset":offset,"next_offset":offset.saturating_add(buf.len() as u64),
                    "available_bytes":available_bytes,"has_more":offset.saturating_add(buf.len() as u64)<available_bytes,
                    "data_base64":base64::engine::general_purpose::STANDARD.encode(&buf),"terminal":j.terminal(),"truncated":truncated}),
                )
            }
        }
    }
}
