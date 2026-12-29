//! Placement: host views, the scheduling pipeline, dispatch and launch (local or over ssh).

use super::*;

impl Server {
    /// Each configured host as the pipeline sees it now.
    pub(super) fn host_views(&self) -> Vec<HostView> {
        let hosts = &self.cfg.hosts;
        let first = hosts.first().map(|h| h.name.clone());
        hosts
            .iter()
            .map(|h| {
                let on_host = |j: &&Job| j.host.as_ref().or(first.as_ref()) == Some(&h.name);
                let active: Vec<&Job> = self
                    .jobs
                    .iter()
                    .filter(|j| j.active())
                    .filter(on_host)
                    .collect();
                let reserved = self.reserved_on(h);
                let facts = self.cfg.probe_hosts.then(|| {
                    self.facts
                        .get(&h.name)
                        .unwrap_or_else(|| Err("not probed yet".into()))
                });
                let probed = facts.as_ref().and_then(|f| f.as_ref().ok());
                let cap = match &h.memory_cap {
                    Some(c) => crate::config::bytes(c).unwrap_or(0),
                    None if h.is_local() => self.cfg.memory_cap_bytes,
                    None => probed.map_or(0, |f| f.physical_memory_bytes / 4 * 3),
                };
                HostView {
                    pool: self.pool(h),
                    name: h.name.clone(),
                    tags: h.tags.clone(),
                    os: probed
                        .map(|f| f.os.clone())
                        .or_else(|| h.is_local().then(|| std::env::consts::OS.to_string())),
                    runners: h.runner_limit(),
                    active: active.len(),
                    active_heavy: active.iter().filter(|j| j.heavy()).count(),
                    heavy_runners: h.heavy_runners,
                    free_memory: cap.saturating_sub(reserved),
                    facts,
                    max_load: h.max_load,
                    max_load_high: h.max_load_high,
                    active_lanes: active.iter().filter_map(|j| j.lane_key()).collect(),
                    min_free_disk: h
                        .min_free_disk
                        .as_deref()
                        .and_then(|d| crate::config::bytes(d).ok()),
                }
            })
            .collect()
    }
    /// What the jobs on `h` hold against its budget: running work, and terminal jobs whose
    /// processes may still be alive.
    pub(super) fn reserved_on(&self, h: &crate::hosts::HostConfig) -> u64 {
        let first = self.cfg.hosts.first().map(|f| &f.name);
        self.jobs
            .iter()
            .filter(|j| j.holds_reservation())
            .filter(|j| j.host.as_ref().or(first) == Some(&h.name))
            .fold(0u64, |sum, j| sum.saturating_add(j.reservation_bytes()))
    }
    /// The memory the daemon reserves against, and what is left of it. Without hosts it is
    /// this machine's `memory_cap`. With hosts every job reserves on its own host, so it is
    /// the sum of the budgets of the hosts that reserve (a shared pool reserves nothing),
    /// and what is left is summed host by host: a host's spare room is no use to another.
    pub(super) fn memory_budget(&self) -> (u64, u64) {
        if self.cfg.hosts.is_empty() {
            let cap = self.cfg.memory_cap_bytes;
            return (cap, cap.saturating_sub(self.reserved_total()));
        }
        self.cfg
            .hosts
            .iter()
            .filter(|h| !h.shared())
            .fold((0u64, 0u64), |(budget, free), h| {
                let cap = self.host_memory_cap(h).unwrap_or(0);
                (
                    budget.saturating_add(cap),
                    free.saturating_add(cap.saturating_sub(self.reserved_on(h))),
                )
            })
    }
    /// A job's environment: the allowlisted part of `inherited`, then the daemon's [env].
    pub(super) fn job_env(&self, inherited: BTreeMap<String, String>) -> BTreeMap<String, String> {
        let mut env = self.cfg.env_policy.filter_inherited(inherited);
        env.extend(self.cfg.env.clone());
        env
    }
    /// The most `host` reserves for one job; `None` while an uncapped remote host is unprobed.
    pub(super) fn host_memory_cap(&self, host: &crate::hosts::HostConfig) -> Option<u64> {
        if host.shared() {
            return self.pool_size(host);
        }
        match &host.memory_cap {
            Some(c) => Some(crate::config::bytes(c).unwrap_or(0)),
            None if host.is_local() => Some(self.cfg.memory_cap_bytes),
            None => match self.facts.get(&host.name) {
                Some(Ok(f)) => Some(f.physical_memory_bytes / 4 * 3),
                _ => None,
            },
        }
    }
    /// The most any host could reserve for one job; unknown (unprobed) hosts do not limit.
    pub(super) fn largest_memory_cap(&self) -> u64 {
        if !self.cfg.probe_hosts {
            return self.cfg.memory_cap_bytes;
        }
        self.cfg
            .hosts
            .iter()
            .map(|h| self.host_memory_cap(h).unwrap_or(u64::MAX))
            .max()
            .unwrap_or(self.cfg.memory_cap_bytes)
    }
    /// The scheduling pipeline, built from configuration once and on reload.
    pub(super) fn pipeline(&self) -> std::rc::Rc<Pipeline> {
        self.pipeline.clone()
    }
    pub(super) fn dispatch(&mut self) -> Result<()> {
        if self.maintenance == MaintenanceMode::Paused {
            return Ok(());
        }
        let pipeline = self.pipeline();
        loop {
            let hosts = self.host_views();
            let Some(placement) = pipeline.next(&self.jobs, &hosts, self.now()) else {
                break;
            };
            let i = placement.index;
            let id = self.jobs[i].id.clone();
            self.place(i, &hosts[placement.host])?;
            self.power.update(self.cfg.performance_while_running, true);
            if let Err(e) = self.launch(i) {
                let mut j = self.jobs[i].clone();
                let mut o = Outcome::interrupted(&format!("launch failed: {e:#}"));
                o.state = JobState::SpawnFailed;
                j.state = o.state;
                j.outcome = Some(o);
                self.store.save(&j)?;
                self.jobs[i] = j;
                self.redact(&id);
                eprintln!("job {id}: launch failed: {e:#}");
                if let Err(e) = self.after_check(i) {
                    eprintln!("job {id}: check cleanup failed: {e:#}");
                }
            }
        }
        Ok(())
    }
    /// Give a queued job its host and the memory mode it runs under there.
    pub(super) fn place(&mut self, i: usize, host: &HostView) -> Result<()> {
        let mut j = self.jobs[i].clone();
        j.state = JobState::Starting;
        j.host = Some(host.name.clone());
        j.memory.mode = Some(host.memory_mode(&j));
        j.memory.front = false;
        j.stall.ran_under = Some(self.cfg.stall_choice(&j));
        self.store.save(&j)?;
        self.jobs[i] = j;
        Ok(())
    }
    pub(super) fn launch(&mut self, i: usize) -> Result<()> {
        let j = &self.jobs[i];
        let dir = self.dir(&j.id);
        native::private_dir(&dir)?;
        let choice = j
            .stall
            .ran_under
            .clone()
            .unwrap_or_else(|| self.cfg.stall_choice(j));
        let stall = self.cfg.stall_settings(&choice.class);
        let spec = RunSpec {
            id: j.id.clone(),
            context: self.store.context(&j.id)?,
            timeout_ms: j.queue_limit_ms,
            // In a shared pool only a declared size is a ceiling.
            memory_bytes: if j.shares_pool() && !j.memory.declared {
                u64::MAX
            } else {
                j.max_memory_bytes
            },
            monitor_ms: self.cfg.monitor_ms,
            log_cap_bytes: self.cfg.log_cap_bytes,
            stall_after_ms: stall.after_ms,
            stall_min_cpu_ms: stall.min_cpu_ms,
            stall_requires_pressure: stall.requires_pressure,
            stall_class: Some(choice),
            hooks: Vec::new(),
            hook_env: Default::default(),
            workspace: Some(self.usage(j)),
            relay: false,
            pause_budget_ms: j.shares_pool().then(|| {
                let host = self
                    .cfg
                    .hosts
                    .iter()
                    .find(|h| Some(&h.name) == j.host.as_ref());
                host.map_or(crate::hosts::DEFAULT_MAX_PAUSE_MS, |h| h.max_pause_ms())
                    .saturating_mul(crate::memory::PAUSE_BUDGET_FACTOR)
            }),
            rerun: j.memory.killed_on.len() as u32,
            keepalive: false,
            detach_on_eof: false,
            sync_timeout_ms: Some(self.cfg.sync_timeout_ms),
            source: None,
        };
        let mut spec = spec;
        // The job starts in its unpacked source: here, in its own directory; on a remote
        // host, in its directory there (the helper sends it).
        if j.source.is_some() {
            spec.source = Some(
                dir.join(crate::source::ARCHIVE)
                    .to_string_lossy()
                    .into_owned(),
            );
            spec.context.cwd = dir
                .join(crate::source::UNPACKED)
                .to_string_lossy()
                .into_owned();
        }
        // Host hooks matching this job run on the host, inside its supervisor.
        if let Some(h) = self
            .cfg
            .hosts
            .iter()
            .find(|h| Some(&h.name) == j.host.as_ref())
        {
            spec.hooks = crate::hooks::for_job(h, j);
            if !spec.hooks.is_empty() {
                spec.hook_env = crate::hooks::job_env(j, &h.name);
            }
        }
        let spec = self.executor(j).supervised_spec(&dir, spec)?;
        native::atomic_json(&dir.join("spec.json"), &spec)?;
        let mut child = Command::new(std::env::current_exe()?)
            .arg("__supervise")
            .arg(&dir)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit())
            .spawn()?;
        let pid = child.id() as i32;
        let mut control = child.stdin.take().context("missing control pipe")?;
        let events = child.stdout.take().context("missing event pipe")?;
        let setup = (|| -> Result<()> {
            let token = native::token(pid)?;
            let mut j = self.jobs[i].clone();
            j.helper_pid = Some(pid);
            j.helper_token = Some(token);
            self.store.save(&j)?;
            self.jobs[i] = j;
            native::nonblocking(events.as_raw_fd())?;
            native::nonblocking(control.as_raw_fd())?;
            control.write_all(b"G")?;
            Ok(())
        })();
        if let Err(e) = setup {
            drop(control);
            let _ = child.wait();
            return Err(e);
        }
        self.runners.insert(
            self.jobs[i].id.clone(),
            Runner {
                child,
                control,
                events,
                buffer: Vec::new(),
                log_truncated: [false; 2],
            },
        );
        Ok(())
    }
    /// How this job runs on its host: directly, or over ssh.
    pub(super) fn executor(&self, j: &Job) -> Box<dyn crate::executor::Executor> {
        crate::executor::for_host(
            self.cfg
                .hosts
                .iter()
                .find(|h| Some(&h.name) == j.host.as_ref()),
        )
    }
}
