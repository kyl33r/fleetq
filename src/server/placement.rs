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
                let reserved: u64 = self
                    .jobs
                    .iter()
                    .filter(|j| j.holds_reservation())
                    .filter(on_host)
                    .map(|j| j.max_memory_bytes)
                    .sum();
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
                    name: h.name.clone(),
                    tags: h.tags.clone(),
                    os: probed
                        .map(|f| f.os.clone())
                        .or_else(|| h.is_local().then(|| std::env::consts::OS.to_string())),
                    runners: h.runners,
                    active: active.len(),
                    active_heavy: active.iter().filter(|j| j.heavy()).count(),
                    heavy_runners: h.heavy_runners,
                    free_memory: cap.saturating_sub(reserved),
                    facts,
                    max_load: h.max_load,
                    min_free_disk: h
                        .min_free_disk
                        .as_deref()
                        .and_then(|d| crate::config::bytes(d).ok()),
                }
            })
            .collect()
    }
    /// A job's environment: the allowlisted part of `inherited`, then the daemon's [env].
    pub(super) fn job_env(&self, inherited: BTreeMap<String, String>) -> BTreeMap<String, String> {
        let mut env = self.cfg.env_policy.filter_inherited(inherited);
        env.extend(self.cfg.env.clone());
        env
    }
    /// The most any host could reserve for one job; unknown (unprobed) hosts do not limit.
    pub(super) fn largest_memory_cap(&self) -> u64 {
        if !self.cfg.probe_hosts {
            return self.cfg.memory_cap_bytes;
        }
        self.cfg
            .hosts
            .iter()
            .map(|h| match &h.memory_cap {
                Some(c) => crate::config::bytes(c).unwrap_or(0),
                None if h.is_local() => self.cfg.memory_cap_bytes,
                None => match self.facts.get(&h.name) {
                    Some(Ok(f)) => f.physical_memory_bytes / 4 * 3,
                    _ => u64::MAX,
                },
            })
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
            let mut j = self.jobs[i].clone();
            j.state = JobState::Starting;
            j.host = Some(hosts[placement.host].name.clone());
            self.store.save(&j)?;
            self.jobs[i] = j;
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
    pub(super) fn launch(&mut self, i: usize) -> Result<()> {
        let j = &self.jobs[i];
        let dir = self.dir(&j.id);
        native::private_dir(&dir)?;
        let spec = RunSpec {
            id: j.id.clone(),
            context: self.store.context(&j.id)?,
            timeout_ms: j.queue_limit_ms,
            memory_bytes: j.max_memory_bytes,
            monitor_ms: self.cfg.monitor_ms,
            log_cap_bytes: self.cfg.log_cap_bytes,
            stall_after_ms: self.cfg.stall_after_ms,
            stall_min_cpu_ms: self.cfg.stall_min_cpu_ms,
            stall_requires_pressure: self.cfg.stall_requires_pressure,
        };
        let host = self
            .cfg
            .hosts
            .iter()
            .find(|h| Some(&h.name) == j.host.as_ref())
            .filter(|h| !h.is_local())
            .cloned();
        let spec = match host {
            None => spec,
            Some(host) => self.remote_spec(&dir, spec, &host)?,
        };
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
    /// A remote job runs under a local supervisor whose command is `jobq __remote`. The
    /// job's real spec goes to the host; the local spec only supervises the ssh helper.
    pub(super) fn remote_spec(
        &self,
        dir: &Path,
        job: RunSpec,
        host: &crate::hosts::HostConfig,
    ) -> Result<RunSpec> {
        native::atomic_json(&dir.join(crate::remote::REMOTE_SPEC), &job)?;
        let exe = std::env::current_exe()?
            .into_os_string()
            .into_string()
            .map_err(|_| anyhow::anyhow!("non-UTF8 executable path"))?;
        // The helper needs only what ssh needs from the daemon's own environment.
        let env = ["PATH", "HOME", "USER", "LOGNAME", "SSH_AUTH_SOCK", "LANG"]
            .iter()
            .filter_map(|k| std::env::var(k).ok().map(|v| (k.to_string(), v)))
            .collect();
        Ok(RunSpec {
            id: job.id.clone(),
            context: Context {
                command: CommandSpec::Exec {
                    argv: vec![
                        exe,
                        "__remote".into(),
                        serde_json::to_string(host)?,
                        dir.to_string_lossy().into_owned(),
                    ],
                },
                cwd: dir.to_string_lossy().into_owned(),
                env,
                umask: Some(0o077),
            },
            // Room to upload, start and fetch around the remote job's own deadline.
            timeout_ms: job.timeout_ms.saturating_add(120_000),
            memory_bytes: 512 << 20,
            monitor_ms: job.monitor_ms.max(200),
            log_cap_bytes: job.log_cap_bytes,
            stall_after_ms: None,
            stall_min_cpu_ms: 0,
            stall_requires_pressure: true,
        })
    }
}
