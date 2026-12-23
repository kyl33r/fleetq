//! Probes on the daemon: refused while admission is closed, admitted under their own
//! limits, run on a worker thread.
use super::Server;
use crate::{model::*, probe};
use anyhow::{ensure, Context as _, Result};

impl Server {
    pub(super) fn begin_probe(
        &mut self,
        host: Option<String>,
        argv: Vec<String>,
        session: Option<String>,
    ) -> Result<probe::Call> {
        if self.maintenance != MaintenanceMode::Running {
            return Err(MaintenanceError.into());
        }
        ensure!(
            argv.first().is_some_and(|a| !a.is_empty()),
            "a probe needs a command"
        );
        let names = || {
            self.cfg
                .hosts
                .iter()
                .map(|h| h.name.as_str())
                .collect::<Vec<_>>()
                .join(", ")
        };
        let host = match &host {
            Some(name) => self.cfg.hosts.iter().find(|h| &h.name == name),
            None => self.cfg.hosts.iter().find(|h| h.is_local()),
        }
        .cloned()
        .with_context(|| match &host {
            Some(name) => format!("no host named {name}; hosts: {}", names()),
            None => format!("no local host; name one of: {}", names()),
        })?;
        let owner = session.unwrap_or_else(|| "anonymous".into());
        let slot = self.probes.admit(&owner, &host.name)?;
        Ok(probe::Call {
            slot,
            host,
            argv,
            state: self.state.clone(),
            probes: self.probes.clone(),
        })
    }
}
