//! Workspace registries: what a job uses on its host, and the client requests (list, pin,
//! clean, restore) that each host's own fleetq answers.

use super::*;
use crate::disk::{Call, LaneUse, Op, Usage};

/// A registry request with the hosts it goes to, ready to run off the loop.
pub(super) struct DiskCall {
    op: Op,
    targets: Vec<(crate::hosts::HostConfig, Call)>,
    state: PathBuf,
}

impl Server {
    /// What `j` uses on its host: its owner, and its lane when it runs in one.
    pub(super) fn usage(&self, j: &Job) -> Usage {
        let lane = j.check.as_ref().and_then(|c| {
            let lane = c.lane.as_ref()?;
            let repo = self.cfg.repos.iter().find(|r| r.name == c.repo_name)?;
            let lanes = repo.lanes.as_ref()?;
            Some(LaneUse {
                name: crate::disk::lane_name(&c.repo_name, lane),
                root: lanes.root.clone(),
                dir: lane.clone(),
                setup: repo.setup.clone(),
                results: lanes.stash.clone(),
            })
        });
        Usage {
            owner: crate::disk::owner_of(&j.labels, j.session.as_deref()),
            repo: j.repo.clone(),
            lane,
        }
    }
    /// The workspaces on `h` that jobs of this daemon need: the lane and directory of
    /// each job placed there (its supervisor may not hold them yet), and on this machine
    /// the directory of every job whose logs and results the daemon still serves.
    fn held_on(&self, h: &crate::hosts::HostConfig) -> Vec<String> {
        self.jobs
            .iter()
            .flat_map(|j| {
                let here = j.active() && j.host.as_ref() == Some(&h.name);
                let lane = j
                    .check
                    .as_ref()
                    .filter(|_| here)
                    .and_then(|c| Some(crate::disk::lane_name(&c.repo_name, c.lane.as_ref()?)));
                let dir = (here || h.is_local()).then(|| crate::disk::job_name(&j.id));
                lane.into_iter().chain(dir)
            })
            .collect()
    }
    /// The in-loop half of a registry request: validate it and choose its hosts.
    pub(super) fn begin_disk(&self, host: Option<String>, op: Op) -> Result<DiskCall> {
        op.validate()?;
        ensure!(
            !matches!(op, Op::Scan {}),
            "workspaces are scanned in the background"
        );
        let targets: Vec<_> = self
            .cfg
            .hosts
            .iter()
            .filter(|h| host.as_ref().is_none_or(|name| *name == h.name))
            .map(|h| {
                let call = Call {
                    op: op.clone(),
                    held: self.held_on(h),
                    env: h.env.clone(),
                };
                (h.clone(), call)
            })
            .collect();
        ensure!(
            !targets.is_empty(),
            "no host named {}",
            host.unwrap_or_default()
        );
        Ok(DiskCall {
            op,
            targets,
            state: self.state.clone(),
        })
    }
}

/// Ask every target host at once and merge the answers. Blocks on ssh: never on the loop.
pub(super) fn run_disk(call: DiskCall) -> Result<Value> {
    let answers: Vec<(String, Result<Value>)> = std::thread::scope(|scope| {
        let asked: Vec<_> = call
            .targets
            .iter()
            .map(|(host, request)| {
                let state = &call.state;
                (
                    host.name.clone(),
                    scope.spawn(move || crate::remote::disk(host, state, request)),
                )
            })
            .collect();
        asked
            .into_iter()
            .map(|(name, handle)| {
                let answer = handle
                    .join()
                    .unwrap_or_else(|_| Err(anyhow::anyhow!("the request to the host panicked")));
                (name, answer)
            })
            .collect()
    });
    merge(&call.op, answers)
}

/// One reply from the hosts' answers. A host that could not be asked is listed under
/// `hosts` with its error; the request fails only when nothing was done anywhere.
fn merge(op: &Op, answers: Vec<(String, Result<Value>)>) -> Result<Value> {
    let mut hosts = Vec::new();
    let mut reached = Vec::new();
    for (host, answer) in answers {
        match answer {
            Ok(v) => {
                hosts.push(json!({"host": host, "ok": true}));
                reached.push((host, v));
            }
            Err(e) => hosts.push(json!({"host": host, "ok": false, "error": format!("{e:#}")})),
        }
    }
    let errors = || {
        hosts
            .iter()
            .filter(|h| h["ok"] == false)
            .map(|h| {
                format!(
                    "{}: {}",
                    h["host"].as_str().unwrap_or("?"),
                    h["error"].as_str().unwrap_or("?")
                )
            })
            .collect::<Vec<_>>()
            .join("; ")
    };
    // Every row a host answered with, tagged with the host.
    let rows = |key: &str| -> Vec<Value> {
        reached
            .iter()
            .flat_map(|(host, v)| {
                v[key]
                    .as_array()
                    .cloned()
                    .unwrap_or_default()
                    .into_iter()
                    .map(move |mut row| {
                        row["host"] = json!(host);
                        row
                    })
            })
            .collect()
    };
    match op {
        Op::List { .. } | Op::Scan {} => {
            Ok(json!({"workspaces": rows("workspaces"), "hosts": hosts}))
        }
        Op::Pin { name, .. } | Op::Restore { name, .. } => {
            let done: Vec<Value> = reached
                .iter()
                .filter(|(_, v)| v.get("not_found").is_none())
                .map(|(host, v)| {
                    let mut row = v.clone();
                    row["host"] = json!(host);
                    row
                })
                .collect();
            if done.is_empty() {
                let failed = errors();
                ensure!(failed.is_empty(), "{failed}");
                anyhow::bail!(
                    "no {} named {name} on {}",
                    if matches!(op, Op::Restore { .. }) {
                        "archive of a workspace"
                    } else {
                        "workspace"
                    },
                    reached
                        .iter()
                        .map(|(h, _)| h.as_str())
                        .collect::<Vec<_>>()
                        .join(", ")
                );
            }
            Ok(json!({"done": done, "hosts": hosts}))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_named_request_fails_when_no_host_has_the_workspace() {
        let pin = Op::Pin {
            name: "om/a".into(),
            pinned: true,
        };
        let missing = || Ok(json!({"not_found": "om/a"}));
        let e = merge(
            &pin,
            vec![("mini".into(), missing()), ("emu".into(), missing())],
        )
        .unwrap_err();
        assert_eq!(e.to_string(), "no workspace named om/a on mini, emu");
        let done = merge(
            &pin,
            vec![
                ("mini".into(), missing()),
                ("emu".into(), Ok(json!({"name": "om/a", "pinned": true}))),
            ],
        )
        .unwrap();
        assert_eq!(
            done["done"],
            json!([{"name": "om/a", "pinned": true, "host": "emu"}])
        );
        let e = merge(
            &pin,
            vec![("mini".into(), Err(anyhow::anyhow!("ssh: no route")))],
        )
        .unwrap_err();
        assert_eq!(e.to_string(), "mini: ssh: no route");
    }
}
