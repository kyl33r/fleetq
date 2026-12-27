//! Workspace registries: what a job uses on its host, and the client requests (list, pin,
//! clean, restore) that each host's own fleetq answers.

use super::*;
use crate::disk::{Call, LaneUse, Op, Usage};

/// Whether a daemon on `state` runs GC on its own: what `disk_gc` says, and without it
/// only on the standard state directory.
fn gc_scheduled(disk_gc: Option<bool>, state: &Path, standard: &Path) -> bool {
    let real = |p: &Path| std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf());
    disk_gc.unwrap_or_else(|| real(state) == real(standard))
}

/// The answer to the daemon's periodic GC while `disk_gc = false`.
pub const GC_OFF: &str = "disk_gc is off: GC runs only when asked (fleetq gc)";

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
    fn held_on(&self, h: &crate::hosts::HostConfig) -> Vec<String> {
        held_on(&self.jobs, h)
    }
    /// Whether the daemon runs GC on its own: `disk_gc`, or by default only the daemon
    /// on the standard state directory.
    fn gc_scheduled(&self) -> bool {
        gc_scheduled(self.cfg.disk_gc, &self.state, &native::state_dir())
    }
    /// The in-loop half of a registry request: validate it and choose its hosts.
    pub(super) fn begin_disk(&self, host: Option<String>, mut op: Op) -> Result<DiskCall> {
        op.validate()?;
        ensure!(
            !matches!(op, Op::Scan {}),
            "workspaces are scanned in the background"
        );
        ensure!(
            self.gc_scheduled()
                || !matches!(
                    op,
                    Op::Gc {
                        scheduled: true,
                        ..
                    }
                ),
            "{GC_OFF}"
        );
        if let Op::Adopt {
            repo,
            setup,
            results,
            roots,
            ..
        } = &mut op
        {
            let known = self
                .cfg
                .repos
                .iter()
                .find(|r| r.name == *repo)
                .with_context(|| format!("no repo named {repo} in the configuration"))?;
            // What an archive of an adopted lane keeps, and the setup a restore reruns.
            *setup = known.setup.clone();
            *results = known
                .lanes
                .as_ref()
                .map(|l| l.stash.clone())
                .unwrap_or_default();
            // The host checks the directory against the lane roots: it knows its home.
            *roots = self
                .cfg
                .repos
                .iter()
                .filter_map(|r| Some((r.name.clone(), r.lanes.as_ref()?.root.clone())))
                .collect();
        }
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
                    policy: h.disk_policy()?,
                };
                Ok((h.clone(), call))
            })
            .collect::<Result<_>>()?;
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

/// The workspaces on `h` that the daemon's jobs need: the lane, repo cache and directory
/// of each job placed there (the commit is synced into the cache before the host's
/// supervisor holds anything), and on this machine the directory of every job whose logs
/// and results the daemon still serves.
pub(super) fn held_on(jobs: &[Job], h: &crate::hosts::HostConfig) -> Vec<String> {
    jobs.iter()
        .flat_map(|j| {
            let here = j.active() && j.host.as_ref() == Some(&h.name);
            let check = j.check.as_ref().filter(|_| here);
            let lane =
                check.and_then(|c| Some(crate::disk::lane_name(&c.repo_name, c.lane.as_ref()?)));
            let cache = check.map(|c| crate::disk::cache_name(crate::checks::cache_stem(&c.key)));
            // A finished job's directory on its host is kept on purpose when its logs
            // could not be fetched: it stays as long as the daemon knows the job.
            let ran_here = j.host.as_ref() == Some(&h.name);
            // This machine keeps one directory per job. On a remote host each run has
            // its own: the current one, and that of every run the memory pool killed
            // there, which stays with its logs when a later run went to another host.
            let runs: Vec<u32> = if h.is_local() {
                vec![0]
            } else {
                let killed = j.memory.killed_on.iter().zip(0u32..);
                killed
                    .filter(|(host, _)| host.as_ref() == Some(&h.name))
                    .map(|(_, n)| n)
                    .chain(ran_here.then_some(j.memory.killed_on.len() as u32))
                    .collect()
            };
            let dirs = runs
                .into_iter()
                .map(|n| crate::disk::job_name(&crate::remote::run_dir_name(&j.id, n)));
            lane.into_iter()
                .chain(cache)
                .chain(dirs.collect::<Vec<_>>())
        })
        .collect()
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
        Op::Clean { names, .. } => {
            ensure!(!reached.is_empty(), "no host answered: {}", errors());
            // A name is missing only when no host that answered has it.
            let not_found: Vec<&String> = names
                .iter()
                .filter(|n| {
                    reached.iter().all(|(_, v)| {
                        v["not_found"]
                            .as_array()
                            .is_some_and(|a| a.iter().any(|x| x == n.as_str()))
                    })
                })
                .collect();
            let sum = |k: &str| -> u64 { reached.iter().filter_map(|(_, v)| v[k].as_u64()).sum() };
            // A host too old to measure makes the total unknown, never a partial sum.
            let measured = reached
                .iter()
                .all(|(_, v)| v["measured_freed_bytes"].is_u64())
                .then(|| sum("measured_freed_bytes"));
            Ok(
                json!({"cleaned": rows("cleaned"), "refused": rows("refused"),
                "not_found": not_found, "freed_bytes": sum("freed_bytes"),
                "measured_freed_bytes": measured, "archived_bytes": sum("archived_bytes"),
                "hosts": hosts}),
            )
        }
        Op::Gc { .. } => {
            ensure!(!reached.is_empty(), "no host answered: {}", errors());
            let runs: Vec<&Value> = reached.iter().map(|(_, v)| v).collect();
            Ok(json!({"gc": runs, "hosts": hosts}))
        }
        Op::Archives { .. } => Ok(json!({"archives": rows("archives"), "hosts": hosts})),
        Op::Adopt { dir, .. } => {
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
                anyhow::bail!("no directory {dir} on any host asked");
            }
            Ok(json!({"done": done, "hosts": hosts}))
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

    fn clean(names: &[&str]) -> Op {
        Op::Clean {
            names: names.iter().map(|n| n.to_string()).collect(),
            owners: vec![],
            older_than_ms: None,
            purge: false,
        }
    }

    fn check_job(id: &str, state: JobState, host: Option<&str>, lane: Option<&str>) -> Job {
        Job {
            id: id.into(),
            sequence: 1,
            state,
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
            priority: Default::default(),
            labels: Vec::new(),
            session: None,
            keep: false,
            attempt: 1,
            max_attempts: 1,
            history: Vec::new(),
            kind: None,
            repo: None,
            host: host.map(String::from),
            pin_host: None,
            check: Some(CheckMeta {
                key: "0123456789abcdef-lane-x".into(),
                repo_name: "om".into(),
                repo_path: String::new(),
                commit: "c0".into(),
                tree: "t0".into(),
                check: "run".into(),
                files: Vec::new(),
                parser: Default::default(),
                want_baseline: false,
                baseline_commit: None,
                baseline: None,
                for_job: None,
                rerun: None,
                failed_in: None,
                lane: lane.map(String::from),
            }),
            helper_pid: None,
            helper_token: None,
            memory: Default::default(),
        }
    }

    #[test]
    fn a_placed_job_holds_its_lane_cache_and_directory_on_its_host() {
        let jobs = [
            check_job("run", JobState::Starting, Some("mini"), Some("arena")),
            check_job("done", JobState::Succeeded, Some("mini"), Some("old")),
            check_job("wait", JobState::Queued, None, Some("later")),
        ];
        let mut mini = crate::hosts::HostConfig::local("mini", 1);
        mini.ssh = Some("mini-host".into());
        // A finished job's directory stays too: it is kept on the host when its logs
        // could not be fetched.
        assert_eq!(
            held_on(&jobs, &mini),
            ["om/arena", "cache/0123456789abcdef", "job/run", "job/done"]
        );
        // This machine also keeps the directory of every job it still serves.
        let here = crate::hosts::HostConfig::local("here", 1);
        assert_eq!(held_on(&jobs, &here), ["job/run", "job/done", "job/wait"]);
        // A run after a kill by the memory pool has its own directory on its host. It
        // is held under that name, with the killed run's directory beside it.
        let mut rerun = check_job("run", JobState::Running, Some("mini"), None);
        rerun.memory.pool_requeues = 2;
        rerun.memory.killed_on = vec![Some("mini".into()), Some("emu".into())];
        let held = held_on(std::slice::from_ref(&rerun), &mini);
        assert_eq!(held[held.len() - 2..], ["job/run", "job/run.rerun-2"]);
        // The second run was killed on another host: its directory there is held too,
        // though the job runs here now.
        let mut emu = crate::hosts::HostConfig::local("emu", 1);
        emu.ssh = Some("emu-host".into());
        assert_eq!(
            held_on(std::slice::from_ref(&rerun), &emu),
            ["job/run.rerun-1"]
        );
        assert_eq!(held_on(&[rerun], &here), ["job/run"]);
    }

    #[test]
    fn only_the_daemon_on_its_standard_state_directory_runs_gc_unless_told() {
        let tmp = tempfile::tempdir().unwrap();
        let (standard, dev) = (tmp.path().join("state"), tmp.path().join("dev"));
        std::fs::create_dir_all(&standard).unwrap();
        std::fs::create_dir_all(&dev).unwrap();
        assert!(gc_scheduled(None, &standard.join("../state"), &standard));
        assert!(!gc_scheduled(None, &dev, &standard));
        // The key decides when it is set, either way.
        assert!(gc_scheduled(Some(true), &dev, &standard));
        assert!(!gc_scheduled(Some(false), &standard, &standard));
    }

    #[test]
    fn a_name_is_missing_only_when_no_host_has_it() {
        let merged = merge(
            &clean(&["om/a", "om/b"]),
            vec![
                (
                    "mini".into(),
                    Ok(json!({"cleaned": [{"name": "om/a", "freed_bytes": 5}],
                    "refused": [], "not_found": ["om/b"], "freed_bytes": 5})),
                ),
                (
                    "emu".into(),
                    Ok(json!({"cleaned": [], "refused": [],
                    "not_found": ["om/a", "om/b"], "freed_bytes": 0})),
                ),
                ("far".into(), Err(anyhow::anyhow!("ssh: no route"))),
            ],
        )
        .unwrap();
        assert_eq!(merged["not_found"], json!(["om/b"]));
        assert_eq!(merged["cleaned"][0]["host"], "mini");
        assert_eq!(merged["freed_bytes"], 5);
        assert_eq!(
            merged["measured_freed_bytes"],
            json!(null),
            "emu reports no measure"
        );
        assert_eq!(merged["hosts"][2]["error"], "ssh: no route");
    }

    #[test]
    fn clean_totals_add_measured_and_archived_bytes_across_hosts() {
        let host = |freed: u64, measured: u64, archived: u64| {
            Ok(
                json!({"cleaned": [], "refused": [], "not_found": [], "freed_bytes": freed,
                "measured_freed_bytes": measured, "archived_bytes": archived}),
            )
        };
        let merged = merge(
            &clean(&[]),
            vec![
                ("mini".into(), host(40, 3, 10)),
                ("emu".into(), host(2, 2, 0)),
            ],
        )
        .unwrap();
        assert_eq!(merged["freed_bytes"], 42);
        assert_eq!(merged["measured_freed_bytes"], 5);
        assert_eq!(merged["archived_bytes"], 10);
    }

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
