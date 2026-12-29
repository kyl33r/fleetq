#[cfg(not(any(target_os = "macos", target_os = "linux")))]
compile_error!("fleetq requires macOS or Linux");

use anyhow::{ensure, Context as _, Result};
use base64::Engine;
use clap::{Parser, Subcommand};
use fleetq::{client, config, model::*, native};
use std::{collections::BTreeMap, io::Write, path::PathBuf};

#[derive(Parser)]
#[command(version, about = "Durable local job queues for AI agents")]
struct Cli {
    #[arg(long, global = true)]
    json: bool,
    #[arg(long, global = true)]
    socket: Option<PathBuf>,
    #[command(subcommand)]
    command: Commands,
}
#[derive(Subcommand)]
enum Commands {
    /// Install fleetq for this user: binary in ~/.local/bin, a starter config, the daemon at
    /// login (launchd / systemd), the MCP server for Claude Code and Codex, and optionally the
    /// agents convention in repositories. Idempotent; --uninstall reverses it.
    Setup {
        /// Configuration file (default ~/.config/fleetq/config.toml).
        #[arg(long)]
        config: Option<PathBuf>,
        /// Do not install or remove the login daemon.
        #[arg(long)]
        no_daemon: bool,
        /// Do not register or unregister the MCP server.
        #[arg(long)]
        no_mcp: bool,
        /// Write the fleetq agents convention into this repository's AGENTS.md (and CLAUDE.md
        /// when present). Repeatable.
        #[arg(long = "agents")]
        agents: Vec<PathBuf>,
        #[arg(long)]
        uninstall: bool,
    },
    Server {
        #[arg(long)]
        config: Option<PathBuf>,
        #[arg(long)]
        state_dir: Option<PathBuf>,
        /// Persist maintenance before dispatch; resume explicitly after verification.
        #[arg(long)]
        maintenance: bool,
    },
    Submit {
        #[arg(long)]
        timeout: Option<String>,
        #[arg(long)]
        max_memory: Option<String>,
        /// reserved or shared for this job. Default: the mode of the host it runs on.
        #[arg(long)]
        memory_mode: Option<String>,
        #[arg(long)]
        emergency: bool,
        #[arg(long)]
        /// Block until execution and cleanup finish, then return the job's exit status.
        wait: bool,
        #[arg(long)]
        token: Option<String>,
        #[arg(long, conflicts_with = "argv")]
        shell: Option<String>,
        #[arg(long = "env")]
        env: Vec<String>,
        /// high, normal (default) or low. Order is priority, then FIFO.
        #[arg(long, default_value = "normal")]
        priority: String,
        /// Tag the job; placement rules can match labels. Repeatable.
        #[arg(long = "label")]
        labels: Vec<String>,
        /// Agent session; jobs are cancelled when its heartbeat stops. Default $FLEETQ_SESSION.
        #[arg(long, env = "FLEETQ_SESSION")]
        session: Option<String>,
        /// Keep running if the session expires (queued jobs are still withdrawn).
        #[arg(long)]
        keep: bool,
        /// Fail at once after a watchdog kill instead of retrying at low priority.
        #[arg(long)]
        no_retry: bool,
        /// Stall class: `wait` for work that sits idle on something else, or a class
        /// from [stall_classes]. Default: the first matching rule's class, else `default`.
        #[arg(long)]
        stall_class: Option<String>,
        /// Ship this with the job: a directory (in a git work tree, the files git would
        /// commit now), or a git revision of the repository here. The job starts in an
        /// unpacked copy of it on whichever host it runs on.
        #[arg(long)]
        source: Option<String>,
        #[arg(last = true)]
        argv: Vec<String>,
    },
    /// Check the repository in the current directory by intent (typecheck, lint,
    /// tests:<files>, tests:touched). Prints the job; with --wait, the shaped result.
    Check {
        what: String,
        #[arg(long, default_value = ".")]
        repo: PathBuf,
        #[arg(long)]
        commit: Option<String>,
        #[arg(long, default_value = "normal")]
        priority: String,
        #[arg(long = "label")]
        labels: Vec<String>,
        #[arg(long, env = "FLEETQ_SESSION")]
        session: Option<String>,
        #[arg(long)]
        keep: bool,
        /// Skip the comparison with the base branch.
        #[arg(long)]
        no_baseline: bool,
        /// Run again even if this commit's result is cached (an in-flight run is still joined).
        #[arg(long)]
        fresh: bool,
        /// Run in this named, persistent checkout of the repo (`[repos.lanes]`).
        #[arg(long)]
        lane: Option<String>,
        /// Run as heavy (heavy budget, heavy slots) regardless of the check's class.
        #[arg(long, conflicts_with = "light")]
        heavy: bool,
        /// Run as light regardless of the check's class.
        #[arg(long)]
        light: bool,
        /// Override the check's time limit, e.g. 45m.
        #[arg(long)]
        timeout: Option<String>,
        /// Override the check's memory budget, e.g. 14GiB.
        #[arg(long)]
        mem: Option<String>,
        /// reserved or shared for this check. Default: the mode of the host it runs on.
        #[arg(long)]
        memory_mode: Option<String>,
        #[arg(long)]
        wait: bool,
    },
    /// Replay recent jobs under a candidate configuration's rules; report what would change.
    Simulate {
        #[arg(long)]
        rules: PathBuf,
        #[arg(long)]
        limit: Option<usize>,
    },
    /// A job's shaped result: status, failures (new vs also on base), flaky tests, summary.
    Result {
        id: String,
    },
    /// Why a job is waiting, or where it would run: each pipeline stage per host.
    Explain {
        id: String,
    },
    /// The most recent watchdog kills (timeouts, memory, stalls, OOM), newest last.
    Failures {
        #[arg(long, default_value_t = 10)]
        last: usize,
    },
    /// Keep a session's jobs alive.
    Heartbeat {
        #[arg(long, env = "FLEETQ_SESSION")]
        session: String,
    },
    Status {
        id: String,
    },
    Jobs {
        #[arg(long)]
        all: bool,
    },
    Queues,
    /// Block until a job is terminal, including cleanup. Interrupting the wait leaves the job alive.
    Wait {
        #[arg(required = true, num_args = 1..)]
        ids: Vec<String>,
        /// Return when any selected job is terminal; leaves other jobs running.
        #[arg(long, conflicts_with = "all")]
        any: bool,
        /// Wait for every selected job to be terminal, including cleanup.
        #[arg(long)]
        all: bool,
        /// Bound a set wait (1..30000ms). Omitted: block until its condition is met.
        #[arg(long)]
        wait_ms: Option<u64>,
    },
    Logs {
        id: String,
        #[arg(long)]
        follow: bool,
    },
    /// Cancel one job, or every unfinished job of a session.
    Cancel {
        #[arg(required_unless_present = "session")]
        id: Option<String>,
        #[arg(long, conflicts_with = "id")]
        session: Option<String>,
    },
    Reload,
    /// Close admission and hold queued jobs while active work finishes.
    Drain {
        /// Finish queued jobs as well as active jobs, with admission closed.
        #[arg(long)]
        all: bool,
        /// Block until cleanup finishes and the daemon is safe to restart.
        #[arg(long)]
        wait: bool,
    },
    /// Reopen admission and dispatch after maintenance.
    Resume,
    /// Show persistent maintenance mode and restart readiness.
    Maintenance,
    /// Expose agent tools over MCP stdio (default) or authenticated Streamable HTTP.
    Mcp {
        #[arg(long)]
        http: bool,
        #[arg(long, requires = "http")]
        listen: Option<std::net::SocketAddr>,
        /// Owner-only file containing random bearer tokens, one per line.
        #[arg(long, requires = "http", required_if_eq("http", "true"))]
        token_file: Option<PathBuf>,
        /// Exact Host authority allowed by a reverse proxy; repeat for multiple hosts.
        #[arg(long, requires = "http")]
        allowed_host: Vec<String>,
        /// Trusted Origin with explicit scheme and port. Default rejects every Origin.
        #[arg(long, requires = "http")]
        allowed_origin: Vec<String>,
        /// Acknowledge plaintext HTTP exposure when binding a non-loopback interface.
        #[arg(long, requires = "http")]
        allow_remote_http: bool,
    },
    /// What takes disk on the hosts: lanes, repo caches and job directories, each with
    /// its owner, size, age and whether it is pinned or archived.
    Workspaces {
        /// Only this host.
        #[arg(long)]
        host: Option<String>,
        /// Only workspaces owned by this pane or session.
        #[arg(long)]
        mine: bool,
        #[arg(long, env = "FLEETQ_SESSION")]
        session: Option<String>,
        /// The `pane=` label this caller's jobs carry. Default $FLEETQ_PANE.
        #[arg(long, env = "FLEETQ_PANE")]
        pane: Option<String>,
    },
    /// Keep a workspace: clean refuses it until `unpin`.
    Pin {
        name: String,
        #[arg(long)]
        host: Option<String>,
    },
    Unpin {
        name: String,
        #[arg(long)]
        host: Option<String>,
    },
    /// Free disk. A lane is archived (HEAD, uncommitted changes and untracked files; not
    /// ignored files such as node_modules) and can be restored; a repo cache or job
    /// directory is deleted. Anything in use or pinned is refused. Prints GiB freed.
    Clean {
        /// Workspaces by name (see `fleetq workspaces`). With --purge, also one archive:
        /// `<name>@<stamp>`.
        names: Vec<String>,
        /// Everything this pane or session owns.
        #[arg(long)]
        mine: bool,
        /// Everything unused for this long, e.g. 3d.
        #[arg(long)]
        older_than: Option<String>,
        /// Delete instead of archiving; for an archived workspace, delete its archives.
        #[arg(long)]
        purge: bool,
        #[arg(long)]
        host: Option<String>,
        #[arg(long, env = "FLEETQ_SESSION")]
        session: Option<String>,
        #[arg(long, env = "FLEETQ_PANE")]
        pane: Option<String>,
    },
    /// Rebuild an archived workspace where it was, then rerun the repo's setup.
    Restore {
        /// A workspace (its newest archive), or one archive: `<name>@<stamp>`.
        name: String,
        #[arg(long)]
        host: Option<String>,
        /// Do not rerun the repo's setup steps.
        #[arg(long)]
        no_setup: bool,
    },
    /// The archives on the hosts: name, owner, size and age. Restore one with
    /// `fleetq restore <name>`; delete one with `fleetq clean <name> --purge`.
    Archives {
        #[arg(long)]
        host: Option<String>,
        /// Only archives of this pane's or session's workspaces.
        #[arg(long)]
        mine: bool,
        #[arg(long, env = "FLEETQ_SESSION")]
        session: Option<String>,
        #[arg(long, env = "FLEETQ_PANE")]
        pane: Option<String>,
    },
    /// Run GC now: below a host's `disk_high_water`, evict idle workspaces (caches and
    /// job directories are deleted, lanes archived), keep the archives within their
    /// budget, and write or clear the host's NEEDS-DISK notice. The daemon does this on
    /// its own every `disk_scan_interval`.
    Gc {
        /// Change nothing: report what GC would evict and what it would spare.
        #[arg(long)]
        dry_run: bool,
        #[arg(long)]
        host: Option<String>,
    },
    /// Register the lane directories under a directory fleetq did not make, so GC and
    /// clean can archive them. Nothing is deleted or moved. A lane already registered
    /// keeps its record; a lane in use is registered pinned.
    Adopt {
        /// The directory holding the lanes, on the host (relative to its home, or absolute).
        dir: String,
        /// The configured repo the lanes belong to.
        #[arg(long)]
        repo: String,
        #[arg(long)]
        host: Option<String>,
        /// Register nothing: report what would be adopted.
        #[arg(long)]
        dry_run: bool,
        /// Adopt a directory that is not the repo's `lanes.root`, or that holds the
        /// home directory or the fleetq root.
        #[arg(long)]
        force: bool,
    },
    /// Run a short command on a host now, outside the queue: no job, workspace or
    /// setup. At most 60 s and 256 MiB, output cut at 64 KiB per stream. Prints the
    /// command's output and exits with its status.
    Probe {
        /// A host by name (see `fleetq queues`). Default: the local machine.
        #[arg(long)]
        host: Option<String>,
        /// Whose probe this is, for the per-owner limits. Default $FLEETQ_SESSION.
        #[arg(long, env = "FLEETQ_SESSION")]
        session: Option<String>,
        #[arg(required = true, trailing_var_arg = true, allow_hyphen_values = true)]
        argv: Vec<String>,
    },
    #[command(name = "__remote", hide = true)]
    Remote {
        host: String,
        dir: PathBuf,
    },
    #[command(name = "__probe", hide = true)]
    Facts {
        root: PathBuf,
    },
    #[command(name = "__probe-run", hide = true)]
    ProbeRun,
    #[command(name = "__hold", hide = true)]
    Hold,
    #[command(name = "__disk", hide = true)]
    Disk {
        root: PathBuf,
    },
    #[command(name = "__supervise", hide = true)]
    Supervise {
        dir: PathBuf,
    },
    #[command(name = "__exec", hide = true)]
    Exec {
        dir: PathBuf,
    },
}
/// `explain` for people: the job's state, then each host's verdict and why.
fn explain_text(v: &serde_json::Value) -> String {
    let mut out = format!(
        "{}  {}{}\n",
        v["id"].as_str().unwrap_or("?"),
        v["state"].as_str().unwrap_or("?"),
        v["host"]
            .as_str()
            .map_or(String::new(), |h| format!(" on {h}"))
    );
    if let Some(reason) = v["admit"]["reason"].as_str() {
        out.push_str(&format!("  refused at admission: {reason}\n"));
    }
    for h in v["hosts"].as_array().into_iter().flatten() {
        let name = h["host"].as_str().unwrap_or("?");
        let mut why: Vec<String> = Vec::new();
        if h["filter"]["ok"] == false {
            why.push(h["filter"]["reason"].as_str().unwrap_or("filtered").into());
        }
        for l in h["limits"].as_array().into_iter().flatten() {
            if l["ok"] == false {
                why.push(l["reason"].as_str().unwrap_or("limit").into());
            }
        }
        if let Some(pool) = pool_text(&h["pool"]) {
            why.push(format!(
                "[needs {:.1} GiB; {pool}]",
                h["memory_need_bytes"].as_u64().unwrap_or(0) as f64 / (1u64 << 30) as f64
            ));
        }
        let verdict = if h["can_start_now"] == true {
            "can start now".to_string()
        } else if why.is_empty() {
            "waits behind other work".to_string()
        } else {
            why.join("; ")
        };
        out.push_str(&format!("  {name:<8} {verdict}\n"));
    }
    out
}

/// A shared host's pool in one line: use, expected growth, size, marks, paused jobs.
fn pool_text(pool: &serde_json::Value) -> Option<String> {
    let gib = |v: &serde_json::Value| v.as_u64().unwrap_or(0) as f64 / (1u64 << 30) as f64;
    let percent = |v: &serde_json::Value| v.as_f64().unwrap_or(0.0) * 100.0;
    pool.is_object().then(|| {
        format!(
            "pool {} used + {:.1} growth of {:.1} GiB, marks {:.0}/{:.0}/{:.0}%, pressure {}, {} paused",
            pool["used_bytes"]
                .as_u64()
                .map_or("?".into(), |_| format!("{:.1}", gib(&pool["used_bytes"]))),
            gib(&pool["growth_bytes"]),
            gib(&pool["size_bytes"]),
            percent(&pool["low_water"]),
            percent(&pool["high_water"]),
            percent(&pool["critical"]),
            pool["pressure"].as_str().unwrap_or("?"),
            pool["paused"].as_array().map_or(0, Vec::len),
        )
    })
}

/// Reserved memory against the budget it is reserved from, and per reserving host.
fn reserved_text(queues: &serde_json::Value) -> String {
    let gib = |v: &serde_json::Value| v.as_u64().unwrap_or(0) as f64 / (1u64 << 30) as f64;
    // A daemon before the per-host figures reports only its own memory_cap.
    let budget = queues
        .get("memory_budget_bytes")
        .unwrap_or(&queues["config"]["memory_cap_bytes"]);
    let mut text = format!(
        "reserved memory: {:.1} of {:.1} GiB",
        gib(&queues["reserved_memory_bytes"]),
        gib(budget)
    );
    let hosts: Vec<String> = queues["hosts"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|h| h["memory_cap_bytes"].is_u64())
        .map(|h| {
            format!(
                "{} {:.1} of {:.1}",
                h["name"].as_str().unwrap_or("?"),
                gib(&h["reserved_memory_bytes"]),
                gib(&h["memory_cap_bytes"])
            )
        })
        .collect();
    if !hosts.is_empty() {
        text.push_str(&format!(" ({})", hosts.join(", ")));
    }
    text
}

/// The owners `--mine` stands for: the caller's pane label and its session.
fn mine(mine: bool, session: Option<String>, pane: Option<String>) -> Result<Vec<String>> {
    if !mine {
        return Ok(Vec::new());
    }
    let owners: Vec<String> = pane
        .map(|p| format!("pane={p}"))
        .into_iter()
        .chain(session)
        .collect();
    ensure!(
        !owners.is_empty(),
        "--mine needs --pane (or $FLEETQ_PANE) or --session (or $FLEETQ_SESSION)"
    );
    Ok(owners)
}

fn size_text(bytes: u64) -> String {
    match bytes {
        b if b >= 1 << 30 => format!("{:.2} GiB", b as f64 / (1u64 << 30) as f64),
        b if b >= 1 << 20 => format!("{:.1} MiB", b as f64 / (1u64 << 20) as f64),
        b => format!("{} KiB", b.div_ceil(1024)),
    }
}

fn age_text(ms: u64) -> String {
    match ms / 1000 {
        s if s >= 86_400 => format!("{}d", s / 86_400),
        s if s >= 3600 => format!("{}h", s / 3600),
        s if s >= 60 => format!("{}m", s / 60),
        s => format!("{s}s"),
    }
}

/// A host that could not be asked, on stderr: the listing it is missing from is partial.
fn warn_unreached(v: &serde_json::Value) {
    for h in v["hosts"].as_array().into_iter().flatten() {
        if h["ok"] == false {
            eprintln!(
                "fleetq: {}: {}",
                h["host"].as_str().unwrap_or("?"),
                h["error"].as_str().unwrap_or("?")
            );
        }
    }
}

/// `workspaces` for people: one row per workspace, largest first.
fn workspaces_text(v: &serde_json::Value) -> String {
    let now = wall_ms();
    let mut rows: Vec<&serde_json::Value> =
        v["workspaces"].as_array().into_iter().flatten().collect();
    rows.sort_by_key(|w| std::cmp::Reverse(w["size_bytes"].as_u64().unwrap_or(0)));
    let mut out = format!(
        "{:<8} {:<36} {:<6} {:<18} {:>10} {:>5}  {}\n",
        "HOST", "NAME", "KIND", "OWNER", "SIZE", "AGE", "STATE"
    );
    for w in rows {
        let text = |k: &str| w[k].as_str().unwrap_or("?");
        let mut state = text("state").to_string();
        if w["in_use"] == true {
            state.push_str(", in use");
        }
        if w["pinned"] == true {
            state.push_str(", pinned");
        }
        let size = w["size_bytes"]
            .as_u64()
            .or(w["archive_bytes"].as_u64())
            .map_or("-".to_string(), size_text);
        out.push_str(&format!(
            "{:<8} {:<36} {:<6} {:<18} {:>10} {:>5}  {}\n",
            text("host"),
            text("name"),
            text("kind"),
            text("owner"),
            size,
            age_text(now.saturating_sub(w["last_used_ms"].as_u64().unwrap_or(now))),
            state
        ));
    }
    out
}

/// `gc` for people, per host: the free space, what went (or would), what was spared.
fn gc_text(v: &serde_json::Value) -> String {
    let mut out = String::new();
    let text = |row: &serde_json::Value, k: &str| row[k].as_str().unwrap_or("?").to_string();
    for run in v["gc"].as_array().into_iter().flatten() {
        let bytes = |k: &str| run[k].as_u64().unwrap_or(0);
        out.push_str(&format!(
            "{}: {} free{}, high water {}, floor {}{}\n",
            text(run, "host"),
            size_text(bytes("free_bytes_before")),
            if run["dry_run"] == true {
                " (dry run)"
            } else {
                ""
            },
            size_text(bytes("high_water_bytes")),
            run["floor_bytes"].as_u64().map_or("none".into(), size_text),
            match run["notice"].as_str() {
                Some("none") | None => String::new(),
                Some(n) => format!("; NEEDS-DISK notice: {n}"),
            }
        ));
        for key in ["evicted", "archives_purged"] {
            for r in run[key].as_array().into_iter().flatten() {
                out.push_str(&format!(
                    "  {:<14} {:<40} {}\n",
                    text(r, "action"),
                    text(r, "name"),
                    size_text(r["freed_bytes"].as_u64().unwrap_or(0))
                ));
            }
        }
        for r in run["spared"].as_array().into_iter().flatten() {
            out.push_str(&format!(
                "  {:<14} {:<40} {}\n",
                "spared",
                text(r, "name"),
                text(r, "reason")
            ));
        }
    }
    out
}

/// `archives` for people: one row per archive, oldest first.
fn archives_text(v: &serde_json::Value) -> String {
    let now = wall_ms();
    let mut out = format!(
        "{:<8} {:<48} {:<18} {:>10} {:>5}\n",
        "HOST", "NAME", "OWNER", "SIZE", "AGE"
    );
    for a in v["archives"].as_array().into_iter().flatten() {
        let text = |k: &str| a[k].as_str().unwrap_or("?");
        out.push_str(&format!(
            "{:<8} {:<48} {:<18} {:>10} {:>5}\n",
            text("host"),
            text("name"),
            text("owner"),
            size_text(a["bytes"].as_u64().unwrap_or(0)),
            age_text(now.saturating_sub(a["created_ms"].as_u64().unwrap_or(now)))
        ));
    }
    out
}

/// `adopt` for people: each lane adopted (or that would be), kept or skipped.
fn adopt_text(v: &serde_json::Value) -> String {
    let now = wall_ms();
    let mut out = String::new();
    for d in v["done"].as_array().into_iter().flatten() {
        let host = d["host"].as_str().unwrap_or("?");
        let verb = if d["dry_run"] == true {
            "would adopt"
        } else {
            "adopted"
        };
        for a in d["adopted"].as_array().into_iter().flatten() {
            out.push_str(&format!(
                "{host} {verb} {} (unused {}){}\n",
                a["name"].as_str().unwrap_or("?"),
                age_text(now.saturating_sub(a["last_used_ms"].as_u64().unwrap_or(now))),
                a["pinned_because"]
                    .as_str()
                    .map_or(String::new(), |why| format!(", pinned: {why}"))
            ));
        }
        for (key, what) in [("kept", "name"), ("skipped", "path")] {
            for r in d[key].as_array().into_iter().flatten() {
                out.push_str(&format!(
                    "{host} {key} {}: {}\n",
                    r[what].as_str().unwrap_or("?"),
                    r["reason"].as_str().unwrap_or("?")
                ));
            }
        }
    }
    out
}

/// `clean` for people: what went, what was refused and why, then the total freed.
fn clean_text(v: &serde_json::Value) -> String {
    let mut out = String::new();
    let text = |row: &serde_json::Value, k: &str| row[k].as_str().unwrap_or("?").to_string();
    for c in v["cleaned"].as_array().into_iter().flatten() {
        out.push_str(&format!(
            "{:<8} {:<36} {:<8} freed {}{}\n",
            text(c, "host"),
            text(c, "name"),
            text(c, "action"),
            size_text(c["freed_bytes"].as_u64().unwrap_or(0)),
            c["archive"]
                .as_str()
                .map_or(String::new(), |a| format!("  archives/{a}"))
        ));
        // What went with the working copy and is in no archive.
        for d in c["dropped"].as_array().into_iter().flatten() {
            out.push_str(&format!(
                "{:<8}   dropped: {}\n",
                "",
                d.as_str().unwrap_or("?")
            ));
        }
    }
    for r in v["refused"].as_array().into_iter().flatten() {
        out.push_str(&format!(
            "{:<8} {:<36} refused: {}\n",
            text(r, "host"),
            text(r, "name"),
            text(r, "reason")
        ));
    }
    for n in v["not_found"].as_array().into_iter().flatten() {
        out.push_str(&format!(
            "no workspace named {}\n",
            n.as_str().unwrap_or("?")
        ));
    }
    out.push_str(&format!(
        "freed {:.2} GiB\n",
        v["freed_bytes"].as_u64().unwrap_or(0) as f64 / (1u64 << 30) as f64
    ));
    out
}

fn display(value: &serde_json::Value, json: bool) {
    if json {
        println!("{}", value);
        return;
    }
    if let (Some(id), Some(state)) = (value["id"].as_str(), value["state"].as_str()) {
        println!(
            "{id}  {state}  queue={}  memory={} bytes",
            value["queue"].as_str().unwrap_or("?"),
            value["max_memory_bytes"]
        );
        if value["memory"]["paused"].is_object() {
            println!("  {}", value["summary"].as_str().unwrap_or("paused"));
        }
        if let Some(e) = value.get("estimate").filter(|v| !v.is_null()) {
            let timestamp = |v: &serde_json::Value| {
                v.as_u64()
                    .map(|ms| {
                        humantime::format_rfc3339_millis(
                            std::time::UNIX_EPOCH + std::time::Duration::from_millis(ms),
                        )
                        .to_string()
                    })
                    .unwrap_or_else(|| "unknown".into())
            };
            println!(
                "  estimated finish: {}; budget projection: {}; confidence: {}",
                timestamp(&e["historical"]["finish_at_ms"]),
                timestamp(&e["budget"]["finish_at_ms"]),
                e["confidence"]
            );
        }
        if let Some(o) = value.get("outcome").filter(|v| !v.is_null()) {
            println!(
                "  elapsed={}ms exit={} signal={} peak sampled footprint={} bytes",
                o["elapsed_ms"],
                o["exit_code"],
                o["signal"],
                o["stats"]["peak_sampled_footprint_bytes"]
            );
            if let Some(m) = o["message"].as_str() {
                println!("  {m}");
            }
        }
    } else if let Some(rows) = value["jobs"].as_array() {
        for row in rows {
            let j = &row["job"];
            println!(
                "{}  {:<18} {}ms{}",
                j["id"].as_str().unwrap_or("?"),
                if j["memory"]["paused"].is_object() {
                    "paused"
                } else {
                    j["state"].as_str().unwrap_or("?")
                },
                j["queue_limit_ms"],
                if j["emergency"] == true {
                    " emergency"
                } else {
                    ""
                }
            );
        }
    } else if let Some(rows) = value["ordinary"].as_array() {
        if let Some(m) = value.get("maintenance") {
            println!("maintenance: {} ({})", m["mode"], m["phase"]);
        }
        println!(
            "runners: {}/{}; {}",
            value["active_runners"],
            value["config"]["runners"],
            reserved_text(value)
        );
        if value["power_profile"]["enabled"] == true {
            let p = &value["power_profile"];
            println!(
                "power profile: {} (observed: {})",
                p["state"], p["observed_profile"]
            );
            if let Some(error) = p["last_error"].as_str() {
                println!("power profile warning: {error}");
            }
        }
        for h in value["hosts"].as_array().into_iter().flatten() {
            if let Some(line) = pool_text(&h["pool"]) {
                println!("{}: shared; {line}", h["name"].as_str().unwrap_or("?"));
            }
        }
        for q in rows {
            println!(
                "{}ms: queued={} running={} accepting={}",
                q["limit_ms"], q["queued"], q["running"], q["accepting"]
            );
        }
        println!(
            "emergency: queued={} running={}",
            value["emergency"]["queued"], value["emergency"]["running"]
        );
    } else {
        println!("{}", serde_json::to_string_pretty(value).unwrap());
    }
}
/// How long `clean` and `restore` wait for the hosts: a large lane takes minutes to archive
/// and remove.
const SLOW_DISK: std::time::Duration = std::time::Duration::from_secs(3600);

fn run(cli: Cli, inherited_umask: u32) -> Result<i32> {
    let socket = cli.socket.unwrap_or_else(native::socket_path);
    let pinned_by_command = matches!(cli.command, Commands::Pin { .. });
    let value = match cli.command {
        Commands::Server {
            config,
            state_dir,
            maintenance,
        } => {
            fleetq::server::run(
                config,
                state_dir.unwrap_or_else(native::state_dir),
                socket,
                maintenance,
            )?;
            return Ok(0);
        }
        Commands::Remote { host, dir } => return fleetq::remote::run(&host, &dir),
        Commands::Hold => return fleetq::hooks::hold(),
        Commands::Disk { root } => {
            let call: fleetq::disk::Call =
                serde_json::from_reader(std::io::stdin().lock()).context("registry request")?;
            if matches!(call.op, fleetq::disk::Op::Restore { .. }) {
                // A restored working copy gets the file modes a job's checkout gives it.
                unsafe { libc::umask(0o022) };
            }
            println!("{}", fleetq::disk::run(&root, &call)?);
            return Ok(0);
        }
        Commands::Workspaces {
            host,
            mine: only_mine,
            session,
            pane,
        } => {
            let v = client::rpc(
                &socket,
                Request::Disk {
                    host,
                    action: fleetq::disk::Op::List {
                        owners: mine(only_mine, session, pane)?,
                    },
                },
            )?;
            warn_unreached(&v);
            if !cli.json {
                print!("{}", workspaces_text(&v));
                return Ok(0);
            }
            v
        }
        Commands::Pin { name, host } | Commands::Unpin { name, host } => {
            let pinned = pinned_by_command;
            let v = client::rpc(
                &socket,
                Request::Disk {
                    host,
                    action: fleetq::disk::Op::Pin { name, pinned },
                },
            )?;
            warn_unreached(&v);
            if !cli.json {
                for d in v["done"].as_array().into_iter().flatten() {
                    println!(
                        "{} {} {}",
                        d["host"].as_str().unwrap_or("?"),
                        d["name"].as_str().unwrap_or("?"),
                        if pinned { "pinned" } else { "unpinned" }
                    );
                }
                return Ok(0);
            }
            v
        }
        Commands::Clean {
            names,
            mine: only_mine,
            older_than,
            purge,
            host,
            session,
            pane,
        } => {
            let named = !names.is_empty();
            let action = fleetq::disk::Op::Clean {
                names,
                owners: mine(only_mine, session, pane)?,
                older_than_ms: older_than.as_deref().map(config::duration).transpose()?,
                purge,
            };
            action.validate()?;
            let v = client::rpc_within(&socket, Request::Disk { host, action }, SLOW_DISK)?;
            warn_unreached(&v);
            if cli.json {
                println!("{v}");
            } else {
                print!("{}", clean_text(&v));
            }
            // A workspace asked for by name that stayed is a failure; a sweep that spared
            // what is in use is not.
            let any = |k: &str| v[k].as_array().is_some_and(|a| !a.is_empty());
            return Ok(i32::from(named && (any("refused") || any("not_found"))));
        }
        Commands::Archives {
            host,
            mine: only_mine,
            session,
            pane,
        } => {
            let v = client::rpc(
                &socket,
                Request::Disk {
                    host,
                    action: fleetq::disk::Op::Archives {
                        owners: mine(only_mine, session, pane)?,
                    },
                },
            )?;
            warn_unreached(&v);
            if !cli.json {
                print!("{}", archives_text(&v));
                return Ok(0);
            }
            v
        }
        Commands::Gc { dry_run, host } => {
            let action = fleetq::disk::Op::Gc {
                dry_run,
                scheduled: false,
            };
            let v = client::rpc_within(&socket, Request::Disk { host, action }, SLOW_DISK)?;
            warn_unreached(&v);
            if !cli.json {
                print!("{}", gc_text(&v));
                return Ok(0);
            }
            v
        }
        Commands::Adopt {
            dir,
            repo,
            host,
            dry_run,
            force,
        } => {
            let action = fleetq::disk::Op::Adopt {
                dir,
                repo,
                setup: Vec::new(),
                results: Vec::new(),
                roots: Default::default(),
                dry_run,
                force,
            };
            let v = client::rpc_within(&socket, Request::Disk { host, action }, SLOW_DISK)?;
            warn_unreached(&v);
            if !cli.json {
                print!("{}", adopt_text(&v));
                return Ok(0);
            }
            v
        }
        Commands::Restore {
            name,
            host,
            no_setup,
        } => {
            let v = client::rpc_within(
                &socket,
                Request::Disk {
                    host,
                    action: fleetq::disk::Op::Restore { name, no_setup },
                },
                SLOW_DISK,
            )?;
            warn_unreached(&v);
            let failed = v["hosts"]
                .as_array()
                .is_some_and(|h| h.iter().any(|h| h["ok"] == false));
            if cli.json {
                println!("{v}");
            } else {
                for d in v["done"].as_array().into_iter().flatten() {
                    println!(
                        "{} {} restored to {} at {} ({} files; setup: {})",
                        d["host"].as_str().unwrap_or("?"),
                        d["name"].as_str().unwrap_or("?"),
                        d["path"].as_str().unwrap_or("?"),
                        d["head"].as_str().map_or("?", |h| &h[..h.len().min(9)]),
                        d["files"],
                        d["setup"].as_str().unwrap_or("?")
                    );
                }
            }
            return Ok(i32::from(failed));
        }
        Commands::Setup {
            config,
            no_daemon,
            no_mcp,
            agents,
            uninstall,
        } => {
            let report = fleetq::setup::run(fleetq::setup::Options {
                config,
                daemon: !no_daemon,
                mcp: !no_mcp,
                agents,
                uninstall,
            })?;
            println!("{}", serde_json::to_string(&report)?);
            let failed = report["data"]["steps"]
                .as_array()
                .is_some_and(|s| s.iter().any(|x| x["ok"] == false));
            return Ok(i32::from(failed));
        }
        Commands::Facts { root } => {
            println!("{}", serde_json::to_string(&fleetq::hosts::probe(&root)?)?);
            return Ok(0);
        }
        Commands::ProbeRun => {
            fleetq::probe::main()?;
            return Ok(0);
        }
        Commands::Probe {
            host,
            session,
            argv,
        } => {
            let value = client::rpc_within(
                &socket,
                Request::Probe {
                    host,
                    argv,
                    session,
                },
                fleetq::probe::CLIENT_PATIENCE,
            )?;
            if cli.json {
                display(&value, true);
            } else {
                print!("{}", value["stdout"].as_str().unwrap_or(""));
                eprint!("{}", value["stderr"].as_str().unwrap_or(""));
                for (flag, stream) in [
                    ("stdout_truncated", "stdout"),
                    ("stderr_truncated", "stderr"),
                ] {
                    if value[flag] == true {
                        eprintln!(
                            "fleetq: {stream} cut at {} bytes",
                            fleetq::probe::OUTPUT_CAP
                        );
                    }
                }
                if let Some(message) = value["message"].as_str() {
                    eprintln!("fleetq: {message}");
                }
                std::io::stdout().flush()?;
            }
            // The probe's state and exit code, read as a job's.
            let shaped = serde_json::json!({"state": value["state"], "outcome": {"exit_code": value["exit_code"]}});
            return Ok(client::outcome_exit(&shaped));
        }
        Commands::Supervise { dir } => {
            // Child processes run in the job's cwd, so the directory must not be relative.
            let dir = std::fs::canonicalize(&dir)?;
            fleetq::supervisor::run(&dir)?;
            return Ok(0);
        }
        Commands::Exec { dir } => {
            fleetq::supervisor::exec_job(&dir)?;
            return Ok(0);
        }
        Commands::Mcp {
            http,
            listen,
            token_file,
            allowed_host,
            allowed_origin,
            allow_remote_http,
        } => {
            ensure!(
                !cli.json,
                "--json cannot be used with mcp; stdout is reserved for MCP"
            );
            if http {
                fleetq::mcp_http::run(
                    socket,
                    inherited_umask,
                    fleetq::mcp_http::Options {
                        listen: listen.unwrap_or_else(|| "127.0.0.1:8765".parse().unwrap()),
                        token_file: token_file.context("--token-file is required with --http")?,
                        allowed_hosts: allowed_host,
                        allowed_origins: allowed_origin,
                        allow_remote_http,
                    },
                )?;
            } else {
                fleetq::mcp::run(socket, inherited_umask)?;
            }
            return Ok(0);
        }
        Commands::Submit {
            timeout,
            max_memory,
            memory_mode,
            emergency,
            wait,
            token,
            shell,
            priority,
            labels,
            session,
            keep,
            no_retry,
            stall_class,
            source,
            env,
            argv,
        } => {
            let inherited = client::inherited_env()?;
            let command = if let Some(command) = shell {
                CommandSpec::Shell {
                    command,
                    shell: inherited.get("SHELL").cloned().unwrap_or("/bin/sh".into()),
                }
            } else {
                ensure!(
                    !argv.is_empty(),
                    "provide a command after -- or use --shell"
                );
                CommandSpec::Exec { argv }
            };
            let context = Context {
                command,
                cwd: std::env::current_dir()?
                    .into_os_string()
                    .into_string()
                    .map_err(|_| anyhow::anyhow!("non-UTF8 working directory"))?,
                env: inherited,
                umask: Some(inherited_umask),
            };
            let mut overrides = BTreeMap::new();
            for pair in env {
                let (k, v) = pair.split_once('=').context("--env requires NAME=value")?;
                config::validate_env(k, v)?;
                overrides.insert(k.into(), v.into());
            }
            let token = token.unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
            let value=client::rpc(&socket,Request::Submit{token:token.clone(),context,timeout_ms:timeout.as_deref().map(config::duration).transpose()?,max_memory_bytes:max_memory.as_deref().map(config::bytes).transpose()?,emergency,env_overrides:overrides,priority:parse_priority(&priority)?,labels,session,keep,retry:Some(!no_retry),memory_mode:memory_mode.as_deref().map(fleetq::memory::MemoryMode::parse).transpose()?,stall_class,source})
                .with_context(||format!("submission token {token}; if outcome is unknown, retry the same submission with --token {token}"))?;
            if wait {
                let value = client::wait(&socket, value["id"].as_str().context("missing job id")?)?;
                let code = client::outcome_exit(&value);
                display(&value, cli.json);
                return Ok(code);
            }
            value
        }
        Commands::Status { id } => client::rpc(&socket, Request::Status { id })?,
        Commands::Jobs { all } => client::rpc(
            &socket,
            Request::Jobs {
                all,
                cursor: None,
                limit: None,
            },
        )?,
        Commands::Queues => client::rpc(&socket, Request::Queues {})?,
        Commands::Cancel { id, session } => match (id, session) {
            (Some(id), _) => client::rpc(&socket, Request::Cancel { id })?,
            (None, Some(session)) => client::rpc(&socket, Request::CancelSession { session })?,
            (None, None) => anyhow::bail!("give a job id or --session"),
        },
        Commands::Heartbeat { session } => client::rpc(&socket, Request::Heartbeat { session })?,
        Commands::Explain { id } => {
            let v = client::rpc(&socket, Request::Explain { id })?;
            if !cli.json {
                print!("{}", explain_text(&v));
                return Ok(0);
            }
            v
        }
        Commands::Result { id } => client::rpc(&socket, Request::Result { id })?,
        Commands::Simulate { rules, limit } => client::rpc(
            &socket,
            Request::Simulate {
                config: std::fs::canonicalize(&rules)?
                    .to_string_lossy()
                    .into_owned(),
                limit,
            },
        )?,
        Commands::Check {
            what,
            repo,
            commit,
            priority,
            labels,
            session,
            keep,
            no_baseline,
            fresh,
            lane,
            heavy,
            light,
            timeout,
            mem,
            memory_mode,
            wait,
        } => {
            let repo_path = std::fs::canonicalize(&repo)?
                .into_os_string()
                .into_string()
                .map_err(|_| anyhow::anyhow!("non-UTF8 repository path"))?;
            let job = client::rpc(
                &socket,
                Request::Check {
                    repo_path,
                    commit,
                    what,
                    priority: parse_priority(&priority)?,
                    labels,
                    session,
                    keep,
                    baseline: Some(!no_baseline),
                    fresh,
                    lane,
                    heavy: (heavy || light).then_some(heavy),
                    timeout_ms: timeout.as_deref().map(config::duration).transpose()?,
                    max_memory_bytes: mem.as_deref().map(config::bytes).transpose()?,
                    memory_mode: memory_mode
                        .as_deref()
                        .map(fleetq::memory::MemoryMode::parse)
                        .transpose()?,
                },
            )?;
            if !wait {
                job
            } else {
                let id = job["id"].as_str().context("missing job id")?.to_string();
                let done = client::wait(&socket, &id)?;
                let result = client::rpc_read(&socket, || Request::Result { id: id.clone() })?;
                println!("{}", serde_json::to_string(&result)?);
                return Ok(client::outcome_exit(&done));
            }
        }
        Commands::Failures { last } => {
            client::rpc(&socket, Request::Failures { limit: Some(last) })?
        }
        Commands::Reload => client::rpc(&socket, Request::Reload {})?,
        Commands::Drain { all, wait } => {
            let mut v = client::rpc(&socket, Request::Drain { all })?;
            while wait && v["ready_to_restart"] != true {
                anyhow::ensure!(
                    v["mode"] != "running",
                    "drain was resumed by another client"
                );
                std::thread::sleep(std::time::Duration::from_millis(250));
                v = client::rpc(&socket, Request::Maintenance {})?;
            }
            v
        }
        Commands::Resume => client::rpc(&socket, Request::Resume {})?,
        Commands::Maintenance => client::rpc(&socket, Request::Maintenance {})?,
        Commands::Wait {
            ids,
            any,
            all,
            wait_ms,
        } => {
            if any || all || wait_ms.is_some() {
                let v = fleetq::mcp::wait_many_cli(
                    socket,
                    fleetq::mcp::WaitManyParams {
                        ids,
                        mode: if any {
                            fleetq::wait_set::WaitMode::Any
                        } else {
                            fleetq::wait_set::WaitMode::All
                        },
                        block: wait_ms.is_none(),
                        wait_ms,
                    },
                )?;
                let code = if v["wait_expired"] == true {
                    124
                } else if v["jobs"].as_array().unwrap().iter().any(|j| {
                    fleetq::wait_set::terminal(j).unwrap_or(false) && j["state"] != "succeeded"
                }) {
                    1
                } else {
                    0
                };
                if cli.json {
                    println!("{v}");
                } else {
                    println!(
                        "condition_met={} wait_expired={} completed={} pending={}",
                        v["condition_met"], v["wait_expired"], v["completed_ids"], v["pending_ids"]
                    );
                    for job in v["jobs"].as_array().unwrap() {
                        display(job, false);
                    }
                }
                return Ok(code);
            }
            ensure!(ids.len() == 1, "use --any or --all with multiple job IDs");
            let v = client::wait(&socket, &ids[0])?;
            let code = client::outcome_exit(&v);
            display(&v, cli.json);
            return Ok(code);
        }
        Commands::Logs { id, follow } => {
            let mut offsets = [0u64; 2];
            let mut first = true;
            loop {
                let mut all_terminal = true;
                let mut read_any = false;
                for (i, stream) in ["stdout", "stderr"].iter().enumerate() {
                    let logs = || Request::Logs {
                        id: id.clone(),
                        stream: (*stream).into(),
                        offset: offsets[i],
                        max_bytes: None,
                    };
                    // The first read fails at once (a wrong socket, no daemon).
                    let v = if first {
                        client::rpc(&socket, logs())
                    } else {
                        client::rpc_read(&socket, logs)
                    }?;
                    let bytes = base64::engine::general_purpose::STANDARD
                        .decode(v["data_base64"].as_str().context("missing log data")?)?;
                    offsets[i] = v["next_offset"].as_u64().context("missing log offset")?;
                    read_any |= !bytes.is_empty();
                    all_terminal &= v["terminal"] == true;
                    if cli.json {
                        println!("{v}");
                    } else if i == 0 {
                        std::io::stdout().write_all(&bytes)?;
                    } else {
                        std::io::stderr().write_all(&bytes)?;
                    }
                }
                first = false;
                if !read_any && (!follow || all_terminal) {
                    break;
                }
                if !read_any {
                    std::thread::sleep(std::time::Duration::from_millis(250));
                }
            }
            return Ok(0);
        }
    };
    display(&value, cli.json);
    Ok(0)
}
fn main() {
    // All daemon-created files, SQLite sidecars, and job artifacts start private.
    let inherited_umask = unsafe { libc::umask(0o077) } as u32;
    let cli = Cli::parse();
    // Even startup failures must not put ordinary JSON on the MCP transport.
    let json = cli.json && !matches!(cli.command, Commands::Mcp { .. });
    match run(cli, inherited_umask) {
        Ok(code) => std::process::exit(code),
        Err(e) => {
            if json {
                println!(
                    "{}",
                    serde_json::to_string(&Response::error("client_error", format!("{e:#}")))
                        .unwrap()
                );
            } else {
                eprintln!("fleetq: {e:#}");
            }
            std::process::exit(2);
        }
    }
}

fn parse_priority(s: &str) -> Result<fleetq::model::Priority> {
    serde_json::from_value(serde_json::Value::String(s.into()))
        .map_err(|_| anyhow::anyhow!("--priority must be high, normal or low"))
}
