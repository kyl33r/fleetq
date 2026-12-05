//! `fleetq setup`: install fleetq for this user. Copies the binary to ~/.local/bin, writes a
//! starter configuration, starts the daemon at login (launchd on macOS, a systemd user unit
//! on Linux), registers the MCP server with Claude Code and Codex, and optionally writes the
//! agents convention into a repository's AGENTS.md / CLAUDE.md. Every step is idempotent;
//! `--uninstall` reverses them (configuration and state are kept).

use anyhow::{bail, Context, Result};
use serde_json::{json, Value};
use std::{
    path::{Path, PathBuf},
    process::Command,
};

pub const LAUNCHD_LABEL: &str = "dev.fleetq.daemon";
const BLOCK_BEGIN: &str = "<!-- fleetq:begin -->";
const BLOCK_END: &str = "<!-- fleetq:end -->";

pub struct Options {
    pub config: Option<PathBuf>,
    pub daemon: bool,
    pub mcp: bool,
    pub agents: Vec<PathBuf>,
    pub uninstall: bool,
}

fn home() -> Result<PathBuf> {
    std::env::var_os("HOME")
        .map(PathBuf::from)
        .context("HOME is not set")
}

pub fn default_config() -> Result<PathBuf> {
    Ok(home()?.join(".config/fleetq/config.toml"))
}

/// What `fleetq setup` did, step by step, as one JSON object.
pub fn run(opts: Options) -> Result<Value> {
    let mut steps = Vec::new();
    let bin = home()?.join(".local/bin/fleetq");
    let config = match opts.config {
        Some(c) => c,
        None => default_config()?,
    };
    if opts.uninstall {
        if opts.daemon {
            steps.push(step("daemon", remove_daemon()));
        }
        if opts.mcp {
            steps.push(step("mcp", remove_mcp()));
        }
        for repo in &opts.agents {
            steps.push(step("agents", remove_agents_block(repo)));
        }
        return Ok(summary("uninstalled", steps, &bin, &config));
    }
    steps.push(step("binary", install_binary(&bin)));
    steps.push(step("config", write_starter_config(&config)));
    if opts.daemon {
        steps.push(step("daemon", install_daemon(&bin, &config)));
    }
    if opts.mcp {
        steps.push(step("mcp", install_mcp(&bin)));
    }
    for repo in &opts.agents {
        steps.push(step("agents", write_agents_block(repo)));
    }
    Ok(summary("installed", steps, &bin, &config))
}

fn step(name: &str, r: Result<String>) -> Value {
    match r {
        Ok(detail) => json!({"step": name, "ok": true, "detail": detail}),
        Err(e) => json!({"step": name, "ok": false, "detail": format!("{e:#}")}),
    }
}

fn summary(what: &str, steps: Vec<Value>, bin: &Path, config: &Path) -> Value {
    let failed: Vec<&str> = steps
        .iter()
        .filter(|s| s["ok"] == false)
        .filter_map(|s| s["step"].as_str())
        .collect();
    let line = if failed.is_empty() {
        format!(
            "fleetq {what}: {}",
            steps
                .iter()
                .filter_map(|s| s["step"].as_str())
                .collect::<Vec<_>>()
                .join(", ")
        )
    } else {
        format!("fleetq {what} with problems in: {}", failed.join(", "))
    };
    json!({"v": 1, "kind": "setup", "data": {"binary": bin, "config": config, "steps": steps},
           "summary": line,
           "guidance": if failed.is_empty() { "edit the config's [[hosts]] and [[repos]], then `fleetq reload`" } else { "see the failed steps' detail" }})
}

fn install_binary(target: &Path) -> Result<String> {
    let me = std::env::current_exe()?;
    if same_file(&me, target) {
        return Ok(format!("already {}", target.display()));
    }
    std::fs::create_dir_all(target.parent().unwrap())?;
    // Copy to a temporary name and rename, so a running daemon's binary is replaced atomically.
    let tmp = target.with_extension("new");
    std::fs::copy(&me, &tmp).with_context(|| format!("copy to {}", tmp.display()))?;
    std::fs::rename(&tmp, target)?;
    Ok(format!("copied to {}", target.display()))
}

fn same_file(a: &Path, b: &Path) -> bool {
    match (std::fs::canonicalize(a), std::fs::canonicalize(b)) {
        (Ok(a), Ok(b)) => a == b,
        _ => false,
    }
}

pub const STARTER_CONFIG: &str = r#"# fleetq configuration. Reload after editing: `fleetq reload`.
# Full reference: https://github.com/kyl33r/fleetq#configuration-reference
queues = ["1m", "10m", "30m", "45m"]
default_timeout = "30m"
max_pending = 8

# Hosts. Without [[hosts]], jobs run on this machine. A host with `ssh` runs jobs there
# (install fleetq on it first; no daemon needed there).
# [[hosts]]
# name = "build-box"
# ssh = "me@build-box"
# bin = "~/.local/bin/fleetq"
# runners = 3
# heavy_runners = 1

# Repositories and what their checks run (see examples/fleet.toml).
# [[repos]]
# name = "web"
# match = "github.com/acme/web"
# setup = ["bun install --frozen-lockfile"]
# [repos.checks.typecheck]
# run = "bun run typecheck"
# parser = "tsc"
# heavy = true
"#;

fn write_starter_config(path: &Path) -> Result<String> {
    if path.exists() {
        // Validate what is there, but never overwrite it.
        crate::config::Config::load(Some(path)).context("existing configuration is invalid")?;
        return Ok(format!("kept {}", path.display()));
    }
    std::fs::create_dir_all(path.parent().unwrap())?;
    std::fs::write(path, STARTER_CONFIG)?;
    Ok(format!("wrote {}", path.display()))
}

fn run_cmd(cmd: &mut Command) -> Result<String> {
    let out = cmd.output().with_context(|| format!("run {cmd:?}"))?;
    if !out.status.success() {
        bail!("{cmd:?}: {}", String::from_utf8_lossy(&out.stderr).trim());
    }
    Ok(String::from_utf8_lossy(&out.stdout).trim().to_string())
}

fn uid() -> u32 {
    // SAFETY: getuid has no arguments or memory effects.
    unsafe { libc::getuid() }
}

/// The launchd agent: starts the daemon at login and restarts it if it exits.
pub fn launchd_plist(bin: &Path, config: &Path, logs: &Path) -> String {
    let path = format!(
        "{}:/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin",
        bin.parent().unwrap().display()
    );
    format!(
        r#"<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key><string>{LAUNCHD_LABEL}</string>
  <key>ProgramArguments</key>
  <array>
    <string>{bin}</string>
    <string>server</string>
    <string>--config</string>
    <string>{config}</string>
  </array>
  <key>EnvironmentVariables</key>
  <dict><key>PATH</key><string>{path}</string></dict>
  <key>RunAtLoad</key><true/>
  <key>KeepAlive</key><true/>
  <key>ProcessType</key><string>Background</string>
  <key>StandardOutPath</key><string>{logs}/daemon.log</string>
  <key>StandardErrorPath</key><string>{logs}/daemon.log</string>
</dict>
</plist>
"#,
        bin = xml(&bin.display().to_string()),
        config = xml(&config.display().to_string()),
        logs = xml(&logs.display().to_string()),
    )
}

fn xml(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

/// The systemd user unit for Linux.
pub fn systemd_unit(bin: &Path, config: &Path) -> String {
    format!(
        "[Unit]\nDescription=fleetq: one work queue for a fleet of coding agents\n\n\
         [Service]\nExecStart={} server --config {}\nRestart=always\nRestartSec=2\n\n\
         [Install]\nWantedBy=default.target\n",
        bin.display(),
        config.display()
    )
}

fn install_daemon(bin: &Path, config: &Path) -> Result<String> {
    if cfg!(target_os = "macos") {
        let plist = home()?.join(format!("Library/LaunchAgents/{LAUNCHD_LABEL}.plist"));
        let logs = home()?.join("Library/Logs/fleetq");
        std::fs::create_dir_all(&logs)?;
        std::fs::create_dir_all(plist.parent().unwrap())?;
        std::fs::write(&plist, launchd_plist(bin, config, &logs))?;
        let domain = format!("gui/{}", uid());
        // Replace a running instance so it picks up the new binary and arguments.
        let _ = Command::new("launchctl")
            .args(["bootout", &format!("{domain}/{LAUNCHD_LABEL}")])
            .output();
        run_cmd(
            Command::new("launchctl")
                .args(["bootstrap", &domain])
                .arg(&plist),
        )?;
        Ok(format!(
            "launchd agent {LAUNCHD_LABEL} ({}), starts at login",
            plist.display()
        ))
    } else {
        let unit = home()?.join(".config/systemd/user/fleetq.service");
        std::fs::create_dir_all(unit.parent().unwrap())?;
        std::fs::write(&unit, systemd_unit(bin, config))?;
        run_cmd(Command::new("systemctl").args(["--user", "daemon-reload"]))?;
        run_cmd(Command::new("systemctl").args(["--user", "enable", "--now", "fleetq.service"]))?;
        Ok(format!(
            "systemd user unit {}, starts at login",
            unit.display()
        ))
    }
}

fn remove_daemon() -> Result<String> {
    if cfg!(target_os = "macos") {
        let plist = home()?.join(format!("Library/LaunchAgents/{LAUNCHD_LABEL}.plist"));
        let _ = Command::new("launchctl")
            .args(["bootout", &format!("gui/{}/{LAUNCHD_LABEL}", uid())])
            .output();
        let _ = std::fs::remove_file(&plist);
        Ok(format!("removed {}", plist.display()))
    } else {
        let _ = Command::new("systemctl")
            .args(["--user", "disable", "--now", "fleetq.service"])
            .output();
        let unit = home()?.join(".config/systemd/user/fleetq.service");
        let _ = std::fs::remove_file(&unit);
        Ok(format!("removed {}", unit.display()))
    }
}

fn which(cmd: &str) -> bool {
    Command::new("sh")
        .args(["-c", &format!("command -v {cmd} >/dev/null 2>&1")])
        .status()
        .is_ok_and(|s| s.success())
}

const CODEX_BEGIN: &str = "# fleetq:begin";
const CODEX_END: &str = "# fleetq:end";

fn install_mcp(bin: &Path) -> Result<String> {
    let mut done = Vec::new();
    if which("claude") {
        let _ = Command::new("claude")
            .args(["mcp", "remove", "--scope", "user", "fleetq"])
            .output();
        run_cmd(
            Command::new("claude")
                .args(["mcp", "add", "--scope", "user", "fleetq", "--"])
                .arg(bin)
                .arg("mcp"),
        )?;
        done.push("Claude Code (user scope)");
    }
    let codex = home()?.join(".codex/config.toml");
    if codex.parent().is_some_and(|p| p.is_dir()) {
        let existing = std::fs::read_to_string(&codex).unwrap_or_default();
        let block = format!(
            "{CODEX_BEGIN}\n[mcp_servers.fleetq]\ncommand = \"{}\"\nargs = [\"mcp\"]\n{CODEX_END}\n",
            bin.display()
        );
        std::fs::write(
            &codex,
            replace_block(&existing, CODEX_BEGIN, CODEX_END, &block),
        )?;
        done.push("Codex");
    }
    if done.is_empty() {
        return Ok(
            "no Claude Code or Codex found; add `fleetq mcp` (stdio) to your agent's MCP servers"
                .into(),
        );
    }
    Ok(format!("registered with {}", done.join(" and ")))
}

fn remove_mcp() -> Result<String> {
    if which("claude") {
        let _ = Command::new("claude")
            .args(["mcp", "remove", "--scope", "user", "fleetq"])
            .output();
    }
    let codex = home()?.join(".codex/config.toml");
    if let Ok(existing) = std::fs::read_to_string(&codex) {
        std::fs::write(&codex, replace_block(&existing, CODEX_BEGIN, CODEX_END, ""))?;
    }
    Ok("unregistered".into())
}

/// The agents convention: what every agent working in a repository should know.
pub const AGENTS_BLOCK: &str = r#"## Heavy work runs through fleetq

This machine is for editing, not for heavy checks. Typecheck, lint, test suites and builds
run on the fleet through fleetq, which queues them by priority, places them on a host with
room, and returns a compact result.

- Check by intent: `fleetq check typecheck --wait` (or the MCP tool `fleetq_check`). Other
  intents: `lint`, `tests:<file,file>`, `tests:touched`, `run:<command>`.
- Do not wait idle: without `--wait` you get a handle with queue position and ETA. Do other
  work, then `fleetq wait <id>` and `fleetq result <id>`.
- Read the result, not the log: failures come with their first lines and are marked `new`
  or `also_on_base`. Fix the new ones; the others predate your change.
- Priority: `--priority high` only when a human is waiting on this result; `low` for
  audits and exploration. Never resubmit a queued check; the same commit and check
  return the cached result or join the running job.
- Work that needs credentials or pushes: label it (`--label push`); the rules pin it to
  the host allowed to do it.
"#;

fn agents_files(repo: &Path) -> Vec<PathBuf> {
    let mut files = vec![repo.join("AGENTS.md")];
    if repo.join("CLAUDE.md").exists() {
        files.push(repo.join("CLAUDE.md"));
    }
    files
}

fn write_agents_block(repo: &Path) -> Result<String> {
    if !repo.is_dir() {
        bail!("{} is not a directory", repo.display());
    }
    let block = format!("{BLOCK_BEGIN}\n{AGENTS_BLOCK}{BLOCK_END}\n");
    let mut written = Vec::new();
    for f in agents_files(repo) {
        let existing = std::fs::read_to_string(&f).unwrap_or_default();
        std::fs::write(&f, replace_block(&existing, BLOCK_BEGIN, BLOCK_END, &block))?;
        written.push(f.display().to_string());
    }
    Ok(format!("wrote the fleetq block to {}", written.join(", ")))
}

fn remove_agents_block(repo: &Path) -> Result<String> {
    for f in agents_files(repo) {
        if let Ok(existing) = std::fs::read_to_string(&f) {
            std::fs::write(&f, replace_block(&existing, BLOCK_BEGIN, BLOCK_END, ""))?;
        }
    }
    Ok(format!("removed the fleetq block from {}", repo.display()))
}

/// Replace the text between `begin` and `end` markers (inclusive) with `block`, or append
/// `block` when there are no markers. An empty `block` removes the marked section.
pub fn replace_block(existing: &str, begin: &str, end: &str, block: &str) -> String {
    if let (Some(b), Some(e)) = (existing.find(begin), existing.find(end)) {
        if b < e {
            let after = &existing[e + end.len()..];
            let after = after.strip_prefix('\n').unwrap_or(after);
            return format!("{}{block}{after}", &existing[..b]);
        }
    }
    if block.is_empty() {
        return existing.to_string();
    }
    let mut out = existing.to_string();
    if !out.is_empty() && !out.ends_with("\n\n") {
        out.push_str(if out.ends_with('\n') { "\n" } else { "\n\n" });
    }
    out.push_str(block);
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn marked_blocks_are_appended_replaced_and_removed() {
        let b1 = format!("{BLOCK_BEGIN}\none\n{BLOCK_END}\n");
        let b2 = format!("{BLOCK_BEGIN}\ntwo\n{BLOCK_END}\n");
        let start = "# Repo\n\nRules.\n";
        let once = replace_block(start, BLOCK_BEGIN, BLOCK_END, &b1);
        assert_eq!(once, format!("# Repo\n\nRules.\n\n{b1}"));
        let twice = replace_block(&once, BLOCK_BEGIN, BLOCK_END, &b2);
        assert_eq!(
            twice,
            format!("# Repo\n\nRules.\n\n{b2}"),
            "replaced, not duplicated"
        );
        let removed = replace_block(&twice, BLOCK_BEGIN, BLOCK_END, "");
        assert_eq!(removed, "# Repo\n\nRules.\n\n");
        assert_eq!(replace_block("", BLOCK_BEGIN, BLOCK_END, &b1), b1);
    }

    #[test]
    fn agents_block_writes_agents_md_and_existing_claude_md() {
        let dir = tempfile::tempdir().unwrap();
        std::fs::write(dir.path().join("CLAUDE.md"), "# Notes\n").unwrap();
        write_agents_block(dir.path()).unwrap();
        write_agents_block(dir.path()).unwrap();
        for f in ["AGENTS.md", "CLAUDE.md"] {
            let text = std::fs::read_to_string(dir.path().join(f)).unwrap();
            assert_eq!(text.matches(BLOCK_BEGIN).count(), 1, "{f}");
            assert!(text.contains("fleetq check typecheck"), "{f}");
        }
        remove_agents_block(dir.path()).unwrap();
        assert!(!std::fs::read_to_string(dir.path().join("CLAUDE.md"))
            .unwrap()
            .contains(BLOCK_BEGIN));
    }

    #[test]
    fn service_files_name_the_binary_and_config() {
        let p = launchd_plist(
            Path::new("/u/.local/bin/fleetq"),
            Path::new("/u/.config/fleetq/config.toml"),
            Path::new("/u/Library/Logs/fleetq"),
        );
        assert!(
            p.contains("<string>/u/.local/bin/fleetq</string>")
                && p.contains("<key>KeepAlive</key><true/>")
        );
        assert!(p.contains("<key>RunAtLoad</key><true/>") && p.contains(LAUNCHD_LABEL));
        let u = systemd_unit(Path::new("/u/.local/bin/fleetq"), Path::new("/u/c.toml"));
        assert!(
            u.contains("ExecStart=/u/.local/bin/fleetq server --config /u/c.toml")
                && u.contains("Restart=always")
        );
    }

    #[test]
    fn the_starter_config_is_valid() {
        let raw: crate::config::FileConfig = toml::from_str(STARTER_CONFIG).unwrap();
        crate::config::Config::resolve(raw, 4, 8 << 30).unwrap();
    }
}
