//! Running a job on a remote host over plain ssh.
//!
//! The daemon runs a remote job under an ordinary local supervisor whose command is
//! `jobq __remote`. This helper uploads the job's spec, starts `jobq __supervise` on the
//! host through `ssh -T` (the remote supervisor enforces the job's timeout, memory cap and
//! stall watchdog there), relays cancellation, then fetches the remote result and logs.
//! The logs are replayed on the helper's own stdout/stderr, so the local job directory
//! holds the job's output; the remote outcome is saved as `remote-result.json` for the
//! daemon. Killing the local tree drops the ssh connection, and the remote supervisor
//! then interrupts and cleans up its own tree: no remote daemon, no inbound ports.

use crate::{hosts::shell_word, hosts::HostConfig, model::RunSpec};
use anyhow::{bail, ensure, Context, Result};
use std::{
    io::{Read, Write},
    path::Path,
    process::{Command, Stdio},
    sync::{
        atomic::{AtomicBool, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};

/// Names whose caller-side values mean nothing on another machine; the remote's own
/// login values replace them.
const HOST_LOCAL_ENV: &[&str] = &["PATH", "HOME", "USER", "LOGNAME", "SHELL", "TMPDIR"];

pub const REMOTE_SPEC: &str = "remote-spec.json";
pub const REMOTE_RESULT: &str = "remote-result.json";

fn ssh(host: &HostConfig, remote_command: &str) -> Result<Command> {
    let mut cmd = host.ssh_command().context("host has no ssh destination")?;
    cmd.arg(remote_command);
    Ok(cmd)
}

/// Run on the remote host, capturing stdout; fails with the remote stderr.
fn ssh_output(host: &HostConfig, remote_command: &str, input: Option<&[u8]>) -> Result<Vec<u8>> {
    let mut child = ssh(host, remote_command)?
        .stdin(if input.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .context("start ssh")?;
    if let Some(bytes) = input {
        child.stdin.take().unwrap().write_all(bytes)?;
    }
    let out = child.wait_with_output()?;
    ensure!(
        out.status.success(),
        "{} on {}: {}",
        remote_command,
        host.name,
        String::from_utf8_lossy(&out.stderr).trim()
    );
    Ok(out.stdout)
}

pub fn run(host_json: &str, local_dir: &Path) -> Result<i32> {
    let host: HostConfig = serde_json::from_str(host_json).context("host configuration")?;
    let mut spec: RunSpec = serde_json::from_slice(&std::fs::read(local_dir.join(REMOTE_SPEC))?)
        .context("remote spec")?;
    let rdir = format!("{}/jobs/{}", host.root, spec.id);
    // One round trip: create the job directory and learn the remote's own basics.
    let probe = String::from_utf8(ssh_output(
        &host,
        &format!(
            "umask 077 && mkdir -p {d}/work && cd {d} && pwd && printf '%s\\n' \"$HOME\" \"$PATH\" \"${{USER:-}}\" \"${{SHELL:-/bin/sh}}\"",
            d = shell_word(&rdir)
        ),
        None,
    )?)?;
    let lines: Vec<&str> = probe.lines().collect();
    ensure!(
        lines.len() >= 5,
        "unexpected reply preparing {} on {}",
        rdir,
        host.name
    );
    let (abs_dir, home, path, user, shell) = (lines[0], lines[1], lines[2], lines[3], lines[4]);
    // Raw jobs start in a fresh scratch directory; checks set an absolute remote cwd.
    if !spec.context.cwd.starts_with(abs_dir) {
        spec.context.cwd = format!("{abs_dir}/work");
    }
    let env = &mut spec.context.env;
    env.retain(|k, _| !HOST_LOCAL_ENV.contains(&k.as_str()));
    env.insert("HOME".into(), home.into());
    env.insert("PATH".into(), path.into());
    env.insert("SHELL".into(), shell.into());
    if !user.is_empty() {
        env.insert("USER".into(), user.into());
        env.insert("LOGNAME".into(), user.into());
    }
    env.extend(host.env.clone());
    ssh_output(
        &host,
        &format!("cat > {}/spec.json", shell_word(&rdir)),
        Some(&serde_json::to_vec(&spec)?),
    )?;

    // From here on use the absolute directory: the supervisor starts the job in its own cwd.
    let rdir = abs_dir.to_string();
    let outcome = supervise(&host, &rdir);
    let fetched = fetch(&host, &rdir, local_dir);
    let _ = ssh_output(&host, &format!("rm -rf {}", shell_word(&rdir)), None);
    outcome?;
    let result = fetched?;
    Ok(result)
}

/// Start the remote supervisor and keep its control channel until it exits. A local
/// SIGTERM/SIGINT/SIGHUP becomes a remote cancellation.
fn supervise(host: &HostConfig, rdir: &str) -> Result<()> {
    let stop = Arc::new(AtomicBool::new(false));
    for sig in [libc::SIGTERM, libc::SIGINT, libc::SIGHUP] {
        signal_hook::flag::register(sig, stop.clone())?;
    }
    let mut child = ssh(
        host,
        &format!("{} __supervise {}", shell_word(&host.bin), shell_word(rdir)),
    )?
    .stdin(Stdio::piped())
    .stdout(Stdio::piped())
    .stderr(Stdio::inherit())
    .spawn()
    .context("start remote supervisor")?;
    let mut control = child.stdin.take().context("control pipe")?;
    let mut events = child.stdout.take().context("event pipe")?;
    control.write_all(b"G")?;
    // Drain events so the remote supervisor never blocks on a full pipe.
    std::thread::spawn(move || {
        let mut buf = [0u8; 4096];
        while matches!(events.read(&mut buf), Ok(n) if n > 0) {}
    });
    let mut cancelled_at: Option<Instant> = None;
    loop {
        if let Some(status) = child.try_wait()? {
            if !status.success() && cancelled_at.is_none() {
                eprintln!(
                    "jobq: remote supervisor on {} exited with {status}",
                    host.name
                );
            }
            return Ok(());
        }
        if stop.load(Ordering::Relaxed) && cancelled_at.is_none() {
            let _ = control.write_all(b"C");
            cancelled_at = Some(Instant::now());
        }
        if cancelled_at.is_some_and(|t| t.elapsed() > Duration::from_secs(30)) {
            let _ = child.kill();
        }
        std::thread::sleep(Duration::from_millis(100));
    }
}

/// Copy the remote result and logs back; replay the logs on our stdout/stderr.
/// Returns the exit code to report locally.
fn fetch(host: &HostConfig, rdir: &str, local_dir: &Path) -> Result<i32> {
    let read = |name: &str| {
        ssh_output(
            host,
            &format!("cat {}/{name} 2>/dev/null || true", shell_word(rdir)),
            None,
        )
    };
    let stdout = read("stdout")?;
    let stderr = read("stderr")?;
    std::io::stdout().write_all(&stdout)?;
    std::io::stderr().write_all(&stderr)?;
    let result = read("result.json")?;
    if result.is_empty() {
        bail!("no result from {} (connection lost?)", host.name);
    }
    let outcome: crate::model::Outcome =
        serde_json::from_slice(&result).context("remote result")?;
    crate::native::atomic_json(&local_dir.join(REMOTE_RESULT), &outcome)?;
    Ok(outcome.exit_code.unwrap_or(1))
}
