# Rolling out a new fleetq binary without killing running jobs

This runbook takes a fleet from one fleetq build to the next. It assumes:

- one coordinator: the machine that runs the daemon and the agents that submit;
- execution hosts reached over ssh. Each host runs no daemon, only the `fleetq` binary
  that its `[[hosts]] bin` names.

Lines marked **OPERATOR** change the live daemon. The operator types them; an agent
does not.

## 1. Merge order

1. Any pull request that fixes main itself (for example a CI fix on main that the
   others need in order to go green).
2. The design doc (#2). It touches only `docs/`.
3. F1, stall classes and remote jobs that outlive their session (#3).
4. F2, probes (#4), rebased onto F1. The expected conflicts are small: the MCP submit
   property count in `src/mcp.rs`, the tool lists in `tests/mcp.py` and
   `tests/http_mcp.py`, and README sections that sit next to each other.
5. The README cleanup with the private-name guard and this runbook, rebased last. Its
   guard then scans everything the earlier pull requests added.

F2 is rebased onto F1, not the other way round. F2 only adds code. F1 changes how a
remote job stops, so its tests are the ones to keep stable.

## 2. Build one binary from F1 plus F2, and test it on a host

Run every build and test through fleetq, never on the coordinator.

```sh
git switch -c rollout origin/main
git merge --ff-only <f1-branch>     # or, before merge: git rebase <f1-branch> <f2-branch>
git bundle create /tmp/rollout.bundle rollout
scp /tmp/rollout.bundle <host-a>:build/rollout.bundle

board run exec --note "fleetq rollout build" -- \
  fleetq submit --wait --timeout 45m --max-memory 8GiB --label <host-a-label> --label heavy -- \
  /bin/sh -c 'cd ~/build && git clone -q rollout.bundle rollout -b rollout 2>/dev/null || (cd rollout && git fetch -q ../rollout.bundle rollout && git checkout -q -B rollout FETCH_HEAD)
    cd ~/build/rollout && cargo fmt --check && cargo test --locked &&
    cargo clippy --locked --all-targets -- -D warnings &&
    cargo build --release --locked &&
    python3 tests/detach.py target/release/fleetq &&
    python3 tests/probe.py --no-daemon target/release/fleetq &&
    cargo build --release --locked --features test-seams --target-dir target/seams &&
    python3 tests/pool.py target/seams/release/fleetq'
```

`tests/pool.py`, `tests/hosts.py` and the daemon half of `tests/probe.py` each start a
test daemon. They hold the account-wide lock under `/tmp/fleetq-<uid>`, so run them
only on a host where no other fleetq daemon or test is running. CI runs the whole
matrix on disposable runners, so treat a green CI run as the evidence for those.

You need one binary per platform: macOS arm64 for the coordinator and a macOS host,
and Linux x86_64 for a Linux host. A Linux host without cargo builds in rootless
podman, as `scripts/release.sh --local` does.

## 3. Swap the coordinator's binary

A binary change needs a daemon **restart**. `fleetq reload` rereads the configuration
only; it keeps the old code running.

A restart closes the control pipe of every local supervisor. Until F5 phase 1 lands,
that ends every job running on the coordinator itself, and every remote job's helper.
With F1, the host is told: it sees `S` and ends the run as `interrupted`. So drain
first, and restart only when nothing runs.

```sh
fleetq maintenance                 # look first: mode, active jobs, ready_to_restart
```

**OPERATOR**

```sh
fleetq drain                       # admission closed; queued jobs are held, running ones finish
```

Watch until nothing runs. A drain never kills anything; long jobs simply take long.

```sh
watch -n 30 'fleetq maintenance; fleetq jobs | head -20'
fleetq drain --wait                # or block until cleanup is done and ready_to_restart is true
```

Swap the binary, keeping the old one. A rename never touches a running file:

```sh
cp ~/.local/bin/fleetq ~/.local/bin/fleetq.bak-$(~/.local/bin/fleetq --version | cut -d' ' -f2)
install -m 755 <new fleetq> ~/.local/bin/fleetq.new
mv ~/.local/bin/fleetq.new ~/.local/bin/fleetq
~/.local/bin/fleetq --version
```

**OPERATOR**: restart the daemon. Queued jobs are kept in SQLite and survive it.

```sh
launchctl kickstart -k gui/$(id -u)/<launchd label>     # macOS; `fleetq setup` names it
systemctl --user restart fleetq                          # Linux
```

Verify before reopening:

```sh
fleetq maintenance                                  # the new daemon is up, still drained
fleetq probe --host <host-a> -- uptime              # F2: answers within a second or so
```

A small job is admitted only after resume, so it comes after the next step.

**OPERATOR**

```sh
fleetq resume
```

```sh
fleetq submit --wait --timeout 1m -- /bin/echo ok   # a small job runs end to end
```

## 4. Rollback

**OPERATOR**: `fleetq drain`, wait as above, then
`mv ~/.local/bin/fleetq.bak-<old version> ~/.local/bin/fleetq`, restart the daemon,
and run `fleetq resume`.

## 5. The hosts' binaries

Each remote job runs `<hosts.bin> __supervise` on its host. The probe, workspace and
GC calls go through that same binary. So:

- **Swap the host binary for probes.** `fleetq probe` needs `__probe-run` on the host.
  An older host answers "unrecognized subcommand".
- **Swap it so host jobs outlive a dropped session.** Only a host supervisor at F1 or
  later reads `detach_on_eof`. An older one still kills its job when the session drops.
- **A job running during the swap is safe**, provided the swap is a rename
  (`install` to a temporary name, then `mv`). The running supervisor keeps the old
  code it already loaded, and only new jobs start the new file. Never `cp` over the
  file in place: on macOS, changing a running signed binary can get it killed.
- **No drain is needed on the hosts.** Swap them before the coordinator, so the first
  jobs the new coordinator dispatches meet a supervisor that understands them.

Mixed versions:

| Coordinator | Host supervisor | Behaviour |
|---|---|---|
| new | old | Works. The stop bytes `C`, `S` and `K` exist in both. The old host ignores `detach_on_eof` and the cancel file, so a dropped session still ends its job, as before. After the drop the helper finds no supervisor pid and fetches at once. |
| old | new | Works. The old coordinator never asks to detach, so the new host kills on EOF, as before. |
| new | new | Host jobs survive a dropped session, and probes work. |
