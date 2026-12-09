# Changelog

## v0.1.6 (2026-12-09)

### Added

- **`fleetq clean --mine | --older-than 3d | <name>... [--purge]` frees disk and prints the GiB freed.**
  It archives lanes and deletes repo caches and job directories. It refuses anything in
  use (a running job, a job the daemon still serves, a lock file, a process working
  inside) or pinned, and a cache an archive builds on.
- **`scripts/install.sh [vX.Y.Z|latest] [--dest DIR]` installs a release binary and refuses one whose checksum does not match.**
  It picks the bundle for the machine's OS and architecture, checks it against the
  release's `.sha256` (or `SHA256SUMS` for older releases), and swaps it in with one rename,
  keeping the old binary as `fleetq.bak-<old version>`. The default destination is
  `~/.local/bin`.
- **`fleetq restore <name>` rebuilds an archived lane where it was and reruns the repo's setup.**
  An archive (`<root>/archives/<name>-<time>.tar.zst`) holds HEAD and the refs with a
  bundle of the commits the repo cache lacks, `git diff --binary HEAD`, untracked
  non-ignored files up to 64 MiB, and the lane's `stash` paths. Ignored files
  (`node_modules`, `dist`, `.env`) are never archived, only named in the manifest. A
  restore reproduces HEAD, the diff and the untracked files byte for byte.
  An archive its lane no longer points at (a job reused the lane) is listed as
  `<name>@<time>` and can be restored or purged by that name. `clean --purge` on a lane
  deletes every archive of it.
- **A repo's `run_memory` sets the memory cap of its `run:` checks that come without `--mem`.**
  Callers don't each have to remember how much a lint or gate needs.
- **Disk is a managed resource: `fleetq workspaces` lists each host's workspaces and says which are in use.**
  Each host keeps a registry of its workspaces (lanes, repo caches, job directories) in
  `<root>/workspaces.json`, with the owner (the `pane=` label or session of the last job
  to use it), the last use and a size measured in the background every
  `disk_scan_interval` (default `5m`). `fleetq workspaces [--host h] [--mine]` lists them
  across hosts; `fleetq pin <name>` / `unpin` protects one. The MCP tool
  `fleetq_workspaces` is the same listing. A host running an older fleetq keeps no
  registry: `workspaces` reports it as unreached, and jobs run there as before.
- **Releases include an Intel macOS bundle, `fleetq-vX.Y.Z-x86_64-apple-darwin.tar.gz`, and `npx fleetq` uses it on Intel Macs.**
  Each bundle also gets its own `.sha256` asset, and the release notes are the version's
  CHANGELOG.md section instead of a pointer to the file.

### Fixed

- **A job killed for exceeding its memory cap is retried with double the cap.**
  The retry gets up to the cap of the host it ran on. Before, the retry got the same cap
  and died the same way. At that ceiling the job is not retried. It ends with the peak it
  reached and a hint to resubmit with more memory.

## v0.1.5 (2026-12-08)

- Fix: a retried check (for example after a memory kill) failed at once with `is a
  missing but already registered worktree`: the killed attempt left its worktree
  registered in the host's repo cache. A check now clears its own worktree path and
  forces the add, so a retry starts clean.
- `fleetq explain <id>` without `--json` says why a job waits, host by host (pinned
  elsewhere, a busy heavy slot, no memory or disk), instead of `queue=? memory=null`.
- Fix: only the oldest job of each timeout bucket could start, so a head that could not
  run anywhere now (a busy heavy slot on its pinned host) held every job behind it, even
  jobs for idle hosts: 14 jobs sat queued with a host free. Every queued job is now a
  candidate. A job that cannot start holds the hosts it could use only against younger
  jobs of its own bucket (FIFO per host is kept, so big jobs are not starved).
- Fix: a `check` request ran its git work (resolving the repository, planning, creating
  the source ref) on the daemon's single loop, so every other client waited for it; under
  memory pressure on the coordinator each git spawn took seconds (stalls of 3-6 s
  sampled live). The git work now runs on a worker thread per request; the loop only
  queues the prepared check. Removing a finished job's source ref also left the loop.

## v0.1.4 (2026-12-08)

- Fix: a check whose script hit an expansion error (for example an unset variable under
  `set -u`) could report `passed` on macOS, whose /bin/sh exits 0 after such an error
  when an EXIT trap runs. Setup and the check now run in a subshell whose status is the
  job's.
- `setup_env_from` per ssh host and `setup_env` per repo: a repo's setup steps get
  variables whose values come from commands run on that host just before setup (a
  token from the host's keychain, say). Only the command travels; the value is never
  logged, never traced, and is unset before the check runs. Only checks whose repo
  lists the name receive the host's command. Hosts without one leave the variable unset
  (setup can fall back); a command that yields nothing logs `== setup_env: NAME
  unavailable on this host`. Core shell names (PATH, HOME, IFS, ...) are refused.
- Each checkout prunes stale worktree registrations in the host's repo cache first.
- Fix: `fleetq wait` and `logs --follow` (and wrappers that use them) gave up with
  `incomplete server response` or `Resource temporarily unavailable` when the daemon was
  busy or restarting, before the job ended. Read-only calls now retry transport failures
  for up to 5 minutes, so waits also ride out daemon upgrades.
- Fix: any call failed at once when the daemon's listen queue was full (macOS refuses
  `connect` then, with ECONNREFUSED or EAGAIN, which callers saw as `Resource temporarily
  unavailable`). Connect now waits that out for up to 60 s; a missing socket still fails
  at once.
- The daemon answers every request that arrived whole, even after a slow loop (it used to
  drop connections older than 10 s unread), drops answered connections their client
  never reads after 60 s, and logs requests that take over 2 s.
- Fix: with `[[hosts]]`, the daemon refused to start when a queued job's memory exceeded
  the coordinator's own budget (its RAM × 3/4), though the job runs on a bigger host. Queued
  jobs now need to fit one configured host.

## v0.1.3 (2026-12-08)

- A check that fails before its command runs (sync, checkout or repo `setup`), or whose
  command is not found (exit 127, such as `bun: command not found`), is `setup_failed`,
  with `failed_in: "setup"`. It is never reused from the cache and starts no baseline or
  re-run. Failures in the check itself report `failed_in: "check"` and are cached as
  before; a failure that was never classified (from an older daemon) runs again.
- A blocking queue head (aged past `aging_ms`, or an emergency) that cannot start now
  holds only the hosts it could run on. Before, it held every host: a job waiting for a
  busy Mac also stopped jobs pinned to an idle Linux box.
- `[[repos.toolchain]]`: pinned tool versions (for example `.bun-version` against
  `bun --version`) are checked after checkout, before setup. A host with another
  version fails the check as `setup_failed`, naming both versions, instead of running
  the check under the wrong tool.
- `max_load_high` per host: the load limit for high-priority and emergency jobs, so
  urgent work is not held behind background load such as indexing.
- Host hooks take `at = "dispatch"`: `on_start` runs as soon as a remote job is placed,
  before the commit sync and setup, from a holder process that lives until the job
  ends. A lock file written this way appears before the sync starts and its pid stays
  live. A host whose fleetq lacks the holder runs those hooks at start instead.
- Lanes: `[repos.lanes]` and `check --lane <name>` (CLI, MCP, RPC) run a check in a
  named, persistent checkout on the host. Each job moves the lane to its commit, stashes
  run stores, keeps `node_modules`, and cleans the rest; one job per lane at a time, never
  cached. Existing clones at the lane path are reused. Lane jobs carry the label
  `lane=<name>` for rules and hooks.

## v0.1.2 (2026-12-05)

- Remote jobs' output streams live: `fleetq logs --follow` shows it while the job runs,
  not only after it ends.
- `fleetq --version` reports the release version (v0.1.1 binaries reported 0.1.0); the
  release workflow now refuses a tag that disagrees with Cargo.toml.

## v0.1.1 (2026-12-05)

- Host hooks (`[[hosts.hooks]]`): `on_start` and `on_end` shell commands a host runs
  for matching jobs, with the job's facts as `FLEETQ_*` environment. Bounded to 10 s,
  they never fail the job, and `on_end` also runs when a supervisor is lost.
- Wrapper scripts that submit through fleetq can pass
  `--label key=value`; hooks read it as `FLEETQ_LABEL_<KEY>`.

## v0.1.0 (2026-12-05)

First release of fleetq, a fork of chrihop/jobq: an agent-first work queue across
several hosts.

- Install: `npx fleetq setup` (binary, login daemon via launchd or systemd, MCP for
  Claude Code and Codex), `--agents <repo>` for the AGENTS.md convention, and
  `npx skills add kyl33r/fleetq` for the agent skill.
- `check --fresh`, and per-call `--heavy/--light`, `--timeout`, `--mem`; `memory_heavy` in
  check configs.

- Composition-first core: the server is split by concern (handlers, placement,
  lifecycle, checks, recovery). The job store sits behind a `JobStore` trait, execution
  behind an `Executor` trait (local, ssh), and result shaping behind a `Shaper` trait.
- Scheduling is a pipeline of stage traits: Admit, Filter, Score, Order, Limit. fleetq's
  bucket policy is the built-in order, with high/normal/low priority tiers and aging.
- Hosts (`[[hosts]]`): the local machine and ssh destinations. Live facts (load, RAM,
  disk, cgroup headroom) come from a background prober. Remote jobs run under a
  remote supervisor over plain ssh, with no remote daemon.
- Placement rules (`[[rules]]`): `when` regex matchers with `require`, `prefer`, `refuse`
  or `external` command stages. Unplaceable jobs are refused at admit. Also `explain`,
  `simulate`, and validation that names the rule and field.
- Intent-level checks (`[[repos]]`): `check typecheck | lint | tests:<files> |
  tests:touched`, with git bundle sync and per-run worktrees, output parsers (tsc, bun,
  cargo), baseline comparison against the merge base, flaky detection, dedupe and
  in-flight joining, and shaped `result`s with a summary line.
- Safety: environment allowlist (no caller secrets stored), scoped HTTP tokens, sessions
  with heartbeat expiry and `cancel --session`, a watchdog (memory cap, stall under
  pressure, OOM attribution) with `stalled`/`oom_killed` states, one retry with the task
  outline, and `failures.jsonl`.
- Retries prefer another host; flaky re-runs stay on the failing host. `run:<command>`
  intent. `queues` shows each host's slots, memory and facts.
- Typed job states. Status replies carry queue position, ETA and a summary line.
- MCP tools `fleetq_check`, `fleetq_result`, `fleetq_explain`; CLI commands `check`, `result`,
  `explain`, `simulate`, `failures`, `heartbeat`, `cancel --session`.
- CI: fmt, clippy and tests on macOS and Linux; tagged releases with checksums.
- CI does not depend on GitHub's Apple Silicon runner pool: macOS tests run on Intel
  macOS (the arm64 job runs when capacity allows and never blocks), and the Apple
  Silicon binary is cross-compiled.
- Real-host trial fixes: the ssh helper has room to bundle large repositories; check
  jobs survive daemon restarts; result guidance and first-failure labels read correctly.
