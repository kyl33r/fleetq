# fleetq

**One work queue for a fleet of coding agents, across your machines.**

Agents run checks all day: typechecks, lints, test files, one-off commands. Run them
on the agent's laptop and the laptop melts. Let every agent ssh into a build box and
the box ends up with ten copies of `tsc` in a memory-limited cgroup that never finish.
fleetq sits in between:

- **Agents ask for intents, not shells.** `check typecheck`, `check tests:touched`.
  The repository's own configuration says what that runs.
- **One queue, many hosts.** Priority, then FIFO. Bounded. Placement on the host with
  room: load, free RAM, disk, cgroup headroom. Spill when the preferred host is full.
  Capability pins: only host A may run push or credential jobs.
- **Answers an agent can act on.** Pass/fail, the first lines of each failure, which
  failures are new and which also fail on the base branch, flaky tests, one quotable
  summary line, and the log by reference.
- **Nothing runs away.** Hard timeouts kill the whole process tree. A watchdog stops
  memory hogs, stalled jobs and OOM victims. A killed job retries once, maybe on
  another host. Orphans are reaped.
- **Async by default.** Submit, get a handle with queue position and ETA, do other
  work, `wait` or fetch the `result` later. Jobs belong to the agent's session and
  are cancelled when its heartbeat stops.

One Rust binary is the daemon, the CLI, the per-job supervisor and an MCP server.
Remote hosts need only the binary and plain `ssh`: no remote daemon, no open ports.

fleetq is a fork of [chrihop/jobq](https://github.com/chrihop/jobq). Its durable SQLite
queue and identity-checked process-tree supervision are the foundation of this fork.

## Install

```sh
npx fleetq setup                          # binary, daemon at login, MCP for Claude Code and Codex
npx fleetq setup --agents ~/code/my-repo  # also teach that repo's agents (AGENTS.md / CLAUDE.md)
npx skills add kyl33r/fleetq              # the agent skill
```

`fleetq setup` is idempotent; `fleetq setup --uninstall` reverses it. The daemon starts at
login (launchd on macOS, a systemd user unit on Linux) and restarts if it exits. Execution
hosts need only the binary (`npx fleetq --version` there, or a release download).

### Install or upgrade the binary only

`scripts/install.sh` installs a release binary without npm. It picks the bundle for the
machine's OS and architecture, checks it against the release's `.sha256` and stops on a
mismatch, then swaps the binary in with one rename. The old binary stays next to it as
`fleetq.bak-<old version>`.

```sh
curl -fsSL https://raw.githubusercontent.com/kyl33r/fleetq/main/scripts/install.sh | sh -s -- latest
scripts/install.sh v0.1.6 --dest <home>/tools/fleetq/bin   # from a checkout, a pinned version
```

| Host | Command | Installs to |
| --- | --- | --- |
| The coordinator | `scripts/install.sh latest` | `~/.local/bin/fleetq` |
| `<host-a>`, a host with fleetq on its `PATH` | `scripts/install.sh latest` | `~/.local/bin/fleetq` |
| `<host-b>`, a host whose `hosts.bin` points elsewhere | `scripts/install.sh latest --dest <home>/tools/fleetq/bin` | `<home>/tools/fleetq/bin/fleetq` |

On the coordinator, restart the daemon after the swap so it runs the new binary. To roll
back, move `fleetq.bak-<old version>` over `fleetq`.

## Quickstart

1. Install the binary from a [release](https://github.com/kyl33r/fleetq/releases)
   on the machine your agents use and on every execution host (`~/.local/bin/fleetq`).
2. Write `~/.config/fleetq/config.toml` on the agents' machine. A full example is
   [`examples/fleet.toml`](examples/fleet.toml); a short one:

   ```toml
   queues = ["1m", "10m", "30m", "45m"]
   max_pending = 8

   [[hosts]]
   name = "mac"
   ssh = "me@build-mac"
   bin = "~/.local/bin/fleetq"
   tags = ["macos", "push"]
   runners = 3
   heavy_runners = 1

   [[hosts]]
   name = "linux"
   ssh = "me@build-box"
   bin = "~/.local/bin/fleetq"
   runners = 3
   heavy_runners = 1
   min_free_disk = "15GiB"

   [[rules]]
   name = "push-only-on-mac"
   when = { labels = "push|credentials" }
   require = { host = "mac" }

   [[rules]]
   name = "urgent-prefers-mac"
   when = { priority = "high" }
   prefer = { host = "mac", weight = 50 }

   [[repos]]
   name = "web"
   match = "github.com/acme/web"
   base = "origin/main"
   setup = ["bun install --frozen-lockfile"]
   touched = ["{dir}/{stem}.test.ts"]
   [repos.checks.typecheck]
   run = "bun run typecheck"
   parser = "tsc"
   heavy = true
   timeout = "45m"
   memory = "14GiB"
   [repos.checks.tests]
   run = "bun test {files}"
   parser = "bun"
   heavy_over = 20
   ```

3. Start the daemon: `fleetq server --config ~/.config/fleetq/config.toml`.
4. Give agents the MCP server (stdio):

   ```json
   {"mcpServers": {"fleetq": {"command": "/home/me/.local/bin/fleetq", "args": ["mcp"]}}}
   ```

5. Check something, from inside the repository:

   ```sh
   fleetq --json check typecheck --wait
   ```

   A repository whose origin no `[[repos]]` entry matches is refused. The error names
   the configuration file to add it to, the entries it has and a starter entry whose
   `match` fits this origin; add the entry, then `fleetq reload`.

## For agents: the MCP tools

| Tool | Use |
| --- | --- |
| `fleetq_check` | Check a repository at a commit by intent: a configured check name, `tests:<file,file>`, `tests:touched`, or `run:<command>` (any command in the checked-out worktree). Returns a handle with position and ETA at once. The same tree and check returns the cached result, or joins the running job. |
| `fleetq_wait` / `fleetq_wait_many` | Bounded long-poll for one job, or any/all of several. |
| `fleetq_result` | The shaped result (below). |
| `fleetq_status` | State, host, position, ETA and a summary line. |
| `fleetq_explain` | Why a job waits or where it would run: each scheduling stage per host, naming the rule behind each decision. |
| `fleetq_cancel` | Cancel a job. |
| `fleetq_queues` / `fleetq_jobs` | The queue across all hosts. |
| `fleetq_submit` | Raw commands: the escape hatch. `source` ships a directory or git revision with the job (see Shipping a job's source). |
| `fleetq_logs` | Log excerpts by offset. |
| `fleetq_workspaces` | What takes disk on the hosts: lanes, repo caches and job directories, with owner, size and age. Read-only. |
| `fleetq_probe` | A short command on a host at once, outside the queue: exit status and output in one call (see Probes). |

Each MCP connection is one session. Jobs it submitted are cancelled when its heartbeat
stops (`session_ttl`, default 20 min), unless they were submitted with `keep`.

## Results

Every CLI reply is one JSON line; MCP returns the same object. A result:

```json
{"v": 1, "kind": "result",
 "data": {"id": "…", "state": "failed", "status": "failed", "host": "linux", "attempts": 1,
          "duration_s": 41, "exit_code": 2,
          "suites": [{"name": "typecheck", "status": "failed", "count": 2, "failures": [
             {"key": "TS2345 src/x.ts: Argument of type 'string' …", "file": "src/x.ts", "line": 41,
              "first_lines": "…", "on_base": "new"},
             {"key": "TS1000 src/a.ts: old problem", "file": "src/a.ts", "line": 3,
              "first_lines": "…", "on_base": "also_on_base"}]}],
          "baseline": {"commit": "a1b2c3d", "state": "done", "new": 1, "also_on_base": 1},
          "flaky": [], "log": {"path": "…/stdout", "stderr": "…/stderr"}},
 "summary": "typecheck failed: 2 failures, first TS2345 (src/x.ts:41); 1 new, 1 also fail on a1b2c3d (web@3f7d1ee)",
 "guidance": "fix the failures marked new; also_on_base ones predate this change"}
```

- **status**: `passed`, `failed`, `passed_flaky`, `setup_failed`, or the watchdog state
  (`timed_out`, `memory_exceeded`, `stalled`, `oom_killed`), or `cancelled`.
- **failed_in**: on a failure, `check` (the check's own command failed) or `setup` (the
  sync, checkout or repo `setup` failed, or a command was not found: exit 127). Only a check's own
  verdict is cached; a setup failure runs again on the next request and starts no
  baseline or re-run.
- **Failure keys** are stable across line shifts:
  - tsc: code + file + message;
  - tests: file + test name.
- **baseline**: on a failure, fleetq runs the same check on the merge base with the base
  branch, at low priority, and cached when already known. It then tags each failure
  `new` or `also_on_base`.
- **flaky**: failing test files are re-run once, on the same host. A pass on the re-run
  marks them flaky.
- `generic` checks (and `run:`) have no stable failure keys, so their baseline is
  `not_comparable`.

Job states: `queued, starting, running, cancelling, succeeded, failed, timed_out,
memory_exceeded, stalled, oom_killed, cancelled, spawn_failed, monitoring_failed,
interrupted`.

Exit codes of `wait`/`--wait`: 0 success, the command's code for `failed`, 124
timed_out, 125 memory_exceeded, 126 monitoring_failed, 127 spawn_failed, 130
cancelled, 131 interrupted, 132 stalled, 133 oom_killed, 2 client/API error.

## Scheduling: a pipeline of small stages

`Admit → Filter → Score → Order → Limit`. Every stage is a trait. The built-ins are
composed from configuration:

| Stage | Built-ins | From config |
| --- | --- | --- |
| Admit | queue bound, env policy, `refuse` rules, **placeability** | A job every host filters out is refused at once, naming the rule that excluded each host. |
| Filter | `require` rules, external filters | `when = {...}`, `require = { host, tags, os }` |
| Score | `prefer` rules, external scores | `prefer = { host, tags, weight }` |
| Order | priority tiers (high, normal, low), FIFO, aging | `priority_aging`, `aging_after` |
| Limit | runner and heavy slots, memory reservation or shared pool, live room | `runners`, `heavy_runners`, `memory_cap`, `memory_mode`, `max_load`, `max_load_high`, `min_free_disk` |

`when` matches anchored regexes on `labels`, `session`, `kind` (`run`, `check:<name>`)
and `repo`, and `priority` exactly. Prefer labels (`labels=["personal"]`) over name
patterns.

**Custom stages.** An external command that reads `{"v":1,"stage":…,"job":…,"host":…}`
on stdin and prints `{"keep":true}`, `{"keep":false,"reason":"…"}` or `{"score":n}`:

```toml
[[rules]]
name = "office-hours"
external = { command = ["/usr/local/bin/office-hours"], stage = "filter", timeout = "500ms", fail = "closed" }
```

Supporting commands:

- `fleetq explain <id>`: each stage's verdict per host.
- `fleetq simulate --rules new.toml`: replays recent jobs under candidate rules and
  reports what would change.
- Validation runs at load. Errors name the rule and the field.
- `fleetq reload` swaps in a new configuration atomically.

## Memory modes

`memory_mode` decides how jobs on a host account for memory. Set it at the top level,
override it per host (`[[hosts]] memory_mode`), and override it per job
(`submit --memory-mode`, `check --memory-mode`, MCP `memory_mode`).

- **`reserved`** (default). A job reserves its declared memory (`--max-memory`, else
  `default_max_memory`) against the host's `memory_cap` for as long as it runs, and is
  stopped as `memory_exceeded` over that size.
- **`shared`**. The host's jobs share one pool, measured at every probe of the host.
  Declared memory is a hint and a ceiling for that job. A job that declares none has
  no ceiling.

```toml
[[hosts]]
name = "linux"
ssh = "me@build-box"
memory_mode = "shared"
pool = "64GiB"        # default: memory_cap when set, else physical memory less headroom
```

A shared pool follows four rules. `size` is the pool, `used` is the host's physical
memory less what the OS reports available, and the marks are fractions of `size`.

1. **Admit** a job when `used + growth + expected ≤ high_water × size`. `growth` is
   what running jobs are still expected to grow by, so jobs that have just started
   count at their expected peak. `expected` is the larger of the job's declared memory
   and the largest peak of recent runs of the same work, else
   `default_expected_memory`. Runs are the same work when they share:
   - for a check, its name, its repository and its `pane=` label; a `run:` check also
     the shape of its command;
   - for a raw job, its working directory, its `pane=` label and the shape of its
     command.

   The shape of a command is the command without what names one run: a uuid, a word
   of 8 or more hex digits or digits, and a path under a temporary directory are each
   replaced by `*`. Everything else stays. A wrapper that submits an encoded script
   (`bash -c "echo <base64> | base64 -d | bash"`) is therefore keyed by that script and
   its pane: the same script learns its peak, and a different script is different work
   that starts from its declared size or the default.
2. **Pause** at `high_water`: stop (SIGSTOP) the tree of the lowest-priority, newest
   job, one more per probe while `used` still rises. Never an emergency job, and never
   the last running job while others are paused. A paused job keeps its memory, its
   runner and its lane, and a tool it runs keeps the locks it holds. Its timeout,
   stall and elapsed clocks do not run. The job counts as paused once the supervisor
   on its host confirms it.
3. **Resume** at `low_water`: continue the job paused longest, one per probe. Paused
   jobs resume before any queued job starts. Two cases release a job the pool cannot
   go on holding: every shared job is paused while `used` is between `high_water` and
   `critical`, or the job has been paused for `max_pause` (default `10m`; this one
   goes by the clock, measured pool or not). A released job is paused again only
   while `used` rises, and not within `max_pause` of its release: then it is rerun as
   in rule 4 if it is restartable, and otherwise left running while the pool pauses
   another job. Twice `max_pause` is the most pause time left out of a job's timeout;
   the value is fixed when the job starts, so a reload does not change it for running
   jobs.
4. **Kill and requeue** at `critical`, when a pause did not bring `used` down: the
   newest restartable job is killed and queued again ahead of every other job. This
   counts as no attempt, and the peak it reached is its next `expected`. After a kill
   the pool waits until that job is gone, and one probe more, before it kills again.
   A job is restartable when it may retry (no `--no-retry`), carries no credentials
   the daemon let through (`allow_secret_env`), and has none of the labels `push`,
   `credentials` and `no-restart`. The pool never kills any other job, and none at
   all on a host with `kill_requeue = false`: those are only paused. The pool requeues
   one job at most twice: the third kill fails it as `memory_exceeded` with a hint to
   resubmit. So does a kill at a peak the pool could not admit even with no other job
   running, given what the rest of the host has used over the last few probes. A
   requeued job is first for twice `max_pause`; then it goes back to its place.

On macOS the kernel's memory pressure level counts too: `warn` as `high_water`,
`critical` as `critical`.

A shared pool is measured only while its host answers probes. With the last probe
older than three probe intervals that pool admits nothing and pauses or kills nothing.
This rule is for shared pools: placement on a reserved host reads the latest probe as
before, and the one change there is that a probe is given up after 20 s.

A job submitted with `--memory-mode reserved` to a shared host starts when its whole
reservation fits under `high_water`. While it runs, the part of the reservation it has
not used yet counts as growth, and the pool never pauses or kills it. A reserved host
has no pool: a job that asks for `shared` there reserves like any other.

`fleetq reload` switches modes without a drain. A running job keeps the mode it started
under. Jobs the pool paused on a host that is now `reserved` resume at once. A shared
run has no memory cap, so on a host that now reserves it counts at its expected peak,
or at what it uses when that is more.

Where to look:

- `fleetq queues` prints the memory reserved and the budget it is reserved from:
  `reserved memory: 52.0 of 110.0 GiB (host-a 28.0 of 30.0, host-b 24.0 of 80.0)`. With
  hosts, the budget is the sum of the reserving hosts' `memory_cap`s, not the
  coordinator's own `memory_cap`, since each job reserves on the host it runs on.
  `--json` has `memory_budget_bytes`, `free_admission_memory_bytes` (summed host by
  host) and `hosts[].reserved_memory_bytes` and `hosts[].memory_cap_bytes`.
- `fleetq queues` prints each shared host's pool: use, growth, size, marks, pressure
  and paused jobs. `--json` has them under `hosts[].pool`.
- `fleetq status <id>` says `paused (pool at 93% of 28.0 GiB, since 14:02)`, and
  `fleetq jobs` lists the job as `paused`.
- `fleetq explain <id>` shows per host what the job needs and the pool figures that
  decide.

A host of a shared pool needs this version of fleetq to pause jobs. A supervisor from
an older version never confirms a pause. After 15 s without confirmation the daemon
logs it, withdraws the request and marks that run `unpausable` in `status`; such a run
can still be killed and requeued, and its next run is asked again.

## Hosts

A host without `ssh` is the local machine. For a remote host fleetq:

1. probes its facts every 5 s over ssh (`fleetq __probe`): load, cores, free RAM, disk,
   cgroup v2 `memory.high - memory.current`, and the macOS memory pressure level. A
   host in `shared` memory mode with work running or waiting is probed every 2 s;
2. runs each job under a local supervisor whose command opens `ssh -T host fleetq
   __supervise`; the remote supervisor enforces the job's limits on that host;
3. for checks, sends the commit as an incremental git bundle into the repository's bare
   cache on the host (one per repository, so only the first sync carries the whole
   history), and checks it out into a per-run worktree that is removed afterwards. The
   cache keeps the newest 1,000 job refs (`refs/fleetq/*`);
4. copies the logs and result back.

A check's sync (step 3) has its own limit, `sync_timeout` (default `15m`). Meanwhile
`fleetq status` shows its stage (`sync`, then `upload` with the bundle's size, then
`supervise`), and the job's stderr says what it sends (`== sync: ...`). A sync past the
limit ends the attempt as `timed_out`, "sync to <host> exceeded 15m (bundle N MB)": a
setup failure, retried like any watchdog kill, preferably on another host.

### Shipping a job's source

A raw job on a remote host starts in an empty scratch directory, so a command that
needs a tree used to need that tree copied to every host the job might be placed on.
`submit --source` (MCP: `source`) ships it with the job instead:

```sh
fleetq submit --source . -- bun test              # this work tree, as it is now
fleetq submit --source main -- cargo build        # the tree of a git revision
fleetq submit --source ../fixtures -- ./run.sh    # any directory
```

- A directory in a git work tree ships what git would commit now: tracked files as they
  are on disk and untracked files that are not ignored, so no `node_modules` or build
  output. fleetq snapshots it through a temporary index; the repository's own index
  and HEAD are untouched. A subdirectory ships only itself.
- Any other directory ships every file under it.
- Anything else is read as a git revision of the repository at the job's cwd, and ships
  that commit's tree.

The source is packed when the job is submitted (at most 1 GiB packed), so later edits
do not reach it. Wherever the job runs it starts in a fresh copy, `jobs/<id>/src` in its
directory on that host, removed when the run ends; a retry unpacks it again. The packed
copy stays with the job on the daemon's machine until the job ends. `fleetq status`
shows `source` (what was shipped and its size), and the stage `upload` while it is sent
(`== source: sending N MB to <host>` in stderr). The host's own `tar` unpacks it, so a
host running an older fleetq takes it too.

A dropped connection does not end the remote job. The host's supervisor runs it on,
and the helper looks for the run with short ssh commands every 2 s: once its result is
there, the logs and result come back as usual. The helper stops looking at the job's
own deadline (plus 90 s), or after 5 minutes in which the host answers nothing; then
the job ends as `stalled` with "link lost: ...". A stop asked for while the session is
down (a cancel, a daemon shutdown, a memory pool kill) reaches the host as a `cancel`
file in the run's directory. To stop the remote job, the daemon's side sends its
helper SIGTERM first, so the helper can pass the stop on; the helper is killed 40 s
later if it has not ended. A job on the daemon's own machine still ends when the
daemon goes away.

ssh can stay open for many minutes over a connection that is gone (the daemon's machine
slept, the network changed), so each side also watches the other:

- A host's supervisor reports that it is alive every 5 s, from before the job starts
  to after its end hooks (only for a helper, which asks for it; a local supervisor
  sends its daemon nothing new). Once the helper has seen one such report, 60 s
  without any word from the host is a lost session: the helper gives it up and looks
  for the run as above. A job whose run cannot be found ends as `stalled` with "link
  lost: connection to <host> lost after N s of silence". It is not retried, because the
  run may still be going on the host and a retry could run beside it: check the host,
  then resubmit. A host that has never sent the report (fleetq v0.1.7 or older, or a
  supervisor that has not started) is not judged this way.
- The helper sends the host a heartbeat every 5 s. When they stop for 60 s, a job that
  a memory pool had paused there is resumed. Nothing is killed for it: a job ends on a
  lost daemon when the connection closes, as before.

Every run after a killed one (a retry, or a rerun after a kill by a memory pool) has a
directory of its own on the host, `jobs/<id>.rerun-<n>`, so it never meets an earlier
run that is still ending or overwrites its logs.

A job holds three or four ssh connections to its host: its supervisor, two log
followers that start once the supervisor has spoken, and a dispatch holder when hooks
ask for one. These use connections of their own (`ControlMaster=no`), whatever the ssh
configuration says, so sshd's `MaxStartups` (default `10:30:100`) limits how many jobs
can start on a host at the same moment; raise it on a host with many runners.
`ssh_options` (for example `ControlMaster=auto`, `ControlPersist=10m`) still lets the
short commands around a job reuse a connection. Each of those has a limit of 120 s,
and the upload of a commit bundle 2 h.

### Probes

`fleetq probe [--host H] [--] <argv...>` (MCP: `fleetq_probe`) runs a short command on a
host now and prints its output, for a quick look such as `uptime`, `ls` or
`git status`:

```sh
fleetq probe --host build-box -- uptime
```

A probe is not a job. It has no job record, queue, workspace, setup, hooks or memory
reservation, and it skips the scheduling pipeline and its load gates. The host's fleetq
(`fleetq __probe-run`) runs it under the job supervisor with fixed limits: 60 s,
256 MiB for the process tree, output cut at 64 KiB per stream, `nice 10`, stdin closed,
no stall watchdog, and a temporary working directory that is removed afterwards. The
command gets the host's own `PATH`, `HOME`, `USER`, `LOGNAME`, `SHELL`, `TMPDIR`,
`LANG`, `LC_ALL` and `LC_CTYPE`, then `[hosts.env]`; nothing from the caller's environment. Without
`--host` it runs on the local host. The CLI exits with the command's status.

Probes have limits of their own: at most 2 running per host and 4 per owner (the
session, or `anonymous`), and at most 30 started per minute per owner and 60 per host.
A refused probe fails with code `probe_refused`, naming the limit and when to retry.
Probes are refused while admission is closed for maintenance.

Each probe adds one line to `probes.jsonl` in the daemon's state directory: time,
owner, host, argv, how it connected, exit, duration, peak memory, and the first 4 KiB
of each stream. Lines older than `retention` are pruned.

On an ssh host, probes share one ssh master of their own: `ControlMaster=auto`,
`ControlPersist=10m`, and a control socket under `<state>/ssh/`. These options come
before the host's `ssh_options`, so a host's `ControlMaster=no` does not apply to
probes, and no job or interactive session uses this master. A stale socket that fails
`ssh -O check` is closed first. When a probe fails on the connection through the
master (ssh exits 255), fleetq closes the master with `ssh -O exit` and runs the probe
once more on a connection of its own. The first probe to a host pays for the
connection; later ones reuse it. A state directory whose path would make the socket
longer than a unix socket allows gets no master, and every probe connects directly.

### Host hooks

A host can run shell commands when a matching job starts and ends. `when` is the same
matcher as in rules. For example, a lock file while high-priority work runs, so other
tools on that host can yield to it:

```toml
[[hosts.hooks]]
name = "priority-lock"
when = { priority = "high" }
at = "dispatch"
on_start = 'mkdir -p ~/.fleetq-locks && echo "$FLEETQ_PID $FLEETQ_STARTED" > ~/.fleetq-locks/"$FLEETQ_JOB_ID".lock'
on_end = 'rm -f ~/.fleetq-locks/"$FLEETQ_JOB_ID".lock'
```

- Hooks run on the job's host, inside its supervisor: `on_start` once the job has
  started, `on_end` after it ended. Each is bounded to 10 s and never fails the job.
- `at = "dispatch"` runs `on_start` as soon as a remote job is placed, before its commit
  is synced and its setup runs. A holder process (`fleetq __hold`) on the host runs the
  hook and lives until the job ends, so `FLEETQ_PID` is alive for the job's whole
  stay on the host. The holder runs `on_end` when the job ends, or with
  `FLEETQ_STATE=interrupted` if its connection drops. On a local host, dispatch is start.
- Environment: `FLEETQ_JOB_ID`, `FLEETQ_HOST`, `FLEETQ_PRIORITY`, `FLEETQ_KIND`,
  `FLEETQ_WHAT`, `FLEETQ_LABELS`, `FLEETQ_SESSION`, `FLEETQ_REPO`, `FLEETQ_ATTEMPT`.
  `on_start` also gets `FLEETQ_PID` and `FLEETQ_STARTED` (ISO UTC); `on_end` gets
  `FLEETQ_STATE`. Each `key=value` label becomes `FLEETQ_LABEL_<KEY>`, so
  `--label pane=build` gives `FLEETQ_LABEL_PANE=build`.
- If a supervisor is lost, `on_end` still runs: the daemon runs it for local jobs, and
  over ssh for remote ones. Make it idempotent.

### Lanes

A check normally runs in a fresh worktree that is removed afterwards. A lane is a named,
persistent checkout instead, for work that keeps state between jobs or that other jobs
point at by path (an eval harness that reads a second repository from its lane):

```toml
[[repos]]
name = "web"
match = "github.com/acme/web"
lanes = { root = "lanes/web", stash = [".eval-artifacts"], keep = ["node_modules"] }
```

```sh
fleetq check 'run:bun run eval' --lane nightly --label mac
```

- The lane is `<root>/<name>` on the job's host (`root` is relative to the host's home,
  or absolute). It is cloned once; each job moves it to the commit, moves the `stash`
  paths to `stash_dir/<name>-<time>/` (default: `stash` next to `root`), and cleans every
  other untracked path except `keep` (default `node_modules`). An existing clone at that
  path is reused.
- One job per lane on a host at a time. A lane job always runs: it is never cached or
  joined, and starts no baseline or re-run.
- Lanes are per host. A lane job carries the label `lane=<name>`, so one rule pins all
  lane work: `when = { labels = "lane=.*" }`, `require = { host = "mac" }`.

## Disk: workspaces

A workspace is anything fleetq makes on a host that takes disk: a lane, a repo cache
(`<root>/repos/*.git`) or a job directory (`<root>/jobs/<id>`). Each host keeps a registry
of its workspaces in `<root>/workspaces.json`. Only the host's own `fleetq` writes it: the
job supervisor records what each job uses, and a background scan every
`disk_scan_interval` finds caches and job directories, forgets what is gone and measures
sizes. A listing never measures, so a workspace has no size until the first scan after
it was used.

```sh
fleetq workspaces                    # every host: name, kind, owner, size, age, state
fleetq workspaces --host host-a --mine # this pane's or session's workspaces on one host
fleetq pin web/nightly               # mark a workspace to keep
fleetq unpin web/nightly
```

- **Names.** A lane is `<repo>/<lane>`, a cache `cache/<id>`, a job directory `job/<id>`.
  The same lane name can exist on several hosts; `--host` narrows a command to one.
- **Owner.** The `pane=` label of the job that made or last used the workspace
  (`pane=build`), else that job's session, else `unknown`. `--mine` selects by
  `--pane` (default `$FLEETQ_PANE`) and `--session` (default `$FLEETQ_SESSION`).
- **In use.** Never stored, always computed: a job placed on the host uses the
  workspace (its lane, its repo cache, its directory); the daemon still serves the job's
  logs (this machine's job directories, until `retention`); a git lock (`.git/*.lock`) or a `.fleetq-lock` file is inside it; or a process has its
  working directory inside it.

### Archives and restore

An archive is what remains of an evicted lane:
`<root>/archives/<repo>/<lane>-<time>.tar.zst`. It holds what nothing else can rebuild:

- HEAD, the branch and the lane's refs, with a git bundle of the commits the host's repo
  cache lacks (often none). The cache keeps the commits the bundle builds on until the
  archive is restored or purged;
- `git diff --binary HEAD`;
- untracked files that are not ignored, up to 64 MiB in total (larger ones are listed in
  the manifest as skipped);
- the lane's `stash` paths in full, ignored or not: they are a run's results;
- a `manifest.json` with the owner, the repo's setup steps and the ignored paths that
  were dropped, by name.

Ignored files are never archived: `node_modules`, `dist`, build caches and `.env` files
are named in the manifest and go with the working copy.

```sh
fleetq restore web/nightly --host host-a
```

`restore` rebuilds the lane where it was: it clones from the repo cache, adds the bundle,
checks out HEAD, applies the diff and copies the files back. It then checks that HEAD and
the diff match the archive, reruns the repo's `setup` steps (`--no-setup` skips them) and
deletes the archive. It refuses to restore over an existing working copy. A failed
restore leaves nothing behind and keeps the archive.

- Changes come back staged: the diff is applied to the index as well as the files.
- Setup runs with the host's `[hosts.env]`, without `setup_env` values. A step that
  needs one fails; the result says `setup: failed: …` and the working copy stays. The
  lane's next job runs setup in full.
- A job sent to an archived lane starts it fresh, as a lane job always resets its lane.
  The archive stays, and `fleetq workspaces` lists it under its own name,
  `<repo>/<lane>@<time>` (kind `archive`), until someone restores or purges it.
  `fleetq restore web/nightly@20261209T010203Z` restores that archive; `fleetq restore
  web/nightly` restores the newest.
- An archive is created only when every ref and HEAD can come back from the cache or
  the bundle. The file is readable by its owner only.
- Result paths under a symlinked directory are not archived (the manifest lists them as
  skipped), and a restore never writes through a symlink.

### Clean

```sh
fleetq clean web/nightly             # archive one lane (--purge deletes it)
fleetq clean --mine                  # everything this pane or session owns
fleetq clean --older-than 3d         # everything unused for three days
```

`clean` frees disk and prints the GiB freed. It refuses anything in use or pinned and
says why. A sweep (`--mine`, `--older-than`) exits 0 when it spared something; a
workspace named on the command line that stays makes the command exit 1.

- **A lane is archived, not deleted**, and `fleetq restore` brings it back.
- **A repo cache or job directory is deleted.** Both can be made again. A cache that an
  archive builds on is refused until that archive is restored or purged, and so is a
  cache someone pushed work to, unless `--purge` is given.
- **`clean` says what it drops.** Whatever goes with a lane and is in no archive (an
  ignored file that is not bulk, untracked files over the cap, a nested repository) is
  listed under the lane.
- `--purge` deletes a lane and every archive of it. `fleetq clean <repo>/<lane>@<time>
  --purge` deletes one archive.
- A job whose lane a clean or restore holds waits for it (10 minutes, or
  `FLEETQ_HOLD_WAIT` on the host), then goes back to the queue without using up an
  attempt.

### GC

The daemon runs GC on every host each `disk_scan_interval`, starting one interval after
it starts. `fleetq gc [--host h]` runs it now, and `fleetq gc --dry-run` changes nothing
and reports what it would evict and what it would spare, with the reason for each.

```toml
[[hosts]]
name = "host-a"
min_free_disk = "15GiB"         # the floor: placement holds jobs below it
disk_high_water = "50GiB"       # GC evicts while free disk is below this
min_age = "3d"                  # GC leaves anything used more recently alone
adopted_min_age = "14d"         # the same for adopted lanes
archive_budget = "20GiB"        # the most the archives may take
archive_max_age = "30d"         # an archive that holds no work is purged past this
archive_untracked_cap = "64MiB" # untracked files an archive keeps, in total
archive_bulk = ["coverage"]     # more ignored names GC may drop with a lane
```

**GC never destroys the only copy of uncommitted work.** A lane is archived, never
deleted, and GC purges an archive only when the archive holds nothing that exists nowhere
else: no diff, no untracked or result files, and every commit it carries is reachable
from a job's ref (`refs/fleetq/*`) in a repo cache on the host, which means the
repository the job was sent from has it. A commit only the archive itself keeps in the
cache, or that someone pushed there, does not count.

What this rule does not cover:

- **Committed work you later discard at the source.** An archive whose commits are all
  reachable from job refs counts as holding no work, because the repository the job
  came from has them. If you later rebase or delete those commits there, they can be
  gone for good once the archive is purged. That is committed work you discarded
  yourself, never uncommitted work.
- **Git LFS.** LFS objects that were committed in a lane but not pushed are not
  detected. Any other archive goes only when someone asks for it by name
(`fleetq clean <name> --purge`), whatever has happened to its lane since.

- **A repo cache no check uses any more** goes once it is unused past `min_age`,
  whatever the free disk. fleetq 0.1.8 and older gave every check a cache of its own on
  its host; now each repository has one, so those per-check caches are never used again.
  A cache whose repository fleetq did not record waits for the high-water pass below.
- **Below the high-water mark** GC evicts workspaces until free disk is back above it:
  repo caches first, then job directories, then adopted lanes and lanes with no owner,
  then owned lanes, and within each the one unused longest first. Caches and job
  directories are deleted. A lane is archived, never deleted.
- **GC goes through `clean`**, so it never takes a workspace that is pinned, in use, or
  that an archive builds on. Each workspace is locked and then read again, so a job, a
  pin or an edit that lands while GC runs is seen. GC also leaves alone:
  - a workspace used within `min_age`, or for an adopted lane within `adopted_min_age`
    (default `14d`). fleetq cannot see an adopted lane being used, so there it also looks
    at the change times of the lane's files (not in `.git`, `node_modules`, `target`,
    `dist`, `build`, `.venv` or `.next`). A lane with more than 50,000 files is too large
    to look through and is left for `fleetq clean <name>`;
  - a repo cache a live lane on the host was cloned from (purged first, that lane's
    archive would have to carry the whole history);
  - a workspace on another volume than the fleetq root, since evicting it frees nothing
    there;
  - a lane whose archive would leave work out: untracked files over the cap, a nested
    repository, a submodule with changes or unpushed commits, tracked files marked
    `skip-worktree` or `assume-unchanged`, commits only the reflog reaches, or an ignored
    path that is not recognised bulk. Bulk is `node_modules`, `target`, `dist`, `build`,
    `.venv`, `.next`, the Python and JS tool caches, and the names in the host's
    `archive_bulk`. A bulk name matches a directory or file of that name at any depth
    (`docs/build/` as well as `build/`), so name only what is never written by hand.
    `fleetq clean <name>` archives such a lane anyway and lists what it drops. A gap
    does not pass with time: a lane with commits only its reflog reaches (common for
    an adopted lane left detached) is spared on every run, and freeing it takes
    `fleetq clean <name>`;
  - a repo cache that holds refs fleetq did not write: someone pushed work to it from a
    lane, so it cannot be made again. A cache whose refs cannot be read is kept for the
    same reason. `fleetq clean <cache> --purge` deletes either.
- **It stops** when free disk is back above the mark, or when what it freed covers the
  shortfall measured at the start (free space does not always rise when files go).
- **Archives.** An archive that holds no work goes when it is older than
  `archive_max_age`, or, oldest first, while the archives are over `archive_budget`;
  never within `min_age` of being made. An archive made before v0.1.7 has no record of
  what it holds and is treated as holding work. The archives of a pinned workspace stay
  and do not count against the budget.
- **A full budget stops lane evictions.** When the budget is full of archives GC may not
  purge, it archives no more lanes and lists those archives with the reason (in its
  output and in the notice) until some are restored or purged, or `archive_budget` is
  raised.
- **One run at a time** per host. A second `fleetq gc` answers that GC is already
  running.
- **`disk_gc`** (top level) turns the daemon's own runs on or off; `fleetq gc` works
  either way. The default is on for the daemon on its standard state directory and off
  for a daemon started with another `--state-dir`, which shares the machine's lanes but
  not the standard daemon's locks. Setting `disk_gc = true` on such a daemon lets it
  archive lanes at paths the standard daemon's jobs use, without seeing their locks: do
  that only where the two share no lane root.

When GC cannot bring free disk back above the floor (`min_free_disk`), the host has
`~/fleetq/NEEDS-DISK`: a Markdown file whose first line is a one-line summary, followed by
the free space, the floor and the high water, the largest workspaces with owner and idle
time, what GC did and what it could not evict. fleetq removes the file once free disk is
back above the floor. A notice written for another fleetq root on the same machine is
never overwritten or removed.

`fleetq archives [--host h] [--mine]` lists the archives, oldest first, with owner, size
and age.

### Adopting lanes fleetq did not make

```sh
fleetq adopt lanes/web --repo web --host <host-a> --dry-run
fleetq adopt lanes/web --repo web --host <host-a>
```

`adopt` registers each git checkout directly under the directory (relative to the host's
home, or absolute) that the registry lacks, as kind `adopted` with owner `unknown`. Its
last use is the newest change time of the directory, `.git/HEAD`, `.git/index` and the
files in the lane (a lane too large to look through counts as used now). From then on `clean` and GC treat it like a lane, with the repo's
`stash` paths and setup steps for its archive, except that GC waits `adopted_min_age`
(default `14d`) instead of `min_age`.

- The directory must be the `lanes.root` of the `--repo` repo, written relative to the
  home, as `~/…` or as the absolute path. `adopt` refuses any other directory, and any directory that is or holds the home directory or the fleetq root:
  those hold checkouts people work in. `--force` overrides both.

- Nothing is deleted, moved or changed in the lanes.
- A lane the registry already has keeps its record and owner, so adopting again changes
  nothing.
- A lane something is using (a job, or a process working inside it) is registered
  pinned, and the output says why. `fleetq unpin` releases it later.
- Only the directory's own entries are listed. A symlink is not followed, a directory
  without `.git` is skipped, and of two directories whose names make the same workspace
  name only the first is adopted.

## Safety

- **Environment allowlist.** A job inherits only `PATH, HOME, USER, LOGNAME, SHELL,
  LANG, LC_*, TERM, TMPDIR, TZ` and `env_allow`. Credential-shaped values are dropped,
  and credential-shaped `--env` overrides are refused unless the daemon sets
  `allow_secret_env`. The caller's environment is never stored as-is. On a remote
  host, the remote login's own `PATH`/`HOME` replace the caller's.
- **A private temporary directory per run.** `TMPDIR`, `TMP` and `TEMP` point at a
  new `/tmp/fleetq-<job id>-XXXXXX` (mode 0700), removed with everything in it when the
  run ends; a retry gets a new one. The caller's `TMPDIR` never reaches a job. Tools
  that read `TMPDIR` (Python's `tempfile`, Node and Bun's `os.tmpdir()`, Go, Rust, GNU
  `mktemp`) stop sharing files across jobs. Two things still share: a fixed path such as
  `/tmp/build.log`, and macOS's own `mktemp`, which ignores `TMPDIR` and uses the
  per-user temporary folder. Write `$TMPDIR/build.log` and `mktemp "$TMPDIR/x.XXXXXX"`.
- **Scoped tokens** for the HTTP MCP adapter. A token line is `<token> read,submit,cancel,probe,label:<name>`.
  Label scopes decide who may submit labelled (for example pinned or privileged) work.
  `probe` allows `fleetq_probe`, which runs a command on any host without rules, so
  label scopes do not cover it.
  A bare token line keeps full access.
- **Watchdog.** These kill the whole process tree: SIGTERM, then cleanup confirmed by
  process identity, not just by PID.
  - timeout;
  - memory cap: RSS on Linux, physical footprint on macOS;
  - stall: CPU flat for `stall_after` while memory is under pressure (cgroup v2
    `memory.events` high events on Linux, the VM pressure level on macOS). A Linux host
    with no cgroup that sets `memory.high` has no pressure signal, so there a flat job
    counts as pressured. The thresholds come from the job's stall class (see below), and
    the stop message names the class, what chose it, the thresholds, the CPU the job
    burned and where the pressure reading came from;
  - OOM attribution from the cgroup's `oom_kill`.
- **A job ends with its command.** When the command exits, whatever it left running is
  killed: a `cmd &`, a server it started, a daemon that forked away (fleetq tracks
  descendants by identity, not by process group). The job's stderr then ends with
  `fleetq: the command exited and left 2 processes running; killed: 4242 node, 4243 sleep`.
  To keep a background process for the whole job, wait for it in the command
  (`cmd & ...; wait`); a process that must outlive the job does not belong in one.
- **One retry** at low priority, carrying the task outline. It prefers a host other
  than the one that killed it. Every kill goes to `failures.jsonl` (`fleetq failures`).
- **Bounded queue** (`max_pending`) and per-host slots.

fleetq coordinates cooperating agents under one account. It is not a boundary against
untrusted code.

## Configuration reference

Top level:

| Key | Default | Meaning |
| --- | --- | --- |
| `queues` | `1s … 600s` | Timeout buckets; a job's limit rounds up to one. |
| `default_timeout`, `default_max_memory` | `10s`, `4GiB` | For jobs that do not say. |
| `memory_mode` | `reserved` | `reserved` or `shared` (see Memory modes). |
| `default_expected_memory` | `1GiB` | Shared mode: the expected peak of a job with no history and no declared memory. |
| `max_pending` | 10000 | Waiting jobs, all priorities. |
| `max_attempts` | 2 | 1 or 2: whether a watchdog kill retries once. |
| `session_ttl` | `20m` | Silence after which a session's jobs are cancelled. |
| `priority_aging` | `20m` | A waiting job rises one priority level per interval. |
| `stall_after`, `stall_min_cpu`, `stall_requires_pressure` | `5m`, `1s`, `true` | Stall detection; `stall_after = "off"` disables it. These are the `default` stall class. |
| `[stall_classes.<name>]` | | Other stall classes, with any of the three keys above; unset keys take the top-level values. `wait` is built in, with the stall watchdog off. |
| `sync_timeout` | `15m` | The longest a remote check may take to send its commit to its host. |
| `env_allow`, `allow_secret_env`, `[env]` | | Environment policy. |
| `disk_scan_interval` | `5m` | How often each host's workspaces are found and measured, and its GC runs (see Disk). |
| `disk_gc` | `true` | Whether the daemon runs GC on its own. |

A job's stall class comes from `--stall-class` at submit (MCP: `stall_class`), else the
first rule with a `class` effect that matches it, else `default`. Use `wait` for work
that sits idle on something else, such as a model or a network call; its queue's
wall-clock limit still bounds it:

```toml
[stall_classes.batch]
stall_after = "30m"

[[rules]]
name = "model-bound"
when = { labels = "model-bound" }
class = "wait"
```

The class is chosen when the job starts and shown in its record as `stall.ran_under`.

The tables:

- `[[hosts]]`: `name`, `ssh`, `ssh_options`, `bin`, `root`, `tags`, `runners`,
  `heavy_runners`, `memory_cap`, `max_load`, `max_load_high`, `min_free_disk`,
  `disk_high_water`, `min_age`, `adopted_min_age`, `archive_budget`, `archive_max_age`,
  `archive_untracked_cap`, `archive_bulk` (see GC), `[hosts.env]`, and `[[hosts.hooks]]` with `name`, `when`, `at`, `on_start`, `on_end`.
  `setup_env_from` (ssh hosts) maps a variable name to a command run on that host just
  before a repo's setup; its output is the variable's value for the setup steps of repos
  that list it in `setup_env`, never logged, and unset before the check.
  `max_load` (default: the core count) holds new jobs while the 1-minute load is at or
  above it; `max_load_high` is the limit for high-priority and emergency jobs, so urgent
  work is not held behind background load.
  Memory mode keys: `memory_mode` (default: the top-level value); and for `shared`,
  `pool` (default: `memory_cap` when set, else physical memory less `headroom`),
  `headroom` (default `4GiB` on macOS, `8GiB` on Linux), `low_water` (0.75),
  `high_water` (0.90), `critical` (0.97), `max_pause` (`10m`) and `kill_requeue`
  (default true; false only pauses at `critical`). `runners` defaults to 2 on a `reserved` host and to no limit on
  a `shared` one.
- `[[rules]]`: `name`, `when`, and one of `require`, `prefer`, `refuse`, `external`, `class` (a stall class).
- `[[repos]]`: `name`, `match`, `base`, `setup`, `labels`, `touched`, `tests_check`,
  `lanes` (`root`, `stash`, `stash_dir`, `keep`), `toolchain` (each `name`,
  `version_file`, `command`: the checkout's pinned version must equal the command's
  output, or the check fails as `setup_failed` with both versions), `setup_env`
  (variables the setup steps get from the host's `setup_env_from`), `run_memory` (the
  memory cap of a `run:` check submitted without `--mem`), and
  `[repos.checks.<name>]` with `run`, `parser` (`tsc`, `bun`, `cargo`, `generic`),
  `heavy`, `heavy_over`, `timeout`, `memory`.

## Building

`cargo build --release --locked`. CI runs `cargo fmt --check`, `clippy -D warnings`,
unit tests, and the Python integration suites (`tests/*.py`) on macOS and Linux. A `v*`
tag publishes release binaries for Linux x86_64/aarch64 and macOS aarch64/x86_64, each
with a `.sha256`, plus `SHA256SUMS`. The release notes are the version's `CHANGELOG.md`
section.

## Releasing

Every user-visible change adds a fragment to `changelog.d/` ([format](changelog.d/README.md)).
To release, on an up-to-date, clean `main`:

```sh
scripts/release.sh --dry-run 0.1.6   # shows the version bump, the CHANGELOG section and the git commands
scripts/release.sh 0.1.6
```

The script refuses an empty `changelog.d`, a dirty tree, a tag that already exists here
or on `origin`, a version not greater than `Cargo.toml`'s, and a branch other than `main`
(`--branch` overrides it for testing). It sets the version in `Cargo.toml` and in
`Cargo.lock`'s `fleetq` entry, rolls the fragments into `CHANGELOG.md` under
`## v0.1.6 (<date>)`, commits `release: version 0.1.6`, tags `v0.1.6` and pushes `main`
and the tag together. The tag starts `.github/workflows/release.yml`.

When GitHub Actions cannot run (billing, an outage), build and publish the bundles from
the hosts after the tag is pushed:

```sh
scripts/release.sh --local --dry-run 0.1.6   # prints each host's build script and the uploads
scripts/release.sh --local 0.1.6
```

`--local` clones the tag from GitHub into a temporary directory on each host over ssh,
checks the clone is the tagged commit, and builds and packages each bundle with
`scripts/package.sh`, the same script release.yml uses. The hosts build in parallel. The
bundles and their `.sha256` files land in `dist/vX.Y.Z/` with `SHA256SUMS`, and the script
creates the GitHub release with the version's `CHANGELOG.md` section as notes, or replaces
the assets of an existing one.

| Target | Built on | How |
| --- | --- | --- |
| `aarch64-apple-darwin` | `<host-a>`, a macOS host (`FLEETQ_MAC_HOST`, required) | native `cargo` |
| `x86_64-apple-darwin` | `<host-a>` | `rustup target add x86_64-apple-darwin`, then `cargo` |
| `x86_64-unknown-linux-gnu` | `<host-b>`, a Linux host (`FLEETQ_LINUX_HOST`, required) | `cargo` if installed, else rootless `podman` with `rust:1-bookworm` |
| `aarch64-unknown-linux-gnu` | skipped | no arm64 Linux host; only release.yml builds it |

The builds use plain ssh rather than `fleetq submit`: the release path should not depend
on the coordinator daemon it is about to replace.

## License

MIT; see [LICENSE](LICENSE).
