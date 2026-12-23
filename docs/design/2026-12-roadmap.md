# Roadmap design: stall classes, probes, dependency cache, secret leases, coordinator resilience

Status: proposal. Base: `main` at `eb32e05` (release 0.1.8). Every `file:line` below
points into that commit.

This document covers five asks (F1 to F5). Each section gives the behaviour the code has
today, a design, and a decision table. Costs are rough engineering days for one person
who knows the code, including tests. The last sections cover cleanup and compatibility,
and the build order.

Example names are generic: `primary` is the machine that runs the daemon and the
submitting agents, `host-a` is a macOS execution host, `build-box` is a Linux one.

## Summary of findings that change the asks

- The stall watchdog has no per-job or per-label override, as reported. Two details make
  it worse than the sketch assumed. On a Linux host whose cgroup has no `memory.high`,
  "pressure required" is a no-op: the pressure source is `AlwaysPressure`
  (`src/watchdog.rs:215`). And one pressured sample anywhere in a window marks the whole
  window pressured (`src/watchdog.rs:79`).
- A lost ssh link is recorded as `stalled` (`src/remote.rs:346`), the same state as a
  watchdog stall. `fleetq failures` cannot tell the two apart by state.
- "daemon control channel closed" is the supervisor's reason for killing a job when its
  stdin reaches EOF (`src/supervisor.rs:624`). The same supervisor binary runs on the
  coordinator and on each host, so this fires in two places: on `primary` when the daemon
  exits, and on a host when the job's ssh session drops. b368f7d and e0c4567 made the
  helper judge a silent link by keepalives and stop retrying a lost link. They did not
  change the kill on EOF, and their own comment says so (`src/supervisor.rs:196-200`).
- A daemon crash kills every running job. Any error returned from `reap` or `dispatch`
  ends the daemon's main loop (`src/server/mod.rs:469`, `:481`), for example a
  supervisor event line over 64 KiB (`src/server/lifecycle.rs:23`). Every supervisor then
  sees EOF and kills its job. Recovery after the restart marks each such job
  `interrupted` and never reruns it (`src/server/recovery.rs:131-132`).
- The 60 s probe target in F2 is measured as far off today. A 143 ms command submitted
  through MCP to `build-box` took 65.8 s from start to finish. The same command on
  `host-a` took 5.5 s. Most of that is ssh setup for three to four connections per job
  (cause on `build-box` not yet traced; a guess is sshd's `UseDNS` or `MaxStartups`).

## F1. Stall classes and clear kill reasons

### Current behaviour

- Three global settings: `stall_after`, `stall_min_cpu`, `stall_requires_pressure`
  (`src/config.rs:70-75`). Defaults are 5 min, 1 s of CPU, pressure required
  (`src/config.rs:116-118`). `"off"` disables the watchdog (`src/config.rs:237`).
- `RuleConfig` holds only `when`, `require`, `prefer`, `refuse` and `external`
  (`src/rules.rs:50-61`). No rule can change a job's limits.
- `Request::Submit` has no stall field (`src/model.rs:519-541`), and the enum is
  `deny_unknown_fields` (`src/model.rs:517`).
- `launch` copies the global values into every job's `RunSpec`
  (`src/server/placement.rs:155-157`). The ssh executor forwards the spec unchanged to
  the host and runs its own local helper with the watchdog off (`src/executor.rs:85`).
- The supervisor builds a `Stall` monitor from the spec (`src/supervisor.rs:842-860`).
  The pressure source is the macOS VM pressure level, or rising `memory.events high` in
  the nearest cgroup with `memory.high` on Linux, or `AlwaysPressure` when Linux has no
  such cgroup (`src/watchdog.rs:208-224`).
- The kill message is `under {min_cpu} ms of CPU in {window}s while memory was under
  pressure` (`src/watchdog.rs:89-92`). It does not say which setting applied, how much
  CPU the job burned, or whether pressure was measured or assumed.
- A stall is a watchdog kill, so a job with attempts left is retried at low priority
  (`src/model.rs:374-379`, `src/server/lifecycle.rs:142-170`).
- EOF on the supervisor's control pipe ends the job as `interrupted`, "daemon control
  channel closed" (`src/supervisor.rs:624-629`). A daemon SIGTERM sends `S` to every
  supervisor, which interrupts every job (`src/server/mod.rs:463-467`).
- After a restart, recovery waits 5 s for a previous supervisor and then quarantines the
  job's memory and marks it interrupted (`src/server/recovery.rs:108-133`).

### Design

**Stall classes.** A named set of watchdog thresholds:

```toml
[stall_classes.wait]
stall_after = "off"            # idle model-bound work: the queue timeout is the bound

[stall_classes.batch]
stall_after = "30m"
stall_min_cpu = "1s"
stall_requires_pressure = true

[[rules]]
name = "model-bound"
when = { labels = "model-bound" }
class = "wait"
```

- A class sets any of the three fields. Unset fields fall back to the global values.
  The global values are the class `default`.
- `wait` is built in (watchdog off) and can be redefined in the table.
- A job's class comes from, in order: the submit field `stall_class` (CLI
  `--stall-class`, MCP `stall_class`), the first matching rule with a `class` effect,
  then `default`. An unknown class name is refused at submit.
- The job record stores the requested class and, at launch, the class it ran under
  and where that came from (`submit`, `rule:<name>` or `default`), as
  `stall.ran_under`. The resolved thresholds go into `RunSpec` at launch, so a
  reload never changes the limits of a running job.

**Kill reasons.** A stall stop names the class and what chose it, the thresholds, the
CPU the job burned, and where the pressure reading came from:

```text
stall class default (default): 12 ms of CPU in 301 s, under stall_min_cpu 1000 ms per
stall_after 300 s; memory pressure measured: the macOS memory pressure level was warn
or critical
```

The pressure source is one of: measured (macOS level, or cgroup `memory.high` events),
assumed (a Linux host with no such cgroup), or not required by the class. A lost link
gets the message prefix `link lost:`. Its state stays `stalled` for compatibility (see
the decision table). A structured `stop` object on `Outcome` can follow when a reader
needs the facts as fields.

**A closed control channel never kills a job on a host.** Building F1 showed that EOF
on the control channel is also how a remote job is stopped today: to cancel, time out or
pool-kill a remote job, the coordinator's supervisor SIGKILLs the helper, ssh drops, and
the host's supervisor kills on EOF. So the change has three parts:

1. The helper asks the host's supervisor to detach on EOF (`detach_on_eof` in the spec;
   an older host ignores it and keeps today's behaviour). On EOF that supervisor stops
   reading stdin, resumes a paused job, points its own stdout and stderr at
   `/dev/null`, and lets the job run on under its own timeout, memory cap and stall
   class. A `cancel` file in the run's directory stops it; the file may hold `S` or `K`
   to stop it as a shutdown or a pool kill. It writes `result.json` as before.
2. A deliberate stop reaches the host explicitly. For a remote job the coordinator's
   supervisor writes the reason (`C`, `S` or `K`) to `stop-request`, sends the helper
   SIGTERM, and kills it only after 40 s. The helper passes that byte on over the
   control channel, or as the `cancel` file when the session is down.
3. When ssh exits without a clean status, or the session goes silent, the helper looks
   for the run with short ssh commands every 2 s: result there, fetch it; supervisor
   alive, wait; supervisor gone, fetch what is there. It gives up at the job's deadline
   plus 90 s, or after 5 minutes in which the host answers nothing, and only then
   reports `link lost`.

The red run of the F1 tests reproduces the reported kill: a session cut after 2 s left
the job `interrupted`, "daemon control channel closed", signal 9.

A job on `primary` itself still ends when the daemon exits, and a daemon crash still
interrupts the local supervisor of every job. Making those survive needs recovery to
adopt a live supervisor (its result, its cancel path) and the service-manager changes;
both move to F5 phase 1. `S` (daemon shutdown) still interrupts jobs on purpose.

### Decisions

| Question | Options | Pick | Cost | Risk | Reverse |
|---|---|---|---|---|---|
| Where a class is chosen | (a) named classes, set by rule effect or submit field; (b) raw thresholds per submit; (c) per-host thresholds | (a) | 2 d | Low. Agents can pick `wait` for work that really stalls; the queue timeout still bounds it | Drop the `class` effect; jobs fall back to `default` |
| What `wait` means | (a) watchdog off; (b) long window, CPU floor 0 | (a) | in the above | A dead job runs to its queue timeout | Redefine `wait` in the table |
| Lost-link state | (a) keep `stalled` and the existing `link_lost` flag, prefix the message `link lost:`; (b) new state `link_lost` | (a) | 0.1 d | Low. A new state value would break readers that match on known states | Add the state later |
| Closed control channel | (a) host jobs detach now, local jobs in F5 phase 1; (b) both now; (c) keep killing after a grace window | (a) | 2-3 d | Medium. A stop now depends on the helper getting SIGTERM and the host reading the cancel file; a dead host holds the job's slot for up to 5 minutes before `link lost` | Stop setting `detach_on_eof` in the helper |
| Kill reason shape | (a) message that names class, source, thresholds, CPU and pressure source; (b) also an additive `stop` object | (a) now, (b) when a reader needs fields | 0.5 d | Low | n/a |

## F2. A lightweight probe class

### Current behaviour

- Every command is a job: it goes through admission, the pipeline's limits
  (`RunnerSlots`, `HeavySlots`, `LaneBusy`, memory, `Room` with the load gate;
  `src/pipeline.rs:165-172`, `:491-541`), a job directory, a supervisor, and on a remote
  host three or four ssh connections (`README.md:362-365`).
- Job sessions use connections of their own: `ssh_own` forces `ControlMaster=no` and
  `ControlPath=none` (`src/remote.rs:121-136`). Short commands around a job go through
  `ssh`, which may share a master if `ssh_options` allow it (`src/remote.rs:111-118`).
- `ssh_command_with` puts fleetq's options before the host's `ssh_options`
  (`src/hosts.rs:300-307`). ssh keeps the first value it sees for an option, so options
  fleetq passes win over the host's.
- Measured: 65.8 s end to end for a 143 ms command on `build-box`, 5.5 s on `host-a`.

### Why the hosts set `ControlMaster=no`

The live hosts' `ssh_options` set `ControlMaster=no` and `ControlPath=none`, so even
the short commands open a new connection each time. Likely reasons (inferred from the
code comment at `src/remote.rs:121-124` and ssh's behaviour):

1. A master that dies takes every multiplexed session with it.
2. After a network change a master can sit on a dead TCP connection until
   `ServerAliveInterval` times `ServerAliveCountMax` passes (60 s with the hosts'
   settings). Every new command through it hangs for that long.
3. sshd caps sessions per connection (`MaxSessions`, default 10). A busy master refuses
   the eleventh session.
4. A master from `~/.ssh/config` is shared with interactive use, and a `ControlPersist`
   master outlives the process that started it.

### Design

`fleetq probe [--host H] [--] <argv...>`, MCP tool `fleetq_probe`.

- **Not a job.** No job record, queue, workspace, setup, hooks or memory reservation.
  A probe runs on a daemon worker thread, like the deferred check preparation
  (`src/server/mod.rs:96-114`), so it never blocks the main loop.
- **Its own lane.** Probes bypass the pipeline. Their limits are their own: at most 2
  running per host, 4 per owner, plus token buckets of 30 per minute per owner and 60
  per minute per host. A refused probe says which limit refused it and when to retry.
- **Hard caps on the host.** The host's fleetq runs the probe under the existing
  supervisor code with a fixed spec: 60 s timeout, 256 MiB tree memory cap, stall off,
  monitor every 50 ms, `nice 10`, stdin closed, output capped at 64 KiB per stream. A new
  hidden subcommand `fleetq __probe-run` reads that spec from stdin and runs it in a
  temporary directory it removes afterwards.
- **Recorded.** Each probe appends one line to `probes.jsonl` in the daemon's state:
  time, owner (session or token label), host, argv, exit, duration, peak memory, and the
  first 4 KiB of each stream. The file is pruned with `retention`.
- **Fast path over a probe-only master.** The daemon keeps one ssh master per host for
  probes only, with `ControlMaster=auto`, `ControlPath=<state>/ssh/p-%C` and
  `ControlPersist=10m`. fleetq's options come first, so they win over the host's
  `ControlMaster=no`. This avoids each reason above:
  - Probes are short and safe to retry. A probe that fails on the master runs
    `ssh -O exit` and retries once on a direct connection.
  - The daemon runs `ssh -O check` every 15 s and restarts a master that fails it.
  - Probe concurrency per host (2) stays under `MaxSessions`.
  - The control path lives in fleetq's state, so no interactive session or job uses it.
- **Maintenance.** A probe is refused while admission is closed, like any submit.

Target: under 300 ms for `fleetq probe --host build-box -- uptime` with a warm master.
The first probe after start pays one connection setup.

### Decisions

| Question | Options | Pick | Cost | Risk | Reverse |
|---|---|---|---|---|---|
| Probe identity | (a) not a job, own log; (b) a job with a `probe` class that skips gates | (a) | 3 d | Medium. A second execution path to keep safe | Remove the subcommand; probes become ordinary jobs |
| Caps enforcement | (a) reuse the supervisor on the host; (b) `ulimit`/`timeout` in a shell wrapper | (a) | in the above | Low. macOS does not enforce `RLIMIT_AS`, so a wrapper could not cap memory there | n/a |
| Connection | (a) probe-only master, fallback to direct; (b) direct each time; (c) reuse the host's `ssh_options` | (a) | 1 d | Medium. A stale master costs one failed attempt | Config `probe_master = false` |
| Allowed during maintenance | (a) follow admission; (b) always allowed | (a) | 0 | Low | Flip the check |

## F3. Persistent dependency cache

### Current behaviour

- A check runs in a fresh worktree created from the host's bare cache and removed when
  the job ends (`src/checks.rs:528-540`). The repo's `setup` steps run in it each time,
  for example `bun install --frozen-lockfile` (`src/checks.rs:634-638`).
- Lanes keep `node_modules` between jobs through `keep` (`src/checks.rs:546-590`), so
  lanes already have warm dependencies.
- The workspace registry knows the kinds `lane`, `cache`, `job` and `adopted`
  (`src/disk/mod.rs:51-58`). A kind from a newer fleetq is read as `Unknown` and never
  evicted (`src/disk/mod.rs:56-58`).
- Private-registry credentials reach setup through `setup_env_from`: a command run on
  the execution host just before setup. The value lives only in the setup steps'
  environment (`src/hosts.rs:107-111`, `src/checks.rs:619-643`). This works only on a
  host that holds the credential itself.

### Design

Two layers. Layer 1 is cheap and may be enough on its own.

**Layer 1: a persistent package-manager cache per host.** fleetq sets the package
manager's cache directory (for bun, `BUN_INSTALL_CACHE_DIR`) to
`<root>/deps/<runtime>-<os>-<arch>/` for every check on the host. bun already installs
from its cache with clonefile on macOS and hardlinks on Linux, so a warm cache turns a
cold install into a link pass. Another agent measured that
`bun install --frozen-lockfile --offline` succeeds from a warm cache for exact versions.

**Layer 2: a node_modules snapshot per lockfile.** Only if Layer 1 still leaves install
time on the critical path.

- Key: `sha256(lockfile bytes, runtime version, os, arch, setup command)`.
- Base: `<root>/deps/<repo>/<key>/`, built once under the lock
  `<root>/locks/deps-<key>.lock`, made read-only, and published by an atomic rename.
  Concurrent misses wait on the lock.
- Use: each job clones the base into its worktree. macOS uses `clonefile`
  (`cp -c -R`); Linux uses `cp --reflink=auto -R`, which falls back to a copy.
  Hardlinks are opt-in only: a job that writes into a hardlinked tree (a postinstall
  script, a patch tool) would change the base for every later job.
- Invalidation: a lockfile change is a new key. Old keys are evicted by GC, least
  recently used first, under the same `min_age` and `disk_high_water` rules as other
  workspaces.

**Private packages.** The cache is warmed once with a credential: through
`setup_env_from` on a host that has one, else through a secret lease (F4). Later
installs run `--offline` and need no credential.

**Registry and cleanup.** Both layers register as a new workspace kind `deps`, with an
owner of `fleetq`, so `workspaces`, `clean` and `gc` see them. An older fleetq on the
same host reads the kind as `Unknown` and keeps it, which is safe but never frees it.
Upgrade hosts before relying on GC for `deps`.

### Decisions

| Question | Options | Pick | Cost | Risk | Reverse |
|---|---|---|---|---|---|
| What to cache | (a) package-manager cache per host; (b) node_modules snapshot per lockfile; (c) both, (a) first | (c) | (a) 1.5 d, (b) 4 d | (a) low; (b) medium: clone semantics differ by filesystem | Stop setting the cache variable; delete `deps/` |
| Clone method on Linux | (a) reflink, else copy; (b) hardlinks | (a) | in (b) | Copy is slow on ext4 | Config `deps_link = "hardlink"` |
| Credential for warming | (a) `setup_env_from` now, F4 lease later; (b) wait for F4 | (a) | 0 | Low | n/a |
| Eviction | (a) GC LRU like other kinds; (b) keep N per repo | (a) | 0.5 d | Low | Pin a key |

## F4. Secret leases

### Current behaviour

- A job may not carry credential-shaped environment values unless the daemon sets
  `allow_secret_env` (`src/env.rs:61-72`). Allowed values are then stored in the job's
  context in SQLite and in `spec.json` until the job ends, when they are redacted
  (`src/server/recovery.rs:74-97`).
- A job that carries secrets is never killed and rerun by a memory pool
  (`src/model.rs:424-431`).
- `setup_env_from` runs a command on the execution host (`src/hosts.rs:107-111`). It
  needs the secret store on that host.
- The Unix socket is private to the user (`src/native.rs:140`), so every local agent of
  that user has the same rights. The HTTP MCP adapter has bearer tokens with scopes
  `read`, `submit`, `cancel` and `label:<name>` (`src/mcp_http.rs:32-115`).

### Design

- **Declaring.** A submit may carry `secrets: ["NPM_TOKEN"]`. Names only; a value in
  a submit is refused as today.
- **Policy.** The daemon config lists which names exist and who may lease them:

  ```toml
  [secrets]
  # An external secrets CLI that runs a command with secrets in its environment.
  run = ["secrets-cli", "run", "--only", "{name}", "--"]

  [[secrets.allow]]
  name = "NPM_TOKEN"
  when = { repo = "github.com/acme/web", kind = "check:.*" }
  ```

- **Authorizing a submit.** Over HTTP, the token needs the scope `secret:<name>`. Over
  the Unix socket every agent of the user is equally trusted, so the guard there is the
  allow rule plus binding plus audit, not identity. The first lease of a name to a new
  command digest waits for an operator `fleetq secrets approve <job>`. Approvals are
  cached per (name, digest).
- **Dispatch.** A job with secrets is placed only by the coordinator that holds the
  store. The coordinator starts the job's remote session through the secrets CLI:
  `secrets-cli run --only NPM_TOKEN -- fleetq-exec <job-id>`. `fleetq-exec` asks the
  daemon for the job's command digest and refuses if it differs from the approved one.
  It then opens the job's ssh session and writes the value into the remote supervisor's
  stdin as one framed message after the launch gate. The remote supervisor puts it into
  the environment of the job's process only. Nothing is written to `spec.json`, SQLite
  or the job directory.
- **Allow rule binding.** The external CLI's own policy should release the name only to
  the fixed command line `fleetq-exec <job-id>`. fleetq checks the digest, so a
  different command under the same job id gets nothing.
- **Audit.** One line per lease in `secrets.jsonl`: time, job id, name, digest, owner,
  host, decision. Never the value.
- **Logs.** The host supervisor masks the exact value in the job's stdout and stderr.
- **Limits, honestly.** The value lives in the job process's environment, which other
  processes of the same user on that host can read (`/proc/<pid>/environ` on Linux).
  Leases protect against values at rest and in fleetq's records, not against a hostile
  process running as the same user.
- **Waiting.** A secret job waits in the queue with the reason "needs primary" when the
  coordinator that holds the store is not the one placing jobs (F5 phase 2), or is
  offline.

### Decisions

| Question | Options | Pick | Cost | Risk | Reverse |
|---|---|---|---|---|---|
| Delivery | (a) stdin of the remote supervisor, from a wrapper under the secrets CLI; (b) env var through `spec.json`; (c) a file on the host | (a) | 4 d | Medium. A new framed message in the supervisor's control protocol; an old host fleetq must refuse it, not run without the secret | Remove `secrets`; fall back to `setup_env_from` |
| Authorization on the Unix socket | (a) allow rule plus approval per digest; (b) allow rule only | (a) | 1 d | Low. The first run of a new command waits for a human | Config `approve = "never"` |
| Where the broker runs | (a) the primary only; (b) every coordinator member | (a) | 0 | Secret jobs stop when the primary is down | Replicate the store (out of scope) |

## F5. Coordinator resilience

### Current behaviour

- One daemon owns all state: an SQLite store with WAL and full sync
  (`src/store.rs:21`), and one main loop (`src/server/mod.rs:462-490`).
- Each job's supervisor is a child of the daemon with a control pipe on its stdin
  (`src/server/placement.rs:189-206`). A remote job's helper holds the ssh session whose
  stdin is the host supervisor's control channel (`src/remote.rs:617-629`).
- Any daemon exit closes every control pipe, and every job is killed
  (`src/supervisor.rs:624`). The service manager restarts the daemon
  (`src/setup.rs:192`, `:215`). On Linux, systemd's default `KillMode=control-group`
  also kills every process in the unit's cgroup, jobs included, when the daemon stops.
- Recovery never reruns an interrupted job (`src/server/recovery.rs:131-132`).

### Phase 1: host-resident supervision

Each host owns its running jobs. The coordinator becomes an observer that can come and
go.

- F1 already makes a host job survive the loss of its session and writes its result
  on its host. Phase 1 adds the same for jobs on the coordinator: a supervisor that
  detaches when the daemon exits, and recovery that adopts it by pid and token, reads
  its `result.json`, and cancels it through its `cancel` file. Today's tests that
  assert "a crash kills running work" change with it.
- Host results stay on the host until fetched. The helper no longer removes the remote
  directory before the daemon has recorded the outcome.
- Reconcile on reconnect: after a daemon restart, recovery reattaches to each running
  remote job with `fleetq __supervise --attach <dir>` over ssh, which replays samples
  and the result.
- Service-manager isolation: the systemd unit gets `KillMode=process`, and the launchd
  plist gets `AbandonProcessGroup`. Supervisors start in their own session (`setsid`),
  so a daemon restart never signals them. `fleetq setup` must be rerun to apply this.
- Logs: the host keeps the full logs, so a reattached follower resumes from its offset.

### Phase 2: replicated coordinator

Three coordinator members (`primary`, `host-a`, `build-box`) replicate the queue and job
state with Raft. A majority of 2 of 3 commits. Any member accepts submits and results
and forwards them to the leader.

What it fixes, honestly. The outage that motivated this was the coordinator machine
losing its network, and the submitting agents run on that same machine. Phase 2 buys:

- running jobs finish (phase 1 already buys this);
- queued jobs keep dispatching, because `host-a` and `build-box` form a majority and
  elect a leader;
- results stay reachable from the majority side.

It does not buy submits from the machine that is down. Agents on `primary` cannot reach
anything until its network returns. A local spool on `primary` that replays submits on
reconnect would help them; it is not part of phase 2.

- **Split brain.** Raft allows one leader per term. Every dispatch carries the leader's
  term as a fencing token, and a host supervisor refuses commands from an older term.
  A job a deposed leader started keeps running on its host and is reconciled by the new
  leader through phase 1's attach path.
- **Secret broker.** Stays on `primary` (F4). Secret jobs wait while `primary` is not
  reachable.
- **Clocks.** Raft needs no synchronized clocks. Job deadlines run on each host's
  monotonic clock, as now. Wall-clock times in records come from the host that saw the
  event and can be skewed; ordering uses the replicated sequence number, not time.
- **State size.** The job table with 7 days of retention, contexts redacted after each
  job. Logs and workspaces are not replicated; they stay on hosts. Snapshots every few
  thousand entries keep the Raft log small.
- **Library.** `openraft` with SQLite as the state machine, or an external store such as
  etcd. A full replicated state machine touches every write path in `src/server/`.

### Decisions

| Question | Options | Pick | Cost | Risk | Reverse |
|---|---|---|---|---|---|
| Phase 1 scope | (a) detach plus adopt plus attach plus service isolation; (b) detach only | (a) | 4-5 d after F1 | Medium. Orphan bookkeeping; must never run a job twice | Config `on_channel_close = "kill"` |
| Phase 2 approach | (a) Raft, 3 members; (b) warm standby with manual promotion; (c) none | (b) first, (a) only if (b) proves too slow to fail over | (b) 4 d, (a) 15-25 d | (a) high: every state write changes; (b) low | (b) is a separate process; stop it |
| Submits during a primary outage | (a) local spool on primary; (b) none | (b) for now | (a) 2 d | n/a | n/a |

Recommendation by value: phase 1 first. It removes the kill that motivated this
document, and it is the base phase 2 needs anyway. Then a warm standby. Build Raft only
if dispatch during a primary outage turns out to matter more than its cost.

## Cleanup and compatibility

- An external dashboard reads `fleetq jobs --json` and `fleetq workspaces --json`.
  Every change above is additive in those shapes: a new optional job field `stall`
  (`requested`, `ran_under`), a new `stall_classes` map in the queues config, and a new
  `kind` value `deps` in workspace rows. A dashboard
  that switches on `kind` must ignore values it does not know.
- `Request` is `deny_unknown_fields` (`src/model.rs:517`), so a newer client that sends
  `stall_class` or `secrets` to an older daemon fails loudly. That is the right failure;
  upgrade the daemon first.
- `clean` and `gc` gain `deps` (F3). Probes create no workspace. A detached job keeps
  holding its workspace lock until it ends, so `clean` cannot remove a lane under it.

## Build order

1. F1, stall classes, kill reasons, and host jobs that outlive their session. It
   delivers the host half of F5 phase 1.
2. F2, probes.
3. F5 phase 1, the rest: local adoption after a daemon restart, attach, service
   isolation, host-held results.
4. F3 layer 1, then layer 2 if still needed.
5. F4.
6. F5 phase 2, starting with a warm standby.

This is the requested order with one change: F1's detach work moves the host half of
F5 phase 1 forward, so phase 1 shrinks to the coordinator side.
