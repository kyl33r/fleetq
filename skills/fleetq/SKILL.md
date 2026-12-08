---
name: fleetq
description: Run typechecks, lints, test suites, builds and other heavy commands through fleetq instead of on this machine. Use whenever you would run tsc, a typecheck, a linter, a test suite or test files, a build, or any long or memory-hungry command; when checking whether a change breaks anything; or when asked to "offload", "run the checks" or "check on the fleet".
---

# fleetq: heavy work goes to the fleet

fleetq queues heavy work, places it on a machine with room, and returns a compact result.
The machine you are on is for editing. Do not run typechecks, linters, test suites or
builds here.

## Check by intent

From inside the repository (only committed work is checked; commit first):

```sh
fleetq --json check typecheck            # returns a handle at once
fleetq --json check lint
fleetq --json check tests:src/a.test.ts,src/b.test.ts
fleetq --json check tests:touched        # tests for files changed since the base branch
fleetq --json check "run:make docs"      # any command, in a clean checkout
```

With MCP, call `fleetq_check` with `repo_path` (absolute) and `what`.

## Do other work while it runs

The reply carries `position` and `eta_s`. Do not resubmit: the same commit and check
return the cached result, or join the job already running.

```sh
fleetq --json wait <id>      # bounded long-poll
fleetq --json result <id>    # the shaped result
```

`--wait` on `check` blocks and prints the result in one step, for scripts.

## Read the result, not the log

- `summary`: one line you can quote. `guidance`: the suggested next step.
- `data.status`: `passed`, `failed`, `passed_flaky`, `setup_failed`, or the watchdog state
  (`timed_out`, `memory_exceeded`, `stalled`, `oom_killed`). `setup_failed` means the check
  never ran (sync, checkout or setup broke): fix the host or repo setup, not the code. It is
  never cached, so checking again runs again.
- `data.suites[].failures[]`: `key`, `file`, `line` and `first_lines`, each marked `new` or
  `also_on_base` once the base-branch run is done. Fix the `new` ones; `also_on_base` failures
  predate your change.
- `data.log.path`: the full log, if you really need it.

## Priority and placement

- `--priority high`: only when a human is waiting on this result. `low`: audits and
  exploration. Default `normal`.
- Labels steer placement: work that pushes, needs credentials or is billed carries its
  label (`--label push`), and the rules send it only to the host allowed to do it.
- Labels like `pane=<name>` are visible to host hooks (as `FLEETQ_LABEL_PANE`), so tools
  on the host can tell whose work is running.
- `--lane <name>` runs a check in a named, persistent checkout (repos with `lanes`
  configured): for work other jobs read by path, or that keeps state between runs. Lane
  jobs always run (never cached) and one runs per lane at a time.
- `fleetq --json explain <id>`: why a job is waiting, or where it would run, rule by rule.
- `fleetq --json queues`: every host's room and slots, and what is waiting.

## If something goes wrong

- `timed_out` / `memory_exceeded` / `stalled`: the job was stopped and retried once on
  another host if possible. Raise limits in the repository's fleetq config, not by
  running the work locally.
- `refused`: no host may run it (the reply names the rule per host). Ask a human.
- `fleetq` not found or the daemon not running: `npx fleetq setup`.
