added
**`fleetq probe` and the MCP tool `fleetq_probe` run a short command on a host at once, outside the queue.**
A probe has no job, workspace or setup, and returns the exit status and output in one
call. The host runs it with fixed limits: 60 s, 256 MiB, 64 KiB of output per stream,
nice 10, closed stdin, in a temporary directory. Probes have limits of their own (2
running per host, 4 per owner, 30 a minute per owner, 60 per host), follow maintenance
admission, and are recorded in `probes.jsonl`. On an ssh host they share a probe-only
ssh master, so a warm probe skips connection setup. HTTP tokens need the new `probe`
scope.
