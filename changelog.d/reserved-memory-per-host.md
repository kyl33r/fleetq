fixed
**`fleetq queues` reports reserved memory against the hosts' budgets, so it no longer reads "92 GB of 43 GB".**
With hosts, each job reserves on the host it runs on, but the total was printed against
the coordinator's own `memory_cap`. The line now reads
`reserved memory: 52.0 of 110.0 GiB (host-a 28.0 of 30.0, host-b 24.0 of 80.0)`, and
`free_admission_memory_bytes` is summed host by host. `--json` adds
`memory_budget_bytes` and per-host `reserved_memory_bytes` and `memory_cap_bytes`.
Placement was never affected: it always checked each host's own budget.
