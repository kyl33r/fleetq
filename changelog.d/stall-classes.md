added
**Stall classes let a job opt out of the stall watchdog, or run under its own thresholds.**
`[stall_classes.<name>]` sets `stall_after`, `stall_min_cpu` and `stall_requires_pressure`
for a class; a rule's `class = "<name>"` or `fleetq submit --stall-class <name>` (MCP
`stall_class`) picks it. `wait` is built in and turns the stall watchdog off, for work that
sits idle on a model or a network call. A stall stop now names the class, what chose it,
the thresholds, the CPU the job burned, and whether memory pressure was measured or assumed.
