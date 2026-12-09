added
**`memory_mode = "shared"` lets a host's jobs share one measured memory pool instead of each reserving its declared size.**
A job starts when measured use, the growth still expected of running jobs and its own
expected peak fit under the pool's high-water mark. Set it at the top level, per host
or per job (`--memory-mode`, MCP `memory_mode`), with `pool`, `headroom`,
`high_water`, `low_water` and `critical` per host. `reserved` stays the default.
`fleetq queues` and `fleetq explain` show the pool figures.
