added
**Disk is a managed resource: `fleetq workspaces` lists each host's workspaces and says which are in use.**
Each host keeps a registry of its workspaces (lanes, repo caches, job directories) in
`<root>/workspaces.json`, with the owner (the `pane=` label or session of the last job
to use it), the last use and a size measured in the background every
`disk_scan_interval` (default `5m`). `fleetq workspaces [--host h] [--mine]` lists them
across hosts; `fleetq pin <name>` / `unpin` protects one. The MCP tool
`fleetq_workspaces` is the same listing. A host running an older fleetq keeps no
registry: `workspaces` reports it as unreached, and jobs run there as before.
