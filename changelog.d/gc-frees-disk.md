added
**Each host frees disk on its own when it runs low.**
Below `disk_high_water` (default `50GiB` free) GC evicts idle workspaces until free disk
is back above it: repo caches, then job directories, then lanes nobody owns, then owned
lanes, the one unused longest first. Caches and job directories are deleted; a lane is
archived and can be restored. GC never takes anything pinned, in use or used within
`min_age` (default `3d`; `adopted_min_age`, default `14d`, for adopted lanes). It runs
every `disk_scan_interval`, one run per host at a time; `fleetq gc --dry-run` shows what
it would do. `disk_gc` turns the daemon's own runs on or off: on by default for the
daemon on its standard state directory, off for one started with another `--state-dir`.
GC spares a lane whose archive would leave work out (an ignored file that is not
recognised build output, untracked files over the cap, a nested repository, a dirty
submodule) and a repo cache someone pushed work to. `archive_bulk` names more ignored
paths it may drop. `fleetq clean <name>` archives such a lane anyway and lists what it
drops.
