added
**Each host frees disk on its own when it runs low.**
Below `disk_high_water` (default `50GiB` free) GC evicts idle workspaces until free disk
is back above it: repo caches, then job directories, then lanes nobody owns, then owned
lanes, the one unused longest first. Caches and job directories are deleted; a lane is
archived and can be restored. GC never takes anything pinned, in use or used within
`min_age` (default `3d`). It runs every `disk_scan_interval`; `fleetq gc --dry-run` shows
what it would do, and `disk_gc = false` turns the daemon's own runs off.
