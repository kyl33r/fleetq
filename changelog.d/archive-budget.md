added
**Archives have a budget and a maximum age, and `fleetq archives` lists them.**
An archive older than `archive_max_age` (default `30d`) is purged, then the oldest until
the total is within `archive_budget` (default `20GiB`). `archive_untracked_cap` sets how
much untracked data an archive keeps (it was fixed at 64 MiB).
