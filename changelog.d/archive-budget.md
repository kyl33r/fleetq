added
**Archives have a budget and a maximum age, and `fleetq archives` lists them.**
GC never destroys the only copy of a lane's uncommitted work: it purges only superseded
archives (the lane is live again, or has a newer archive), past `archive_max_age`
(default `30d`) or, oldest first, while the archives are over `archive_budget` (default
`20GiB`). When the budget is full of archives that are each the only copy of a lane, GC
stops archiving lanes and says so. `archive_untracked_cap` sets how much untracked data
an archive keeps (it was fixed at 64 MiB).
