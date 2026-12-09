added
**Archives have a budget and a maximum age, and `fleetq archives` lists them.**
GC never destroys the only copy of a lane's uncommitted work. It purges an archive only
when the archive holds no diff and no untracked or result files and every commit it
carries is in a repo cache on the host: past `archive_max_age` (default `30d`) or,
oldest first, while the archives are over `archive_budget` (default `20GiB`). Any other
archive goes only when someone purges it by name. When the budget is full of archives
GC may not purge, it stops archiving lanes and says so. `archive_untracked_cap` sets how
much untracked data an archive keeps (it was fixed at 64 MiB).
An archive whose commits all came from the repository the job was sent from counts as
holding no work, so commits you later rebase away or delete there can be gone once the
archive is purged. Unpushed Git LFS objects are not detected.
