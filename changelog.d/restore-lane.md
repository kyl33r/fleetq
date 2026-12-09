added
**`fleetq restore <name>` rebuilds an archived lane where it was and reruns the repo's setup.**
An archive (`<root>/archives/<name>-<time>.tar.zst`) holds HEAD and the refs with a
bundle of the commits the repo cache lacks, `git diff --binary HEAD`, untracked
non-ignored files up to 64 MiB, and the lane's `stash` paths. Ignored files
(`node_modules`, `dist`, `.env`) are never archived, only named in the manifest. A
restore reproduces HEAD, the diff and the untracked files byte for byte.
An archive its lane no longer points at (a job reused the lane) is listed as
`<name>@<time>` and can be restored or purged by that name. `clean --purge` on a lane
deletes every archive of it.
