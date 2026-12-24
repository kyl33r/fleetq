fixed
**A check no longer sends its repository's whole history to the host every time.**
Each check had a repo cache of its own on its host, so every sync was a full-history
bundle: minutes, and hundreds of MB, per check on a large repository, with the job silent
meanwhile. A host now keeps one cache per repository, and every sync after the first is
incremental. GC removes the old per-check caches once they have been unused for `min_age`,
even with disk to spare. The cache's worktree changes are serialised by a lock, and it
keeps the newest 1,000 job refs.
