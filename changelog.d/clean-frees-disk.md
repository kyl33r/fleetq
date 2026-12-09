added
**`fleetq clean --mine | --older-than 3d | <name>... [--purge]` frees disk and prints the GiB freed.**
It archives lanes and deletes repo caches and job directories. It refuses anything in
use (a running job, a job the daemon still serves, a lock file, a process working
inside) or pinned, and a cache an archive builds on.
