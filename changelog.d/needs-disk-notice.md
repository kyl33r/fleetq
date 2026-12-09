added
**A host that cannot get back above its disk floor says so in `~/fleetq/NEEDS-DISK`.**
The file starts with a one-line summary, then lists the free space, the floor, the
largest workspaces with owner and idle time, what GC did and what it could not evict.
fleetq removes it once free disk is back above `min_free_disk`.
