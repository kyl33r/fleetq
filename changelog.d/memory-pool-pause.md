added
**A shared memory pool pauses jobs at its high-water mark and resumes them at its low-water mark.**
The newest, lowest-priority job is stopped in place, local or remote, and its timeout,
stall and elapsed clocks stop with it. Paused jobs resume before any queued job starts,
and no pause lasts longer than the host's `max_pause` (default `10m`). `fleetq status`
says `paused (pool at 93% of 28.0 GiB, since 14:02)` once the job's supervisor confirms
the pause. On macOS the kernel's memory pressure level triggers a pause too.
