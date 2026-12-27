fixed
**A job that runs a setuid program such as `ps`, `top` or `sudo` on macOS is no longer killed as `monitoring_failed`.**
The program's memory cannot be read, so the job failed within about one sample with
"read original group member N: Operation not permitted". fleetq now tracks such a process
by its start time and real uid, kills it with the rest of the job, and leaves it out of the
memory figures; `stats.sampled_unreadable_count` counts it. One that stays unreadable for
more than 30 s still fails the job, with a message that names the program. Another user's
process in the job's group is still an error.
