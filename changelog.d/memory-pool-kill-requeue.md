added
**At its critical mark a shared memory pool kills the newest restartable job and queues it again first.**
The kill counts as no attempt, and the job waits for room for the peak it reached. Jobs
labelled `push`, `credentials` or `no-restart` are only paused. `kill_requeue = false`
on a host turns the kill off.
