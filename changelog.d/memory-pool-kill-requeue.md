added
**At its critical mark a shared memory pool kills the newest restartable job and queues it again first.**
The kill counts as no attempt, and the job waits for room for the peak it reached. A
job submitted with `--no-retry`, one that carries credentials, and one labelled `push`,
`credentials` or `no-restart` is never killed by the pool, only paused. The third kill
of one job fails it with a hint to resubmit. `kill_requeue = false` on a host turns the
kill off.
