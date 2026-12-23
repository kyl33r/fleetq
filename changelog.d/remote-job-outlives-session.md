fixed
**A dropped ssh session no longer kills the job on its host.**
The host's supervisor ran the job only while the session that watched it was open, so a
network drop ended the job as `interrupted`, "daemon control channel closed". The job now
runs on; the daemon's side looks for the run until its result is there, then brings the
logs and result back. A cancel, a shutdown or a memory pool kill still reaches the host.
A run that cannot be found by the job's deadline ends as `stalled` with "link lost: ...".
