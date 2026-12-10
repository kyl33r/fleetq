fixed
**A remote job whose ssh connection died no longer hangs until its timeout.**
ssh can stay open for many minutes over a dead connection. A host's supervisor now
tells the job's helper every 5 s that it is alive, and once the helper has seen that,
60 s without a word ends the job as `stalled` with "connection to <host> lost after
60 s of silence". The job is not retried automatically, in any memory mode: the run may
still be going on the host, so check there and resubmit. For jobs on a host with fleetq
v0.1.7 or older nothing changes, because such a host never sends the report.
Also for every remote job: a retry after a watchdog kill runs in its own directory on
the host (`jobs/<id>.rerun-<n>`) and no longer reuses `jobs/<id>`; the job's long-lived
ssh sessions use a connection of their own, whatever `ControlMaster` the ssh
configuration sets; and each short remote command has a limit of 120 s, the bundle
upload 2 h.
