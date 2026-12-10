fixed
**A remote job whose ssh connection died no longer hangs until its timeout.**
When the machine running the daemon sleeps or changes network, ssh can stay open for
many minutes with nothing coming through. The helper now gives a connection up after
60 s without a word from the host, and the attempt ends as `stalled` with "connection
to <host> lost", which is retried like any watchdog kill. fleetq's long-lived ssh
sessions use a connection of their own, whatever `ControlMaster` the ssh configuration
sets, and every short remote command has a time limit.
