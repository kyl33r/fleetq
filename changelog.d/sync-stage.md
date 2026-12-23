added
**A remote check's commit sync shows its stage, and gives up after `sync_timeout`.**
`fleetq status` names the stage (`sync`, `upload` with the bundle's size, `supervise`), and
the job's stderr says what is sent (`== sync: ...`), where a check used to sit silent. A sync
past `sync_timeout` (default `15m`) ends the attempt as `timed_out`, "sync to <host> exceeded
15m (bundle N MB)", a setup failure that is retried like any watchdog kill.
