fixed
**A job directory kept on a remote host because its logs could not be fetched is no longer cleaned while the daemon still knows the job.**
`fleetq clean` and GC treated it as unused once the job had ended.
