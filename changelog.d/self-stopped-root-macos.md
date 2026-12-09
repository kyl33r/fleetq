fixed
**On macOS a job whose main process stops itself now ends as `timed_out` with its processes killed.**
macOS reports a stopped process as an exited one. fleetq believed it, could not reap the
process at the timeout, ended the job as `monitoring_failed` and left the stopped
process behind.
