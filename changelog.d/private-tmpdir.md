changed
**Every job run gets its own `TMPDIR`, removed when the run ends.**
`TMPDIR`, `TMP` and `TEMP` point at a new `/tmp/fleetq-<job id>-XXXXXX` (mode 0700), so
jobs on one host no longer clobber each other's temporary files. The caller's `TMPDIR`
no longer reaches a local job. A fixed path such as `/tmp/x` is still shared, and so is
what macOS's own `mktemp` makes (it ignores `TMPDIR`): use `$TMPDIR/x` and
`mktemp "$TMPDIR/x.XXXXXX"`.
