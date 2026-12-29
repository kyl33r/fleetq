changed
**A job's stderr says which background processes fleetq killed when its command exited.**
A command that left processes running (`cmd &`, a server, a forked daemon) had them
killed with no word in the job's log. Its stderr now ends with
`fleetq: the command exited and left 2 processes running; killed: 4242 node, 4243 sleep`.
Nothing changes in what is killed.
