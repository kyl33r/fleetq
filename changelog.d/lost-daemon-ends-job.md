fixed
**A job on a remote host is ended there within about a minute of losing its daemon.**
The helper sends the host's supervisor a heartbeat every 5 s. After 60 s without one
the supervisor kills the job's tree and writes an `interrupted` result, so a job a
memory pool had paused is not left stopped on the host until sshd notices the dead
connection. A daemon from a version that sends no heartbeat is treated as before.
