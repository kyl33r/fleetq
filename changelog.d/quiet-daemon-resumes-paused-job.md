fixed
**A job that a memory pool paused on a remote host is resumed when its daemon goes quiet.**
The helper sends the host's supervisor a heartbeat every 5 s. After 60 s without one a
paused job runs again, where before it stayed stopped until sshd noticed the dead
connection. No job is killed for a quiet daemon, so a job outside a pool is not
affected.
