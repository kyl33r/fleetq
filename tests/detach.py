#!/usr/bin/env python3
"""A job on a host outlives the ssh session that watches it. Runs supervisors and the
remote helper directly, with an ssh-shaped fake; starts no daemon, so it is safe beside a
live one. Run: python3 tests/detach.py [target/release/fleetq]"""
import json, os, stat, subprocess, sys, tempfile, time
from pathlib import Path

BIN = Path(sys.argv[1] if len(sys.argv) > 1 else "target/release/fleetq").resolve()


def spec(tmp, argv, **extra):
    return dict(id="job", context=dict(command=dict(kind="exec", argv=argv), cwd=str(tmp), env=dict(PATH=os.environ["PATH"]), umask=None),
                timeout_ms=30000, memory_bytes=1 << 30, monitor_ms=20, log_cap_bytes=1 << 20, **extra)


def supervise(tmp, job):
    (tmp / "spec.json").write_text(json.dumps(job))
    supervisor = subprocess.Popen([str(BIN), "__supervise", str(tmp)], stdin=subprocess.PIPE, stdout=subprocess.DEVNULL)
    supervisor.stdin.write(b"G")
    supervisor.stdin.flush()
    deadline = time.monotonic() + 5
    while not (tmp / "started.json").exists():
        assert time.monotonic() < deadline, "the job never started"
        time.sleep(.02)
    return supervisor


def result(tmp, supervisor, timeout=20):
    supervisor.wait(timeout=timeout)
    return json.loads((tmp / "result.json").read_text())


def a_host_supervisor_runs_on_when_its_session_drops():
    with tempfile.TemporaryDirectory(prefix="fq-detach-", dir="/tmp") as tmp:
        tmp = Path(tmp).resolve()
        supervisor = supervise(tmp, spec(tmp, ["/bin/sh", "-c", "sleep 1; echo done"], detach_on_eof=True))
        supervisor.stdin.close()
        outcome = result(tmp, supervisor)
        assert outcome["state"] == "succeeded", outcome
        assert (tmp / "stdout").read_text() == "done\n"
    print("PASS: a host's job runs to its end when the session watching it drops", flush=True)


def a_local_supervisor_still_ends_its_job_when_the_daemon_goes():
    with tempfile.TemporaryDirectory(prefix="fq-detach-", dir="/tmp") as tmp:
        tmp = Path(tmp).resolve()
        supervisor = supervise(tmp, spec(tmp, ["/bin/sleep", "30"]))
        supervisor.stdin.close()
        outcome = result(tmp, supervisor)
        assert outcome["state"] == "interrupted", outcome
        assert outcome["message"] == "daemon control channel closed", outcome
    print("PASS: a local job still ends when its daemon goes", flush=True)


def a_dropped_session_leaves_a_cancel_file_to_stop_the_job():
    with tempfile.TemporaryDirectory(prefix="fq-detach-", dir="/tmp") as tmp:
        tmp = Path(tmp).resolve()
        supervisor = supervise(tmp, spec(tmp, ["/bin/sleep", "30"], detach_on_eof=True))
        supervisor.stdin.close()
        time.sleep(.5)
        assert supervisor.poll() is None, "the job ended with its session"
        (tmp / "cancel").touch()
        outcome = result(tmp, supervisor)
        assert outcome["state"] == "cancelled", outcome
    print("PASS: a cancel file stops a job whose session dropped", flush=True)


def a_remote_helper_is_told_before_it_is_killed():
    # The helper of a remote job hears SIGTERM first, so it can pass the stop on to the
    # host; a SIGKILL alone would only drop the session, which no longer ends the job.
    with tempfile.TemporaryDirectory(prefix="fq-detach-", dir="/tmp") as tmp:
        tmp = Path(tmp).resolve()
        marker = tmp / "told"
        helper = f"trap 'echo term > {marker}; exit 0' TERM; while :; do sleep .05; done"
        supervisor = supervise(tmp, spec(tmp, ["/bin/sh", "-c", helper], relay=True))
        time.sleep(.3)
        supervisor.stdin.write(b"C")
        supervisor.stdin.flush()
        outcome = result(tmp, supervisor)
        assert outcome["state"] == "cancelled", outcome
        assert marker.exists(), "the helper was killed without a SIGTERM first"
    print("PASS: a remote job's helper gets SIGTERM before it is killed", flush=True)


# ssh-shaped fake: skip options and the destination, run the command in a fake remote home.
# The first supervisor session is cut after two seconds, as a network drop would: ssh
# exits, and the host's supervisor sees its control channel close while its job runs on.
FAKE_SSH = """#!/bin/sh
while [ $# -gt 1 ]; do
  case "$1" in -o) shift 2 ;; -*) shift ;; *) dest="$1"; shift; break ;; esac
done
HOME="{remote}/$dest"; export HOME; mkdir -p "$HOME"; cd "$HOME"
case "$*" in
*__supervise*)
  if [ ! -e "{remote}/dropped" ]; then
    touch "{remote}/dropped"
    fifo="{remote}/control.fifo"; rm -f "$fifo"; mkfifo "$fifo"
    /bin/sh -c "$*" < "$fifo" &
    exec 3> "$fifo" 4<&0
    # dash gives a background command /dev/null as stdin even with <&0; fd 4 is the session's.
    cat <&4 >&3 &
    sleep 2
    kill $! 2>/dev/null
    exec 3>&-
    exit 255
  fi ;;
esac
exec /bin/sh -c "$*"
"""


def a_remote_job_survives_a_dropped_session_and_its_result_comes_back():
    with tempfile.TemporaryDirectory(prefix="fq-remote-", dir="/tmp") as tmp:
        tmp = Path(tmp).resolve()
        remote, fakebin, local = tmp / "remote", tmp / "bin", tmp / "local"
        for d in (remote, fakebin, local):
            d.mkdir()
        ssh = fakebin / "ssh"
        ssh.write_text(FAKE_SSH.format(remote=remote))
        ssh.chmod(ssh.stat().st_mode | stat.S_IEXEC)
        job = spec(local, ["/bin/sh", "-c", "sleep 4; echo done"])
        (local / "remote-spec.json").write_text(json.dumps(job))
        host = dict(name="far", ssh="far-host", bin=str(BIN), root="state")
        env = dict(os.environ, PATH=f"{fakebin}:{os.environ['PATH']}")
        helper = subprocess.run([str(BIN), "__remote", json.dumps(host), str(local)], env=env, capture_output=True, timeout=60)
        assert (remote / "dropped").exists(), "the fake never cut the session"
        outcome = json.loads((local / "remote-result.json").read_text())
        assert outcome["state"] == "succeeded", (outcome, helper.stderr)
        assert helper.stdout == b"done\n", helper
        assert helper.returncode == 0, helper
    print("PASS: a remote job survives a dropped session, and its result comes back", flush=True)


if __name__ == "__main__":
    failed = []
    for case in [
        a_host_supervisor_runs_on_when_its_session_drops,
        a_local_supervisor_still_ends_its_job_when_the_daemon_goes,
        a_dropped_session_leaves_a_cancel_file_to_stop_the_job,
        a_remote_helper_is_told_before_it_is_killed,
        a_remote_job_survives_a_dropped_session_and_its_result_comes_back,
    ]:
        try:
            case()
        except Exception as e:  # report every case, then fail
            failed.append(case.__name__)
            print(f"FAIL: {case.__name__}: {e!r}", flush=True)
    sys.exit(1 if failed else 0)
