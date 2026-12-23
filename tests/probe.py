#!/usr/bin/env python3
"""Probes: short commands run on a host at once, outside the queue.

The first part runs `fleetq __probe-run` directly and needs no daemon: the fixed caps,
the temporary directory, closed stdin, nice and the environment. The second part starts
a daemon with a local host and an ssh host behind a fake `ssh`, and covers the probe-only
master, the fallback to a direct connection, the record, the limits and maintenance.
Run: python3 tests/probe.py [target/release/fleetq] [--no-daemon]"""
import json, os, socket, stat, subprocess, sys, tempfile, threading, time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from smoke import BIN, Fixture  # noqa: E402

FAKE_SSH = """#!/bin/sh
# ssh-shaped fake. Logs each call; `-O check|exit` act on a marker that stands for the
# master; a call through the master fails with 255 while {remote}/fail-master exists.
echo "$*" >> "{remote}/connections.log"
control="" master=""
while [ $# -gt 1 ]; do
  case "$1" in
    -o) case "$2" in ControlPath=\\"*) [ -z "$master" ] && master="$2" ;; esac
        case "$2" in ControlMaster=*) [ -z "$control" ] && control="${{2#ControlMaster=}}" ;; esac
        shift 2 ;;
    -O) op="$2"; shift 2 ;;
    -*) shift ;;
    *) dest="$1"; shift; break ;;
  esac
done
case "$op" in
  check) [ -e "{remote}/master-up" ] && exit 0; exit 255 ;;
  exit) rm -f "{remote}/master-up"; exit 0 ;;
esac
if [ -n "$master" ] && [ "$control" = auto ]; then
  [ -e "{remote}/fail-master" ] && exit 255
  touch "{remote}/master-up"
fi
HOME="{remote}/$dest"; export HOME; mkdir -p "$HOME"; cd "$HOME"
exec /bin/sh -c "$*"
"""

HOSTS = """
[[hosts]]
name = "here"
max_load = 1000
runners = 1
[[hosts]]
name = "far"
max_load = 1000
ssh = "far-host"
ssh_options = ["-o", "ControlMaster=no", "-o", "ControlPath=none"]
bin = "{bin}"
runners = 1
[hosts.env]
PROBE_HOST_VAR = "from-host-env"
"""


def probe_run(spec, env=None):
    started = time.monotonic()
    out = subprocess.run([str(BIN), "__probe-run"], input=json.dumps(spec).encode(),
                         capture_output=True, timeout=90, env=env)
    assert out.returncode == 0, out
    return json.loads(out.stdout), time.monotonic() - started


def test_probe_run():
    ran, _ = probe_run({"argv": ["/bin/sh", "-c", "echo out; echo err >&2; pwd; exit 3"]})
    assert ran["state"] == "failed" and ran["exit_code"] == 3, ran
    lines = ran["stdout"].splitlines()
    assert lines[0] == "out" and ran["stderr"] == "err\n", ran
    assert not Path(lines[1]).exists(), f"temporary directory left behind: {lines[1]}"
    print("PASS: __probe-run reports exit, both streams, and removes its directory", flush=True)

    ran, took = probe_run({"argv": ["/bin/cat"]})
    assert ran["state"] == "succeeded" and ran["stdout"] == "" and took < 10, (ran, took)
    print("PASS: a probe's stdin is closed", flush=True)

    ran, _ = probe_run({"argv": ["/bin/sh", "-c", "ps -o nice= -p $$"]})
    assert int(ran["stdout"].strip()) == min(os.nice(0) + 10, 19), ran
    print("PASS: a probe runs at nice 10", flush=True)

    ran, _ = probe_run({"argv": ["/bin/sh", "-c", "head -c 100000 /dev/zero | tr '\\\\0' x"]})
    assert len(ran["stdout"]) == 64 << 10 and ran["stdout_truncated"], (len(ran["stdout"]), ran["stdout_truncated"])
    print("PASS: output is capped at 64 KiB per stream", flush=True)

    hog = "import time; b = b'x' * (400 << 20); time.sleep(10)"
    ran, took = probe_run({"argv": [sys.executable, "-c", hog]})
    assert ran["state"] == "memory_exceeded", ran
    assert took < 10, took
    print("PASS: a probe over 256 MiB is killed", flush=True)

    env = dict(os.environ, PROBE_CALLER_ONLY="leaked")
    ran, _ = probe_run({"argv": ["/bin/sh", "-c", 'echo "$PROBE_SET|${PROBE_CALLER_ONLY:-}|$PATH"'],
                        "env": {"PROBE_SET": "set"}}, env=env)
    got, leaked, path = ran["stdout"].strip().split("|", 2)
    assert (got, leaked) == ("set", "") and path, ran
    print("PASS: a probe gets the host's PATH and the spec's env, not the caller's", flush=True)


def call(f, op, **kw):
    with socket.socket(socket.AF_UNIX) as conn:
        conn.settimeout(100)
        conn.connect(str(f.sock))
        conn.sendall(json.dumps(dict(version=1, op=op, **kw)).encode() + b"\n")
        return json.loads(conn.makefile("rb").readline())


def test_daemon(f, remote):
    here = f.rpc("probe", argv=["/bin/echo", "hi"], session="agent-1")
    assert (here["host"], here["via"], here["exit_code"], here["stdout"]) == ("here", "local", 0, "hi\n"), here
    print("PASS: a probe runs on the local host without a job", flush=True)
    assert f.rpc("jobs", all=True)["jobs"] == [], "a probe made a job"

    started = time.monotonic()
    far = f.rpc("probe", host="far", argv=["/bin/sh", "-c", "echo $HOME $PROBE_HOST_VAR"], session="agent-1")
    assert far["via"] == "master" and far["exit_code"] == 0, far
    assert far["stdout"] == f"{remote / 'far-host'} from-host-env\n", far
    first = [l for l in (remote / "connections.log").read_text().splitlines() if "__probe-run" in l][0].split()
    assert first.index("ControlMaster=auto") < first.index("ControlMaster=no"), first
    assert first.index("ControlPersist=10m") < first.index("ControlPath=none"), first
    master = next(a for a in first if a.startswith("ControlPath=\""))
    assert len(master) - len("ControlPath=\"\"") + 17 < 104, master
    print(f"PASS: a remote probe goes through the probe-only master ({time.monotonic() - started:.2f} s)", flush=True)

    (remote / "fail-master").touch()
    far = f.rpc("probe", host="far", argv=["/bin/echo", "again"])
    assert far["via"] == "direct" and far["stdout"] == "again\n", far
    log = (remote / "connections.log").read_text()
    assert "-O exit" in log, log
    (remote / "fail-master").unlink()
    print("PASS: a probe whose master fails closes it and retries once directly", flush=True)

    records = [json.loads(l) for l in (f.state / "probes.jsonl").read_text().splitlines()]
    assert [r["via"] for r in records] == ["local", "master", "direct"], records
    assert records[0]["owner"] == "agent-1" and records[2]["owner"] == "anonymous", records
    assert records[1]["host"] == "far" and records[0]["argv"] == ["/bin/echo", "hi"], records
    assert all(r["duration_ms"] >= 0 and "peak_memory_bytes" in r for r in records), records
    print("PASS: each probe leaves one line in probes.jsonl", flush=True)

    slow = [threading.Thread(target=f.rpc, args=("probe",), kwargs=dict(host="far", argv=["/bin/sleep", "3"], session=f"s{i}")) for i in range(2)]
    for t in slow:
        t.start()
    time.sleep(1)
    refused = call(f, "probe", host="far", argv=["/bin/true"], session="s3")
    assert not refused["ok"] and refused["error"]["code"] == "probe_refused", refused
    assert "2 running probes per host" in refused["error"]["message"], refused
    assert call(f, "probe", argv=["/bin/true"], session="s3")["ok"], "the local host was refused too"
    for t in slow:
        t.join()
    assert call(f, "probe", host="far", argv=["/bin/true"], session="s3")["ok"]
    print("PASS: a third running probe on a host is refused, naming the limit", flush=True)

    f.rpc("drain", all=False)
    refused = call(f, "probe", argv=["/bin/true"])
    assert refused["error"]["code"] == "maintenance", refused
    f.rpc("resume")
    print("PASS: probes follow maintenance admission", flush=True)

    cli = subprocess.run([str(BIN), "--socket", str(f.sock), "probe", "--host", "far", "--",
                          "/bin/sh", "-c", "echo cli; echo oops >&2; exit 4"], capture_output=True, timeout=100)
    assert (cli.returncode, cli.stdout, cli.stderr) == (4, b"cli\n", b"oops\n"), cli
    print("PASS: fleetq probe prints the streams and exits with the command's status", flush=True)


if __name__ == "__main__":
    test_probe_run()
    if "--no-daemon" in sys.argv:
        sys.exit(0)
    tmp = Path(tempfile.mkdtemp(prefix="jq-probe-", dir="/tmp")).resolve()
    remote = tmp / "remote"
    remote.mkdir()
    (tmp / "bin").mkdir()
    ssh = tmp / "bin" / "ssh"
    ssh.write_text(FAKE_SSH.format(remote=remote))
    ssh.chmod(ssh.stat().st_mode | stat.S_IXUSR)
    os.environ["PATH"] = f"{tmp / 'bin'}:{os.environ['PATH']}"
    fixture = Fixture()
    try:
        fixture.stop()
        fixture.configure(extra=HOSTS.format(bin=BIN), queues='["2s", "10s", "30s"]', cap="1GiB")
        fixture.start()
        test_daemon(fixture, remote)
    except BaseException:
        print((fixture.root / "server.log").read_text(), file=sys.stderr)
        raise
    finally:
        fixture.close()
    print("PASS: probes", flush=True)
