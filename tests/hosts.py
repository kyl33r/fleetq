#!/usr/bin/env python3
"""Multi-host placement over ssh, with an ssh-shaped fake: a `ssh` on PATH that runs the
remote command locally in a separate home directory. Covers remote execution and log
return (streamed while the job runs), the remote probe, rule pins and refusal at admit,
spill to a second host, remote watchdog states with retry, and explain.
Run: python3 tests/hosts.py [target/release/fleetq]"""
import os, stat, sys, tempfile, time, uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from smoke import BIN, Fixture  # noqa: E402

FAKE_SSH = """#!/bin/sh
# ssh-shaped fake: skip options and the destination, run the command in a fake remote home.
while [ $# -gt 1 ]; do
  case "$1" in -o) shift 2 ;; -*) shift ;; *) dest="$1"; shift; break ;; esac
done
HOME="{remote}/$dest"; export HOME; mkdir -p "$HOME"; cd "$HOME"
# Each connection, in the order sshd would see them.
echo "$dest $*" >> "{remote}/connections.log"
exec /bin/sh -c "$*"
"""

HOSTS = f"""
[[hosts]]
name = "here"
# Placement tests: CI runners are often loaded above their core count.
max_load = 1000
runners = 1
[[hosts]]
name = "far"
# Placement tests: CI runners are often loaded above their core count.
max_load = 1000
ssh = "far-host"
bin = "{BIN}"
tags = ["linux-box"]
runners = 2
[[hosts.hooks]]
name = "lock"
when = {{ labels = "hooked" }}
on_start = 'printf "%s %s %s" "$FLEETQ_LABEL_PANE" "$FLEETQ_PID" "$FLEETQ_WHAT" > "$HOME/hook.lock"'
on_end = 'rm -f "$HOME/hook.lock"'
[[hosts.hooks]]
name = "order-dispatch"
when = {{ labels = "ordered" }}
at = "dispatch"
on_start = 'echo "dispatch $FLEETQ_PID" >> "$HOME/order.log"'
on_end = 'echo "end-dispatch $FLEETQ_STATE" >> "$HOME/order.log"'
[[hosts.hooks]]
name = "order-start"
when = {{ labels = "ordered" }}
on_start = 'echo "start" >> "$HOME/order.log"'
on_end = 'echo "end-start $FLEETQ_STATE" >> "$HOME/order.log"'
[[rules]]
name = "far-only"
when = {{ labels = "far" }}
require = {{ host = "far" }}
[[rules]]
name = "here-only"
when = {{ labels = "here-only" }}
require = {{ host = "here" }}
[[rules]]
name = "gpu-nowhere"
when = {{ labels = "gpu" }}
require = {{ tags = ["gpu"] }}
[[rules]]
name = "prefer-here"
when = {{ labels = "spill" }}
prefer = {{ host = "here", weight = 10 }}
[[rules]]
name = "prefer-far"
when = {{ labels = "spill-back|move" }}
prefer = {{ host = "far", weight = 10 }}
"""


def submit(f, argv, labels, timeout_ms=10000):
    return f.rpc("submit", token=str(uuid.uuid4()), labels=labels, timeout_ms=timeout_ms,
                 max_memory_bytes=16 << 20,
                 context=dict(command=dict(kind="exec", argv=argv), cwd=str(f.root), env={}))


def test(f, remote, old_bin):
    # A pinned job runs on the remote host; its output comes back into local logs.
    job = submit(f, ["/bin/sh", "-c", "echo hello from $HOME; pwd"], ["far"])
    result = f.wait(job, timeout=30)
    assert result["state"] == "succeeded", result
    assert result["host"] == "far", result
    out = f.logs(result).decode()
    assert "hello from " + str(remote / "far-host") in out, out
    assert "/jobs/" + job["id"] + "/work" in out, out
    print("PASS: pinned remote execution, remote env and scratch cwd, logs returned", flush=True)

    # A remote job's output streams into the local logs while it runs, and nothing is
    # duplicated or lost when the helper catches up at the end.
    live = submit(f, ["/bin/sh", "-c", "echo first line; sleep 4; echo second line"], ["far"])
    deadline = time.monotonic() + 20
    while b"first line" not in f.logs(live):
        assert f.status(live)["state"] in ("queued", "starting", "running"), f.status(live)
        assert time.monotonic() < deadline, f.status(live)
        time.sleep(.1)
    assert f.status(live)["state"] == "running", f.status(live)
    assert b"second line" not in f.logs(live)
    result = f.wait(live, timeout=30)
    assert result["state"] == "succeeded", result
    assert f.logs(result) == b"first line\nsecond line\n", f.logs(result)
    print("PASS: remote logs stream while the job runs; full log has each line once", flush=True)

    why = f.rpc("explain", id=job["id"])
    verdicts = {h["host"]: h["filter"] for h in why["hosts"]}
    assert verdicts["here"]["ok"] is False and verdicts["here"]["rule"] == "far-only", why
    assert verdicts["far"]["ok"] is True, why
    print("PASS: explain names the rule per host", flush=True)

    try:
        submit(f, ["/usr/bin/true"], ["gpu"])
        raise RuntimeError("gpu job was admitted")
    except AssertionError as e:
        message = str(e)
        assert "gpu-nowhere" in message and "here:" in message and "far:" in message, message
    print("PASS: unplaceable job refused at admit, naming the rule per host", flush=True)

    blocker = submit(f, ["/bin/sleep", "3"], ["spill"])
    spilled = submit(f, ["/bin/echo", "spilled"], ["spill"])
    assert f.wait(spilled, timeout=30)["host"] == "far", f.status(spilled)
    assert f.wait(blocker, timeout=30)["host"] == "here", f.status(blocker)
    print("PASS: spill to the next-ranked host when the preferred one is full", flush=True)

    # Spill the other way: far is preferred and full (2 runners), so the third goes here.
    busy = [submit(f, ["/bin/sleep", "4"], ["spill-back"]) for _ in range(2)]
    back = submit(f, ["/bin/echo", "back"], ["spill-back"])
    assert f.wait(back, timeout=30)["host"] == "here", f.status(back)
    assert all(f.wait(b, timeout=30)["host"] == "far" for b in busy)
    print("PASS: spill in the other direction (preferred far host full)", flush=True)

    # Reload refuses an invalid rule file and keeps the running configuration.
    good = f.config.read_text()
    f.config.write_text(good.replace('labels = "gpu"', 'labels = "("', 1))
    try:
        f.rpc("reload")
        raise RuntimeError("invalid rules reloaded")
    except AssertionError as e:
        assert "gpu-nowhere" in str(e) and "when.labels" in str(e), e
    f.config.write_text(good)
    print("PASS: reload rejects invalid rules, naming the rule and field", flush=True)

    f.configure(extra=HOSTS, attempts=2, queues='["2s", "10s", "30s"]', cap="1GiB")
    f.rpc("reload")

    # A killed job retries away from the host that killed it.
    moved = submit(f, ["/bin/sleep", "20"], ["move"], timeout_ms=2000)
    result = f.wait(moved, timeout=60)
    assert result["attempt"] == 2 and result["history"][0]["host"] == "far", result
    assert result["host"] == "here", result
    print("PASS: a retry moves to another host", flush=True)
    timed = submit(f, ["/bin/sleep", "20"], ["far"], timeout_ms=2000)
    result = f.wait(timed, timeout=60)
    assert result["state"] == "timed_out", result
    assert result["attempt"] == 2 and [h["state"] for h in result["history"]] == ["timed_out"], result
    print("PASS: remote timeout reported as timed_out and retried once", flush=True)
    # Simulate: under rules without the far pin, recent far-labelled jobs would rank here first.
    candidate = f.root / "candidate.toml"
    candidate.write_text(f.config.read_text().replace('require = { host = "far" }', 'prefer = { host = "here", weight = 5 }'))
    sim = f.rpc("simulate", config=str(candidate))
    moved = [c for c in sim["changes"] if "far" in c["labels"]]
    assert moved and moved[0]["before"]["hosts"] == ["far"] and moved[0]["after"]["hosts"][0] == "here", sim
    bad = f.root / "bad.toml"
    bad.write_text(f.config.read_text().replace('labels = "far"', 'labels = "("', 1))
    try:
        f.rpc("simulate", config=str(bad))
        raise RuntimeError("invalid rules accepted")
    except AssertionError as e:
        assert "far-only" in str(e) and "when.labels" in str(e), e
    print("PASS: simulate replays recent jobs under candidate rules; validation names the rule", flush=True)
    # Host hooks: a matching job writes a lock on its host while it runs, removed when it ends.
    lock = remote / "far-host" / "hook.lock"
    hooked = submit(f, ["/bin/sleep", "3"], ["far", "hooked", "pane=tui"])
    deadline = time.monotonic() + 20
    while not lock.exists():
        assert time.monotonic() < deadline, f.status(hooked)
        time.sleep(.1)
    pane, pid, what = lock.read_text().split()
    assert pane == "tui" and int(pid) > 0 and what == "run", lock.read_text()
    assert f.wait(hooked, timeout=30)["state"] == "succeeded"
    assert not lock.exists(), "on_end did not remove the lock"
    print("PASS: host hooks run on the job's host at start and end, with job facts", flush=True)

    # Dispatch hooks: on_start before the job's own start hooks, from a holder process that
    # stays alive until the job ends; on_end after the start hooks' on_end.
    order = remote / "far-host" / "order.log"
    ordered = submit(f, ["/bin/sleep", "3"], ["far", "ordered"])
    deadline = time.monotonic() + 20
    while not (order.exists() and "start" in order.read_text().split()):
        assert time.monotonic() < deadline, f.status(ordered)
        time.sleep(.1)
    holder = int(order.read_text().split()[1])
    os.kill(holder, 0)
    assert f.wait(ordered, timeout=30)["state"] == "succeeded"
    deadline = time.monotonic() + 10
    while len(order.read_text().splitlines()) < 4:
        assert time.monotonic() < deadline, order.read_text()
        time.sleep(.1)
    assert order.read_text().splitlines() == [
        f"dispatch {holder}", "start", "end-start succeeded", "end-dispatch succeeded"], order.read_text()
    deadline = time.monotonic() + 10
    while True:
        try:
            os.kill(holder, 0)
        except ProcessLookupError:
            break
        assert time.monotonic() < deadline, "dispatch holder outlived its job"
        time.sleep(.1)
    print("PASS: dispatch hooks run from a holder alive from dispatch to the job's end", flush=True)

    # A host whose fleetq has no holder still runs dispatch hooks, at start.
    f.config.write_text(f.config.read_text().replace(f'bin = "{BIN}"', f'bin = "{old_bin}"'))
    f.rpc("reload")
    order.unlink()
    old = submit(f, ["/bin/sleep", "2"], ["far", "ordered"])
    assert f.wait(old, timeout=60)["state"] == "succeeded"
    deadline = time.monotonic() + 10
    while len(order.read_text().splitlines()) < 4:
        assert time.monotonic() < deadline, order.read_text()
        time.sleep(.1)
    lines = order.read_text().splitlines()
    assert lines[0].startswith("dispatch ") and sorted(lines[1:]) == [
        "end-dispatch succeeded", "end-start succeeded", "start"], lines
    print("PASS: without a holder on the host, dispatch hooks fall back to start", flush=True)
    print("PASS: hosts, rules, remote execution, spill, admit refusal, explain, remote retry, simulate", flush=True)
    test_source(f, remote)


def test_source(f, remote):
    """`source` ships a tree with the job: it starts in an unpacked copy wherever it runs."""
    import subprocess
    repo = f.root / "shipped"
    repo.mkdir()
    sh = lambda script: subprocess.run(["/bin/sh", "-c", script], cwd=repo, check=True, capture_output=True,
                                       env=dict(os.environ, GIT_AUTHOR_NAME="t", GIT_AUTHOR_EMAIL="t@t",
                                                GIT_COMMITTER_NAME="t", GIT_COMMITTER_EMAIL="t@t"))
    sh("git init -q -b main && echo committed > a && printf 'ignored/\\n' > .gitignore && git add -A && git commit -qm one"
       " && echo edited > a && echo untracked > b && mkdir ignored && echo big > ignored/x")
    show = ["/bin/sh", "-c", "pwd; find . -type f | sort; cat a"]
    for labels, where in ((["far"], "far"), (["here-only"], "here")):
        job = f.rpc("submit", token=str(uuid.uuid4()), labels=labels, timeout_ms=10000, max_memory_bytes=16 << 20,
                    source=".", context=dict(command=dict(kind="exec", argv=show), cwd=str(repo), env={}))
        assert job["source"]["what"] == f"git work tree {repo}" and job["source"]["bytes"] > 0, job
        result = f.wait(job, timeout=30)
        assert result["state"] == "succeeded" and result["host"] == where, result
        out = f.logs(result).decode().splitlines()
        assert out[0].endswith(f"/jobs/{job['id']}/src"), out
        if where == "far":
            assert out[0].startswith(str(remote / "far-host")), out
        assert out[1:] == ["./.gitignore", "./a", "./b", "edited"], out
        assert not (f.state / "jobs" / job["id"] / "source.tar.gz").exists(), "dropped when the job ends"
        assert not (f.state / "jobs" / job["id"] / "src").exists(), "the local copy goes with the run"
    print("PASS: a shipped work tree runs in an unpacked copy on a remote host and here", flush=True)

    job = f.rpc("submit", token=str(uuid.uuid4()), labels=["far"], timeout_ms=10000, max_memory_bytes=16 << 20,
                source="HEAD", context=dict(command=dict(kind="exec", argv=["/bin/cat", "a"]), cwd=str(repo), env={}))
    assert job["source"]["what"].startswith("HEAD at "), job
    result = f.wait(job, timeout=30)
    assert result["state"] == "succeeded" and f.logs(result) == b"committed\n", (result, f.logs(result))
    print("PASS: a shipped revision runs in its commit's tree", flush=True)

    def raw(op, **kw):
        import json, socket
        with socket.socket(socket.AF_UNIX) as conn:
            conn.settimeout(10)
            conn.connect(str(f.sock))
            conn.sendall(json.dumps(dict(version=1, op=op, **kw)).encode() + b"\n")
            return json.loads(conn.makefile("rb").readline())
    bad = raw("submit", token=str(uuid.uuid4()), labels=["far"], timeout_ms=10000, max_memory_bytes=16 << 20,
                source="no-such-ref", context=dict(command=dict(kind="exec", argv=["/bin/true"]), cwd=str(repo), env={}))
    assert not bad["ok"] and "neither a directory nor a git revision" in bad["error"]["message"], bad
    assert not any((f.state / "sources").iterdir()), "a refused source leaves nothing staged"
    print("PASS: a source that is neither a directory nor a revision is refused at submit", flush=True)


if __name__ == "__main__":
    tmp = Path(tempfile.mkdtemp(prefix="jq-hosts-", dir="/tmp")).resolve()
    remote = tmp / "remote"
    (tmp / "bin").mkdir()
    ssh = tmp / "bin" / "ssh"
    ssh.write_text(FAKE_SSH.format(remote=remote))
    ssh.chmod(ssh.stat().st_mode | stat.S_IXUSR)
    os.environ["PATH"] = f"{tmp / 'bin'}:{os.environ['PATH']}"
    old_bin = tmp / "bin" / "fleetq-without-hold"
    old_bin.write_text(f'#!/bin/sh\n[ "$1" = __hold ] && exit 1\nexec {BIN} "$@"\n')
    old_bin.chmod(0o755)
    fixture = Fixture()
    try:
        fixture.stop()
        fixture.configure(extra=HOSTS, queues='["2s", "10s", "30s"]', cap="1GiB")
        fixture.start()
        test(fixture, remote, old_bin)
    except BaseException:
        print((fixture.root / "server.log").read_text(), file=sys.stderr)
        raise
    finally:
        fixture.close()
