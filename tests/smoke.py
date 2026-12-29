#!/usr/bin/env python3
"""Real Unix subprocess/API tests. Uses temporary state; never touches production jobs.
Requires no existing fleetq daemon for this account (the singleton is intentional).
Run: python3 tests/smoke.py [target/release/fleetq]
"""
import base64
import concurrent.futures
import json
import os
from pathlib import Path
import select
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import time
import uuid

BIN = Path(sys.argv[1] if len(sys.argv) > 1 else "target/release/fleetq").resolve()
ACTIVE = {"queued", "starting", "running", "cancelling"}
MIB = 1 << 20
# Rewrites its counter file every 50 ms, so a test can see whether the job is running.
TICKER = "import sys,time\nn=0\nwhile True:\n n+=1\n open(sys.argv[1],'w').write(str(n))\n time.sleep(.05)"


class Fixture:
    # More environment for the daemon: the windows a test-seams build lets a test shorten.
    extra_env = {}

    def __init__(self):
        self.temp = tempfile.TemporaryDirectory(prefix="jq-", dir="/tmp")
        self.root = Path(self.temp.name).resolve()
        self.sock = self.root / "sock"
        self.config = self.root / "config.toml"
        self.state = self.root / "state"
        self.log = (self.root / "server.log").open("ab")
        # The daemon's probe takes its host facts from this file while it exists.
        self.facts = self.root / "facts.json"
        self.process = None
        self.configure()
        try:
            self.start()
        except BaseException:
            self.close()
            raise

    def configure(self, runners=1, queues='["150ms", "500ms", "2s", "10s"]', cap="192MiB", aging="300ms", extra="", attempts=1):
        self.config.write_text(f'''queues = {queues}
default_max_memory = "64MiB"
runners = {runners}
memory_cap = "{cap}"
aging_after = "{aging}"
monitor_interval = "20ms"
log_cap = "1KiB"
env_allow = ["FLEETQ_*"]
max_attempts = {attempts}
{extra}
[env]
FLEETQ_TEST_OVERRIDE = "server"
''')

    def start(self):
        env = dict(os.environ, FLEETQ_FACTS_OVERRIDE=str(self.facts), **self.extra_env)
        self.process = subprocess.Popen([str(BIN), "--socket", str(self.sock), "server", "--config", str(self.config), "--state-dir", "state"], cwd=self.root, stdout=self.log, stderr=self.log, env=env)
        deadline = time.monotonic() + 8
        last_error = None
        while time.monotonic() < deadline:
            if self.process.poll() is not None:
                raise AssertionError((self.root / "server.log").read_text())
            try:
                self.rpc("queues")
                return
            except (OSError, AssertionError) as exc:
                last_error = exc
                time.sleep(.02)
        raise AssertionError(f"server did not become ready: {last_error}")

    def stop(self, crash=False):
        if self.process and self.process.poll() is None:
            self.process.send_signal(signal.SIGKILL if crash else signal.SIGTERM)
            self.process.wait(timeout=8)

    def close(self):
        self.stop()
        self.log.close()
        self.temp.cleanup()

    def rpc(self, op, **kw):
        with socket.socket(socket.AF_UNIX) as conn:
            conn.settimeout(10)
            conn.connect(str(self.sock))
            conn.sendall(json.dumps(dict(version=1, op=op, **kw)).encode() + b"\n")
            line = conn.makefile("rb").readline()
        result = json.loads(line)
        assert result["ok"], result
        return result["data"]

    def submit(self, argv=None, timeout=500, memory=64 << 20, emergency=False, token=None, **kw):
        context = dict(command=dict(kind="exec", argv=argv or ["/usr/bin/true"]), cwd=str(self.root), env=dict(os.environ))
        return self.rpc("submit", token=token or str(uuid.uuid4()), context=context, timeout_ms=timeout, max_memory_bytes=memory, emergency=emergency, **kw)

    def status(self, j):
        return self.rpc("status", id=j["id"])

    def wait(self, j, state=None, timeout=8):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            value = self.status(j)
            if (state and value["state"] == state) or (not state and value["state"] not in ACTIVE):
                return value
            time.sleep(.01)
        raise AssertionError(f"wait timed out: {value}; {(self.root / 'server.log').read_text()}")

    def logs(self, j, stream="stdout"):
        return base64.b64decode(self.rpc("logs", id=j["id"], stream=stream)["data_base64"])

    def set_facts(self, used_mib, pressure="normal"):
        """Make the next probes see a 1024 MiB host with `used_mib` in use."""
        fresh = self.root / "facts.new"
        fresh.write_text(json.dumps(dict(physical_memory_bytes=1024 * MIB, available_memory_bytes=(1024 - used_mib) * MIB, memory_pressure=pressure)))
        fresh.replace(self.facts)

    def pool(self):
        return self.rpc("queues")["hosts"][0]["pool"]

    def until(self, what, check, timeout=20):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if check():
                return
            time.sleep(.05)
        raise AssertionError(f"never happened: {what}; {(self.root / 'server.log').read_text()}")

    def ticker(self, name, **kw):
        """A job that keeps counting into a file, and that file."""
        counter = self.root / f"{name}.count"
        job = self.submit([sys.executable, "-c", TICKER, str(counter)], timeout=60000, memory=64 * MIB, **kw)
        self.wait(job, "running")
        self.until(f"{name} counts", counter.exists)
        return job, counter

    def paused(self, j):
        return self.status(j)["memory"].get("paused")


def advancing(counter, within=2):
    """Whether the ticker behind `counter` counts on within `within` seconds."""
    before = counter.read_text()
    deadline = time.monotonic() + within
    while time.monotonic() < deadline:
        if counter.read_text() not in ("", before):
            return True
        time.sleep(.05)
    return False


def supervisor_freezes_clocks():
    # A job with a 1 s limit is held stopped for 1.5 s. Its timeout does not fire, and
    # the pause is reported apart from the time it ran.
    with tempfile.TemporaryDirectory(prefix="jq-sup-", dir="/tmp") as tmp:
        tmp = Path(tmp).resolve()
        spec = dict(id="pause", context=dict(command=dict(kind="exec", argv=["/bin/sleep", "0.6"]), cwd=str(tmp), env={}, umask=None), timeout_ms=1000, memory_bytes=1 << 30, monitor_ms=20, log_cap_bytes=1024)
        (tmp / "spec.json").write_text(json.dumps(spec))
        supervisor = subprocess.Popen([str(BIN), "__supervise", str(tmp)], stdin=subprocess.PIPE, stdout=subprocess.PIPE)
        try:
            for byte, then in [(b"G", .2), (b"P1", .7), (b"RP2", .8), (b"R", 0)]:
                supervisor.stdin.write(byte)
                supervisor.stdin.flush()
                time.sleep(then)
            supervisor.wait(timeout=10)
            events = supervisor.stdout.read()
        finally:
            supervisor.kill()
        # The supervisor confirms each pause under its number. A resume and a new pause
        # that arrive together leave the job paused, and the new request is confirmed too.
        confirmed = [(e["paused"], e["seq"]) for e in map(json.loads, events.splitlines()) if e["event"] == "paused"]
        assert confirmed == [(True, 1), (True, 2), (False, None)], events
        result = json.loads((tmp / "result.json").read_text())
        assert result["state"] == "succeeded", result
        assert result["paused_ms"] >= 1300 and result["elapsed_ms"] < 1000, result
    print("PASS: a paused job's clocks are frozen", flush=True)


def supervisor_says_it_is_alive():
    # A host's supervisor that is asked to (`keepalive` in its spec, which only the
    # helper of a remote job sets) says that it is alive from its first moment, before
    # the launch gate and whatever it is busy with. A local supervisor is never asked,
    # and sends nothing a daemon from before v0.1.8 would not know.
    def first_word(keepalive):
        with tempfile.TemporaryDirectory(prefix="jq-alive-", dir="/tmp") as tmp:
            spec = dict(id="quiet", context=dict(command=dict(kind="exec", argv=["/usr/bin/true"]), cwd=tmp, env={}, umask=None), timeout_ms=1000, memory_bytes=1 << 30, monitor_ms=20, log_cap_bytes=1024, keepalive=keepalive)
            (Path(tmp) / "spec.json").write_text(json.dumps(spec))
            supervisor = subprocess.Popen([str(BIN), "__supervise", tmp], stdin=subprocess.PIPE, stdout=subprocess.PIPE)
            try:
                ready, _, _ = select.select([supervisor.stdout], [], [], 3)
                word = json.loads(supervisor.stdout.readline()) if ready else None
                supervisor.stdin.close()
                supervisor.wait(timeout=10)
                return word
            finally:
                supervisor.kill()
    assert first_word(True) == {"event": "alive"}
    assert first_word(False) is None
    print("PASS: a supervisor reports that it is alive only when asked, before its job starts", flush=True)


def release_build_has_no_test_seam():
    # FLEETQ_FACTS_OVERRIDE exists only in a build with the test-seams feature.
    with tempfile.TemporaryDirectory(prefix="jq-seam-", dir="/tmp") as tmp:
        facts = Path(tmp) / "facts.json"
        facts.write_text(json.dumps(dict(physical_memory_bytes=1)))
        probed = subprocess.run([str(BIN), "__probe", tmp], env=dict(os.environ, FLEETQ_FACTS_OVERRIDE=str(facts)), capture_output=True, check=True)
        assert json.loads(probed.stdout)["physical_memory_bytes"] > 1 << 20, probed.stdout
    print("PASS: a release build ignores the facts override", flush=True)


def a_root_that_stops_itself(f):
    # macOS reports a stopped child as an exited one. The supervisor used to believe
    # it: at the timeout it could not reap the root, ended as monitoring_failed and left
    # the stopped process behind. A stopped root is still running: the job times out
    # and its tree is killed. Linux never made that report, and does the same.
    marker = f"stops-itself-{uuid.uuid4()}"
    stopped = f.submit(["/bin/sh", "-c", f": {marker}; kill -STOP $$; sleep 30"], timeout=500)
    result = f.wait(stopped, timeout=15)
    assert result["state"] == "timed_out", result
    assert subprocess.run(["pgrep", "-f", marker], capture_output=True).returncode == 1, "the stopped root was left behind"
    print("PASS: a job whose root stops itself times out and is cleaned up", flush=True)


def test(f):
    # Real client, direct argv boundaries, exported env, cwd, and override precedence.
    # Only allowlisted names (env_allow = FLEETQ_*) cross from the caller into the job.
    env = dict(os.environ, FLEETQ_TEST_OVERRIDE="client", FLEETQ_CLIENT_ONLY="captured", UNLISTED_VAR="must-not-pass")
    code = "import os,sys,json; print(json.dumps([os.getcwd(),os.environ['FLEETQ_TEST_OVERRIDE'],os.environ['FLEETQ_CLIENT_ONLY'],sys.argv[1],os.environ.get('UNLISTED_VAR')]))"
    cmd = [str(BIN), "--socket", str(f.sock), "--json", "submit", "--env", "FLEETQ_TEST_OVERRIDE=explicit", "--", sys.executable, "-c", code, "arg with spaces;$HOME"]
    cli = subprocess.run(cmd, cwd=f.root, env=env, check=True, capture_output=True)
    j = json.loads(cli.stdout)
    assert j["requested_timeout_ms"] == 10000
    result = f.wait(j)
    assert result["state"] == "succeeded", result

    # Every run gets its own TMPDIR (and TMP, TEMP), removed when the run ends; the
    # caller's TMPDIR does not reach it.
    tmp_code = "import os,json; d=os.environ['TMPDIR']; open(os.path.join(d,'shared-name'),'w').write('x'); print(json.dumps([d,os.environ['TMP'],os.environ['TEMP'],sorted(os.listdir(d)),oct(os.stat(d).st_mode & 0o777)]))"
    seen = []
    for _ in range(2):
        job = f.submit([sys.executable, "-c", tmp_code], timeout=5000)
        assert f.wait(job)["state"] == "succeeded", f.status(job)
        d, tmp, temp, listed, mode = json.loads(f.logs(job))
        assert d == tmp == temp and d != os.environ.get("TMPDIR"), (d, tmp, temp)
        assert os.path.basename(d).startswith("fleetq-" + job["id"].replace("-", "")[:8]), d
        assert listed == ["shared-name"] and mode == "0o700", (listed, mode)
        assert not os.path.exists(d), d
        seen.append(d)
    assert seen[0] != seen[1], seen
    print("PASS: every run gets a private TMPDIR, removed when it ends", flush=True)

    # Multiple runners still obey the sum of declared memory reservations.
    f.configure(runners=3, cap="128MiB", aging="10s")
    f.rpc("reload")
    occupied = [f.submit(["/bin/sleep", "5"], timeout=10000) for _ in range(2)]
    for job in occupied:
        f.wait(job, "running")
    waiting = f.submit(["/bin/sleep", "5"], timeout=10000)
    assert f.status(waiting)["state"] == "queued"
    assert f.rpc("queues")["reserved_memory_bytes"] == 128 << 20
    f.rpc("cancel", id=occupied[0]["id"])
    f.wait(occupied[0])
    f.wait(waiting, "running")
    for job in [occupied[1], waiting]:
        f.rpc("cancel", id=job["id"])
        f.wait(job)
    f.configure()
    f.rpc("reload")

    # A watchdog kill with attempts left re-queues the same job at low priority; the
    # caller's handle stays valid, the first attempt's logs are kept, and both kills
    # are in the failure log.
    f.configure(attempts=2)
    f.rpc("reload")
    retried = f.submit(["/bin/sh", "-c", "echo attempt; sleep 5"], timeout=150)
    result = f.wait(retried)
    assert result["state"] == "timed_out", result
    assert result["attempt"] == 2 and result["max_attempts"] == 2, result
    assert [h["state"] for h in result["history"]] == ["timed_out"], result
    assert (f.state / "jobs" / (retried["id"] + ".attempt-1")).is_dir()
    failures = f.rpc("failures", limit=10)["failures"]
    mine = [x["next"] for x in failures if x["id"] == retried["id"]]
    assert mine == ["requeued", "final"], failures
    f.configure()
    f.rpc("reload")
    assert json.loads(f.logs(j)) == [str(f.root), "explicit", "captured", "arg with spaces;$HOME", None]
    original_mask = os.umask(0o027)
    try:
        mask_job = subprocess.run([str(BIN), "--socket", str(f.sock), "--json", "submit", "--", sys.executable, "-c", "open('job-created-file','w').close()"], cwd=f.root, capture_output=True, check=True)
    finally:
        os.umask(original_mask)
    assert f.wait(json.loads(mask_job.stdout))["state"] == "succeeded"
    assert (f.root / "job-created-file").stat().st_mode & 0o777 == 0o640
    env["SHELL"] = "/bin/sh"
    shell = subprocess.run([str(BIN), "--socket", str(f.sock), "--json", "submit", "--wait", "--shell", "printf foo | tr o a"], cwd=f.root, env=env, capture_output=True)
    assert shell.returncode == 0, shell.stderr
    assert f.logs(json.loads(shell.stdout)) == b"faa"

    # Routing rounds up; the exact request is not the enforced deadline.
    rounded = f.submit(["/bin/sleep", ".25"], timeout=151)
    assert rounded["queue_limit_ms"] == 500
    assert f.wait(rounded)["state"] == "succeeded"
    timed = f.submit(["/bin/sh", "-c", "sleep 5 & wait"], timeout=150)
    result = f.wait(timed)
    assert result["state"] == "timed_out", result
    assert 140 <= result["outcome"]["elapsed_ms"] < 1000
    failed = f.submit(["/bin/sh", "-c", "exit 7"])
    assert f.wait(failed)["outcome"]["exit_code"] == 7
    spawned = f.submit(["/definitely/missing/fleetq-executable"])
    assert f.wait(spawned)["state"] == "spawn_failed"

    # Sustained aggregate memory, including children, exceeds one job's footprint cap.
    memcode = "import subprocess,sys,time; subprocess.Popen([sys.executable,'-c','import time; a=bytearray(80*1024*1024); time.sleep(5)']); time.sleep(5)"
    memory = f.submit([sys.executable, "-c", memcode], timeout=2000, memory=48 << 20)
    assert f.wait(memory)["state"] == "memory_exceeded"

    # A memory kill retries under double the cap, up to the host's cap; at that cap the job
    # ends with a resubmit hint instead of dying again under the same cap.
    f.configure(attempts=2)
    f.rpc("reload")
    grows = f.submit([sys.executable, "-c", "import time; a=bytearray(60*1024*1024); time.sleep(3)"], timeout=10000, memory=48 << 20)
    result = f.wait(grows, timeout=30)
    assert result["state"] == "succeeded" and result["attempt"] == 2, result
    assert result["max_memory_bytes"] == 96 << 20, result
    capped = f.submit([sys.executable, "-c", "import time; a=bytearray(300*1024*1024); time.sleep(5)"], timeout=10000, memory=192 << 20)
    result = f.wait(capped, timeout=30)
    assert result["state"] == "memory_exceeded" and result["attempt"] == 1, result
    assert "resubmit" in result["outcome"]["message"], result
    f.configure()
    f.rpc("reload")

    # A tree whose CPU stays flat for the stall window is stopped as stalled, with its
    # SIGTERM-ignoring child; pressure is not required in this configuration.
    f.configure(extra='stall_after = "1s"\nstall_min_cpu = "100ms"\nstall_requires_pressure = false')
    f.rpc("reload")
    stuck = f.submit(["/bin/sh", "-c", "trap '' TERM; sleep 30 & wait"], timeout=10000)
    result = f.wait(stuck)
    assert result["state"] == "stalled", result
    assert result["outcome"]["elapsed_ms"] < 8000, result
    f.configure()
    f.rpc("reload")

    supervisor_freezes_clocks()
    supervisor_says_it_is_alive()
    release_build_has_no_test_seam()
    a_root_that_stops_itself(f)

    # Output flooding stays bounded and never postpones the timeout.
    flood = f.submit([sys.executable, "-c", "import os;\nwhile True: os.write(1,b'x'*8192); os.write(2,b'y'*8192)"], timeout=150)
    result = f.wait(flood)
    assert result["state"] == "timed_out", result
    assert result["outcome"]["stdout_truncated"] and result["outcome"]["stderr_truncated"]
    assert len(f.logs(flood)) == 1024 and len(f.logs(flood, "stderr")) == 1024

    # One global lock, even with different state and socket paths.
    second = subprocess.run([str(BIN), "--socket", str(f.root / "other.sock"), "server", "--state-dir", str(f.root / "other-state")], capture_output=True, timeout=3)
    assert second.returncode != 0 and b"already running" in second.stderr

    # Queued + running withdrawal, repetition, and immutable completed results.
    blocker = f.submit(["/bin/sleep", "5"], timeout=10000)
    f.wait(blocker, "running")
    pending = f.submit()
    assert f.rpc("cancel", id=pending["id"])["state"] == "cancelled"
    assert f.rpc("cancel", id=pending["id"])["state"] == "cancelled"
    f.rpc("cancel", id=blocker["id"])
    assert f.wait(blocker)["state"] == "cancelled"
    assert f.rpc("cancel", id=rounded["id"])["state"] == "succeeded"

    # Idempotency and simultaneous agent submissions.
    tok = str(uuid.uuid4())
    with concurrent.futures.ThreadPoolExecutor(max_workers=12) as pool:
        duplicates = list(pool.map(lambda _: f.submit(token=tok), range(12)))
    assert len({j["id"] for j in duplicates}) == 1
    result = f.wait(duplicates[0])
    assert result["state"] == "succeeded", result

    # Emergency next-slot priority, FIFO, queue reassignment, and failed atomic reload.
    f.configure(aging="10s")
    f.rpc("reload")
    blocker = f.submit(["/bin/sleep", "5"], timeout=10000)
    f.wait(blocker, "running")
    a = f.submit(["/bin/echo", "a"], timeout=151)
    b = f.submit(["/bin/echo", "b"], timeout=501)
    urgent = f.submit(["/bin/echo", "urgent"], timeout=500, emergency=True)
    assert f.status(urgent)["state"] == "queued"
    f.configure(queues='["150ms", "2s", "10s"]', aging="10s")
    f.rpc("reload")
    assert f.status(a)["queue_limit_ms"] == 2000
    assert f.status(blocker)["queue_limit_ms"] == 10000
    old = f.config.read_text()
    f.config.write_text(old.replace('"10s"]', '"2s"]'))
    try:
        f.rpc("reload")
        raise AssertionError("invalid reload accepted")
    except AssertionError as e:
        assert "invalid reload accepted" not in str(e)
    assert f.rpc("queues")["config"]["queues_ms"] == [150, 2000, 10000]
    f.config.write_text(old)
    f.rpc("cancel", id=blocker["id"])
    urgent_done, a_done, b_done = f.wait(urgent), f.wait(a), f.wait(b)
    assert urgent_done["sequence"] > a_done["sequence"]
    assert urgent_done["started_at_ms"] <= a_done["started_at_ms"] <= b_done["started_at_ms"]

    # Crash kills running work, queued work survives, and executed side effects aren't retried.
    side_effect = f.root / "attempts"
    code = f"from pathlib import Path; import time; p=Path({str(side_effect)!r}); p.write_text(p.read_text()+'x' if p.exists() else 'x'); time.sleep(5)"
    running = f.submit([sys.executable, "-c", code], timeout=10000)
    f.wait(running, "running")
    deadline = time.monotonic() + 2
    while not side_effect.exists() and time.monotonic() < deadline:
        time.sleep(.01)
    queued = f.submit(["/bin/echo", "survived"], timeout=500)
    f.stop(crash=True)
    f.start()
    assert f.wait(running)["state"] == "interrupted"
    assert f.wait(queued)["state"] == "succeeded"
    assert side_effect.read_text() == "x"

    # An unexpectedly killed supervisor cannot leave its command consuming a reservation.
    running = f.submit(["/bin/sleep", "5"], timeout=10000)
    f.wait(running, "running")
    with sqlite3.connect(f.state / "jobs.sqlite") as conn:
        helper = conn.execute("SELECT helper_pid FROM jobs WHERE id=?", [running["id"]]).fetchone()[0]
    os.kill(helper, signal.SIGKILL)
    assert f.wait(running)["state"] == "monitoring_failed"
    assert f.rpc("queues")["reserved_memory_bytes"] == 0

    # Disconnect before receiving the submission response; retrying the token creates one job.
    token = str(uuid.uuid4())
    payload = dict(version=1, op="submit", token=token, context=dict(command=dict(kind="exec", argv=["/usr/bin/true"]), cwd=str(f.root), env=dict(os.environ)), timeout_ms=500, max_memory_bytes=64 << 20)
    with socket.socket(socket.AF_UNIX) as conn:
        conn.connect(str(f.sock))
        conn.sendall(json.dumps(payload).encode() + b"\n")
    retried = f.submit(token=token)
    assert f.wait(retried)["state"] == "succeeded"
    with sqlite3.connect(f.state / "jobs.sqlite") as conn:
        assert conn.execute("SELECT COUNT(*) FROM jobs WHERE token=?", [token]).fetchone()[0] == 1

    # A persistence/path failure becomes an explicit outcome, and later jobs remain runnable.
    blocker = f.submit(["/bin/sleep", "5"], timeout=10000)
    f.wait(blocker, "running")
    broken = f.submit()
    (f.state / "jobs" / broken["id"]).write_text("not a directory")
    f.rpc("cancel", id=blocker["id"])
    f.wait(blocker)
    assert f.wait(broken)["state"] == "spawn_failed"
    (f.state / "jobs" / broken["id"]).unlink()

    # Socket and all persisted job data are private.
    assert f.sock.stat().st_mode & 0o077 == 0
    for path in f.state.rglob("*"):
        assert path.stat().st_mode & 0o077 == 0, path

    # Historical estimates expose confidence and budget projections.
    queued = f.submit(["/bin/sleep", ".1"], timeout=500)
    status = f.status(queued)
    if status["estimate"]:
        assert status["estimate"]["historical"]["finish_at_ms"] <= status["estimate"]["budget"]["finish_at_ms"]
        assert "not guarantees" in status["estimate"]["assumptions"]
    f.wait(queued)

    # Aging overrides emergency priority once ordinary work has waited long enough.
    f.configure(aging="100ms")
    f.rpc("reload")
    blocker = f.submit(["/bin/sleep", "5"], timeout=10000)
    f.wait(blocker, "running")
    ordinary = f.submit(["/bin/echo", "aged"])
    time.sleep(.15)
    urgent = f.submit(["/bin/echo", "urgent"], emergency=True)
    f.rpc("cancel", id=blocker["id"])
    f.wait(blocker)
    ordinary_done, urgent_done = f.wait(ordinary), f.wait(urgent)
    assert ordinary_done["started_at_ms"] <= urgent_done["started_at_ms"]

    # A CLI wait survives the daemon restarting under it (an upgrade, say).
    slow = f.submit(["/bin/sleep", "3"], timeout=10000)
    f.wait(slow, "running")
    waiter = subprocess.Popen([str(BIN), "--socket", str(f.sock), "--json", "wait", slow["id"]], stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    time.sleep(.5)
    f.stop()
    time.sleep(1.5)
    f.start()
    out, err = waiter.communicate(timeout=60)
    # A stop interrupts local jobs (drain first to avoid that); the waiter reports the
    # recorded state instead of a transport error.
    assert json.loads(out)["state"] == "interrupted" and b"client_error" not in out, (waiter.returncode, out, err)
    print("PASS: a waiting client rides out a daemon restart", flush=True)
    # Retention runs on startup; queued/running rows are not candidates for pruning.
    f.config.write_text(f.config.read_text().replace('[env]', 'retention = "50ms"\n[env]'))
    time.sleep(.1)
    f.stop()
    f.start()
    assert not f.rpc("jobs", all=True)["jobs"]
    print("PASS: native CLI/API, limits, cancellation, singleton, concurrency, reload, crash recovery, privacy, estimates")


if __name__ == "__main__":
    fixture = Fixture()
    try:
        test(fixture)
    except BaseException:
        print((fixture.root / "server.log").read_text(), file=sys.stderr)
        raise
    finally:
        fixture.close()
