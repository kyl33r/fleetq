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
        env = dict(os.environ, FLEETQ_FACTS_OVERRIDE=str(self.facts))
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
        supervisor = subprocess.Popen([str(BIN), "__supervise", str(tmp)], stdin=subprocess.PIPE, stdout=subprocess.DEVNULL)
        try:
            for byte, then in [(b"G", .2), (b"P", 1.5), (b"R", 0)]:
                supervisor.stdin.write(byte)
                supervisor.stdin.flush()
                time.sleep(then)
            supervisor.wait(timeout=10)
        finally:
            supervisor.kill()
        result = json.loads((tmp / "result.json").read_text())
        assert result["state"] == "succeeded", result
        assert result["paused_ms"] >= 1300 and result["elapsed_ms"] < 1000, result
    print("PASS: a paused job's clocks are frozen", flush=True)


def memory_modes(f):
    shared = dict(runners=4, cap="1000MiB", aging="60s", queues='["150ms", "500ms", "2s", "10s", "60s"]', extra='memory_mode = "shared"\ndefault_expected_memory = "32MiB"\n')
    f.set_facts(100)
    f.configure(**shared)
    f.rpc("reload")
    f.until("the pool is measured", lambda: f.pool()["used_bytes"] == 100 * MIB)
    assert f.rpc("queues")["hosts"][0]["memory_mode"] == "shared"

    # Admission counts growth. Two jobs that each declare 450 MiB would both fit a 1000 MiB
    # reservation budget, and measured use says 100 MiB. But the first has yet to grow.
    first = f.submit(["/bin/sleep", "60"], timeout=60000, memory=450 * MIB)
    f.wait(first, "running")
    assert f.status(first)["memory"]["mode"] == "shared"
    second = f.submit(["/bin/sleep", "60"], timeout=60000, memory=450 * MIB)
    time.sleep(.3)
    assert f.status(second)["state"] == "queued"
    why = f.rpc("explain", id=second["id"])["hosts"][0]
    assert "growth" in why["limits"][0]["reason"] and why["limits"][0]["rule"] == "memory_pool", why
    assert why["pool"]["growth_bytes"] > 400 * MIB and why["memory_need_bytes"] == 450 * MIB, why
    for job in [first, second]:
        f.rpc("cancel", id=job["id"])
        f.wait(job)

    # Without a declared size there is no per-job cap: 80 MiB under a 64 MiB default runs.
    context = dict(command=dict(kind="exec", argv=[sys.executable, "-c", "import time; a=bytearray(80*1024*1024); time.sleep(.5)"]), cwd=str(f.root), env={})
    uncapped = f.rpc("submit", token=str(uuid.uuid4()), context=context, timeout_ms=10000)
    assert f.wait(uncapped)["state"] == "succeeded"

    # High water pauses the newest job: its tree stops, the older job runs on.
    old, old_count = f.ticker("old")
    new, new_count = f.ticker("new")
    f.set_facts(950)
    f.until("the newest job is paused", lambda: f.paused(new))
    assert "paused (pool at 9" in f.status(new)["summary"], f.status(new)["summary"]
    assert not f.paused(old) and advancing(old_count) and not advancing(new_count)
    listing = subprocess.run([str(BIN), "--socket", str(f.sock), "jobs"], capture_output=True, check=True, text=True).stdout
    assert any(new["id"] in line and "paused" in line for line in listing.splitlines()), listing
    # Between the marks the pool has room for a small job, but the paused job is first.
    waiting = f.submit(["/bin/echo", "after the pause"], timeout=60000, memory=16 * MIB)
    f.set_facts(760)
    f.until("the pool is measured again", lambda: f.pool()["used_bytes"] == 760 * MIB)
    time.sleep(.3)
    assert f.status(waiting)["state"] == "queued" and f.paused(new)
    reason = f.rpc("explain", id=waiting["id"])["hosts"][0]["limits"][0]["reason"]
    assert "paused job(s) resume before" in reason, reason
    # Low water resumes it, and only then the queued job starts.
    f.set_facts(100)
    f.until("the paused job resumes", lambda: not f.paused(new))
    assert advancing(new_count)
    assert f.wait(waiting)["state"] == "succeeded"
    f.rpc("cancel", id=old["id"])
    f.wait(old)

    # Host memory pressure pauses with memory showing free.
    f.set_facts(100, "warn")
    f.until("pressure pauses the job", lambda: f.paused(new))
    assert f.paused(new)["reason"] == "host memory pressure warn"
    f.set_facts(100)
    f.until("the job resumes", lambda: not f.paused(new))
    f.rpc("cancel", id=new["id"])
    f.wait(new)

    # Critical: pausing frees nothing, so the newest restartable job is killed and queued
    # again first, with no attempt counted. A push job is only ever paused.
    f.configure(**dict(shared, runners=2))
    f.rpc("reload")
    push, _ = f.ticker("push", labels=["push"])
    victim, victim_count = f.ticker("victim")
    f.set_facts(985)
    f.until("the restartable job is killed and requeued", lambda: f.status(victim)["state"] == "queued")
    requeued = f.status(victim)
    assert requeued["attempt"] == 1 and "history" not in requeued, requeued
    assert requeued["memory"]["front"] and requeued["memory"]["pool_requeues"] == 1, requeued
    assert not advancing(victim_count)
    assert [x["next"] for x in f.rpc("failures", limit=10)["failures"] if x["id"] == victim["id"]] == ["requeued_first"]
    f.until("the push job is paused", lambda: f.paused(push))
    urgent = f.submit(["/bin/echo", "urgent"], timeout=60000, memory=16 * MIB, priority="high")
    time.sleep(4.5)
    assert f.status(push)["state"] == "running" and f.paused(push), f.status(push)
    # Memory is back: the paused job resumes, then the killed job starts before the
    # high-priority job that also waited (two runners: it waits for one).
    f.set_facts(100)
    f.wait(victim, "running", timeout=20)
    assert not f.paused(push) and f.status(urgent)["state"] == "queued"
    for job in [victim, push]:
        f.rpc("cancel", id=job["id"])
        f.wait(job)
    assert f.wait(urgent)["state"] == "succeeded"

    # A job submitted as reserved keeps its guarantee on a shared host: its reservation
    # leaves the pool, and the pool never pauses it.
    cli = subprocess.run([str(BIN), "--socket", str(f.sock), "--json", "submit", "--memory-mode", "reserved", "--max-memory", "300MiB", "--timeout", "60s", "--", "/bin/sleep", "60"], cwd=f.root, check=True, capture_output=True)
    reserved = json.loads(cli.stdout)
    f.wait(reserved, "running")
    assert f.status(reserved)["memory"]["mode"] == "reserved"
    pool = f.pool()
    assert pool["reserved_bytes"] == 300 * MIB and pool["size_bytes"] == 700 * MIB, pool
    sharer, sharer_count = f.ticker("sharer")
    # 650 MiB is over the high-water mark of the 700 MiB left, and under its critical mark.
    f.set_facts(650)
    f.until("the shared job is paused", lambda: f.paused(sharer))
    time.sleep(2.5)
    assert not f.paused(reserved) and f.status(reserved)["state"] == "running"

    # A reload to reserved needs no drain: the paused job resumes at once and keeps the
    # mode it started under; a job started afterwards reserves.
    f.configure(runners=4, cap="1000MiB", aging="60s", queues=shared["queues"])
    f.rpc("reload")
    assert not f.paused(sharer) and f.status(sharer)["memory"]["mode"] == "shared"
    assert advancing(sharer_count)
    host = f.rpc("queues")["hosts"][0]
    assert host["memory_mode"] == "reserved" and host["pool"] is None, host
    late = f.submit(["/bin/sleep", "60"], timeout=60000)
    f.wait(late, "running")
    assert f.status(late)["memory"]["mode"] == "reserved"
    for job in [reserved, sharer, late]:
        f.rpc("cancel", id=job["id"])
        f.wait(job)
    f.facts.unlink()
    f.configure()
    f.rpc("reload")
    print("PASS: shared pool admission, pause and resume, kill and requeue, reserved jobs, mode reload", flush=True)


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
    memory_modes(f)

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
