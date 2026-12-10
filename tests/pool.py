#!/usr/bin/env python3
"""Shared memory pools end to end: admission, pause and resume, kill and requeue, reserved
jobs, mode reload, and the same over ssh (an ssh-shaped fake), with a host whose fleetq
is too old to pause. Host memory and pressure come from FLEETQ_FACTS_OVERRIDE, so the
binary must be built with the test-seams feature:
  cargo build --release --features test-seams --target-dir target/seams
Run: python3 tests/pool.py target/seams/release/fleetq"""
import json, os, signal, stat, subprocess, sys, tempfile, time, uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from hosts import FAKE_SSH  # noqa: E402
from smoke import BIN, MIB, Fixture, advancing  # noqa: E402

# Stands for a fleetq from before memory pools: its supervisor never sees P or R.
OLD_FLEETQ = """#!/usr/bin/env python3
import os, subprocess, sys
if sys.argv[1] != "__supervise":
    os.execv("{bin}", ["{bin}"] + sys.argv[1:])
supervisor = subprocess.Popen(["{bin}"] + sys.argv[1:], stdin=subprocess.PIPE)
while byte := os.read(0, 1):
    if byte not in (b"P", b"R"):
        supervisor.stdin.write(byte)
        supervisor.stdin.flush()
supervisor.stdin.close()
sys.exit(supervisor.wait())
"""

# Stands for a host behind a dead connection: its supervisor runs, but no event of it
# comes back, as when ssh stays open after the network under it is gone.
MUTE_FLEETQ = """#!/bin/sh
if [ "$1" = __supervise ]; then exec "{bin}" "$@" > /dev/null; fi
exec "{bin}" "$@"
"""

REMOTE_HOSTS = """
[[hosts]]
name = "far"
max_load = 1000
ssh = "far-host"
bin = "{bin}"
memory_mode = "shared"
pool = "1000MiB"
[[hosts]]
name = "old"
max_load = 1000
ssh = "old-host"
bin = "{old}"
memory_mode = "shared"
pool = "1000MiB"
[[hosts]]
name = "mute"
max_load = 1000
ssh = "mute-host"
bin = "{mute}"
[[rules]]
name = "mute-only"
when = {{ labels = "mute" }}
require = {{ host = "mute" }}
[[rules]]
name = "old-only"
when = {{ labels = "old" }}
require = {{ host = "old" }}
[[rules]]
name = "far-otherwise"
when = {{ labels = "far" }}
require = {{ host = "far" }}
"""


def memory_modes(f):
    shared = dict(runners=4, cap="1000MiB", aging="60s", attempts=2, queues='["150ms", "500ms", "2s", "10s", "60s"]', extra='memory_mode = "shared"\ndefault_expected_memory = "32MiB"\n')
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
    # Twice the host's max_pause (10 min) is the most pause time its timeout leaves out.
    assert json.loads((f.state / "jobs" / first["id"] / "spec.json").read_text())["pause_budget_ms"] == 1_200_000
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

    f.rpc("cancel", id=new["id"])
    f.wait(new)

    # Host memory pressure pauses with memory showing free.
    # It is the only job: at the next probe it runs again, and flat use does not pause it twice.
    calm, calm_count = f.ticker("calm")
    f.set_facts(100, "warn")
    seen = []
    f.until("pressure pauses the job", lambda: seen.append(f.paused(calm)) or seen[-1])
    assert seen[-1]["reason"] == "host memory pressure warn"
    f.until("the only job resumes", lambda: not f.paused(calm))
    time.sleep(4.5)
    assert not f.paused(calm) and advancing(calm_count)
    f.set_facts(100)
    f.rpc("cancel", id=calm["id"])
    f.wait(calm)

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
    f.configure(**shared)
    f.rpc("reload")
    cli = subprocess.run([str(BIN), "--socket", str(f.sock), "--json", "submit", "--memory-mode", "reserved", "--max-memory", "300MiB", "--timeout", "60s", "--", "/bin/sleep", "60"], cwd=f.root, check=True, capture_output=True)
    reserved = json.loads(cli.stdout)
    f.wait(reserved, "running")
    assert f.status(reserved)["memory"]["mode"] == "reserved"
    pool = f.pool()
    assert pool["reserved_bytes"] == 300 * MIB and pool["growth_bytes"] > 290 * MIB, pool
    held, _ = f.ticker("held")
    sharer, sharer_count = f.ticker("sharer")
    f.set_facts(950)
    f.until("the newest shared job is paused", lambda: f.paused(sharer))
    time.sleep(2.5)
    assert not f.paused(reserved) and f.status(reserved)["state"] == "running"
    assert f.paused(sharer) and not f.paused(held)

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
    for job in [reserved, held, sharer, late]:
        f.rpc("cancel", id=job["id"])
        f.wait(job)
    f.facts.unlink()
    print("PASS: shared pool admission, pause and resume, kill and requeue, reserved jobs, mode reload", flush=True)


def remote_pools(f, remote):
    # The daemon pauses a remote job through its helper: the tree stops on the host, the
    # helper and its ssh keep running, and a resume takes the same road.
    # An older job keeps running beside it, so the paused job stays paused until the
    # low-water mark.
    keeper, _ = f.ticker("keeper", labels=["far"])
    job, counter = f.ticker("remote", labels=["far"])
    assert f.status(job)["host"] == "far" and f.status(job)["memory"]["mode"] == "shared"
    f.set_facts(950)
    f.until("the remote job is paused", lambda: f.paused(job))
    f.until("the remote tree stops", lambda: not advancing(counter))
    assert not f.paused(keeper)
    f.set_facts(100)
    f.until("the remote job resumes", lambda: not f.paused(job))
    f.until("the remote tree runs again", lambda: advancing(counter))
    # At critical the job is killed on the host and queued again. The rerun has its own
    # directory there; the killed run's directory, with its logs, is left alone.
    f.set_facts(985)
    f.until("the remote job is requeued", lambda: f.status(job)["state"] == "queued")
    assert not advancing(counter) and f.status(job)["attempt"] == 1
    jobs = remote / "far-host" / ".local/state/fleetq-remote/jobs"
    assert (jobs / job["id"] / "stdout").exists(), list(jobs.iterdir())
    f.set_facts(100)
    f.wait(job, "running", timeout=30)
    f.until("it runs again", lambda: advancing(counter))
    assert (jobs / (job["id"] + ".rerun-1")).is_dir() and (jobs / job["id"] / "stdout").exists(), list(jobs.iterdir())
    for done in [job, keeper]:
        f.rpc("cancel", id=done["id"])
        f.wait(done, timeout=30)
    print("PASS: a remote job is paused, resumed, killed and requeued by its host's pool", flush=True)

    # A host with an older fleetq never confirms a pause. The job is not shown as paused
    # while it runs on, and the pool stops trying to pause it.
    deaf, counter = f.ticker("deaf", labels=["old"])
    f.set_facts(950)
    f.until("the pool gives up pausing it", lambda: f.status(deaf)["memory"].get("unpausable"), timeout=40)
    assert not f.paused(deaf) and advancing(counter)
    assert "did not confirm a pause" in (f.root / "server.log").read_text()
    f.set_facts(100)
    f.rpc("cancel", id=deaf["id"])
    f.wait(deaf, timeout=30)
    print("PASS: a host that cannot pause is noticed, and its job is never shown as paused", flush=True)


def lost_links(f):
    # No event from the host for the silence window (60 s; 6 s in this test): the helper
    # gives the connection up long before the job's 60 s limit, and the attempt ends as
    # one the watchdog retries.
    started = time.monotonic()
    job, _ = f.ticker("unheard", labels=["mute"])
    f.until("the lost connection ends the attempt", lambda: f.status(job).get("history"), timeout=40)
    assert time.monotonic() - started < 45
    first = f.status(job)["history"][0]
    assert first["state"] == "stalled" and "connection to mute lost: no word from its supervisor for 6 s" in first["message"], first
    f.rpc("cancel", id=job["id"])
    f.wait(job, timeout=30)
    print("PASS: a connection with no word from the host is given up, and the attempt retried", flush=True)


def lost_helper(f):
    # The daemon's machine sleeps: the helper stops, and with it the heartbeats it sends
    # the host every 5 s. The host's supervisor ends the job after its window (60 s; 8 s
    # in this test) without waiting for the connection to close.
    job, counter = f.ticker("orphan", labels=["far"])
    helper = subprocess.run(["pgrep", "-f", f"__remote .*{job['id']}"], capture_output=True, text=True).stdout.split()
    assert len(helper) == 1, helper
    os.kill(int(helper[0]), signal.SIGSTOP)
    try:
        f.until("the host ends the job it no longer hears a daemon for", lambda: not advancing(counter, within=3), timeout=40)
    finally:
        os.kill(int(helper[0]), signal.SIGCONT)
    f.rpc("cancel", id=job["id"])
    f.wait(job, timeout=30)
    print("PASS: a host ends a job whose helper stopped sending heartbeats", flush=True)


def supervised(tmp, name, script):
    """A job under a supervisor of its own, as on a host: (supervisor, its directory)."""
    job = Path(tmp) / name
    job.mkdir()
    spec = dict(id=name, context=dict(command=dict(kind="shell", command=script, shell="/bin/sh"), cwd=str(job), env={}, umask=None), timeout_ms=60000, memory_bytes=1 << 30, monitor_ms=20, log_cap_bytes=1024)
    (job / "spec.json").write_text(json.dumps(spec))
    env = dict(os.environ, FLEETQ_HEARTBEAT_LOSS_MS="2000")
    supervisor = subprocess.Popen([str(BIN), "__supervise", str(job)], stdin=subprocess.PIPE, stdout=subprocess.DEVNULL, env=env)
    return supervisor, job


def lost_daemon():
    # The helper's heartbeats stop while the job is paused (the daemon's machine slept).
    # After the window (60 s; 2 s in this test) the host's supervisor ends the job
    # itself: the stopped tree is killed, not left stopped until sshd notices.
    with tempfile.TemporaryDirectory(prefix="jq-beat-", dir="/tmp") as tmp:
        marker = f"heartbeat-{uuid.uuid4()}"
        supervisor, job = supervised(tmp, "left", f": {marker}; sleep 50")
        try:
            for byte, then in [(b"G", .3), (b"H", .2), (b"P1", .5), (b"H", 0)]:
                supervisor.stdin.write(byte)
                supervisor.stdin.flush()
                time.sleep(then)
            supervisor.wait(timeout=10)
        finally:
            supervisor.kill()
        result = json.loads((job / "result.json").read_text())
        assert result["state"] == "interrupted" and "no word from the daemon for 2 s" in result["message"], result
        assert subprocess.run(["pgrep", "-f", marker], capture_output=True).returncode == 1, "the paused tree was left behind"
        # A daemon that never sends a heartbeat (an older one) is not judged: its paused
        # job stays paused, and runs on when it is resumed.
        supervisor, job = supervised(tmp, "old-daemon", "sleep 1")
        try:
            for byte, then in [(b"G", .3), (b"P1", 4), (b"R", 0)]:
                assert supervisor.poll() is None, "the job of a daemon without heartbeats was ended"
                supervisor.stdin.write(byte)
                supervisor.stdin.flush()
                time.sleep(then)
            supervisor.wait(timeout=10)
        finally:
            supervisor.kill()
        assert json.loads((job / "result.json").read_text())["state"] == "succeeded"
    print("PASS: a paused job whose daemon went quiet is ended on its host; an older daemon's is not", flush=True)


if __name__ == "__main__":
    tmp = Path(tempfile.mkdtemp(prefix="jq-pool-", dir="/tmp")).resolve()
    remote = tmp / "remote"
    (tmp / "bin").mkdir()
    ssh = tmp / "bin" / "ssh"
    ssh.write_text(FAKE_SSH.format(remote=remote))
    old = tmp / "bin" / "fleetq-without-pause"
    old.write_text(OLD_FLEETQ.format(bin=BIN))
    mute = tmp / "bin" / "fleetq-unheard"
    mute.write_text(MUTE_FLEETQ.format(bin=BIN))
    for script in [ssh, old, mute]:
        script.chmod(script.stat().st_mode | stat.S_IXUSR)
    os.environ["PATH"] = f"{tmp / 'bin'}:{os.environ['PATH']}"
    lost_daemon()
    Fixture.extra_env = dict(FLEETQ_LINK_SILENCE_MS="6000", FLEETQ_HEARTBEAT_LOSS_MS="8000")
    fixture = Fixture()
    try:
        memory_modes(fixture)
        fixture.set_facts(100)
        fixture.configure(extra=REMOTE_HOSTS.format(bin=BIN, old=old, mute=mute), queues='["2s", "10s", "60s"]', cap="1GiB", attempts=2)
        fixture.rpc("reload")
        fixture.until("the remote pools are measured", lambda: all(h["pool"]["used_bytes"] == 100 * MIB for h in fixture.rpc("queues")["hosts"] if h["pool"]))
        remote_pools(fixture, remote)
        lost_helper(fixture)
        lost_links(fixture)
    except BaseException:
        print((fixture.root / "server.log").read_text(), file=sys.stderr)
        raise
    finally:
        fixture.close()
