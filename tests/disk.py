#!/usr/bin/env python3
"""Disk as a managed resource, end to end through the CLI, on the local host and on a
remote one (ssh-shaped fake): lanes, caches and job directories appear in `workspaces`
with their owner and a size measured in the background; `pin` marks a workspace;
`clean` refuses what is in use or pinned, archives a lane without its ignored bulk and
reports what it freed; `restore` rebuilds the lane byte for byte and reruns setup.
Run: python3 tests/disk.py [target/release/fleetq]"""
import fcntl, json, os, subprocess, sys, tempfile, time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from smoke import BIN, Fixture  # noqa: E402
from hosts import FAKE_SSH  # noqa: E402
from checks import check, git, result_when  # noqa: E402

BULK = 3_000_000


def config(remote_bin, far_disk="", top="disk_gc = true"):
    return f"""disk_scan_interval = "200ms"
{top}
[[hosts]]
name = "here"
max_load = 1000
runners = 2
[[hosts]]
name = "far"
max_load = 1000
ssh = "far-host"
bin = "{remote_bin}"
runners = 2
{far_disk}
[[rules]]
name = "far-only"
when = {{ labels = "far" }}
require = {{ host = "far" }}
[[rules]]
name = "here-only"
when = {{ labels = "here" }}
require = {{ host = "here" }}

[[repos]]
name = "demo"
match = "example.com/acme/demo"
base = "main"
lanes = {{ root = "lanes/demo", stash = [".eval-artifacts"] }}
setup = ["echo ready > .setup-ran"]
"""


def make_repo(root):
    repo = root / "demo"
    repo.mkdir()
    git(repo, "init", "-q", "-b", "main")
    git(repo, "config", "user.email", "t@t")
    git(repo, "config", "user.name", "t")
    git(repo, "remote", "add", "origin", "https://example.com/acme/demo.git")
    (repo / "text.txt").write_text("one\ntwo\n")
    (repo / ".gitignore").write_text("node_modules/\n.eval-artifacts/\n.setup-ran\n")
    git(repo, "add", "-A")
    git(repo, "commit", "-qm", "base")
    return repo


def cli(f, *args, env=None, code=0, json_out=True):
    clean_env = {k: v for k, v in os.environ.items() if k not in ("FLEETQ_SESSION", "FLEETQ_PANE")}
    r = subprocess.run([str(BIN), "--socket", str(f.sock), *(["--json"] if json_out else []), *args],
                       capture_output=True, text=True, env={**clean_env, **(env or {})})
    assert r.returncode == code, (args, r.returncode, r.stdout, r.stderr)
    return r


def workspaces(f, *args, **kw):
    return json.loads(cli(f, "workspaces", *args, **kw).stdout)["workspaces"]


def one(rows, host, name):
    found = [w for w in rows if w["host"] == host and w["name"] == name]
    assert len(found) == 1, (host, name, rows)
    return found[0]


def lane_job(f, repo, command, **kw):
    return check(f, repo, "run:" + command, lane="l1", baseline=False, **kw)


def finished(f, job):
    r = result_when(f, job, lambda r: r["kind"] == "result")
    assert r["data"]["status"] == "passed", (r, f.logs(job, "stderr"))


def snapshot(lane):
    def run(*args):
        return subprocess.run(["git", "-C", str(lane), *args], check=True, capture_output=True).stdout
    untracked = [p for p in run("ls-files", "--others", "--exclude-standard", "-z").decode().split("\0") if p]
    return dict(head=run("rev-parse", "HEAD"), diff=run("diff", "--binary", "HEAD"),
                untracked={p: (lane / p).read_bytes() for p in untracked})


def test_registry(f, repo, far_lane, here_lane):
    # A running job holds its lane: it shows as in use.
    sleeper = lane_job(f, repo, "sleep 2", labels=["far", "pane=alpha"])
    f.wait(sleeper, state="running", timeout=20)
    deadline = time.monotonic() + 10
    while not far_lane.exists():
        assert time.monotonic() < deadline, "the lane was never checked out"
        time.sleep(.05)
    held = one(workspaces(f), "far", "demo/l1")
    assert held["in_use"] is True and held["state"] == "live", held
    finished(f, sleeper)

    dirty = lane_job(f, repo, "echo changed >> text.txt; echo note > notes.txt; mkdir -p node_modules .eval-artifacts; "
                     f"head -c {BULK} /dev/urandom > node_modules/bulk.bin; echo score-1 > .eval-artifacts/run.json",
                     labels=["far", "pane=alpha"])
    local = lane_job(f, repo, "echo local > here.txt", labels=["here"], session="sess-b")
    finished(f, dirty)
    finished(f, local)
    deadline = time.monotonic() + 20
    while True:
        rows = workspaces(f)
        far = one(rows, "far", "demo/l1")
        if (far["size_bytes"] or 0) >= BULK:
            break
        assert time.monotonic() < deadline, f"the lane was never measured: {far}"
        time.sleep(.1)
    assert far["kind"] == "lane" and far["owner"] == "pane=alpha" and far["state"] == "live", far
    assert Path(far["path"]).resolve() == far_lane.resolve(), far
    assert far["pinned"] is False and far["in_use"] is False, far
    here = one(rows, "here", "demo/l1")
    assert here["owner"] == "sess-b" and Path(here["path"]).resolve() == here_lane.resolve(), here
    assert any(w["kind"] == "cache" and w["host"] == "far" for w in rows), rows
    kept = one(rows, "here", f"job/{local['id']}")
    assert kept["in_use"] is True and "daemon" in kept["in_use_by"], kept
    assert {w["host"] for w in workspaces(f, "--host", "far")} == {"far"}
    mine = workspaces(f, "--mine", env={"FLEETQ_PANE": "alpha"})
    assert mine and {w["owner"] for w in mine} == {"pane=alpha"}, mine
    assert [w["name"] for w in workspaces(f, "--mine", "--session", "sess-b") if w["kind"] == "lane"] == ["demo/l1"]
    assert "FLEETQ_PANE" in cli(f, "workspaces", "--mine", code=2, json_out=False).stderr
    assert "no host named nowhere" in cli(f, "workspaces", "--host", "nowhere", code=2, json_out=False).stderr
    table = cli(f, "workspaces", json_out=False).stdout
    assert table.startswith("HOST") and "pane=alpha" in table and "MiB" in table, table
    print("PASS: workspaces lists lanes, caches and job directories per host, with owner, use and a background-measured size", flush=True)

    cli(f, "pin", "demo/l1", "--host", "far")
    assert one(workspaces(f), "far", "demo/l1")["pinned"] is True
    assert one(workspaces(f), "here", "demo/l1")["pinned"] is False, "--host far pins on that host only"
    cli(f, "unpin", "demo/l1", "--host", "far")
    assert one(workspaces(f), "far", "demo/l1")["pinned"] is False
    assert "no workspace named nope/x" in cli(f, "pin", "nope/x", code=2, json_out=False).stderr
    print("PASS: pin and unpin mark a workspace on the hosts that have it", flush=True)
    return local


def test_held_lane_requeues(f, repo):
    # A clean or restore holds the lane for longer than a job waits (FLEETQ_HOLD_WAIT):
    # the job goes back to the queue, and runs once the lane is free.
    with open(f.state / "locks/demo/l1.lock", "a+") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        job = lane_job(f, repo, "true", labels=["here"], session="sess-b")
        deadline = time.monotonic() + 15
        while "goes back to the queue" not in (f.root / "server.log").read_text():
            assert time.monotonic() < deadline, f.status(job)
            assert f.status(job)["state"] in ("queued", "starting", "running"), f.status(job)
            time.sleep(.1)
        fcntl.flock(lock, fcntl.LOCK_UN)
    finished(f, job)
    assert f.status(job)["attempt"] == 1, f.status(job)
    print("PASS: a job whose lane stays held goes back to the queue and runs when the lane is free", flush=True)


def test_clean_and_restore(f, repo, far_lane, here_lane, remote_home, local):
    cli(f, "pin", "demo/l1", "--host", "far")
    refused = json.loads(cli(f, "clean", "demo/l1", "--host", "far", code=1).stdout)
    assert refused["refused"][0]["reason"] == "pinned" and far_lane.exists(), refused
    cli(f, "unpin", "demo/l1", "--host", "far")
    before = snapshot(far_lane)
    assert before["diff"] and set(before["untracked"]) == {"notes.txt"}, before
    cleaned = json.loads(cli(f, "clean", "demo/l1", "--host", "far").stdout)
    done = cleaned["cleaned"][0]
    assert done["action"] == "archived" and done["host"] == "far", cleaned
    assert not far_lane.exists(), "the working copy is gone once archived"
    archive = remote_home / ".local/state/fleetq-remote/archives" / done["archive"]
    assert archive.stat().st_size == done["archive_bytes"]
    # The bulk is random bytes: an archive this small cannot hold it.
    assert done["archive_bytes"] < BULK // 10 and done["freed_bytes"] > BULK * 9 // 10, done
    assert cleaned["freed_bytes"] == done["freed_bytes"]
    # An operator's clean goes ahead, and says what went with the lane and is in no archive.
    assert done["dropped"] == [".setup-ran (ignored, so not archived)"], done
    assert here_lane.exists(), "--host far leaves the same lane on the other host alone"
    archived = one(workspaces(f), "far", "demo/l1")
    assert archived["state"] == "archived" and archived["archive_bytes"] == done["archive_bytes"], archived
    print("PASS: clean refuses a pinned lane, archives it without its ignored bulk and reports what it freed", flush=True)

    restored = json.loads(cli(f, "restore", "demo/l1", "--host", "far").stdout)["done"][0]
    assert restored["setup"] == "ok" and restored["host"] == "far", restored
    assert snapshot(far_lane) == before
    assert (far_lane / ".eval-artifacts/run.json").read_text() == "score-1\n"
    assert not (far_lane / "node_modules").exists(), "ignored bulk came back"
    assert (far_lane / ".setup-ran").read_text() == "ready\n", "setup did not rerun"
    assert not archive.exists() and one(workspaces(f), "far", "demo/l1")["state"] == "live"
    assert "no archive of a workspace named demo/l1" in cli(f, "restore", "demo/l1", "--host", "far", code=2, json_out=False).stderr
    print("PASS: restore reproduces HEAD, the diff and the untracked files byte for byte and reruns setup", flush=True)

    # The restored lane takes jobs again; while one runs, clean refuses the lane.
    sleeper = lane_job(f, repo, "test -f text.txt && test ! -e notes.txt && sleep 2", labels=["far", "pane=alpha"])
    f.wait(sleeper, state="running", timeout=20)
    refused = json.loads(cli(f, "clean", "demo/l1", "--host", "far", "--purge", code=1).stdout)
    assert refused["cleaned"] == [] and refused["refused"][0]["reason"].startswith("in use"), refused
    finished(f, sleeper)
    assert far_lane.exists()
    print("PASS: a running job's lane is refused by clean", flush=True)

    assert json.loads(cli(f, "clean", "--older-than", "1h").stdout)["cleaned"] == []
    assert far_lane.exists() and here_lane.exists()
    swept = cli(f, "clean", "--mine", "--purge", env={"FLEETQ_PANE": "alpha"}, json_out=False).stdout
    assert "purged" in swept and "freed" in swept and swept.rstrip().endswith("GiB"), swept
    assert not far_lane.exists() and here_lane.exists(), swept
    assert one(workspaces(f), "far", "demo/l1")["state"] == "purged"
    # A job sent to an archived lane starts it fresh. The archive holds the lane's work,
    # so it stays, listed under its own name, until someone restores or purges it.
    finished(f, lane_job(f, repo, "echo one > one.txt", labels=["far", "pane=alpha"]))
    first = json.loads(cli(f, "clean", "demo/l1", "--host", "far").stdout)["cleaned"][0]
    finished(f, lane_job(f, repo, "echo two > two.txt", labels=["far", "pane=alpha"]))
    names = {w["name"]: w for w in workspaces(f, "--host", "far")}
    stamp = first["archive"][len("demo/l1-"):-len(".tar.zst")]
    assert names[f"demo/l1@{stamp}"]["kind"] == "archive" and names["demo/l1"]["state"] == "live", names
    kept = json.loads(cli(f, "archives", "--host", "far").stdout)["archives"]
    assert [a["archive"] for a in kept] == [first["archive"]], kept
    assert (remote_home / ".local/state/fleetq-remote/archives" / first["archive"]).exists()
    cli(f, "clean", "demo/l1", "--host", "far", "--purge")
    assert not [w for w in workspaces(f, "--host", "far") if w["kind"] == "archive"]
    print("PASS: a job sent to an archived lane starts fresh and the archive stays, under its own name, until purged", flush=True)

    own = json.loads(cli(f, "clean", "--mine", "--session", "sess-b").stdout)
    assert [c["action"] for c in own["cleaned"] if c["name"] == "demo/l1"] == ["archived"], own
    assert any(r["name"] == f"job/{local['id']}" and "daemon" in r["reason"] for r in own["refused"]), own
    assert not here_lane.exists()
    assert "clean needs workspace names" in cli(f, "clean", code=2, json_out=False).stderr
    print("PASS: clean --older-than spares recent work; clean --mine takes only the caller's, on every host", flush=True)


def until(what, check, timeout=30):
    deadline = time.monotonic() + timeout
    while True:
        value = check()
        if value:
            return value
        assert time.monotonic() < deadline, f"never: {what}"
        time.sleep(.1)


def test_adopt(f, repo, remote_home):
    # A lane fleetq made, and a legacy lane root it did not: one git checkout, one plain directory.
    finished(f, lane_job(f, repo, "true", labels=["far", "pane=alpha"]))
    legacy = remote_home / "legacy"
    subprocess.run(["git", "clone", "-q", str(repo), str(legacy / "old-1")], check=True)
    (legacy / "old-1" / "wip.txt").write_text("work in progress\n")
    (legacy / "notes").mkdir()
    # Only a repo's own lane root is adopted without --force.
    refused = cli(f, "adopt", "legacy", "--repo", "demo", "--host", "far", code=2, json_out=False).stderr
    assert "legacy is not the lanes.root of repo demo (lanes/demo); --force adopts it anyway" in refused, refused
    # The lane root is the same place written relative to the home or in full.
    for written in ("lanes/demo", str(remote_home / "lanes/demo")):
        lane_root = json.loads(cli(f, "adopt", written, "--repo", "demo", "--host", "far").stdout)["done"][0]
        assert lane_root["adopted"] == [] and [k["name"] for k in lane_root["kept"]] == ["demo/l1"], lane_root
    would = json.loads(cli(f, "adopt", "legacy", "--repo", "demo", "--host", "far", "--force", "--dry-run").stdout)["done"][0]
    assert [a["name"] for a in would["adopted"]] == ["demo/old-1"] and would["dry_run"] is True, would
    assert "demo/old-1" not in {w["name"] for w in workspaces(f, "--host", "far")}
    adopted = json.loads(cli(f, "adopt", "legacy", "--repo", "demo", "--host", "far", "--force").stdout)["done"][0]
    assert [a["name"] for a in adopted["adopted"]] == ["demo/old-1"], adopted
    assert [s["reason"] for s in adopted["skipped"]] == ["not a git checkout"], adopted
    row = one(workspaces(f), "far", "demo/old-1")
    assert row["kind"] == "adopted" and row["owner"] == "unknown" and row["state"] == "live", row
    assert one(workspaces(f), "far", "demo/l1")["owner"] == "pane=alpha", "a lane fleetq tracks keeps its record"
    again = json.loads(cli(f, "adopt", "legacy", "--repo", "demo", "--host", "far", "--force").stdout)["done"][0]
    assert again["adopted"] == [] and again["kept"][0]["name"] == "demo/old-1", again
    assert "no repo named nope" in cli(f, "adopt", "legacy", "--repo", "nope", code=2, json_out=False).stderr
    print("PASS: adopt registers a legacy lane once, as adopted and unowned, and keeps what fleetq already tracks", flush=True)
    return legacy / "old-1"


def test_gc(f, repo, far_lane, remote_home, adopted=None):
    """GC on the far host. `adopted` is a legacy lane registered by `adopt`, if any."""
    finished(f, lane_job(f, repo, "echo kept > kept.txt; mkdir -p node_modules; echo x > node_modules/x",
                         labels=["far", "pane=alpha"]))
    lanes = {"demo/l1": far_lane}
    if adopted:
        lanes[f"demo/{adopted.name}"] = adopted
    # The default policy leaves fresh work alone; a dry run says so.
    dry = json.loads(cli(f, "gc", "--dry-run", "--host", "far").stdout)["gc"][0]
    assert dry["dry_run"] is True and dry["host"] == "far" and dry["evicted"] == [], dry
    assert all(path.exists() for path in lanes.values())

    # Free disk can never reach this high-water mark, so GC evicts everything idle for a second.
    # `.setup-ran` is what this repo's setup leaves in a lane: named as bulk below, so GC
    # may drop it. Until it is named, GC spares the lane rather than lose the file.
    bulk = ""

    def far_policy(extra="", top="disk_gc = true"):
        f.configure(extra=config(BIN, 'disk_high_water = "900000000GiB"\nmin_age = "1s"\nadopted_min_age = "1s"\n'
                                 + bulk + extra, top),
                    queues='["10s", "30s"]', cap="1GiB", runners=3)
        f.rpc("reload")
    # With the daemon's own GC off, a dry run shows the plan and nothing moves.
    far_policy(top="disk_gc = false")
    time.sleep(1.5)
    plan = json.loads(cli(f, "gc", "--dry-run", "--host", "far").stdout)["gc"][0]
    # GC will not archive a lane when that would drop an ignored file it does not know as bulk.
    spared = [s for s in plan["spared"] if s["name"] == "demo/l1"]
    assert spared and "its archive would leave out .setup-ran" in spared[0]["reason"], plan
    assert "demo/l1" not in {e["name"] for e in plan["evicted"]}, plan
    bulk = 'archive_bulk = [".setup-ran"]\n'
    far_policy(top="disk_gc = false")
    plan = json.loads(cli(f, "gc", "--dry-run", "--host", "far").stdout)["gc"][0]
    assert set(lanes) <= {e["name"] for e in plan["evicted"]} and plan["notice"] == "none", plan
    assert {e["action"] for e in plan["evicted"]} <= {"would archive", "would purge"}, plan
    time.sleep(1)
    assert all(path.exists() for path in lanes.values()), "disk_gc = false, yet GC ran"
    # A daemon on a state directory of its own (this one) does not run GC unless told to.
    far_policy(top="")
    time.sleep(1.5)
    assert all(path.exists() for path in lanes.values()), "GC ran by default on a non-standard state directory"
    far_policy()
    until("GC archives the idle lanes on its own",
          lambda: all(one(workspaces(f), "far", n)["state"] == "archived" for n in lanes))
    assert not any(path.exists() for path in lanes.values())
    listed = json.loads(cli(f, "archives", "--host", "far").stdout)["archives"]
    assert {a["workspace"] for a in listed} == set(lanes) and all(a["bytes"] > 0 for a in listed), listed
    assert [a["workspace"] for a in json.loads(cli(f, "archives", "--mine", "--pane", "alpha").stdout)["archives"]] == ["demo/l1"]
    table = cli(f, "archives", json_out=False).stdout
    assert table.startswith("HOST") and "demo/l1@" in table, table
    # Every archive is now over the budget and past its age. The lane's archive holds an
    # untracked file, so GC must leave it: only an operator purges work.
    far_policy('archive_budget = "1"\narchive_max_age = "1s"\n')
    time.sleep(2.5)
    still = json.loads(cli(f, "archives", "--host", "far").stdout)["archives"]
    assert {a["workspace"] for a in still} == set(lanes), still
    kept = json.loads(cli(f, "gc", "--dry-run", "--host", "far").stdout)["gc"][0]
    assert any(s["name"].startswith("demo/l1@") and "holds uncommitted work" in s["reason"] for s in kept["spared"]), kept
    far_policy()
    if adopted:
        assert (adopted.parent / "notes").exists(), "GC only touches what is registered"
        # Pinned, so GC leaves the restored copy alone.
        cli(f, "pin", f"demo/{adopted.name}", "--host", "far")
        cli(f, "restore", f"demo/{adopted.name}", "--host", "far", "--no-setup")
        assert (adopted / "wip.txt").read_text() == "work in progress\n"
    print("PASS: below the high-water mark GC archives idle lanes and archives lists them", flush=True)

    notice = remote_home / "fleetq/NEEDS-DISK"
    assert not notice.exists(), "no floor, no notice"
    far_policy('min_free_disk = "800000000GiB"\n')
    text = until("the notice below the floor", lambda: notice.exists() and notice.read_text())
    assert text.startswith("fleetq: far needs disk: "), text
    assert "## Top users" in text and "- host: far\n" in text and "floor (min_free_disk): 800000000.0 GiB" in text, text
    far_policy('min_free_disk = "1MiB"\n')
    until("the notice removed above the floor", lambda: not notice.exists())
    print("PASS: the NEEDS-DISK notice appears while free disk is below the floor and goes when it is back", flush=True)


if __name__ == "__main__":
    tmp = Path(tempfile.mkdtemp(prefix="jq-disk-", dir="/tmp")).resolve()
    (tmp / "bin").mkdir()
    ssh = tmp / "bin" / "ssh"
    ssh.write_text(FAKE_SSH.format(remote=tmp / "remote"))
    ssh.chmod(0o755)
    os.environ["PATH"] = f"{tmp / 'bin'}:{os.environ['PATH']}"
    # Lanes live under the home directory: give this machine's daemon a scratch one.
    (tmp / "home").mkdir()
    os.environ["HOME"] = str(tmp / "home")
    os.environ["FLEETQ_HOLD_WAIT"] = "300ms"
    repo = make_repo(tmp)
    fixture = Fixture()
    try:
        fixture.stop()
        fixture.configure(extra=config(BIN), queues='["10s", "30s"]', cap="1GiB", runners=3)
        fixture.start()
        far_lane = tmp / "remote/far-host/lanes/demo/l1"
        here_lane = tmp / "home/lanes/demo/l1"
        local = test_registry(fixture, repo, far_lane, here_lane)
        test_held_lane_requeues(fixture, repo)
        test_clean_and_restore(fixture, repo, far_lane, here_lane, tmp / "remote/far-host", local)
        legacy_lane = test_adopt(fixture, repo, tmp / "remote/far-host")
        test_gc(fixture, repo, far_lane, tmp / "remote/far-host", legacy_lane)
    except BaseException:
        print((fixture.root / "server.log").read_text(), file=sys.stderr)
        raise
    finally:
        fixture.close()
