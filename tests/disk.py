#!/usr/bin/env python3
"""Disk as a managed resource, end to end through the CLI, on the local host and on a
remote one (ssh-shaped fake): lanes, caches and job directories appear in `workspaces`
with their owner and a size measured in the background; `pin` marks a workspace.
Run: python3 tests/disk.py [target/release/fleetq]"""
import json, os, subprocess, sys, tempfile, time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from smoke import BIN, Fixture  # noqa: E402
from hosts import FAKE_SSH  # noqa: E402
from checks import check, git, result_when  # noqa: E402

BULK = 3_000_000


def config(remote_bin):
    return f"""disk_scan_interval = "200ms"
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
    repo = make_repo(tmp)
    fixture = Fixture()
    try:
        fixture.stop()
        fixture.configure(extra=config(BIN), queues='["10s", "30s"]', cap="1GiB", runners=3)
        fixture.start()
        far_lane = tmp / "remote/far-host/lanes/demo/l1"
        here_lane = tmp / "home/lanes/demo/l1"
        test_registry(fixture, repo, far_lane, here_lane)
    except BaseException:
        print((fixture.root / "server.log").read_text(), file=sys.stderr)
        raise
    finally:
        fixture.close()
