#!/usr/bin/env python3
"""Intent-level checks end to end, against a real git repository with fake tools:
a tsc-style typecheck whose base commit already has one of its two errors, a test
runner that fails once and then passes (flaky), a passing lint, dedupe and joining,
a check sent to a remote host (ssh-shaped fake) through the bundle sync, and a setup
failure that is classified and never reused; and named lanes (persistent checkouts),
local and remote.
Run: python3 tests/checks.py [target/release/fleetq]"""
import json, os, subprocess, sys, tempfile, time, uuid
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parent))
from smoke import BIN, Fixture  # noqa: E402
from hosts import FAKE_SSH  # noqa: E402


def git(repo, *args):
    subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True)


def make_repo(root, flaky_counter):
    repo = root / "demo"
    repo.mkdir()
    git(repo, "init", "-q", "-b", "main")
    git(repo, "config", "user.email", "t@t")
    git(repo, "config", "user.name", "t")
    git(repo, "remote", "add", "origin", "https://example.com/acme/demo.git")
    (repo / "typecheck.sh").write_text("cat errors.txt; [ ! -s errors.txt ]\n")
    (repo / "errors.txt").write_text("src/a.ts(3,1): error TS1000: old problem\n")
    # Fails on its first run in this test, passes on later runs.
    (repo / "test.sh").write_text(f"""echo "src/x.test.ts:"
n=$(cat {flaky_counter} 2>/dev/null || echo 0); echo $((n+1)) > {flaky_counter}
sleep 1
if [ "$n" = 0 ]; then echo "error: flaky"; echo "(fail) suite > sometimes [1.00ms]"; exit 1; fi
echo "(pass) suite > sometimes [1.00ms]"
""")
    git(repo, "add", "-A")
    git(repo, "commit", "-qm", "base")
    git(repo, "checkout", "-q", "-b", "feature")
    (repo / "errors.txt").write_text(
        "src/a.ts(9,1): error TS1000: old problem\nsrc/b.ts(1,1): error TS2000: new problem\n")
    git(repo, "commit", "-qam", "change")
    return repo


def make_broken_repo(root):
    repo = root / "broken"
    repo.mkdir()
    git(repo, "init", "-q", "-b", "main")
    git(repo, "config", "user.email", "t@t")
    git(repo, "config", "user.name", "t")
    git(repo, "remote", "add", "origin", "https://example.com/acme/broken.git")
    (repo / "README").write_text("x\n")
    (repo / ".fake-version").write_text("1.0\n")
    git(repo, "add", "-A")
    git(repo, "commit", "-qm", "base")
    return repo


def config(remote_bin, lanes):
    return f"""
[[hosts]]
name = "here"
# Placement tests: CI runners are often loaded above their core count.
max_load = 1000
runners = 3
[[hosts]]
name = "far"
# Placement tests: CI runners are often loaded above their core count.
max_load = 1000
ssh = "far-host"
bin = "{remote_bin}"
runners = 2
setup_env_from = {{ DEMO_SECRET = "echo s3cret-value" }}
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
lanes = {{ root = "{lanes}", stash = [".eval-artifacts", "deep/run.db"] }}
setup_env = ["DEMO_SECRET"]
setup = ['if [ "$(printf %s "${{DEMO_SECRET:-}}" | wc -c | tr -d " ")" = 12 ]; then echo "setup has the host value" >&2; else echo "setup has no host value" >&2; fi']
[repos.checks.typecheck]
run = "sh typecheck.sh"
parser = "tsc"
[repos.checks.lint]
run = "test -f typecheck.sh"
[repos.checks.tests]
run = "sh test.sh {{files}}"
parser = "bun"

[[repos]]
name = "broken"
match = "example.com/acme/broken"
base = "main"
setup = ["fleetq-test-missing-tool install"]
toolchain = [{{ name = "fake", version_file = ".fake-version", command = "echo 2.0" }}]
[repos.checks.typecheck]
run = "true"
parser = "tsc"
"""


def check(f, repo, what, **kw):
    return f.rpc("check", repo_path=str(repo), what=what, **kw)


def result_when(f, job, pred, timeout=60):
    deadline = time.monotonic() + timeout
    while True:
        r = f.rpc("result", id=job["id"])
        if pred(r):
            return r
        assert time.monotonic() < deadline, r
        time.sleep(.2)


def test(f, repo):
    tc = check(f, repo, "typecheck")
    assert tc["kind"] == "check:typecheck" and tc["joined"] is False and tc["cached"] is False, tc
    assert "position" in tc or tc["state"] != "queued", tc
    r = result_when(f, tc, lambda r: r["kind"] == "result" and r["data"]["baseline"] and r["data"]["baseline"].get("state") == "done")
    d = r["data"]
    assert d["status"] == "failed" and d["failed_in"] == "check", r
    keys = {x["key"]: x["on_base"] for x in d["suites"][0]["failures"]}
    assert keys == {"TS1000 src/a.ts: old problem": "also_on_base", "TS2000 src/b.ts: new problem": "new"}, keys
    assert d["baseline"]["new"] == 1 and d["baseline"]["also_on_base"] == 1, d
    assert "1 new, 1 also fail on" in r["summary"], r["summary"]
    print("PASS: typecheck failures tagged new vs also_on_base from the merge-base run", flush=True)

    again = check(f, repo, "typecheck")
    assert again["id"] == tc["id"] and again["cached"] is True, again
    print("PASS: same repo tree and check returns the cached result", flush=True)

    rerun = check(f, repo, "typecheck", fresh=True)
    assert rerun["id"] != tc["id"] and rerun["cached"] is False, rerun
    result_when(f, rerun, lambda r: r["kind"] == "result")
    print("PASS: fresh runs again instead of returning the cached result", flush=True)

    first = check(f, repo, "tests:src/x.test.ts", baseline=False)
    joined = check(f, repo, "tests:src/x.test.ts", baseline=False)
    assert joined["id"] == first["id"] and joined["joined"] is True, joined
    print("PASS: an in-flight duplicate joins the running job", flush=True)

    r = result_when(f, first, lambda r: r["kind"] == "result" and r["data"]["status"] in ("passed_flaky", "passed"), timeout=90)
    assert r["data"]["status"] == "passed_flaky" and r["data"]["flaky"] == ["src/x.test.ts > suite > sometimes"], r
    print("PASS: a failing test that passes on re-run is reported flaky", flush=True)

    ran = check(f, repo, "run:test -f errors.txt && echo ran", baseline=False)
    r = result_when(f, ran, lambda r: r["kind"] == "result")
    assert r["data"]["status"] == "passed" and r["data"]["check"]["check"] == "run", r
    unset_var = check(f, repo, "run:echo ${FLEETQ_TEST_UNSET_VARIABLE}", baseline=False)
    r = result_when(f, unset_var, lambda r: r["kind"] == "result")
    assert r["data"]["status"] == "failed" and r["data"]["exit_code"] != 0, r
    bad = check(f, repo, "run:exit 3")
    r = result_when(f, bad, lambda r: r["kind"] == "result")
    assert r["data"]["status"] == "failed" and r["data"]["baseline"]["state"] == "not_comparable", r
    print("PASS: run:<cmd> intent; generic failures are not compared with a baseline", flush=True)

    lint = check(f, repo, "lint", baseline=False)
    r = result_when(f, lint, lambda r: r["kind"] == "result")
    assert r["data"]["status"] == "passed" and r["summary"].startswith("lint passed"), r
    print("PASS: a passing check shapes to one summary line", flush=True)

    # A new tree (the cache keys on content, not on where it ran), checked remotely; then
    # another change, which the bundle sync sends incrementally against the host's cache.
    for n in (1, 2):
        (repo / f"change-{n}.txt").write_text(str(n))
        git(repo, "add", "-A")
        git(repo, "commit", "-qm", f"change {n}")
        far = check(f, repo, "lint", labels=["far"], baseline=False)
        r = result_when(f, far, lambda r: r["kind"] == "result")
        assert r["data"]["status"] == "passed" and r["data"]["host"] == "far", r
    print("PASS: checks run on a remote host through incremental bundle sync", flush=True)
    print("PASS: checks, baseline, dedupe, join, flaky, shaped results, remote checks", flush=True)


def test_cache_reuse(f, repo, remote):
    # Two checks of one repository at different commits share the host's cache, and the
    # second sync sends only what the cache lacks: its bundle names the first commit as
    # a prerequisite instead of carrying the whole history.
    caches = remote / "far-host" / ".local/state/fleetq-remote/repos"
    (repo / "later.txt").write_text("later\n")
    git(repo, "add", "-A")
    git(repo, "commit", "-qm", "later")
    far = check(f, repo, "lint", labels=["far"], baseline=False)
    r = result_when(f, far, lambda r: r["kind"] == "result")
    assert r["data"]["status"] == "passed" and r["data"]["host"] == "far", r
    assert len(list(caches.iterdir())) == 1, sorted(p.name for p in caches.iterdir())
    bundles = sorted(remote.glob("bundle-*"))
    assert len(bundles) >= 2, bundles
    header = bundles[-1].read_bytes().split(b"\n\n")[0].splitlines()
    assert any(line.startswith(b"-") for line in header), header
    print("PASS: checks of one repository share the host's cache, and later syncs are incremental", flush=True)


def test_sync_timeout(f, repo, remote):
    # A sync that takes too long ends the attempt as a named setup failure instead of
    # leaving the job silent: here the host takes 30 s to take the bundle in, against a
    # 2 s limit. While it waits, status names the stage and the log says what it sends.
    old = f.config.read_text()
    f.config.write_text('sync_timeout = "2s"\n' + old)
    f.rpc("reload")
    (remote / "slow-upload").touch()
    try:
        (repo / "slow.txt").write_text("slow\n")
        git(repo, "add", "-A")
        git(repo, "commit", "-qm", "slow")
        far = check(f, repo, "lint", labels=["far"], baseline=False)
        seen = set()
        deadline = time.monotonic() + 60
        while (status := f.status(far))["state"] in ("queued", "starting", "running"):
            seen.add((status.get("stage") or {}).get("stage"))
            assert time.monotonic() < deadline, status
            time.sleep(.1)
        assert "upload" in seen, seen
        assert status["state"] == "timed_out", status
        message = status["outcome"]["message"]
        assert message.startswith("sync to far exceeded 2s (bundle "), message
        assert message.endswith(" MB)"), message
        log = f.logs(far, stream="stderr").decode()
        assert "== sync: " in log and "== check: " not in log, log
    finally:
        (remote / "slow-upload").unlink()
        f.config.write_text(old)
        f.rpc("reload")
    print("PASS: a sync past sync_timeout fails as a named setup failure, and its stage shows meanwhile", flush=True)


def lane_run(f, repo, lane, command, labels=()):
    job = check(f, repo, "run:" + command, lane=lane, labels=list(labels), baseline=False)
    return job, result_when(f, job, lambda r: r["kind"] == "result")


def test_lanes(f, repo, lanes):
    first, r = lane_run(f, repo, "l1", "mkdir -p node_modules .eval-artifacts deep && echo 1 > node_modules/keep"
                        " && echo out > .eval-artifacts/out && echo db > deep/run.db && touch junk && pwd")
    assert r["data"]["status"] == "passed", r
    assert str(lanes / "l1") in f.logs(r["data"]).decode(), f.logs(r["data"])
    again, r = lane_run(f, repo, "l1", "test -f node_modules/keep && test ! -e junk && test ! -e .eval-artifacts"
                        " && test ! -e deep/run.db && git rev-parse HEAD")
    assert again["id"] != first["id"] and again["cached"] is False, again
    assert r["data"]["status"] == "passed", f.logs(r["data"], "stderr")
    stashed = sorted((lanes.parent / "stash").glob("l1-*"))
    assert len(stashed) == 1 and (stashed[0] / ".eval-artifacts" / "out").read_text() == "out\n", stashed
    assert (stashed[0] / "deep" / "run.db").exists(), stashed
    print("PASS: a lane is a persistent checkout: kept paths stay, run stores are stashed, the rest is cleaned", flush=True)

    # One job per lane on a host: two submitted together run one after the other.
    order = lanes.parent / "order.log"
    a = check(f, repo, f"run:echo a-start >> {order}; sleep 2; echo a-end >> {order}", lane="l1", labels=["here"], baseline=False)
    b = check(f, repo, f"run:echo b-start >> {order}; sleep 1; echo b-end >> {order}", lane="l1", labels=["here"], baseline=False)
    for job in (a, b):
        assert result_when(f, job, lambda r: r["kind"] == "result")["data"]["status"] == "passed"
    lines = order.read_text().split()
    assert lines in (["a-start", "a-end", "b-start", "b-end"], ["b-start", "b-end", "a-start", "a-end"]), lines
    print("PASS: jobs in the same lane never overlap", flush=True)

    # A clone that predates fleetq (another tool's lane) is reused in place.
    subprocess.run(["git", "clone", "-q", "--no-checkout", str(repo), str(lanes / "legacy")], check=True)
    _, r = lane_run(f, repo, "legacy", "git rev-parse HEAD")
    assert r["data"]["status"] == "passed", f.logs(r["data"], "stderr")
    print("PASS: an existing clone becomes a lane without being recreated", flush=True)

    _, r = lane_run(f, repo, "far-lane", "pwd", labels=["far"])
    assert r["data"]["status"] == "passed" and r["data"]["host"] == "far", r
    assert str(lanes / "far-lane") in f.logs(r["data"]).decode(), f.logs(r["data"])
    try:
        check(f, repo, "run:true", lane="../escape")
        raise RuntimeError("a lane name with a path was accepted")
    except AssertionError as e:
        assert "lane name" in str(e), e
    print("PASS: lanes run on remote hosts; lane names cannot be paths", flush=True)


def test_setup_env(f, repo):
    probe = 'run:if [ -z "${DEMO_SECRET:-}${FLEETQ_ENV_FROM_DEMO_SECRET:-}" ]; then echo check-sees-nothing; fi'
    far = check(f, repo, probe, labels=["far"], baseline=False)
    r = result_when(f, far, lambda r: r["kind"] == "result")
    out, err = f.logs(r["data"]).decode(), f.logs(r["data"], "stderr").decode()
    assert r["data"]["status"] == "passed" and "setup has the host value" in err, err
    assert "check-sees-nothing" in out and "s3cret-value" not in out + err, (out, err)
    here = check(f, repo, probe, labels=["here"], baseline=False)
    r = result_when(f, here, lambda r: r["kind"] == "result")
    assert "setup has no host value" in f.logs(r["data"], "stderr").decode(), r
    print("PASS: setup_env reaches setup only, from the host that defines it, never logged", flush=True)


def test_setup_failure(f, broken):
    for labels in ([], ["far"]):
        first = check(f, broken, "typecheck", labels=labels, fresh=True)
        r = result_when(f, first, lambda r: r["kind"] == "result")
        d = r["data"]
        assert d["status"] == "setup_failed" and d["failed_in"] == "setup", r
        assert "setup failed" in r["summary"] and d["baseline"] is None, r
        err = f.logs(d, "stderr").decode()
        assert "== toolchain: fake is 2.0 here, but .fake-version pins 1.0" in err, err
        again = check(f, broken, "typecheck", labels=labels)
        assert again["id"] != first["id"] and again["cached"] is False, again
        result_when(f, again, lambda r: r["kind"] == "result")
    print("PASS: a failure before the check ran is setup_failed, local and remote, and never reused", flush=True)
    missing = check(f, broken.parent / "demo", "run:fleetq-test-missing-tool --version", baseline=False)
    r = result_when(f, missing, lambda r: r["kind"] == "result")
    assert r["data"]["status"] == "setup_failed" and r["data"]["exit_code"] == 127, r
    print("PASS: a missing command in the check itself (exit 127) is setup_failed", flush=True)


def test_unknown_repo(f, root):
    """A repository no [[repos]] entry matches is refused with the file to add it to."""
    other = root / "unlisted"
    other.mkdir()
    git(other, "init", "-q", "-b", "main")
    git(other, "remote", "add", "origin", "git@example.com:acme/unlisted.git")
    git(other, "-c", "user.email=t@t", "-c", "user.name=t", "commit", "-q", "--allow-empty", "-m", "x")
    out = subprocess.run([str(BIN), "--socket", str(f.sock), "check", "tests"], cwd=other,
                         capture_output=True, text=True)
    assert out.returncode != 0, out
    assert "no [[repos]] entry matches example.com/acme/unlisted (configured: demo" in out.stderr, out.stderr
    assert f"add it to {f.config}, then run `fleetq reload`" in out.stderr, out.stderr
    assert "match = '.*/acme/unlisted'" in out.stderr, out.stderr
    print("PASS: an unknown repository names the configuration file and a starter [[repos]] entry", flush=True)


if __name__ == "__main__":
    tmp = Path(tempfile.mkdtemp(prefix="jq-checks-", dir="/tmp")).resolve()
    (tmp / "bin").mkdir()
    ssh = tmp / "bin" / "ssh"
    # Keep each commit bundle the helper sends, to see what a sync carried; while
    # `slow-upload` exists, the host takes 30 s to take it in.
    keep_bundles = 'case "$*" in *\'fetch -q "$b"\'*) [ ! -e "{remote}/slow-upload" ] || sleep 30; tee "{remote}/bundle-$(date +%s)-$$" | /bin/sh -c "$*"; exit $? ;; esac\nexec /bin/sh -c "$*"'
    ssh.write_text(FAKE_SSH.replace('exec /bin/sh -c "$*"', keep_bundles).format(remote=tmp / "remote"))
    ssh.chmod(0o755)
    os.environ["PATH"] = f"{tmp / 'bin'}:{os.environ['PATH']}"
    repo = make_repo(tmp, tmp / f"flaky-{uuid.uuid4().hex}")
    broken = make_broken_repo(tmp)
    fixture = Fixture()
    try:
        fixture.stop()
        fixture.configure(extra=config(BIN, tmp / "lanes"), queues='["10s", "30s"]', cap="1GiB", runners=3)
        fixture.start()
        test(fixture, repo)
        test_cache_reuse(fixture, repo, tmp / "remote")
        test_setup_failure(fixture, broken)
        test_lanes(fixture, repo, tmp / "lanes")
        test_setup_env(fixture, repo)
        test_sync_timeout(fixture, repo, tmp / "remote")
        test_unknown_repo(fixture, tmp)
    except BaseException:
        print((fixture.root / "server.log").read_text(), file=sys.stderr)
        raise
    finally:
        fixture.close()
