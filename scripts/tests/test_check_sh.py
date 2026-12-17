"""scripts/check.sh's order, lock and advisory ledger, run in a throwaway git repo. uv, npm and npx are fakes on PATH
that log what they were asked to run, and test.sh is a fake too, so no real suite runs. Step 0's two guards run for
real against the throwaway repo."""

import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

SCRIPTS = Path(__file__).resolve().parents[1]
FAKE_UV = """#!/bin/sh
while [ "$1" != python ]; do shift; done
shift
exec python3 "$@"
"""
FAKE_NPM = """#!/bin/sh
echo "npm $*" >> "$LOG"
[ "$1" = test ] && [ -n "$FAKE_NPM_FAIL" ] && exit 1
exit 0
"""
FAKE_NPX = """#!/bin/sh
echo "npx $*" >> "$LOG"
exit 0
"""
FAKE_TEST_SH = """#!/usr/bin/env bash
echo "test.sh $*" >> "$LOG"
exit 0
"""
# With frontend/node_modules, every step after step 0, in order. The journeys' screens half (step 6) runs after the
# python suites (step 1), whose tests/journeys records the route replies it renders (tests/journeys/.out).
ALL_STEPS = ["npm test", "npx vitest run --config ../tests/frontend/vitest.config.ts",
             "npm run lint", "npm run build", "test.sh -q", "npx vitest run --config ../tests/journeys/vitest.config.ts"]
SKIPPED = "== check: SKIPPED frontend steps 2-6: no frontend/node_modules here (cd frontend && npm ci)"


def _exe(path: Path, text: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text)
    path.chmod(0o755)


@pytest.fixture
def repo(tmp_path):
    root = tmp_path / "repo"
    root.mkdir()
    subprocess.run(["git", "init", "-q", str(root)], check=True)
    (root / "scripts").mkdir()
    for name in ["check.sh", "check_lock.sh", "check_ledger.py"]:
        shutil.copy(SCRIPTS / name, root / "scripts" / name)
    (root / "scripts" / "guards").mkdir()  # step 0's guards run for real
    shutil.copy(SCRIPTS / "guards" / "conflict_markers.py", root / "scripts" / "guards" / "conflict_markers.py")
    shutil.copy(SCRIPTS / "guards" / "contracts_changelog.py", root / "scripts" / "guards" / "contracts_changelog.py")
    _exe(root / "scripts" / "test.sh", FAKE_TEST_SH)
    (root / "contracts").mkdir()
    (root / "contracts" / "CHANGELOG.md").write_text("# Contracts changelog\n")
    (root / "frontend").mkdir()
    (root / "frontend" / "package.json").write_text("{}\n")
    bin_dir = tmp_path / "bin"
    _exe(bin_dir / "uv", FAKE_UV)
    _exe(bin_dir / "npm", FAKE_NPM)
    _exe(bin_dir / "npx", FAKE_NPX)
    git = ["git", "-c", "user.name=test", "-c", "user.email=test@example.invalid", "-C", str(root)]
    subprocess.run([*git, "add", "-A"], check=True)
    subprocess.run([*git, "commit", "-qm", "base"], check=True)
    return root


def _run(root: Path, *args: str, extra: dict | None = None, log: Path) -> subprocess.CompletedProcess:
    env = {**os.environ, "PATH": f"{root.parent / 'bin'}{os.pathsep}{os.environ['PATH']}", "LOG": str(log)}
    env.pop("G1E_JOB_ID", None)
    env.update(extra or {})
    return subprocess.run(["bash", "scripts/check.sh", *args], cwd=root, env=env, capture_output=True, text=True,
                          timeout=120, check=False)


def _steps(log: Path) -> list[str]:
    return log.read_text().splitlines() if log.exists() else []


def _ledger(root: Path) -> Path:
    common = subprocess.run(["git", "-C", str(root), "rev-parse", "--git-common-dir"], capture_output=True,
                            text=True, check=True).stdout.strip()
    return (Path(common) if Path(common).is_absolute() else root / common) / "g1e-check-ledger.tsv"


def _head(root: Path) -> str:
    return subprocess.run(["git", "-C", str(root), "rev-parse", "HEAD"], capture_output=True, text=True,
                          check=True).stdout.strip()


def _input_hash(root: Path) -> str:
    return subprocess.run([sys.executable, "-I", "scripts/check_ledger.py", "hash"], cwd=root,
                          capture_output=True, text=True, check=True).stdout.strip()


def test_without_node_modules_step_0_and_test_run_and_the_skip_is_said_last(repo, tmp_path):
    log = tmp_path / "log"
    got = _run(repo, log=log)
    assert got.returncode == 0, got.stderr
    assert _steps(log) == ["test.sh -q"]
    assert got.stdout.strip().splitlines()[-1] == SKIPPED
    assert not _ledger(repo).exists()
    assert not (repo / ".git" / "g1e-check.lock").exists()


def test_with_node_modules_the_steps_run_in_order_and_a_green_run_is_recorded(repo, tmp_path):
    (repo / "frontend" / "node_modules").mkdir()
    log = tmp_path / "log"
    before = _input_hash(repo)
    got = _run(repo, log=log)
    assert got.returncode == 0, got.stdout + got.stderr
    assert _steps(log) == ALL_STEPS
    assert got.stdout.strip().splitlines()[-1] == "== check: all steps passed"
    assert _ledger(repo).read_text().split("\t")[:2] == [before, _head(repo)]
    assert not (repo / ".git" / "g1e-check.lock").exists()


REUSED = "== check: steps 1-6 green at {sha} for input hash {h}; reused"


def _commit(root: Path, path: str, text: str, msg: str) -> None:
    target = root / path
    target.parent.mkdir(parents=True, exist_ok=True)
    target.write_text(text)
    git = ["git", "-c", "user.name=test", "-c", "user.email=test@example.invalid", "-C", str(root)]
    subprocess.run([*git, "add", "-A"], check=True)
    subprocess.run([*git, "commit", "-qm", msg], check=True)


def test_a_docs_only_change_reuses_the_green_run_and_only_step_0_runs(repo, tmp_path):
    (repo / "frontend" / "node_modules").mkdir()
    _run(repo, log=tmp_path / "log1")
    green = _head(repo)
    _commit(repo, "docs/run-note.md", "a note\n", "Docs only")
    log = tmp_path / "log2"
    got = _run(repo, log=log)
    assert got.returncode == 0, got.stdout + got.stderr
    assert _steps(log) == []
    lines = got.stdout.strip().splitlines()
    assert REUSED.format(sha=green, h=_input_hash(repo)) in lines
    assert lines[-1] == "== check: all steps passed"
    assert len(_ledger(repo).read_text().splitlines()) == 1


def test_a_code_change_runs_every_step_and_records_again(repo, tmp_path):
    (repo / "frontend" / "node_modules").mkdir()
    _run(repo, log=tmp_path / "log1")
    _commit(repo, "frontend/package.json", '{"name": "changed"}\n', "Code change")
    log = tmp_path / "log2"
    got = _run(repo, log=log)
    assert got.returncode == 0, got.stdout + got.stderr
    assert _steps(log) == ALL_STEPS
    assert "reused" not in got.stdout
    assert len(_ledger(repo).read_text().splitlines()) == 2


def test_full_runs_every_step_despite_a_ledger_hit(repo, tmp_path):
    (repo / "frontend" / "node_modules").mkdir()
    _run(repo, log=tmp_path / "log1")
    log = tmp_path / "log2"
    got = _run(repo, "--full", log=log)
    assert got.returncode == 0, got.stdout + got.stderr
    assert _steps(log) == ALL_STEPS
    assert "reused" not in got.stdout
    assert got.stdout.strip().splitlines()[-1] == "== check: all steps passed"


def test_a_run_without_node_modules_never_reuses_even_with_a_hit(repo, tmp_path):
    (repo / "frontend" / "node_modules").mkdir()
    _run(repo, log=tmp_path / "log1")
    (repo / "frontend" / "node_modules").rmdir()
    log = tmp_path / "log2"
    got = _run(repo, log=log)
    assert got.returncode == 0, got.stdout + got.stderr
    assert _steps(log) == ["test.sh -q"]
    assert "reused" not in got.stdout
    assert got.stdout.strip().splitlines()[-1] == SKIPPED


def test_a_failing_guard_fails_even_when_a_reuse_is_available(repo, tmp_path):
    """The marker is built from parts, so this file holds none. A docs file isn't a ledger input, so the reuse is
    available; step 0 still runs and fails."""
    (repo / "frontend" / "node_modules").mkdir()
    _run(repo, log=tmp_path / "log1")
    _commit(repo, "docs/run-note.md", f"a\n{'<' * 7} HEAD\nb\n{'=' * 7}\nc\n{'>' * 7} lane-x\n", "A bad merge in docs")
    log = tmp_path / "log2"
    got = _run(repo, log=log)
    assert got.returncode != 0
    assert _steps(log) == []
    assert "reused" not in got.stdout
    assert "all steps passed" not in got.stdout


def test_a_committed_conflict_marker_fails_step_0_before_any_other_step(repo, tmp_path):
    """The marker is built from parts, so this file holds none."""
    (repo / "frontend" / "node_modules").mkdir()
    _commit(repo, "contract.yaml", f"a: 1\n{'<' * 7} HEAD\nb: 2\n{'=' * 7}\nb: 3\n{'>' * 7} lane-x\n", "A bad merge")
    log = tmp_path / "log"
    got = _run(repo, log=log)
    assert got.returncode != 0
    assert _steps(log) == []  # nothing after step 0 ran
    assert "contract.yaml:2:" in got.stdout
    assert "all steps passed" not in got.stdout


def test_an_emptied_contracts_changelog_fails_step_0_before_any_other_step(repo, tmp_path):
    """A script that opens the CHANGELOG for writing before reading it empties it; step 0 catches that."""
    (repo / "frontend" / "node_modules").mkdir()
    _commit(repo, "contracts/package/x.yaml", 'version: "1.1"\n', "a contract")
    _commit(repo, "contracts/CHANGELOG.md", "# Contracts changelog\n\n## package/x.yaml v1.1 (2026-12-06)\nX.\n",
            "its entry")
    (repo / "contracts" / "CHANGELOG.md").write_text("")
    log = tmp_path / "log"
    got = _run(repo, log=log)
    assert got.returncode != 0
    assert _steps(log) == []
    assert "package/x.yaml v1.1: no entry" in got.stdout


def test_a_failing_guard_stops_everything_after_it_and_records_nothing(repo, tmp_path):
    (repo / "frontend" / "node_modules").mkdir()
    shutil.rmtree(repo / "contracts")
    log = tmp_path / "log"
    got = _run(repo, log=log)
    assert got.returncode != 0
    assert "contracts/ is missing" in got.stdout
    assert _steps(log) == []
    assert not _ledger(repo).exists()
    assert not (repo / ".git" / "g1e-check.lock").exists()


def test_a_failing_frontend_step_stops_before_the_python_suites(repo, tmp_path):
    (repo / "frontend" / "node_modules").mkdir()
    log = tmp_path / "log"
    got = _run(repo, extra={"FAKE_NPM_FAIL": "1"}, log=log)
    assert got.returncode != 0
    assert _steps(log) == ["npm test"]
    assert not _ledger(repo).exists()


def test_a_live_run_holding_the_lock_refuses_this_one_before_any_step(repo, tmp_path):
    import subprocess as sp

    holder = sp.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
    try:
        lock = repo / ".git" / "g1e-check.lock"
        lock.mkdir()
        (lock / "pid").write_text(f"{holder.pid}\n")
        log = tmp_path / "log"
        got = _run(repo, log=log)
        assert got.returncode == 2
        assert f"check: another check.sh is running (pid {holder.pid}); not starting" in got.stdout
        assert _steps(log) == []
        assert (lock / "pid").read_text().strip() == str(holder.pid)
    finally:
        holder.kill()
        holder.wait()


def test_full_is_accepted_and_an_unknown_flag_is_refused(repo, tmp_path):
    assert _run(repo, "--full", log=tmp_path / "log").returncode == 0
    got = _run(repo, "--bogus", log=tmp_path / "log2")
    assert got.returncode == 2 and "usage" in got.stderr
