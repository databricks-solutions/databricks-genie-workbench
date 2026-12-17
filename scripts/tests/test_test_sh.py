"""scripts/test.sh hands pytest --durations=30, so every run prints its 30 slowest tests. A fake uv on PATH records the
arguments test.sh would pass to pytest, and runs nothing."""

import os
import subprocess
from pathlib import Path

import pytest

TEST_SH = Path(__file__).resolve().parents[1] / "test.sh"
FAKE_UV = """#!/bin/sh
printf '%s\\n' "$@" > "$FAKE_UV_ARGS"
"""


@pytest.fixture
def uv_args(tmp_path):
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    uv = bin_dir / "uv"
    uv.write_text(FAKE_UV)
    uv.chmod(0o755)
    return bin_dir, tmp_path / "args.txt"


def _run(uv_args, *argv: str, **env_overrides: str) -> subprocess.CompletedProcess:
    bin_dir, out = uv_args
    env = {**os.environ, "PATH": f"{bin_dir}{os.pathsep}{os.environ['PATH']}", "FAKE_UV_ARGS": str(out)}
    for name in ("G1E_JOB_ID", "G1E_TEST_WORKERS", "G1E_TEST_SERIAL"):
        env.pop(name, None)
    env.update(env_overrides)
    return subprocess.run(["bash", str(TEST_SH), *argv], env=env, capture_output=True, text=True)


def _pytest_args(uv_args, *argv: str, **env_overrides: str) -> list[str]:
    result = _run(uv_args, *argv, **env_overrides)
    assert result.returncode == 0, result.stderr
    return uv_args[1].read_text().splitlines()


def test_the_default_run_prints_the_30_slowest(uv_args):
    args = _pytest_args(uv_args, "-q")
    assert "--durations=30" in args
    assert args.index("--durations=30") < args.index("-q")


def test_a_run_of_named_paths_prints_the_30_slowest_too(uv_args):
    args = _pytest_args(uv_args, "scripts/tests/test_check_ledger.py", "-q")
    assert "--durations=30" in args
    assert "scripts/tests/test_check_ledger.py" in args


def test_the_rest_of_the_invocation_is_unchanged(uv_args):
    args = _pytest_args(uv_args, "-q")
    assert args[:7] == ["run", "--frozen", "--extra", "dev", "python", "-m", "pytest"]
    assert args[-1] == "-q"
    assert "backend/tests" in args and "scripts/tests" in args


def test_the_default_run_includes_the_mvp_journeys(uv_args):
    """Tests/journeys is a default suite; a run of named paths runs only those."""
    assert "tests/journeys" in _pytest_args(uv_args, "-q")
    assert "tests/journeys" not in _pytest_args(uv_args, "scripts/tests/test_check_ledger.py")


def test_the_default_worker_count_is_six_with_loadfile_distribution(uv_args):
    args = _pytest_args(uv_args, "-q")
    assert args[args.index("-n") + 1] == "6"
    assert args[args.index("--dist") + 1] == "loadfile"


def test_g1e_test_workers_sets_the_xdist_worker_count(uv_args):
    args = _pytest_args(uv_args, "-q", G1E_TEST_WORKERS="2")
    assert args[args.index("-n") + 1] == "2"
    assert args[args.index("--dist") + 1] == "loadfile"


def test_g1e_test_serial_wins_over_g1e_test_workers(uv_args):
    args = _pytest_args(uv_args, "-q", G1E_TEST_WORKERS="2", G1E_TEST_SERIAL="1")
    assert "-n" not in args
    assert "--dist" not in args


@pytest.mark.parametrize("bad", ["0", "-1", "two", "2.5"])
def test_g1e_test_workers_must_be_a_positive_integer(uv_args, bad):
    result = _run(uv_args, "-q", G1E_TEST_WORKERS=bad)
    assert result.returncode != 0
    assert "G1E_TEST_WORKERS" in result.stderr
    assert not uv_args[1].exists()
