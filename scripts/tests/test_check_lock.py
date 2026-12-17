"""scripts/check_lock.sh: the mkdir lock scripts/check.sh takes, tested through bash. A live holder refuses the run, a dead
holder's lock is stale and taken over, and only the holder releases it."""

import subprocess
import sys
from pathlib import Path

import pytest

LOCK_SH = Path(__file__).resolve().parents[1] / "check_lock.sh"


def _bash(body: str, lock: Path) -> subprocess.CompletedProcess:
    script = f'source "$1"; {body}'
    return subprocess.run(["bash", "-c", script, "bash", str(LOCK_SH), str(lock)],
                          capture_output=True, text=True, timeout=30, check=False)


def _live_pid():
    proc = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
    return proc


def _dead_pid() -> int:
    proc = subprocess.Popen([sys.executable, "-c", "pass"])
    proc.wait()
    return proc.pid


@pytest.fixture
def lock(tmp_path):
    return tmp_path / "g1e-check.lock"


def test_a_free_lock_is_taken_with_this_runs_pid(lock):
    got = _bash('check_lock_acquire "$2"; echo "rc=$?"; echo "pid=$$"; cat "$2/pid"', lock)
    rc_line, pid_line, held_line = got.stdout.split("\n")[:3]
    assert rc_line == "rc=0"
    assert pid_line.split("=", 1)[1] == held_line


def test_a_live_holder_refuses_and_keeps_the_lock(lock):
    holder = _live_pid()
    try:
        lock.mkdir()
        (lock / "pid").write_text(f"{holder.pid}\n")
        got = _bash('check_lock_acquire "$2"; echo "rc=$?"', lock)
        assert got.stdout.splitlines() == [
            f"check: another check.sh is running (pid {holder.pid}); not starting", "rc=2"]
        assert (lock / "pid").read_text().strip() == str(holder.pid)
    finally:
        holder.kill()
        holder.wait()


def test_a_stale_lock_with_a_dead_pid_is_taken_over(lock):
    dead = _dead_pid()
    lock.mkdir()
    (lock / "pid").write_text(f"{dead}\n")
    got = _bash('check_lock_acquire "$2"; echo "rc=$?"; echo "pid=$$"; cat "$2/pid"', lock)
    rc_line, pid_line, held_line = got.stdout.split("\n")[:3]
    assert rc_line == "rc=0" and pid_line.split("=", 1)[1] == held_line != str(dead)


def test_a_lock_with_no_pid_after_a_second_is_stale(lock):
    lock.mkdir()
    got = _bash('check_lock_acquire "$2"; echo "rc=$?"', lock)
    assert got.stdout.strip() == "rc=0"


def test_only_the_holder_releases_the_lock(lock):
    lock.mkdir()
    (lock / "pid").write_text("999999999\n")
    _bash('check_lock_release "$2"', lock)
    assert lock.exists()
    got = _bash('check_lock_acquire "$2"; check_lock_release "$2"; test -e "$2" && echo kept || echo gone', lock)
    assert got.stdout.strip().splitlines()[-1] == "gone"
