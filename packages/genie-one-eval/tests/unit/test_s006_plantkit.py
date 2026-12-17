"""plantkit's own check (qa's request 2026-11-04, plantkit stale bytecode): every run of a planted-fault
runner compiles what is on disk.

The failure it guards: plantkit restores a planted file in place, and Python reuses a ``.pyc`` whose
recorded source mtime (whole seconds) and size match. A same-size plant restored within its second
leaves the plant's bytecode, so a later control or plant runs the wrong code. The test forces that
case exactly (same size, the same mtime set on the restored file), so it never depends on timing:
first on a plain run, which must go stale (the case is real), then through ``plantkit._pytest``,
which must not. Synthetic files in a temporary directory only.
"""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

from . import plantkit

ORIGINAL = "VALUE = 1\n"
PLANTED = "VALUE = 2\n"  # the same size as ORIGINAL
TEST = "from mod import VALUE\n\n\ndef test_value():\n    assert VALUE == 1\n"


def _package(root: Path) -> Path:
    pkg = root / "pkg"
    (pkg / "src").mkdir(parents=True)
    (pkg / "tests").mkdir()
    (pkg / "src" / "mod.py").write_text(ORIGINAL)
    (pkg / "tests" / "test_mod.py").write_text(TEST)
    return pkg


def _plain(pkg: Path) -> int:
    """A pytest run as one would make it by hand: bytecode written, the copy on the path."""
    env = {k: v for k, v in os.environ.items() if k not in ("PYTHONDONTWRITEBYTECODE", "PYTHONPYCACHEPREFIX")}
    env["PYTHONPATH"] = os.pathsep.join([str(pkg / "src"), str(pkg)])
    cmd = [sys.executable, "-m", "pytest", "-q", "-p", "no:cacheprovider", "tests/test_mod.py"]
    return subprocess.run(cmd, cwd=pkg, env=env, capture_output=True, text=True, timeout=120, check=False).returncode


def _plantkit(pkg: Path) -> int:
    return plantkit._pytest(pkg, "tests/test_mod.py")[0]


def _plant_and_restore(pkg: Path, run) -> tuple[int, int, int]:
    """(control before, planted, control after), with the restored file the planted one's size and
    mtime: the case a restore within the same second makes."""
    mod = pkg / "src" / "mod.py"
    before = run(pkg)
    mtime = mod.stat().st_mtime + 5  # a later second than the original's bytecode records
    mod.write_text(PLANTED)
    os.utime(mod, (mtime, mtime))
    planted = run(pkg)
    mod.write_text(ORIGINAL)
    os.utime(mod, (mtime, mtime))
    return before, planted, run(pkg)


def test_s006_plantkit_a_same_size_restore_in_the_same_second_goes_stale_without_it(tmp_path, monkeypatch):
    """The case is real: by hand, the restored control runs the plant's bytecode and fails."""
    monkeypatch.delenv("PYTHONDONTWRITEBYTECODE", raising=False)
    assert _plant_and_restore(_package(tmp_path), _plain) == (0, 1, 1)


def test_s006_plantkit_runs_compile_what_is_on_disk(tmp_path, monkeypatch):
    """Through plantkit, the same sequence gives pass, fail, pass, and leaves no bytecode in the copy.
    The variable is removed from this process first, so only plantkit's own setting counts."""
    monkeypatch.delenv("PYTHONDONTWRITEBYTECODE", raising=False)
    monkeypatch.delenv("PYTHONPYCACHEPREFIX", raising=False)
    pkg = _package(tmp_path)
    assert _plant_and_restore(pkg, _plantkit) == (0, 1, 0)
    assert list(pkg.rglob("*.pyc")) == []


def test_s006_plantkit_copy_includes_the_seeded_twin_collection_inputs(tmp_path):
    """A -k selector collects the twin tests even when it selects a different judge."""
    pkg = plantkit._copy(tmp_path)
    for script in ("plant.py", "check.py"):
        relative = Path("tests/e2e/g1e/seeded") / script
        copied = pkg.parents[1] / relative
        assert copied.is_file() and not copied.is_symlink(), script
        assert copied.read_bytes() == (plantkit.ROOT / relative).read_bytes()


def test_s006_plantkit_uses_the_pytest_summary_not_a_trailing_log_message(tmp_path, monkeypatch):
    failure = "E   assert 2 == 1\n1 failed in 0.01s\n"

    def verdict(stdout, stderr):
        reply = subprocess.CompletedProcess([], 1, stdout=stdout, stderr=stderr)
        monkeypatch.setattr(plantkit.subprocess, "run", lambda *args, **kwargs: reply)
        code, first, summary, _ = plantkit._pytest(tmp_path, "tests/test_mod.py")
        return plantkit._verdict(code, first, summary, plantkit.ASSERTION)

    assert verdict(failure, "INFO: MLflow diagnostic\n") == "caught"
    assert verdict("E   KeyError: 'value'\n1 failed in 0.01s\n", failure) == "WRONG FAILURE"
    assert verdict("E   assert 2 == 1\n1 failed, 1 error in 0.01s\n", failure) == "WRONG FAILURE"
    assert verdict("", failure) == "WRONG FAILURE"
