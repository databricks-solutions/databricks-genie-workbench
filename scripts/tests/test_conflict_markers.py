"""scripts/guards/conflict_markers.py: a committed merge-conflict marker never passes check.sh's first step (lane B28g,
after api/openapi.yaml held one at feature 3fc5a4015). Each case plants markers in a throwaway git repo. The markers are
built here from parts, so this file holds none itself."""

import subprocess
import sys
from pathlib import Path

import pytest

GUARD = Path(__file__).resolve().parents[1] / "guards" / "conflict_markers.py"
OURS, MID, THEIRS = "<" * 7 + " HEAD", "=" * 7, ">" * 7 + " lane-x"
CONFLICT = f"a: 1\n{OURS}\nb: 2\n{MID}\nb: 3\n{THEIRS}\n"


@pytest.fixture
def repo(tmp_path):
    root = tmp_path / "repo"
    root.mkdir()
    subprocess.run(["git", "init", "-q", str(root)], check=True)
    return root


def _track(root: Path, files: dict[str, str]) -> None:
    for name, text in files.items():
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)
    subprocess.run(["git", "-C", str(root), "add", "-A"], check=True)


def _run(root: Path) -> subprocess.CompletedProcess:
    return subprocess.run([sys.executable, "-I", str(GUARD), "--root", str(root)], capture_output=True, text=True,
                          check=False, timeout=60)


def test_a_clean_tree_passes(repo):
    _track(repo, {"a.yaml": "a: 1\n", "b.py": "x = '=' * 7\n"})
    got = _run(repo)
    assert got.returncode == 0, got.stdout + got.stderr


@pytest.mark.parametrize("name", ["contracts/api/openapi.yaml", "backend/x.py", "frontend/src/x.ts"])
def test_a_planted_conflict_fails_naming_each_marker_line(repo, name):
    _track(repo, {name: CONFLICT})
    got = _run(repo)
    assert got.returncode == 1
    assert [line for line in got.stdout.splitlines() if line.startswith(name)] == [
        f"{name}:2: {OURS}", f"{name}:4: {MID}", f"{name}:6: {THEIRS}"]


def test_one_stray_marker_fails_too(repo):
    _track(repo, {"x.yaml": f"a: 1\n{THEIRS}\n"})
    assert _run(repo).returncode == 1


def test_an_untracked_file_is_never_read(repo):
    _track(repo, {"a.yaml": "a: 1\n"})
    (repo / "scratch.yaml").write_text(CONFLICT)
    assert _run(repo).returncode == 0


def test_markdown_may_quote_markers_in_a_fence_and_underline_with_equals(repo):
    quoted = f"Title\n{MID}\n\n```\n{OURS}\nb\n{MID}\nc\n{THEIRS}\n```\n"
    _track(repo, {"docs/how.md": quoted})
    assert _run(repo).returncode == 0, _run(repo).stdout


def test_markdown_outside_a_fence_still_fails_on_the_angle_markers(repo):
    _track(repo, {"docs/how.md": f"Some text\n{OURS}\nours\n{MID}\ntheirs\n{THEIRS}\n"})
    got = _run(repo)
    assert got.returncode == 1
    assert "docs/how.md:2:" in got.stdout and "docs/how.md:6:" in got.stdout


def test_a_binary_file_is_passed_over(repo):
    path = repo / "logo.png"
    path.write_bytes(b"\x89PNG\r\n\x00" + OURS.encode() + b"\n")
    subprocess.run(["git", "-C", str(repo), "add", "-A"], check=True)
    assert _run(repo).returncode == 0


def test_this_repository_has_no_conflict_marker():
    root = Path(__file__).resolve().parents[2]
    got = _run(root)
    assert got.returncode == 0, got.stdout
