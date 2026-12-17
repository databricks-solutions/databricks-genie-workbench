"""scripts/guards/contracts_changelog.py: the contracts CHANGELOG can't be truncated, lose an entry, or carry an
unnumbered heading past check.sh's first step (after the lead's numbering emptied it four times from
6d4e63d50 until e8700a614 restored it). Each case is a throwaway git repo; no network."""

import subprocess
import sys
from pathlib import Path

import pytest

GUARD = Path(__file__).resolve().parents[1] / "guards" / "contracts_changelog.py"
OPENAPI = 'openapi: 3.1.0\ninfo:\n  title: t\n  version: "1.2"   # 1.2 (lane x): a note\n'
QS = 'version: "1.1"   # 1.1: a note\nowner: x\n'
CHANGELOG = ("# Contracts changelog\n\nOne entry per version.\n\n"
             "## api/openapi.yaml v1 (2026-10-29)\nFirst.\n\n"
             "## package/question_set.yaml v1 (2026-10-29)\nFirst.\n\n"
             "## api/openapi.yaml v1.1 (2026-10-30)\nMore.\n\n"
             "## package/question_set.yaml v1.1 (2026-10-30)\nMore.\n\n"
             "## api/openapi.yaml v1.2 (2026-11-01, lane x)\nMore again.\n")


def _git(root: Path, *args: str) -> None:
    subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@example.invalid", "-C", str(root), *args],
                   check=True, capture_output=True)


def _write(root: Path, files: dict[str, str]) -> None:
    for name, text in files.items():
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(text)


@pytest.fixture
def repo(tmp_path):
    root = tmp_path / "repo"
    root.mkdir()
    _git(root, "init", "-q", "-b", "main")
    _write(root, {"contracts/api/openapi.yaml": OPENAPI,
                  "contracts/package/question_set.yaml": QS,
                  "contracts/CHANGELOG.md": CHANGELOG})
    _git(root, "add", "-A")
    _git(root, "commit", "-qm", "base")
    _git(root, "checkout", "-q", "-b", "lane")
    return root


def _run(root: Path, *args: str) -> subprocess.CompletedProcess:
    return subprocess.run([sys.executable, "-I", str(GUARD), "--root", str(root), *args], capture_output=True,
                          text=True, check=False, timeout=60)


def test_a_changelog_with_every_version_passes(repo):
    got = _run(repo)
    assert got.returncode == 0, got.stdout + got.stderr


def test_a_truncated_changelog_fails_on_the_count_and_the_versions(repo):
    _write(repo, {"contracts/CHANGELOG.md": ""})  # Opened for writing before the read
    got = _run(repo)
    assert got.returncode == 1
    assert "CHANGELOG has 0 entries, fewer than the 5 at main's merge base" in got.stdout
    assert "api/openapi.yaml v1.2: no entry" in got.stdout
    assert "package/question_set.yaml v1.1: no entry" in got.stdout


def test_a_version_with_no_entry_fails(repo):
    _write(repo, {"contracts/package/question_set.yaml": QS.replace('"1.1"', '"1.2"')})
    got = _run(repo)
    assert got.returncode == 1
    assert got.stdout.strip().splitlines() == ["package/question_set.yaml v1.2: no entry ## package/question_set.yaml v1.2 ("]


def test_an_entry_lost_below_the_base_fails_even_with_every_version_covered(repo):
    _write(repo, {"contracts/CHANGELOG.md": CHANGELOG.replace(
        "## package/question_set.yaml v1 (2026-10-29)\nFirst.\n\n", "")})
    got = _run(repo)
    assert got.returncode == 1
    assert "fewer than the 5 at main's merge base" in got.stdout


def test_an_unnumbered_heading_fails(repo):
    _write(repo, {"contracts/CHANGELOG.md": CHANGELOG + "\n## api/openapi.yaml vX.next (2026-12-06)\nPending.\n"})
    got = _run(repo)
    assert got.returncode == 1
    assert "unnumbered heading: ## api/openapi.yaml vX.next (2026-12-06)" in got.stdout


def test_the_working_tree_can_never_hold_fewer_entries_than_head(repo):
    """On the integration branch itself the merge base is the tip, so HEAD is the floor too: a numbering script that
    empties the file fails here before its commit."""
    _write(repo, {"contracts/CHANGELOG.md": CHANGELOG + "\n## api/openapi.yaml v1.3 (2026-11-02)\nX.\n",
                  "contracts/api/openapi.yaml": OPENAPI.replace('"1.2"', '"1.3"')})
    _git(repo, "add", "-A")
    _git(repo, "commit", "-qm", "1.3")
    _write(repo, {"contracts/CHANGELOG.md": (CHANGELOG + "\n## api/openapi.yaml v1.3 (2026-11-02)\nX.\n")
                  .replace("## api/openapi.yaml v1 (2026-10-29)\nFirst.\n\n", "")})
    got = _run(repo)
    assert got.returncode == 1 and "fewer than the 6 at HEAD" in got.stdout


def test_a_tree_with_no_contracts_fails(tmp_path):
    root = tmp_path / "no-contracts"
    root.mkdir()
    _git(root, "init", "-q", "-b", "main")
    got = _run(root)
    assert got.returncode == 1 and "contracts/ is missing" in got.stdout


def test_this_repository_passes():
    root = Path(__file__).resolve().parents[2]
    got = _run(root)
    assert got.returncode == 0, got.stdout
