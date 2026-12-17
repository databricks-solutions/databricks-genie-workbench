"""scripts/check_ledger.py: the input hash of the tracked files check.sh's steps read, and the ledger of green runs.

Each test builds a throwaway git repo, copies the module into it, and runs the module's functions or its CLI there, so
no test touches this checkout's ledger (which lives in the git common dir)."""

import importlib.util
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

SRC = Path(__file__).resolve().parents[1] / "check_ledger.py"
_spec = importlib.util.spec_from_file_location("check_ledger", SRC)
cl = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(cl)

HASH = "a" * 64
SHA = "b" * 40


def git(root: Path, *args: str) -> str:
    return subprocess.run(["git", "-c", "user.name=test", "-c", "user.email=test@example.invalid", *args],
                          cwd=root, check=True, capture_output=True, text=True).stdout.strip()


def write(root: Path, rel: str, text: str = "x\n") -> None:
    p = root / rel
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(text)


@pytest.fixture
def repo(tmp_path):
    root = tmp_path / "repo"
    root.mkdir()
    git(root, "init", "-q")
    for rel in ["backend/app.py", "packages/pkg/mod.py", "frontend/src/a.ts", "frontend/package.json",
                "tests/t.py", "scripts/run.sh", "conftest.py", "pyproject.toml", "uv.lock",
                "package.json", "package-lock.json", "frontend/package-lock.json",
                "contracts/c.yaml", "docs/guide.md", "frontend/dist/bundle.js"]:
        write(root, rel)
    git(root, "add", "-A")
    git(root, "commit", "-qm", "base")
    shutil.copy(SRC, root / "scripts" / "check_ledger.py")
    return root


def edit_and_commit(root: Path, rel: str, text: str, message: str = "change") -> None:
    write(root, rel, text)
    git(root, "add", "--", rel)
    git(root, "commit", "-qm", message)


def test_hash_counts_an_uncommitted_edit_under_a_root(repo):
    before = cl.hash_inputs(repo)
    write(repo, "backend/app.py", "edited\n")
    assert cl.hash_inputs(repo) != before


@pytest.mark.parametrize("rel", [
    "backend/notes.txt", "packages/pkg/data.json", "frontend/src/style.css", "tests/fixture.yaml",
    "scripts/helper.md", "conftest.py", "pyproject.toml", "uv.lock", "package-lock.json", "frontend/package.json",
    "frontend/package-lock.json", "contracts/c.yaml",
])
def test_hash_counts_every_listed_input_whatever_its_extension(repo, rel):
    # git ls-files lists tracked files only, so the input is committed first, then edited
    edit_and_commit(repo, rel, "original\n", "track it")
    before = cl.hash_inputs(repo)
    write(repo, rel, "changed\n")
    assert cl.hash_inputs(repo) != before


@pytest.mark.parametrize("rel", [
    "docs/guide.md", "docs/new-page.md", "README.md", "notebooks/notes.md",
])
def test_hash_ignores_docs_and_other_files(repo, rel):
    edit_and_commit(repo, rel, "original\n", "track it")
    before = cl.hash_inputs(repo)
    write(repo, rel, "changed\n")
    assert cl.hash_inputs(repo) == before


def test_hash_leaves_out_frontend_dist(repo):
    before = cl.hash_inputs(repo)
    write(repo, "frontend/dist/bundle.js", "built again\n")
    assert cl.hash_inputs(repo) == before


def test_a_docs_only_commit_keeps_the_hash_and_a_code_commit_changes_it(repo):
    before = cl.hash_inputs(repo)
    edit_and_commit(repo, "docs/guide.md", "a new page\n", "docs only")
    assert cl.hash_inputs(repo) == before
    edit_and_commit(repo, "backend/app.py", "code\n", "code")
    assert cl.hash_inputs(repo) != before


def test_a_file_deleted_from_the_tree_changes_the_hash(repo):
    before = cl.hash_inputs(repo)
    (repo / "backend" / "app.py").unlink()
    assert cl.hash_inputs(repo) != before


def test_the_ledger_is_in_the_git_common_dir(repo):
    common = Path(git(repo, "rev-parse", "--git-common-dir"))
    common = common if common.is_absolute() else repo / common
    assert cl.ledger_path(repo) == common / "g1e-check-ledger.tsv"


def test_record_then_lookup_finds_the_green_sha(repo):
    assert cl.lookup(repo, HASH) is None
    cl.record_green(repo, HASH, SHA)
    assert cl.lookup(repo, HASH) == SHA
    assert cl.lookup(repo, "c" * 64) is None
    assert not (repo / "g1e-check-ledger.tsv").exists()


def test_the_latest_green_run_for_a_hash_wins(repo):
    cl.record_green(repo, HASH, SHA)
    cl.record_green(repo, HASH, "d" * 40)
    assert cl.lookup(repo, HASH) == "d" * 40


def test_record_refuses_what_is_not_a_hash_or_a_sha(repo):
    with pytest.raises(ValueError):
        cl.record_green(repo, "not-a-hash", SHA)
    with pytest.raises(ValueError):
        cl.record_green(repo, HASH, "x\tgit")


def _cli(repo: Path, *args: str) -> subprocess.CompletedProcess:
    return subprocess.run([sys.executable, "-I", "scripts/check_ledger.py", *args], cwd=repo, capture_output=True,
                          text=True, check=False)


def test_cli_hash_prints_the_hash_and_lookup_exits_0_or_1(repo):
    got = _cli(repo, "hash")
    assert got.returncode == 0 and got.stdout.strip() == cl.hash_inputs(repo)
    assert _cli(repo, "lookup", HASH).returncode == 1
    assert _cli(repo, "record-green", HASH, SHA).returncode == 0
    found = _cli(repo, "lookup", HASH)
    assert (found.returncode, found.stdout.strip()) == (0, SHA)


def test_cli_from_a_linked_worktree_uses_the_main_git_dir_for_the_ledger(repo, tmp_path):
    wt = tmp_path / "wt"
    git(repo, "worktree", "add", "-q", "-b", "lane", str(wt))
    shutil.copy(SRC, wt / "scripts" / "check_ledger.py")
    assert _cli(wt, "record-green", HASH, SHA).returncode == 0
    assert cl.ledger_path(wt) == cl.ledger_path(repo) and cl.ledger_path(wt).exists()
    assert not (wt / "g1e-check-ledger.tsv").exists()
    assert _cli(repo, "lookup", HASH).stdout.strip() == SHA
