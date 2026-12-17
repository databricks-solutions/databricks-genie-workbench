"""scripts/affected_tests.py: which pytest files a set of changed paths affects, on a tiny fixture tree that has the same
shape as the repo (a backend package, the Genie One Eval package with src and tests, the g1e contract suite)."""

import importlib.util
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

SRC = Path(__file__).resolve().parents[1] / "affected_tests.py"
_spec = importlib.util.spec_from_file_location("affected_tests", SRC)
at = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(at)

PINS = ["backend/tests/test_wi_ux2_18_api.py", "backend/tests/test_wi_m3_20_route_stubs_and_models.py",
        "packages/genie-one-eval/tests/unit/test_wi_m3g_25_verdict_recorded.py"]


def _write(root: Path, rel: str, text: str = "") -> None:
    p = root / rel
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(text)


@pytest.fixture
def tree(tmp_path):
    root = tmp_path / "repo"
    files = {
        "backend/app/__init__.py": "",
        "backend/app/core.py": "X = 1\n",
        "backend/app/service.py": "from backend.app.core import X\n",
        "backend/tests/__init__.py": "",
        "backend/tests/test_service.py": "from backend.app.service import X\n",
        "backend/tests/test_unrelated.py": "import json\n",
        "backend/tests/test_wi_ux2_18_api.py": "",
        "backend/tests/test_wi_m3_20_route_stubs_and_models.py": "",
        "packages/genie-one-eval/src/genie_one_eval/__init__.py": "",
        "packages/genie-one-eval/src/genie_one_eval/contracts/__init__.py": "",
        "packages/genie-one-eval/src/genie_one_eval/contracts/model.py": "V = 1\n",
        "packages/genie-one-eval/src/genie_one_eval/tracing/__init__.py": "",
        "packages/genie-one-eval/src/genie_one_eval/tracing/build.py":
            "from genie_one_eval.contracts import model\n",
        "packages/genie-one-eval/tests/unit/__init__.py": "",
        "packages/genie-one-eval/tests/unit/helpers.py": "def load(): ...\n",
        "packages/genie-one-eval/tests/unit/conftest.py": "",
        "packages/genie-one-eval/tests/unit/test_build.py":
            "from .helpers import load\nfrom genie_one_eval.tracing.build import build\n",
        "packages/genie-one-eval/tests/unit/test_by_string.py":
            "NAME = 'genie_one_eval.contracts.model'\n",
        "packages/genie-one-eval/tests/unit/test_wi_m3g_25_verdict_recorded.py": "",
        "tests/contract/g1e/test_a.py": "",
        "tests/contract/g1e/test_b.py": "",
        "scripts/check.sh": "",
        "scripts/tests/test_x.py": "",
        "docs/notes.md": "",
        "frontend/src/app.ts": "",
    }
    for rel, text in files.items():
        _write(root, rel, text)
    return root


def _affected(root, *changed):
    tests, _ = at.affected(root, list(changed))
    return sorted(tests)


def test_a_test_that_imports_a_changed_module_is_affected(tree):
    assert "backend/tests/test_service.py" in _affected(tree, "backend/app/core.py")


def test_importers_of_importers_are_affected_and_unrelated_tests_are_not(tree):
    got = _affected(tree, "backend/app/core.py")
    assert "backend/tests/test_service.py" in got
    assert "backend/tests/test_unrelated.py" not in got


def test_a_relative_import_counts(tree):
    assert "packages/genie-one-eval/tests/unit/test_build.py" in _affected(
        tree, "packages/genie-one-eval/tests/unit/helpers.py")


def test_a_src_module_imported_by_a_relative_import_counts(tree):
    got = _affected(tree, "packages/genie-one-eval/src/genie_one_eval/contracts/model.py")
    assert "packages/genie-one-eval/tests/unit/test_build.py" in got
    assert "packages/genie-one-eval/tests/unit/test_by_string.py" in got


def test_a_dotted_name_in_a_string_counts_as_an_import(tree):
    got = _affected(tree, "packages/genie-one-eval/src/genie_one_eval/contracts/model.py")
    assert "packages/genie-one-eval/tests/unit/test_by_string.py" in got


def test_a_changed_test_file_is_itself_affected(tree):
    assert _affected(tree, "backend/tests/test_unrelated.py") == ["backend/tests/test_unrelated.py"]


def test_a_changed_conftest_affects_the_tests_under_its_directory_only(tree):
    got = _affected(tree, "packages/genie-one-eval/tests/unit/conftest.py")
    assert "packages/genie-one-eval/tests/unit/test_build.py" in got
    assert not any(f.startswith("tests/contract/") for f in got)


def test_a_contract_or_model_change_adds_the_pin_files_that_exist(tree):
    model = "packages/genie-one-eval/src/genie_one_eval/contracts/model.py"
    assert set(PINS) <= set(_affected(tree, model))
    (tree / PINS[1]).unlink()
    got = _affected(tree, model)
    assert PINS[1] not in got and PINS[0] in got


def test_a_harness_contracts_change_runs_the_whole_contract_suite(tree):
    got = _affected(tree, "contracts/some.yaml")
    assert {"tests/contract/g1e/test_a.py", "tests/contract/g1e/test_b.py"} <= set(got)
    assert set(PINS[:2]) <= set(got)


def test_a_change_under_a_suite_without_graph_coverage_runs_that_suite(tree):
    assert _affected(tree, "scripts/check.sh") == ["scripts/tests/test_x.py"]


def test_a_docs_or_frontend_change_affects_no_test(tree):
    assert _affected(tree, "docs/notes.md", "frontend/src/app.ts") == []


def test_a_python_file_the_graph_cannot_see_is_reported_not_guessed(tree):
    _write(tree, "tests/e2e/x/loader.py", "")
    tests, notes = at.affected(tree, ["tests/e2e/x/loader.py"])
    assert tests == set() and notes and "tests/e2e/x/loader.py" in notes[0]


def test_a_pytest_config_change_affects_every_suite(tree):
    got = _affected(tree, "pyproject.toml")
    assert "backend/tests/test_unrelated.py" in got and "tests/contract/g1e/test_a.py" in got
    assert "scripts/tests/test_x.py" in got


def test_the_cli_with_base_reads_git_diff(tree, tmp_path):
    git = ["git", "-c", "user.name=test", "-c", "user.email=test@example.invalid", "-C", str(tree)]
    subprocess.run(["git", "init", "-q", str(tree)], check=True)
    (tree / "scripts").mkdir(exist_ok=True)
    shutil.copy(SRC, tree / "scripts" / "affected_tests.py")
    subprocess.run([*git, "add", "-A"], check=True)
    subprocess.run([*git, "commit", "-qm", "base"], check=True)
    _write(tree, "backend/app/core.py", "X = 2\n")
    subprocess.run([*git, "add", "-A"], check=True)
    subprocess.run([*git, "commit", "-qm", "change"], check=True)
    got = subprocess.run([sys.executable, "scripts/affected_tests.py", "--base", "HEAD~1"], cwd=tree,
                         capture_output=True, text=True, check=True)
    assert "backend/tests/test_service.py" in got.stdout.split()
