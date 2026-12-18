""": the workspace-wide MLflow upgrade's offline checks, so a later upgrade (or downgrade) fails
fast and by name. The decision to upgrade and its checks are recorded in


- : every MLflow pin, the lock and the jobs' exports name one version, 3.17.2 or later, and it's the
  one installed.
- : the app's git-based version tracking call is guarded: a missing or failing call logs a warning
  and startup goes on (``test_wi_m3a_01_git_version_tracking_guarded``).
- : every API that section 12 of the MLflow practices names exists, with the parameters this repo
  relies on; a section 12 row with no check fails, so the table can't grow past the test.
- : every package in uv.lock comes from the public registry (or is the workspace's own, editable).

Read only: nothing here changes a pin or the lock (a version bump is a maintainer's decision).
"""

from __future__ import annotations

import importlib
import inspect
import logging
import re
import sys
import tomllib
import types
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
MIN_MLFLOW = (3, 17, 2)
PRACTICES = REPO_ROOT / "docs/docs/platform/genie-one-eval/mlflow-practices.md"
PUBLIC_REGISTRY = "https://pypi.org/simple"

# ── : one MLflow version everywhere ─────────────────────────────────────────────────────────────────

PYPROJECT_PINS = (
    ("pyproject.toml", "mlflow"),
    ("packages/genie-space-optimizer/pyproject.toml", "mlflow[databricks]"),
    ("packages/genie-one-eval/pyproject.toml", "mlflow[databricks]"),
)
LOCKED_MLFLOW = ("mlflow", "mlflow-skinny", "mlflow-tracing")
JOB_EXPORTS = ("packages/genie-space-optimizer/requirements-job.txt", "packages/genie-one-eval/requirements-job.txt")


def _version(text: str) -> tuple[int, ...]:
    return tuple(int(part) for part in text.split("."))


def mlflow_versions(root: Path = REPO_ROOT) -> dict[str, str]:
    """Each place an MLflow version is named, to the version it names; a pyproject without its pin maps to 'missing'."""
    found: dict[str, str] = {}
    for path, name in PYPROJECT_PINS:
        deps = tomllib.loads((root / path).read_text())["project"]["dependencies"]
        pins = [d.split("==", 1)[1] for d in deps if d.split("==", 1)[0].strip() == name and "==" in d]
        found[f"{path} {name}"] = pins[0] if len(pins) == 1 else "missing"
    lock = tomllib.loads((root / "uv.lock").read_text())
    for package in lock["package"]:
        if package["name"] in LOCKED_MLFLOW:
            found[f"uv.lock {package['name']}"] = package["version"]
    for path in JOB_EXPORTS:
        for line in (root / path).read_text().splitlines():
            m = re.match(r"^(mlflow(?:-tracing|-skinny)?)==([^\s;]+)", line)
            if m:
                found[f"{path} {m.group(1)}"] = m.group(2)
    return found


def version_problems(found: dict[str, str], installed: str) -> list[str]:
    """Why the versions aren't one version of 3.17.2 or later, the installed one; empty when they are."""
    problems = [f"{where}: no exact pin" for where, v in found.items() if v == "missing"]
    named = {v for v in found.values() if v != "missing"} | {installed}
    if len(named) > 1:
        problems.append("more than one MLflow version: " + ", ".join(f"{w}={v}" for w, v in sorted(found.items()))
                        + f", installed={installed}")
    for v in sorted(named):
        try:
            if _version(v) < MIN_MLFLOW:
                problems.append(f"MLflow {v} is older than {'.'.join(map(str, MIN_MLFLOW))}")
        except ValueError:
            problems.append(f"MLflow {v} isn't a plain release version")
    return problems


def test_wi_m3a_01_every_mlflow_pin_names_one_version_at_least_3_17_2():
    import mlflow

    found = mlflow_versions()
    assert {f"uv.lock {n}" for n in LOCKED_MLFLOW} <= set(found), "uv.lock lacks an MLflow package"
    assert version_problems(found, mlflow.__version__) == []


@pytest.mark.parametrize(
    "found, installed, expected",
    [
        ({"a": "3.17.2", "b": "3.17.2"}, "3.17.2", []),
        ({"a": "3.18.0", "b": "3.18.0"}, "3.18.0", []),
        ({"a": "3.17.2", "b": "3.16.0"}, "3.17.2",
         ["more than one MLflow version: a=3.17.2, b=3.16.0, installed=3.17.2", "MLflow 3.16.0 is older than 3.17.2"]),
        ({"a": "missing"}, "3.17.2", ["a: no exact pin"]),
    ],
)
def test_wi_m3a_01_a_split_or_old_version_fails_naming_where(found, installed, expected):
    assert version_problems(found, installed) == expected


# ── : the lock's sources are public ────────────────────────────────────────────────────────────────


def lock_source_problems(lock: dict) -> list[str]:
    out = []
    for package in lock["package"]:
        source = package.get("source", {})
        if "editable" in source or "virtual" in source:
            continue  # the workspace's own packages
        if source.get("registry") != PUBLIC_REGISTRY:
            out.append(f"{package['name']} {package.get('version')}: source {source}")
    return out


def test_wi_m3a_01_every_locked_package_comes_from_the_public_registry():
    assert lock_source_problems(tomllib.loads((REPO_ROOT / "uv.lock").read_text())) == []


def test_wi_m3a_01_a_mirror_url_in_the_lock_fails_naming_the_package():
    lock = {"package": [{"name": "mlflow", "version": "3.17.2", "source": {"registry": "https://mirror.example/simple"}},
                        {"name": "genie-one-eval", "version": "0", "source": {"editable": "packages/genie-one-eval"}}]}
    assert lock_source_problems(lock) == ["mlflow 3.17.2: source {'registry': 'https://mirror.example/simple'}"]


# ── : git-based version tracking never fails startup ───────────────────────────────────────────────


@pytest.fixture
def setup_tracking():
    from backend.main import setup_git_version_tracking

    return setup_git_version_tracking


def _agent_server(monkeypatch, **names):
    module = types.ModuleType("mlflow.genai.agent_server")
    for name, value in names.items():
        setattr(module, name, value)
    monkeypatch.setitem(sys.modules, "mlflow.genai.agent_server", module)


def test_wi_m3a_01_git_version_tracking_guarded(monkeypatch, caplog, setup_tracking):
    def fails():
        raise RuntimeError("not a git checkout")

    _agent_server(monkeypatch, setup_mlflow_git_based_version_tracking=fails)
    with caplog.at_level(logging.WARNING):
        assert setup_tracking() is False
    assert "MLflow git-based version tracking not configured: not a git checkout" in caplog.text


def test_wi_m3a_01_git_version_tracking_missing_from_mlflow_is_a_warning(monkeypatch, caplog, setup_tracking):
    _agent_server(monkeypatch)  # an MLflow whose agent_server has no such call
    with caplog.at_level(logging.WARNING):
        assert setup_tracking() is False
    assert "MLflow git-based version tracking not configured" in caplog.text


def test_wi_m3a_01_git_version_tracking_runs_when_present(monkeypatch, setup_tracking):
    calls = []
    _agent_server(monkeypatch, setup_mlflow_git_based_version_tracking=lambda: calls.append(1))
    assert setup_tracking() is True
    assert calls == [1]


def test_wi_m3a_01_the_pinned_mlflow_has_the_call_with_no_arguments():
    from mlflow.genai.agent_server import setup_mlflow_git_based_version_tracking

    assert all(p.default is not inspect.Parameter.empty
               for p in inspect.signature(setup_mlflow_git_based_version_tracking).parameters.values())


# ── : section 12's APIs exist ──────────────────────────────────────────────────────────────────────

# Each row of section 12's table (its first column, as written) to the APIs it names, with the parameters this repo
# relies on. A row added to the table without an entry here fails test_wi_m3a_01_every_section_12_row_has_a_check.
SECTION_12_APIS: dict[str, tuple[tuple[str, tuple[str, ...]], ...]] = {
    "`RegexMatch` scorer": (("mlflow.genai.scorers.RegexMatch", ()),),
    "Review queues": (
        ("mlflow.genai.review_queues.create_review_queue", ()),
        ("mlflow.genai.review_queues.add_items_to_review_queue", ()),
        ("mlflow.genai.review_queues.list_review_queue_items", ()),
        ("mlflow.genai.create_labeling_session", ()),
    ),
    "`@mlflow.test`": (("mlflow.test", ()),),
    "`scorer_ensemble`": (("mlflow.genai.make_scorer_ensemble", ("name", "scorers", "ensemble_fn")),),
    "Unity Catalog model services as judge models": (
        ("mlflow.genai.make_judge", ("name", "instructions", "model", "base_url", "extra_headers")),
    ),
    "System One judges (OpenJev) via `make_judge`": (("mlflow.genai.make_judge", ("name", "instructions", "model")),),
    # Internal to MLflow (evaluate tags lineage itself); checked so a move is seen, never called by this repo.
    "Run lineage": (("mlflow.genai.evaluation.lineage.log_lineage_tags", ("run_id", "scorers", "predict_fn")),),
    "Prompt registry": (
        ("mlflow.genai.register_prompt", ("name", "template", "commit_message", "tags")),
        ("mlflow.genai.load_prompt", ("name_or_uri", "version")),
        ("mlflow.genai.search_prompts", ()),
        ("mlflow.genai.set_prompt_alias", ()),
    ),
}


def section_12_rows(text: str) -> list[str]:
    """The first column of section 12's first table (the features), header and rule rows left out."""
    body = text.split("## 12.", 1)[1].split("\n## ", 1)[0].splitlines()
    start = next(i for i, line in enumerate(body) if line.startswith("|"))
    table = []
    for line in body[start:]:
        if not line.startswith("|"):
            break
        table.append(line)
    rows = [line.split("|")[1].strip() for line in table]
    return [r for r in rows if r and r != "Feature" and not set(r) <= {"-", ":"}]


def resolve(dotted: str):
    parts = dotted.split(".")
    for i in range(len(parts), 0, -1):
        try:
            obj = importlib.import_module(".".join(parts[:i]))
        except ImportError:
            continue
        for attr in parts[i:]:
            obj = getattr(obj, attr)
        return obj
    raise ImportError(dotted)


def missing_apis(apis) -> list[str]:
    out = []
    for dotted, params in apis:
        try:
            obj = resolve(dotted)
        except (ImportError, AttributeError):
            out.append(f"{dotted}: missing")
            continue
        if params:
            try:
                names = set(inspect.signature(obj).parameters)
            except (TypeError, ValueError):
                names = set()
            lacking = [p for p in params if p not in names]
            if lacking:
                out.append(f"{dotted}: no parameter {', '.join(lacking)}")
    return out


def test_wi_m3a_01_every_section_12_row_has_a_check():
    rows = section_12_rows(PRACTICES.read_text())
    assert rows, "section 12's table wasn't found"
    assert [r for r in rows if r not in SECTION_12_APIS] == []
    assert [r for r in SECTION_12_APIS if r not in rows] == []


def test_wi_m3a_01_every_section_12_api_exists_on_the_pinned_version():
    apis = [api for row in SECTION_12_APIS.values() for api in row]
    assert missing_apis(apis) == []


@pytest.mark.parametrize(
    "apis, expected",
    [
        ((("mlflow.genai.no_such_api", ()),), ["mlflow.genai.no_such_api: missing"]),
        ((("mlflow.genai.make_judge", ("name", "no_such_param")),), ["mlflow.genai.make_judge: no parameter no_such_param"]),
    ],
)
def test_wi_m3a_01_a_missing_api_fails_by_name(apis, expected):
    assert missing_apis(apis) == expected
