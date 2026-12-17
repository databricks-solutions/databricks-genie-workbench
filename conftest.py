"""Tests keep MLflow's local files out of the repo root.

With no tracking URI, MLflow 3 writes ``mlflow.db`` into the working directory, and an experiment created
without an artifact location keeps its artifacts under ``./mlruns`` there. A run from the repo root gets a
session store in a temp dir when ``MLFLOW_TRACKING_URI`` is unset, and fails if the root's MLflow files
changed anyway. The store's default artifact root is in that temp dir too: a test that leaves an experiment of
its own active (``mlflow.set_experiment(name)``) otherwise sends a later test's logged model to ``./mlruns``.
MLflow traces export synchronously in tests (see pytest_configure). This file loads only when pytest's rootdir
is the repo root (``./scripts/test.sh`` with no paths, ``check.sh``); a package run on its own uses that package's
``pyproject.toml``, so packages/genie-one-eval/tests/unit/conftest.py sets the same export mode for its runs.
"""

from __future__ import annotations

import os
import shutil
import tempfile
from pathlib import Path

import pytest

_ROOT = Path(__file__).resolve().parent
_LOCAL = ("mlflow.db", "mlflow.db-journal", "mlflow.db-wal", "mlflow.db-shm", "mlruns", "mlartifacts")
# MLflow 3's SQL store takes its default artifact root from this (private) variable, else ``./mlruns``.
_ARTIFACT_ROOT = "_MLFLOW_SERVER_ARTIFACT_ROOT"
_BEFORE = pytest.StashKey[dict]()
_STORE = pytest.StashKey[str]()


def _snapshot() -> dict[str, tuple[int, int] | None]:
    seen: dict[str, tuple[int, int] | None] = {}
    for name in _LOCAL:
        path = _ROOT / name
        if path.is_file():
            seen[name] = (path.stat().st_size, path.stat().st_mtime_ns)
        elif path.is_dir():
            seen.update((str(p.relative_to(_ROOT)), None) for p in path.rglob("*"))
    return seen


def pytest_configure(config: pytest.Config) -> None:
    config.stash[_BEFORE] = _snapshot()
    # Traces export synchronously in tests. With async export on (MLflow's default), every
    # mlflow.flush_trace_async_logging() joins a consumer thread parked in queue.get(timeout=1), so each flush
    # costs up to a second, and the trace builder flushes once per traced ask: the pipeline tests spent minutes
    # each waiting on it. Synchronous export writes the same trace before the call returns; the app and the job
    # keep MLflow's default. Telemetry is off for the same tests run without scripts/test.sh.
    os.environ.setdefault("MLFLOW_ENABLE_ASYNC_TRACE_LOGGING", "false")
    os.environ.setdefault("MLFLOW_DISABLE_TELEMETRY", "true")
    if not os.environ.get("MLFLOW_TRACKING_URI"):
        store = tempfile.mkdtemp(prefix="mlflow-tests-")
        config.stash[_STORE] = store
        os.environ["MLFLOW_TRACKING_URI"] = f"sqlite:///{store}/mlflow.db"
        os.environ.setdefault(_ARTIFACT_ROOT, f"{store}/artifacts")


def pytest_sessionfinish(session: pytest.Session) -> None:
    before = session.config.stash.get(_BEFORE, None)
    if before is None:
        return
    written = sorted(k for k, v in _snapshot().items() if k not in before or before[k] != v)
    if written:
        reporter = session.config.pluginmanager.get_plugin("terminalreporter")
        if reporter is not None:
            reporter.write_line(f"MLflow files written into the repo root: {len(written)}, first {written[:3]}",
                                red=True)
        session.exitstatus = pytest.ExitCode.TESTS_FAILED


def pytest_unconfigure(config: pytest.Config) -> None:
    store = config.stash.get(_STORE, None)
    if store is not None:
        os.environ.pop("MLFLOW_TRACKING_URI", None)
        if os.environ.get(_ARTIFACT_ROOT, "").startswith(store):
            os.environ.pop(_ARTIFACT_ROOT, None)
        shutil.rmtree(store, ignore_errors=True)
