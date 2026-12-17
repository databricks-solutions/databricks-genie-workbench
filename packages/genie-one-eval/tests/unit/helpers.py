"""Shared test helpers: the recorded SPK-06 fixtures."""

import json
import os
from functools import lru_cache
from pathlib import Path

FIXTURE_DIR = Path(__file__).resolve().parents[1] / "fixtures" / "mcp"


@lru_cache(maxsize=None)
def _load(name: str) -> str:
    return (FIXTURE_DIR / f"{name}.json").read_text()


def load_fixture(name: str) -> dict:
    """A fresh copy of one fixture, by file stem (``q13``, ``fail-bogus-poll``)."""
    return json.loads(_load(name))


def fixture_names() -> list[str]:
    return sorted(p.stem for p in FIXTURE_DIR.glob("*.json"))


# --- the history round's contracts, while the trunk still holds the older versions ------------------
# The engine already carries what these versions add (job_params 1.3, observation 1.4, diagnosis
# 1.5, from architect's slice-005 branch). A test that compares the engine with a contract sets
# these names aside only while the file in force is older, and compares exactly from that version
# on, so the branch is green on both and nothing else may drift. Remove an entry once its version
# is on the trunk.
JOB_PARAMS_AHEAD = {(1, 3): frozenset({"clear_history"})}
OBSERVATION_AHEAD = {(1, 4): frozenset({"conversation"})}
DIAGNOSIS_AHEAD = {(1, 5): frozenset({"earlier_conversation"})}


def contract_version(doc: dict) -> tuple[int, ...]:
    """A contract's ``version`` as integers; a version that isn't dotted integers fails here."""
    return tuple(int(part) for part in str(doc["version"]).split("."))


def ahead_of(doc: dict, ahead: dict[tuple[int, ...], frozenset[str]]) -> frozenset[str]:
    """The names the engine carries ahead of this contract: those of every version above it."""
    version = contract_version(doc)
    return frozenset().union(*(names for since, names in ahead.items() if version < since))


def completed_fixture_names() -> list[str]:
    return [n for n in fixture_names() if not load_fixture(n).get("is_error")]


def active_experiment() -> tuple[str | None, str | None]:
    """MLflow's active experiment as ``mlflow.set_experiment`` leaves it: the module global and
    ``MLFLOW_EXPERIMENT_ID``. ``set_tracking_uri`` resets neither, so one left by another store's
    fixture outlives it, and a later test's traces go to an experiment its own store doesn't hold."""
    from mlflow.tracking import fluent

    return fluent._active_experiment_id, os.environ.get("MLFLOW_EXPERIMENT_ID")


def set_active_experiment(state: tuple[str | None, str | None]) -> None:
    """Put back what ``active_experiment()`` read; ``(None, None)`` is no active experiment."""
    from mlflow.tracking import fluent

    fluent._active_experiment_id, env = state
    if env is None:
        os.environ.pop("MLFLOW_EXPERIMENT_ID", None)
    else:
        os.environ["MLFLOW_EXPERIMENT_ID"] = env


def evaluation_dataset(experiment_id: str, name: str = "g1e_test_dataset"):
    """A real one-record EvaluationDataset in the current (local) tracking store, for the pinned
    dataset ``open_run`` logs as the run's input (mlflow_conventions 1.3)."""
    import mlflow.genai

    dataset = mlflow.genai.create_dataset(name=name, experiment_id=experiment_id)
    return dataset.merge_records([{"inputs": {"question": "q?", "question_id": "q01"},
                                   "expectations": {"expected_facts": []}}])
