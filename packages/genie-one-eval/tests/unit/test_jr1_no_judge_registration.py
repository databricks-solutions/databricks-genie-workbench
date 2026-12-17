"""JR-1 (mlflow_conventions judges.register retired): prepare registers no judge.

Databricks creates one paused Trace Metrics Computation Job per experiment that has registered scorers, and grade calls
its judges directly, so the app never calls Scorer.register, start, update or stop, nor deletes a scorer, on any
experiment. Every one of those MLflow calls is replaced here by one that records it; a prepare with the judges on must
leave the record empty, and write no prepare.judges entry.
"""

from __future__ import annotations

import json

import mlflow
import pytest
from mlflow.genai.scorers import base

from genie_one_eval.pipeline import Services, run_phase

from .test_wi_m1_08_job_phases import RUN_1, _start, _workspace
from .test_wi_m2_03_datasets_and_experiment import _cfg, fake_mlflow  # noqa: F401 (the fixture)

ENDPOINT = "databricks-claude-sonnet-4-5"
SCORER_METHODS = ("register", "start", "update", "stop")


@pytest.fixture
def scorer_calls(monkeypatch):
    """Each Scorer lifecycle call and scorer delete, recorded by name and refused, so none can pass unseen."""
    calls: list[str] = []

    def refusing(name):
        def call(*_a, **_kw):
            calls.append(name)
            raise AssertionError(f"JR-1: prepare called Scorer.{name}")
        return call

    for name in SCORER_METHODS:
        monkeypatch.setattr(base.Scorer, name, refusing(name))
    monkeypatch.setattr(mlflow.genai.scorers, "delete_scorer", refusing("delete_scorer"))
    return calls


def test_jr1_prepare_with_the_judges_on_calls_no_scorer_registration(monkeypatch, fake_mlflow, scorer_calls):
    fake_mlflow()
    monkeypatch.delenv("GENIE_LLM_ROUTE", raising=False)
    w, config = _workspace(), _cfg(llm_endpoint=ENDPOINT)
    s = _start(w, config=config)
    assert s.judge is not None and s.prompts is not None  # the judges are on: the case registration used to run in
    run_phase("prepare", RUN_1, config, s)
    assert scorer_calls == []
    (run,) = [r for r in w.engine.table("runs").rows if r["run_id"] == RUN_1]
    recorded = json.loads(run["config_json"])
    assert not [e for e in recorded.get("mlflow_errors", []) if e.startswith("prepare.judges")]


def test_jr1_services_hold_no_registrar():
    assert "registrar" not in {f.name for f in Services.__dataclass_fields__.values()}
