"""W63 P0 (dev evidence, proof 1 and 2): on a Unity Catalog trace, evaluate's result frame carries an empty assessments list while the
judge's Feedback is on the stored trace (with the evaluation key), so landed_feedback read nothing and every verdict came back
no-landed-verdict. The shape below is MLflow's own Feedback object, serialised the way its result entries are."""

from __future__ import annotations

from types import SimpleNamespace

import mlflow
import pandas as pd
from mlflow.entities import Feedback

from genie_one_eval.contracts import mlflow_conventions as conventions
from genie_one_eval.scorers import run as run_mod

EVAL = "w63-p0-eval"


def _stored_feedback(name: str, value: str, trace_id: str) -> Feedback:
    return Feedback(name=name, value=value, rationale="synthetic", trace_id=trace_id,
                    metadata={conventions.VERDICT: value, run_mod.EVALUATION_KEY: EVAL})


def test_w63_p0_a_judge_feedback_on_the_stored_trace_lands_when_the_result_frame_has_none(monkeypatch):
    stored = _stored_feedback("correctness", "pass", "tr-stored")
    trace = SimpleNamespace(info=SimpleNamespace(trace_id="tr-stored", assessments=[stored]))
    monkeypatch.setattr(mlflow, "get_trace", lambda trace_id, silent=False: trace)
    result = SimpleNamespace(result_df=pd.DataFrame({"trace_id": ["tr-stored"], "assessments": [[]]}))  # UC: no entries

    landed = run_mod.landed_feedback(result, EVAL, trace_ids=["tr-stored"])

    entries = landed.get(("tr-stored", "correctness"), [])
    assert len(entries) == 1, landed
    assert entries[0]["feedback"]["value"] == "pass"
    assert entries[0]["metadata"][conventions.VERDICT] == "pass"


def test_w63_p0_the_stored_read_ignores_a_feedback_of_another_evaluation(monkeypatch):
    other = Feedback(name="correctness", value="fail", trace_id="tr-stored",
                     metadata={conventions.VERDICT: "fail", run_mod.EVALUATION_KEY: "an-earlier-run"})
    trace = SimpleNamespace(info=SimpleNamespace(trace_id="tr-stored", assessments=[other]))
    monkeypatch.setattr(mlflow, "get_trace", lambda trace_id, silent=False: trace)
    result = SimpleNamespace(result_df=pd.DataFrame({"trace_id": [], "assessments": []}))

    assert run_mod.landed_feedback(result, EVAL, trace_ids=["tr-stored"]) == {}


def test_w63_p0_the_result_frame_still_wins_when_it_carries_the_feedback():
    entry = {"trace_id": "tr-frame", "assessment_name": "groundedness", "feedback": {"value": "fail"},
             "metadata": {conventions.VERDICT: "fail", run_mod.EVALUATION_KEY: EVAL}}
    result = SimpleNamespace(result_df=pd.DataFrame({"assessments": [[entry]]}))
    landed = run_mod.landed_feedback(result, EVAL, trace_ids=[])
    assert landed == {("tr-frame", "groundedness"): [entry]}
