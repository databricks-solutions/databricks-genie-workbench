"""G10, G12 (the lead's dev walk): on the group path the asks write observations and no trace. Grade's _synced builds each
repeat's trace from the final observation, after the gateway join, the hand-off read and the result re-hash, exactly as the
in-process path does, so the judges' trace is in sync (no trace_stale). The group's child writes no table and no trace; its
identity never reaches the engine's schema. Synthetic data only; MLflow is its local store, as the trace tests use it."""

from __future__ import annotations

import json
from types import SimpleNamespace

import mlflow

from genie_one_eval import pipeline
from genie_one_eval.contracts.observation import Column, QueryItem, QueryResult
from genie_one_eval.contracts.persona import persona_key
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.scorers import run as run_mod
from genie_one_eval.tracing import build
from genie_one_eval.tracing.gateway_join import TOOL_CALLS_UNREAD

from . import test_lane_b28p_group_ask as g
from .test_wi_m2_23_trace_builder import (  # noqa: F401 - local_mlflow is a fixture: MLflow's local store
    MODEL_ID,
    local_mlflow,
)


def _run_row(experiment_id: str) -> dict:
    return {"run_id": g.RUN, "config_json": json.dumps({"context_snapshot": MODEL_ID}),
            "mlflow_experiment_id": experiment_id, "scope": "scope-synthetic"}


def _stub_question_reads(monkeypatch):
    monkeypatch.setattr(pipeline, "_question_from_row",
                        lambda row: Question(id=row["id"], question=row["question"], persona=row["persona"]))
    monkeypatch.setattr(pipeline, "_persona_registry", lambda run_id, s: {})
    monkeypatch.setattr(pipeline, "_handoff_prone", lambda run_id, qs, s: set())


def _asked(*, with_result: bool = False):
    """One group ask's child exit, as the parent reads it: the observation (with one SQL result when asked for)."""
    update = {}
    if with_result:
        update = {"query_items": [QueryItem(item_id="i1", sql="SELECT 1")],
                  "result": [QueryResult(item_id="i1", columns=[Column(name="x")], row_count=1, rows_sample=[[1]],
                                         rows_hash="h1")]}
    obs = g._obs(g.RUN, "q0", 1, "1001").model_copy(update=update)
    jobs = g.FakeJobs(outputs={100: g._exit({"mode": "clear", "history": {"status": "cleared", "before": 0, "deleted": 0,
                                                                          "kept_recent": 0}}),
                               101: g._exit({"mode": "ask", "raw": [], "observations": [obs.model_dump(mode="json")]})})
    return jobs


def _ask(store, jobs, monkeypatch):
    _stub_question_reads(monkeypatch)
    rows = [{"id": "q0", "question": "Q0?", "persona": "base", "kind": "single"}]
    store.questions_rows = rows
    s = SimpleNamespace(store=store, now=lambda: g.ASKED, group_jobs=jobs, group_context=g.CTX, eval_principal=None)
    pipeline._ask_as_groups(g.RUN, g._config(g.CHOSEN, repeats=1), s)
    return s


def _stale(observations, questions, run_id=g.RUN):
    """evaluate_run's own staleness rule, read here as it reads it: each loaded trace against its repeat's observation."""
    traced = run_mod._traced(observations, run_id)
    traces = run_mod.load_traces(list(traced.values()))
    by_id = {q.id: q for q in questions}
    graded = {(o.question_id, str(o.repeat), persona_key(o.persona)): o for o in observations if o.run_id == run_id}
    return [tid for key, tid in traced.items()
            if tid in traces and not run_mod.in_sync(traces[tid], graded[key], by_id[key[0]])]


def test_g12_the_group_ask_writes_its_observation_and_no_trace(monkeypatch):
    store = g.FakeStore([])
    _ask(store, _asked(), monkeypatch)
    (obs,) = store.obs[-1:]
    assert obs.trace_id is None and obs.trace_status is None


def test_g12_grade_builds_the_group_trace_from_the_final_observation_and_it_is_in_sync(local_mlflow, monkeypatch):  # noqa: F811
    store = g.FakeStore([])
    store.rows[g.RUN] = _run_row(str(local_mlflow))
    store.observations = lambda run_id: list(store.obs)
    s = _ask(store, _asked(), monkeypatch)
    final = store.obs[-1]  # the observation grade reads: the gateway join read the tool calls and left one reason open
    final = final.model_copy(update={"genie_one_tool_calls": [], "path_reasons": [TOOL_CALLS_UNREAD]})
    q = Question(id="q0", question="Q0?", persona="base")
    synced = pipeline._synced(g.RUN, {"q0": q}, {"q0": [final]}, pipeline._trace_run(g.RUN, "grade", s), s)
    (built,) = synced["q0"]
    assert built.trace_status == "ok" and built.trace_id
    assert build.in_sync(mlflow.get_trace(built.trace_id, silent=True), built, q)
    assert _stale([built], [q]) == []  # 0 stale: the judges read this trace


def test_g12_a_result_rehashed_at_grade_is_built_into_the_group_trace(local_mlflow, monkeypatch):  # noqa: F811
    store = g.FakeStore([])
    store.rows[g.RUN] = _run_row(str(local_mlflow))
    s = _ask(store, _asked(with_result=True), monkeypatch)
    asked = store.obs[-1]
    assert asked.trace_id is None and asked.result[0].rows_hash == "h1"
    rehashed = asked.model_copy(update={"result": [asked.result[0].model_copy(update={"rows_hash": "h2"})]})
    q = Question(id="q0", question="Q0?", persona="base")
    synced = pipeline._synced(g.RUN, {"q0": q}, {"q0": [rehashed]}, pipeline._trace_run(g.RUN, "grade", s), s)
    (built,) = synced["q0"]
    assert built.trace_status == "ok" and built.trace_id
    assert _stale([built], [q]) == []


def test_g12_the_child_returns_its_observations_and_raw_exchanges_and_no_trace(monkeypatch):
    target = g.FakeTarget()
    items = [{"question_id": "q0", "question": "Q?", "repeat": 1, "order_sensitive": False, "persona": "base"}]
    params = {"mode": "ask", "run_id": g.RUN, "group_name": "analysts-synthetic", "group_id": "1001",
              "items": json.dumps(items), "alone": "false", "concurrency": "1"}
    out = g.group_ask.run_child(params, workspace_client=g.NoScim(), workspace_id="7", target=target)
    assert set(out) == {"mode", "observations", "sessions", "raw", "genie_one_mcp"}  # the child writes nothing itself
    assert all(o.get("trace_id") is None for o in out["observations"])  # the trace is grade's


def test_g12_a_resume_is_not_refused_for_the_mlflow_errors_its_run_recorded():
    from genie_one_eval import api
    from genie_one_eval.contracts.run import RunConfig

    config = RunConfig(question_set_ref=g.QS, catalog="main", warehouse_id="wh-synthetic", repeats=1,
                       asking_groups=(g.CHOSEN,))
    recorded = {**json.loads(config.to_json()), "mlflow_errors": ["grade.trace_stale: 1"]}
    api._check_same_config(g.RUN, {"config_json": json.dumps(recorded)}, config)  # no RunConfigChangedError

