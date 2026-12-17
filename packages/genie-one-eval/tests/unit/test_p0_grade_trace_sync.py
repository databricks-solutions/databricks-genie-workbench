"""P0 (dev run 11): on the group path, every graded repeat's trace holds its observation's evidence, or it is unlinked
and recorded. The real ask (_ask_as_groups, two repeats in one child exit) then the real grade (_grade) over the real Store
on the fake engine; evaluate's own staleness count is read from its mlflow_errors, not from a copy of its rule."""

from __future__ import annotations

import json
from types import SimpleNamespace

import pytest

from genie_one_eval import pipeline
from genie_one_eval.contracts.mlflow_conventions import GRADE_SYNC_BUDGET_S
from genie_one_eval.contracts.observation import Column, QueryItem, QueryResult
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.pipeline import build_services
from genie_one_eval.tracing import build

from . import test_lane_b28p_group_ask as g
from .fake_workspace import FakeWorkspaceClient
from .test_wi_m1_review_r1 import QS, _cfg
from .test_wi_m2_23_trace_builder import local_mlflow  # noqa: F401 - MLflow's local store


def _observation(repeat: int):
    result = QueryResult(item_id="i1", columns=[Column(name="region"), Column(name="revenue")], row_count=2,
                         rows_sample=[["north", 12.5], ["south", None]], rows_hash=f"h{repeat}")
    return g._obs(g.RUN, "q0", repeat, "1001").model_copy(
        update={"query_items": [QueryItem(item_id="i1", sql="SELECT 1")], "result": [result]})


def _grade_two_repeats(local_mlflow, monkeypatch, sleeps=None):  # noqa: F811
    w = FakeWorkspaceClient()
    cfg = _cfg(repeats=2)
    s = build_services(w.engine, w.fake_files, cfg, None)
    s.sleep = (lambda d: sleeps.append(d)) if sleeps is not None else (lambda d: None)  # the wait, on recorded time
    s.store.ensure_tables()
    s.store.create_run(run_id=g.RUN, question_set_ref=QS, triggered_by="router", eval_identity="group", repeats=2)
    s.store.update_run(g.RUN, mlflow_experiment_id=str(local_mlflow), config_json=json.dumps({"context_snapshot": "m"}))
    s.store.upsert_questions(g.RUN, "single", [Question(id="q0", question="Q0?", persona="base")])
    monkeypatch.setattr(pipeline, "_persona_registry", lambda run_id, s: {})
    monkeypatch.setattr(pipeline, "_handoff_prone", lambda run_id, qs, s: set())
    jobs = g.FakeJobs(outputs={
        100: g._exit({"mode": "clear", "history": {"status": "cleared", "before": 0, "deleted": 0, "kept_recent": 0}}),
        101: g._exit({"mode": "ask", "raw": [], "observations": [_observation(r).model_dump(mode="json") for r in (1, 2)]})})
    s.group_jobs, s.group_context, s.now = jobs, g.CTX, (lambda: g.ASKED)
    pipeline._ask_as_groups(g.RUN, cfg, s)
    pipeline._grade(g.RUN, cfg, s)
    errors = json.loads(s.store.get_run(g.RUN)["config_json"]).get("mlflow_errors") or []
    return s, errors


def test_p0_every_group_repeat_is_linked_to_a_trace_in_sync_and_evaluate_counts_none_stale(local_mlflow, monkeypatch):  # noqa: F811
    s, errors = _grade_two_repeats(local_mlflow, monkeypatch)
    observations = sorted(s.store.observations(g.RUN), key=lambda o: o.repeat)
    assert [(o.repeat, o.trace_status) for o in observations] == [(1, "ok"), (2, "ok")]
    for o in observations:
        q = Question(id="q0", question="Q0?", persona="base")
        assert build.in_sync(build.load_traces([o.trace_id]).get(o.trace_id), o, q)
    assert not any(e.startswith("grade.trace_stale") for e in errors), errors
    assert not any(e.startswith("grade.trace_rebuild") for e in errors), errors


def test_p0_a_build_that_reads_back_other_evidence_is_unlinked_and_recorded_never_passed_stale(local_mlflow, monkeypatch):  # noqa: F811
    real_build = build.build_trace

    def other_evidence(obs, question, run):  # the trace that lands holds a different answer than the observation graded
        return real_build(obs.model_copy(update={"final_answer": "a different answer"}), question, run)

    monkeypatch.setattr(build, "build_trace", other_evidence)
    s, errors = _grade_two_repeats(local_mlflow, monkeypatch)
    # The answer differs in the root span and the turn span: each repeat names both parts, by word, counted (never a value).
    assert errors == ["grade.trace_rebuild: not_in_sync:answer+reply: 2"], errors
    assert not any(e.startswith("grade.trace_stale") for e in errors)
    unlinked = [o for o in s.store.observations(g.RUN) if o.trace_id is None]
    assert len(unlinked) == 2 and {o.trace_status for o in unlinked} == {"failed"}


def test_p0_a_result_hash_that_reads_back_different_names_the_sql_part(local_mlflow, monkeypatch):  # noqa: F811
    real_build = build.build_trace

    def other_rows(obs, question, run):  # the read holds a different rows hash than the result graded
        result = obs.result[0].model_copy(update={"rows_hash": "a-different-hash"})
        return real_build(obs.model_copy(update={"result": [result]}), question, run)

    monkeypatch.setattr(build, "build_trace", other_rows)
    s, errors = _grade_two_repeats(local_mlflow, monkeypatch)
    assert errors == ["grade.trace_rebuild: not_in_sync:reads: 2"], errors


def _spans_after(monkeypatch, polls):
    """A fake trace store: each rebuilt trace reads back with no spans for its first ``polls`` reads, then as it landed
    (None: never). Reads go through build.load_traces, the one batch read the grade's wait makes."""
    real = build.load_traces
    reads: dict[str, int] = {}

    def batch(trace_ids):
        out = real(trace_ids)
        for tid in trace_ids:
            reads[tid] = reads.get(tid, 0) + 1
            if out.get(tid) is not None and (polls is None or reads[tid] <= polls):
                out[tid] = SimpleNamespace(info=out[tid].info, data=SimpleNamespace(spans=[]))
        return out

    monkeypatch.setattr(build, "load_traces", batch)


def test_p0_spans_that_land_after_polls_are_waited_for_and_every_repeat_is_linked_in_sync(local_mlflow, monkeypatch):  # noqa: F811
    _spans_after(monkeypatch, polls=2)  # each repeat's spans land on its third read
    sleeps: list[float] = []
    s, errors = _grade_two_repeats(local_mlflow, monkeypatch, sleeps)
    assert sleeps == [1.0, 2.0], sleeps  # one batch wait with backoff, for both repeats together
    assert not any(e.startswith("grade.trace_rebuild") or e.startswith("grade.trace_stale") for e in errors), errors
    observations = sorted(s.store.observations(g.RUN), key=lambda o: o.repeat)
    assert [o.trace_status for o in observations] == ["ok", "ok"]
    q = Question(id="q0", question="Q0?", persona="base")
    for o in observations:
        assert build.in_sync(build.load_traces([o.trace_id]).get(o.trace_id), o, q)
    # This fixture has no checks that write Feedback (no reference, no score rows), so feedback linking is not exercised
    # here: evaluate saw each repeat's verified trace, so it reports neither a stale trace nor missing feedback.
    assert not any(e.startswith("grade.feedback_missing") for e in errors), errors


def test_p0_spans_that_never_land_are_unlinked_as_not_landed_within_the_budget_and_the_run_completes(local_mlflow, monkeypatch):  # noqa: F811
    _spans_after(monkeypatch, polls=None)  # never
    sleeps: list[float] = []
    s, errors = _grade_two_repeats(local_mlflow, monkeypatch, sleeps)
    assert errors == ["grade.trace_rebuild: not_landed: 2"], errors
    assert sum(sleeps) == pytest.approx(GRADE_SYNC_BUDGET_S) and all(d > 0 for d in sleeps), sleeps
    observations = sorted(s.store.observations(g.RUN), key=lambda o: o.repeat)
    assert [(o.trace_id, o.trace_status) for o in observations] == [(None, "failed"), (None, "failed")]
    assert not any(e.startswith("grade.evaluate") or e.startswith("grade.trace_stale") for e in errors)
