"""One MLflow trace per ask, built after the fact (AC-WI-M2-23.1 to .5).

Every trace is built into MLflow's local store under a tmp dir and read back with
``mlflow.get_trace``; nothing reaches a workspace. The recorded fixtures are the trunk's
scrubbed SPK-06 captures; the hand-off observation is the contract's synthetic example.
"""

from __future__ import annotations

import ast
import os
import uuid
from datetime import datetime, timedelta, timezone
from pathlib import Path

import mlflow
import pytest

from genie_one_eval.contracts.observation import Handoff, Observation, QueryItem, QueryResult
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.targets.fake import observation_from_fixture
from genie_one_eval.tracing import build
from genie_one_eval.tracing.build import (
    TraceBuildError, TraceRun, build_trace, evidence_fingerprint, in_sync, needs_trace, record_trace, trace_fingerprint,
)

from .helpers import active_experiment, completed_fixture_names, fixture_names, load_fixture, set_active_experiment
from .test_wi_m1_09_layering import ENGINE, ENGINE_SRC, _plant

RUN_ID = "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b"
MODEL_ID = "m-0123456789abcdef0123456789abcdef"


@pytest.fixture(scope="module")
def local_mlflow(tmp_path_factory):
    """MLflow's local store in a tmp dir, one experiment, for the module that imports it; the
    tracking URI and the active experiment are put back after, so no later module inherits them."""
    previous, active = mlflow.get_tracking_uri(), active_experiment()
    saved = {k: os.environ.get(k) for k in ("MLFLOW_GENAI_EVAL_MAX_WORKERS", "MLFLOW_TRACKING_URI")}
    os.environ["MLFLOW_GENAI_EVAL_MAX_WORKERS"] = "1"  # databricks-mlflow-evaluation-notes: the deadlock
    root = tmp_path_factory.mktemp("mlflow")
    mlflow.set_tracking_uri(f"sqlite:///{root}/mlflow.db")
    experiment_id = mlflow.create_experiment("g1e-test", artifact_location=(root / "artifacts").as_uri())
    # An active experiment left by an earlier evaluate (mlflow.set_experiment) doesn't exist in this
    # store, and traces built while it is active never land. So this store's experiment is made active.
    mlflow.set_experiment(experiment_id=experiment_id)
    try:
        yield experiment_id
    finally:
        mlflow.set_tracking_uri(previous)
        set_active_experiment(active)
        for k, v in saved.items():
            if v is None:
                os.environ.pop(k, None)
            else:
                os.environ[k] = v


def new_experiment(name: str) -> str:
    """Another experiment in the current local store, with its artifacts beside the store's database.

    An experiment created without an artifact location keeps its artifacts under ``./mlruns`` of the
    working directory, which is the repo root."""
    uri = mlflow.get_tracking_uri()
    assert uri.startswith("sqlite:///"), f"not a local store: {uri}"
    root = Path(uri.removeprefix("sqlite:///")).parent / "artifacts" / uuid.uuid4().hex
    return mlflow.create_experiment(name, artifact_location=root.as_uri())


def trace_run(experiment_id: str | None, model_id: str | None = MODEL_ID) -> TraceRun:
    return TraceRun(run_id=RUN_ID, scope="airline", set_kind="target", experiment_id=experiment_id, model_id=model_id)


def question_for(obs: Observation, persona: str = "analyst") -> Question:
    return Question(id=obs.question_id, question=f"What does {obs.question_id} ask?", persona=persona)


def fixture_obs(name: str, repeat: int = 1) -> Observation:
    obs = observation_from_fixture(load_fixture(name), run_id=RUN_ID, repeat=repeat)
    return obs.model_copy(update={"question_id": obs.question_id.lower()})


def handoff_obs() -> Observation:
    """The contract's third example (observation.yaml): a Page, an agent and its hand-off."""
    asked = datetime(2026, 11, 5, 10, 0, tzinfo=timezone.utc)
    return Observation(
        run_id=RUN_ID, question_id="q-net-revenue-last-q", repeat=2, identity="6f1d2c3b-4a5e-4f60-8b7a-9c0d1e2f3a4b",
        conversation_id="00000000000000000000000000000041", status="completed", asked_at=asked,
        completed_at=asked + timedelta(seconds=38), latency_ms=38000, polls=8, final_answer="Net revenue was $3.9M",
        citations=[
            {"kind": "page", "ref": "00000000-0000-4000-8000-000000000101", "label": "Revenue",
             "url": "https://workspace.example.com/one/discover/pages/00000000-0000-4000-8000-000000000101"},
            {"kind": "agent", "ref": "0123456789abcdef0123456789abcdef", "label": "Sales agent",
             "url": "https://workspace.example.com/genie/rooms/0123456789abcdef0123456789abcdef"},
        ],
        progress_steps=[{"poll_index": 2, "text": "Understanding the question"}, {"poll_index": 5, "text": "Asking the agent"}],
        query_items=[QueryItem(item_id="handoff-1", sql="SELECT sum(net_amount) FROM main.finance.orders", source="handoff",
                               statement_id="01ef0000-0000-0000-0000-000000000001")],
        result=[QueryResult(item_id="handoff-1", columns=[{"name": "net_revenue", "type_text": "DECIMAL(18,2)"}],
                            row_count=1, rows_sample=[["3900000.00"]], rows_hash="1b4f" * 16)],
        deep_link="https://workspace.example.com/one/chat/threads/00000000000000000000000000000041",
        handoff=Handoff(status="matched", agent_id="0123456789abcdef0123456789abcdef",
                        agent_conversation_id="01ef0000000000000000000000000051", message_id="01ef0000000000000000000000000052",
                        question_as_handed_off="Net revenue for 2026-Q3", sql="SELECT 1",
                        statement_id="01ef0000-0000-0000-0000-000000000001"),
    )


def ns(at: datetime) -> int:
    return (at - datetime(1970, 1, 1, tzinfo=timezone.utc)) // timedelta(microseconds=1) * 1000


def built(obs: Observation, experiment_id: str, **kw):
    q = question_for(obs)
    trace_id = build_trace(obs, q, trace_run(experiment_id, **kw))
    mlflow.flush_trace_async_logging()
    return q, mlflow.get_trace(trace_id)


def expected_children(obs: Observation, q: Question) -> list[tuple]:
    """(name, type, inputs, outputs, attributes) per child span, from practices §4's table."""
    rows, seen = [], set()
    for s in obs.progress_steps:
        if s.text not in seen:
            seen.add(s.text)
            rows.append((f"poll.{s.poll_index}", "CHAIN", {"poll_index": s.poll_index}, {"progress_text": s.text}, {}))
    docs = [{"page_content": c.label, "metadata": {"doc_uri": c.url, "kind": c.kind}, "id": c.ref} for c in obs.citations]
    rows.append(("citations", "RETRIEVER", {"question": q.question}, docs, {}))
    # 1.29: Genie One's turn, one per ask; its mlflow.chat.tools attribute is checked in test_wi_m3_08_tool_spans.
    # 1.29: tool_calls is unknown here: the recorded observations hold no gateway join (genie_one_tool_calls None).
    rows.append(("genie_one.turn", "CHAT_MODEL", {"question": q.question},
                 {"final_answer": obs.final_answer, "tool_calls": "unknown"}, {}))
    if obs.handoff:
        h = obs.handoff
        rows.append(("handoff", "AGENT", {"question_as_handed_off": h.question_as_handed_off},
                     {"agent_conversation_id": h.agent_conversation_id, "message_id": h.message_id},
                     {"agent_id": h.agent_id, "statement_id": h.statement_id}))
    results = {r.item_id: r for r in obs.result}
    for item in obs.query_items:
        r = results.get(item.item_id)
        rows.append((f"sql.{item.item_id}", "CHAIN", {"sql": item.sql},
                     {"row_count": r.row_count if r else None, "rows_hash": r.rows_hash if r else None},
                     {"source": item.source, "statement_id": item.statement_id}))
    return rows


def own_attributes(span) -> dict:
    return {k: v for k, v in span.attributes.items() if not k.startswith("mlflow.")}


def recorded():
    return [fixture_obs(n) for n in completed_fixture_names()] + [handoff_obs()]


# --- AC-WI-M2-23.1 and .2: the span tree and the citation documents --------------------


def test_wi_m2_23_each_recorded_fixture_builds_the_span_tree(local_mlflow):
    observations = recorded()
    # The fixtures cover every span kind, so no row of the table is vacuous.
    assert any(o.progress_steps for o in observations) and any(o.query_items for o in observations)
    assert any(o.citations for o in observations) and any(o.handoff for o in observations)
    for obs in observations:
        q, trace = built(obs, local_mlflow)
        roots = [s for s in trace.data.spans if s.parent_id is None]
        assert len(roots) == 1, obs.question_id
        root = roots[0]
        assert (root.name, root.span_type, root.inputs, root.outputs) == (
            "genie_one.ask", "CHAIN", {"question": q.question}, {"final_answer": obs.final_answer})
        assert own_attributes(root) == {"status": obs.status, "latency_ms": obs.latency_ms, "polls": obs.polls,
                                        "deep_link": obs.deep_link}
        children = [s for s in trace.data.spans if s.parent_id is not None]
        assert all(s.parent_id == root.span_id for s in children)
        got = [(s.name, s.span_type, s.inputs, s.outputs, own_attributes(s)) for s in children]
        assert sorted(got, key=repr) == sorted(expected_children(obs, q), key=repr), obs.question_id  # same start: no order


def test_wi_m2_23_every_recorded_fixture_records_an_ok_trace(local_mlflow):
    """Through record_trace, which never raises: a span name or tag key off the mirror's members
    (tracing/emit.py refuses it, trace review r2) shows here as a failed trace, not an error."""
    statuses = {obs.question_id: record_trace(obs, question_for(obs), trace_run(local_mlflow)).trace_status
                for obs in recorded()}
    assert set(statuses.values()) == {"ok"}, statuses


def test_wi_m2_23_a_built_trace_holds_its_observations_evidence(local_mlflow):
    """W-08 part 2 review r1 #2: the fingerprint of every recorded trace, read back, equals its
    observation's; so in_sync is a statement about the trace's own spans."""
    for obs in recorded():
        q, trace = built(obs, local_mlflow)
        assert trace_fingerprint(trace, obs, q) == evidence_fingerprint(obs, q), obs.question_id
        assert in_sync(trace, obs, q)


@pytest.mark.parametrize("change", ["handoff_read", "result_refetched", "citation_added", "answer_changed", "sql_dropped"])
def test_wi_m2_23_a_trace_holding_other_evidence_is_out_of_sync(local_mlflow, change):
    obs = handoff_obs()
    q, trace = built(obs.model_copy(update={"handoff": None}) if change == "handoff_read" else obs, local_mlflow)
    graded = {
        "handoff_read": obs,
        "result_refetched": obs.model_copy(update={"result": [obs.result[0].model_copy(update={"rows_hash": "2c5a" * 16})]}),
        "citation_added": obs.model_copy(update={"citations": [*obs.citations, obs.citations[0].model_copy(update={"ref": "r2"})]}),
        "answer_changed": obs.model_copy(update={"final_answer": "Net revenue was $4.0M"}),
        "sql_dropped": obs.model_copy(update={"query_items": []}),
    }[change]
    assert not in_sync(trace, graded, q)
    assert not in_sync(None, graded, q)  # no trace is never in sync


def test_wi_m2_23_citation_order_is_evidence(local_mlflow):
    """W-08 part 2 review r2 #4: citations keep the order the answer gives them (the contract
    parses them in link order, the path numbers them, the retriever span's Documents are ranked),
    so the same citations in another order are other evidence."""
    obs = handoff_obs()
    assert len(obs.citations) > 1
    q, trace = built(obs, local_mlflow)
    reordered = obs.model_copy(update={"citations": list(reversed(obs.citations))})
    assert in_sync(trace, obs, q) and not in_sync(trace, reordered, q)


def test_wi_m2_23_a_handoff_span_only_with_a_handoff(local_mlflow):
    with_handoff = handoff_obs()
    _, trace = built(with_handoff, local_mlflow)
    assert [s.name for s in trace.data.spans if s.span_type == "AGENT"] == ["handoff"]
    _, trace = built(with_handoff.model_copy(update={"handoff": None}), local_mlflow)
    assert [s for s in trace.data.spans if s.span_type == "AGENT"] == []


def test_wi_m2_23_one_poll_span_per_distinct_step(local_mlflow):
    obs = handoff_obs()
    steps = [*obs.progress_steps, obs.progress_steps[0].model_copy(update={"poll_index": 7})]  # the same text again
    _, trace = built(obs.model_copy(update={"progress_steps": steps}), local_mlflow)
    assert sorted(s.name for s in trace.data.spans if s.name.startswith("poll.")) == ["poll.2", "poll.5"]


def test_wi_m2_23_citations_are_documents_in_the_only_retriever_span(local_mlflow):
    obs = handoff_obs()
    _, trace = built(obs, local_mlflow)
    retrievers = [s for s in trace.data.spans if s.span_type == "RETRIEVER"]
    assert [s.name for s in retrievers] == ["citations"]
    assert retrievers[0].outputs == [
        {"page_content": "Revenue", "id": "00000000-0000-4000-8000-000000000101",
         "metadata": {"doc_uri": obs.citations[0].url, "kind": "page"}},
        {"page_content": "Sales agent", "id": "0123456789abcdef0123456789abcdef",
         "metadata": {"doc_uri": obs.citations[1].url, "kind": "agent"}},
    ]  # no updated_at: the observation doesn't hold one
    _, empty = built(obs.model_copy(update={"citations": []}), local_mlflow)
    assert [(s.name, s.outputs) for s in empty.data.spans if s.span_type == "RETRIEVER"] == [("citations", [])]


# --- AC-WI-M2-23.3: tags, metadata and recorded times -----------------------------------


def test_wi_m2_23_tags_metadata_and_recorded_times(local_mlflow):
    obs = handoff_obs().model_copy(update={"persona": "finance_lead"})  # The tag is the asker's, from the observation
    q = question_for(obs, persona="finance_lead")
    trace = mlflow.get_trace(build_trace(obs, q, trace_run(local_mlflow)))
    tags = {k: v for k, v in trace.info.tags.items() if k.startswith("g1e.")}
    assert tags == {"g1e.run_id": RUN_ID, "g1e.question_id": "q-net-revenue-last-q", "g1e.repeat": "2",
                    "g1e.scope": "airline", "g1e.persona": "finance_lead", "g1e.set_kind": "target",
                    "g1e.target": "genie_one_mcp", "g1e.status": "completed",
                    "g1e.agent.0123456789abcdef0123456789abcdef": "true",
                    "g1e.observation_schema_version": "1"}
    assert trace.info.trace_metadata.get("mlflow.modelId") == MODEL_ID
    assert "mlflow.trace.session" not in trace.info.trace_metadata
    assert "mlflow.trace.session" not in trace.info.tags
    assert {(s.start_time_ns, s.end_time_ns) for s in trace.data.spans} == {(ns(obs.asked_at), ns(obs.completed_at))}


def test_wi_m2_23_no_snapshot_means_no_model_link(local_mlflow):
    _, trace = built(handoff_obs(), local_mlflow, model_id=None)
    assert "mlflow.modelId" not in trace.info.trace_metadata


# --- the conventions' amended steps (package/mlflow_conventions.yaml trace) -----------

SOURCE_RUN = "0f1e2d3c4b5a69788796a5b4c3d2e1f0"
APP_ID = "6f1d2c3b-4a5e-4f60-8b7a-9c0d1e2f3a4b"


def _linked(experiment_id: str, **kw) -> TraceRun:
    return TraceRun(run_id=RUN_ID, scope="airline", set_kind="target", experiment_id=experiment_id, model_id=MODEL_ID,
                    source_run=SOURCE_RUN, user=APP_ID, **kw)


def test_wi_m2_23_the_trace_names_its_mlflow_run_and_asking_identity(local_mlflow):
    obs = handoff_obs()
    trace = mlflow.get_trace(build_trace(obs, question_for(obs), _linked(local_mlflow)))
    meta = trace.info.trace_metadata
    assert (meta.get("mlflow.sourceRun"), meta.get("mlflow.trace.user"), meta.get("mlflow.modelId")) == (
        SOURCE_RUN, APP_ID, MODEL_ID)
    assert "mlflow.trace.session" not in meta


def test_wi_m2_23_an_unknown_run_or_identity_is_left_out_never_guessed(local_mlflow):
    _, trace = built(handoff_obs(), local_mlflow)
    meta = trace.info.trace_metadata
    assert meta.get("mlflow.trace.user") != handoff_obs().identity  # the observation's identity isn't copied in
    assert "mlflow.trace.user" not in meta or meta["mlflow.trace.user"] == ""
    assert meta.get("mlflow.sourceRun") in (None, "")  # nothing of ours set: MLflow's own default, if any


def test_wi_m2_23_one_tag_per_agent_cited_or_handed_off_to(local_mlflow):
    other = "fedcba9876543210FEDCBA9876543210"
    obs = handoff_obs()
    obs = obs.model_copy(update={"handoff": obs.handoff.model_copy(update={"agent_id": other})})
    trace = mlflow.get_trace(build_trace(obs, question_for(obs), _linked(local_mlflow)))
    agents = sorted(k for k in trace.info.tags if k.startswith("g1e.agent."))
    assert agents == ["g1e.agent.0123456789abcdef0123456789abcdef", f"g1e.agent.{other.lower()}"]
    assert {trace.info.tags[k] for k in agents} == {"true"}


@pytest.mark.parametrize("status,state", [("completed", "OK"), ("incomplete", "OK"), ("failed", "ERROR")])
def test_wi_m2_23_the_root_span_state_follows_the_observation(local_mlflow, status, state):
    obs = handoff_obs().model_copy(update={"status": status})
    trace = mlflow.get_trace(build_trace(obs, question_for(obs), _linked(local_mlflow)))
    root = next(s for s in trace.data.spans if s.parent_id is None)
    assert str(root.status.status_code).rsplit(".", 1)[-1] == state
    assert trace.info.tags["g1e.status"] == status


def test_wi_m2_23_each_search_form_of_the_conventions_finds_the_trace(local_mlflow):
    """The six filter forms package/mlflow_conventions.yaml `search` lists, on experiment storage."""
    obs = handoff_obs().model_copy(update={"repeat": 1, "status": "failed", "question_id": "q-search-forms"})
    tid = build_trace(obs, question_for(obs), _linked(local_mlflow))
    agent = "0123456789abcdef0123456789abcdef"
    forms = [
        f"tag.`g1e.run_id` = '{RUN_ID}'",
        f"tag.`g1e.run_id` = '{RUN_ID}' AND tag.`g1e.question_id` = 'q-search-forms' AND tag.`g1e.repeat` = '1'",
        f"tag.`g1e.agent.{agent}` = 'true'",
        f"metadata.`mlflow.modelId` = '{MODEL_ID}'",
        f"metadata.`mlflow.trace.user` = '{APP_ID}'",
        "tag.`g1e.target` = 'genie_one_mcp' AND tag.`g1e.status` = 'failed'",
    ]
    for form in forms:
        found = mlflow.search_traces(locations=[local_mlflow], filter_string=form, return_type="list")
        assert tid in {t.info.trace_id for t in found}, form


def _trace_count(experiment_id: str) -> int:
    return len(mlflow.search_traces(locations=[experiment_id], return_type="list"))


@pytest.mark.parametrize(
    "change",
    [
        {"completed_at": None},  # an errored repeat: the observation holds no end
        {"asked_at": datetime(2026, 11, 5, 10, 0)},  # naive: no recorded zone
        {"completed_at": datetime(2026, 11, 5, 10, 0, 38)},
        {"completed_at": datetime(2026, 11, 5, 9, 59, tzinfo=timezone.utc)},  # ends before it starts
    ],
)
def test_wi_m2_23_a_time_the_observation_doesnt_hold_is_an_error(local_mlflow, change):
    obs = handoff_obs().model_copy(update=change)
    before = _trace_count(local_mlflow)
    with pytest.raises(TraceBuildError):
        build_trace(obs, question_for(obs), trace_run(local_mlflow))
    assert _trace_count(local_mlflow) == before  # nothing started: no guessed time anywhere
    assert record_trace(obs, question_for(obs), trace_run(local_mlflow)).trace_status == "failed"


def test_wi_m2_23_an_errored_repeat_ends_its_trace_at_error_at_and_gets_one(local_mlflow):
    """observation 1.6, AC-WI-M2-23.6: an errored repeat has no completed_at but records error_at,
    so its trace is built, ok, and ends there (so a timeout keeps its Feedback)."""
    errored = [n for n in fixture_names() if load_fixture(n).get("is_error")]
    assert errored
    for name in errored:
        obs = fixture_obs(name)
        assert (obs.status, obs.completed_at) == ("error", None) and obs.error_at is not None
        assert needs_trace(obs)
        out = record_trace(obs, question_for(obs), trace_run(local_mlflow))
        assert out.trace_status == "ok" and out.trace_id
        mlflow.flush_trace_async_logging()
        root = next(s for s in mlflow.get_trace(out.trace_id).data.spans if s.parent_id is None)
        assert (root.start_time_ns, root.end_time_ns) == (ns(obs.asked_at), ns(obs.error_at))
        assert str(root.status.status_code).rsplit(".", 1)[-1] == "ERROR"


def test_wi_m2_23_an_errored_repeat_from_before_1_6_has_no_end_and_records_failed(local_mlflow):
    """Neither completed_at nor error_at (written before 1.6): never a made-up end; failed is final."""
    errored = [n for n in fixture_names() if load_fixture(n).get("is_error")]
    for name in errored:
        obs = fixture_obs(name).model_copy(update={"error_at": None})
        assert not needs_trace(obs)
        out = record_trace(obs, question_for(obs), trace_run(local_mlflow))
        assert (out.trace_id, out.trace_status) == (None, "failed")


@pytest.mark.parametrize("status", ["completed", "incomplete", "failed"])
def test_wi_m2_23_error_at_never_ends_a_repeat_that_isnt_an_error(status):
    """error_at is an error repeat's only: on any other status it ends nothing."""
    from genie_one_eval.tracing.build import end_time

    obs = handoff_obs().model_copy(update={"status": status, "completed_at": None,
                                           "error_at": datetime(2026, 11, 5, 10, 1, tzinfo=timezone.utc)})
    assert end_time(obs) is None


# --- AC-WI-M2-23.4: a tracing failure never fails a repeat -------------------------------


def _without_trace_fields(obs: Observation) -> dict:
    return obs.model_dump(exclude={"trace_id", "trace_status"})


def test_wi_m2_23_a_built_trace_sets_only_trace_id_and_status(local_mlflow):
    obs = handoff_obs()
    out = record_trace(obs, question_for(obs), trace_run(local_mlflow))
    assert out.trace_status == "ok" and out.trace_id and mlflow.get_trace(out.trace_id) is not None
    assert _without_trace_fields(out) == _without_trace_fields(obs)
    assert not needs_trace(out)


@pytest.mark.parametrize("where", ["build_trace", "start_span_no_context", "get_trace", "flush"])
def test_wi_m2_23_the_build_raising_records_failed_and_leaves_the_rest(local_mlflow, monkeypatch, where):
    obs = handoff_obs()

    def boom(*a, **k):
        raise RuntimeError("tracing down")

    if where == "build_trace":
        monkeypatch.setattr(build, "build_trace", boom)
    elif where == "start_span_no_context":
        monkeypatch.setattr(mlflow, "start_span_no_context", boom)
    elif where == "get_trace":  # the trace never lands: read back finds nothing
        monkeypatch.setattr(mlflow, "get_trace", lambda *a, **k: None)
        monkeypatch.setattr(build.time, "sleep", lambda s: None)
    else:
        monkeypatch.setattr(mlflow, "flush_trace_async_logging", boom)
    out = record_trace(obs, question_for(obs), trace_run(local_mlflow))  # never raises
    assert (out.trace_id, out.trace_status) == (None, "failed")
    assert out.status == obs.status == "completed"  # the repeat doesn't fail
    assert _without_trace_fields(out) == _without_trace_fields(obs)
    assert needs_trace(out)


def test_wi_m2_23_grade_retries_a_failed_build(local_mlflow, monkeypatch):
    obs = handoff_obs()
    with monkeypatch.context() as m:
        m.setattr(mlflow, "start_span_no_context", lambda *a, **k: (_ for _ in ()).throw(RuntimeError("down")))
        failed = record_trace(obs, question_for(obs), trace_run(local_mlflow))
    assert needs_trace(failed)
    retried = record_trace(failed, question_for(failed), trace_run(local_mlflow))
    assert (retried.trace_status, needs_trace(retried)) == ("ok", False)
    assert _without_trace_fields(retried) == _without_trace_fields(obs)


def test_wi_m2_23_no_experiment_builds_nothing(local_mlflow, monkeypatch):
    calls = []
    monkeypatch.setattr(mlflow, "start_span_no_context", lambda *a, **k: calls.append(1))
    obs = handoff_obs()
    assert record_trace(obs, question_for(obs), trace_run(None)) == obs
    assert calls == []


@pytest.mark.parametrize(
    "status, trace_id, needed",
    [("ok", "tr-1", False), ("failed", None, True), (None, None, True), ("ok", None, True), (None, "tr-1", True)],
)
def test_wi_m2_23_needs_trace_is_true_unless_ok_with_an_id(status, trace_id, needed):
    assert needs_trace(handoff_obs().model_copy(update={"trace_status": status, "trace_id": trace_id})) is needed


# --- trace review r1 #1: an observation with no end time is failed and final -------------------


def _endless():
    """An errored repeat with no recorded end: a timeout written before observation 1.6."""
    from genie_one_eval.contracts.observation import ObservationError

    return handoff_obs().model_copy(update={"status": "error", "completed_at": None, "latency_ms": None,
                                            "error": ObservationError(code="timeout", message="m", retryable=True)})


def test_wi_m2_23_an_observation_with_no_end_time_fails_once_and_is_final(local_mlflow):
    obs = _endless()
    out = record_trace(obs, question_for(obs), trace_run(local_mlflow))
    assert (out.trace_status, out.trace_id) == ("failed", None)
    assert needs_trace(out) is False  # grade doesn't retry it for ever
    assert needs_trace(obs) is False  # nor an unbuilt one: no time is ever made up


def test_wi_m2_23_an_observation_with_an_end_time_is_retried_until_ok():
    failed = handoff_obs().model_copy(update={"trace_status": "failed", "trace_id": None})
    assert needs_trace(failed) is True


def test_wi_m2_23_the_wrong_question_or_run_is_refused(local_mlflow):
    obs = handoff_obs()
    with pytest.raises(TraceBuildError):
        build_trace(obs, Question(id="q-other", question="x"), trace_run(local_mlflow))
    with pytest.raises(TraceBuildError):
        build_trace(obs, question_for(obs), TraceRun("another-run", "airline", "target", local_mlflow, None))


# --- AC-WI-M2-23.5: the builder is called only after the write, never inside targets/ ------

BUILDERS = frozenset({"build_trace", "record_trace"})
BUILD_MODULE = f"{ENGINE}.tracing.build"
# The modules that may call the builder: the module itself, and pipeline.py, which calls
# record_trace after upsert_observation in ask and retries needs_trace in grade (W-08 wires it
# and its test shows the order). targets/ may not import tracing at all.
BUILD_CALLERS = frozenset({"tracing/build.py", "pipeline.py"})


def builder_violations(rel: str, source: str) -> list[str]:
    """Every way one module could reach the trace builder or autolog, as ``<rel>:<line>: <what>``.
    Fails closed: outside BUILD_CALLERS any reference to a builder name, an import of the build
    module as a whole, a star or relative import of it, is a violation; autolog anywhere is."""
    tree = ast.parse(source)
    out: list[str] = []
    caller = rel in BUILD_CALLERS
    in_targets = rel.startswith("targets/")

    def bad(node, what):
        out.append(f"{rel}:{getattr(node, 'lineno', 0)}: {what}")

    for node in ast.walk(tree):
        name = node.id if isinstance(node, ast.Name) else node.attr if isinstance(node, ast.Attribute) else None
        if name == "autolog":
            bad(node, "autolog")
        if name in BUILDERS and not caller:
            bad(node, f"trace builder reference: {name}")
        if isinstance(node, ast.Import):
            for a in node.names:
                if in_targets and a.name.startswith(f"{ENGINE}.tracing"):
                    bad(node, f"targets/ imports {a.name}")
                elif a.name == BUILD_MODULE and not caller:
                    bad(node, f"import of the build module: {a.name}")
        elif isinstance(node, ast.ImportFrom):
            module = node.module or ""
            names = {a.name for a in node.names} | {a.asname for a in node.names if a.asname}
            if "autolog" in names:
                bad(node, "autolog import")
            if node.level and not caller and (module.split(".")[-1] == "build" or "build" in names or "*" in names
                                              or names & BUILDERS):
                bad(node, f"relative import near the build module: {module}")
            if in_targets and (module.startswith(f"{ENGINE}.tracing") or (node.level and "tracing" in module.split("."))):
                bad(node, f"targets/ imports from {module or '.'}")
            if not caller and ((module == BUILD_MODULE and ("*" in names or names & BUILDERS))
                               or (module == f"{ENGINE}.tracing" and "build" in names)):
                bad(node, f"from {module} import {', '.join(sorted(names))}")
    return sorted(set(out))


def package_builder_violations(root: Path) -> list[str]:
    package = root / ENGINE
    hits: list[str] = []
    for path in sorted(package.rglob("*.py")):
        hits += builder_violations(path.relative_to(package).as_posix(), path.read_text())
    return sorted(set(hits))


def test_wi_m2_23_the_builder_is_never_reached_from_targets_and_nothing_autologs():
    assert package_builder_violations(ENGINE_SRC.parent) == []


BUILDER_PLANTS = [
    ("targets/planted.py", "from genie_one_eval.tracing.build import record_trace\n"),
    ("targets/planted.py", "from genie_one_eval.tracing.build import build_trace as b\n"),
    ("targets/planted.py", "from genie_one_eval.tracing.build import *\n"),
    ("targets/planted.py", "import genie_one_eval.tracing.build\n"),
    ("targets/planted.py", "from genie_one_eval.tracing import build\n"),
    ("targets/planted.py", "from genie_one_eval.tracing.build import needs_trace\n"),  # targets/: no tracing at all
    ("targets/planted.py", "from ..tracing import build\n"),
    ("targets/planted.py", "from ..tracing.build import record_trace\n"),
    ("targets/planted.py", "def f(m, o):\n    return m.record_trace(o)\n"),  # reached through any object
    ("targets/genie_one_mcp.py", "def f(b, o):\n    return b.build_trace(o, None, None)\n"),
    ("store/planted.py", "from genie_one_eval.tracing.build import record_trace\n"),  # not a caller either
    ("scorers/planted.py", "import genie_one_eval.tracing.build\n"),
    ("scorers/planted.py", "from genie_one_eval.tracing import build\n"),
    # autolog of the MCP client, or anything else, anywhere
    ("targets/planted.py", "import mlflow\nmlflow.autolog()\n"),
    ("pipeline.py", "import mlflow\nmlflow.openai.autolog()\n"),
    ("tracing/build.py", "from mlflow import autolog\n"),
    ("scorers/planted.py", "def f(m):\n    m.httpx.autolog(disable=False)\n"),
]


@pytest.mark.parametrize("rel, code", BUILDER_PLANTS)
def test_wi_m2_23_each_plant_reaching_the_builder_or_autolog_fails(tmp_path, rel, code):
    assert package_builder_violations(_plant(tmp_path, f"{ENGINE}/{rel}", code)), code


@pytest.mark.parametrize(
    "rel, code",
    [
        ("pipeline.py", "from genie_one_eval.tracing.build import TraceRun, needs_trace, record_trace\n"),
        ("tracing/build.py", "def record_trace(o):\n    return build_trace(o)\n"),
        ("scorers/run.py", "from genie_one_eval.tracing.build import load_traces\n"),
        ("scorers/planted.py", "from genie_one_eval.tracing.build import needs_trace\n"),
    ],
)
def test_wi_m2_23_the_callers_and_other_names_pass(tmp_path, rel, code):
    assert package_builder_violations(_plant(tmp_path, f"{ENGINE}/{rel}", code)) == []


def test_wi_m2_23_the_read_back_retry_schedule_is_the_production_one(local_mlflow, monkeypatch):
    """SPK-05 pin: a trace not yet readable is read again after 0.5 s, then 1.0 s, and then fails. The rest of the
    unit suite runs with zero waits (conftest), so this is the one test that sees the production schedule."""
    assert build.READ_BACK_DELAYS_DEFAULT == (0.5, 1.0)
    monkeypatch.setattr(build, "READ_BACK_DELAYS", build.READ_BACK_DELAYS_DEFAULT)
    waits = []
    monkeypatch.setattr(build.time, "sleep", waits.append)
    monkeypatch.setattr(mlflow, "get_trace", lambda *a, **k: None)
    obs = handoff_obs()
    with pytest.raises(build.TraceBuildError):
        build_trace(obs, question_for(obs), trace_run(local_mlflow))
    assert waits == [0.5, 1.0]
