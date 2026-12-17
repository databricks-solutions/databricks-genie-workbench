"""Synthetic end-to-end evidence only. No tracking server, warehouse, or output files."""

import copy
import io
import json
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import patch
from uuid import UUID

import pytest
from genie_one_eval.attribution.combine import combine
from genie_one_eval.contracts import mlflow_conventions as mc
from genie_one_eval.contracts.observation import Observation
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.contracts.score import Score
from genie_one_eval.rules.published_results import build_publication
from genie_one_eval.scorers import feedback
from genie_one_eval.scorers.prompts import GROUNDEDNESS
from genie_one_eval.store.writer import StoreWriter
from genie_one_eval.tracing import build
from genie_one_eval.tracing import unified_trace as ut
from hypothesis import given, settings
from hypothesis import strategies as st
from mlflow.tracing.constant import AssessmentMetadataKey

NOW = datetime(2026, 1, 1, tzinfo=UTC)
RUN = str(UUID(int=1, version=4))
GROUP = {
    "group_id": "synthetic-group",
    "group_name": "Synthetic base",
    "source": "chosen",
}
QUESTION = {
    "run_id": RUN,
    "question_id": "q",
    "question": "Synthetic question?",
    "kind": "target",
    "persona": "default",
    "expectations_json": '{"reference_sql":"select 1"}',
}


def _uc(repeat, sql):
    shared = {
        "service_name": "data-rooms",
        "trace_id": f"uc-{repeat}",
        "conversation": f"conv-{repeat}",
        "response_id": f"resp-{repeat}",
        "requester": GROUP["group_id"],
        "status_code": "STATUS_CODE_OK",
        "start_time_unix_nano": str(1_000_000_000),
        "end_time_unix_nano": str(1_100_000_000),
        "payload_truncated": None,
    }
    return [
        dict(
            shared,
            name="invoke_agent GenieOne",
            span_id="root",
            _is_root="1",
            parent_span_id=None,
            genie_status="completed",
        ),
        dict(
            shared,
            name="execute_tool lookup",
            span_id="tool",
            _is_root="0",
            parent_span_id="root",
            tool_name="lookup",
        ),
        dict(
            shared,
            name="execute_tool execute_sql_query",
            span_id="sql",
            _is_root="0",
            parent_span_id="tool",
            tool_name="execute_sql_query",
            arguments=json.dumps({"query": sql}),
        ),
    ]


def _trace(obs, rows):
    q = Question.model_construct(id=obs.question_id, question=QUESTION["question"])
    run = build.TraceRun(RUN, "demo", "target", "experiment", None, source_run="ml-run")
    with patch.object(build, "result_rows_on", return_value=False):
        evidence = build._evidence_rows(obs, q)
    spans = [
        {
            "trace_id": obs.trace_id,
            "span_id": str(i),
            "parent_id": "0" if i else None,
            "name": name,
            "span_type": kind,
            "inputs": inputs,
            "outputs": outputs,
            "attributes": attributes,
        }
        for i, (name, kind, inputs, outputs, attributes) in enumerate(evidence)
    ]
    assessments = []
    for row in feedback.feedback_rows(rows):
        item = feedback.feedback_for(
            row, "evaluation", "synthetic-model"
        ).to_dictionary()
        item.update(trace_id=obs.trace_id)
        item["metadata"][AssessmentMetadataKey.SOURCE_RUN_ID] = "ml-run"
        if row.grader_kind == "ai":
            item["metadata"][mc.VERDICT] = row.outcome
        assessments.append(item)
    return {
        "trace_id": obs.trace_id,
        "state": "OK",
        "tags": {mc.tag_text(k): v for k, v in build.trace_tags(obs, q, run).items()},
        "metadata": {mc.SOURCE_RUN: "ml-run"},
        "spans": spans,
        "assessments": assessments,
    }


def _publish(snapshot):
    candidate = build_publication(
        run=snapshot["run"],
        questions=snapshot["questions"],
        scores=snapshot["scores"],
        observations=snapshot["observations"],
        diagnoses=[],
        recommendations=[],
        status=snapshot["run"]["status"],
        published_at=NOW,
    )
    snapshot["run"].update(
        publication_id=candidate.publication_id,
        publication_meta_json=candidate.meta_json,
    )
    snapshot["question_results"] = list(candidate.question_rows)
    snapshot["measure_results"] = list(candidate.measure_rows)
    (decision,) = candidate.question_rows
    snapshot["details"][0].update(
        publication={
            "source": "published",
            "publication_id": candidate.publication_id,
            "policy_version": candidate.policy_version,
        },
        answer_outcome=decision["answer_outcome"],
        outcome=decision["all_checks_outcome"],
    )


def _snapshot(*, sql="select 1", handoff=False):
    run = {
        "run_id": RUN,
        "scope": "demo",
        "repeats": 2,
        "status": "succeeded",
        "eval_identity": "group",
        "mlflow_run_id": "ml-run",
        "question_set_version": "a" * 64,
        "publication_required_version": 2,
        "config_json": json.dumps(
            {
                "eval_principal": GROUP["group_id"],
                "eval_principal_name": GROUP["group_name"],
                "asking_groups": [GROUP],
            }
        ),
    }
    detail = {
        "run_id": RUN,
        "question_id": "q",
        "question": QUESTION["question"],
        "kind": QUESTION["kind"],
        "persona": "default",
        "repeats": [],
    }
    snapshot = {
        "complete": True,
        "run": run,
        "evaluation_id": "evaluation",
        "grader_model": "synthetic-model",
        "questions": [dict(QUESTION)],
        "asks": [],
        "observations": [],
        "uc_spans": [],
        "traces": [],
        "details": [detail],
        "diagnoses": [],
        "recommendations": [],
    }
    scores = []
    for repeat in (1, 2):
        spans = _uc(repeat, sql)
        items = [{"item_id": "i", "sql": sql}]
        agent = None
        if handoff:
            agent = {
                "status": "matched",
                "agent_id": "agent",
                "agent_conversation_id": f"agent-conv-{repeat}",
                "message_id": f"message-{repeat}",
                "question_as_handed_off": "Agent question?",
                "sql": "select 2",
                "statement_id": f"statement-{repeat}",
            }
            items.append(
                {
                    "item_id": "handoff-1",
                    "source": "handoff",
                    "sql": agent["sql"],
                    "statement_id": agent["statement_id"],
                }
            )
            spans.append(
                dict(
                    spans[1],
                    name="execute_tool ask_genie_space",
                    tool_name="ask_genie_space",
                    span_id="agent",
                    arguments='{"space_id":"agent","question":"Agent question?"}',
                )
            )
        snapshot["uc_spans"].extend(spans)
        ask = {
            "run_id": RUN,
            "question_id": "q",
            "repeat": repeat,
            "persona": "base",
            "turn": None,
            "identity": GROUP["group_id"],
            "run_as": GROUP["group_name"],
            "conversation_id": f"conv-{repeat}",
            "response_id": f"resp-{repeat}",
        }
        snapshot["asks"].append(ask)
        obs = Observation(
            **ask,
            status="completed",
            asked_at=NOW,
            completed_at=NOW,
            polls=1,
            query_items=items,
            handoff=agent,
            final_answer="Synthetic answer",
            trace_id=f"trace:/synthetic.demo.traces/{repeat:032x}",
            trace_status="ok",
        )
        reader = ut.FakeUnifiedTrace([ut._span(s) for s in spans])
        (obs,) = ut.fill_trace([obs], reader, eval_identity="evaluator", now=NOW)
        snapshot["observations"].append(
            {
                "run_id": RUN,
                "question_id": "q",
                "repeat": repeat,
                "persona": "base",
                "turn": None,
                "run_as": obs.run_as,
                "status": "completed",
                "observation": obs.to_json(),
            }
        )
        common = {
            "run_id": RUN,
            "question_id": "q",
            "repeat": repeat,
            "persona": "base",
        }
        rows = [
            Score(
                **common,
                check_id="rows_match",
                outcome="pass",
                grader_ref="exact.rows_match@1",
                trace_id=obs.trace_id,
            ),
            Score(
                **common,
                check_id="reference_wrong",
                outcome="not_evaluable",
                reason="rows_matched",
                grader_kind="ai",
                grader_ref="reference_wrong@5",
            ),
            Score(
                **common,
                check_id="groundedness",
                outcome="fail",
                grader_kind="ai",
                grader_ref=GROUNDEDNESS.ref,
                evidence={"verdict": "fail", "prompt_hash": GROUNDEDNESS.sha256},
                trace_id=obs.trace_id,
            ),
        ]
        scores.extend(rows)
        snapshot["traces"].append(_trace(obs, rows))
        detail["repeats"].append(
            {
                "repeat": repeat,
                "status": "completed",
                "observed": True,
                "trace_id": obs.trace_id,
                "trace_status": "ok",
                "final_answer": obs.final_answer,
                "scores": [s.model_dump() for s in rows],
            }
        )
    combined = combine(scores)
    detail["checks"] = [
        {"check_id": s.check_id, "outcome": s.outcome, "reason": s.reason}
        for s in combined
    ]
    snapshot["scores"] = [s.model_dump() for s in [*scores, *combined]]
    _publish(snapshot)
    return snapshot


def _qualify(snapshot):
    from scripts.genie_one_eval_trace_qualification import qualify

    return qualify(snapshot)


def _doc(snapshot, **changes):
    row = snapshot["observations"][0]
    row["observation"] = json.dumps({**json.loads(row["observation"]), **changes})


def test_projection_contract():
    from scripts import genie_one_eval_trace_qualification as check

    assert check.TURN_SERVICES == ut.TURN_SERVICES
    assert check.ROOT_NAMES == ut.ROOT_NAMES
    assert check.MAX_TOOL_SPANS == ut.MAX_TOOL_SPANS
    assert check.DEFERRED == feedback.DEFERRED
    assert check.ASSESSMENT_RUN == AssessmentMetadataKey.SOURCE_RUN_ID


@pytest.mark.parametrize("handoff", [False, True])
def test_lead_can_project_an_already_loaded_trace_without_serializing_raw_feedback(
    handoff,
):
    from scripts.genie_one_eval_trace_qualification import project_trace

    data = _snapshot(handoff=handoff)
    t = data["traces"][0]
    info = SimpleNamespace(
        trace_id=t["trace_id"],
        state=t["state"],
        tags=t["tags"],
        trace_metadata=t["metadata"],
        assessments=[
            SimpleNamespace(
                to_dictionary=lambda a=a: {**a, "rationale": "private-note"}
            )
            for a in t["assessments"]
        ],
    )
    trace = SimpleNamespace(
        info=info,
        data=SimpleNamespace(spans=[SimpleNamespace(**s) for s in t["spans"]]),
    )
    data["traces"][0] = project_trace(trace)
    assert "private-note" not in repr(data["traces"][0])
    assert _qualify(data)["qualified"]
    assert [
        s["attributes"]["statement_id"]
        for s in data["traces"][0]["spans"]
        if s["name"] in (mc.SPAN_HANDOFF, "sql.handoff-1")
    ] == (["statement-1", "statement-1"] if handoff else [])
    trace.data.spans[-1].trace_id = data["traces"][1]["trace_id"]
    data["traces"][0] = project_trace(trace)
    assert _qualify(data)["reason"] == "mlflow_trace"


def test_exact_chain_keeps_answer_distinct_from_all_checks_and_excludes_deferred_feedback():
    data = _snapshot()
    decision = data["question_results"][0]
    assert (
        decision["answer_outcome"] == "pass"
        and decision["all_checks_outcome"] == "fail"
    )
    before = copy.deepcopy(data)
    assert _qualify(data) == {
        "qualified": True,
        "reason": None,
        "questions": 1,
        "attempts": 2,
        "children": 4,
        "assessments": 4,
    }
    assert data == before


def test_warehouse_serialized_scores_and_uc_json_text_are_supported():
    data = _snapshot(handoff=True)
    data["scores"] = [
        StoreWriter._score_row(Score.model_validate(row)) for row in data["scores"]
    ]
    for trace in data["traces"]:
        for span in trace["spans"]:
            for key in ("inputs", "outputs"):
                span[key] = json.dumps(span[key])
            if span["name"] == "sql.i":
                span["attributes"]["statement_id"] = "null"
    assert _qualify(data)["qualified"]


# No deadline: the check is about join keys, not speed; the full suite's load once took 329 ms.
@settings(deadline=None)
@given(st.permutations(range(6)), st.integers(min_value=0, max_value=10**18))
def test_permutations_and_clock_are_not_join_keys(order, clock):
    data = _snapshot()
    data["uc_spans"] = [
        dict(
            data["uc_spans"][i],
            start_time_unix_nano=str(clock),
            end_time_unix_nano=str(clock + 100000000),
        )
        for i in order
    ]
    data["traces"].reverse()
    data["observations"].reverse()
    data["scores"].reverse()
    data["details"][0]["repeats"].reverse()
    assert _qualify(data)["qualified"]


def test_pending_arrival_is_not_a_join_and_retry_needs_the_actual_turn_and_updated_observation():
    data = _snapshot()
    data["trace_arrival"] = {
        "turn_seen": True,
        "observed_at": NOW.isoformat(),
        "readable": True,
    }
    rows = data["uc_spans"]
    data["uc_spans"] = [
        dict(rows[0], service_name=ut.GATEWAY_SERVICE, name="execute_tool genie_ask")
    ]
    assert _qualify(data)["reason"] == "turn_missing"
    data["uc_spans"] = rows
    old = data["observations"][0]["observation"]
    _doc(data, trace={"join_status": "pending"})
    assert _qualify(data)["reason"] == "turn_pending"
    data["observations"][0]["observation"] = old
    assert _qualify(data)["qualified"]


def test_a_different_response_in_the_same_conversation_is_not_a_second_match():
    data = _snapshot()
    data["uc_spans"].append(
        dict(data["uc_spans"][0], trace_id="another", response_id="different")
    )
    assert _qualify(data)["qualified"]


@pytest.mark.parametrize(
    ("graded", "actual"),
    [
        ("select 'A'", "select 'a'"),
        ("select 'a  b'", "select 'a b'"),
        ("select 'a''B'", "select 'a''b'"),
        ("select 'ß'", "select 'ss'"),
    ],
)
def test_uc_sql_cannot_fold_literals(graded, actual):
    data = _snapshot(sql=graded)
    assert _qualify(data)["qualified"]
    data["uc_spans"][2]["arguments"] = json.dumps({"query": actual})
    assert _qualify(data)["reason"] == "children"


@pytest.mark.parametrize(
    ("name", "section", "key"),
    [
        ("sql.i", "attributes", "statement_id"),
        ("sql.handoff-1", "attributes", "statement_id"),
        (mc.SPAN_HANDOFF, "attributes", "statement_id"),
        (mc.SPAN_HANDOFF, "attributes", "agent_id"),
        (mc.SPAN_HANDOFF, "outputs", "agent_conversation_id"),
        (mc.SPAN_HANDOFF, "outputs", "message_id"),
    ],
)
@pytest.mark.parametrize("missing", [False, True])
def test_mlflow_statement_and_handoff_ids_must_match(name, section, key, missing):
    data = _snapshot(handoff=True)
    assert _qualify(data)["qualified"]
    span = next(s for s in data["traces"][0]["spans"] if s["name"] == name)
    if missing:
        del span[section][key]
    else:
        span[section][key] = "wrong"
    assert _qualify(data)["reason"] == "mlflow_trace"


def test_missing_observation_statement_field_is_not_an_explicit_null():
    data = _snapshot()
    doc = json.loads(data["observations"][0]["observation"])
    del doc["query_items"][0]["statement_id"]
    _doc(data, **doc)
    _publish(data)
    assert _qualify(data)["reason"] == "mlflow_trace"


@pytest.mark.parametrize(
    "field", ["agent_conversation_id", "message_id", "statement_id"]
)
def test_matching_null_handoff_ids_are_not_evidence(field):
    data = _snapshot(handoff=True)
    doc = json.loads(data["observations"][0]["observation"])
    doc["handoff"][field] = None
    if field == "statement_id":
        doc["query_items"][1][field] = None
    _doc(data, **doc)
    for span in data["traces"][0]["spans"]:
        if span["name"] == mc.SPAN_HANDOFF:
            span["attributes" if field == "statement_id" else "outputs"][field] = None
        if span["name"] == "sql.handoff-1" and field == "statement_id":
            span["attributes"][field] = None
    _publish(data)
    assert _qualify(data)["reason"] == "mlflow_trace"


def test_handoff_statement_must_identify_its_sql_even_when_spans_match_individually():
    data = _snapshot(handoff=True)
    doc = json.loads(data["observations"][0]["observation"])
    doc["handoff"]["statement_id"] = "unrelated"
    _doc(data, **doc)
    span = next(s for s in data["traces"][0]["spans"] if s["name"] == mc.SPAN_HANDOFF)
    span["attributes"]["statement_id"] = "unrelated"
    _publish(data)
    assert _qualify(data)["reason"] == "mlflow_trace"


def test_uc_agent_id_must_match_exactly():
    data = _snapshot(handoff=True)
    data["uc_spans"][3]["arguments"] = (
        '{"space_id":"AGENT","question":"Agent question?"}'
    )
    assert _qualify(data)["reason"] == "children"


def test_unanimously_stale_feedback_is_not_the_grade_time_evaluation():
    data = _snapshot()
    for trace in data["traces"]:
        for entry in trace["assessments"]:
            entry["metadata"][mc.EVALUATION_ID] = "stale"
    assert _qualify(data)["reason"] == "assessment"


@pytest.mark.parametrize("count", [1, 2])
def test_wrong_ai_model_is_not_the_configured_grader(count):
    data = _snapshot()
    for trace in data["traces"][:count]:
        trace["assessments"][1]["metadata"][mc.GRADER_MODEL] = "wrong"
    assert _qualify(data)["reason"] == "assessment"


@pytest.mark.parametrize("field", ["evaluation_id", "grader_model"])
@pytest.mark.parametrize("value", [None, "", "unknown", "different"])
def test_grade_time_inputs_are_required_and_independent(field, value):
    data = _snapshot()
    if value is None:
        del data[field]
    else:
        data[field] = value
    assert _qualify(data)["reason"] == "assessment"


def test_exact_only_feedback_does_not_require_an_ai_model():
    data = _snapshot()
    del data["grader_model"]
    data["scores"] = [s for s in data["scores"] if s["check_id"] == "rows_match"]
    detail = data["details"][0]
    detail["checks"] = [c for c in detail["checks"] if c["check_id"] == "rows_match"]
    for trace, view in zip(data["traces"], detail["repeats"], strict=True):
        trace["assessments"] = trace["assessments"][:1]
        view["scores"] = view["scores"][:1]
    _publish(data)
    assert _qualify(data)["qualified"]
    del data["evaluation_id"]
    assert _qualify(data)["reason"] == "assessment"


@pytest.mark.parametrize(
    ("change", "reason"),
    [
        (lambda d: d.update(complete=None), "read_incomplete"),
        (lambda d: d.update(complete=1), "read_incomplete"),
        (lambda d: d["run"].update(status="partial"), "run_incomplete"),
        (lambda d: d["questions"][0].update(run_id="other"), "identity"),
        (lambda d: d["questions"][0].update(kind="unknown"), "identity"),
        (lambda d: d["asks"][0].update(identity="other"), "identity"),
        (lambda d: d["asks"][0].update(turn=1), "identity"),
        (lambda d: d["asks"].pop(), "attempts"),
        (lambda d: d["observations"][0].update(persona="other"), "identity"),
        (lambda d: _doc(d, run_as="other"), "identity"),
        (lambda d: _doc(d, response_id="resp-2", conversation_id="conv-2"), "identity"),
        (lambda d: _doc(d, trace_id=d["traces"][1]["trace_id"]), "identity"),
        (lambda d: _doc(d, trace_id="not-a-trace"), "observation"),
        (lambda d: _doc(d, trace_status="failed"), "observation"),
        (lambda d: _doc(d, path_reasons=[ut.TRACE_SPAN_UNRECOGNISED]), "observation"),
        (lambda d: _doc(d, genie_one_tool_calls=[]), "children"),
        (lambda d: d["uc_spans"][0].update(response_id="resp-2"), "turn_missing"),
        (lambda d: d["uc_spans"][0].update(conversation="conv-2"), "turn_missing"),
        (
            lambda d: d["uc_spans"][0].update(genie_status="incomplete"),
            "turn_incomplete",
        ),
        (lambda d: d["uc_spans"][0].update(end_time_unix_nano=None), "turn_incomplete"),
        (lambda d: d["uc_spans"][0].update(payload_truncated="true"), "truncated"),
        (lambda d: d["uc_spans"][1].update(payload_truncated="unknown"), "truncated"),
        (
            lambda d: d["uc_spans"].append(
                dict(d["uc_spans"][0], trace_id="duplicate")
            ),
            "turn_ambiguous",
        ),
        (
            lambda d: d["uc_spans"].append(
                dict(d["uc_spans"][0], trace_id="duplicate", _is_root=0)
            ),
            "turn_ambiguous",
        ),
        (lambda d: d["uc_spans"].append(dict(d["uc_spans"][1])), "children"),
        (lambda d: d["uc_spans"][1].update(parent_span_id="missing"), "children"),
        (lambda d: d["uc_spans"][1].update(parent_span_id="sql"), "children"),
        (lambda d: d["uc_spans"][1].update(response_id="resp-2"), "children"),
        (lambda d: d["uc_spans"][1].update(requester="other"), "children"),
        (lambda d: d["uc_spans"][1].update(status_code="UNKNOWN"), "children"),
        (lambda d: d["uc_spans"][1].update(end_time_unix_nano=None), "children"),
        (
            lambda d: d["uc_spans"].append(dict(d["uc_spans"][1], trace_id="unbound")),
            "children",
        ),
        (
            lambda d: d["uc_spans"][1].update(
                name="execute_tool different", tool_name="different"
            ),
            "children",
        ),
        (
            lambda d: d["uc_spans"][2].update(arguments='{"query":"select 2"}'),
            "children",
        ),
        (lambda d: d["uc_spans"].pop(2), "children"),
        (lambda d: d["uc_spans"].__delitem__(slice(1, 3)), "children"),
        (lambda d: d["traces"].pop(), "mlflow_trace"),
        (
            lambda d: d["traces"][0]["tags"].update({mc.PERSONA: "other"}),
            "mlflow_trace",
        ),
        (lambda d: d["traces"][0]["tags"].update({mc.REPEAT: "2"}), "mlflow_trace"),
        (lambda d: d["traces"][0]["tags"].update({mc.SCOPE: "other"}), "mlflow_trace"),
        (lambda d: d["traces"][0]["tags"].update({mc.TARGET: "other"}), "mlflow_trace"),
        (
            lambda d: d["traces"][0]["tags"].update({mc.SET_KIND: "must_never_break"}),
            "mlflow_trace",
        ),
        (
            lambda d: d["traces"][0]["tags"].update(
                {mc.OBSERVATION_SCHEMA_VERSION: "2"}
            ),
            "mlflow_trace",
        ),
        (
            lambda d: d["traces"][0]["metadata"].update({mc.TRACE_SESSION: "another"}),
            "mlflow_trace",
        ),
        (
            lambda d: d["traces"][0]["metadata"].update({mc.SOURCE_RUN: "other"}),
            "mlflow_trace",
        ),
        (
            lambda d: d["traces"][0]["spans"][0]["outputs"].update(
                final_answer="other"
            ),
            "mlflow_trace",
        ),
        (lambda d: d["traces"][0]["spans"].pop(), "mlflow_trace"),
        (lambda d: d["traces"][0]["spans"].pop(1), "mlflow_trace"),
        (
            lambda d: d["traces"][0]["spans"][2]["outputs"].update(row_count=1),
            "mlflow_trace",
        ),
        (
            lambda d: d["traces"][0]["spans"][2]["attributes"].update(source="other"),
            "mlflow_trace",
        ),
        (
            lambda d: d["traces"][0]["spans"][-1]["inputs"]["call"].update(
                service="other"
            ),
            "mlflow_trace",
        ),
        (
            lambda d: d["traces"][0]["spans"].append(
                dict(d["traces"][0]["spans"][1], span_id="x")
            ),
            "mlflow_trace",
        ),
        (
            lambda d: d["scores"][0].update(trace_id=d["traces"][1]["trace_id"]),
            "score_link",
        ),
        (
            lambda d: d["scores"][-1].update(trace_id=d["traces"][0]["trace_id"]),
            "score_link",
        ),
        (lambda d: d["scores"][0].update(turn=2), "identity"),
        (lambda d: d["scores"].append(dict(d["scores"][0])), "score_link"),
        (lambda d: d["traces"][0]["assessments"].pop(), "assessment"),
        (
            lambda d: d["traces"][0]["assessments"].extend(
                d["traces"][0]["assessments"][:1]
            ),
            "assessment",
        ),
        (
            lambda d: d["traces"][0]["assessments"][0].update(
                trace_id=d["traces"][1]["trace_id"]
            ),
            "assessment",
        ),
        (
            lambda d: d["traces"][0]["assessments"][0].update(run_id="other"),
            "assessment",
        ),
        (
            lambda d: d["traces"][0]["assessments"][0]["metadata"].pop(
                AssessmentMetadataKey.SOURCE_RUN_ID
            ),
            "assessment",
        ),
        (lambda d: d["traces"][0]["assessments"][0].update(valid=False), "assessment"),
        (
            lambda d: d["traces"][0]["assessments"][0].update(overrides="other"),
            "assessment",
        ),
        (
            lambda d: d["traces"][0]["assessments"][0]["source"].update(
                source_type="HUMAN"
            ),
            "assessment",
        ),
        (
            lambda d: d["traces"][0]["assessments"][0]["feedback"].update(value="fail"),
            "assessment",
        ),
        (
            lambda d: d["traces"][0]["assessments"][0]["metadata"].update(
                {mc.EVALUATION_ID: "old"}
            ),
            "assessment",
        ),
        (
            lambda d: d["traces"][0]["assessments"][0]["metadata"].update(
                {mc.SCORER_VERSION: "9"}
            ),
            "assessment",
        ),
        (
            lambda d: d["traces"][0]["assessments"][0]["metadata"].update(
                {mc.REASON: "unknown"}
            ),
            "assessment",
        ),
        (
            lambda d: d["traces"][0]["assessments"][1]["metadata"].update(
                {mc.VERDICT: "pass"}
            ),
            "assessment",
        ),
        (
            lambda d: d["traces"][0]["assessments"][1]["metadata"].update(
                {mc.PROMPT_HASH: "b" * 64}
            ),
            "assessment",
        ),
        (lambda d: d["run"].update(publication_id=None), "publication"),
        (lambda d: d["measure_results"].pop(), "publication"),
        (
            lambda d: d["question_results"][0].update(answer_outcome="fail"),
            "publication",
        ),
        (lambda d: d["run"].update(question_set_version="b" * 64), "publication"),
        (lambda d: d["details"][0]["publication"].update(source="legacy"), "display"),
        (
            lambda d: d["details"][0]["publication"].update(publication_id="stale"),
            "display",
        ),
        (lambda d: d["details"][0].update(answer_outcome="fail"), "display"),
        (lambda d: d["details"][0].update(kind="must_never_break"), "display"),
        (
            lambda d: d["details"][0].update(access_blocked={"reason": "unknown"}),
            "display",
        ),
        (
            lambda d: d["details"][0].update(redaction={"reason": "read_check_failed"}),
            "display",
        ),
        (
            lambda d: d["details"][0]["repeats"][0].update(
                trace_id=d["traces"][1]["trace_id"]
            ),
            "display",
        ),
        (
            lambda d: d["details"][0]["repeats"][0].update(error={"code": "unproven"}),
            "display",
        ),
        (
            lambda d: d["details"][0]["repeats"][0]["scores"][0].update(
                trace_id=d["traces"][1]["trace_id"]
            ),
            "display",
        ),
        (lambda d: d["details"][0]["checks"].pop(), "display"),
    ],
)
def test_broken_edge_never_certifies_or_prints_evidence(change, reason):
    data = _snapshot()
    change(data)
    assert _qualify(data) == {
        "qualified": False,
        "reason": reason,
        "questions": None,
        "attempts": None,
        "children": None,
        "assessments": None,
    }


def test_caps_and_unbound_observation_ids_never_qualify():
    data = _snapshot()
    for n in range(ut.MAX_TOOL_SPANS - 2):
        data["uc_spans"].append(dict(data["uc_spans"][1], span_id=f"extra-{n}"))
    assert _qualify(data)["reason"] == "truncated"
    for field in ("conversation_id", "response_id"):
        data = _snapshot()
        data["asks"][0][field] = None
        _doc(data, **{field: None})
        assert _qualify(data)["reason"] == "identity"


def test_even_a_sealed_missing_attempt_cannot_pass():
    data = _snapshot()
    data["observations"].pop()
    data["asks"].pop()
    _publish(data)
    assert not _qualify(data)["qualified"]


def test_a_different_check_on_the_right_trace_cannot_substitute_for_the_published_answer():
    data = _snapshot()
    data["scores"] = [
        s for s in data["scores"] if not s["repeat"] or s["check_id"] == "groundedness"
    ]
    for trace, view in zip(data["traces"], data["details"][0]["repeats"], strict=True):
        trace["assessments"] = trace["assessments"][1:]
        view["scores"] = view["scores"][-1:]
    _publish(data)
    assert not _qualify(data)["qualified"]


def test_missing_sql_on_both_sides_is_not_proved_by_an_unrelated_tool():
    data = _snapshot()
    data["uc_spans"].pop(2)
    trace = json.loads(data["observations"][0]["observation"])["trace"]
    _doc(data, trace={**trace, "sql_attempts": []})
    assert _qualify(data)["reason"] == "children"


def test_personal_feedback_and_expectations_neither_grade_nor_disqualify_a_complete_run():
    data = _snapshot()
    for trace in data["traces"]:
        trace["assessments"].extend(
            [
                {
                    "assessment_name": mc.HUMAN_VERDICT_NAME,
                    "source": {"source_type": "HUMAN"},
                    "feedback": {"value": "wrong"},
                },
                {
                    "assessment_name": "reference_sql",
                    "expectation": {"value": "private"},
                },
            ]
        )
    assert _qualify(data)["assessments"] == 4


@pytest.mark.parametrize(
    "payload", ['{"private-question":', '{"complete":false,"complete":true}', "null"]
)
def test_cli_malformed_input_is_sanitized(payload, monkeypatch, capsys):
    from scripts.genie_one_eval_trace_qualification import main

    monkeypatch.setattr("sys.stdin", io.StringIO(payload))
    assert main() != 0
    out, err = capsys.readouterr()
    assert json.loads(out)["qualified"] is False
    assert "private-question" not in out and not err


def test_cli_one_json_object_no_sensitive_echo(monkeypatch, capsys):
    from scripts.genie_one_eval_trace_qualification import main

    data = _snapshot()
    monkeypatch.setattr("sys.stdin", io.StringIO(json.dumps(data, default=str)))
    assert main() == 0
    out, err = capsys.readouterr()
    assert json.loads(out) == _qualify(data)
    assert "Synthetic" not in out and not err
