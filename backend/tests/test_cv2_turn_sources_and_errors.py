"""CV2. A conversation saved from Chat holds no
expectations of its own; each turn holds its own. Before the fix the question's sources block read the item's empty
expected sources (expected [] cited [] per_repeat [], not_evaluable) while the turn's citation_match read the turn's
and failed; and a turn's errored answer carried no reason at all. Now:

1. Each turn's sources are its own check, by QuestionSources' one rule (ConversationTurn.sources); the question's block
   reads its turns, naming the turn its lists show (QuestionSources.turn). A single question's block is unchanged.
2. A turn's errored answer says why, with a single question's repeat's own field (ObservationError).

The rig's fake warehouse with the contract's tables; synthetic rows."""

from __future__ import annotations

import json

from backend.services import genie_one_eval_results as results
from backend.services.genie_one_eval_settings import load_settings
from backend.tests._g1e_fakes import RUN_A, contract, g1e, validate_against  # noqa: F401 (the fixture)
from backend.tests._g1e_m2_fixtures import insert_run

AGENT = {"kind": "agent", "ref": "00000000000040008000000000000c02", "name": "Synthetic flights agent"}
TURNS = [{"turn": 1, "question": "Busiest route?", "expected_answer": "JFK to LAX.", "expected_facts": [],
          "expected_sources": [AGENT]},
         {"turn": 2, "question": "And its load?", "expected_answer": "About 90%.", "expected_facts": [],
          "expected_sources": [AGENT]}]
QUERY_RESULT = {"kind": "query_result", "ref": "23633c", "label": "Query Result", "url": "https://workspace.example.com/q"}
AGENT_CITED = {"kind": "agent", "ref": AGENT["ref"], "label": "Flights", "url": "https://workspace.example.com/genie"}
TIMEOUT = {"code": "timeout", "message": "the ask timed out", "retryable": True}


def _score(qid, check, outcome, *, turn=None, repeat=0, reason=None, evidence=None):
    return dict(run_id=RUN_A, question_id=qid, repeat=repeat, check_id=check, outcome=outcome, reason=reason,
                grader_kind="exact", probability=None, grader_ref=None,
                evidence_json=json.dumps(evidence) if evidence is not None else None, trace_id=None,
                persona="base", turn=turn)


def _answer(turn, repeat, *, citations=(), error=None):
    doc = {"schema_version": 1, "run_id": RUN_A, "question_id": "c1", "repeat": repeat, "turn": turn,
           "status": "error" if error else "completed", "final_answer": None if error else f"Answer {turn}.{repeat}",
           "citations": list(citations)}
    if error:
        doc["error"] = error
    return json.dumps(doc)


def _seed(g1e):  # noqa: F811
    wh = g1e.warehouse
    wh.create_contract_tables()
    insert_run(wh, RUN_A)
    wh.insert("questions", run_id=RUN_A, question_id="q1", kind="target", question="Single?", persona="default",
              expectations_json=json.dumps({"schema_version": 1, "expected_answer": "3.9M",
                                            "expected_sources": [AGENT]}))
    wh.insert("questions", run_id=RUN_A, question_id="c1", kind="conversation", question="Busiest route?",
              persona="default", expectations_json=json.dumps({"schema_version": 1, "turns": TURNS}))
    for row in (_score("c1", "citation_match", "fail", turn=1, reason="expected_source_not_cited"),
                *(_score("c1", "citation_match", "fail", turn=1, repeat=r, reason="expected_source_not_cited")
                  for r in (1, 2)),
                _score("c1", "citation_match", "not_evaluable", turn=2, repeat=1, reason="repeat_error"),
                _score("c1", "citation_match", "pass", turn=2, repeat=2),
                _score("c1", "conversation", "fail", reason="wrong_turn",
                       evidence={"graded_turns": [1, 2], "wrong_turns": [1], "turn_errored": []})):
        wh.insert("scores", **row)
    for turn, repeat, kw in ((1, 1, {"citations": [QUERY_RESULT]}), (1, 2, {"citations": [QUERY_RESULT]}),
                             (2, 1, {"error": TIMEOUT}), (2, 2, {"citations": [AGENT_CITED]})):
        wh.insert("observations", run_id=RUN_A, question_id="c1", repeat=repeat,
                  status="error" if kw.get("error") else "completed", latency_ms=900,
                  observation=_answer(turn, repeat, **kw), created_at="2026-12-11T10:00:00+00:00", persona="base",
                  turn=turn)


def _refs(items):
    return [(i.kind, i.ref) for i in items]


def test_cv2_each_turns_sources_read_the_turns_own_expected_sources(g1e):  # noqa: F811
    _seed(g1e)
    one, two = results.question_detail(load_settings(), RUN_A, "c1").turns
    assert one.sources.outcome == "fail" and one.sources.turn is None
    assert _refs(one.sources.expected) == [("agent", AGENT["ref"])] == _refs(one.sources.missing)
    assert [(r.repeat, r.outcome) for r in one.sources.per_repeat] == [(1, "fail"), (2, "fail")]
    assert one.sources.expected[0].name == AGENT["name"]
    # turn 2: repeat 1 errored (no sources of its own), repeat 2 cited the agent
    assert two.sources.outcome == "pass" and [(r.repeat, r.outcome) for r in two.sources.per_repeat] == [(2, "pass")]


def test_cv2_a_conversations_question_sources_read_its_turns_naming_the_turn_shown(g1e):  # noqa: F811
    _seed(g1e)
    detail = results.question_detail(load_settings(), RUN_A, "c1")
    shown = detail.sources
    assert (shown.outcome, shown.turn, shown.repeat) == ("fail", 1, 1)
    assert _refs(shown.expected) == [("agent", AGENT["ref"])] == _refs(shown.missing)
    assert [r.repeat for r in shown.per_repeat] == [1, 2]
    validate_against(contract("api/openapi.yaml"), "QuestionDetail", json.loads(detail.model_dump_json()))


def test_cv2_a_single_questions_sources_are_unchanged_and_name_no_turn(g1e):  # noqa: F811
    _seed(g1e)
    detail = results.question_detail(load_settings(), RUN_A, "q1")
    assert detail.turns is None and detail.sources.turn is None
    assert _refs(detail.sources.expected) == [("agent", AGENT["ref"])]


def test_cv2_a_turns_errored_answer_says_why_with_a_single_repeats_error_field(g1e):  # noqa: F811
    _seed(g1e)
    detail = results.question_detail(load_settings(), RUN_A, "c1")
    errored, answered = detail.turns[1].repeats
    assert errored.status == "error" and errored.error is not None
    assert (errored.error.code, errored.error.message, errored.error.retryable) == ("timeout", "the ask timed out", True)
    assert answered.error is None and detail.turns[0].repeats[0].error is None
    validate_against(contract("api/openapi.yaml"), "QuestionDetail", json.loads(detail.model_dump_json()))


def test_cv2_a_redacted_conversation_withholds_each_turns_sources(g1e, monkeypatch):  # noqa: F811
    from backend.services import genie_one_eval_redaction as redaction

    _seed(g1e)
    detail = results.question_detail(load_settings(), RUN_A, "c1")
    monkeypatch.setattr(redaction, "_owner_view", lambda *a: (False, False))
    monkeypatch.setattr(redaction, "viewer_can_read", lambda kind, ref: kind != "agent")
    shown = redaction.Redactor(load_settings(), RUN_A, None).question_detail(detail)
    assert shown.redaction is not None and shown.sources is None
    assert all(t.sources is None for t in shown.turns)
