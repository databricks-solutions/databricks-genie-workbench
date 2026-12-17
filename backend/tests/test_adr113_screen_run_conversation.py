"""increment 4 (api 1.128): a run's conversation as the Screens read it. The run detail names a
conversation's verdict (ConversationVerdict: pass, wrong_turn naming the turns, or not_evaluable with its reason), and
its question detail gives its turns, each as a single answer shows: question, outcome, checks (the turn's repeat-0
rows, read through the engine's turn_scores), each session's answer and the turn's ground truth. A single question has
neither. The rig's fake warehouse with the contract's tables; synthetic rows."""

from __future__ import annotations

import json

from backend.models import SavedGrade
from backend.services import genie_one_eval_results as results
from backend.services.genie_one_eval_settings import load_settings
from backend.tests._g1e_fakes import RUN_A, contract, g1e, validate_against  # noqa: F401 (the fixture)
from backend.tests._g1e_m2_fixtures import insert_run

TURNS = [{"turn": 1, "question": "Busiest route?", "reference_sql": "SELECT 1", "expected_answer": "JFK to LAX."},
         {"turn": 2, "question": "And its load?", "reference_sql": "SELECT 2", "expected_facts": ["\"91%\""],
          "expected_sources": [{"kind": "table_or_metric_view", "ref": "main.air.routes"}]}]


def _score(qid, check, outcome, *, turn=None, repeat=0, reason=None, evidence=None):
    return dict(run_id=RUN_A, question_id=qid, repeat=repeat, check_id=check, outcome=outcome, reason=reason,
                grader_kind="exact", probability=None, grader_ref=None,
                evidence_json=json.dumps(evidence) if evidence is not None else None, trace_id=None,
                persona="base", turn=turn)


def _answer(turn: int, text: str) -> str:
    return json.dumps({"schema_version": 1, "run_id": RUN_A, "question_id": "c1", "repeat": 1, "turn": turn,
                       "status": "completed", "final_answer": text,
                       "citations": [{"kind": "table_or_metric_view", "ref": "main.air.routes", "label": "routes",
                                      "url": "https://workspace.example.com/explore/data/main/air/routes"}]})


def _seed(g1e, *, verdict=("fail", "wrong_turn", {"graded_turns": [1, 2], "wrong_turns": [2], "turn_errored": []})):  # noqa: F811
    wh = g1e.warehouse
    wh.create_contract_tables()
    insert_run(wh, RUN_A)
    wh.insert("questions", run_id=RUN_A, question_id="q1", kind="target", question="Single?", persona="default",
              expectations_json=json.dumps({"schema_version": 1, "reference_sql": "SELECT 1"}))
    wh.insert("questions", run_id=RUN_A, question_id="c1", kind="conversation", question="Busiest route?",
              persona="default", expectations_json=json.dumps({"schema_version": 1, "turns": TURNS}))
    outcome, reason, evidence = verdict
    for row in (_score("q1", "rows_match", "pass"),
                _score("c1", "rows_match", "pass", turn=1), _score("c1", "rows_match", "pass", turn=1, repeat=1),
                _score("c1", "rows_match", "fail", turn=2), _score("c1", "facts_match", "fail", turn=2),
                _score("c1", "conversation", outcome, reason=reason, evidence=evidence)):
        wh.insert("scores", **row)
    for turn, text in ((1, "JFK to LAX, by far."), (2, "About 88%.")):
        wh.insert("observations", run_id=RUN_A, question_id="c1", repeat=1, status="completed", latency_ms=900,
                  observation=_answer(turn, text), created_at="2026-12-05T10:00:00+00:00", persona="base", turn=turn)


def test_adr113_screen_the_run_names_a_conversations_verdict_and_its_wrong_turn(g1e):  # noqa: F811
    _seed(g1e)
    detail = results.run_detail(load_settings(), RUN_A)
    by_id = {q.question_id: q for q in detail.questions}
    assert by_id["q1"].conversation is None
    c1 = by_id["c1"].conversation
    assert (c1.turns, c1.outcome, c1.reason, c1.wrong_turns) == (2, "fail", "wrong_turn", [2])
    assert by_id["c1"].kind == "target"  # Still its target set's question
    validate_against(contract("api/openapi.yaml"), "RunDetail", json.loads(detail.model_dump_json()))


def test_adr113_screen_a_conversation_not_evaluable_keeps_its_reason(g1e):  # noqa: F811
    _seed(g1e, verdict=("not_evaluable", "turn_errored", {"graded_turns": [], "wrong_turns": [], "turn_errored": [1]}))
    (c1,) = [q for q in results.run_detail(load_settings(), RUN_A).questions if q.question_id == "c1"]
    assert (c1.conversation.outcome, c1.conversation.reason, c1.conversation.wrong_turns) == ("not_evaluable", "turn_errored", [])


def test_adr113_screen_the_question_gives_each_turn_as_a_single_answer_shows(g1e):  # noqa: F811
    _seed(g1e)
    detail = results.question_detail(load_settings(), RUN_A, "c1")
    assert detail.conversation.wrong_turns == [2]
    one, two = detail.turns
    assert (one.turn, one.question, one.outcome) == (1, "Busiest route?", "pass")
    assert (two.turn, two.question, two.outcome) == (2, "And its load?", "fail")
    assert [c.check_id for c in one.checks] == ["rows_match"]  # repeat 0 only
    assert {(c.check_id, c.outcome) for c in two.checks} == {("rows_match", "fail"), ("facts_match", "fail")}
    assert [(r.repeat, r.final_answer) for r in one.repeats] == [(1, "JFK to LAX, by far.")]
    assert [c.label for c in two.repeats[0].citations] == ["routes"]
    assert one.ground_truth.expected_answer == "JFK to LAX." and two.ground_truth.expected_facts == ["\"91%\""]
    assert [s.ref for s in two.expected_sources] == ["main.air.routes"]
    validate_against(contract("api/openapi.yaml"), "QuestionDetail", json.loads(detail.model_dump_json()))


def test_adr113_screen_a_single_question_has_no_turns(g1e):  # noqa: F811
    _seed(g1e)
    detail = results.question_detail(load_settings(), RUN_A, "q1")
    assert detail.turns is None and detail.conversation is None


def test_adr113_screen_a_conversation_citing_an_unreadable_asset_is_redacted_turn_by_turn(g1e, monkeypatch):  # noqa: F811
    """, one rule on every surface: a conversation's citations are its turns', so a viewer who can't read
    one sees the conversation redacted, each turn's answer, citations and ground truth withheld; its verdict stays."""
    from backend.services import genie_one_eval_redaction as redaction

    _seed(g1e)
    detail = results.question_detail(load_settings(), RUN_A, "c1")
    monkeypatch.setattr(redaction, "_owner_view", lambda *a: (False, False))
    monkeypatch.setattr(redaction, "viewer_can_read", lambda kind, ref: ref != "main.air.routes")
    shown = redaction.Redactor(load_settings(), RUN_A, None).question_detail(detail)
    assert shown.redaction is not None and shown.redaction.reason == "cites_unreadable_asset"
    assert all(r.final_answer is None and r.citations == [] for t in shown.turns for r in t.repeats)
    assert all(t.ground_truth is None and t.expected_sources == [] for t in shown.turns)
    assert shown.conversation.wrong_turns == [2] and [t.outcome for t in shown.turns] == ["pass", "fail"]


def test_adr113_screen_a_right_saved_grade_is_each_turns(g1e, monkeypatch):  # noqa: F811
    _seed(g1e, verdict=("pass", None, {"graded_turns": [1, 2], "wrong_turns": [], "turn_errored": []}))
    monkeypatch.setattr(results, "saved_grades", lambda *a, **k: {"c1": SavedGrade(verdict="right", graded_by_you=True)})
    detail = results.question_detail(load_settings(), RUN_A, "c1")
    assert [t.saved_grade.verdict for t in detail.turns] == ["right", "right"]


def test_m24i_a_turn_the_judges_failed_against_a_saved_right_is_marked_disagrees(g1e, monkeypatch):  # noqa: F811
    """(the pre-walk review's 2.14; api 1.149): a turn's disagreement is its own, by the questions' rule."""
    _seed(g1e)  # turn 1 graded pass, turn 2 one of the wrong turns
    monkeypatch.setattr(results, "saved_grades", lambda *a, **k: {"c1": SavedGrade(verdict="right", graded_by_you=True)})
    detail = results.question_detail(load_settings(), RUN_A, "c1")
    assert [(t.outcome, t.disagrees) for t in detail.turns] == [("pass", False), ("fail", True)]


def test_adr113_screen_a_wrong_saved_grade_names_no_turn(g1e, monkeypatch):  # noqa: F811
    _seed(g1e)
    monkeypatch.setattr(results, "saved_grades", lambda *a, **k: {"c1": SavedGrade(verdict="wrong", graded_by_you=True)})
    detail = results.question_detail(load_settings(), RUN_A, "c1")
    assert [t.saved_grade for t in detail.turns] == [None, None]
