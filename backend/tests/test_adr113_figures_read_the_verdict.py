"""(uc 1.56 scores.turn): a conversation counts once in the figures, on its verdict. Its turn
rows (turn 1 or more) are visible in scores but no figure reader sees them: the headline's combined rows, the
scorecard's and the question's. The verdict (check conversation, turn 0) is its answer check by the one rule.
The rig's fake warehouse with the contract's tables; synthetic rows."""

from __future__ import annotations

import json

from backend.services import genie_one_eval_results as results
from backend.services import genie_one_eval_scorecard as scorecard
from backend.services import genie_one_eval_store as store
from backend.services.genie_one_eval_settings import load_settings
from backend.tests._g1e_fakes import RUN_A, g1e  # noqa: F401 (the fixture)
from backend.tests._g1e_m2_fixtures import insert_run

TURNS = [{"turn": 1, "question": "Busiest route?", "reference_sql": "SELECT 1"},
         {"turn": 2, "question": "And its load?", "reference_sql": "SELECT 2"}]


def _score(qid, check, outcome, turn=None, repeat=0):
    return dict(run_id=RUN_A, question_id=qid, repeat=repeat, check_id=check, outcome=outcome, reason=None,
                grader_kind="exact", probability=None, grader_ref=None, evidence_json=None, trace_id=None,
                persona="base", turn=turn)


def _seed(g1e):  # noqa: F811
    wh = g1e.warehouse
    wh.create_contract_tables()
    insert_run(wh, RUN_A)
    wh.insert("questions", run_id=RUN_A, question_id="q1", kind="target", question="Single?", persona="default",
              expectations_json=json.dumps({"schema_version": 1, "reference_sql": "SELECT 1"}))
    wh.insert("questions", run_id=RUN_A, question_id="c1", kind="conversation", question="Busiest route?",
              persona="default", expectations_json=json.dumps({"schema_version": 1, "turns": TURNS}))
    for row in (_score("q1", "rows_match", "pass"), _score("q1", "citation_match", "pass"),
                _score("c1", "rows_match", "fail", turn=2), _score("c1", "citation_match", "fail", turn=2),
                _score("c1", "rows_match", "pass", turn=1), _score("c1", "conversation", "pass")):
        wh.insert("scores", **row)


def test_adr113_the_apps_question_set_check_takes_a_conversation_and_names_a_bad_turn():
    """question_set 1.27: the app's own validator (GET /question-sets, a draft's save) reads turns as the engine
    does: in order from 1, turn 1 the question's own text."""
    import pytest

    from backend.services import genie_one_eval_question_sets as question_sets

    doc = {"schema_version": 1, "scope": "syn-conv", "kind": "target", "questions": [
        {"id": "c1", "question": "Busiest route?", "turns": TURNS, "goal": "Find the busiest route's load"}]}
    question_sets.validate(doc)
    gap = {**doc, "questions": [{**doc["questions"][0], "turns": [TURNS[0], {**TURNS[1], "turn": 3}]}]}
    with pytest.raises(question_sets.QuestionSetError, match=r"questions\[0\]\.turns"):
        question_sets.validate(gap)
    other = {**doc, "questions": [{**doc["questions"][0], "question": "Another?"}]}
    with pytest.raises(question_sets.QuestionSetError, match=r"questions\[0\]\.turns\[0\]\.question"):
        question_sets.validate(other)


def test_adr113_the_apps_check_holds_a_turns_facts_to_the_checkable_rule_under_1_11():
    """A turn's expected facts are checked as a question's are, named at the turn's own path."""
    import pytest

    from backend.services import genie_one_eval_question_sets as question_sets

    turns = [{**TURNS[0], "expected_facts": ["it was busy"]}, TURNS[1]]
    doc = {"schema_version": 1, "scope": "syn-conv", "kind": "target", "contract_version": "1.11", "questions": [
        {"id": "c1", "question": "Busiest route?", "turns": turns}]}
    with pytest.raises(question_sets.QuestionSetError, match=r"questions\[0\]\.turns\[0\]\.expected_facts\[0\]"):
        question_sets.validate(doc)


def test_adr113_a_run_with_conversations_is_still_its_target_set():
    """Conversation is a question's kind within a target set, never a mixed or broken set."""
    assert results.set_kind("r", {"target", "conversation"}) == "target"
    assert results.set_kind("r", {"conversation"}) == "target"
    assert results.set_kind("r", {"must_never_break", "conversation"}) is None  # a mix the loader never writes


def test_adr113_a_conversations_turn_rows_reach_no_figure_and_its_verdict_counts_once(g1e):  # noqa: F811
    _seed(g1e)
    settings = load_settings()
    combined = store.combined_scores(settings, [RUN_A])
    assert all(r["check_id"] != "rows_match" or r["question_id"] != "c1" for r in combined)  # no turn row
    headline = results.headline("succeeded", 2, combined, RUN_A)
    assert (headline.right, headline.evaluable, headline.total) == (2, 2, 2)  # c1 once, right on its verdict
    assert {(r["question_id"], r["check_id"]) for r in scorecard._scores(settings, RUN_A)} == {
        ("q1", "rows_match"), ("q1", "citation_match"), ("c1", "conversation")}


def test_adr113_a_conversation_shows_in_the_run_and_its_question_as_a_target_question_on_its_verdict(g1e):  # noqa: F811
    """Until the conversation view (increment 4), the run detail and the question read a conversation as its target
    set's question, its one check its verdict: never left out, never a 502."""
    _seed(g1e)
    settings = load_settings()
    detail = results.run_detail(settings, RUN_A)
    (c1,) = [q for q in detail.questions if q.question_id == "c1"]
    assert (c1.kind, c1.outcome, [c.check_id for c in c1.checks]) == ("target", "pass", ["conversation"])
    assert results.question_detail(settings, RUN_A, "c1").kind == "target"
