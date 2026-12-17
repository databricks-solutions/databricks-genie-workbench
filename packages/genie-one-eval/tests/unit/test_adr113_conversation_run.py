"""ADR-113 increment 2 (the human's SC-1 to SC-4a): a conversation, one question with its turns, is
replayed on a run and graded per turn, then once.

- The question carries its turns (question_set turns); prepare writes its questions row with kind conversation and
  the turns in its expectations.
- Ask replays it: one session per repeat, the turns verbatim, every later turn continuing turn 1's Genie One
  conversation, each turn its own observation (the turn key), never one of the question's repeats.
- Grade grades each turn on its own ground truth, its rows on the turn's scores key (uc scores.turn), then writes the
  conversation verdict (check conversation, repeat 0, turn 0), right only when every graded turn is right.
- Figures read the verdict only: the answer rule names conversation as its answer check, and the store's score read
  leaves the turn rows out. The session judges run once per session and count in no figure.

The job rig (test_wi_m1_08_job_phases): its fixtures' questions q13 (rows right) and q01 (rows wrong) are the
turns. Synthetic run; recorded answers."""

from __future__ import annotations

import json

import pytest
import yaml
from pydantic import ValidationError

from genie_one_eval import run_eval
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.rules.answer import answer_check

from .helpers import load_fixture
from .test_wi_m1_08_job_phases import Q01_SQL, Q13_SQL, QS_PATH, RUN_1, _config, _target, _workspace

Q13 = load_fixture("q13")["question"]
Q01 = load_fixture("q01")["question"]
CONV = "c-flights"


def _turn(n, text, sql):
    return {"turn": n, "question": text, "reference_sql": sql}


def _set(turns):
    doc = {"schema_version": 1, "scope": "demo-airline", "kind": "target", "questions": [
        {"id": "q13", "question": Q13, "reference_sql": Q13_SQL},
        {"id": CONV, "question": turns[0]["question"], "turns": turns},
    ]}
    return yaml.safe_dump(doc).encode()


def _run(turns, repeats=1, **target):
    w = _workspace()
    w.fake_files.files[QS_PATH] = _set(turns)
    t = _target(**target)
    run_eval(_config(repeats=repeats), workspace_client=w, target=t, run_id=RUN_1, triggered_by="admin")
    return w, t


def _scores(w, **match):
    return [r for r in w.engine.table("scores").rows if all(str(r.get(k)) == str(v) for k, v in match.items())]


RIGHT_THEN_RIGHT = [_turn(1, Q13, Q13_SQL), _turn(2, Q13, Q13_SQL)]
RIGHT_THEN_WRONG = [_turn(1, Q13, Q13_SQL), _turn(2, Q01, Q01_SQL)]


# --- the question and the rule ----------------------------------------------------------------------------------------

def test_adr113_a_conversation_question_holds_its_turns_in_order_turn_one_its_own_question():
    q = Question(id=CONV, question=Q13, turns=RIGHT_THEN_WRONG)
    assert [t.turn for t in q.turns] == [1, 2]
    assert q.expectations()["turns"][1]["question"] == Q01  # the questions row's expectations hold the turns
    with pytest.raises(ValidationError):
        Question(id=CONV, question=Q01, turns=RIGHT_THEN_WRONG)  # turn 1 is the question's own text
    with pytest.raises(ValidationError):
        Question(id=CONV, question=Q13, turns=[_turn(1, Q13, Q13_SQL), _turn(3, Q01, Q01_SQL)])  # no gap


def test_adr113_the_answer_rule_grades_a_conversation_by_its_verdict_never_by_a_turns_check():
    assert answer_check({"turns": RIGHT_THEN_WRONG, "reference_sql": Q13_SQL}) == "conversation"
    assert answer_check({"reference_sql": Q13_SQL}) == "rows_match"  # a single question's, unchanged


def test_adr113_a_conversation_is_one_authored_record_with_its_turns_and_reads_back_the_same():
    from genie_one_eval.datasets import mlflow_uc

    q = Question(id=CONV, question=Q13, goal="Find the busiest route, then its load", turns=[
        {"turn": 1, "question": Q13, "expected_answer": "SYN-ANSWER-1", "expected_facts": ["1,380,086"]},
        {"turn": 2, "question": Q01, "expected_sources": [{"kind": "table_or_metric_view", "ref": "main.syn.t"}]}])
    record = mlflow_uc.authored_record(q, origin="chat")
    assert record["inputs"]["question"] == Q13 and [t["question"] for t in record["inputs"]["turns"]] == [Q13, Q01]
    assert record["tags"]["item_kind"] == "conversation" and record["expectations"]["goal"] == q.goal
    back, _ = mlflow_uc.question_from_record(record, untagged="target")
    assert back.turns == q.turns and back.goal == q.goal


# --- prepare, ask, grade ----------------------------------------------------------------------------------------------

def test_adr113_prepare_reads_a_conversation_item_as_turns():
    w, _ = _run(RIGHT_THEN_RIGHT)
    rows = {r["question_id"]: r for r in w.engine.table("questions").rows}
    assert rows[CONV]["kind"] == "conversation" and rows["q13"]["kind"] == "target"
    assert [t["question"] for t in json.loads(rows[CONV]["expectations_json"])["turns"]] == [Q13, Q13]


def test_adr113_replay_asks_the_turns_verbatim_in_one_conversation():
    w, _ = _run(RIGHT_THEN_WRONG, repeats=2)
    turns = sorted((int(r["repeat"]), int(r["turn"]), json.loads(r["observation"])) for r in
                   w.engine.table("observations").rows if r["question_id"] == CONV)
    assert [(rep, n) for rep, n, _ in turns] == [(1, 1), (1, 2), (2, 1), (2, 2)]  # one session per repeat
    for repeat in (1, 2):
        session = [o for rep, _, o in turns if rep == repeat]
        assert len({o["session_id"] for o in session}) == 1
    plain = [r for r in w.engine.table("observations").rows if r["question_id"] == CONV and not r.get("turn")]
    assert plain == []  # a turn is never one of the question's repeats


def test_adr113_each_turn_is_graded_on_its_own_key_and_the_turn_key_is_on_its_scores():
    w, _ = _run(RIGHT_THEN_WRONG)
    turn1 = _scores(w, question_id=CONV, check_id="rows_match", repeat=0, turn=1)
    turn2 = _scores(w, question_id=CONV, check_id="rows_match", repeat=0, turn=2)
    assert [r["outcome"] for r in turn1] == ["pass"] and [r["outcome"] for r in turn2] == ["fail"]
    assert all(r["turn"] not in (None, 0, "0") for r in _scores(w, question_id=CONV) if r["check_id"] == "rows_match")


def test_adr113_conversation_verdict_is_right_only_when_every_graded_turn_is():
    right, _ = _run(RIGHT_THEN_RIGHT)
    (verdict,) = _scores(right, question_id=CONV, check_id="conversation")
    assert (verdict["outcome"], str(verdict["repeat"]), verdict.get("turn") in (None, 0, "0")) == ("pass", "0", True)
    wrong, _ = _run(RIGHT_THEN_WRONG)
    (verdict,) = _scores(wrong, question_id=CONV, check_id="conversation")
    assert verdict["outcome"] == "fail" and json.loads(verdict["evidence_json"])["wrong_turns"] == [2]


def test_adr113_a_turn_that_errors_ends_its_session_and_the_turns_before_it_stay_graded():
    w, _ = _run(RIGHT_THEN_WRONG, timeout_ids={CONV})  # every ask of the conversation times out
    asked = [r for r in w.engine.table("observations").rows if r["question_id"] == CONV]
    assert [int(r["turn"]) for r in asked] == [1]  # turn 1 errored, so turn 2 was never asked
    (verdict,) = _scores(w, question_id=CONV, check_id="conversation")
    assert verdict["outcome"] == "not_evaluable"
    assert json.loads(verdict["evidence_json"])["turn_errored"] == [1]


def test_adr113_session_judges_run_once_and_count_in_no_figure():
    w, _ = _run(RIGHT_THEN_RIGHT, repeats=2)
    judged = [r for r in _scores(w, question_id=CONV) if r["check_id"] in ("knowledge_retention",
                                                                          "conversation_completeness")]
    assert sorted((r["check_id"], int(r["repeat"])) for r in judged) == [
        ("conversation_completeness", 1), ("conversation_completeness", 2),
        ("knowledge_retention", 1), ("knowledge_retention", 2)]  # once per session
    assert {r["outcome"] for r in judged} <= {"uncalibrated", "not_evaluable"}  # in no measure
    from genie_one_eval.pipeline import services_from_workspace

    read = services_from_workspace(w, _config(), target=_target()).store.scores(RUN_1)  # what figures read
    mine = [r for r in read if r["question_id"] == CONV]
    assert mine and all(r.get("turn") in (None, 0, "0") for r in mine)  # no turn row reaches a figure
    assert [r["check_id"] for r in mine if str(r["repeat"]) == "0" and r["check_id"] == "conversation"] == [
        "conversation"]  # the verdict does
