"""CV1 problem A (a dev run, code b123bb736): a run whose set holds only a conversation item is judged by
its turns. Before the fix, publish read the plain asks only, so a conversation's repeats were no asks at all: the run
read "ask: all 2 repeats errored" while its asking run succeeded and its question was graded. Synthetic run; recorded
answers, as the ADR-113 conversation tests use."""

from __future__ import annotations

from types import SimpleNamespace

import yaml

from genie_one_eval import run_eval
from genie_one_eval.rules.asks import ask_units, unit_errored

from .test_adr113_conversation_run import CONV, RIGHT_THEN_RIGHT, RIGHT_THEN_WRONG
from .test_wi_m1_08_job_phases import QS_PATH, RUN_1, _config, _target, _workspace


def _obs(question_id="q13", repeat=1, status="completed", turn=None, persona=None):
    return SimpleNamespace(question_id=question_id, repeat=repeat, status=status, turn=turn, persona=persona)


# --- the rule: one ask per (question, repeat, persona); a conversation repeat is judged by its turns -------------------

def test_cv1_a_plain_ask_is_one_unit_and_errored_only_when_its_row_errored():
    units = ask_units([_obs(status="error"), _obs(repeat=2)], [])
    assert sorted(unit_errored(u) for u in units.values()) == [False, True]


def test_cv1_a_conversation_repeat_is_one_unit_answered_when_any_turn_answered():
    turns = [_obs(question_id=CONV, turn=1, status="error"), _obs(question_id=CONV, turn=2, status="completed")]
    units = ask_units([], turns)
    assert len(units) == 1 and [unit_errored(u) for u in units.values()] == [False]


def test_cv1_a_conversation_repeat_errored_when_no_turn_answered():
    turns = [_obs(question_id=CONV, turn=1, status="error")]
    assert [unit_errored(u) for u in ask_units([], turns).values()] == [True]


def test_cv1_each_repeat_of_a_conversation_is_its_own_unit():
    turns = [_obs(question_id=CONV, repeat=r, turn=t) for r in (1, 2) for t in (1, 2)]
    assert len(ask_units([], turns)) == 2


# --- the run: a set with only a conversation item succeeds when its turns answered ----------------------------------

def _only_conversation(turns):
    doc = {"schema_version": 1, "scope": "demo-airline", "kind": "target", "questions": [
        {"id": CONV, "question": turns[0]["question"], "turns": turns}]}
    return yaml.safe_dump(doc).encode()


def _run_only_conversation(turns, repeats=2, **target):
    w = _workspace()
    w.fake_files.files[QS_PATH] = _only_conversation(turns)
    t = _target(**target)
    run_eval(_config(repeats=repeats), workspace_client=w, target=t, run_id=RUN_1, triggered_by="admin")
    (run,) = w.engine.table("runs").rows
    return run, w


def test_cv1_a_run_of_only_a_conversation_item_succeeds_when_its_turns_answered():
    run, w = _run_only_conversation(RIGHT_THEN_RIGHT)
    assert run["status"] == "succeeded", run.get("error")
    assert run.get("error") in (None, "")
    assert any(r["question_id"] == CONV and r.get("turn") for r in w.engine.table("observations").rows)


def test_cv1_a_run_of_only_a_conversation_item_fails_only_when_every_turn_errored():
    run, _ = _run_only_conversation(RIGHT_THEN_WRONG, repeats=2, timeout_ids={CONV})
    assert run["status"] == "failed"
    assert run["error"] == "ask: all 2 repeats errored"
