"""The earlier_conversation flag, which changes no other
outcome, and conversation citations left out of the repeat comparison."""

import pytest

from genie_one_eval.attribution.combine import FLAG_CHECKS, UNSTABLE_CITATION_KINDS, citations_differ, combine, consistency_verdict
from genie_one_eval.contracts.observation import Citation
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.report.scorecard import compute_measures
from genie_one_eval.rules.answer import answer_check
from genie_one_eval.scorers import active_slots, grade_question
from genie_one_eval.scorers.context import SlotContext
from genie_one_eval.scorers.earlier_conversation import EARLIER_CONVERSATION, earlier_conversation
from genie_one_eval.scorers.slots import Slot
from genie_one_eval.targets.fake import observation_from_fixture

from .helpers import load_fixture

RUN = "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b"
OTHER_RUN = "0b1c2d3e-4f5a-4b6c-8d7e-9f0a1b2c3d4e"
HOST = "https://workspace.example.com"
Q = Question(id="q13", question="x")


def _conv(ref):
    return Citation(kind="conversation", ref=ref, label="earlier", url=f"{HOST}/one/chat/threads/{ref}")


def _obs(repeat=1, *, extra=(), question_id="q13", run_id=RUN, conversation_id="own-1", status=None):
    o = observation_from_fixture(load_fixture("q13"), run_id=run_id, question_id=question_id, repeat=repeat)
    # The recorded answer cites earlier conversations of its own; each test sets its own.
    kept = [c for c in o.citations if c.kind != "conversation"]
    update = {"citations": [*kept, *extra], "conversation_id": conversation_id}
    if status:
        update["status"] = status
    return o.model_copy(update=update)


def _rows(observations, run_observations=()):
    ctx = SlotContext(run_id=RUN, run_observations=tuple(run_observations))
    return [(s.repeat, s.outcome, s.reason, s.evidence) for s in earlier_conversation(Q, observations, ctx)]


# --- AC-WI-M2-30.2 --------------------------------------------------------------------------------


def test_wi_m2_30_citing_a_conversation_not_of_this_run_fails():
    assert _rows([_obs(extra=[_conv("old-9")])]) == [
        (1, "fail", "earlier_conversation_cited", {"earlier": ["old-9"], "in_run": []})]


def test_wi_m2_30_citing_only_this_runs_conversations_passes_with_them_in_run():
    other_question = _obs(question_id="q01", conversation_id="run-q01")
    rows = _rows([_obs(extra=[_conv("run-q01"), _conv("own-1")])], run_observations=[other_question])
    assert rows == [(1, "pass", None, {"earlier": [], "in_run": ["run-q01", "own-1"]})]
    mixed = _rows([_obs(extra=[_conv("run-q01"), _conv("old-9")])], run_observations=[other_question])
    assert mixed == [(1, "fail", "earlier_conversation_cited", {"earlier": ["old-9"], "in_run": ["run-q01"]})]


def test_wi_m2_30_citing_no_conversation_passes():
    assert _rows([_obs(1), _obs(2)]) == [(1, "pass", None, {"earlier": [], "in_run": []}),
                                         (2, "pass", None, {"earlier": [], "in_run": []})]


def test_wi_m2_30_no_conversation_id_and_another_runs_id_never_match():
    no_id = _obs(question_id="q01", conversation_id=None)
    other_run = _obs(question_id="q02", run_id=OTHER_RUN, conversation_id="theirs")
    rows = _rows([_obs(extra=[_conv("theirs")], conversation_id=None)], run_observations=[no_id, other_run])
    assert rows == [(1, "fail", "earlier_conversation_cited", {"earlier": ["theirs"], "in_run": []})]


def test_wi_m2_30_an_unfinished_repeat_passes_nothing_but_still_fails_on_a_shown_citation():
    assert _rows([_obs(status="incomplete")]) == [
        (1, "not_evaluable", "repeat_not_completed", {"earlier": [], "in_run": []})]
    assert _rows([_obs(status="failed", extra=[_conv("old-9")])])[0][1:3] == ("fail", "earlier_conversation_cited")
    errored = _obs(status="error").model_copy(update={"citations": []})
    assert _rows([errored]) == [(1, "not_evaluable", "repeat_error", {"earlier": [], "in_run": []})]


# --- AC-WI-M2-30.3 --------------------------------------------------------------------------------


def _without_flag():
    return tuple(s for s in active_slots() if s.check_id != EARLIER_CONVERSATION)


def _with_flag():
    return (*_without_flag(), Slot(EARLIER_CONVERSATION, "exact", run=earlier_conversation))


def _key(s):
    return (s.check_id, s.repeat)


@pytest.mark.parametrize("extras", [
    ([_conv("old-9")], []),  # fails on repeat 1, passes on repeat 2: the flag disagrees with itself
    ([_conv("old-9")], [_conv("old-8")]),  # fails on both
    ([], []),  # passes on both
])
def test_wi_m2_30_the_flag_changes_no_other_row_and_no_measure(extras):
    obs = [_obs(1, extra=extras[0]), _obs(2, extra=extras[1])]
    ctx = SlotContext(run_id=RUN, run_observations=tuple(obs))
    without = grade_question(Q, obs, None, ctx, slots=_without_flag())
    with_flag = grade_question(Q, obs, None, ctx, slots=_with_flag())
    flag = [s for s in with_flag if s.check_id == EARLIER_CONVERSATION]
    assert sorted(s.repeat for s in flag) == [0, 1, 2]
    rest = [s for s in with_flag if s.check_id != EARLIER_CONVERSATION]
    assert sorted(rest, key=_key) == sorted(without, key=_key)  # every other row, evidence included
    checks = {Q.id: answer_check(Q.expectations())}  # CD2f: the question's one answer check, from its expectations
    assert compute_measures(with_flag, diagnoses=[], answer_checks=checks, judge_trusted=False) == compute_measures(
        without, diagnoses=[], answer_checks=checks, judge_trusted=False)
    assert EARLIER_CONVERSATION in FLAG_CHECKS


# --- AC-WI-M2-30.4 --------------------------------------------------------------------------------


def test_wi_m2_30_citation_sets_differing_only_in_conversations_are_equal():
    obs = [_obs(1, extra=[_conv("old-9")]), _obs(2, extra=[_conv("old-8"), _conv("own-1")])]
    assert "conversation" in UNSTABLE_CITATION_KINDS
    assert citations_differ(obs) is False
    verdict = consistency_verdict([], obs)
    assert verdict.evidence["citations_differ"] is False
    assert all(s.evidence["citations_differ"] is False for s in combine(earlier_conversation(Q, obs, SlotContext(run_id=RUN)), obs))
    # control: a stable citation that differs still makes them differ
    table = Citation(kind="table_or_metric_view", ref="main.x.y", label="y", url=f"{HOST}/explore/data/main/x/y")
    assert citations_differ([_obs(1, extra=[table]), _obs(2)]) is True
