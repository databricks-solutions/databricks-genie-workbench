"""Wave C fix 5 (the human's ruling 2026-12-11; yield investigation cause 13): a cited Genie Agent whose Genie One
path has no hand-off step, with no conversation of that agent in the ask's window, is recorded as handoff_no_step
(observation 1.34) instead of a silent continue. The reread waits skip it, and rows_match grades Genie One's own SQL
rather than reading handoff_unread. A cited agent with a hand-off step in its path, not yet there, is unchanged."""

from __future__ import annotations

from genie_one_eval.contracts.observation import PathEvent, QueryItem, query_result_from_mcp
from genie_one_eval.scorers.exact import ReferenceResult, row_match
from genie_one_eval.tracing.handoff import FakeConversationReader, attach_handoffs, still_unread

from .test_wi_m2_02_handoffs import AGENT, COLUMNS, RESULT, SQL, _conv, _obs, _question

NO_STEP = [PathEvent(seq=1, kind="answer", label="Answer")]  # Genie One answered from its own SQL: no hand-off step
WITH_STEP = [PathEvent(seq=1, kind="handoff", ref=AGENT, label="Sales agent"), PathEvent(seq=2, kind="answer", label="Answer")]
OWN_ITEM = "i1"


def _own_sql_obs(path=NO_STEP, path_reasons=None):
    return _obs(path=path, path_reasons=path_reasons, query_items=[QueryItem(item_id=OWN_ITEM, sql=SQL)],
                result=[query_result_from_mcp({"item_id": OWN_ITEM, **RESULT})])


def _late_conversation():
    # the agent's only conversation was created well after the ask's window: none is in the window
    return _conv("cv-late", 600)


def test_wc5_a_cited_agent_with_no_hand_off_step_and_no_conversation_records_why():
    obs = _obs(path=NO_STEP)
    reader = FakeConversationReader({AGENT: [_late_conversation()]}, results={})
    (out,) = attach_handoffs([obs], reader, other_runs=())
    assert out.handoff is None
    assert out.path_reasons == ["handoff_no_step"]


def test_wc5_the_reason_is_recorded_once_on_a_second_grade():
    obs = _obs(path=NO_STEP)
    reader = FakeConversationReader({AGENT: [_late_conversation()]}, results={})
    (once,) = attach_handoffs([obs], reader, other_runs=())
    (again,) = attach_handoffs([once], reader, other_runs=())
    assert again.path_reasons == ["handoff_no_step"]


def test_wc5_a_cited_agent_with_a_hand_off_step_and_no_conversation_is_not_there_yet():
    obs = _obs(path=WITH_STEP)
    reader = FakeConversationReader({AGENT: [_late_conversation()]}, results={})
    (out,) = attach_handoffs([obs], reader, other_runs=())
    assert out.handoff is None and not out.path_reasons  # a later grade looks again, as before


def test_wc5_a_conversation_in_the_window_still_claims_it_even_with_no_hand_off_step():
    obs = _obs(path=NO_STEP)
    reader = FakeConversationReader({AGENT: [_conv("cv1", 20)]}, results={"cv1": RESULT})
    (out,) = attach_handoffs([obs], reader, other_runs=())
    assert out.handoff is not None and out.handoff.status == "matched"
    assert "handoff_no_step" not in (out.path_reasons or [])


def test_wc5_a_recorded_no_step_is_never_read_again_by_grade():
    obs = _obs(path=NO_STEP)
    (recorded,) = attach_handoffs([obs], FakeConversationReader({AGENT: [_late_conversation()]}, results={}),
                                  other_runs=())
    assert still_unread(recorded) is False
    assert still_unread(_obs(path=WITH_STEP)) is True  # control: a cited agent with a hand-off step is still unread


def test_wc5_rows_match_grades_the_answers_own_sql_when_no_hand_off_step_was_found():
    obs = _own_sql_obs()
    (recorded,) = attach_handoffs([obs], FakeConversationReader({AGENT: [_late_conversation()]}, results={}),
                                  other_runs=())
    match = ReferenceResult(columns=COLUMNS, rows=[["3900000.00"]])
    score = row_match(recorded, _question(), match)
    assert (score.outcome, score.reason) == ("pass", None)


def test_wc5_a_mismatch_of_the_own_sql_is_a_fail_not_handoff_unread():
    obs = _own_sql_obs(path_reasons=["handoff_no_step"])  # as the claim step leaves it
    wrong = ReferenceResult(columns=COLUMNS, rows=[["4100000.00"]])
    score = row_match(obs, _question(), wrong)
    assert (score.outcome, score.reason) == ("fail", "rows_differ")


def test_wc5_a_cited_agent_with_a_hand_off_step_still_reads_handoff_unread_on_a_mismatch():
    obs = _own_sql_obs(path=WITH_STEP)  # control: the hand-off is in progress, so a mismatch is not decided yet
    score = row_match(obs, _question(), ReferenceResult(columns=COLUMNS, rows=[["4100000.00"]]))
    assert (score.outcome, score.reason) == ("not_evaluable", "handoff_unread")
