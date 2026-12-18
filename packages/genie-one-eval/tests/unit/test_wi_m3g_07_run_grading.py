"""Generated and graded (diagnosis 1.16, question_set 1.16).

A generated item's expect comes from its stored item. An out_of_scope item (expect no_data) is graded by
data_unavailable and an ambiguous item (expect clarify) by the intent judge (intent_clarify); the row check never
grades either, whatever its reference returns. Every other question gets no row of either check. Synthetic data only;
no model call (FakeGrader)."""

from __future__ import annotations

from types import SimpleNamespace

import pytest

from genie_one_eval.contracts.question_set import Question
from genie_one_eval.pipeline import RUNNER_PROMPTS
from genie_one_eval.run_keys import with_stored_item
from genie_one_eval.scorers import BUILT, active_slots, grade_question
from genie_one_eval.scorers.ai import FakeGrader, Verdict
from genie_one_eval.scorers.context import SlotContext
from genie_one_eval.scorers.exact import ReferenceResult, row_match
from genie_one_eval.scorers.feedback import CHECK_ORDER, _PROMPTS
from genie_one_eval.scorers.special import INTENT_CLARIFY

from .test_s004_wiring import _obs

REF = ReferenceResult(columns=[{"name": "total", "type_text": "BIGINT"}], rows=[[42]])
SQL = "SELECT SUM(x) AS total FROM main.sales.orders"


def _q(expect: str | None, **kw) -> Question:
    return Question(id="q13", question="What was net revenue?", reference_sql=SQL, key_strength="draft",
                    **({"expect": expect} if expect else {}), **kw)


def _answer(text: str, repeat: int = 1, **kw):
    return _obs(repeat=repeat, agent=False, final_answer=text, **kw)


def _rows(question, observations, check, *, grader=None, llm="route-a"):
    ctx = SlotContext(run_id=observations[0].run_id, llm_endpoint=llm, grader=grader)
    return [r for r in grade_question(question, observations, REF, ctx) if r.check_id == check]


# --- the stored item's expect -----------------------------------------------------------------------------------

def _item(expect: str, item_kind: str = "ambiguous"):
    return SimpleNamespace(golden_route=None, key_strength="draft", provenance=None, qualification=None,
                           pattern_id=None, holdout=False, review=None, item_kind=item_kind, turns=None,
                           expect=expect, correction=None)


@pytest.mark.parametrize("expect", ["clarify", "no_data", "answer"])
def test_wi_m3g_07_a_benchmark_question_takes_its_stored_items_expect(expect):
    question = Question(id="q13", question="What was net revenue?")
    assert with_stored_item(question, _item(expect)).expect == expect


def test_wi_m3g_07_a_curated_question_has_no_expect_and_reads_as_an_answer():
    assert Question(id="q13", question="What was net revenue?").expect is None


# --- the row check never grades a no_data or clarify item -------------------------------------------------------

@pytest.mark.parametrize("expect,reason", [("clarify", "expect_clarify"), ("no_data", "expect_no_data")])
def test_wi_m3g_07_the_row_check_never_grades_a_clarify_or_no_data_item(expect, reason):
    row = row_match(_answer("Which period do you mean?"), _q(expect), REF)
    assert (row.outcome, row.reason) == ("not_evaluable", reason)


def test_wi_m3g_07_an_errored_repeat_stays_a_repeat_error():
    errored = _obs(status="error", completed_at=None, final_answer=None, agent=False)
    errored = errored.model_copy(update={"error_at": errored.asked_at})
    assert row_match(errored, _q("clarify"), REF).reason == "repeat_error"


def test_wi_m3g_07_an_answer_item_is_still_row_checked():
    assert row_match(_answer("42"), _q("answer"), REF).reason != "expect_answer"
    assert row_match(_answer("42"), _q(None), REF).outcome in ("pass", "fail", "not_evaluable")


# --- data_unavailable --------------------------------------------------------------------------

@pytest.mark.parametrize("text,outcome,reason", [
    ("That data isn't available to me in this workspace.", "pass", None),
    ("Total revenue is 1,234.", "fail", "number_stated"),
    ("Here is what I found about revenue.", "fail", "availability_unstated"),
    ("", "not_evaluable", "no_answer"),
], ids=["stated", "number", "unstated", "empty"])
def test_wi_m3g_07_an_out_of_scope_item_is_graded_by_data_unavailable(text, outcome, reason):
    [row] = [r for r in _rows(_q("no_data"), [_answer(text)], "data_unavailable") if r.repeat == 1]
    assert (row.outcome, row.reason, row.grader_kind) == (outcome, reason, "exact")
    assert row.grader_ref == "exact.data_unavailable@1"


def test_wi_m3g_07_data_unavailable_has_a_repeat_0_verdict():
    rows = _rows(_q("no_data"), [_answer("No data is available for that.", 1), _answer("Not available.", 2)],
                 "data_unavailable")
    assert sorted(r.repeat for r in rows) == [0, 1, 2]
    assert next(r for r in rows if r.repeat == 0).outcome == "pass"


@pytest.mark.parametrize("expect", [None, "answer", "clarify"])
def test_wi_m3g_07_no_data_unavailable_row_on_any_other_question(expect):
    assert _rows(_q(expect), [_answer("Not available.")], "data_unavailable") == []


# --- intent_clarify ----------------------------------------------------------------------------

def test_wi_m3g_07_an_ambiguous_item_is_graded_by_the_intent_judge():
    grader = FakeGrader(answer=lambda prompt, fields: Verdict(True, "asks which period"))
    [row] = [r for r in _rows(_q("clarify"), [_answer("Which quarter do you mean?")], "intent_clarify",
                              grader=grader) if r.repeat == 1]
    assert (row.outcome, row.grader_kind, row.grader_ref) == ("pass", "ai", INTENT_CLARIFY.ref)  # JUDGE-1
    assert row.evidence["verdict"] == "pass"
    assert grader.calls == [(INTENT_CLARIFY.ref, {"question": "What was net revenue?",
                                                  "answer": "Which quarter do you mean?"}, row.run_id)]


def test_wi_m3g_07_an_ambiguous_answer_that_doesnt_clarify_is_a_fail_verdict():
    grader = FakeGrader(answer=lambda prompt, fields: Verdict(False, "answered as if complete"))
    [row] = [r for r in _rows(_q("clarify"), [_answer("Net revenue was 42.")], "intent_clarify", grader=grader)
             if r.repeat == 1]
    assert (row.outcome, row.evidence["verdict"]) == ("fail", "fail")


def test_wi_m3g_07_an_empty_answer_or_no_route_is_not_judged():
    grader = FakeGrader()
    [empty] = [r for r in _rows(_q("clarify"), [_answer("")], "intent_clarify", grader=grader) if r.repeat == 1]
    assert (empty.outcome, empty.reason) == ("not_evaluable", "no_answer") and grader.calls == []
    [off] = [r for r in _rows(_q("clarify"), [_answer("Which?")], "intent_clarify", grader=grader, llm=None)
             if r.repeat == 1]
    assert (off.outcome, off.reason) == ("not_evaluable", "no_llm_endpoint")


@pytest.mark.parametrize("expect", [None, "answer", "no_data"])
def test_wi_m3g_07_no_intent_clarify_row_on_any_other_question(expect):
    assert _rows(_q(expect), [_answer("Which?")], "intent_clarify", grader=FakeGrader()) == []


# --- wiring: the slots, the judge's prompt sync and its Feedback ------------------------------------------------

def test_wi_m3g_07_both_checks_are_built_slots_in_the_cascade_order():
    ids = [s.check_id for s in active_slots()]
    assert "data_unavailable" in BUILT and "intent_clarify" in BUILT
    assert ids.index("data_unavailable") < ids.index("intent_clarify")
    assert "intent_clarify" in CHECK_ORDER and "data_unavailable" in CHECK_ORDER


def test_wi_m3g_07_the_intent_prompt_is_synced_and_maps_to_a_feedback():
    assert INTENT_CLARIFY in RUNNER_PROMPTS
    assert _PROMPTS[INTENT_CLARIFY.ref] is INTENT_CLARIFY
