"""JR-1 P1-5 and P1-4: a decimal cell too wide to write at its scale grades its item not evaluable (value_overflow), never a
crash; and the rounding rule (half to even at the reference's own scale) has its boundaries pinned.

Synthetic results only.
"""

from __future__ import annotations

from datetime import datetime, timezone

import pytest

from genie_one_eval.contracts.observation import Column, Observation, QueryItem, QueryResult, query_result_from_mcp
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.contracts.rows import ValueOverflow, normalize_cell, rows_hash
from genie_one_eval.scorers.exact import VALUE_OVERFLOW, ReferenceResult, match_item, row_match

RUN = "00000000-0000-4000-8000-0000000000b2"
T0 = datetime(2026, 12, 6, 12, 0, tzinfo=timezone.utc)
DEC38 = "DECIMAL(38,6)"


def result(cells, *, type_text=DEC38, total=None, digest="h") -> QueryResult:
    rows = [[c] for c in cells]
    return QueryResult(item_id="i1", columns=[Column(name="v", type_text=type_text)],
                       row_count=total if total is not None else len(rows), rows_sample=rows, rows_hash=digest)


def reference(cells, *, type_text=DEC38) -> ReferenceResult:
    return ReferenceResult(columns=[{"name": "v", "type_text": type_text}], rows=[[c] for c in cells])


# --- P1-5: the overflow ----------------------------------------------------------------------------------------------


def test_j1_p1_5_a_large_decimal_that_fits_the_arithmetic_compares_and_doesnt_crash():
    """The report's example, 1E+30 in a DECIMAL column: 37 digits at its scale, which the wider context holds."""
    assert normalize_cell("1E+30", DEC38, 6) == "n:1000000000000000000000000000000"
    assert match_item(result(["1E+30"]), reference(["1000000000000000000000000000000"]), False, "exact")[0] == "pass"


def test_j1_p1_5_a_value_too_wide_for_the_arithmetic_raises_a_named_error_not_invalidoperation():
    with pytest.raises(ValueOverflow):
        normalize_cell("1E+100", DEC38, 6)


@pytest.mark.parametrize("mode", ["exact", "projection"])
def test_j1_p1_5_an_overflowing_answer_cell_is_not_evaluable_value_overflow(mode):
    outcome, reason, evidence = match_item(result(["1E+100"]), reference(["1"]), False, mode)
    assert (outcome, reason) == ("not_evaluable", VALUE_OVERFLOW)
    assert evidence["item_id"] == "i1"


def test_j1_p1_5_an_overflowing_reference_cell_is_not_evaluable_value_overflow():
    outcome, reason, _ = match_item(result(["1"]), reference(["1E+100"]), False, "exact")
    assert (outcome, reason) == ("not_evaluable", VALUE_OVERFLOW)


def test_j1_p1_5_the_row_check_returns_a_score_not_an_exception():
    q = Question(id="q-1", question="How big?", reference_sql="SELECT 1")
    obs = Observation(run_id=RUN, question_id="q-1", repeat=1, identity="app", status="completed", asked_at=T0,
                      polls=1, final_answer="1E+100", query_items=[QueryItem(item_id="i1", sql="SELECT 1")],
                      result=[result(["1E+100"])])
    s = row_match(obs, q, reference(["1"]))
    assert (s.check_id, s.outcome, s.reason) == ("rows_match", "not_evaluable", VALUE_OVERFLOW)


def test_j1_p1_5_a_truncated_result_hashed_at_ask_time_with_an_overflow_is_value_overflow_not_a_fail():
    """The ask hashes a result it can't write at its scale: no hash (empty), and the row check grades the item
    not evaluable, never a rows_differ fail against a hash it can't compare."""
    payload = {"item_id": "i1", "columns": [{"name": "v", "type_text": DEC38}], "rows": [["1E+100"]],
               "total_row_count": 500}
    ask = query_result_from_mcp(payload)
    assert ask.rows_hash == "" and ask.row_count == 500
    assert match_item(ask, reference(["1"]), False, "projection")[:2] == ("not_evaluable", VALUE_OVERFLOW)
    assert match_item(ask, reference(["1"]), False, "exact")[:2] == ("not_evaluable", VALUE_OVERFLOW)


def test_j1_p1_5_a_result_that_fits_is_hashed_as_before():
    payload = {"item_id": "i1", "columns": [{"name": "v", "type_text": DEC38}], "rows": [["2.5"]]}
    assert query_result_from_mcp(payload).rows_hash == rows_hash([{"name": "v", "type_text": DEC38}], [["2.5"]])


# --- P1-4: the rounding rule, pinned at its boundaries ---------------------------------------------------------------
# The rule (contracts/rows.py): both sides round half to even to the reference column's scale, then compare.


@pytest.mark.parametrize("answer, passes", [
    ("2.68", True), ("2.680000", True),          # the reference's own value
    ("2.6749", False), ("2.674", False),         # below the half unit: rounds to 2.67
    ("2.675", True), ("2.6750001", True),        # the half unit rounds to even 2.68; above it rounds up
    ("2.685", True), ("2.6851", False),          # 2.685 is a tie: 8 is even, so 2.68; 2.6851 rounds to 2.69
    ("2.665", False),                             # a tie the other way: 6 is even, so 2.66
    ("2.67", False), ("2.69", False),
], ids=lambda v: v if isinstance(v, str) else "")
@pytest.mark.parametrize("type_text", ["DECIMAL(10,2)", "DOUBLE"], ids=["decimal", "double_inferred_scale"])
def test_j1_p1_4_a_reference_2_68_at_scale_2_accepts_exactly_the_answers_that_round_to_it(answer, passes, type_text):
    ref = reference(["2.68"], type_text=type_text)
    outcome, _, _ = match_item(result([answer], type_text=type_text), ref, False, "exact")
    assert (outcome == "pass") is passes, (answer, type_text, outcome)


def test_j1_p1_4_the_scale_is_the_references_own_not_the_answers():
    """A reference at 3 places: 2.675 is its own value, and an answer of 2.6744 rounds to 2.674 (no match), 2.6749
    rounds to 2.675 (a match): the answer's extra places don't widen the tolerance."""
    ref = reference(["2.675"], type_text="DECIMAL(10,3)")
    assert match_item(result(["2.6749"], type_text="DECIMAL(10,3)"), ref, False, "exact")[0] == "pass"
    assert match_item(result(["2.6744"], type_text="DECIMAL(10,3)"), ref, False, "exact")[0] == "fail"
