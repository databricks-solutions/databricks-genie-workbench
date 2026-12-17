"""uc 1.21: the rows_match verdict keeps the reference's result.

Synthetic data only. The Question panel's Expected box shows what the answer should have been;
grade keeps the result it compared with on the repeat-0 row, never on a repeat's row, which the
reference-wrong judge reads.
"""

from datetime import datetime, timezone

import pytest

from genie_one_eval.contracts.observation import Column, Observation, QueryItem, QueryResult
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.scorers import grade_question
from genie_one_eval.scorers.context import SlotContext
from genie_one_eval.scorers.exact import REFERENCE_KEPT_ROWS, ReferenceResult

RUN = "77777777-2222-4333-8444-666666666666"
AT = datetime(2026, 11, 5, 10, 0, tzinfo=timezone.utc)
COLUMNS = [{"name": "region", "type_text": "STRING"}, {"name": "orders", "type_text": "BIGINT"}]


def _obs(repeat, rows):
    return Observation(
        run_id=RUN, question_id="q1", repeat=repeat, identity="app", status="completed", asked_at=AT, polls=2,
        final_answer="Orders by region.", query_items=[QueryItem(item_id="i1", sql="SELECT region, orders FROM t")],
        result=[QueryResult(item_id="i1", columns=[Column(name="region", type_text="STRING"),
                                                   Column(name="orders", type_text="BIGINT")],
                            row_count=len(rows), rows_sample=rows, rows_hash="h")],
    )


def _grade(reference, rows=(("West", "12"),), reference_sql="SELECT region, orders FROM ref"):
    question = Question(id="q1", question="Orders by region?", reference_sql=reference_sql)
    observations = [_obs(1, [list(r) for r in rows]), _obs(2, [list(r) for r in rows])]
    return grade_question(question, observations, reference, SlotContext(run_id=RUN), slots=())


def _rows_match(scores, repeat):
    (row,) = [s for s in scores if (s.check_id, s.repeat) == ("rows_match", repeat)]
    return row


def test_wi_ux2_06_the_verdict_keeps_the_reference_result_it_compared_with():
    scores = _grade(ReferenceResult(columns=COLUMNS, rows=[["West", "12"], ["East", "9"]]))
    verdict = _rows_match(scores, 0)
    assert verdict.evidence["reference"] == {"columns": ["region", "orders"], "row_count": 2,
                                             "rows": [["West", "12"], ["East", "9"]]}
    assert verdict.outcome == "fail"  # the answer showed one of the two rows


def test_wi_ux2_06_a_long_reference_keeps_its_first_rows_and_its_full_count():
    rows = [[f"r{i}", str(i)] for i in range(REFERENCE_KEPT_ROWS + 7)]
    kept = _rows_match(_grade(ReferenceResult(columns=COLUMNS, rows=rows)), 0).evidence["reference"]
    assert kept["row_count"] == REFERENCE_KEPT_ROWS + 7
    assert kept["rows"] == rows[:REFERENCE_KEPT_ROWS]


def test_wi_ux2_06_no_repeat_row_carries_it_so_the_judge_input_is_unchanged():
    scores = _grade(ReferenceResult(columns=COLUMNS, rows=[["West", "12"]]))
    assert all("reference" not in s.evidence for s in scores if s.repeat > 0)
    assert [s.check_id for s in scores if s.repeat == 0 and "reference" in s.evidence] == ["rows_match"]


@pytest.mark.parametrize("reference", [
    None,
    ReferenceResult(error="[UNRESOLVED_COLUMN] orders cannot be resolved"),
    ReferenceResult(error="denied", no_access=True, object="main.sales"),
    ReferenceResult(columns=[], rows=[]),
], ids=["not_run", "failed", "no_access", "no_columns"])
def test_wi_ux2_06_a_reference_that_did_not_run_keeps_nothing(reference):
    assert "reference" not in _rows_match(_grade(reference), 0).evidence


def test_wi_ux2_06_an_unnamed_column_is_kept_as_an_empty_name():
    kept = _rows_match(_grade(ReferenceResult(columns=[{"type_text": "BIGINT"}], rows=[["12"]])), 0).evidence
    assert kept["reference"]["columns"] == [""]
