"""L2 step 3 (engine half): a repeat whose answer is a denial (rules.access_blocked) with no rows is graded at rows_match as
not_evaluable with reason access_blocked; its evidence names the denied assets from the answer's citations or the
reference's own object, never free text. A denial with rows, or a plain no-answer, is graded as before."""

from __future__ import annotations

from datetime import UTC, datetime

from genie_one_eval.contracts.observation import Citation, Observation, QueryResult
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.scorers.exact import ReferenceResult, row_match

NOW = datetime(2026, 12, 10, tzinfo=UTC)
COLUMNS = [{"name": "n", "type_text": "BIGINT"}]


def _question():
    return Question(id="q-synthetic-1", question="How much revenue?", reference_sql="SELECT 1")


def _obs(answer, *, rows=0, citations=()):
    result = [QueryResult(item_id="i1", columns=COLUMNS, row_count=rows, rows_sample=[[1]] * min(rows, 1),
                          rows_hash="h")] if rows else []
    return Observation(run_id="run-synthetic-1", question_id="q-synthetic-1", repeat=1, identity="app",
                       status="completed", final_answer=answer, result=result, asked_at=NOW, completed_at=NOW,
                       polls=1, persona="analyst", citations=list(citations))


REFERENCE = ReferenceResult(columns=COLUMNS, rows=[[1]])
TABLE = Citation(kind="table_or_metric_view", ref="main.finance.revenue", label="revenue", url="")


def test_l2_3_a_denied_answer_with_no_rows_is_not_evaluable_access_blocked_naming_the_cited_asset():
    score = row_match(_obs("Access was denied to main.finance.revenue.", citations=[TABLE]), _question(), REFERENCE)
    assert (score.outcome, score.reason) == ("not_evaluable", "access_blocked")
    assert score.evidence["denied_assets"] == ["main.finance.revenue"]


def test_l2_3_a_denial_that_cites_no_asset_names_none_and_a_failed_reference_keeps_its_reason():
    score = row_match(_obs("I don't have permission to read that table."), _question(), REFERENCE)
    assert (score.outcome, score.reason) == ("not_evaluable", "access_blocked")
    assert score.evidence["denied_assets"] == []
    reference = ReferenceResult(columns=COLUMNS, rows=[], no_access=False, error="reference failed")
    assert row_match(_obs("I don't have permission to read that table."), _question(), reference).reason == \
        "reference_failed"


def test_l2_3_a_denial_with_rows_or_a_plain_refusal_is_not_access_blocked():
    with_rows = row_match(_obs("Access was denied.", rows=1, citations=[TABLE]), _question(), REFERENCE)
    assert with_rows.reason != "access_blocked"
    plain = row_match(_obs("I can't find a matching store.", citations=[TABLE]), _question(), REFERENCE)
    assert plain.reason != "access_blocked"
