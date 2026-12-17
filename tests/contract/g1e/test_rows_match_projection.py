"""qa's fixtures for F-062 / WI-M1-22: the human's runs T1 (terminal) and I1 (installer).

Each answer item in those runs failed `rows_match` with `column_count`: Genie One answered with 2-6
columns and the reference had 1. The fixture copies the runs' shapes (which items, their column counts,
the reference's one column, and the outcome before the change). The values are synthetic, because the
human's files carry none. So these tests show the projection rule clears every shape the human's
runs produced, and that a wrong value still fails. They don't show Genie One's real values were right:
that rests on the human's reading of the answers.

Every check goes through the engine's own `row_match`.
"""

from __future__ import annotations

import copy
import json
from datetime import datetime, timezone
from pathlib import Path

import pytest

FIXTURE = Path(__file__).parent / "fixtures" / "m1_runs_rows_projection.json"


def _doc() -> dict:
    return json.loads(FIXTURE.read_text(encoding="utf-8"))


def _cases():
    return [(label, q) for label, run in _doc()["runs"].items() for q in run]


def _engine():
    pytest.importorskip("genie_one_eval.scorers.exact")
    from genie_one_eval.contracts.observation import Column, Observation, QueryItem, QueryResult
    from genie_one_eval.contracts.question_set import Question
    from genie_one_eval.scorers.exact import ReferenceResult, row_match

    def obs(qid: str, rep: dict) -> Observation:
        results = [QueryResult(item_id=it["item_id"], columns=[Column(**c) for c in it["columns"]],
                               row_count=it["row_count"], rows_sample=it["rows"], rows_hash="0" * 64)
                   for it in rep["items"]]
        return Observation(
            run_id="5a1e0000-0000-4000-8000-000000000062", question_id=qid, repeat=rep["repeat"], identity="app",
            status="completed", polls=3, asked_at=datetime(2026, 10, 30, tzinfo=timezone.utc),
            query_items=[QueryItem(item_id=r.item_id, sql="SELECT 1") for r in results], result=results)

    def question(qid: str, **kw) -> Question:
        return Question(id=qid, question="Synthetic question", reference_sql="SELECT 1", **kw)

    def reference(q: dict, value: str | None = None) -> ReferenceResult:
        ref = q["reference"]
        return ReferenceResult(columns=ref["columns"], rows=[[value]] if value is not None else ref["rows"])

    return obs, question, reference, row_match


def test_wi_m1_22_fixture_copies_the_human_runs_shapes():
    """Pins what was copied, so a regenerated fixture can't quietly drift from the runs."""
    runs = _doc()["runs"]
    for label, with_sql in (("T1", 5), ("I1", 3)):
        run = runs[label]
        assert len(run) == 5
        assert sum(any(r["items"] for r in q["repeats"]) for q in run) == with_sql, label
        for q in run:
            assert q["reference"]["columns"] and len(q["reference"]["columns"]) == 1
            for rep in q["repeats"]:
                for it in rep["items"]:
                    assert it["reason_before"] == "column_count" and len(it["columns"]) > 1, it["item_id"]
    widths = {len(it["columns"]) for q in runs["T1"] for r in q["repeats"] for it in r["items"]}
    assert widths == {2, 3, 4, 5, 6}


@pytest.mark.parametrize("label,q", _cases(), ids=lambda x: x if isinstance(x, str) else x["question_id"])
def test_wi_m1_22_human_runs_pass_by_projection(label, q):
    obs, question, reference, row_match = _engine()
    for rep in q["repeats"]:
        s = row_match(obs(q["question_id"], rep), question(q["question_id"]), reference(q))
        if not rep["items"]:
            # diagnosis 1.8: no SQL where the reference has rows
            assert (s.outcome, s.reason) == ("fail", "no_sql"), (label, q["question_id"], rep["repeat"])
            continue
        assert (s.outcome, s.reason) == ("pass", None), (label, q["question_id"], rep["repeat"], s.evidence)
        assert s.evidence["match"] == "projection"
        assert s.evidence["item_id"] == rep["items"][0]["item_id"]
        assert [c["reference"] for c in s.evidence["columns"]] == [0]


@pytest.mark.parametrize("label,q", _cases(), ids=lambda x: x if isinstance(x, str) else x["question_id"])
def test_wi_m1_22_human_runs_still_fail_with_rows_match_exact(label, q):
    """`rows_match: exact` keeps the equal-shape rule: the same items fail `column_count`, as they did."""
    obs, question, reference, row_match = _engine()
    for rep in q["repeats"]:
        if not rep["items"]:
            continue
        s = row_match(obs(q["question_id"], rep), question(q["question_id"], rows_match="exact"), reference(q))
        assert (s.outcome, s.reason) == ("fail", "column_count"), (label, q["question_id"], rep["repeat"])


@pytest.mark.parametrize("label,q", [c for c in _cases() if any(r["items"] for r in c[1]["repeats"])],
                         ids=lambda x: x if isinstance(x, str) else x["question_id"])
def test_wi_m1_22_wrong_value_still_fails(label, q):
    """A copy whose reference value isn't in any answer column fails `rows_differ`, naming the column."""
    obs, question, reference, row_match = _engine()
    wrong = copy.deepcopy(q)
    value = "999999.99"
    assert all(value not in row for r in wrong["repeats"] for it in r["items"] for row in it["rows"])
    for rep in wrong["repeats"]:
        if not rep["items"]:
            continue
        s = row_match(obs(q["question_id"], rep), question(q["question_id"]), reference(wrong, value))
        assert (s.outcome, s.reason) == ("fail", "rows_differ"), (label, q["question_id"], rep["repeat"])
        assert any((item.get("unmatched_reference_column") or {}).get("name") == "v"
                   for item in s.evidence.get("items", [])), s.evidence
