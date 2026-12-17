"""api 1.23: the question route replays each query item's recorded result;
api 1.24: it gives the reference query and the result grade kept.

Fictional rows only. Nothing is re-run: the result is the observation's own `result`, and the
reference's is the rows_match verdict's evidence.
"""

from __future__ import annotations

import json

import pytest
from genie_one_eval.contracts.rows import SAMPLE_ROWS

from backend.models import QUERY_RESULT_ROWS
from backend.tests._g1e_fakes import contract, g1e, validate_against  # noqa: F401 - g1e is a fixture
from backend.tests.test_wi_ux2_18_api import (  # noqa: F401 - fixtures
    R1,
    _observation,
    add_score,
    strip_run,
    ux,
)


def _result(item_id: str, rows: list, *, row_count: int | None = None, columns=("region", "net")) -> dict:
    return {"item_id": item_id, "columns": [{"name": c, "type_text": "string"} for c in columns],
            "row_count": len(rows) if row_count is None else row_count, "rows_sample": rows, "rows_hash": "h"}


def _results(rig, qid: str) -> list[list[dict]]:
    body = rig.get(f"/runs/{R1}/questions/{qid}").json()
    return [r["query_results"] for r in body["repeats"]]


def test_wi_ux2_06_the_question_route_replays_the_recorded_result(strip_run):
    _observation(strip_run.warehouse, "q1", 1, result=[_result("i1", [["North", "1.2"], ["South", "0.8"]])])
    add_score(strip_run.warehouse, R1, "q1", "pass", repeat=1)

    (results,) = _results(strip_run, "q1")

    assert results == [{"item_id": "i1", "columns": ["region", "net"], "row_count": 2,
                        "rows": [["North", "1.2"], ["South", "0.8"]], "rows_cut": False}]


def test_wi_ux2_06_a_long_result_shows_its_first_rows_and_says_it_was_cut(strip_run):
    rows = [[f"r{i}", str(i)] for i in range(SAMPLE_ROWS)]  # the ask keeps the first SAMPLE_ROWS of more
    _observation(strip_run.warehouse, "q1", 1, result=[_result("i1", rows, row_count=500)])

    shown = [[(len(r["rows"]), r["rows"][0], r["row_count"], r["rows_cut"]) for r in results]
             for results in _results(strip_run, "q1")]

    assert shown == [[(QUERY_RESULT_ROWS, ["r0", "0"], 500, True)]]


def test_wi_ux2_06_a_result_of_more_than_the_panel_shows_is_cut_and_one_within_is_not(strip_run):
    over = [[f"r{i}", str(i)] for i in range(QUERY_RESULT_ROWS + 1)]
    _observation(strip_run.warehouse, "q1", 1, result=[_result("i1", over), _result("i2", over[:QUERY_RESULT_ROWS])])

    ((first, second),) = _results(strip_run, "q1")

    assert (first["rows_cut"], len(first["rows"]), second["rows_cut"]) == (True, QUERY_RESULT_ROWS, False)


def test_wi_ux2_06_a_malformed_result_is_skipped_and_the_rest_shown(strip_run):
    good = _result("i2", [["North", "1"]])
    bad = [
        "not a dict",
        {**good, "item_id": "x1", "columns": "region"},
        {**good, "item_id": "x2", "rows_sample": [["ok"], "not a row"]},
        {**good, "item_id": "x3", "row_count": True},
        {**good, "item_id": "x4", "row_count": -1},
        {**good, "item_id": "x5", "columns": [{"type_text": "string"}]},
        {**good, "item_id": None},
        {**good, "item_id": "x6", "columns": []},
        {**good, "item_id": "x7", "rows_sample": [["North"]]},  # narrower than its columns
        {**good, "item_id": "x8", "row_count": 9},  # a sample that isn't all of its 9 rows
        {**good, "item_id": "x9", "rows_hash": None},
        _result("x10", [["North", "1"]], columns=("", "net")),  # a column with no name
        _result("x11", [[]], columns=()),  # no columns, its one row as wide
    ]
    _observation(strip_run.warehouse, "q1", 1, result=[*bad, good])

    assert [[r["item_id"] for r in results] for results in _results(strip_run, "q1")] == [["i2"]]


def test_wi_ux2_06_an_observation_with_no_result_has_none(strip_run):
    _observation(strip_run.warehouse, "q1", 1)
    _observation(strip_run.warehouse, "q1", 2, result="not a list")

    assert _results(strip_run, "q1") == [[], []]


# ── api 1.24: the Expected box's reference query and its value ────────

REFERENCE_SQL = "SELECT region, net FROM main.sales.by_region"


def _reference_question(wh, qid: str = "q9", sql: str | None = REFERENCE_SQL) -> None:
    expectations = {"schema_version": 1, **({"reference_sql": sql} if sql is not None else {})}
    wh.insert("questions", run_id=R1, question_id=qid, kind="target", question="Net by region?",
              expectations_json=json.dumps(expectations), persona="default")


def _verdict(wh, qid: str, evidence: dict | None, *, outcome: str = "fail", reason: str = "rows_differ",
             repeat: int = 0) -> None:
    wh.insert("scores", run_id=R1, question_id=qid, repeat=repeat, check_id="rows_match", outcome=outcome,
              reason=reason, grader_kind="exact", probability=None, grader_ref="exact.rows_match@1",
              evidence_json=json.dumps({"schema_version": 1, **(evidence or {})}), trace_id=None)


def _reference(rig, qid: str = "q9"):
    response = rig.get(f"/runs/{R1}/questions/{qid}")
    assert response.status_code == 200, response.text
    validate_against(contract("api/openapi.yaml"), "QuestionDetail", response.json())
    return response.json()["reference"]


def test_wi_ux2_06_the_detail_gives_the_reference_query_and_the_result_grade_kept(strip_run):
    _reference_question(strip_run.warehouse)
    _verdict(strip_run.warehouse, "q9", {"inconsistent": False, "reference": {
        "columns": ["region", "net"], "row_count": 2, "rows": [["North", "1.2"], ["South", "0.8"]]}})

    assert _reference(strip_run) == {"sql": REFERENCE_SQL, "result": {
        "columns": ["region", "net"], "row_count": 2, "rows": [["North", "1.2"], ["South", "0.8"]], "rows_cut": False}}


def test_wi_ux2_06_a_kept_result_of_more_rows_than_shown_says_it_was_cut(strip_run):
    rows = [[f"r{i}", str(i)] for i in range(QUERY_RESULT_ROWS + 10)]
    _reference_question(strip_run.warehouse)
    _verdict(strip_run.warehouse, "q9", {"reference": {"columns": ["region", "net"], "row_count": 80, "rows": rows}})

    result = _reference(strip_run)["result"]
    assert (result["row_count"], len(result["rows"]), result["rows_cut"]) == (80, QUERY_RESULT_ROWS, True)


def test_wi_ux2_06_a_run_graded_before_uc_1_21_gives_the_query_with_no_result(strip_run):
    _reference_question(strip_run.warehouse)
    _verdict(strip_run.warehouse, "q9", {"inconsistent": False})

    assert _reference(strip_run) == {"sql": REFERENCE_SQL, "result": None}


def test_wi_ux2_06_a_question_with_no_reference_query_has_no_reference(strip_run):
    # The strip fixture's q1 carries reference SQL (CD2f: rows_match), so the no-reference cases use their own IDs.
    _reference_question(strip_run.warehouse, qid="q-none", sql=None)
    _reference_question(strip_run.warehouse, qid="q-blank", sql="  ")

    assert (_reference(strip_run, "q-none"), _reference(strip_run, "q-blank")) == (None, None)


@pytest.mark.parametrize("kept", [
    "not a dict",
    {"columns": "region", "row_count": 1, "rows": [["North"]]},
    {"columns": ["region", 7], "row_count": 1, "rows": [["North", "1"]]},
    {"columns": ["region", "net"], "row_count": 1, "rows": [["North"]]},  # a row narrower than its columns
    {"columns": ["region", "net"], "row_count": 1, "rows": "North"},
    {"columns": ["region", "net"], "row_count": True, "rows": [["North", "1"]]},
    {"columns": ["region", "net"], "row_count": 0, "rows": [["North", "1"]]},  # fewer than it shows
    {"columns": ["region", "net"], "row_count": "1", "rows": [["North", "1"]]},
    {"columns": ["region", "net"], "rows": [["North", "1"]]},
    {"columns": [], "row_count": 1, "rows": [[]]},  # api 1.25: no columns
], ids=["not_dict", "columns_text", "column_not_text", "narrow_row", "rows_text", "count_bool", "count_short",
        "count_text", "no_count", "no_columns"])
def test_wi_ux2_06_a_kept_result_of_the_wrong_shape_is_no_result(strip_run, kept):
    _reference_question(strip_run.warehouse)
    _verdict(strip_run.warehouse, "q9", {"reference": kept})

    assert _reference(strip_run) == {"sql": REFERENCE_SQL, "result": None}


KEPT = {"columns": ["region", "net"], "row_count": 1, "rows": [["North", "1.2"]]}


@pytest.mark.parametrize("reason", ["reference_failed", "reference_no_access", "no_reference_sql"])
def test_wi_ux2_06_a_reference_failure_verdict_shows_no_comparison_whatever_was_kept(strip_run, reason):
    """G-JDG-26: the verdict says the reference wasn't usable, so a kept result is never shown
    as the value the answer was compared with."""
    _reference_question(strip_run.warehouse)
    _verdict(strip_run.warehouse, "q9", {"reference": KEPT}, outcome="not_evaluable", reason=reason)

    assert _reference(strip_run) == {"sql": REFERENCE_SQL, "result": None}


@pytest.mark.parametrize(("outcome", "reason"), [("pass", None), ("fail", "rows_differ"),
                                                 ("not_evaluable", "projection_too_large")])
def test_wi_ux2_06_any_other_verdict_shows_what_grade_compared_with(strip_run, outcome, reason):
    """G-JDG-26: the reference ran, so its result is shown whatever the answer's verdict."""
    _reference_question(strip_run.warehouse)
    _verdict(strip_run.warehouse, "q9", {"reference": KEPT}, outcome=outcome, reason=reason)

    assert _reference(strip_run)["result"] == {**KEPT, "rows_cut": False}


def test_wi_ux2_06_a_result_kept_on_a_repeat_row_is_never_shown(strip_run):
    """Only the combined verdict's evidence is read."""
    _reference_question(strip_run.warehouse)
    _verdict(strip_run.warehouse, "q9", {"reference": KEPT}, repeat=1)

    assert _reference(strip_run) == {"sql": REFERENCE_SQL, "result": None}
