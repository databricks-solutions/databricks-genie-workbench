""", the app-backend part of AC-.2 /.3: GET /runs/{run_id}
serves `CheckOutcome.object` (api/openapi.yaml 1.5).

`object` is the object the app service principal can't read, as the question set's own
reference_sql names it. It is set only when the reason is `reference_no_access`, read
from the combined repeat-0 score's `evidence_json.object` (ai-engineer writes it), and
never from the raw error.
"""

from __future__ import annotations

import json

import pytest

from backend.tests._g1e_fakes import QS_DIR, RUN_A, g1e  # noqa: F401 - g1e is a fixture

OBJECT = "main.finance.revenue"
RAW_ERROR = ("[INSUFFICIENT_PERMISSIONS] User does not have SELECT on Table "
             "'main.finance.revenue_secret' at https://workspace.example.com")


def _seed(warehouse, combined: dict, per_repeat: dict | None = None) -> None:
    """RUN_A with one question; ``combined`` is its rows_match repeat-0 row."""
    warehouse.create_runs_table()
    warehouse.create_job_tables()
    warehouse.insert(
        "runs", run_id=RUN_A, question_set_ref=f"{QS_DIR}/finance.yaml", status="succeeded",
        phase="publish", triggered_by="admin@example.com", eval_identity="app", repeats=2,
        started_at="2026-10-30T10:00:00+00:00")
    warehouse.insert("questions", run_id=RUN_A, question_id="q-01", kind="target",
                     question="Net revenue last quarter?")
    warehouse.insert("scores", run_id=RUN_A, question_id="q-01", repeat=0, check_id="rows_match",
                     grader_kind="exact", **combined)
    warehouse.insert("scores", run_id=RUN_A, question_id="q-01", repeat=0,
                     check_id="citation_match", outcome="pass", grader_kind="exact")
    if per_repeat is not None:
        warehouse.insert("scores", run_id=RUN_A, question_id="q-01", repeat=1,
                         check_id="rows_match", grader_kind="exact", **per_repeat)


def _checks(rig) -> dict[str, dict]:
    response = rig.get(f"/runs/{RUN_A}")
    assert response.status_code == 200, response.text
    [question] = response.json()["questions"]
    return {c["check_id"]: c for c in question["checks"]}


def _no_access(evidence: dict) -> dict:
    return {"outcome": "not_evaluable", "reason": "reference_no_access",
            "evidence_json": json.dumps({"schema_version": 1, **evidence})}


def test_wi_m1_20_reference_no_access_names_the_object(g1e):
    _seed(g1e.warehouse, _no_access({"identity": "app_sp", "object": OBJECT}))

    checks = _checks(g1e)

    assert checks["rows_match"] == {"check_id": "rows_match", "outcome": "not_evaluable",
                                    "reason": "reference_no_access", "object": OBJECT}
    assert checks["citation_match"]["object"] is None


def test_wi_m1_20_the_raw_error_is_never_served(g1e):
    _seed(g1e.warehouse, _no_access({"object": OBJECT, "error": RAW_ERROR,
                                     "message": RAW_ERROR}))

    response = g1e.get(f"/runs/{RUN_A}")

    assert _checks(g1e)["rows_match"]["object"] == OBJECT
    for leaked in ("INSUFFICIENT_PERMISSIONS", "revenue_secret", "workspace.example.com"):
        assert leaked not in response.text


@pytest.mark.parametrize("reason", ["reference_failed", "rows_differ", None])
def test_wi_m1_20_object_only_for_reference_no_access(g1e, reason):
    _seed(g1e.warehouse, {"outcome": "not_evaluable" if reason != "rows_differ" else "fail",
                          "reason": reason,
                          "evidence_json": json.dumps({"schema_version": 1, "object": OBJECT})})

    assert _checks(g1e)["rows_match"]["object"] is None


@pytest.mark.parametrize("evidence", [{}, {"object": ""}, {"object": "   "}, {"object": 7},
                                      {"object": ["main.finance.revenue"]}, {"object": None}])
def test_wi_m1_20_no_usable_object_is_null(g1e, evidence):
    _seed(g1e.warehouse, _no_access(evidence))

    assert _checks(g1e)["rows_match"]["object"] is None


def test_wi_m1_20_unreadable_evidence_is_null(g1e):
    _seed(g1e.warehouse, {"outcome": "not_evaluable", "reason": "reference_no_access",
                          "evidence_json": "{not json"})

    assert _checks(g1e)["rows_match"]["object"] is None


def test_wi_m1_20_only_the_combined_row_is_read(g1e):
    """A per-repeat row naming an object doesn't fill a combined row that names none."""
    _seed(g1e.warehouse, _no_access({}),
          per_repeat=_no_access({"object": "main.finance.from_a_repeat"}))

    assert _checks(g1e)["rows_match"]["object"] is None
