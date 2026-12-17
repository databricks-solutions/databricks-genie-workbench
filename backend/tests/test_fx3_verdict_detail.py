"""The RT-1 verdict's parts reach the API as counts, from uc 1.64 detail_json.

Synthetic rows only. No question text, no IDs, no workspace values.
"""

from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path

import pytest
import yaml

from backend.models import Verification, VerificationDetail
from backend.services import genie_one_eval_results as results

OPENAPI = Path(__file__).resolve().parents[2] / "contracts/api/openapi.yaml"
T0 = datetime(2026, 12, 7, 12, 0, tzinfo=timezone.utc)


def _detail(**over) -> dict:
    doc = {
        "schema_version": 1, "rule": "rt1",
        "fix": {"read": 6},
        "control": {"question_ids": ["c1", "c2", "c3", "c4", "c5", "c6"], "read": 6, "recovered": 1,
                    "not_recovered": 5, "p_value": 0.2},
        "held_out": {"question_ids": ["h1", "h2"], "read": 2, "now_pass": 1},
        "inferred": {"question_ids": ["i1"], "before": {"i1": "fail"}, "now": {"i1": "pass"}},
        "repeatability": {"question_ids": ["c2", "c4"]},
    }
    doc.update(over)
    return doc


def _row(detail_json) -> dict:
    return {
        "recommendation_id": "a" * 64, "retest_run_id": "r-retest", "before_run_id": "r-before",
        "improved": 5, "regressed": 0, "changed": 5, "p_value": 0.03,
        "must_never_break_breaks": json.dumps({"schema_version": 1, "question_ids": [], "status": "checked"}),
        "detail_json": detail_json, "result": "verified", "verified_at": T0,
    }


def test_a_row_with_detail_reads_the_counts_and_no_question_ids():
    v = results._verification(_row(json.dumps(_detail())))
    assert v.detail is not None
    dumped = json.dumps(v.model_dump(mode="json"))
    assert v.detail.control.read == 6 and v.detail.control.recovered == 1 and v.detail.control.not_recovered == 5
    assert v.detail.control.p_value == pytest.approx(0.2)
    assert (v.detail.held_out.read, v.detail.held_out.now_pass) == (2, 1)
    assert v.detail.inferred.count == 1 and v.detail.repeatability.count == 2
    assert v.detail.fix is not None and v.detail.fix.read == 6
    for qid in ("c1", "h1", "i1"):
        assert qid not in dumped


def test_a_row_from_before_uc_164_has_no_detail():
    assert results._verification(_row(None)).detail is None


@pytest.mark.parametrize("counts", [
    {"recovered": 2, "still_missing": 1, "excluded": 0, "reason": None},
    {"recovered": None, "still_missing": None, "excluded": 3, "reason": "incomparable"},
])
def test_direct_check_preserves_unknown_and_does_not_change_the_verdict(counts):
    direct = dict(schema_version=1, kind="required_citation", **counts)
    v = results._verification(_row(json.dumps(_detail(direct=direct))))
    assert v.detail.direct.model_dump() == direct
    assert v.result == "verified"
    assert "direct" not in results._verification(_row(json.dumps(_detail()))).detail.model_dump()


@pytest.mark.parametrize("change", [
    {"schema_version": 2}, {"schema_version": True}, {"links": ["q1"]}, {"kind": "never"},
    {"recovered": None}, {"still_missing": True}, {"excluded": -1}, {"recovered": 0, "still_missing": 0},
])
def test_direct_check_rejects_unrecognized_shapes(change):
    direct = {"schema_version": 1, "kind": "agent_calculation", "recovered": 1, "still_missing": 0, "excluded": 0, "reason": None}
    with pytest.raises(results.RowError, match="detail_json"):
        results._verification(_row(json.dumps(_detail(direct=direct | change))))


def test_a_row_without_the_fix_read_count_has_fix_none():
    doc = _detail()
    del doc["fix"]
    v = results._verification(_row(json.dumps(doc)))
    assert v.detail is not None and v.detail.fix is None


def test_a_detail_of_the_wrong_shape_is_a_row_error_naming_it():
    with pytest.raises(results.RowError, match="detail_json"):
        results._verification(_row(json.dumps(_detail(control="not an object"))))
    with pytest.raises(results.RowError, match="detail_json"):
        results._verification(_row(json.dumps({"schema_version": 2})))


def test_worse_reason_reads_through_and_an_unknown_one_is_a_row_error():
    v = results._verification(_row(json.dumps(_detail(worse_reason="recovered_less_than_control"))))
    assert v.detail is not None and v.detail.worse_reason == "recovered_less_than_control"
    assert results._verification(_row(json.dumps(_detail()))).detail.worse_reason is None
    with pytest.raises(results.RowError, match="detail_json"):
        results._verification(_row(json.dumps(_detail(worse_reason="guessed"))))


def test_the_model_mirrors_the_openapi_detail_schema():
    spec = yaml.safe_load(OPENAPI.read_text())
    schema = spec["components"]["schemas"]["VerificationDetail"]
    assert set(schema["required"]) == {"control", "fix", "held_out", "inferred", "repeatability"}
    assert set(VerificationDetail.model_fields) == set(schema["properties"])
    assert "detail" in spec["components"]["schemas"]["Verification"]["properties"]
    assert "detail" not in spec["components"]["schemas"]["Verification"].get("required", [])
    assert "detail" in Verification.model_fields
