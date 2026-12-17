"""Each asking run carries its own clearing, from uc 1.65 asking_runs[].history, counts only. A wrong shape
reads as null, as the run-level clearing does. Synthetic rows only."""

from __future__ import annotations

import json
from pathlib import Path

import yaml

from backend.models import AskingRun, AskingRunHistory
from backend.services import genie_one_eval_results as results

OPENAPI = Path(__file__).resolve().parents[2] / "contracts/api/openapi.yaml"


def _rows(*runs) -> dict:
    return {"config_json": json.dumps({"schema_version": 1, "asking_runs": list(runs)})}


def _run(history=None, **over) -> dict:
    run = {"group_name": "Finance Analysts", "group_id": "g-1", "asking_run_id": "r-1", "status": "SUCCESS"}
    if history is not None:
        run["history"] = history
    run.update(over)
    return run


def test_a_cleared_asking_run_reads_its_count_and_no_reason():
    out = results._asking_runs(_rows(_run({"status": "cleared", "reason": None, "deleted": 3, "failed": 0})))
    assert out[0]["history"] == {"status": "cleared", "reason": None, "deleted": 3, "failed": 0}
    assert AskingRun(**out[0]).history == AskingRunHistory(status="cleared", reason=None, deleted=3, failed=0)


def test_a_not_cleared_asking_run_reads_its_reason_and_counts():
    out = results._asking_runs(_rows(_run({"status": "not_cleared", "reason": "delete_failed", "deleted": 1, "failed": 2})))
    assert out[0]["history"] == {"status": "not_cleared", "reason": "delete_failed", "deleted": 1, "failed": 2}


def test_an_asking_run_that_never_reached_its_clearing_has_no_history():
    assert results._asking_runs(_rows(_run()))[0]["history"] is None


def test_a_wrong_shape_reads_as_none():
    bad = [
        {"status": "guessed", "reason": None, "deleted": 0, "failed": 0},
        {"status": "not_cleared", "reason": "opted_out", "deleted": 0, "failed": 0},
        {"status": "cleared", "reason": None, "deleted": True, "failed": 0},
        {"status": "cleared", "reason": None, "deleted": -1, "failed": 0},
        "cleared",
    ]
    for history in bad:
        assert results._asking_runs(_rows(_run(history)))[0]["history"] is None, history


def test_the_model_mirrors_the_openapi_schema_field_for_field():
    spec = yaml.safe_load(OPENAPI.read_text())["components"]["schemas"]
    assert list(AskingRunHistory.model_fields) == list(spec["AskingRunHistory"]["properties"])
    assert list(AskingRun.model_fields) == list(spec["AskingRun"]["properties"])
    assert spec["AskingRunHistory"]["additionalProperties"] is False


def _config(*runs, preflight=None) -> str:
    doc = {"schema_version": 1, "asking_runs": list(runs)}
    if preflight is not None:
        doc["preflight"] = preflight
    return json.dumps(doc)


def test_a_group_runs_clearing_is_its_asking_runs_summed():
    cfg = _config(_run({"status": "cleared", "reason": None, "deleted": 3, "failed": 0}),
                  _run({"status": "cleared", "reason": None, "deleted": 2, "failed": 0}))
    h = results._run_clearing(cfg)
    assert (h.status, h.reason, h.deleted) == ("cleared", None, 5)


def test_a_group_runs_clearing_is_not_cleared_with_the_first_reason():
    cfg = _config(_run({"status": "cleared", "reason": None, "deleted": 3, "failed": 0}),
                  _run({"status": "not_cleared", "reason": "delete_failed", "deleted": 1, "failed": 1}))
    h = results._run_clearing(cfg)
    assert (h.status, h.reason, h.deleted) == ("not_cleared", "delete_failed", 4)


def test_a_group_run_with_no_clearing_recorded_yet_has_no_stage_clearing():
    assert results._run_clearing(_config(_run())) is None


def test_a_run_with_no_asking_runs_keeps_its_own_record():
    cfg = _config(preflight={"genie_one_history": {"status": "skipped", "reason": "asking_run", "deleted": None}})
    assert results._run_clearing(cfg) is None
