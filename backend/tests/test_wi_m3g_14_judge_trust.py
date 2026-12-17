""" (uc 1.34 calibrations), as JUDGE-1 (api 1.195) amends it: no per-run
calibration reaches a user. The scorecard's judge_trust is always empty, whatever calibration rows an older run
wrote, and the judge's verdicts count in the answer whatever such a row says. Judge quality is a release test
(packages/genie-one-eval/tests/unit/test_judge1_release.py).

The warehouse is SQLite (_g1e_fakes). Synthetic data only."""

from __future__ import annotations

import pytest

from backend.tests._g1e_fakes import (  # noqa: F401 - g1e is a fixture
    RUN_A,
    contract,
    g1e,
    validate_against,
)
from backend.tests._g1e_scorecard_rig import SCOPE, TABLES, item_row, seed_run

URL = f"/runs/{RUN_A}/scorecard/by-level"
CALIBRATIONS = (*TABLES, "calibrations")


def _seed(g1e, calibration: dict | None, judged: str = "pass"):
    g1e.warehouse.create_contract_tables(*CALIBRATIONS)
    items = [item_row(f"c-{i}", "certified") for i in range(5)]
    seed_run(g1e.warehouse, items, {f"c-{i}": "pass" for i in range(5)},
             extra=tuple((f"c-{i}", "correctness", judged, None, "ai") for i in range(5)))
    if calibration is not None:
        g1e.warehouse.insert("calibrations", run_id=RUN_A, judge="correctness", scope_id=SCOPE, scope_version=3,
                             planted=15, computed_at="2026-11-20T10:09:00+00:00", **calibration)


def _body(g1e) -> dict:
    response = g1e.get(URL)
    assert response.status_code == 200, response.text
    body = response.json()
    validate_against(contract("api/openapi.yaml"), "LevelScorecard", body)
    return body


@pytest.mark.parametrize("calibration", [
    None,  # no calibration ran (every run from JUDGE-1 on)
    {"status": "calibrated", "reason": None, "pairs": 30, "kappa": 0.8},
    {"status": "calibrated", "reason": None, "pairs": 12, "kappa": 1.0},  # an older row under 30 pairs
    {"status": "uncalibrated", "reason": "below_bar", "pairs": 30, "kappa": 0.5},
])
def test_judge1_no_judge_trust_is_shown_whatever_an_older_runs_calibration_row_says(g1e, calibration):
    _seed(g1e, calibration)
    body = _body(g1e)
    assert body["judge_trust"] == []
    assert "calibrat" not in repr(body).lower()
