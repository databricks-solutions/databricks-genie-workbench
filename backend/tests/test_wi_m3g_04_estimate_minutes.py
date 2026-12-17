"""'s time (api 1.44, package/scope.yaml 1.12): getScopeEstimate sends estimated_minutes.

Read from the newest finished generate runs (any scope; succeeded or partial) and runs (succeeded), scaled to the
saved plan; each null with no history. Reading them writes nothing.
"""

from __future__ import annotations

import json
import math

from backend.tests._g1e_fakes import contract, g1e, validate_against  # noqa: F401
from backend.tests._g1e_scopes_rig import SCOPE, rig  # noqa: F401


def _history(rig):  # noqa: F811
    rig.warehouse.create_contract_tables("generate_runs", "runs")
    for i, (status, minutes, planned) in enumerate([("partial", 10, 20), ("failed", 1, 20), ("succeeded", 20, 20)]):
        rig.warehouse.insert(
            "generate_runs", generate_run_id=f"g{i}", scope_id=f"other-{i}", scope_version=1, plan_version=1,
            status=status, triggered_by="u", summary_json=json.dumps({"planned": planned}),
            started_at=f"2026-11-1{i}T09:00:00Z", finished_at=f"2026-11-1{i}T09:{minutes:02d}:00Z")
    rig.warehouse.insert(
        "runs", run_id="r1", question_set_ref="/Volumes/c/s/question_sets/q.yaml", status="succeeded",
        triggered_by="u", eval_identity="eval_sp", repeats=2, started_at="2026-11-12T09:00:00Z",
        finished_at="2026-11-12T09:40:00Z",
        # The run's asking window: 5 minutes of start-up, then 35 minutes over its 120 asks.
        cost_json=json.dumps({"schema_version": 1, "genie_calls": 120, "asking_window": {
            "started_at": "2026-11-12T09:05:00+00:00", "ended_at": "2026-11-12T09:40:00+00:00"}}))
    rig.warehouse.insert(
        "runs", run_id="r2", question_set_ref="/Volumes/c/s/question_sets/q.yaml", status="partial",
        triggered_by="u", eval_identity="eval_sp", repeats=2, started_at="2026-11-13T09:00:00Z",
        finished_at="2026-11-13T11:00:00Z", cost_json=json.dumps({"schema_version": 1, "genie_calls": 1}))


def test_wi_m3g_04_the_estimate_scales_the_finished_runs_time_to_the_saved_plan(rig):  # noqa: F811
    saved = rig.saved_plan()
    _history(rig)
    before = {t: rig.warehouse.rows(t) for t in ("generate_runs", "runs", "scopes")}
    response = rig.get(f"/scopes/{SCOPE}/estimate")
    assert response.status_code == 200, response.text
    body = response.json()
    questions = sum(c["target_count"] for c in saved["cells"])
    # generate: 30 min over 40 planned questions (45 s each). run: 5 minutes of start-up, then the
    # questions x repeats asks at 17.5 s each (35 minutes over 120 asks); no persona factor on the asks.
    from genie_one_eval.generate.plan import REPEATS

    run = math.ceil((300 + questions * REPEATS * 17.5) / 60)
    assert body["estimated_minutes"] == {"generate": -(-questions * 45 // 60), "run": run}
    validate_against(contract("api/openapi.yaml"), "CostEstimate", body)
    assert {t: rig.warehouse.rows(t) for t in before} == before  # read-only


def test_wi_m3g_04_with_no_finished_runs_each_figure_is_null(rig):  # noqa: F811
    rig.saved_plan()
    body = rig.get(f"/scopes/{SCOPE}/estimate").json()
    assert body["estimated_minutes"] == {"generate": None, "run": None}
    validate_against(contract("api/openapi.yaml"), "CostEstimate", body)
