"""and AC-.7 through the backend: resolve stores the scope check in readiness.

The engine's resolver, planner and scope check run for real over the scopes rig. The check is
saved on the new scopes version with the rest of readiness and answered unchanged; an asset the
app service principal can't read counts as assets_unread with its GRANT text; a planner refusal
makes the scope not plannable.
"""

from __future__ import annotations

import json

from genie_one_eval.contracts import scope as scope_contract
from genie_one_eval.generate import plan as engine_plan

from backend.tests._g1e_fakes import APP_ID, contract, g1e, validate_against  # noqa: F401
from backend.tests._g1e_scopes_rig import MV, SECRET, rig  # noqa: F401

API = "api/openapi.yaml"
HIDDEN = "main.demo.hidden"
UNREAD_SCOPE = [{"kind": "metric_view", "ref": MV}, {"kind": "table", "ref": HIDDEN}]


def _saved_check(rig) -> dict:  # noqa: F811
    return json.loads(rig.scope_rows()[-1]["readiness_json"])["scope_check"]


def test_wi_m3g_25_resolve_saves_and_answers_the_scope_check(rig):  # noqa: F811
    body = rig.resolved(assets=[{"kind": "metric_view", "ref": MV}])
    check = body["readiness"]["scope_check"]
    validate_against(contract(API), "ScopeCheck", check)
    scope_contract.ScopeCheck.model_validate(check)
    assert check == _saved_check(rig)
    assert check["thresholds"] == {"questions": 25, "held_out": 5, "strong_share": 0.6, "label": "Proposed"}
    assert check["verdict"] == "thin" and check["refusal"] is None
    assert check["forecast"]["questions"] >= 1
    codes = [r["code"] for r in check["reasons"]]
    assert codes == [c for c in scope_contract.THIN_REASONS if c in codes]
    assert "assets_unread" not in codes
    assert rig.get("/scopes/finance-revenue").json()["readiness"]["scope_check"] == check


def test_wi_m3g_25_6_a_scope_with_no_saved_plan_is_checked_against_its_default_plans_forecast(rig):  # noqa: F811
    # as restated 2026-12-12: no saved plan, so the check forecasts from the default plan, which
    # is known: real numbers, never forecast_unknown. It is the check of exactly the default plan GET /plan answers.
    from genie_one_eval.generate.scope_check import BUILT_KINDS, HOLDOUT_SHARE

    body = rig.resolved(assets=[{"kind": "metric_view", "ref": MV}])
    scope = rig.get("/scopes/finance-revenue").json()
    assert scope["plan"] is None  # nothing saved
    default = rig.get("/scopes/finance-revenue/plan").json()
    assert default["plan_version"] is None and default["source"] == "default"
    check = body["readiness"]["scope_check"]
    built = [c for c in default["cells"] if c["target_count"] >= 1 and c["route_type"] in BUILT_KINDS]
    assert check["forecast"]["questions"] == len(built) >= 1
    assert check["forecast"]["held_out"] == int(len(built) * HOLDOUT_SHARE)
    assert check["forecast"]["strong"] is not None
    assert "forecast_unknown" not in [r["code"] for r in check["reasons"]]
    # scope 1.58: it names the planner that default plan came from, the stamp the plan carries.
    assert check["planner_version"] == default["planner_version"] == engine_plan.PLANNER_VERSION


def test_wi_m3g_26_7_an_unread_asset_is_counted_with_its_grant(rig):  # noqa: F811
    body = rig.resolved(assets=UNREAD_SCOPE)
    assert body["readiness"]["no_metadata_access"] == 1
    check = body["readiness"]["scope_check"]
    (unread,) = [r for r in check["reasons"] if r["code"] == "assets_unread"]
    assert unread["number"] == 1
    # scope 1.24: a request for access raises no level, so its questions and raises_to are null
    assert unread["actions"] == [{
        "action": "request_access", "owner_role": "source_owner", "asset_ref": HIDDEN,
        # scope 1.45: the route's read; scope 1.60: to the app's own service principal, by its ID
        "grant": (f"GRANT USE CATALOG ON CATALOG `main` TO `{APP_ID}`;\n"
                  f"GRANT USE SCHEMA ON SCHEMA `main`.`demo` TO `{APP_ID}`;\n"
                  f"GRANT SELECT ON TABLE `main`.`demo`.`hidden` TO `{APP_ID}`;"),
        "questions": None, "raises_to": None, "strong_share_after": None}]  # scope 1.32
    assert check["verdict"] == "thin"
    assert SECRET not in json.dumps(body) and SECRET not in rig.scope_rows()[-1]["readiness_json"]


def test_wi_m3g_25_a_planner_refusal_is_not_plannable(rig, monkeypatch):  # noqa: F811
    def refuse(*args, **kwargs):
        raise engine_plan.PlanRefused("semantics_missing: no semantics")

    monkeypatch.setattr(engine_plan, "default_plan", refuse)
    check = rig.resolved(assets=[{"kind": "metric_view", "ref": MV}])["readiness"]["scope_check"]
    assert check["verdict"] == "not_plannable" and check["refusal"] == "semantics_missing"
    assert check["reasons"] == [] and set(check["forecast"].values()) == {None}
    assert check == _saved_check(rig)


# ── the verdict recorded with each benchmark version (api 1.32, benchmark 1.13) ──────────────

def test_wi_m3g_25_each_benchmark_version_shows_the_verdict_it_was_generated_with(rig):  # noqa: F811
    from backend.tests.test_wi_m3g_19_reads import (
        RUN_B,
        SUMMARY,
        _seed_items,
        _seed_run,
    )

    verdict = {"verdict": "thin", "reasons": ["few_questions", "assets_unread"]}
    _seed_items(rig)
    _seed_run(rig, summary={**SUMMARY, "scope_verdict": verdict})
    (only,) = rig.get("/scopes/finance-revenue/benchmarks").json()
    assert only["summary"]["scope_verdict"] == verdict
    validate_against(contract(API), "BenchmarkVersionInfo", only)
    run = rig.get(f"/scopes/finance-revenue/generate/{RUN_B}").json()
    assert run["summary"]["scope_verdict"] == verdict
    validate_against(contract(API), "GenerateRun", run)


def test_wi_m3g_25_a_recorded_verdict_off_its_contract_is_refused(rig):  # noqa: F811
    from backend.tests.test_wi_m3g_19_reads import RUN_B, SUMMARY, _seed_run

    rig.resolved()
    _seed_run(rig, summary={**SUMMARY, "scope_verdict": {"verdict": "great", "reasons": []}})
    response = rig.get(f"/scopes/finance-revenue/generate/{RUN_B}")
    assert response.json() == {"detail": "Reading the generate run failed: ValueError"}
