"""AC-.2 and 19.3: resolve, the default plan, plan saves and briefs.

The engine's resolver and planner run for real. The resolver gets the
caller's token for Genie Agents and dashboards and the app service principal for tables and
metric views; the service principal's client is never asked for an agent or dashboard.
: a resolve updates the latest version's resolution in
place and a plan save its plan, and neither writes a version. A brief is one
gateway call, through the engine's counted GenerateCompleter on the service principal.
"""

from __future__ import annotations

import json
import logging
from typing import ClassVar

import pytest
from genie_one_eval.contracts import scope as scope_contract

from backend.services import genie_one_eval_scopes as scopes
from backend.tests._g1e_fakes import CATALOG, SCHEMA, contract, g1e, validate_against  # noqa: F401
from backend.tests._g1e_scopes_rig import (  # noqa: F401
    AGENT,
    CALLER,
    DASHBOARD,
    MV,
    ORDERS,
    SCOPE,
    SECRET,
    rig,
)

API = "api/openapi.yaml"
# A Genie Agent or dashboard is never named on create. The data it reads is named,
# and the agent and dashboard are found from it (the reverse reach); their reads as the caller are the same.
EVERY_SOURCE = [{"kind": "metric_view", "ref": MV}, {"kind": "table", "ref": ORDERS}]


class FakeCompleter:
    """Stands in for scorers/ai.GenerateCompleter: records how it was built and each call."""

    built: ClassVar[list[dict]] = []
    prompts: ClassVar[list[dict]] = []
    answer: str | Exception = ""

    def __init__(self, workspace_client, endpoint, prompts, *, kind, calls, run_id, sleep=None, scope=None,
                 attempts=2):
        FakeCompleter.built.append({"client": workspace_client, "endpoint": endpoint, "kind": kind,
                                    "prompts": (prompts.catalog, prompts.schema), "scope": scope,
                                    "attempts": attempts})

    def __call__(self, prompt, fields):
        FakeCompleter.prompts.append(fields)
        if isinstance(FakeCompleter.answer, Exception):
            raise FakeCompleter.answer
        return FakeCompleter.answer


@pytest.fixture
def gateway(rig, monkeypatch):  # noqa: F811
    from genie_one_eval.scorers import ai

    monkeypatch.setenv("G1E_LLM_ENDPOINT", "plan-route")
    monkeypatch.setattr(ai, "GenerateCompleter", FakeCompleter)
    FakeCompleter.built, FakeCompleter.prompts = [], []
    FakeCompleter.answer = json.dumps({"cells": [{
        "asset_ref": MV, "shape": "aggregation", "route_type": "metric_view", "measure": "net_revenue",
        "group_by": ["region"], "filters": [], "time_grain": None, "target_count": 5}]})
    return FakeCompleter


# ── resolve ──────────────────────────────────────────────────────────

def test_wi_m3g_19_resolve_reads_agents_and_dashboards_as_the_caller_and_data_as_the_sp(rig):  # noqa: F811
    body = rig.resolved(assets=EVERY_SOURCE)
    # D1 (restated 2026-12-02): the candidates are listed once, at resolve, then the agent is read as the caller; a
    # dashboard is a candidate only from the identity snapshot, which this case doesn't seed, so it is not read here
    assert rig.user.calls == ["GET /api/2.0/genie/spaces", f"genie.get_space {AGENT}"]
    assert rig.sp_asked_for_agents() == []
    assert {c for c in rig.ws.calls if c.startswith("tables.get")} >= {
        f"tables.get {MV}", f"tables.get {ORDERS}"}
    by_ref = {a["ref"]: a for a in body["resolution"]["assets"]}
    assert by_ref[AGENT]["read_as"] == "user" and by_ref[MV]["read_as"] == "app_sp"
    assert {a["status"] for a in by_ref.values() if a["ref"] != ORDERS} == {"ok"}
    assert by_ref[ORDERS]["status"] == "no_metadata_access"  # its columns are empty: listed unread
    assert body["version"] == 1 and body["resolution"]["scope_version"] == 1  #
    validate_against(contract(API), "ScopeResolveResponse", body)


def test_wi_m3g_19_the_resolution_and_readiness_are_saved_on_the_version_it_resolves(rig):  # noqa: F811
    from backend.tests._g1e_scopes_rig import seed_identity_snapshot

    # D1 (restated 2026-12-02): the dashboard is a candidate from the identity snapshot, so the snapshot is seeded; it reads
    # the table in scope, so it is found from it and its dataset is the statement the readiness counts
    seed_identity_snapshot(rig)
    assert rig.create(assets=EVERY_SOURCE).status_code == 201
    (first,) = rig.scope_rows()
    response = rig.post(f"/scopes/{SCOPE}/resolve")
    assert response.status_code == 200, response.text
    body = response.json()
    # (uc 1.59): the version it resolved holds the result; no version is written.
    (second,) = rig.scope_rows()
    assert (second["version"], second["created_by"], second["plan_json"]) == (1, CALLER, None)
    resolution = json.loads(second["resolved_assets_json"])
    readiness = json.loads(second["readiness_json"])
    assert resolution == scope_contract.Resolution.model_validate(resolution).model_dump(mode="json")
    assert readiness == scope_contract.Readiness.model_validate(readiness).model_dump(mode="json")
    # scope 1.23: the stored resolution keeps its curated statements; the one served never does (the resolving
    # user's token read them, models.Resolution.from_stored)
    served = {k: v for k, v in resolution.items() if k != "curated"}
    assert "curated" in resolution and "curated" not in body["resolution"]
    assert served == body["resolution"] and readiness == body["readiness"]
    # the agent's benchmark question carries no id, so curated_sql.py refuses it (no_id); the dashboard's dataset is
    # the one statement accepted, and readiness counts the accepted statements
    assert [r["code"] for r in resolution["curated"]["refused"]] == ["no_id"]
    assert readiness["agents"] == 1 and readiness["curated_sql"] == 1
    assert second["definition_json"] == first["definition_json"]  # the definition is untouched: only a save changes it
    got = rig.get(f"/scopes/{SCOPE}").json()
    assert got["resolution"] == served and got["readiness"] == readiness


def test_wi_m3g_19_resolve_without_the_callers_token_reads_nothing_as_the_sp(rig):  # noqa: F811
    assert rig.create(assets=EVERY_SOURCE).status_code == 201

    def no_token():
        raise RuntimeError("This operation requires user authorization")

    rig.monkeypatch.setattr(scopes, "require_obo_workspace_client", no_token)
    rig.ws.calls.clear()
    response = rig.post(f"/scopes/{SCOPE}/resolve")
    # (pre-walk review 2 A24, api 1.151): the cause, in a code, never a generic 502.
    assert response.status_code == 409
    assert response.json() == {"detail": scopes.USER_TOKEN_MISSING_DETAIL, "code": "user_token_missing"}
    assert "This operation requires" not in response.text  # the SDK's message is never passed on
    assert rig.ws.calls == [] and rig.user.calls == []
    assert len(rig.scope_rows()) == 1


def test_q26i_resolve_with_no_warehouse_is_409_warehouse_not_configured_and_reads_nothing(rig):  # noqa: F811
    """(pre-walk review 2 A24, api 1.151)."""
    assert rig.create(assets=EVERY_SOURCE).status_code == 201
    for name in ("SQL_WAREHOUSE_ID", "GSO_WAREHOUSE_ID"):
        rig.monkeypatch.delenv(name, raising=False)
    rig.ws.calls.clear()
    response = rig.post(f"/scopes/{SCOPE}/resolve")
    assert response.status_code == 409
    assert response.json() == {"detail": scopes.WAREHOUSE_NOT_CONFIGURED_DETAIL, "code": "warehouse_not_configured"}
    assert rig.ws.calls == [] and rig.user.calls == []


def test_wi_m3g_19_a_scope_over_the_cap_is_422_scope_too_large_with_count_and_cap(rig):  # noqa: F811
    """G-SCP-01, the route."""
    # D1 (restated 2026-12-02): the found agent and dashboard never count toward asset_cap; the two data assets do
    assert rig.create(assets=EVERY_SOURCE, asset_cap=1).status_code == 201
    response = rig.post(f"/scopes/{SCOPE}/resolve")
    assert response.status_code == 422
    assert response.json() == {
        "detail": "This scope resolves to 2 assets, over the cap of 1. Narrow it.",
        "code": "scope_too_large", "count": 2, "cap": 1}
    assert len(rig.scope_rows()) == 1


def test_wi_m3g_19_an_unreadable_agent_is_listed_excluded_never_dropped(rig):  # noqa: F811
    rig.user.fail.add("get_space")
    body = rig.resolved(assets=EVERY_SOURCE)
    assert body["resolution"]["excluded"] == [
        {"kind": "genie_agent", "ref": AGENT, "reason": "no_metadata_access"}]
    assert SECRET not in json.dumps(body)


FINANCE = {"domain_id": None, "tag_key": "syn_finance", "name": "Finance"}


def _stored_resolution(rig) -> dict:
    return json.loads(max(rig.scope_rows(), key=lambda r: r["version"])["resolved_assets_json"])


def test_q26k_resolve_records_each_domains_owners_as_the_resolving_person_sees_them(rig):  # noqa: F811
    """Accepted Q1 (package/scope 1.37): GET /api/2.0/domains with the caller's own token; the Business and
    Technical owner IDs are stored with the resolution, by tag key, and never served (as curated isn't)."""
    rig.user.domains = [{"domain_id": "dom-1", "tag_key": "syn_finance", "name": "Finance",
                         "business_owner_ids": ["111"], "technical_owner_ids": ["333", "444"]},
                        {"domain_id": "dom-2", "tag_key": "syn_other", "business_owner_ids": ["999"]}]
    assert rig.create(assets=EVERY_SOURCE, domains=[FINANCE]).status_code == 201
    served = rig.post(f"/scopes/{SCOPE}/resolve")
    assert "GET /api/2.0/domains" in rig.user.calls
    assert _stored_resolution(rig)["domain_owners"] == [
        {"tag_key": "syn_finance", "business_owner_ids": ["111"], "technical_owner_ids": ["333", "444"]}]
    assert "domain_owners" not in served.text and "domain_owners" not in rig.get(f"/scopes/{SCOPE}").text
    stored_definition = json.loads(max(rig.scope_rows(), key=lambda r: r["version"])["definition_json"])
    assert "business_owner_ids" not in json.dumps(stored_definition)  # uc 1.59: the definition never changes in place


def test_q26k_with_the_callers_domains_unreadable_resolve_records_no_owners_never_a_guess(rig):  # noqa: F811
    rig.user.domains = None  # the Domains API refuses this caller
    assert rig.create(assets=EVERY_SOURCE, domains=[FINANCE]).status_code == 201
    rig.post(f"/scopes/{SCOPE}/resolve")
    assert "domain_owners" not in _stored_resolution(rig)


def test_wi_m3g_19_resolving_an_unknown_scope_is_404(rig):  # noqa: F811
    assert rig.post("/scopes/nope/resolve").status_code == 404


# ── plans ────────────────────────────────────────────────────────────

def test_wi_m3g_19_with_no_saved_plan_the_plan_route_returns_the_planners_default(rig):  # noqa: F811
    from genie_one_eval.generate.plan import default_plan
    from genie_one_eval.generate.semantics import metric_view_semantics

    from backend.tests._g1e_scopes_rig import MV_COLUMNS, MV_YAML

    rig.resolved()
    response = rig.get(f"/scopes/{SCOPE}/plan")
    assert response.status_code == 200, response.text
    plan = response.json()
    assert (plan["source"], plan["plan_version"], plan["scope_version"]) == ("default", None, 1)  #
    row = rig.scope_rows()[-1]
    expected = default_plan(
        json.loads(row["definition_json"]), json.loads(row["resolved_assets_json"]),
        [metric_view_semantics(MV, MV_YAML, column_types=MV_COLUMNS)],
        created_by=CALLER, created_at=plan["created_at"]).plan
    assert plan["cells"] == expected["cells"] and plan["cells"]
    # W6 (scope 1.24): the rig's tag reads are refused, so the view's certification is unknown and its cells say so;
    # the out-of-scope and ambiguous draft cells name no reason the contract has
    # D1 (restated 2026-12-02): the Genie Agent is found from the table it reads, so it is a route and its hand-off cell
    # is planned (routing, handoff); the certification and draft levels are unchanged
    assert {(c["forecast_strength"], c["forecast_reason"]) for c in plan["cells"]} == {
        ("inferred", "certification_unknown"), ("draft", None), ("routing", "handoff")}
    assert plan["not_planned"] == []  # known: every cell emitted, never null on an unsaved plan
    assert row["plan_json"] is None
    validate_against(contract(API), "Plan", plan)


def test_wi_m3g_19_a_brief_cell_the_planner_wont_emit_is_in_not_planned_with_its_code(rig, gateway):  # noqa: F811
    rig.resolved()
    kept = {"asset_ref": MV, "shape": "aggregation", "route_type": "metric_view", "measure": "net_revenue",
            "group_by": ["region"], "filters": [], "time_grain": None}
    grouped_and_filtered = {**kept, "filters": [{"dimension": "region", "op": "eq", "values": ["EMEA"]}]}
    gateway.answer = json.dumps({"cells": [{**kept, "target_count": 5},
                                           {**grouped_and_filtered, "target_count": 3}]})
    response = rig.post(f"/scopes/{SCOPE}/plan/brief", json={"brief": "Revenue by region, EMEA too"})
    assert response.status_code == 200, response.text
    plan = response.json()
    assert [(c["group_by"], c["filters"]) for c in plan["cells"]] == [(["region"], [])]
    assert plan["not_planned"] == [{**grouped_and_filtered, "code": "filtered_dimension_grouped"}]
    validate_against(contract(API), "Plan", plan)


def test_wi_m3g_19_a_stored_plan_has_not_planned_null(rig):  # noqa: F811
    saved = rig.saved_plan()
    assert saved["not_planned"] is None
    assert rig.get(f"/scopes/{SCOPE}/plan").json()["not_planned"] is None
    assert rig.get(f"/scopes/{SCOPE}").json()["plan"]["not_planned"] is None


def test_wi_m3g_19_a_plan_saved_before_1_24_reads_each_cells_forecast_reason_live(rig):  # noqa: F811
    """W6 (scope 1.24, 1.21): a plan stored without forecast_reason, with a stale forecast_strength, reads with each
    cell's forecast recomputed live by the planner's own function, the one the estimate reads."""
    from genie_one_eval.generate.plan import default_plan
    from genie_one_eval.generate.semantics import metric_view_semantics

    from backend.tests._g1e_scopes_rig import MV_COLUMNS, MV_YAML

    rig.saved_plan()
    stored = rig.warehouse.db.execute("SELECT plan_json FROM scopes WHERE plan_json IS NOT NULL").fetchall()
    assert stored
    old = json.loads(stored[0][0])
    for cell in old["cells"]:
        cell.pop("forecast_reason", None)
        cell["forecast_strength"] = "certified"  # stale: a plan saved before the live recompute
    rig.warehouse.db.execute("UPDATE scopes SET plan_json = ? WHERE plan_json IS NOT NULL", (json.dumps(old),))
    rig.warehouse.db.commit()

    response = rig.get(f"/scopes/{SCOPE}/plan")
    assert response.status_code == 200, response.text
    plan = response.json()
    assert plan["plan_version"] == 1
    row = rig.scope_rows()[-1]
    expected = default_plan(
        json.loads(row["definition_json"]), json.loads(row["resolved_assets_json"]),
        [metric_view_semantics(MV, MV_YAML, column_types=MV_COLUMNS)],
        created_by=CALLER, created_at=plan["created_at"]).plan
    by_id = {c["cell_id"]: (c["forecast_strength"], c["forecast_reason"]) for c in expected["cells"]}
    assert {c["cell_id"]: (c["forecast_strength"], c["forecast_reason"]) for c in plan["cells"]} == by_id
    # D1 (restated 2026-12-02): the found Genie Agent's hand-off cell ("handoff") joins the reasons the plan names
    assert {c["forecast_reason"] for c in plan["cells"]} == {"certification_unknown", None, "handoff"}
    validate_against(contract(API), "Plan", plan)


def test_wi_m3g_19_saving_a_plan_writes_the_next_plan_version_on_the_latest_version_in_place(rig):  # noqa: F811
    # follow-up (uc 1.59): neither the resolve nor the plan save writes a version, so it stays version 1.
    saved = rig.saved_plan()
    assert (saved["plan_version"], saved["scope_version"], saved["source"]) == (1, 1, "edited")
    rows = rig.scope_rows()
    assert [r["version"] for r in rows] == [1]
    stored = json.loads(rows[0]["plan_json"])
    assert "not_planned" not in stored and "needs_recheck" not in stored
    assert {**stored, "not_planned": None} == {**scope_contract.parse_plan(stored).model_dump(mode="json"),
                                               "not_planned": None} == saved
    assert json.loads(rows[0]["resolved_assets_json"])["scope_version"] == 1
    assert json.loads(rows[0]["readiness_json"])["scope_version"] == 1
    cells = saved["cells"]
    again = rig.put(f"/scopes/{SCOPE}/plan", json={"source": "edited", "cells": cells})
    assert again.status_code == 200
    assert (again.json()["plan_version"], again.json()["scope_version"]) == (2, 1)
    assert [r["version"] for r in rig.scope_rows()] == [1]
    assert rig.get(f"/scopes/{SCOPE}/plan").json() == again.json()
    (summary,) = rig.get("/scopes").json()
    assert summary["plan_version"] == 2 == rig.get(f"/scopes/{SCOPE}").json()["plan"]["plan_version"]


def test_wi_m3g_19_a_re_resolve_keeps_the_versions_saved_plan_and_plan_version_counts_on(rig):  # noqa: F811
    # A resolve that changes nothing updates the latest
    # version in place, its saved plan kept and valid; the next plan save is plan_version 2 on the same version.
    rig.saved_plan()
    assert rig.post(f"/scopes/{SCOPE}/resolve").status_code == 200
    assert rig.get(f"/scopes/{SCOPE}").json()["plan"]["plan_version"] == 1
    assert [r["version"] for r in rig.scope_rows()] == [1]
    plan = rig.get(f"/scopes/{SCOPE}/plan").json()
    response = rig.put(f"/scopes/{SCOPE}/plan", json={"source": "edited", "cells": plan["cells"]})
    assert (response.json()["plan_version"], response.json()["scope_version"]) == (2, 1)


def _one_cell(rig, **change):  # noqa: F811
    rig.resolved()
    cell = rig.get(f"/scopes/{SCOPE}/plan").json()["cells"][0]
    return {"source": "edited", "cells": [{**cell, **change}]}


def test_wi_m3g_19_a_saved_cell_outside_the_scope_is_422_asset_outside_scope(rig):  # noqa: F811
    response = rig.put(f"/scopes/{SCOPE}/plan", json=_one_cell(rig, asset_ref="main.demo.other"))
    assert response.status_code == 422
    assert response.json() == {"detail": "asset_outside_scope: main.demo.other",
                               "code": "asset_outside_scope", "asset": "main.demo.other"}
    assert len(rig.scope_rows()) == 1  # The resolve wrote no version, and the refusal none either


def test_wi_m3g_19_a_stale_cell_id_is_422_cell_id_invalid_naming_it(rig):  # noqa: F811
    body = _one_cell(rig)
    cell = body["cells"][0]
    cell["shape"] = "top_n" if cell["shape"] != "top_n" else "aggregation"
    cell_id = cell["cell_id"]
    response = rig.put(f"/scopes/{SCOPE}/plan", json=body)
    assert response.status_code == 422
    assert response.json() == {"detail": f"cell_id_invalid: {cell_id} stale",
                               "code": "cell_id_invalid", "cell_id": cell_id}
    assert len(rig.scope_rows()) == 1  #


def test_wi_m3g_19_a_cell_grouping_by_its_filtered_dimension_is_422(rig):  # noqa: F811
    body = _one_cell(rig, group_by=["region"],
                     filters=[{"dimension": "region", "op": "eq", "values": ["EMEA"]}])
    response = rig.put(f"/scopes/{SCOPE}/plan", json=body)
    assert response.status_code == 422
    assert response.json()["code"] == "filtered_dimension_grouped"
    assert response.json()["cell_id"] == body["cells"][0]["cell_id"]


def test_wi_m3g_19_planning_an_unresolved_scope_is_409_scope_not_resolved(rig, gateway):  # noqa: F811
    assert rig.create().status_code == 201
    expected = {"detail": "Resolve the scope before planning", "code": "scope_not_resolved"}
    for response in (rig.get(f"/scopes/{SCOPE}/plan"),
                     rig.put(f"/scopes/{SCOPE}/plan", json={"source": "edited", "cells": []}),
                     rig.post(f"/scopes/{SCOPE}/plan/brief", json={"brief": "revenue"})):
        assert response.status_code == 409 and response.json() == expected
    assert gateway.prompts == []
    assert len(rig.scope_rows()) == 1


def test_wi_m3g_19_a_table_with_no_semantics_is_unread_and_the_plan_has_no_cell_on_it(rig):  # noqa: F811
    """Review C P2-4 (AC-26.7): a table whose semantics don't read is listed unread; the plan skips it, never refuses
    the scope."""
    rig.resolved(assets=[{"kind": "table", "ref": ORDERS}])
    response = rig.get(f"/scopes/{SCOPE}/plan")
    assert response.status_code == 200, response.text
    assert ORDERS not in {c["asset_ref"] for c in response.json()["cells"]}


def test_wi_m3g_19_a_brief_is_one_gateway_call_on_the_sp_and_is_not_stored(rig, gateway):  # noqa: F811
    rig.resolved()
    rig.user.calls.clear()  # the setup's resolve lists the candidates once; the brief itself must read nothing
    rows = len(rig.scope_rows())
    response = rig.post(f"/scopes/{SCOPE}/plan/brief", json={"brief": "Revenue by region"})
    assert response.status_code == 200, response.text
    plan = response.json()
    assert (plan["source"], plan["brief"], plan["plan_version"]) == ("brief", "Revenue by region", None)
    assert [c["target_count"] for c in plan["cells"]] == [5]
    assert len(gateway.prompts) == 1 and gateway.prompts[0]["brief"] == "Revenue by region"
    assert gateway.built == [{"client": rig.ws, "endpoint": "plan-route", "kind": "generate_plan",
                              "prompts": (CATALOG, SCHEMA),  # the engine schema's registry
                              "scope": SCOPE.replace("-", "_"),  # wi_m3g_28: its gateway scope tag
                              "attempts": 1}]  # One request a call; the planner's repair is its retry
    assert rig.user.calls == []
    assert len(rig.scope_rows()) == rows
    validate_against(contract(API), "Plan", plan)


def test_wi_m3g_19_a_brief_naming_an_asset_outside_the_scope_is_422_naming_it(rig, gateway):  # noqa: F811
    rig.resolved()
    response = rig.post(f"/scopes/{SCOPE}/plan/brief",
                        json={"brief": "Compare main.demo.mv_revenue with main.hr.salaries"})
    assert response.status_code == 422
    assert response.json() == {"detail": "asset_outside_scope: main.hr.salaries",
                               "code": "asset_outside_scope", "asset": "main.hr.salaries"}
    assert gateway.prompts == []


def test_wi_m3g_19_a_failed_gateway_call_is_502_with_no_gateway_text(rig, gateway, caplog):  # noqa: F811
    rig.resolved()
    gateway.answer = RuntimeError(SECRET)
    with caplog.at_level(logging.DEBUG):
        response = rig.post(f"/scopes/{SCOPE}/plan/brief", json={"brief": "Revenue by region"})
    assert response.status_code == 502
    assert response.json() == {"detail": "Planning from the brief failed: brief_call_failed"}
    assert SECRET not in caplog.text


def test_wi_m3g_19_no_gateway_route_is_502_brief_call_failed(rig):  # noqa: F811
    rig.resolved()
    response = rig.post(f"/scopes/{SCOPE}/plan/brief", json={"brief": "Revenue by region"})
    assert response.status_code == 502
    assert response.json()["detail"] == "Planning from the brief failed: brief_call_failed"


def test_wi_m3g_19_an_unusable_brief_answer_is_422_brief_invalid_without_model_text(rig, gateway):  # noqa: F811
    rig.resolved()
    cell = {"asset_ref": MV, "shape": "aggregation", "route_type": "metric_view",
            "measure": f"{SECRET} on x", "group_by": [], "filters": [], "time_grain": None,
            "target_count": 1}
    gateway.answer = json.dumps({"cells": [cell]})
    response = rig.post(f"/scopes/{SCOPE}/plan/brief", json={"brief": "Revenue by region"})
    assert response.status_code == 422
    assert response.json() == {"detail": f"brief_invalid: measure on {MV}", "code": "brief_invalid"}
    gateway.answer = f"not json {SECRET}"
    response = rig.post(f"/scopes/{SCOPE}/plan/brief", json={"brief": "Revenue by region"})
    assert response.json() == {"detail": "brief_invalid: not one JSON object with cells",
                               "code": "brief_invalid"}
    gateway.answer = json.dumps({"cells": [{**cell, "measure": "net_revenue",
                                            "asset_ref": f"{SECRET} prose"}]})
    response = rig.post(f"/scopes/{SCOPE}/plan/brief", json={"brief": "Revenue by region"})
    assert response.status_code == 422
    assert response.json() == {"detail": "asset_outside_scope", "code": "asset_outside_scope"}
