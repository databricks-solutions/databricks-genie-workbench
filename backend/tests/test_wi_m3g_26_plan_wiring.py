"""a tables-only scope plans through the scope routes (New scope's plan step).

The engine's resolver and planner run for real on the scopes rig; only the service principal's ``tables.get`` answers
the table's columns. Before the plan wiring the plan route refused this scope with ``semantics_missing``.
"""

from __future__ import annotations

import json
from types import SimpleNamespace

from databricks.sdk.service.catalog import ColumnInfo

from backend.tests._g1e_fakes import g1e  # noqa: F401 - g1e is a fixture
from backend.tests._g1e_scopes_rig import (  # noqa: F401 - rig is a fixture
    AGENT,
    MV,
    ORDERS,
    SCOPE,
    rig,
    table_info,
)

COLUMNS = {"order_id": "bigint", "region": "string", "channel": "string", "order_date": "date",
           "amount": "decimal(18,2)"}


def _with_orders_columns(rig, columns=COLUMNS):  # noqa: F811
    def tables_get(full_name):
        rig.ws.calls.append(f"tables.get {full_name}")
        if full_name == ORDERS:
            return SimpleNamespace(full_name=ORDERS, table_type="MANAGED", comment=None, view_definition=None,
                                   columns=[ColumnInfo(name=n, type_text=t) for n, t in columns.items()],
                                   table_constraints=None)
        return table_info(full_name)

    rig.ws.tables = SimpleNamespace(get=tables_get)


def test_wi_m3g_26_a_tables_only_scope_plans_table_cells(rig):  # noqa: F811
    _with_orders_columns(rig)
    rig.resolved(assets=[{"kind": "table", "ref": ORDERS}])
    response = rig.get(f"/scopes/{SCOPE}/plan")
    assert response.status_code == 200, response.text
    cells = response.json()["cells"]
    data = [c for c in cells if c["route_type"] not in ("out_of_scope", "ambiguous", "follow_up")]
    # D1 (restated 2026-12-02): the found agent is a route (its hand-off cell); the table cells are unchanged
    tables = [c for c in data if c["asset_ref"] != AGENT]
    assert tables and {c["asset_ref"] for c in tables} == {ORDERS} and {c["route_type"] for c in tables} == {"table_sql"}
    # scope 1.41: an unowned numeric column that isn't
    # identifier-like is an Inferred candidate measure, so the table plans on its amount as well as its count.
    assert {c["measure"] for c in data} <= {None, "COUNT(*)", "amount"}
    assert "amount" in {c["measure"] for c in cells}


def test_wi_m3g_26_a_table_whose_read_fails_after_resolve_is_unread_and_the_rest_plans(rig):  # noqa: F811
    """Review C P2-4 (AC-26.7): a table listed ok whose columns can't be read at plan time is unread, counted under
    assets_unread, and the metric view beside it still plans. The scope is not Can't plan."""
    _with_orders_columns(rig, columns={})
    resolved = rig.resolved(assets=[{"kind": "table", "ref": ORDERS}, {"kind": "metric_view", "ref": MV}])
    check = resolved["readiness"]["scope_check"]
    assert check["verdict"] != "not_plannable"
    assert "assets_unread" in [r["code"] for r in check["reasons"]]
    assert {a["ref"]: a["status"] for a in resolved["resolution"]["assets"]}[ORDERS] == "no_metadata_access"
    response = rig.get(f"/scopes/{SCOPE}/plan")
    assert response.status_code == 200, response.text
    assert {c["asset_ref"] for c in response.json()["cells"]} == {MV, AGENT}  # The found agent's hand-off cell


def test_wi_m3g_26_a_table_read_at_resolve_but_not_at_plan_is_409_naming_it_never_planned_without(rig):  # noqa: F811
    """Round 2 re-review P1 (scope 1.21): only resolve relabels an unread asset. One read at resolve but not when the
    plan is read, or a brief is planned, is refused semantics_missing naming it; the plan never silently loses it."""
    _with_orders_columns(rig)
    rig.resolved(assets=[{"kind": "table", "ref": ORDERS}, {"kind": "metric_view", "ref": MV}])
    _with_orders_columns(rig, columns={})
    response = rig.get(f"/scopes/{SCOPE}/plan")
    assert response.status_code == 409, response.text
    assert (response.json()["code"], response.json()["asset"]) == ("semantics_missing", ORDERS)
    brief = rig.post(f"/scopes/{SCOPE}/plan/brief", json={"brief": "Revenue by region"})
    assert brief.status_code == 409, brief.text
    assert (brief.json()["code"], brief.json()["asset"]) == ("semantics_missing", ORDERS)


def test_wi_m3g_26_a_saved_plan_with_a_cell_on_a_table_read_unreadable_at_save_is_refused_naming_it(rig):  # noqa: F811
    """Review A P2-1 (scope 1.2 semantics_missing): save reads the semantics live; a cell on a table it can't read is
    refused with semantics_missing naming the table, never saved on what the stored row says."""
    _with_orders_columns(rig)
    rig.resolved(assets=[{"kind": "table", "ref": ORDERS}])
    plan = rig.get(f"/scopes/{SCOPE}/plan").json()
    assert any(c["asset_ref"] == ORDERS for c in plan["cells"])
    _with_orders_columns(rig, columns={})
    body = {"source": "edited", "brief": None, "cells": plan["cells"], "rubric_items": plan["rubric_items"]}
    response = rig.put(f"/scopes/{SCOPE}/plan", json=body)
    assert response.status_code == 409 and response.json()["code"] == "semantics_missing"
    assert ORDERS in response.json()["detail"]


def test_wi_m3g_26_a_cost_estimate_whose_table_cannot_be_read_is_refused_never_stated(rig):  # noqa: F811
    """Review A P2-2 (AC-04.4): the estimate's forecast of a table cell reads its live semantics; unread, the
    estimate is refused semantics_missing naming the table, never a count from the saved strength."""
    _with_orders_columns(rig)
    rig.saved_plan(assets=[{"kind": "table", "ref": ORDERS}])
    assert rig.get(f"/scopes/{SCOPE}/estimate").status_code == 200
    _with_orders_columns(rig, columns={})
    response = rig.get(f"/scopes/{SCOPE}/estimate")
    assert response.status_code == 409 and response.json()["code"] == "semantics_missing"


def test_wi_m3g_26_a_metric_view_scope_plans_as_before(rig):  # noqa: F811
    from genie_one_eval.generate.plan import default_plan
    from genie_one_eval.generate.semantics_read import read_semantics

    rig.resolved()
    plan = rig.get(f"/scopes/{SCOPE}/plan").json()
    row = rig.scope_rows()[-1]
    resolution = json.loads(row["resolved_assets_json"])
    expected = default_plan(json.loads(row["definition_json"]), resolution, read_semantics(rig.ws, resolution),
                            created_by=plan["created_by"], created_at=plan["created_at"]).plan
    assert plan["cells"] == expected["cells"] and {c["asset_ref"] for c in plan["cells"]} == {MV, AGENT}  # As above
    # scope 1.24: with the tags unread, the view's certification is unknown, so its cells are Inferred for that
    # reason; the draft cells name none
    assert {(c["forecast_strength"], c["forecast_reason"]) for c in plan["cells"]} == {
        ("inferred", "certification_unknown"), ("draft", None), ("routing", "handoff")}  # The found agent's hand-off


def test_wi_m3g_26_a_saved_plan_whose_table_cannot_be_read_now_is_refused_on_read_never_forecast(rig):  # noqa: F811
    """Scope 1.21, 1.24: a saved plan's read recomputes each cell's forecast live; a cell on a table whose
    semantics read nothing now is refused semantics_missing naming it, as its estimate is, never forecast Inferred."""
    _with_orders_columns(rig)
    rig.saved_plan(assets=[{"kind": "table", "ref": ORDERS}])
    assert rig.get(f"/scopes/{SCOPE}/plan").status_code == 200
    _with_orders_columns(rig, columns={})
    response = rig.get(f"/scopes/{SCOPE}/plan")
    assert response.status_code == 409, response.text
    assert (response.json()["code"], response.json()["asset"]) == ("semantics_missing", ORDERS)
