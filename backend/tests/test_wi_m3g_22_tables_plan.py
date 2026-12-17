"""Given a domain scope whose members are tables with no metric view, then the tables' semantics are read
and the planner plans for them; ``semantics_missing`` is never the outcome for a scope that holds a table.

The domain's members are the tables the SP's table_tags shows with its tag key; the metric view is absent. The
columns come from the service principal's tables.get (the rig's fake), as the explicit tables-only scope reads them."""

from __future__ import annotations

from backend.tests._g1e_fakes import g1e  # noqa: F401 - a fixture
from backend.tests._g1e_scopes_rig import AGENT, ORDERS, SCOPE, rig  # noqa: F401 - rig is a fixture
from backend.tests.test_wi_m3g_26_plan_wiring import _with_orders_columns

FINANCE = {"domain_id": None, "tag_key": "finance", "name": "Finance"}
TAG_ROW = {"catalog_name": "main", "schema_name": "demo", "table_name": "orders", "tag_name": "finance",
           "tag_value": None}


def _tagged_orders(rig, monkeypatch) -> None:  # noqa: F811
    from genie_one_eval.generate.scope import SqlContainerTagReader
    from genie_one_eval.recommend.levers.readers import SqlDomainReader

    monkeypatch.setattr(SqlDomainReader, "table_tags", lambda self: [dict(TAG_ROW)])
    monkeypatch.setattr(SqlContainerTagReader, "container_tags", lambda self: [])  # None tagged


def test_wi_m3g_22_6_a_tables_only_domain_reads_the_tables_and_plans_them(rig, monkeypatch):  # noqa: F811
    _tagged_orders(rig, monkeypatch)
    _with_orders_columns(rig)
    body = rig.resolved(domains=[FINANCE], assets=[])
    assert ORDERS in {a["ref"] for a in body["resolution"]["assets"] if a["status"] == "ok"}
    assert body["readiness"]["scope_check"]["verdict"] != "not_plannable"
    response = rig.get(f"/scopes/{SCOPE}/plan")
    assert response.status_code == 200, response.text  # never a refusal naming semantics_missing
    cells = [c for c in response.json()["cells"] if c["route_type"] not in ("out_of_scope", "ambiguous", "follow_up")]
    # D1 (restated 2026-12-02): the agent found from ORDERS is a route; its hand-off cell is planned too
    assert cells and {c["asset_ref"] for c in cells} == {ORDERS, AGENT}
    assert {c["route_type"] for c in cells if c["asset_ref"] != AGENT} == {"table_sql"}  # The agent is a route
