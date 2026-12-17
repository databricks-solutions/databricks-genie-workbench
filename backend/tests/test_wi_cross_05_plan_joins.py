"""Cross-asset family 1, the plan read (lane W item 2; scope 1.26, benchmark 1.31, the's decision (b)):
the backend's plan read passes the join evidence's inputs, so a cross cell's forecast is the one generate's route makes.
Without the join's reads every cross cell forecasts Inferred (a name match). The rig's metric views and warehouse are
fakes; the second view is synthetic."""

from __future__ import annotations

from types import SimpleNamespace

from databricks.sdk.service.catalog import ColumnInfo
from genie_one_eval.contracts.scope import JoinKey
from genie_one_eval.generate.join_evidence import JoinInputs

from backend.services import genie_one_eval_scopes as scopes
from backend.tests._g1e_fakes import g1e  # noqa: F401 - g1e is a fixture
from backend.tests._g1e_scopes_rig import MV, SCOPE, rig, table_info  # noqa: F401 - rig is a fixture

SECOND = "main.demo.mv_orders"
SECOND_SOURCE = "main.demo.orders_src"
SECOND_YAML = f"""\
version: "1.1"
source: {SECOND_SOURCE}
dimensions:
  - name: region
    expr: region
measures:
  - name: order_count
    expr: COUNT(*)
"""


def _second_view(rig):  # noqa: F811
    def tables_get(full_name):
        rig.ws.calls.append(f"tables.get {full_name}")
        if full_name == SECOND:
            return SimpleNamespace(full_name=SECOND, table_type="METRIC_VIEW", comment="Orders",
                                   view_definition=SECOND_YAML,
                                   columns=[ColumnInfo(name="region", type_text="string"),
                                            ColumnInfo(name="order_count", type_text="bigint")])
        return table_info(full_name)

    rig.ws.tables = SimpleNamespace(get=tables_get)


def _resolve_two_views(rig):  # noqa: F811
    _second_view(rig)
    return rig.resolved(assets=[{"kind": "metric_view", "ref": MV}, {"kind": "metric_view", "ref": SECOND}])


def _views_without_tags(monkeypatch):
    """Both views carry no certification tag row (status none, the owner's definition may key): the parts are defined
    whatever the join, so the cross level is the join's. Unread tags would be unknown, which caps every part at Inferred."""
    read = scopes._resolved

    def resolved(row):
        doc = read(row)
        return {**doc, "assets": [{**a, "certification": {"status": "none", "source": None}} for a in doc["assets"]]}

    monkeypatch.setattr(scopes, "_resolved", resolved)


def _cross_forecasts(rig):  # noqa: F811
    plan = rig.get(f"/scopes/{SCOPE}/plan")
    assert plan.status_code == 200, plan.text
    return [c["forecast_strength"] for c in plan.json()["cells"] if c["route_type"] == "cross_asset"]


def test_wi_cross_05_2_without_a_key_or_edge_a_cross_cell_forecasts_inferred(rig, monkeypatch):  # noqa: F811
    _resolve_two_views(rig)
    _views_without_tags(monkeypatch)
    # GQ4 (benchmark): a ratio pairs only related facts, so the source tables are declared related, on order_id;
    # with no key or edge on the shared region, the join is still a name match
    key = JoinKey.model_validate({"kind": "foreign", "columns": ["order_id"], "parent_table": SECOND_SOURCE,
                                  "parent_columns": ["order_id"],
                                  "source": {"kind": "table_columns", "id": "main.demo.orders"}})
    joins = JoinInputs(sources={MV: "main.demo.orders", SECOND: SECOND_SOURCE}, constraints={"main.demo.orders": [key]})
    monkeypatch.setattr(scopes, "read_join_inputs", lambda sp, resolution, semantics: joins)
    forecasts = _cross_forecasts(rig)
    assert forecasts and set(forecasts) == {"inferred"}


def test_gq4_two_views_with_no_relationship_get_no_ratio_cell(rig, monkeypatch):  # noqa: F811
    _resolve_two_views(rig)
    _views_without_tags(monkeypatch)
    joins = JoinInputs(sources={MV: "main.demo.orders", SECOND: SECOND_SOURCE})  # a shared region name, nothing else
    monkeypatch.setattr(scopes, "read_join_inputs", lambda sp, resolution, semantics: joins)
    assert _cross_forecasts(rig) == []


def test_wi_cross_05_2_the_plan_read_forecasts_a_cross_cell_from_the_join_inputs(rig, monkeypatch):  # noqa: F811
    _resolve_two_views(rig)
    _views_without_tags(monkeypatch)
    # a foreign key on the first view's source table, on the shared dimension, naming the second view's source table
    key = JoinKey.model_validate({"kind": "foreign", "columns": ["region"], "parent_table": SECOND_SOURCE,
                                  "parent_columns": ["region"],
                                  "source": {"kind": "table_columns", "id": "main.demo.orders"}})
    joins = JoinInputs(sources={MV: "main.demo.orders", SECOND: SECOND_SOURCE},
                       constraints={"main.demo.orders": [key]})
    monkeypatch.setattr(scopes, "read_join_inputs", lambda sp, resolution, semantics: joins)
    forecasts = _cross_forecasts(rig)
    assert forecasts and set(forecasts) == {"defined"}
