"""Qualify reads a table's or view's low-cardinality values only for the dimensions
its semantics name, never every string column; its measures stay empty; a metric view's branch is unchanged.

The guard (the run window): a saved metric-view plan, run through the generate job to qualify on the phase rig, gives
the same routes, keys, qualified items, round-trip payloads (their values included) and warehouse reads as it did
before this hunk (`saved_mv_plan_qualify.json`, captured from the code before it, beside `saved_mv_plan_routes.json`,
which pins the same plan's routes at the route module).

The saved plan itself is pinned too (`saved_mv_plan.json`, the document the planner wrote before F-136's scope 1.27
default plan): a saved plan is a stored document that a later planner never rewrites, so this guard holds qualify
to the same plan whatever the default plan does now.
"""

from __future__ import annotations

import json
import re
from pathlib import Path
from types import SimpleNamespace

import pytest
from genie_one_eval.generate import levels
from genie_one_eval.generate.semantics import AssetSemantics, Field
from genie_one_eval.jobs import generate_entry as rg

from . import test_wi_m3g_10_phases as p10

ORDERS = "main.demo.orders"
COLUMNS = {"region": "STRING", "channel": "STRING", "order_date": "DATE", "amount": "DECIMAL(18,2)"}
TABLE_SEM = AssetSemantics(ORDERS, (Field("COUNT(*)", "BIGINT"),), (Field("region", "STRING"),),
                           (Field("order_date", "DATE"),), kind="table")
SNAPSHOT_PATH = Path(__file__).resolve().parents[1] / "fixtures" / "wi_m3g_26" / "saved_mv_plan_qualify.json"
SAVED_PLAN_PATH = Path(__file__).resolve().parents[1] / "fixtures" / "wi_m3g_26" / "saved_mv_plan.json"


def phases():
    info = SimpleNamespace(comment="Orders.", columns=[SimpleNamespace(name=n, type_text=t, comment=None)
                                                       for n, t in COLUMNS.items()])
    return rg.GeneratePhases(SimpleNamespace(tables=SimpleNamespace(get=lambda full_name: info)))


class Execute:
    """The values reads: each SQL once, answered with two (dimension, value) rows of region, or raising when ``fail``."""

    def __init__(self, fail=False):
        self.fail, self.sql = fail, []

    def __call__(self, sql, run_as):
        self.sql.append(sql)
        if self.fail:
            raise RuntimeError("warehouse down")
        return SimpleNamespace(row_count=2, rows_sample=[["region", "APAC"], ["region", "EMEA"]])


@pytest.mark.parametrize("kind", ["table", "view"])
def test_wi_m3g_26_a_table_reads_values_only_for_the_dimensions_its_semantics_name(kind):
    ex = Execute()
    meta, _ = phases()._asset(ORDERS, kind, {ORDERS: TABLE_SEM}, ex)
    # scope 1.29: one statement for the asset; channel is a string column the semantics don't name
    assert ex.sql == [rg.asset_values_sql(ORDERS, ["region"])]
    assert meta["values"] == {"region": ["APAC", "EMEA"]} and meta["measures"] == [] and meta["kind"] == kind


def test_wi_m3g_26_a_table_with_no_semantics_reads_no_values():
    ex = Execute()
    meta, _ = phases()._asset(ORDERS, "table", {}, ex)
    assert ex.sql == [] and meta["values"] == {} and meta["measures"] == []


def test_wi_m3g_26_an_unread_values_query_leaves_a_table_out_as_it_does_a_metric_view():
    assert phases()._asset(ORDERS, "table", {ORDERS: TABLE_SEM}, Execute(fail=True)) is None
    mv = AssetSemantics(ORDERS, (Field("n", "BIGINT"),), (Field("region", "STRING"),), ())
    assert phases()._asset(ORDERS, "metric_view", {ORDERS: mv}, Execute(fail=True)) is None


def _record():
    """The saved metric-view plan, through the job to qualify: everything 1.5's generate run would differ on."""
    warehouse = p10.Warehouse()
    _, store = p10._store(p10.scope_row(plan=json.loads(SAVED_PLAN_PATH.read_text())), warehouse=warehouse)
    c = p10.completers()
    run = p10.through(p10.phases(), p10._run(store, c), "qualify")
    dump = lambda m: m.model_dump(mode="json") if m is not None else None
    return _masked({
        "routes": [{"cell_id": o.cell_id, "route": dump(o.route), "key": dump(o.key), "key_strength": o.key_strength,
                    "excluded": o.excluded} for o in run.routes],
        "qualified": [{"item_id": q.candidate.item_id, "cell_id": q.candidate.cell_id,
                       "question": q.candidate.question, "pattern_id": q.candidate.pattern_id,
                       "key_strength": q.candidate.key_strength, "qualification": dump(q.qualification)}
                      for q in run.qualified],
        "round_trip_payloads": [payload for prompt, payload in c.round_trip.calls],
        "warehouse_reads": warehouse.reads,
    })


def _masked(record):
    """Each hex ID or hash (cell_id, item_id, rows_hash) as ``<hex N>`` by first appearance: they're functions of the
    pinned fields, and the sharing between items is kept."""
    seen = {}
    text = re.sub(r"\b[0-9a-f]{16,}\b", lambda m: seen.setdefault(m.group(0), f"<hex {len(seen) + 1}>"),
                  json.dumps(record, sort_keys=True))
    return json.loads(text)


def _as_levels(value):
    """benchmark 1.20: each pinned key_strength compared as the level it reads as (section 1b)."""
    if isinstance(value, dict):
        return {k: levels.written(v) if k == "key_strength" else _as_levels(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_as_levels(v) for v in value]
    return value


def test_wi_m3g_26_a_saved_metric_view_plan_qualifies_exactly_as_before_the_hunk(monkeypatch):
    # the kinds built when the snapshot was captured: a follow_up cell is routed since benchmark 1.44,
    # pinned in test_wi_m3g_07_follow_up_generate, so this guard holds the other cells to what it captured
    # scope 1.48: out_of_scope and ambiguous are built since, pinned in test_f082_special_generate
    later = (rg.FOLLOW_UP_ROUTE_TYPE, "out_of_scope", "ambiguous")
    monkeypatch.setattr(rg, "BUILT_KINDS", tuple(k for k in rg.BUILT_KINDS if k not in later))
    snapshot = json.loads(SNAPSHOT_PATH.read_text())
    assert _as_levels(_record()) == _as_levels(snapshot)
    assert snapshot["qualified"] and snapshot["round_trip_payloads"]
    assert any(p["asset"]["values"] for p in snapshot["round_trip_payloads"])  # the values are in what's pinned


if __name__ == "__main__":  # capture, run once from the code before the hunk
    SNAPSHOT_PATH.write_text(json.dumps(_record(), indent=1, sort_keys=True) + "\n")
