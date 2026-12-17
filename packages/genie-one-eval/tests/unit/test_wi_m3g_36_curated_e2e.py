"""F-150 (decision 6 option A), end to end on the fakes: an owner's curated statement read at resolve is
what routing keys a cell with.

resolve (the user's reader) -> the stored ``resolution.curated`` -> ``curated_sql.sources_of`` (the list generate
hands route_cell) -> route_cell. The keys are the ones test_wi_m3g_36_curated_route.py pins.
"""

import copy
import json

from genie_one_eval.contracts import benchmark as bm
from genie_one_eval.contracts.scope import Resolution
from genie_one_eval.generate import curated_sql as cs
from genie_one_eval.generate import scope as sc

from . import test_wi_m3g_02_resolve as rs
from . import test_wi_m3g_05_route as r5

MV = "main.demo.mv_revenue"
ORDERS = "main.demo.orders"
MV_CURATED = r5.MV_CURATED  # the cell's own MEASURE() key, written by the owner as a benchmark answer
ORDERS_DATASET = "SELECT region, sum(amount) AS amount FROM main.demo.orders GROUP BY region"
OTHER_ROWS = [["East", "11.00"], ["West", "7.25"]]
CERTIFIED_VIEW = [{"catalog_name": "main", "schema_name": "demo", "table_name": "mv_revenue",
                   "tag_name": "certified", "tag_value": "true"}]


def _space_with_benchmark(sql):
    doc = copy.deepcopy(rs.FIX["serialized_space"])
    doc["data_sources"] = {"tables": [], "metric_views": [{"identifier": MV}]}
    doc["benchmarks"] = {"questions": [{"id": "bench-7", "question": ["Net revenue by region?"],
                                        "answer": [{"format": "SQL", "content": [sql]}]}]}
    return doc


def _dashboard_over_orders():
    return {"datasets": [{"name": "d1", "displayName": "Orders", "queryLines": [ORDERS_DATASET]}]}


def _resolve(assets, *, space=None, dash=None, tags=()):
    fix = {"table_tags": list(tags), "metadata": rs.FIX["metadata"], "use_30d": {}}
    user = rs.FakeUser()
    sp = rs.FakeSp(fix)  # scope 1.54: a dashboard is read by the app SP
    if space is not None:
        user.space = json.dumps(space)
    if dash is not None:
        sp.dash = json.dumps(dash)
    definition = rs.definition(assets=assets, domains=[])
    return sc.resolve(definition, sp, user, now=rs.NOW)


def _stored(resolved):
    """The resolution as generate reads it back: stored JSON, validated by the contract."""
    return Resolution.model_validate(json.loads(json.dumps(resolved.resolution)))


def _asset(resolution, ref):
    return next(a for a in resolution.assets if a.ref == ref)


def _curated(resolution):
    return cs.sources_of(resolution.curated)


MV_ASSETS = [{"kind": "genie_agent", "ref": "agent-finance-01"}]
TABLE_ASSETS = [{"kind": "dashboard", "ref": "dash-revenue-01"}]


def test_wi_m3g_36_metric_view_keys_certified_over_a_certified_view_and_defined_over_an_uncertified_one():
    got = _resolve(MV_ASSETS, space=_space_with_benchmark(MV_CURATED), tags=CERTIFIED_VIEW)
    stored = _stored(got)
    assert stored.curated.statements[0].ref == "agent-finance-01/bench-7"
    assert [s.source for s in stored.curated.statements] == ["agent_benchmark"]
    certified = _asset(stored, MV)
    assert certified.certification.status == "certified"
    out, _, _ = r5.route("governed", cur=_curated(stored), cert=certified.certification.status)
    assert (out.excluded, out.route.kind, out.key_strength) == (None, "curated_sql", "certified")
    assert out.route.curated.model_dump() == {"source": "agent_benchmark", "ref": "agent-finance-01/bench-7"}
    bm.GoldenRoute.model_validate(out.route.model_dump())

    uncertified = _resolve(MV_ASSETS, space=_space_with_benchmark(MV_CURATED), tags=())
    stored_u = _stored(uncertified)
    assert _asset(stored_u, MV).certification.status == "none"
    out, _, _ = r5.route("governed", cur=_curated(stored_u), cert="none")
    assert (out.excluded, out.route.kind, out.key_strength) == (None, "curated_sql", "defined")


def test_wi_m3g_36_a_table_with_one_dashboard_dataset_over_it_keys_curated_sql_at_defined():
    stored = _stored(_resolve(TABLE_ASSETS, dash=_dashboard_over_orders()))
    assert [s.ref for s in stored.curated.statements] == ["dash-revenue-01/d1"]
    assert _asset(stored, ORDERS).certification.status == "none"
    out, _, _ = r5.route("trusted", cur=_curated(stored), cert="none")  # the cell it answers (benchmark 1.71)
    assert (out.excluded, out.route.kind, out.key_strength) == (None, "curated_sql", "defined")
    assert out.route.curated.model_dump() == {"source": "dashboard_dataset", "ref": "dash-revenue-01/d1"}
    filtered, _, _ = r5.route("table", cur=_curated(stored), cert="none")  # filtered by status: not its answer
    assert filtered.route.kind == "corroborated_sql" and filtered.route.curated is None
    assert [(a.kind, a.ref) for a in out.route.asset_refs] == [("table", ORDERS)]


def test_wi_m3g_36_a_curated_statement_whose_key_differs_is_curated_mismatch_and_is_never_stored():
    stored = _stored(_resolve(MV_ASSETS, space=_space_with_benchmark(MV_CURATED), tags=CERTIFIED_VIEW))
    ex = r5.Executor({MV_CURATED: (r5.COLS, OTHER_ROWS), "*": (r5.COLS, r5.ROWS)})
    out, _, _ = r5.route("governed", cur=_curated(stored), cert="certified", ex=ex)
    assert out.excluded == "route_error:CuratedMismatch"
    assert out.route is None and out.key is None


def test_wi_m3g_36_no_stored_statements_routes_with_none_as_today():
    stored = _stored(_resolve(MV_ASSETS, space=_space_with_benchmark(MV_CURATED), tags=CERTIFIED_VIEW))
    absent = stored.model_copy(update={"curated": None})
    assert cs.sources_of(absent.curated) == ()
    out, _, _ = r5.route("governed", cur=_curated(absent), cert="certified")
    assert (out.route.kind, out.key_strength) == ("metric_view", "certified")
