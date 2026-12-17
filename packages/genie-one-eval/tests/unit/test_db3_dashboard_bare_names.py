"""DB3 (benchmark 1.69, scope 1.55): a dashboard dataset's statement is used with its tables qualified by the dataset's
own catalog and schema, the same rule the dashboard's table list uses (scope.query_tables via dashboard_read).

A dashboard dataset states ``catalog`` and ``schema`` and reads a bare table name (Databricks' recommended dashboard
style). Before 1.69 the curated statement kept the bare name, so the route's relation parser couldn't pin it and
refused the cell ``route_error:RouteRefused:curated_unparsed``. The statement now carries three-part names, so it is
the SQL the tables were read from and the SQL that runs (route SQL runs with no catalog or schema set on the warehouse).

- the exact dataset shape (bare name, catalog and schema stated) routes over its table, not curated_unparsed;
- an asset_name dataset is no curated statement (as before), and its asset is still read;
- a fully qualified dataset is unchanged, byte for byte;
- a dataset with no catalog or schema and bare names keeps its bare name, and the dashboard is read as before.
"""

import copy
import json

import pytest
from genie_one_eval.contracts import benchmark as bm
from genie_one_eval.generate import curated_sql as cs
from genie_one_eval.generate import scope as sc
from genie_one_eval.sqlcheck import tokenize

from . import test_wi_m3g_05_route as r5
from . import test_wi_m3g_36_curated_e2e as e2e

ORDERS = "main.demo.orders"  # the route fixtures' table; catalog main, schema demo
DASH = "dash-revenue-01"
BARE_SQL = "SELECT region, sum(amount) AS amount FROM orders GROUP BY region"
QUALIFIED_SQL = "SELECT region, sum(amount) AS amount FROM `main`.`demo`.orders GROUP BY region"


def _dataset(query=BARE_SQL, **stated):
    return {"name": "d1", "displayName": "Orders", "queryLines": [query], **stated}


def _dashboard(*datasets):
    return {"datasets": list(datasets)}


def _curated(dash, dashboard_id=DASH):
    """The curated read a dashboard gets from the scope's reader (the production path)."""
    return sc.dashboard_read(json.dumps(dash), dashboard_id).curated


def test_db3_1_a_bare_name_with_catalog_and_schema_stated_is_qualified_in_the_curated_statement():
    (src,) = _curated(_dashboard(_dataset(catalog="main", schema="demo"))).sources
    assert src.sql == QUALIFIED_SQL and src.provenance == f"dashboard_dataset:{DASH}/d1"
    assert sc.query_tables(src.sql) == [ORDERS]
    assert _curated(_dashboard(_dataset(catalog="main", schema="demo"))).refusals == ()


def test_db3_2_the_exact_dashboard_shape_routes_over_its_table_and_is_not_curated_unparsed():
    dash = _dashboard(_dataset(catalog="main", schema="demo"))
    stored = e2e._stored(e2e._resolve(e2e.TABLE_ASSETS, dash=dash))
    assert [s.ref for s in stored.curated.statements] == [f"{DASH}/d1"]
    assert stored.curated.statements[0].sql == QUALIFIED_SQL
    # the cell the statement answers (amount by region; benchmark 1.71: a statement keys only the cell it answers)
    out, _, _ = r5.route("trusted", cur=e2e._curated(stored), cert="none")
    assert out.excluded is None, out.excluded
    assert (out.route.kind, out.key_strength) == ("curated_sql", "defined")
    assert [(a.kind, a.ref) for a in out.route.asset_refs] == [("table", ORDERS)]
    assert out.route.sql == QUALIFIED_SQL
    assert out.route.curated.model_dump() == {"source": "dashboard_dataset", "ref": f"{DASH}/d1"}
    bm.GoldenRoute.model_validate(out.route.model_dump())


def test_db3_3_the_dashboard_table_list_and_the_curated_statement_read_the_same_table():
    dash = _dashboard(_dataset(catalog="main", schema="demo"))
    listed = sc.dashboard_read(json.dumps(dash), DASH).tables
    (src,) = _curated(dash).sources
    assert listed == (ORDERS,) and tuple(sc.query_tables(src.sql)) == listed


def test_db3_4_a_qualified_dataset_statement_is_unchanged():
    (src,) = _curated(_dashboard(_dataset(query=QUALIFIED_SQL))).sources
    assert src.sql == QUALIFIED_SQL
    (stated,) = _curated(_dashboard(_dataset(query=QUALIFIED_SQL, catalog="main", schema="demo"))).sources
    assert stated.sql == QUALIFIED_SQL
    out, _, _ = r5.route("trusted", cur=[cs.CuratedSource("dashboard_dataset", f"{DASH}/d1", stated.sql,
                                                        f"dashboard_dataset:{DASH}/d1")], cert="none")
    assert (out.excluded, out.route.kind) == (None, "curated_sql")


def test_db3_5_a_dataset_with_no_catalog_or_schema_keeps_its_bare_name_and_its_dashboard_read_refuses_it():
    dash = _dashboard(_dataset())
    assert sc.qualified_dashboard(dash) == dash
    with pytest.raises(OSError):  # the table list can't place the bare name: the dashboard is read no further
        sc.dashboard_read(json.dumps(dash), DASH)
    # the curated reader, given the statement as written, keeps it, and its route refuses it curated_unparsed
    (src,) = cs.dashboard_dataset_sources(DASH, dash).sources
    assert src.sql == BARE_SQL
    out, ex, _ = r5.route("table", cur=[cs.CuratedSource("dashboard_dataset", f"{DASH}/d1", src.sql,
                                                         f"dashboard_dataset:{DASH}/d1")], cert="none")
    assert out.excluded == "route_error:RouteRefused:curated_unparsed" and out.route is None and ex.calls == []


def test_db3_6_a_catalog_without_a_schema_does_not_complete_a_bare_name():
    dash = _dashboard(_dataset(catalog="main"))
    assert sc.qualified_dashboard(dash) == dash
    (src,) = cs.dashboard_dataset_sources(DASH, sc.qualified_dashboard(dash)).sources
    assert src.sql == BARE_SQL


def test_db3_7_an_asset_name_dataset_is_no_curated_statement_and_its_asset_is_still_read():
    dash = _dashboard({"name": "d2", "displayName": "Asset", "asset_name": "orders", "catalog": "main",
                       "schema": "demo"})
    read = _curated(dash)
    assert read.sources == () and read.refusals == (cs.Refusal("dashboard_dataset", f"{DASH}/d2", "no_sql"),)
    assert sc.dashboard_read(json.dumps(dash), DASH).tables == (ORDERS,)


def test_db3_8_a_two_part_name_with_a_catalog_is_completed_by_the_catalog_only():
    (src,) = _curated(_dashboard(_dataset(query="SELECT region FROM demo.orders", catalog="main"))).sources
    assert src.sql == "SELECT region FROM `main`.demo.orders"
    assert sc.query_tables(src.sql) == [ORDERS]


def test_db3_9_a_cte_name_is_not_completed_and_its_table_is_qualified():
    sql = "WITH o AS (SELECT region FROM orders) SELECT region FROM o"
    (src,) = _curated(_dashboard(_dataset(query=sql, catalog="main", schema="demo"))).sources
    assert src.sql == "WITH o AS (SELECT region FROM `main`.`demo`.orders) SELECT region FROM o"
    assert sc.query_tables(src.sql) == [ORDERS]
    assert tokenize(src.sql)  # still lexes as one statement


def test_db3_10_agent_benchmark_statements_are_not_rewritten():
    space = copy.deepcopy(e2e._space_with_benchmark(BARE_SQL))
    read = cs.agent_benchmark_sources("agent-finance-01", space)
    assert [s.sql for s in read.sources] == [BARE_SQL]
