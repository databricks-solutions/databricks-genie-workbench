"""A round trip over a table or view is linted by ``table_lint`` before it runs
(benchmark 1.12). What the lint flags is undecidable ``table_misuse`` with its codes, and never reaches the
warehouse; a metric view keeps ``mv_lint`` and an entry with no kind is sent to the warehouse as before."""

from __future__ import annotations

import json

import pytest
from genie_one_eval.generate import table_lint

from .test_wi_m3g_08_gate_layering import MV_METADATA, RT_DETAIL
from .test_wi_m3g_08_gate_qualify import (
    METADATA,
    MV,
    Warehouse,
    candidate,
    checks,
    round_tripper,
    run,
)

CLEAN = "SELECT region, SUM(net_revenue) AS n FROM main.demo.mv_revenue GROUP BY region"
MISUSES = [
    ("SELECT * FROM main.demo.mv_revenue", ["select_star"]),
    ("SELECT region, SUM(gross) AS n FROM main.demo.mv_revenue GROUP BY region", ["unknown_name"]),
    ("SELECT region, n FROM (SELECT region, SUM(net_revenue) AS n FROM main.demo.mv_revenue GROUP BY region) t",
     ["subquery", "not_one_table", "unknown_name"]),
    ("SELECT region, MEASURE(net_revenue) AS n FROM main.demo.mv_revenue GROUP BY region",
     ["function_not_allowed"]),  # a metric view's function, over a table
]


def metadata(kind):
    return {MV: {**METADATA[MV], "kind": kind}}


def round_trip(sql, meta):
    wh = Warehouse()
    (q,) = run([candidate()], warehouse=wh, rt=round_tripper(json.dumps({"sql": sql})), metadata=meta)
    return checks(q)["round_trip"], [sql for sql, _ in wh.round_trips()]


@pytest.mark.parametrize("kind", ["table", "view"])
@pytest.mark.parametrize("sql,codes", MISUSES)
def test_wi_m3g_26_round_trip_sql_that_misuses_a_table_is_never_run(kind, sql, codes):
    assert list(table_lint.lint(sql, asset_ref=MV, columns=[c["name"] for c in METADATA[MV]["columns"]])) == codes
    got, ran = round_trip(sql, metadata(kind))
    assert (got.outcome, got.reason, got.detail) == (
        "fail", "undecidable", {**RT_DETAIL, "undecidable": "table_misuse", "violations": codes})
    assert ran == []


@pytest.mark.parametrize("kind", ["table", "view"])
def test_wi_m3g_26_round_trip_sql_the_table_lint_passes_runs(kind):
    got, ran = round_trip(CLEAN, metadata(kind))
    assert got.detail.get("undecidable") != "table_misuse"
    assert ran == [CLEAN]


@pytest.mark.parametrize("sql,_", MISUSES)
def test_wi_m3g_26_a_metric_view_and_an_entry_with_no_kind_round_trip_as_before(sql, _):
    got, _ran = round_trip(sql, MV_METADATA)
    assert got.detail.get("undecidable") != "table_misuse"
    got, _ran = round_trip(sql, METADATA)
    assert got.detail.get("undecidable") != "table_misuse"  # no kind: not linted, as before 1.12
