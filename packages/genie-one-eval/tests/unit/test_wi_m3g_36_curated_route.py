"""An owner's curated statement for a cell's asset reaches routing.

- AC-WI-M3G-36.1: over a metric view, a curated statement whose key equals the cell's own MEASURE() key over the same
  view makes the item Certified (Defined over an uncertified view, the 34.1 curated leg's proof is not a certified
  one); one with a different key is route_error:CuratedMismatch, never stored.
- AC-WI-M3G-36.2: no curated statement for an asset is routing as today.
- AC-WI-M3G-36.3: the plants (plants_wi_m3g_34.py) break the mismatch refusal and the use of a read statement.
"""

import pytest
from genie_one_eval.contracts import benchmark as bm
from genie_one_eval.contracts.rows import rows_hash
from genie_one_eval.generate import levels as lv
from genie_one_eval.generate import route as rt

from . import test_wi_m3g_05_route as r5
from .test_wi_m3g_05_route import (  # noqa: F401 -- measure_spy is a fixture
    COLS,
    ROWS,
    calls,
    cell,
    curated,
    route,
)

measure_spy = r5.measure_spy
MV_REF = "main.demo.mv_revenue"
MV_CURATED = "SELECT region, MEASURE(net_revenue) AS net_revenue FROM main.demo.mv_revenue GROUP BY region"
OTHER_ROWS = [["East", "11.00"], ["West", "7.25"]]  # the curated statement's key, when it differs
MV_CUR = {"sql": MV_CURATED, "ref": "agent-finance-01/bench-9"}


def _item(out):
    assert out.key_strength in bm.strengths_of("keyed", out.route), (out.key_strength, out.route.kind)
    return lv.stored_level(out.key_strength)


def _mismatching_executor():
    return r5.Executor({MV_CURATED: (COLS, OTHER_ROWS), "*": (COLS, ROWS)})


@pytest.mark.parametrize("cert, level", [("certified", "certified"), ("none", "defined")])
def test_wi_m3g_36_1_a_matching_curated_statement_over_the_view_is_its_proof_and_keys_the_item(measure_spy, cert, level):
    out, ex, ws = route(cur=[curated(**MV_CUR)], cert=cert)
    assert out.excluded is None and out.route.kind == "curated_sql" and out.key_strength == level, cert
    assert _item(out) == level and out.route.flags == []
    assert out.route.sql == MV_CURATED and out.route.measure == "net_revenue" and out.route.group_by == ["region"]
    assert out.route.curated.model_dump() == {"source": "agent_benchmark", "ref": "agent-finance-01/bench-9"}
    assert [(a.kind, a.ref) for a in out.route.asset_refs] == [("metric_view", MV_REF)]
    # the cell's MEASURE() statement and the curated one, each once, as app_sp; no model call
    assert [s for s, _ in ex.calls] == [measure_spy[0][5], MV_CURATED] and calls(ws) == [[], []]
    assert out.key.rows_hash == rows_hash(COLS, ROWS) and out.key.row_count == 2
    bm.GoldenRoute.model_validate(out.route.model_dump())


def test_wi_m3g_36_1_a_curated_statement_whose_key_differs_is_curated_mismatch_and_never_stored(measure_spy):
    for cert in ("certified", "none"):
        out, _, ws = route(cur=[curated(**MV_CUR)], cert=cert, ex=_mismatching_executor())
        assert out.excluded == "route_error:CuratedMismatch" and out.route is None and out.key is None, cert
        assert out.key_strength in bm.WRITTEN_STRENGTHS and calls(ws) == [[], []]


def test_wi_m3g_36_1_a_curated_statement_that_reads_the_view_and_more_is_refused_before_any_run(measure_spy):
    wide = MV_CURATED + " UNION ALL SELECT region, amount FROM main.demo.orders"
    out, ex, _ = route(cur=[curated(sql=wide, ref="agent-finance-01/bench-9")])
    assert out.excluded.startswith("route_error:RouteRefused:") and out.route is None and ex.calls == []


def test_wi_m3g_36_1_two_curated_statements_over_the_view_are_ambiguous_and_neither_is_run(measure_spy):
    two = [curated(**MV_CUR), curated(sql=MV_CURATED, ref="agent-finance-01/bench-10")]
    out, ex, _ = route(cur=two)
    assert out.excluded == "route_error:AmbiguousCurated" and ex.calls == []


def test_wi_m3g_36_1_a_curated_statement_over_the_view_that_mv_lint_flags_is_never_run(measure_spy, monkeypatch):
    monkeypatch.setattr(rt.mv_lint, "lint", lambda sql, **kw: ("a_rule",))
    out, ex, _ = route(cur=[curated(**MV_CUR)])
    assert out.excluded == "route_error:MetricViewMisuse" and ex.calls == []


@pytest.mark.parametrize("cert", ["certified", "none"])
def test_wi_m3g_36_2_no_curated_statement_for_the_view_routes_as_today(measure_spy, cert):
    for cur in ([], [curated()]):  # none, or one over a table the view doesn't read
        out, ex, ws = route(cur=cur, cert=cert)
        assert out.excluded is None and out.route.kind == "metric_view", (cert, len(cur))
        assert out.key_strength == ("certified" if cert == "certified" else "defined") and out.route.curated is None
        assert [s for s, _ in ex.calls] == [measure_spy[-1][5]] and calls(ws) == [[], []]


def test_wi_m3g_36_2_a_table_cells_curated_statement_is_unchanged_by_the_view_proof():
    out, ex, _ = route("trusted", cur=[curated()])
    assert out.route.kind == "curated_sql" and out.key_strength == "defined"
    assert [s for s, _ in ex.calls] == [curated().sql]
