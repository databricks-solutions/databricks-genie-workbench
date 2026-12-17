"""F-141 step b (benchmark.yaml 1.19): routing reads the route type and the asset's
certification, never a strength word (the human's term 2, baae21a53).

- AC-WI-M3G-34.6: a cell over an uncertified metric view is built by ``measure_sql`` as a certified one's is, with no
  model call, and its key is defined; a certified one's is certified.
- AC-WI-M3G-34.2: over an asset whose certification couldn't be read, or is deprecated, no key is certified: the cell
  is corroborated (inferred), and a deprecated asset's route is flagged.
- benchmark 1.20: each level is written itself, never an old word.
- AC-WI-M3G-34.5: an agent's benchmark SQL over a table is run as written and its key is defined, not excluded
  CuratedUnproven.
"""

import pytest

from . import test_wi_m3g_05_route as r5
from .test_wi_m3g_05_route import ORDERS_SQL, calls, cell, curated, route, writers

from genie_one_eval.contracts import benchmark as bm  # noqa: E402
from genie_one_eval.generate import levels as lv  # noqa: E402

measure_spy = r5.measure_spy
MV_SQL = "SELECT region, MEASURE(net_revenue) FROM main.demo.mv_revenue GROUP BY region"


def _item(out, kind="keyed"):
    """The outcome as a stored item would hold it: its strength must be one its route may hold (benchmark §2)."""
    assert out.key_strength in bm.strengths_of(kind, out.route), (out.key_strength, out.route.kind)
    return lv.stored_level(out.key_strength)


@pytest.mark.parametrize("cert, level", [("certified", "certified"), ("none", "defined")])
def test_wi_m3g_34_a_metric_view_whose_certification_was_read_is_built_by_measure_sql(measure_spy, cert, level):
    out, ex, ws = route(cert=cert)
    assert out.excluded is None and out.route.kind == "metric_view" and out.key_strength == level
    assert _item(out) == level and out.route.flags == []
    assert len(measure_spy) == 1 and out.route.sql == measure_spy[0][5] and calls(ws) == [[], []]
    assert ex.calls == [(out.route.sql, "app_sp")]


def test_wi_m3g_34_an_uncertified_views_statement_is_the_certified_ones(measure_spy):
    certified, _, _ = route(cert="certified")
    uncertified, _, _ = route(cert="none")
    assert uncertified.route.sql == certified.route.sql  # the same builder, byte for byte
    assert uncertified.route.model_dump(exclude={"flags"}) == certified.route.model_dump(exclude={"flags"})


@pytest.mark.parametrize("cert, flags", [("unknown", []), ("deprecated", ["deprecated_asset"])])
def test_wi_m3g_34_a_view_whose_certification_is_unread_or_deprecated_is_corroborated(measure_spy, cert, flags):
    out, ex, ws = route(cert=cert, ws=writers(a=MV_SQL, b=MV_SQL + " ORDER BY 1"))
    assert out.excluded is None and out.route.kind == "corroborated_sql" and measure_spy == []
    assert out.key_strength == "inferred" and _item(out) == "inferred" and out.route.flags == flags
    assert [len(c) for c in calls(ws)] == [1, 1]
    bm.GoldenRoute.model_validate(out.route.model_dump())


@pytest.mark.parametrize("cert, flags", [("unknown", []), ("deprecated", ["deprecated_asset"])])
def test_wi_m3g_34_a_tables_curated_sql_never_keys_an_unread_or_deprecated_table(cert, flags):
    out, ex, ws = route("trusted", cur=[curated()], cert=cert)
    assert out.route.kind == "corroborated_sql" and out.route.curated is None and out.route.flags == flags
    assert curated().sql not in [s for s, _ in ex.calls] and [len(c) for c in calls(ws)] == [1, 1]
    assert _item(out) == "inferred"


@pytest.mark.parametrize("cert", ["none", "certified"])
def test_wi_m3g_34_an_agents_benchmark_sql_over_a_table_runs_as_written_and_is_defined(cert):
    cur = curated()
    out, ex, ws = route("trusted", cur=[cur], cert=cert)
    assert out.excluded is None and out.route.kind == "curated_sql" and out.route.sql == cur.sql
    assert ex.calls == [(cur.sql, "app_sp")]  # as written, once, with no proof statement beside it
    assert out.key_strength == "defined" and _item(out) == "defined" and calls(ws) == [[], []]
    assert out.route.curated.model_dump() == {"source": "agent_benchmark", "ref": "agent-finance-01/bench-7"}
    assert [(a.kind, a.ref) for a in out.route.asset_refs] == [("table", "main.demo.customers"),
                                                                 ("table", "main.demo.orders")]
    bm.GoldenRoute.model_validate(out.route.model_dump())


def test_wi_m3g_34_a_tables_curated_sql_is_chosen_whatever_the_cells_forecast_word():
    for word in ("trusted", "corroborated", "governed"):
        out, _, _ = route(c=cell("trusted", forecast_strength=word), cur=[curated()])
        assert out.route.kind == "curated_sql" and out.key_strength == "defined", word


def test_wi_m3g_34_a_curated_statement_that_doesnt_read_the_table_isnt_its_own():
    other = curated(sql="SELECT * FROM main.demo.customers")
    assert route("trusted", cur=[other])[0].route.kind == "corroborated_sql"
    assert route("trusted", cur=[])[0].route.kind == "corroborated_sql"
    # DB5 (benchmark 1.71): of two statements over the table, the one that answers the cell keys it (ORDERS_SQL is
    # filtered, the cell isn't); two that answer it with different aggregates are refused, never one picked
    two = [curated(), curated(ref="agent-finance-01/bench-8", sql=ORDERS_SQL)]
    out = route("trusted", cur=two)[0]
    assert (out.route.kind, out.route.curated.ref) == ("curated_sql", "agent-finance-01/bench-7")
    rival = curated(ref="agent-finance-01/bench-8",
                    sql="SELECT region, AVG(amount) AS amount FROM main.demo.orders GROUP BY region")
    assert route("trusted", cur=[curated(), rival])[0].excluded == "route_error:AmbiguousCurated"


def test_wi_m3g_34_a_views_curated_statement_is_never_run_unless_owner_defined(measure_spy):
    """A metric view whose certification was read is built by measure_sql; an owner's statement over it is run only
    as the proof of that key (tested in test_wi_m3g_36_curated_route). Over an unknown or deprecated
    view it is never run and never keys."""
    for cert in ("certified", "none"):
        out, ex, _ = route(cur=[curated(sql=MV_SQL)], cert=cert)
        assert out.route.kind == "curated_sql" and out.route.curated is not None, cert
        assert [s for s, _ in ex.calls] == [measure_spy[-1][5], MV_SQL], cert
    for cert in ("unknown", "deprecated"):
        out, _, ws = route(cur=[curated(sql=MV_SQL)], cert=cert, ws=writers(a=MV_SQL, b=MV_SQL + " ORDER BY 1"))
        assert out.route.kind == "corroborated_sql" and out.route.curated is None, cert
        assert [len(c) for c in calls(ws)] == [1, 1], cert


@pytest.mark.parametrize("word", ["governed", "trusted", "corroborated"])
def test_wi_m3g_34_routing_never_reads_the_forecast_word(measure_spy, word):
    for cert, kind in (("certified", "metric_view"), ("none", "metric_view"), ("unknown", "corroborated_sql")):
        out, _, _ = route(c=cell("governed", forecast_strength=word), cert=cert,
                          ws=writers(a=MV_SQL, b=MV_SQL + " ORDER BY 1"))
        assert out.route.kind == kind, (word, cert)


@pytest.mark.parametrize("word, written", [("governed", "certified"), ("trusted", "certified"),
                                           ("corroborated", "inferred"), ("defined", "defined")])
def test_wi_m3g_34_an_excluded_cell_carries_its_forecasts_level_never_an_old_word(word, written):
    # benchmark 1.20: a saved plan's old word becomes its level on what the job writes (section 1b)
    out = r5.rt.excluded(cell("governed", forecast_strength=word), RuntimeError("boom"))
    assert out.key_strength == written and out.excluded.startswith("route_error:")


@pytest.mark.parametrize("word", ["governed", "trusted", "corroborated"])
def test_wi_m3g_34_an_outcome_never_holds_an_old_word(word):
    with pytest.raises(ValueError):
        r5.rt._outcome("c1", None, None, word, "route_error:RuntimeError")


@pytest.mark.parametrize("cert", ["Certified", "", None, "uncertified", "tags_unreadable"])
def test_wi_m3g_34_a_certification_off_the_contract_is_a_caller_error(cert):
    ex = r5.Executor()
    with pytest.raises(ValueError, match="certification"):
        r5.rt.route_cell(cell("governed"), semantics=r5.semantics(), curated=[], execute=ex, writers=writers(),
                         run_as="app_sp", as_of=None, timezone=r5.TZ, certification=cert)
    assert ex.calls == []
