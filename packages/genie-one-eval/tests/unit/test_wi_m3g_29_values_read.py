"""F-136, AC-WI-M3G-29.6 and 29.7: the default plan's values read (scope 1.29), one reader for the
backend's default plan and for generate (generate/values.py).

One statement per asset over its candidate dimensions (plain dimensions of type STRING; never a date, timestamp or
numeric column), each dimension's distinct non-null values as rows (dimension, value), at most LOW_CARDINALITY + 1 per
dimension, joined by UNION ALL. The bounded read runs the assets at most values_read_parallel at a time within
values_read_budget_s; an asset not read in time is timed_out, one whose read fails is read_failed. The clock and the
pool are injected, so nothing here sleeps. Every ref is synthetic.
"""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

import pytest
from .contract_yaml import load_yaml

from genie_one_eval.generate import values as vr
from genie_one_eval.generate.semantics import AssetSemantics, Field
from genie_one_eval.sqlcheck import is_read_only, single_statement

ROOT = Path(__file__).resolve().parents[4]
FAST, SLOW, BROKEN = "main.demo.fast_view", "main.demo.slow_view", "main.demo.broken_view"
RUN_AS = "app_sp"


def _sem(ref=FAST):
    dims = (Field("region", "STRING"), Field("channel", "string"), Field("order_date", "DATE"),
            Field("shipped_at", "TIMESTAMP"), Field("store_id", "BIGINT"), Field("tier", None))
    return AssetSemantics(ref, (Field("net_revenue", "DOUBLE"),), dims, (dims[2],))


class Rows:
    """An execute(sql, run_as) answering each statement with ``rows`` (row_count their length unless given)."""

    def __init__(self, rows=None, row_count=None, fail=False):
        self.rows, self.row_count, self.fail, self.sql = rows or [], row_count, fail, []

    def __call__(self, sql, *, run_as):
        self.sql.append(sql)
        if self.fail:
            raise RuntimeError("warehouse refused")
        count = len(self.rows) if self.row_count is None else self.row_count
        return SimpleNamespace(row_count=count, rows_sample=[list(r) for r in self.rows])


class Clock:
    def __init__(self):
        self.now = 100.0

    def __call__(self):
        return self.now


class Done:
    """A finished future."""

    def __init__(self, value):
        self.value = value

    def done(self):
        return True

    def result(self):
        return self.value


class InlinePool:
    """The injected pool: each call runs as it is submitted, in the caller's thread, and is shut down once."""

    def __init__(self, workers, made):
        made.append(workers)
        self.shut = False

    def submit(self, fn, *args):
        return Done(fn(*args))

    def shutdown(self, wait=True, cancel_futures=False):
        self.shut = True


def _pool(made):
    return lambda workers: InlinePool(workers, made)


# --- one statement per asset ---------------------------------------------------------
def test_wi_m3g_29_one_statement_per_asset_holds_every_string_dimension_and_no_date_column():
    dims = vr.candidate_dimensions(_sem())
    assert dims == ["region", "channel"]  # STRING plain dimensions only: no date, timestamp, numeric or untyped one
    ex = Rows([["region", "EMEA"], ["region", "APAC"], ["channel", "web"]])
    got = vr.read_asset_values(ex, FAST, dims, run_as=RUN_AS)
    assert len(ex.sql) == 1  # one statement for the asset
    sql = ex.sql[0]
    assert sql.count(" UNION ALL ") == 1 and sql.count("LIMIT 51") == 2
    assert "`region` IS NOT NULL" in sql and "`channel` IS NOT NULL" in sql
    assert "order_date" not in sql and "shipped_at" not in sql and "store_id" not in sql and "tier" not in sql
    assert "`main`.`demo`.`fast_view`" in sql
    assert is_read_only(sql) and [t.value for t in single_statement(sql) if t.kind == "string"] == dims
    assert got == {"region": ["APAC", "EMEA"], "channel": ["web"]}


def test_wi_m3g_29_a_dimension_over_the_cap_has_no_values_and_the_rest_keep_theirs():
    over = [["region", f"r{i:02d}"] for i in range(vr.LOW_CARDINALITY + 1)]
    got = vr.read_asset_values(Rows([*over, ["channel", "web"]]), FAST, ["region", "channel"], run_as=RUN_AS)
    assert got == {"channel": ["web"]}
    at_cap = over[: vr.LOW_CARDINALITY]
    assert len(vr.read_asset_values(Rows(at_cap), FAST, ["region"], run_as=RUN_AS)["region"]) == vr.LOW_CARDINALITY


def test_wi_m3g_29_a_failed_or_partial_read_makes_the_whole_asset_unread():
    with pytest.raises(vr.ValuesUnread):
        vr.read_asset_values(Rows(fail=True), FAST, ["region"], run_as=RUN_AS)
    with pytest.raises(vr.ValuesUnread):  # fewer rows shown than the result holds
        vr.read_asset_values(Rows([["region", "EMEA"]], row_count=2), FAST, ["region"], run_as=RUN_AS)
    with pytest.raises(vr.ValuesUnread):  # a row of another dimension than was asked
        vr.read_asset_values(Rows([["other", "x"]]), FAST, ["region"], run_as=RUN_AS)
    with pytest.raises(vr.ValuesUnread):  # a row that isn't (dimension, value)
        vr.read_asset_values(Rows([["region"]]), FAST, ["region"], run_as=RUN_AS)


def test_wi_m3g_29_an_unquotable_name_reads_nothing_and_is_unread():
    for ref, dims in ((FAST, ["a`b"]), ("main.demo", ["region"]), ("main.de`mo.x", ["region"])):
        ex = Rows()
        assert vr.asset_values_sql(ref, dims) is None
        with pytest.raises(vr.ValuesUnread):
            vr.read_asset_values(ex, ref, dims, run_as=RUN_AS)
        assert ex.sql == []


def test_wi_m3g_29_an_asset_with_no_string_dimension_reads_nothing():
    ex = Rows()
    assert vr.read_asset_values(ex, FAST, [], run_as=RUN_AS) == {} and ex.sql == []


def test_wi_m3g_29_the_budget_and_the_parallel_cap_are_the_contract_values():
    doc = load_yaml(ROOT / "contracts" / "package" / "scope.yaml")
    assert vr.VALUES_READ_BUDGET_S == doc["values_read_budget_s"] == 5
    assert vr.VALUES_READ_PARALLEL == doc["values_read_parallel"] == 8


# --- the bounded read ------------------------------------------------------------
def _executor(clock, slow_by=0.0):
    """Answers each asset's statement; SLOW's moves the injected clock on by ``slow_by`` first, BROKEN's raises."""
    seen = []

    def execute(sql, *, run_as):
        seen.append(sql)
        if "broken_view" in sql:
            raise RuntimeError("permission denied")
        if "slow_view" in sql:
            clock.now += slow_by
        return SimpleNamespace(row_count=1, rows_sample=[["region", "EMEA"]])

    return execute, seen


def test_wi_m3g_29_assets_are_read_in_parallel_and_a_slow_one_times_out_within_the_budget():
    clock, made = Clock(), []
    execute, seen = _executor(clock, slow_by=vr.VALUES_READ_BUDGET_S + 1)
    assets = {f"main.demo.fast_{i}": ["region"] for i in range(10)} | {SLOW: ["region"]}
    got = vr.read_assets(execute, assets, run_as=RUN_AS, budget_s=vr.VALUES_READ_BUDGET_S, clock=clock,
                         pool=_pool(made))
    assert made == [vr.VALUES_READ_PARALLEL]  # one pool, at most values_read_parallel statements at a time
    assert len(seen) == len(assets)  # one statement per asset
    assert got.unread == {SLOW: "timed_out"}
    assert SLOW not in got.values  # nothing kept from an asset read after the budget
    assert got.values == {f"main.demo.fast_{i}": {"region": ["EMEA"]} for i in range(10)}


def test_wi_m3g_29_a_failed_asset_is_read_failed_and_the_others_are_read():
    clock, made = Clock(), []
    execute, _ = _executor(clock)
    got = vr.read_assets(execute, {FAST: ["region"], BROKEN: ["region"]}, run_as=RUN_AS,
                         budget_s=vr.VALUES_READ_BUDGET_S, clock=clock, pool=_pool(made))
    assert got.unread == {BROKEN: "read_failed"} and got.values == {FAST: {"region": ["EMEA"]}}


def test_wi_m3g_29_with_no_budget_a_slow_asset_is_still_read():
    clock, made = Clock(), []
    execute, _ = _executor(clock, slow_by=3600)
    got = vr.read_assets(execute, {SLOW: ["region"]}, run_as=RUN_AS, budget_s=None, clock=clock, pool=_pool(made))
    assert got.unread == {} and got.values == {SLOW: {"region": ["EMEA"]}}


def test_wi_m3g_29_an_asset_with_no_candidate_dimension_makes_no_statement_and_is_not_unread():
    clock, made = Clock(), []
    execute, seen = _executor(clock)
    got = vr.read_assets(execute, {FAST: []}, run_as=RUN_AS, budget_s=5, clock=clock, pool=_pool(made))
    assert seen == [] and got.unread == {} and got.values == {FAST: {}}


def test_wi_m3g_29_the_real_pool_reads_every_asset():
    execute, seen = _executor(Clock())
    got = vr.read_assets(execute, {f"main.demo.fast_{i}": ["region"] for i in range(3)}, run_as=RUN_AS)
    assert got.unread == {} and len(got.values) == 3 and len(seen) == 3
