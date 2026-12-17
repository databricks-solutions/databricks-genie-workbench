"""Keys are recomputed when a run starts, and a run records the benchmark version it asked.

Prepare re-executes every golden route, before any ask. AC-WI-M3G-11.2: a route that no longer
executes retires its item for the run with ``route_failed``, and the item is in no measure. AC-WI-M3G-11.3 (in
part): the benchmark version comes from the dataset name. Fakes only: the warehouse is a plain function."""

import copy
from pathlib import Path

from .contract_yaml import load_yaml

from genie_one_eval import run_keys
from genie_one_eval.contracts.benchmark import RETIRED_REASONS
from genie_one_eval.contracts.question_set import Question
from genie_one_eval.store.sql import SqlError, SqlResult

CONTRACTS = Path(__file__).resolve().parents[4] / "contracts"
ROUTE = load_yaml(CONTRACTS / "package" / "benchmark.yaml")["examples"]["BenchmarkItem"]["golden_route"]


def _q(n, sql="SELECT 1", route=True):
    return Question(id=f"g-{n:016x}", question=f"How many, case {n}?", reference_sql=sql,
                    golden_route=copy.deepcopy(ROUTE) if route else None)


class Warehouse:
    """Runs the SQL it is given: refuses the statements named in ``fail`` and the access in ``denied``."""

    def __init__(self, fail=(), denied=()):
        self.fail, self.denied, self.sent = set(fail), set(denied), []

    def __call__(self, sql):
        self.sent.append(sql)
        if sql in self.denied:
            raise SqlError("PERMISSION_DENIED: no access", access_denied=True)
        if sql in self.fail:
            raise SqlError("[TABLE_OR_VIEW_NOT_FOUND] the table was dropped")
        return SqlResult()


# --- AC-WI-M3G-11.1 -------------------------------------------------------------------------------
def test_wi_m3g_11_prepare_reexecutes_every_golden_route():
    wh = Warehouse()
    qs = [_q(1, "SELECT a FROM t1"), _q(2, "SELECT b FROM t2"), _q(3, route=False)]
    out = run_keys.recompute(qs, wh)
    assert wh.sent == ["SELECT a FROM t1", "SELECT b FROM t2"]  # each route once; an item with no route, none
    assert [q.id for q in out.kept] == [q.id for q in qs]
    assert out.retired == {}


def test_wi_m3g_11_every_prepare_re_executes_the_routes_and_nothing_is_cached():
    wh = Warehouse()
    qs = [_q(1, "SELECT a FROM t1")]
    run_keys.recompute(qs, wh)
    run_keys.recompute(qs, wh)
    assert wh.sent == ["SELECT a FROM t1", "SELECT a FROM t1"]  # a stale key is never reused


# --- AC-WI-M3G-11.2 -------------------------------------------------------------------------------
def test_wi_m3g_11_a_route_that_no_longer_executes_is_retired_route_failed():
    wh = Warehouse(fail={"SELECT gone FROM t"})
    qs = [_q(1, "SELECT gone FROM t"), _q(2, "SELECT ok FROM t")]
    out = run_keys.recompute(qs, wh)
    assert out.retired == {qs[0].id: "route_failed"}
    assert [q.id for q in out.kept] == [qs[1].id]  # the retired item is not asked, so it is in no measure
    assert "route_failed" in RETIRED_REASONS


def test_wi_m3g_11_an_access_refusal_or_a_write_retires_the_route_and_a_write_is_never_sent():
    wh = Warehouse(denied={"SELECT x FROM secret"})
    qs = [_q(1, "SELECT x FROM secret"), _q(2, "DELETE FROM t")]
    out = run_keys.recompute(qs, wh)
    assert out.retired == {qs[0].id: "route_failed", qs[1].id: "route_failed"}
    assert wh.sent == ["SELECT x FROM secret"]


def test_wi_m3g_11_a_snapshot_whose_route_now_fails_stops_prepare_with_its_reason():
    wh = Warehouse(fail={"SELECT gone FROM t"})
    qs = [_q(1, "SELECT gone FROM t"), _q(2, "SELECT ok FROM t")]
    assert run_keys.stop_reason(run_keys.recompute(qs, wh)) == f"route_failed: {qs[0].id}"
    assert run_keys.stop_reason(run_keys.recompute([qs[1]], Warehouse())) is None


# --- AC-WI-M3G-11.3 (the benchmark version part) --------------------------------------------------
def test_wi_m3g_11_the_benchmark_version_a_run_asked_is_read_from_its_dataset_name():
    assert run_keys.benchmark_version_of("main.genie_one_eval.benchmark_finance_revenue__b3") == 3
    assert run_keys.benchmark_version_of("main.genie_one_eval.dataset_finance_revenue") is None
    assert run_keys.benchmark_version_of("/Volumes/main/genie_one_eval/question_sets/a.yaml") is None


# --- AC-WI-M3G-11.1, .2 (a dataset-pinned benchmark version: the stored item's route is the key) ----------------
def test_wi_m3g_11_a_question_with_no_stored_item_is_retired_route_failed_and_never_run():
    wh = Warehouse()
    qs = [_q(1, "SELECT a FROM t1", route=False), _q(2, "SELECT b FROM t2", route=False)]
    out = run_keys.recompute(qs, wh, routes={qs[0].id: "SELECT a FROM t1"})
    assert out.retired == {qs[1].id: "route_failed"}  # no stored item: nothing to key it by, so it is never asked
    assert wh.sent == ["SELECT a FROM t1"]
    assert [q.id for q in out.kept] == [qs[0].id]


def test_wi_m3g_11_a_stored_route_with_no_sql_is_kept_unrun():
    wh = Warehouse()
    qs = [_q(1, "SELECT a FROM t1", route=False)]
    out = run_keys.recompute(qs, wh, routes={qs[0].id: None})  # an agent's route: no statement runs here
    assert wh.sent == [] and out.retired == {} and [q.id for q in out.kept] == [qs[0].id]


def test_wi_m3g_11_stored_routes_are_the_versions_items_sql_by_item_id():
    """Only the version's own scope and benchmark version key it; rows are real stored items (item_from_row's shape)."""
    from genie_one_eval.contracts.benchmark import BenchmarkItem
    from genie_one_eval.generate.store import item_row

    from .test_wi_m3g_09_store import _item

    mine = BenchmarkItem.model_validate(_item(1))
    later = BenchmarkItem.model_validate(_item(2, benchmark_version=2))
    other = BenchmarkItem.model_validate(_item(3, scope_id="another-scope"))
    rows = [item_row(mine, version=1, holdout=False), item_row(later, version=2, holdout=False),
            item_row(other, version=1, holdout=False)]
    scope = run_keys.BenchmarkScope(scope_id=mine.scope_id, scope_version=3, benchmark_version=1)
    assert run_keys.stored_routes(rows, scope) == {mine.item_id: mine.golden_route.sql}


# --- AC-WI-M3G-11.1 and 12.1 (run 6 on dev): a benchmark question carries its stored item's fields --------
def _stored_rows():
    from genie_one_eval.contracts.benchmark import BenchmarkItem
    from genie_one_eval.generate.store import item_row

    from .test_wi_m3g_09_store import _item

    items = [BenchmarkItem.model_validate(_item(n)) for n in (1, 2)]
    return items, [item_row(i, version=1, holdout=n == 1) for n, i in enumerate(items, 1)]


def test_wi_m3g_11_a_benchmark_question_takes_its_stored_items_route_level_and_pattern():
    """Run 6 asked 3 generated questions and graded route_match not_built on each: the pinned record's question came
    without its golden route, key strength or pattern (the dataset reader keeps only question-set fields)."""
    items, rows = _stored_rows()
    scope = run_keys.BenchmarkScope(scope_id=items[0].scope_id, scope_version=3, benchmark_version=1)
    stored = run_keys.stored_items(rows, scope)
    bare = [Question(id=i.item_id, question=i.question) for i in items]  # as read_pinned gives them
    asked = [run_keys.with_stored_item(q, stored[q.id]) for q in bare]
    for q, item in zip(asked, items):
        assert q.golden_route == item.golden_route and q.golden_route is not None
        assert (q.key_strength, q.pattern_id) == (item.key_strength, item.pattern_id)
    assert [q.holdout for q in asked] == [True, False]  # the stored row's flag, never the record's


def test_wi_m3g_11_the_stored_routes_sql_is_derived_from_the_stored_items():
    items, rows = _stored_rows()
    scope = run_keys.BenchmarkScope(scope_id=items[0].scope_id, scope_version=3, benchmark_version=1)
    assert run_keys.stored_routes(rows, scope) == {i.item_id: i.golden_route.sql for i in items}
