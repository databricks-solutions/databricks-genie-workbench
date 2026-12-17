"""WI-M3G-08 W-02: deterministic_checks (AC-04 to AC-07 of lanes/qualify/requirements.md, and its
failure tables R-01 to R-05). Every input is a contracts.benchmark class, built by its own parse; the executor
is a recording fake."""

from __future__ import annotations

import copy
import os
import random
from pathlib import Path

import pytest
from .contract_yaml import load_yaml

from genie_one_eval.contracts.benchmark import QUALIFICATION_CHECKS, GoldenRoute, Key, Provenance, parse
from databricks.sdk import errors as sdk_errors

from genie_one_eval.generate.qualify_checks import (
    ERROR_CLASSES,
    ORDER,
    ROW_CAP,
    Candidate,
    deterministic_checks,
    error_class,
    later_duplicates,
    literal_values_sql,
)

BENCHMARK = Path(__file__).resolve().parents[4] / "contracts" / "package" / "benchmark.yaml"
MV = "main.demo.mv_revenue"
SQL = (f"SELECT `region`, MEASURE(`net_revenue`) AS `net_revenue` FROM `main`.`demo`.`mv_revenue` "
       "WHERE `fiscal_quarter` IN ('2026-Q2') GROUP BY `region`")
ROUTE = {
    "schema_version": 1, "kind": "metric_view", "asset_refs": [{"kind": "metric_view", "ref": MV}], "sql": SQL,
    "measure": "net_revenue", "group_by": ["region"],
    "filters": [{"dimension": "fiscal_quarter", "op": "in", "values": ["2026-Q2"]}],
    "time_grain": None, "as_of": None, "timezone": "America/New_York", "run_as": "app_sp", "curated": None,
    "corroboration": None, "agent": None, "accepted_sources": [{"kind": "metric_view", "ref": MV}],
}
COLUMNS = [{"name": "region", "type_text": "STRING"}, {"name": "net_revenue", "type_text": "DECIMAL(18,2)"}]
ROWS = [["EMEA", 120.5], ["APAC", 98.0]]
HASH = "a" * 64


def key(rows=None, row_count=None, rows_hash=HASH, columns=None) -> Key:
    rows = copy.deepcopy(ROWS if rows is None else rows)
    return parse(Key, {"columns": columns or COLUMNS, "row_count": len(rows) if row_count is None else row_count,
                       "rows_hash": rows_hash, "rows_sample": rows, "executed_at": "2026-11-05T10:00:00Z"})


def route(**changes) -> GoldenRoute:
    return parse(GoldenRoute, {**copy.deepcopy(ROUTE), **changes})


def candidate(n=1, *, k="default", pattern="revenue.net_revenue:aggregation", question=None, r=None,
              asset=MV) -> Candidate:
    return Candidate(
        item_id=f"g-{n:016x}", cell_id=f"cell-{n}", question=question or f"What was net revenue by region, case {n}?",
        restatement="net_revenue by region", item_kind="keyed", expect="answer", route=r or route(),
        key=key() if k == "default" else k, key_strength="governed", pattern_id=pattern,
        provenance=parse(Provenance, {"schema_version": 1, "origin": "generated", "source": None}), asset_ref=asset)


class Executor:
    """Answers by SQL: the route's re-execution with ``again``, a literal read with ``literals``; records calls."""

    def __init__(self, again=None, literals=None, raises=()):
        self.again = again if again is not None else key()
        self.literals = literals if literals is not None else key(rows=[["2026-Q2"]], columns=[
            {"name": "fiscal_quarter", "type_text": "STRING"}])
        self.raises = raises
        self.calls: list[tuple[str, str]] = []

    def __call__(self, sql, *, run_as):
        self.calls.append((sql, run_as))
        kind = "literal" if "GROUP BY `fiscal_quarter`" in sql else "route"
        if kind in self.raises:
            raise TimeoutError("warehouse token sk-SECRET timed out")
        return self.literals if kind == "literal" else self.again


def checks(cands, execute=None, contexts=None) -> dict:
    contexts = {MV: "Revenue net of refunds, by region."} if contexts is None else contexts
    result = deterministic_checks(cands, execute=execute or Executor(), contexts=contexts)
    return {item: {c.check: c for c in lst} for item, lst in result.items()}


def one(c=None, **kw):
    c = c or candidate()
    return checks([c], **kw)[c.item_id]


# --- the shape and the constants --------------------------------------------------------------

def test_wi_m3g_08_checks_seven_checks_in_the_interfaces_order():
    result = deterministic_checks([candidate()], execute=Executor(), contexts={MV: ""})
    assert [c.check for c in result[candidate().item_id]] == list(ORDER)
    assert set(ORDER) == set(QUALIFICATION_CHECKS) - {"round_trip", "quality"}


def test_wi_m3g_08_checks_the_row_cap_is_the_contracts():
    assert load_yaml(BENCHMARK)["row_cap"] == ROW_CAP == 200


def test_wi_m3g_08_checks_a_complete_item_passes_every_check():  # the control for every rule below
    assert {name: c.outcome for name, c in one().items()} == {name: "pass" for name in ORDER}


# --- AC-04: execution ------------------------------------------------------------------------

@pytest.mark.parametrize("again,detail", [
    (key(rows_hash="b" * 64), {"columns_differ": False}),
    (key(columns=[{"name": "region", "type_text": "STRING"}, {"name": "revenue", "type_text": "DOUBLE"}]),
     {"columns_differ": True}),
])
def test_wi_m3g_08_checks_two_executions_that_differ_fail_deterministic(again, detail):
    got = one(execute=Executor(again=again))["deterministic"]
    assert (got.outcome, got.reason, got.detail) == ("fail", "results_differ", detail)


def test_wi_m3g_08_checks_the_route_runs_again_as_its_own_identity():
    ex = Executor()
    one(candidate(r=route(run_as="persona:analyst")), execute=ex)
    assert (SQL, "persona:analyst") in ex.calls


@pytest.mark.parametrize("sql,shape", [
    ("SELECT region FROM t LIMIT 5", "unordered_limit"),
    ("SELECT region, rand() FROM t", "nondeterministic_function"),
    ("SELECT region FROM t WHERE d < current_date()", "clock_function"),
])
def test_wi_m3g_08_checks_unstable_sql_shapes_fail_deterministic(sql, shape):
    ex = Executor()  # the hashes would agree: the shape alone fails it
    got = one(candidate(r=route(sql=sql)), execute=ex)["deterministic"]
    assert (got.outcome, got.reason) == ("fail", "results_differ")
    assert got.detail.get("shapes", [None])[0] == shape
    assert not [c for c in ex.calls if c[0] == sql]  # no warehouse call for a shape that can't be stable


def test_wi_m3g_08_checks_no_rows_fails_non_empty():
    empty = key(rows=[], rows_hash="e" * 64)
    got = one(candidate(k=empty), execute=Executor(again=empty))
    assert (got["non_empty"].outcome, got["non_empty"].reason) == ("fail", "no_rows")
    assert got["deterministic"].outcome == "pass"  # two equal empty results are still stable


def test_wi_m3g_08_checks_over_the_row_cap_fails():
    big = key(rows=[["r", 1.0]] * 200, row_count=201)
    got = one(candidate(k=big), execute=Executor(again=big))["row_cap"]
    assert (got.outcome, got.reason, got.detail) == ("fail", "over_row_cap", {"row_count": 201, "cap": 200})
    at_cap = key(rows=[["r", 1.0]] * 200)
    assert one(candidate(k=at_cap), execute=Executor(again=at_cap))["row_cap"].outcome == "pass"


def test_wi_m3g_08_checks_a_partial_sample_still_decides_the_hash():
    big = key(rows=[["r", 1.0]] * 200, row_count=450)  # rows_hash covers all 450 rows
    assert one(candidate(k=big), execute=Executor(again=big))["deterministic"].outcome == "pass"


def test_wi_m3g_08_checks_a_second_execution_error_is_route_error():
    got = one(execute=Executor(raises=("route",)))["deterministic"]
    assert (got.outcome, got.reason, got.detail) == ("not_run", "route_error", {"error_class": "TimeoutError"})
    assert "SECRET" not in repr(got.detail)


# --- the lead's Q-08 ruling: route_error's class by an explicit allow-list ----------------------

@pytest.mark.parametrize("cls,name", [(c, n) for c, n in ERROR_CLASSES], ids=[n for _, n in ERROR_CLASSES])
def test_wi_m3g_08_checks_q08_each_known_error_class_names_itself(cls, name):
    assert error_class(_planted(cls)) == name  # subclasses listed before their parents


def _planted(cls):
    """An instance of ``cls`` carrying a planted message; the OpenAI SDK's, JSON's and pydantic's errors take more than
    a message (lane added them)."""
    import json

    import httpx
    from pydantic import BaseModel, ValidationError

    msg = "planted message sk-SECRET"
    request = httpx.Request("POST", "https://workspace.example.com/x")
    if cls is json.JSONDecodeError:
        return cls(msg, "{", 0)
    if cls is ValidationError:
        class Shape(BaseModel):
            n: int
        try:
            Shape.model_validate({"n": msg})
        except ValidationError as exc:
            return exc
    if cls.__module__.startswith("openai"):
        import openai

        if issubclass(cls, openai.APIStatusError):
            return cls(msg, response=httpx.Response(400, request=request), body=None)
        if issubclass(cls, openai.APITimeoutError):
            return cls(request=request)
        if issubclass(cls, openai.APIConnectionError):
            return cls(message=msg, request=request)
        return cls(msg, request=request, body=None)
    return cls(msg)


def test_wi_m3g_08_checks_q08_an_unknown_error_is_other_and_never_its_message():
    class WarehouseHiccup(Exception):
        pass

    assert error_class(WarehouseHiccup("sk-SECRET")) == "other"
    assert error_class(RuntimeError("x")) == "other"  # ValueError is on the list now
    sub = type("PermissionDeniedSubclass", (sdk_errors.PermissionDenied,), {})
    assert error_class(sub("x")) == "PermissionDenied"  # the most specific known class


# --- the lead's Q-09 ruling: display names, by a quoting rule ------------------------------------

@pytest.mark.parametrize("name", ["Defect Status", "Aircraft Age (Years)", "Owner's Region", "d" * 255])
def test_wi_m3g_08_checks_q09_a_real_display_name_is_read_back_quoted(name):
    sql = literal_values_sql(MV, name, ["Open"])
    assert sql == (f"SELECT `{name}` FROM `main`.`demo`.`mv_revenue` WHERE `{name}` IN ('Open') GROUP BY `{name}`")


@pytest.mark.parametrize("values,found,missing", [
    (["2026-Q2"], [["2026-Q2"]], []),
    (["2026-Q2", "2027-Q9"], [["2026-Q2"]], ["2027-Q9"]),
    (["2027-Q9"], [], ["2027-Q9"]),
])
def test_wi_m3g_08_checks_a_missing_literal_fails(values, found, missing):
    r = route(filters=[{"dimension": "fiscal_quarter", "op": "in", "values": values}])
    lit = key(rows=found, columns=[{"name": "fiscal_quarter", "type_text": "STRING"}], rows_hash="c" * 64)
    got = one(candidate(r=r), execute=Executor(literals=lit))["literal_values"]
    if missing:
        assert (got.outcome, got.reason, got.detail) == ("fail", "literal_not_found", {"missing": missing})
    else:
        assert (got.outcome, got.detail) == ("pass", {"missing": []})


def test_wi_m3g_08_checks_a_literal_read_column_matches_in_any_case():
    """Batch 2 review P3-6: Databricks returns the asset's own spelling of a column, which may differ in case."""
    r = route(filters=[{"dimension": "fiscal_quarter", "op": "in", "values": ["2026-Q2"]}])
    lit = key(rows=[["2026-Q2"]], columns=[{"name": "Fiscal_Quarter", "type_text": "STRING"}], rows_hash="c" * 64)
    got = one(candidate(r=r), execute=Executor(literals=lit))["literal_values"]
    assert (got.outcome, got.detail) == ("pass", {"missing": []})


def test_wi_m3g_08_checks_literal_values_reads_only_eq_and_in_values():
    r = route(filters=[{"dimension": "order_date", "op": "between", "values": ["2026-01-01", "2026-03-31"]}])
    ex = Executor()
    got = one(candidate(r=r), execute=ex)["literal_values"]
    assert (got.outcome, got.detail) == ("pass", {"missing": []})
    assert not [c for c in ex.calls if "order_date" in c[0]]  # bounds needn't exist as values


def test_wi_m3g_08_checks_the_literal_read_is_one_read_only_query_of_the_asked_values():
    sql = literal_values_sql(MV, "fiscal_quarter", ["2026-Q2", "it's"])
    assert sql == ("SELECT `fiscal_quarter` FROM `main`.`demo`.`mv_revenue` WHERE `fiscal_quarter` IN "
                   "('2026-Q2', 'it\\'s') GROUP BY `fiscal_quarter`")


def test_wi_m3g_08_checks_a_literal_read_error_is_route_error():
    got = one(execute=Executor(raises=("literal",)))["literal_values"]
    assert (got.outcome, got.reason, got.detail) == ("not_run", "route_error", {"error_class": "TimeoutError"})


@pytest.mark.parametrize("ref,dimension,values", [
    ("demo.mv", "fiscal_quarter", ["x"]), ("main.demo.mv-x", "fiscal_quarter", ["x"]),
    (MV, "fiscal`quarter", ["x"]), (MV, "q`) OR 1=1 --", ["x"]), (MV, "fiscal\nquarter", ["x"]),
    (MV, "fiscal\x07quarter", ["x"]), (MV, "d" * 256, ["x"]), (MV, "fiscal_quarter", ["a\nb"]),
    (MV, "fiscal_quarter", []),
])
def test_wi_m3g_08_checks_an_unsafe_literal_read_is_never_sent(ref, dimension, values):
    assert literal_values_sql(ref, dimension, values) is None
    r = route(asset_refs=[{"kind": "metric_view", "ref": ref}],
              filters=[{"dimension": dimension, "op": "eq", "values": values or ["x"]}])
    ex = Executor()
    got = one(candidate(r=r), execute=ex)["literal_values"]
    if values:
        assert (got.reason, got.detail) == ("undecidable", {"undecidable": "unsafe_read"})
        assert [sql for sql, _ in ex.calls] == [SQL]  # only the route's re-execution: no literal read was sent


# --- AC-05: duplicate ------------------------------------------------------------------------

def test_wi_m3g_08_checks_a_later_item_of_one_pattern_records_duplicate_of():
    first, second, other = candidate(1), candidate(2), candidate(3, pattern="revenue.net_revenue:lookup")
    got = checks([first, second, other])
    assert got[first.item_id]["duplicate"].outcome == "pass"
    d = got[second.item_id]["duplicate"]
    assert (d.outcome, d.reason, d.detail) == ("fail", "duplicate_of", {"duplicate_of": first.item_id})
    assert got[other.item_id]["duplicate"].outcome == "pass"
    assert checks([]) == {}


def test_wi_m3g_08_checks_a_shared_item_id_is_a_later_duplicate_by_position():
    a, b = candidate(1), candidate(1, pattern="revenue.net_revenue:lookup")
    assert later_duplicates([a, b, candidate(2)]) == frozenset({1})
    assert checks([a, b])[a.item_id]["duplicate"].outcome == "pass"  # the first's list; the gate drops b


# --- AC-06: leaks_context --------------------------------------------------------------------

@pytest.mark.parametrize("context,outcome", [
    ("Ask: what was net revenue by region, case 1? Use this view.", "fail"),  # word for word, folded
    ("WHAT WAS NET-REVENUE BY REGION   CASE 1", "fail"),
    ("What was net revenue by region, case 12?", "pass"),  # the question's tokens, plus a longer one
    ("", "pass"),  # nothing to leak into
    ("Revenue net of refunds.", "pass"),
])
def test_wi_m3g_08_checks_a_question_in_its_context_fails_leaks_context(context, outcome):
    got = one(contexts={MV: context})["leaks_context"]
    assert got.outcome == outcome
    if outcome == "fail":
        assert got.reason == "question_in_context"


def test_wi_m3g_08_checks_only_the_items_asset_context_is_read():
    contexts = {MV: "", "main.demo.other": "What was net revenue by region, case 1?"}
    assert one(contexts=contexts)["leaks_context"].outcome == "pass"


def test_wi_m3g_08_checks_a_missing_context_never_passes():
    for contexts, why in (({}, "no_context"), ({MV: None}, "bad_context")):
        got = one(contexts=contexts)["leaks_context"]
        assert (got.outcome, got.reason, got.detail) == ("fail", "undecidable", {"undecidable": why})


# --- AC-07: degenerate_key -------------------------------------------------------------------

@pytest.mark.parametrize("rows,outcome", [
    ([[None, 120.5], ["EMEA", None], ["APAC", None]], "fail"),  # the only value sits in the NULL group
    ([[None, 120.5], [None, 7.0]], "fail"),
    ([[None, 120.5], ["EMEA", 3.0]], "pass"),  # a value in a real group
    ([["EMEA", 120.5], ["APAC", 98.0]], "pass"),
])
def test_wi_m3g_08_checks_a_measure_only_in_the_null_group_is_degenerate(rows, outcome):
    k = key(rows=rows)
    got = one(candidate(k=k), execute=Executor(again=k))["degenerate_key"]
    assert got.outcome == outcome
    if outcome == "fail":
        assert (got.reason, got.detail) == ("null_group_only", {"dimension": "region"})


@pytest.mark.parametrize("rows,outcome", [
    ([["EMEA", None], ["APAC", None]], "pass"),  # a lookup's answer is its dimension: no measure is read
    ([[None, 1.0], ["EMEA", None]], "pass"),
    ([[None, 1.0], [None, None]], "fail"),  # the dimension is NULL in every row
])
def test_wi_m3g_08_adr055_a_lookup_is_degenerate_only_when_its_dimension_is_null_throughout(rows, outcome):
    k = key(rows=rows)
    got = one(candidate(r=route(measure=None), k=k), execute=Executor(again=k))["degenerate_key"]
    assert (got.outcome, got.reason) == (outcome, None if outcome == "pass" else "null_group_only")


def test_wi_m3g_08_checks_an_ungrouped_key_has_no_null_group():
    r = route(group_by=[])
    k = key(rows=[[None, 5.0]])
    got = one(candidate(r=r, k=k), execute=Executor(again=k))["degenerate_key"]
    assert (got.outcome, got.detail) == ("pass", {"grouped": False})


MEASURE_ONLY = [{"name": "net_revenue", "type_text": "DECIMAL(18,2)"}]


@pytest.mark.parametrize("rows,columns", [
    ([[None]], MEASURE_ONLY),  # SUM over a filter that matches no rows
    ([[None, None]], None),
])
def test_wi_m3g_08_g_ben_02_an_ungrouped_key_whose_only_value_is_null_is_excluded(rows, columns):
    """G-BEN-02 (review m3g-routes-qualify r1 P1-1): a golden answer of NULL is never a key. The grouped
    twin is undecidable ``all_measures_null``; the ungrouped one must be too, never a pass."""
    r = route(group_by=[])
    k = key(rows=rows, columns=columns)
    got = one(candidate(r=r, k=k), execute=Executor(again=k))["degenerate_key"]
    assert (got.outcome, got.reason, got.detail) == ("fail", "undecidable", {"undecidable": "all_measures_null"})


def test_wi_m3g_08_g_ben_02_a_grouped_key_whose_measure_is_null_throughout_is_excluded():
    k = key(rows=[["EMEA", None], ["APAC", None]])
    got = one(candidate(k=k), execute=Executor(again=k))["degenerate_key"]
    assert (got.outcome, got.reason, got.detail) == ("fail", "undecidable", {"undecidable": "all_measures_null"})


# --- benchmark 1.47: a single-valued or header-like grouping column ------------------------
NAMED = [{"name": "passenger_name", "type_text": "STRING"}, {"name": "net_revenue", "type_text": "DECIMAL(18,2)"}]


def test_wi_m3g_08_m24h_a_lookup_of_a_column_holding_its_own_name_is_a_header_loaded_as_data():
    k = key(rows=[["Passenger Name", None]], columns=NAMED)
    got = one(candidate(r=route(measure=None, group_by=["passenger_name"]), k=k), execute=Executor(again=k))["degenerate_key"]
    assert (got.outcome, got.reason, got.detail) == ("fail", "header_value", {"dimension": "passenger_name"})


def test_wi_m3g_08_m24h_a_lookup_with_one_value_asks_nothing_the_data_varies_on():
    k = key(rows=[["EMEA", None]])
    got = one(candidate(r=route(measure=None), k=k), execute=Executor(again=k))["degenerate_key"]
    assert (got.outcome, got.reason, got.detail) == ("fail", "single_value", {"dimension": "region"})


def test_wi_m3g_08_m24h_a_measure_grouped_by_a_constant_column_is_single_valued():
    k = key(rows=[["EMEA", 120.5], ["EMEA", 98.0]])
    got = one(candidate(k=k), execute=Executor(again=k))["degenerate_key"]
    assert (got.outcome, got.reason, got.detail) == ("fail", "single_value", {"dimension": "region"})


def test_wi_m3g_08_m24h_a_null_group_beside_one_value_is_two_groups_and_a_real_value_is_never_a_header():
    k = key(rows=[[None, 1.0], ["EMEA", 2.0]])
    assert one(candidate(k=k), execute=Executor(again=k))["degenerate_key"].outcome == "pass"
    k = key(rows=[["Region one", 1.0], ["Region two", 2.0]])
    assert one(candidate(k=k), execute=Executor(again=k))["degenerate_key"].outcome == "pass"


def test_wi_m3g_08_m24h_the_new_reasons_are_contract_codes():
    from genie_one_eval.contracts.benchmark import CHECK_REASONS
    assert {"single_value", "header_value"} <= set(CHECK_REASONS)


TIMED = [{"name": "order_date", "type_text": "DATE"}, {"name": "net_revenue", "type_text": "DECIMAL(18,2)"}]


@pytest.mark.parametrize("rows,outcome", [
    ([[None, 120.5], ["2026-01-01", None]], "fail"),  # the only value sits in the NULL time bucket
    ([[None, 120.5], ["2026-01-01", 3.0]], "pass"),
])
def test_wi_m3g_08_p1a_a_grain_groups_the_key_by_its_implied_time_dimension(rows, outcome):
    """Review A P1-A (AC-08.6): a grain with no time dimension in group_by still groups the key by the
    time column it truncates, so a value only in its NULL bucket is degenerate, as with the explicit grouping."""
    k = key(rows=rows, columns=TIMED)
    for r in (route(group_by=[], time_grain="month"), route(group_by=["order_date"], time_grain="month")):
        got = one(candidate(r=r, k=k), execute=Executor(again=k))["degenerate_key"]
        assert got.outcome == outcome, r.group_by
        if outcome == "fail":
            assert (got.reason, got.detail) == ("null_group_only", {"dimension": "order_date"})


def test_wi_m3g_08_p1a_the_implied_time_column_is_checked_beside_a_named_dimension():
    cols = [{"name": "region", "type_text": "STRING"}, *TIMED]
    k = key(rows=[["EMEA", None, 120.5], ["APAC", "2026-01-01", None]], columns=cols)
    got = one(candidate(r=route(group_by=["region"], time_grain="month"), k=k), execute=Executor(again=k))
    assert (got["degenerate_key"].reason, got["degenerate_key"].detail) == ("null_group_only",
                                                                         {"dimension": "order_date"})


def test_wi_m3g_08_p1a_a_grain_with_no_time_column_in_the_key_is_undecidable():
    k = key(rows=[[120.5]], columns=MEASURE_ONLY)
    got = one(candidate(r=route(group_by=[], time_grain="month"), k=k), execute=Executor(again=k))["degenerate_key"]
    assert (got.outcome, got.reason, got.detail) == ("fail", "undecidable", {"undecidable": "no_group_column"})


PROPERTY_SEED = int(os.environ.get("G1E_PROPERTY_SEED", "20261112"))
PROPERTY_RUNS = int(os.environ.get("G1E_PROPERTY_RUNS", "500"))


def test_wi_m3g_08_pr_ben_02_any_all_null_column_under_a_grain_is_excluded():
    """PR-BEN-02 with a grain (review A P1-A): grouped by 0 or 1 named dimensions plus the grain's implied time
    column, any key column NULL in every valued row never passes."""
    for n in range(PROPERTY_RUNS):
        rng = random.Random(f"{PROPERTY_SEED}:pr_ben_02_grain:{n}")
        group_by = ["region"][:rng.randint(0, 1)]
        cols = [*({"name": d, "type_text": "STRING"} for d in group_by), *TIMED]
        nulled = rng.randrange(len(cols))
        rows = []
        for i in range(rng.randint(1, 5)):
            row = [f"RE{i}" for _ in group_by] + [f"2026-0{1 + i % 9}-01", round(rng.uniform(1, 500), 2)]
            row[nulled] = None
            rows.append(row)
        k = key(rows=rows, columns=cols)
        got = one(candidate(r=route(group_by=group_by, time_grain="month"), k=k), execute=Executor(again=k))
        where = f"seed {PROPERTY_SEED}, run {n}: group_by={group_by} nulled={cols[nulled]['name']}"
        assert got["degenerate_key"].outcome != "pass" or got["non_empty"].outcome != "pass", where


def test_wi_m3g_08_pr_ben_02_any_all_null_key_column_at_any_grouping_is_excluded():
    """PR-BEN-02: for any key with one column NULL in every row (the measure or a grouped dimension), grouped by
    0 to 2 dimensions or a lookup, qualification never passes it: ``degenerate_key`` or ``non_empty`` fails.
    Seeded (core harness R12); a failure names the seed and run, replayed with G1E_PROPERTY_SEED and _RUNS."""
    dims = ["region", "country"]
    for n in range(PROPERTY_RUNS):
        rng = random.Random(f"{PROPERTY_SEED}:pr_ben_02:{n}")
        group_by = dims[:rng.randint(0, 2)]
        lookup = bool(group_by) and rng.random() < 0.25
        cols = [{"name": d, "type_text": "STRING"} for d in group_by]
        if not lookup:
            cols.append({"name": "net_revenue", "type_text": "DECIMAL(18,2)"})
        nulled = rng.randrange(len(cols)) if lookup or group_by else len(cols) - 1
        rows = []
        for i in range(rng.randint(1, 5)):
            row = [f"{d[:2].upper()}{i}" for d in group_by] + ([] if lookup else [round(rng.uniform(1, 500), 2)])
            row[nulled] = None
            rows.append(row)
        if lookup and nulled != 0:  # a lookup answers with its first dimension: null that one
            for row in rows:
                row[0] = None
        k = key(rows=rows, columns=cols)
        r = route(group_by=group_by, measure=None if lookup else "net_revenue")
        got = one(candidate(r=r, k=k), execute=Executor(again=k))
        where = f"seed {PROPERTY_SEED}, run {n}: group_by={group_by} lookup={lookup} nulled={cols[nulled]['name']}"
        assert got["degenerate_key"].outcome != "pass" or got["non_empty"].outcome != "pass", where


# --- keyless items and every undecidable case ---------------------------------------------------

def test_wi_m3g_08_checks_keyless_items_run_no_key_check():
    ex = Executor()
    got = one(candidate(k=None), execute=ex)
    for name in ("deterministic", "non_empty", "row_cap", "literal_values", "degenerate_key"):
        assert (got[name].outcome, got[name].reason) == ("not_run", "no_key")
    assert got["duplicate"].outcome == "pass" and got["leaks_context"].outcome == "pass"
    assert ex.calls == []


UNDECIDABLE = [
    ("deterministic", "no_sql", lambda: dict(c=candidate(r=route(sql=None)))),
    ("deterministic", "unparseable", lambda: dict(c=candidate(r=route(sql="SELECT 'open")))),
    ("deterministic", "no_rows_hash", lambda: dict(c=candidate(k=key(rows_hash=" ")))),
    ("deterministic", "no_rows_hash", lambda: dict(execute=Executor(again=key(rows_hash="")))),
    ("literal_values", "partial_read", lambda: dict(execute=Executor(literals=key(
        rows=[["2026-Q2"]], row_count=3, columns=[{"name": "fiscal_quarter", "type_text": "STRING"}])))),
    ("literal_values", "unexpected_rows", lambda: dict(execute=Executor(literals=key(
        rows=[["2026-Q2"], ["2026-Q3"]], columns=[{"name": "fiscal_quarter", "type_text": "STRING"}])))),
    ("literal_values", "unexpected_rows", lambda: dict(execute=Executor(literals=key(
        rows=[["1999-Q1"]], columns=[{"name": "fiscal_quarter", "type_text": "STRING"}])))),
    # qualify review r1 P1: a value counts only from one result column, the asked dimension's
    ("literal_values", "unexpected_columns", lambda: {"execute": Executor(literals=key(
        rows=[["2026-Q2"]], columns=[{"name": "region", "type_text": "STRING"}]))}),
    ("literal_values", "unexpected_columns", lambda: {"execute": Executor(literals=key(
        rows=[["2026-Q2", "x"]], columns=[{"name": "fiscal_quarter", "type_text": "STRING"},
                                          {"name": "region", "type_text": "STRING"}]))}),
    ("literal_values", "unexpected_columns", lambda: {"execute": Executor(literals=key(
        rows=[], rows_hash="e" * 64, columns=[{"name": "region", "type_text": "STRING"}]))}),
    ("literal_values", "unsafe_read", lambda: dict(c=candidate(r=route(
        filters=[{"dimension": "fiscal`quarter", "op": "eq", "values": ["x"]}])))),
    ("degenerate_key", "partial_key", lambda: dict(c=candidate(k=key(rows=[["r", 1.0]] * 200, row_count=201)))),
    # qualify review r1 P2: a row narrower or wider than the columns, never an IndexError
    ("degenerate_key", "row_width", lambda: {"c": candidate(k=key(rows=[["EMEA", 1.0], ["APAC"]]))}),
    ("degenerate_key", "row_width", lambda: {"c": candidate(k=key(rows=[["EMEA", 1.0, "x"]]))}),
    ("degenerate_key", "no_measure_column", lambda: dict(c=candidate(r=route(measure="gross")))),
    ("degenerate_key", "no_group_column", lambda: dict(c=candidate(r=route(measure=None, group_by=[])))),
    ("degenerate_key", "no_group_column", lambda: dict(c=candidate(r=route(measure=None, group_by=["country"])))),
    ("degenerate_key", "no_group_column", lambda: dict(c=candidate(r=route(group_by=["country"])))),
    ("degenerate_key", "all_measures_null", lambda: dict(c=candidate(k=key(rows=[["EMEA", None]])))),
    ("duplicate", "bad_item_id", lambda: dict(c=Candidate(**{**candidate().__dict__, "item_id": "q-1"}))),
    ("duplicate", "bad_pattern_id", lambda: dict(c=candidate(pattern="Revenue:aggregation"))),
    ("leaks_context", "no_context", lambda: dict(contexts={})),
    ("leaks_context", "empty_question", lambda: dict(c=candidate(question=" ?! "))),
]


def test_g2_an_empty_key_is_decided_by_non_empty_not_by_degenerate_key():
    # G2 (dev 2026-12-07): an empty result was undecidable on degenerate_key as well as failing non_empty. Nothing is
    # graded on an empty key, so degenerate_key is not_run (no_rows) and non_empty decides it: a fail, no undecidable.
    got = checks([candidate(k=key(rows=[], rows_hash="e" * 64))])[candidate().item_id]
    assert (got["degenerate_key"].outcome, got["degenerate_key"].reason) == ("not_run", "no_rows")
    assert (got["non_empty"].outcome, got["non_empty"].reason) == ("fail", "no_rows")


@pytest.mark.parametrize("check,why,make", UNDECIDABLE, ids=[f"{c}-{w}-{i}" for i, (c, w, _) in enumerate(UNDECIDABLE)])
def test_wi_m3g_08_checks_an_undecidable_check_never_passes(check, why, make):
    kw = make()
    c = kw.pop("c", candidate())
    got = checks([c], **kw)[c.item_id][check]
    assert (got.outcome, got.reason, got.detail) == ("fail", "undecidable", {"undecidable": why})
