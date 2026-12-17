"""A question with no period is ambiguous, so the planner phrases a scalar
aggregate (an aggregation with no grouping and no grain) with a period, and such questions are asked well rather than
set aside (the yield investigation's cause 5). The rule is the planner's, in one place (``plan.period_filter``, applied
by ``candidate_cells``), over the planner's real functions and synthetic airline assets:

- a period the values read holds (a STRING dimension whose values are years or quarters): its latest complete one (a
  period that ended before the plan's day), as an eq filter;
- else the asset's one date column (its only time dimension): the latest complete calendar year before the plan's
  day, as a range filter on it;
- an asset with no date column, or with two (which date a period means is the question's own ambiguity), and no
  period values: the cell is as before.

The phraser reads the period from the route's filters (``phrase.phrase_input``), so the question names it."""

from __future__ import annotations

from datetime import date

from genie_one_eval.generate import plan as P
from genie_one_eval.generate.phrase import phrase_input
from genie_one_eval.generate.route import OP_OF
from genie_one_eval.generate.semantics import metric_view_semantics
from genie_one_eval.generate.table_semantics import as_asset_semantics, table_semantics

from .test_wi_m3g_08_gate_qualify import route

AS_OF = date(2026, 12, 11)
LEGS = "main.air.flight_legs"
FARES = "main.air.mv_fares"
DEFINITION = {"scope_id": "scope-jl3", "personas": [], "rubric_items": [],
              "cost_cap": {"asks": None, "model_calls": None}}
YEAR_2025 = ["2025-01-01", "2025-12-31"]


def _table(ref, columns):
    return as_asset_semantics(table_semantics(ref, [{"name": n, "type": t} for n, t in columns]))


def _legs(date_type="DATE", extra=()):
    return _table(LEGS, [("origin", "STRING"), ("cabin", "STRING"), ("departure_date", date_type), *extra,
                         ("fare_amount", "DECIMAL(18,2)")])


def _asset(ref, kind="table"):
    return {"ref": ref, "kind": kind, "status": "ok", "certification": {"status": "certified"}, "use_30d": 5}


def _fares(period_dim="fiscal_quarter"):
    yaml = (f"version: 1.1\nsource: main.air.tickets\ndimensions:\n  - name: cabin\n    expr: cabin\n"
            f"  - name: {period_dim}\n    expr: {period_dim}\n  - name: issue_date\n    expr: issue_date\n"
            "measures:\n  - name: fare_revenue\n    expr: SUM(fare_amount)\n")
    return metric_view_semantics(FARES, yaml, column_types={"cabin": "STRING", period_dim: "STRING",
                                                            "issue_date": "DATE", "fare_revenue": "DECIMAL(18,2)"})


def _scalars(cells):
    return [c for c in cells if c["shape"] == "aggregation" and not c["group_by"] and c["time_grain"] is None]


def test_jl3_a_scalar_aggregate_over_a_date_column_names_the_latest_complete_year():
    cells = P.candidate_cells(LEGS, _asset(LEGS), _legs(), {}, as_of=AS_OF)
    scalars = _scalars(cells)
    assert scalars and all(c["filters"] == [{"dimension": "departure_date", "op": "range", "values": YEAR_2025}]
                           for c in scalars)
    # a grouped cell asks over its groups, as before: the rule is the scalar aggregate's alone
    assert all(not c["filters"] for c in cells if c["group_by"] and c["shape"] != "time_filter")


def test_jl3_a_timestamp_columns_year_ends_at_its_last_instant():
    scalars = _scalars(P.candidate_cells(LEGS, _asset(LEGS), _legs("TIMESTAMP"), {}, as_of=AS_OF))
    assert {tuple(f["values"]) for c in scalars for f in c["filters"]} == {("2025-01-01", "2025-12-31 23:59:59.999999")}


def test_jl3_a_period_the_values_read_holds_wins_and_is_its_latest_complete_one():
    # the metric view has a date column too (issue_date); the period its values read holds is the one named
    for dim, read, latest in (("fiscal_quarter", ["2026-Q2", "2026-Q3", "2026-Q4"], "2026-Q3"),
                              ("fiscal_year", ["2024", "2025", "2026"], "2025")):
        cells = P.candidate_cells(FARES, _asset(FARES, "metric_view"), _fares(dim), {dim: read}, as_of=AS_OF)
        scalars = _scalars(cells)
        assert {"dimension": dim, "op": "eq", "values": [latest]} in [f for c in scalars for f in c["filters"]]
        assert all(c["filters"] and all(f["dimension"] == dim for f in c["filters"]) for c in scalars), dim


def test_jl3_period_filter_picks_the_latest_complete_period_by_the_plans_day():
    sem = _fares()
    assert P.period_filter(sem, {"fiscal_quarter": ["2026-Q2", "2026-Q3", "2026-Q4"]}, AS_OF) == {
        "dimension": "fiscal_quarter", "op": "eq", "values": ["2026-Q3"]}
    assert P.period_filter(sem, {"fiscal_quarter": ["2026-Q4", "2027-Q1"]}, AS_OF) == {
        "dimension": "issue_date", "op": "range", "values": YEAR_2025}  # none complete: the date column's year
    assert P.period_filter(_legs(), {}, AS_OF) == {"dimension": "departure_date", "op": "range", "values": YEAR_2025}
    assert P.period_filter(_legs(), {}, None) is None  # no plan day, no period


def test_jl3_a_value_filtered_scalar_gets_the_period_too_and_a_period_filter_gets_no_second_one():
    quarters = {"cabin": ["Economy", "Premium"], "fiscal_quarter": ["2026-Q2", "2026-Q3", "2026-Q4"]}
    scalars = _scalars(P.candidate_cells(FARES, _asset(FARES, "metric_view"), _fares(), quarters, as_of=AS_OF))
    by_cabin = [c for c in scalars if any(f["dimension"] == "cabin" for f in c["filters"])]
    assert by_cabin and all({f["dimension"] for f in c["filters"]} == {"cabin", "fiscal_quarter"} for c in by_cabin)
    on_period = [c for c in scalars if [f["dimension"] for f in c["filters"]] == ["fiscal_quarter"]]
    assert on_period and all(len(c["filters"]) == 1 for c in on_period)
    # every scalar aggregate names a period: none is planned with no period
    assert all(any(f["dimension"] in ("fiscal_quarter", "issue_date") for f in c["filters"]) for c in scalars)


def test_jl3_an_asset_with_no_date_column_keeps_its_scalar_cell_as_before():
    bags = _table("main.air.bag_fees", [("cabin", "STRING"), ("bag_fee", "DECIMAL(10,2)")])
    scalars = _scalars(P.candidate_cells("main.air.bag_fees", _asset("main.air.bag_fees"), bags, {}, as_of=AS_OF))
    assert scalars and all(c["filters"] == [] for c in scalars)
    assert P.period_filter(bags, {}, AS_OF) is None


def test_jl3_two_date_columns_and_no_period_values_keep_the_scalar_cell_as_before():
    sem = _legs(extra=[("arrival_date", "DATE")])
    assert len(sem.time_dimensions) == 2
    scalars = _scalars(P.candidate_cells(LEGS, _asset(LEGS), sem, {}, as_of=AS_OF))
    assert scalars and all(c["filters"] == [] for c in scalars)


def test_jl3_a_count_of_everything_stays_unplanned_with_a_period_available():
    legs = _table(LEGS, [("origin", "STRING"), ("departure_date", "DATE")])  # a count-only table: COUNT(*) alone
    cells = P.candidate_cells(LEGS, _asset(LEGS), legs, {}, as_of=AS_OF)
    assert _scalars(cells) == [] and all(c["group_by"] for c in cells)


def test_jl3_the_default_plan_takes_the_plans_day_from_created_at_and_its_plan_validates():
    resolution = {"scope_version": 1, "error": None, "assets": [_asset(LEGS)]}
    plan = P.default_plan(DEFINITION, resolution, [_legs()], created_by="t", created_at="2026-12-11T09:30:00Z",
                          total=30).plan
    scalars = [c for c in plan["cells"] if c["asset_ref"] == LEGS and c["route_type"] == "table_sql"
               and c["shape"] == "aggregation" and not c["group_by"]]
    assert scalars and all({"dimension": "departure_date", "op": "range", "values": YEAR_2025} in c["filters"]
                           for c in scalars)
    P.validate_plan(plan, resolution, [_legs()])


def test_jl3_the_phraser_reads_the_period_from_the_routes_filters():
    """The plan's range is the route's between (route.OP_OF), and phrase_input hands it to the phraser."""
    period = P.period_filter(_legs(), {}, AS_OF)
    r = route(group_by=[], filters=[{"dimension": period["dimension"], "op": OP_OF[period["op"]],
                                     "values": period["values"]}])
    assert phrase_input(r, ())["filters"] == [{"dimension": "departure_date", "op": "between", "values": YEAR_2025}]


def test_jl3_the_planner_version_moves_past_8():
    assert P.PLANNER_VERSION >= 9  # 9 since JL3 (a scalar aggregate's period); the point here is past 8
    assert P.planner_changed({"planner_version": 8}) is True
    assert P.planner_changed({"planner_version": P.PLANNER_VERSION}) is False
