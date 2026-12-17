"""JL-2 (one owner for each judgment): the quality judge's structural rules belong to the planner,
so such a question is never planned rather than planned and discarded. Each rule over the planner's real functions
(``candidate_cells``, ``follow_up_cell``, ``default_plan``'s cross cells) and qualify's shared rule
(``question_rules.counts_every_row``), with synthetic airline assets.

- a count per identifier: a metric view's identifier-like dimension (a ticket number, a booking reference) is never a
  group_by, a comparison's or top_n's dimension, a filter, a follow_up drill-down or a ratio's shared dimension (a
  table's identifiers were never dimensions);
- a ratio of two counts of the same thing: two parts that both count every row of one source table make no ratio;
- G9's degenerate count: an owner-defined table measure whose expression is a bare COUNT counts every row, so it is
  never planned ungrouped, and qualify reads the same rule; a defined non-count total (a revenue sum) stays;
- a raw row count of a table (COUNT(*), no group, no filter, no grain) is never planned (already closed by GQ-5,
  G4 and WC fix 3; pinned here).
"""

from __future__ import annotations

from genie_one_eval.contracts.scope import JoinEdge, SemanticSource
from genie_one_eval.generate import plan as P
from genie_one_eval.generate import question_rules
from genie_one_eval.generate.join_evidence import JoinInputs
from genie_one_eval.generate.semantics import AssetSemantics, Field, metric_view_semantics
from genie_one_eval.generate.table_semantics import COUNT_ALL, as_asset_semantics, table_semantics

TICKETS = "main.air.mv_tickets"
TICKETS_YAML = """
version: 1.1
source: main.air.tickets
dimensions:
  - name: ticket_number
    expr: ticket_number
  - name: cabin
    expr: cabin
  - name: route
    expr: route
measures:
  - name: fare_revenue
    expr: SUM(fare_amount)
"""
TICKET_TYPES = {"ticket_number": "STRING", "cabin": "STRING", "route": "STRING", "fare_revenue": "DECIMAL(18,2)"}

DEFINITION = {"scope_id": "scope-jl2", "personas": [], "rubric_items": [],
              "cost_cap": {"asks": None, "model_calls": None}}


def _mv_asset(ref, cert="certified", use=5):
    return {"ref": ref, "kind": "metric_view", "status": "ok", "certification": {"status": cert}, "use_30d": use}


def _view_yaml(source, dims, measures):
    lines = ["version: 1.1", f"source: {source}", "dimensions:"]
    lines += [f"  - name: {d}\n    expr: {d}" for d in dims]
    lines += ["measures:"] + [f"  - name: {n}\n    expr: {e}" for n, e in measures]
    return "\n".join(lines) + "\n"


def _view(ref, source, dims, measures, use=5):
    types = {d: "STRING" for d in dims}
    return _mv_asset(ref, use=use), metric_view_semantics(ref, _view_yaml(source, dims, measures), column_types=types)


def _cross(resolution_assets, semantics, joins):
    resolution = {"scope_version": 1, "error": None, "assets": resolution_assets}
    plan = P.default_plan(DEFINITION, resolution, semantics, created_by="t", created_at="2026-12-11T00:00:00Z",
                          joins=joins).plan
    return [c for c in plan["cells"] if c["route_type"] == "cross_asset"]


def _named(cells, name):
    """Every way a cell uses ``name``: grouped by, filtered on."""
    return [c for c in cells if name in c["group_by"] or any(f["dimension"] == name for f in c["filters"])]


# --- a count per identifier ----------------------------------------------------------------------------------------

def test_jl2_1a_a_metric_views_identifier_dimension_is_never_grouped_compared_ranked_or_filtered():
    sem = metric_view_semantics(TICKETS, TICKETS_YAML, column_types=TICKET_TYPES)
    cells = P.candidate_cells(TICKETS, _mv_asset(TICKETS), sem, {"ticket_number": ["T1", "T2"], "cabin": ["J", "Y"]})
    assert _named(cells, "ticket_number") == []
    assert _named(cells, "cabin")  # a dimension a person reads is planned as before
    assert {tuple(c["group_by"]) for c in cells if c["shape"] == "aggregation" and c["group_by"]} >= {("cabin",),
                                                                                                     ("route",)}


def test_jl2_1b_the_follow_up_never_drills_down_by_an_identifier():
    sem = metric_view_semantics(TICKETS, TICKETS_YAML, column_types=TICKET_TYPES)
    cell = P.follow_up_cell([TICKETS], {TICKETS: sem}, {})
    assert cell is not None and cell["group_by"] == ["cabin", "route"]


def test_jl2_1c_a_ratio_is_never_grouped_by_an_identifier():
    revenue = _view("main.air.mv_leg_revenue", "main.air.legs", ["flight_number"], [("leg_revenue", "SUM(revenue)")], 9)
    seats = _view("main.air.mv_leg_seats", "main.air.legs", ["flight_number"], [("seats_flown", "SUM(seats)")], 5)
    joins = JoinInputs(sources={revenue[0]["ref"]: "main.air.legs", seats[0]["ref"]: "main.air.legs"})
    assert _cross([revenue[0], seats[0]], [revenue[1], seats[1]], joins) == []


def test_jl2_1c_control_a_ratio_by_a_dimension_a_person_reads_is_planned():
    revenue = _view("main.air.mv_leg_revenue", "main.air.legs", ["cabin"], [("leg_revenue", "SUM(revenue)")], 9)
    seats = _view("main.air.mv_leg_seats", "main.air.legs", ["cabin"], [("seats_flown", "SUM(seats)")], 5)
    joins = JoinInputs(sources={revenue[0]["ref"]: "main.air.legs", seats[0]["ref"]: "main.air.legs"})
    cells = _cross([revenue[0], seats[0]], [revenue[1], seats[1]], joins)
    assert [c["cross"]["shared"] for c in cells] == ["cabin"]


# --- a ratio of two counts of the same thing -----------------------------------------------------------------------

def _two_counts(second_expr):
    a = _view("main.air.mv_segments", "main.air.segments", ["cabin"], [("segment_count", "COUNT(*)")], 9)
    b = _view("main.air.mv_legs", "main.air.segments", ["cabin"], [("leg_rows", second_expr)], 5)
    joins = JoinInputs(sources={a[0]["ref"]: "main.air.segments", b[0]["ref"]: "main.air.segments"})
    return [a[0], b[0]], [a[1], b[1]], joins


def test_jl2_1d_two_row_counts_of_one_source_make_no_ratio():
    assert _cross(*_two_counts("COUNT(1)")) == []


def test_jl2_1d_control_a_row_count_and_an_amount_of_one_source_stay_a_ratio():
    cells = _cross(*_two_counts("SUM(fare_amount)"))
    assert len(cells) == 1 and cells[0]["cross"]["kind"] == "ratio"


def test_jl2_1d_control_row_counts_of_two_related_sources_stay_a_ratio():
    """Bookings per flight: two counts of different things (two source tables a declared key relates)."""
    a = _view("main.air.mv_bookings", "main.air.bookings", ["cabin"], [("booking_count", "COUNT(*)")], 9)
    b = _view("main.air.mv_flights", "main.air.flights", ["cabin"], [("flight_count", "COUNT(*)")], 5)
    edge = JoinEdge(left_table="main.air.bookings", right_table="main.air.flights", left_columns=["flight_key"],
                    right_columns=["flight_key"], source=SemanticSource(kind="genie_snippet", id="space-air/agent-1"))
    joins = JoinInputs(sources={a[0]["ref"]: "main.air.bookings", b[0]["ref"]: "main.air.flights"}, edges=(edge,))
    assert len(_cross([a[0], b[0]], [a[1], b[1]], joins)) == 1


# --- G9: a count of everything, no filter, no breakdown --------------------------------------------------------------

BOOKINGS = "main.air.t_bookings"


def _owned_table(measures):
    """A table whose measures an owner defines (a Genie space snippet), with their expressions (DB5's exprs)."""
    src = SemanticSource(kind="genie_snippet", id="space-air/agent-1")
    return AssetSemantics(BOOKINGS, tuple(Field(n, "BIGINT") for n, _ in measures),
                          (Field("cabin", "STRING"), Field("channel", "STRING")), (), kind="table",
                          sources=tuple((n, src) for n, _ in measures), exprs=tuple(measures))


def _table_asset():
    return {"ref": BOOKINGS, "kind": "table", "status": "ok", "certification": {"status": "none"}, "use_30d": 3}


def test_jl2_1e_an_owner_defined_bare_count_on_a_table_counts_every_row():
    sem = _owned_table([("total_bookings", "COUNT(*)"), ("passengers", "COUNT(DISTINCT passenger_id)")])
    assert question_rules.counts_every_row(sem, "total_bookings")
    assert not question_rules.counts_every_row(sem, "passengers")  # DISTINCT is a business quantity


def test_jl2_1e_an_owner_defined_bare_count_is_never_planned_with_no_filter_and_no_breakdown():
    sem = _owned_table([("total_bookings", "COUNT(*)"), ("revenue", "SUM(fare_amount)")])
    cells = P.candidate_cells(BOOKINGS, _table_asset(), sem, {})
    ungrouped = [c for c in cells if c["measure"] == "total_bookings" and not c["group_by"] and not c["filters"]
                 and c["time_grain"] is None]
    assert ungrouped == []
    assert [c for c in cells if c["measure"] == "total_bookings" and c["group_by"]]  # its breakdowns stay


def test_jl2_1e_control_a_defined_non_count_total_is_not_degenerate():
    sem = _owned_table([("revenue", "SUM(fare_amount)")])
    cells = P.candidate_cells(BOOKINGS, _table_asset(), sem, {})
    assert [c for c in cells if c["measure"] == "revenue" and not c["group_by"] and not c["filters"]]


def test_jl2_1e_the_follow_up_never_asks_an_owner_defined_bare_count_as_its_first_turn():
    sem = _owned_table([("total_bookings", "COUNT(*)")])
    assert P.qualifying_measure(sem) is None


# --- a raw row count of a table --------------------------------------------------------------------------------------

def test_jl2_1f_a_tables_raw_row_count_is_never_planned():
    """Already closed: GQ-5's count_of_everything (no ungrouped COUNT(*)), G4 (a table with an amount drops its row
    count) and WC fix 3 (a count-only table plans grouped counts alone). Pinned over the default plan."""
    count_only = as_asset_semantics(table_semantics("main.air.t_airports", [
        {"name": "country", "type": "STRING"}, {"name": "airport_type", "type": "STRING"},
        {"name": "opened_on", "type": "DATE"}]))
    with_amount = as_asset_semantics(table_semantics("main.air.t_fares", [
        {"name": "cabin", "type": "STRING"}, {"name": "fare_amount", "type": "DECIMAL(18,2)"}]))
    assets = [{"ref": s.asset_ref, "kind": "table", "status": "ok", "certification": {"status": "none"},
               "use_30d": 1} for s in (count_only, with_amount)]
    resolution = {"scope_version": 1, "error": None, "assets": assets}
    plan = P.default_plan(DEFINITION, resolution, [count_only, with_amount], created_by="t",
                          created_at="2026-12-11T00:00:00Z", total=60,
                          values={"main.air.t_airports": {"country": ["FR", "US"]}}).plan
    raw = [c for c in plan["cells"] if c["measure"] == COUNT_ALL and not c["group_by"]]
    assert raw == []
    assert not [c for c in plan["cells"] if c["asset_ref"] == "main.air.t_fares" and c["measure"] == COUNT_ALL]
