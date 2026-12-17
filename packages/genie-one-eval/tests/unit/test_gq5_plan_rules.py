"""GQ-5 (scope 1.46, benchmark 1.60): dev generate 9 on the mande scope qualified 3 of 41.
The planner planned cells qualify always sets aside: a count of everything and a group or filter by a single-valued
dimension; and the generate ran from a plan an older planner built. Each rule lives once, in generate/question_rules.py, read by the planner and by qualify. Synthetic data only."""

from __future__ import annotations

import pytest

from genie_one_eval.generate import plan as P
from genie_one_eval.generate import question_rules as Q
from genie_one_eval.generate.semantics import metric_view_semantics

MV = "main.demo.mv_defects"
YAML = """
version: 1.1
source: main.demo.defects
dimensions:
  - name: status
    expr: status
  - name: severity
    expr: severity
  - name: phase
    expr: phase
measures:
  - name: total_defects
    expr: COUNT(*)
  - name: open_defects
    expr: COUNT(*) FILTER (WHERE status = 'open')
  - name: labour_hours
    expr: SUM(labour_hours)
"""
TYPES = {"status": "STRING", "severity": "STRING", "phase": "STRING", "total_defects": "BIGINT",
         "open_defects": "BIGINT", "labour_hours": "DOUBLE"}
ASSET = {"kind": "metric_view", "ref": MV, "status": "ok", "certification": {"status": "certified"}}


def sem():
    return metric_view_semantics(MV, YAML, column_types=TYPES)


@pytest.mark.parametrize("expr, every_row", [
    ("COUNT(*)", True), ("count(1)", True), ("COUNT( `tail_number` )", True), ("COUNT(defect_id)", True),
    ("COUNT(DISTINCT tail_number)", False), ("COUNT(*) FILTER (WHERE status = 'open')", False),
    ("COUNT(CASE WHEN safety THEN 1 END)", False), ("SUM(amount)", False), ("COUNT(*) / COUNT(DISTINCT x)", False),
    (None, False), ("", False),
])
def test_gq5_d2_a_bare_count_counts_every_row_and_a_filtered_or_distinct_one_doesnt(expr, every_row):
    assert Q.counts_every_row_expr(expr) is every_row


def test_gq5_d2_the_semantics_reader_marks_the_measures_that_count_every_row():
    assert sem().counts_all == ("total_defects",)


def test_gq5_d2_a_count_of_everything_is_a_measure_counting_every_row_with_no_group_filter_or_grain():
    s = sem()
    assert Q.count_of_everything(s, "total_defects", group_by=(), filters=(), time_grain=None)
    assert not Q.count_of_everything(s, "total_defects", group_by=("severity",), filters=(), time_grain=None)
    assert not Q.count_of_everything(s, "total_defects", group_by=(), filters=({"dimension": "phase"},), time_grain=None)
    assert not Q.count_of_everything(s, "total_defects", group_by=(), filters=(), time_grain="month")
    assert not Q.count_of_everything(s, "open_defects", group_by=(), filters=(), time_grain=None)  # counts some rows
    assert not Q.count_of_everything(s, "labour_hours", group_by=(), filters=(), time_grain=None)  # a SUM keeps its total


@pytest.mark.parametrize("values, single", [(["Open"], True), (["Open", "Closed"], False), ([None], True),
                                            ([None, "Open"], False), ([], False)])
def test_gq5_d3_a_dimension_is_single_valued_when_exactly_one_value_is_read(values, single):
    assert Q.single_valued(values) is single


def _cells(values=None):
    return P.candidate_cells(MV, ASSET, sem(), values=values)


def test_gq5_d2_the_planner_never_plans_a_count_of_everything_but_keeps_an_ungrouped_sum():
    ungrouped = {c["measure"] for c in _cells() if c["shape"] == "aggregation" and not c["group_by"] and not c["filters"]}
    assert "total_defects" not in ungrouped
    assert "labour_hours" in ungrouped and "open_defects" in ungrouped


def test_gq5_d3_the_planner_never_groups_or_filters_by_a_single_valued_dimension():
    cells = _cells(values={"status": ["Open"], "severity": ["High", "Low"]})
    named = {d for c in cells for d in [*c["group_by"], *(f["dimension"] for f in c["filters"])]}
    assert "status" not in named
    assert "severity" in named and "phase" in named  # phase has no values read: no evidence, planned as before


def test_gq5_d3_a_single_valued_dimension_is_never_grouped_on_and_a_varied_one_is():
    cells = _cells(values={"status": ["Open"]})
    assert not [c for c in cells if c["group_by"] == ["status"]]
    assert [c for c in cells if c["shape"] == "aggregation" and c["group_by"] == ["severity"]]  # No lookup either


TOTAL_COLUMNS = [{"name": "total_defects", "type_text": "BIGINT"}]


def _count_candidate(*, every_row: bool, filters=()):
    import dataclasses

    from . import test_wi_m3g_08_checks_deterministic as d

    r = d.route(measure="total_defects", group_by=[], filters=list(filters), sql="SELECT 1")
    k = d.key(rows=[[42]], columns=TOTAL_COLUMNS)
    return dataclasses.replace(d.candidate(r=r, k=k), counts_every_row=every_row), k, d


def test_gq5_d2_qualify_sets_a_count_of_everything_aside_by_rule_not_by_the_judge():
    c, k, d = _count_candidate(every_row=True)
    got = d.one(c, execute=d.Executor(again=k))["degenerate_key"]
    assert (got.outcome, got.reason) == ("fail", "count_of_everything")
    from genie_one_eval.contracts.benchmark import CHECK_REASONS
    assert "count_of_everything" in CHECK_REASONS


def test_gq5_d2_a_total_of_some_rows_or_a_filtered_count_passes_degenerate_key():
    c, k, d = _count_candidate(every_row=False)
    assert d.one(c, execute=d.Executor(again=k))["degenerate_key"].outcome == "pass"


def test_gq5_d2_the_entry_point_reads_the_fact_off_the_semantics():
    s = sem()
    assert Q.counts_every_row(s, "total_defects") and not Q.counts_every_row(s, "open_defects")
    assert not Q.counts_every_row(None, "total_defects") and not Q.counts_every_row(s, None)


def test_gq5_d1_a_plan_records_the_planner_that_built_it_and_an_older_one_needs_a_recheck():
    assert isinstance(P.PLANNER_VERSION, int) and P.PLANNER_VERSION >= 1
    assert P.planner_changed({"planner_version": P.PLANNER_VERSION}) is False
    assert P.planner_changed({"planner_version": P.PLANNER_VERSION - 1}) is True
    assert P.planner_changed({}) is True  # stored before scope 1.46: an older planner's


# --- GQ-5 D4 (scope 1.47; the human: "Drop the lookup shape") ---------------------------------------------------------


def test_gq5_d4_the_planner_plans_no_lookup_of_a_data_asset():
    """Quality v3's pass needs a business quantity; a "distinct values of X" question never asks one. A metric view's
    candidates are its measure cells only."""
    cells = _cells(values={"severity": ["minor", "major"]})
    assert cells and all(c["shape"] != "lookup" for c in cells)
    assert all(c["measure"] is not None for c in cells)


def test_gq5_d4_a_genie_agents_hand_off_cell_keeps_its_shape():
    agent = P.candidate_cells("0123456789abcdef0123456789abcdef", {"kind": "genie_agent"}, None)
    assert [(c["shape"], c["route_type"]) for c in agent] == [("lookup", P.AGENT_HANDOFF)]
