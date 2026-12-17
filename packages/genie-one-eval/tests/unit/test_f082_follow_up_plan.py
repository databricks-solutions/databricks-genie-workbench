"""F-082 follow-up (scope 1.48): a follow_up's turn 1 was the top asset's first measure, ungrouped, which
for a measure counting every row is a count of everything that quality always sets aside. The planner now chooses the
follow_up's measure and its two drill-down dimensions by GQ-5's shared rules (question_rules: count_of_everything,
single_valued), and the route drills down in the order the cell names. Synthetic data only."""

from genie_one_eval.contracts.scope import PlanCell
from genie_one_eval.generate import follow_up
from genie_one_eval.generate import plan as P

from .test_gq5_plan_rules import MV, sem


def test_f082_the_follow_up_measure_is_never_a_count_of_everything():
    cell = P.follow_up_cell([MV], {MV: sem()}, {})
    assert cell is not None and cell["route_type"] == "follow_up" and cell["shape"] == "aggregation"
    assert cell["measure"] == "open_defects"  # total_defects counts every row; open_defects counts some


def test_f082_the_follow_up_drills_down_by_two_dimensions_that_vary():
    cell = P.follow_up_cell([MV], {MV: sem()}, {MV: {"status": ["Open"], "severity": ["High", "Low"]}})
    assert cell["group_by"] == ["severity", "phase"]  # status holds one value; phase has none read, so no evidence


def test_f082_no_follow_up_cell_when_no_asset_has_a_measure_and_two_varied_dimensions():
    assert P.follow_up_cell([MV], {MV: sem()}, {MV: {"severity": ["High"], "phase": ["Design"]}}) is None


def test_f082_the_route_drills_down_in_the_order_the_cell_names():
    planned = P.follow_up_cell([MV], {MV: sem()}, {MV: {"status": ["Open"]}})
    cell = PlanCell.model_validate({**planned, "cell_id": "c-0123456789abcdef",
                                    "target_count": 1, "forecast_strength": "certified", "forecast_reason": None,
                                    "weight": {"use": 0.0, "centrality": 0.0, "centrality_source": "pagerank"},
                                    "seeds": []})
    turns = follow_up.turn_cells(cell, sem())
    assert [t.group_by for t in turns] == [[], ["severity"], ["severity", "phase"]]
    assert {t.measure for t in turns} == {"open_defects"}
