"""WI-M3G-05, restated by L5 (the human's persona model; scope 1.52, benchmark 1.68):
the planner's persona cell is retired. A persona is no route: each benchmark question is asked once as base and once per
registered persona, as that persona's asking group, and the persona's expectation is derived from its group's
access to the question's expected assets (scorers/persona.py, the run's access read at start). The route builder that
asked a persona cell (generate.route.route_persona, access_expect) is gone, and a stored persona cell from before reads
stale and is never routed.

Offline: pure functions only. Synthetic data only.
"""

import pytest

from genie_one_eval.generate import kinds
from genie_one_eval.generate import plan as pl
from genie_one_eval.generate import route as rt


def test_wi_m3g_05_4_the_persona_route_type_is_not_a_planned_route():
    assert "persona" not in pl.ROUTE_TYPES
    assert "persona" not in kinds.BUILT_KINDS


def test_wi_m3g_05_4_the_persona_route_builder_is_retired():
    # the access result no longer picks a persona's expectation at generate; grading derives it at run time
    assert not hasattr(rt, "route_persona")
    assert not hasattr(rt, "access_expect")
    assert not hasattr(rt, "PersonaRoute")


def test_wi_m3g_05_4_the_planner_version_moves_past_the_persona_cell():
    # a plan saved under 6 may hold a persona cell (W81/W82's planner 5 and 6 did); planner 7 reads it as changed
    assert pl.PLANNER_VERSION >= 7  # 9 since JL3 (a scalar aggregate's period); the point here is past 6
    assert pl.planner_changed({"planner_version": 6}) is True
    assert pl.planner_changed({"planner_version": pl.PLANNER_VERSION}) is False


def test_wi_m3g_05_4_a_non_persona_cell_still_routes_as_before():
    # the retired cell is the only persona route; the other kinds keep their route builders
    assert "table_sql" in kinds.BUILT_KINDS and "metric_view" in kinds.BUILT_KINDS
    with pytest.raises(AttributeError):
        rt.route_persona  # noqa: B018 - the retired builder is absent
