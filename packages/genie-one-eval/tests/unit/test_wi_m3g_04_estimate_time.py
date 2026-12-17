"""AC-WI-M3G-04.4's estimate, package/scope.yaml 1.11: a hand-off cell's calls, and "about T min".

A hand-off cell's question is the agent's own, else one ``handoff_question`` call (1.6b), at most one per cell
whatever its target or seeds; its routing item is never round-tripped or judged for quality (benchmark 1.18 §4).
``estimated_minutes`` scales the seconds per planned question of finished generate runs, and per ask of finished
runs, to this plan; each is null with no history. Never stored; reading history writes nothing.
"""

from __future__ import annotations

import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace as NS

import pytest
from genie_one_eval.contracts import scope as sc
from genie_one_eval.generate import plan as pl

from . import test_wi_m3g_02_shapes as shapes

T0 = datetime(2026, 11, 15, 9, 0, tzinfo=timezone.utc)
DEFINITION = {"personas": [], "cost_cap": {"asks": None, "model_calls": None}}


MV, TAB, AG = "main.demo.mv_revenue", "main.demo.orders", "agent-finance-01"


def _cell(route_type, target, *, seeds=0, strength="trusted"):
    """A cell as a saved plan holds it. ``strength`` is the saved word, which the estimate never reads (review A P2-2):
    the forecast is recomputed from the asset's certification and the live semantics, given by ``_inputs``."""
    ref = {"metric_view": MV, "agent_handoff": AG}.get(route_type, TAB)
    return {"route_type": route_type, "target_count": target, "forecast_strength": strength, "asset_ref": ref,
            "measure": "net", "seeds": [{"question": f"q{i}?", "provenance": "history", "source_ref": None}
                                        for i in range(seeds)]}


def _inputs(*, mv="certified", tab="none", owner=False) -> dict:
    """The resolution and semantics a plan over these assets reads: a metric view of certification ``mv``, a table of
    ``tab`` whose measure ``net`` has an owner's Genie snippet definition when ``owner``, and one Genie Agent."""
    assets = [{"ref": MV, "kind": "metric_view", "status": "ok", "certification": {"status": mv}},
              {"ref": TAB, "kind": "table", "status": "ok", "certification": {"status": tab}},
              {"ref": AG, "kind": "genie_agent", "status": "ok", "certification": {"status": "none"}}]
    sources = (("net", NS(kind="genie_snippet")),) if owner else ()
    semantics = [NS(asset_ref=MV, kind="metric_view", measures=(NS(name="net"),), dimensions=(), time_dimensions=(),
                    sources=()),
                 NS(asset_ref=TAB, kind="table", measures=(NS(name="net"),), dimensions=(), time_dimensions=(),
                    sources=sources)]
    return {"resolution": {"scope_id": "finance-revenue", "scope_version": 3, "error": None, "assets": assets},
            "semantics": semantics}


INPUTS = _inputs()


def _estimate(plan, definition, **kw):
    return pl.estimate(plan, definition, **{**INPUTS, **kw})


def _plan(*cells, rubric=()):
    return {"scope_id": "finance-revenue", "scope_version": 3, "plan_version": 2, "source": "default",
            "cells": list(cells), "rubric_items": list(rubric)}


HANDOFF = _cell("agent_handoff", 3, strength="routing")


def test_wi_m3g_04_a_handoff_cell_counts_its_one_fallback_call_and_no_round_trip_or_quality():
    est = _estimate(_plan(HANDOFF), DEFINITION, repeats=2)
    assert est["model_calls"] == {"planning": 0, "phrasing": 1, "corroboration": 0, "round_trip": 0, "quality": 0,
                                  "repair": 0, "rubric": 0}  # a hand-off question is never repaired (scope 1.13)
    assert (est["questions"], est["asks"]) == (3, 6)  # its questions are still planned and asked


def test_wi_m3g_04_a_seeded_handoff_cell_still_counts_its_fallback_call():
    seeded = _cell("agent_handoff", 2, seeds=2, strength="routing")
    assert _estimate(_plan(seeded), DEFINITION, repeats=1)["model_calls"]["phrasing"] == 1


def test_wi_m3g_04_a_handoff_cell_with_no_target_counts_nothing():
    est = _estimate(_plan(_cell("agent_handoff", 0, strength="routing")), DEFINITION, repeats=1)
    assert sum(est["model_calls"].values()) == 0


def test_wi_m3g_04_other_cells_count_as_before_beside_a_handoff_cell():
    table = _cell("table_sql", 4, seeds=1, strength="corroborated")
    est = _estimate(_plan(table, HANDOFF), DEFINITION, repeats=1)
    assert est["model_calls"] == {"planning": 0, "phrasing": 3 + 1, "corroboration": 8, "round_trip": 4,
                                  "quality": 4, "repair": 2 * 4 + 4, "rubric": 0}


@pytest.mark.parametrize("cert, corroboration", [("unknown", 8), ("deprecated", 8), ("none", 0), ("certified", 0)])
def test_wi_m3g_04_a_metric_view_cell_counts_corroboration_only_when_its_forecast_reads_as_inferred(cert, corroboration):
    # benchmark 1.20: the forecast is the route's level over the view's certification; an uncertified or deprecated
    # view's key is corroborated (inferred), a defined one builds by measure_sql with no writers
    est = _estimate(_plan(_cell("metric_view", 4)), DEFINITION, repeats=1, **_inputs(mv=cert))
    assert est["model_calls"]["corroboration"] == corroboration


@pytest.mark.parametrize("owner, corroboration", [(False, 8), (True, 0)])
def test_wi_m3g_04_a_table_cell_counts_corroboration_only_when_forecast_inferred(owner, corroboration):
    # scope 1.17: a table cell whose measure has an owner's definition forecasts defined, built by the table builder
    # (benchmark 1.22) with no model call; one without is inferred and corroborated
    est = _estimate(_plan(_cell("table_sql", 4)), DEFINITION, repeats=1, **_inputs(owner=owner))
    assert est["model_calls"]["corroboration"] == corroboration


def _generate_row(minutes, planned, *, status="succeeded", finished=True, at=0):
    started = T0 + timedelta(hours=at)
    return {"status": status, "started_at": started,
            "finished_at": started + timedelta(minutes=minutes) if finished else None,
            "summary_json": json.dumps({"planned": planned})}


def _run_row(minutes, genie_calls, *, status="succeeded", at=0, startup=0):
    """A run of ``minutes`` whose first ask came ``startup`` minutes after it started; the asking window runs to its end."""
    started = T0 + timedelta(hours=at)
    finished = started + timedelta(minutes=minutes)
    window = {"started_at": (started + timedelta(minutes=startup)).isoformat(), "ended_at": finished.isoformat()}
    return {"status": status, "started_at": started, "finished_at": finished,
            "cost_json": json.dumps({"schema_version": 1, "genie_calls": genie_calls, "asking_window": window})}


def test_wi_m3g_04_the_generate_pace_is_the_finished_runs_seconds_per_planned_question():
    rows = [_generate_row(10, 20), _generate_row(20, 20, at=1)]
    assert pl.generate_pace(rows) == pytest.approx(30 * 60 / 40)


def test_wi_m3g_04_the_run_pace_is_the_finished_runs_seconds_per_ask_after_its_start_up():
    rows = [_run_row(30, 60), _run_row(10, 60, at=1)]
    pace = pl.run_pace(rows)
    assert pace.startup == pytest.approx(0)
    assert pace.per_ask == pytest.approx(20)  # the medians of 30 s and 10 s an ask


def test_wi_m3g_04_a_partial_generate_run_ran_every_phase_so_its_pace_counts():
    rows = [_generate_row(10, 20, status="partial"), _generate_row(20, 20, at=1)]
    assert pl.generate_pace(rows) == pytest.approx(30 * 60 / 40)


@pytest.mark.parametrize("row", [
    _generate_row(10, 20, status="failed"), _generate_row(10, 20, status="cancelled"),
    _generate_row(10, 20, status="running", finished=False), _generate_row(10, 0), _generate_row(0, 20),
    {**_generate_row(10, 20), "summary_json": None}, {**_generate_row(10, 20), "summary_json": "not json"},
    {**_generate_row(10, 20), "summary_json": json.dumps({"planned": "20"})},
    {**_generate_row(10, 20), "summary_json": json.dumps({"planned": True})},
])
def test_wi_m3g_04_a_generate_run_that_didnt_finish_or_cant_be_read_is_never_history(row):
    assert pl.generate_pace([row]) is None
    assert pl.generate_pace([row, _generate_row(10, 20)]) == pytest.approx(30)


@pytest.mark.parametrize("row", [
    _run_row(10, 20, status="cancelled"), _run_row(10, 20, status="partial"), _run_row(10, 0),
    {**_run_row(10, 20), "cost_json": None},
    {**_run_row(10, 20), "cost_json": json.dumps({"schema_version": 1})},
])
def test_wi_m3g_04_a_run_that_didnt_finish_or_cant_be_read_is_never_history(row):
    assert pl.run_pace([row]) is None


def test_wi_m3g_04_a_run_whose_finish_a_repair_moved_never_sets_the_pace():
    # scope 1.15, the 135-minute check: run 3 asked for 18 min and its repaired grade moved finished_at 17 h on
    rows = [_run_row(100, 100, at=i) for i in range(3)] + [_run_row(1042, 100, at=3)]
    assert pl.run_pace(rows).per_ask == pytest.approx(60)  # the median run's; total over total would be 201.3
    generate = [_generate_row(20, 20, at=i) for i in range(3)] + [_generate_row(1000, 20, at=3)]
    assert pl.generate_pace(generate) == pytest.approx(60)


def test_wi_m3g_04_the_pace_is_each_runs_own_not_weighted_by_its_size():
    # each run's own per-ask time: 6 minutes of start-up, then 10, 100 and 60 minutes of asks
    rows = [_run_row(16, 10, startup=6), _run_row(106, 100, at=1, startup=6), _run_row(66, 60, at=2, startup=6)]
    pace = pl.run_pace(rows)
    assert pace.per_ask == pytest.approx(60)  # 60 seconds an ask in each run
    assert pace.startup == pytest.approx(6 * 60)  # the start-up, once per run, the median of the three


def test_wi_m3g_04_the_pace_reads_only_the_newest_finished_runs():
    old = [_generate_row(600, 1, at=-100 - i) for i in range(pl.PACE_RUNS)]
    new = [_generate_row(1, 1, at=i) for i in range(pl.PACE_RUNS)]
    assert pl.generate_pace(old + new) == pytest.approx(60)


def test_wi_m3g_04_estimated_minutes_scale_each_pace_to_this_plan():
    plan = _plan(_cell("table_sql", 10, strength="corroborated"))
    est = _estimate(plan, DEFINITION, repeats=2, pace=(30.0, pl.RunPace(startup=0.0, per_ask=20.0)))
    assert est["estimated_minutes"] == {"generate": 5, "run": 7}  # 10 x 30 s; 10 questions x 2 repeats x 20 s, rounded up
    assert shapes.problems(est, shapes.SCOPE["cost_estimate"]) == []
    assert sc.CostEstimate.model_validate(est).estimated_minutes.run == 7


def test_wi_m3g_04_estimated_minutes_are_null_with_no_history():
    est = _estimate(_plan(_cell("table_sql", 10)), DEFINITION, repeats=2, pace=(None, None))
    assert est["estimated_minutes"] == {"generate": None, "run": None}
    assert sc.CostEstimate.model_validate(est).estimated_minutes.generate is None


def test_wi_m3g_04_an_estimate_given_no_pace_has_no_minutes_as_before():
    est = _estimate(_plan(_cell("table_sql", 10)), DEFINITION, repeats=2)
    assert "estimated_minutes" not in est
    assert "estimated_minutes" not in sc.CostEstimate.model_validate(est).model_dump(mode="json")


def test_wi_m3g_04_a_plan_of_no_questions_takes_no_minutes():
    est = _estimate(_plan(_cell("table_sql", 0)), DEFINITION, repeats=2, pace=(30.0, 20.0))
    assert est["estimated_minutes"] == {"generate": 0, "run": 0}


@pytest.mark.parametrize("minutes", [{"generate": -1, "run": None}, {"generate": 1.5, "run": None},
                                     {"generate": 1}, {"generate": 1, "run": 1, "total": 2}])
def test_wi_m3g_04_estimated_minutes_off_the_shape_fail_closed(minutes):
    est = _estimate(_plan(_cell("table_sql", 10)), DEFINITION, repeats=2)
    with pytest.raises(ValueError):
        sc.CostEstimate.model_validate({**est, "estimated_minutes": minutes})
