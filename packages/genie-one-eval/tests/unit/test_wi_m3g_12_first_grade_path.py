"""WI-M3G-12 (lane G2's open item): grade builds each observation's path before any check reads
it, so a generated item's route_match reads the path on the run's first grade. It is never not_evaluable
path_unread only because the stored path was built after the scores.

Synthetic data and the recorded fixtures only: the run is prepare, ask and grade on the fake workspace, with one
question's stored expectations given a golden route over the table its recorded answer cites."""

import json

from genie_one_eval.pipeline import run_phase

from .test_wi_m1_08_job_phases import RUN_1, _config, _start, _workspace

T100 = "demo_catalog.demo_commercial_gold.t100_segment"
ROUTE = {
    "schema_version": 1, "kind": "table_sql", "asset_refs": [{"kind": "table", "ref": T100}],
    "sql": f"SELECT origin FROM {T100}", "measure": None, "group_by": [], "filters": [], "time_grain": None,
    "as_of": None, "timezone": "America/New_York", "run_as": "app_sp", "curated": None, "corroboration": None,
    "agent": None, "accepted_sources": [{"kind": "table", "ref": T100}],
}
OTHER_ROUTE = {**ROUTE, "asset_refs": [{"kind": "table", "ref": "main.finance.orders"}],
               "sql": "SELECT 1 FROM main.finance.orders", "accepted_sources": [{"kind": "table", "ref": "main.finance.orders"}]}


def _asked(route):
    w = _workspace()
    config = _config()
    s = _start(w, config=config)
    for phase in ("prepare", "ask"):
        run_phase(phase, RUN_1, config, s)
    for row in w.engine.table("questions").rows:
        if row["run_id"] == RUN_1 and row["question_id"] == "q13":
            expectations = json.loads(row["expectations_json"] or "{}")
            expectations["golden_route"] = route
            row["expectations_json"] = json.dumps(expectations)
    return w, config, s


def _route_rows(w):
    return sorted((int(r["repeat"]), r["outcome"], r["reason"]) for r in w.engine.table("scores").rows
                  if r["run_id"] == RUN_1 and r["question_id"] == "q13" and r["check_id"] == "route_match")


def test_wi_m3g_12_route_match_reads_the_path_on_the_runs_first_grade():
    w, config, s = _asked(ROUTE)
    assert all(o.path is None for o in s.store.observations(RUN_1))  # ask stores no path: grade builds it
    run_phase("grade", RUN_1, config, s)
    rows = _route_rows(w)
    assert rows and all(outcome == "pass" for _, outcome, _ in rows), rows


def test_wi_m3g_12_a_first_grade_off_the_route_fails_off_route_never_path_unread():
    w, config, s = _asked(OTHER_ROUTE)
    run_phase("grade", RUN_1, config, s)
    per_repeat = [r for r in _route_rows(w) if r[0] > 0]
    assert per_repeat and all((outcome, reason) == ("fail", "off_route") for _, outcome, reason in per_repeat), per_repeat


def test_wi_m3g_12_a_regrade_reads_the_same_route_rows_as_the_first_grade():
    w, config, s = _asked(ROUTE)
    run_phase("grade", RUN_1, config, s)
    first = _route_rows(w)
    run_phase("grade", RUN_1, config, s)
    assert _route_rows(w) == first
