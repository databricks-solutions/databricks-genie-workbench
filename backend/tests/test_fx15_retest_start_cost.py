"""A retest start reads only what a start needs. A start checks the required grants fresh (the optional rows'
probes aren't run before it), so its workspace calls and warehouse statements are pinned here. Before the cut, one
group-path start made 19 warehouse statements and 43 workspace calls (the full grant check ran 7 warehouse probes of the
system tables and 10 grant lookups); after it, 18 statements and 12 calls. Synthetic rows; the retest API rig."""

from __future__ import annotations

from backend.tests.test_wi_ux2_19_api import (  # noqa: F401 - fixtures and helpers
    GROUP_CONFIG,
    R1,
    R2,
    _applied,
    _observation,
    day,
    fix,
    fx,
    g1e,
    guard_run,
    target_run,
    ux,
)

START_STATEMENTS_MAX = 18  # measured after the cut (19 before it)
START_WORKSPACE_CALLS_MAX = 13  # measured after the cut (43 before it); FX-17 slice 1 adds the run-free preview read (a required row)


def _group_retest(fx):  # noqa: F811
    """A target run that asked as a group (its asking groups recorded), a guard run, and one applied fix."""
    group = {"group_name": "fictional-group", "group_id": "fictional-group-id", "source": "chosen"}
    target_run(fx.warehouse, R1, finished=day(1), repeats=3, config={**GROUP_CONFIG, "asking_groups": [group]})
    for qid in ("q1", "q2"):
        for repeat in (1, 2, 3):
            _observation(fx.warehouse, qid, repeat, identity=group["group_id"], run_as=group["group_name"])
    guard_run(fx.warehouse, R2, finished=day(2))
    rec = fix(fx.warehouse, R1, question_ids=("q2", "q1"))
    _applied(fx, rec)
    return rec


def test_a_group_retest_start_reads_only_what_it_needs(fx):  # noqa: F811
    rec = _group_retest(fx)
    fx.warehouse.statements.clear()
    ws_before = len(fx.ws.calls)
    response = fx.post(f"/recommendations/{rec}/retest")
    assert response.status_code == 200, response.text
    assert len(fx.warehouse.statements) <= START_STATEMENTS_MAX, fx.warehouse.statements
    assert len(fx.ws.calls) - ws_before <= START_WORKSPACE_CALLS_MAX, fx.ws.calls[ws_before:]


def test_incomplete_group_retest_does_not_submit_a_job(fx):  # noqa: F811
    rec = _group_retest(fx)
    # Evidence available when applied is no longer complete when the user asks to retest.
    fx.warehouse.db.execute("UPDATE observations SET run_as = NULL WHERE question_id = 'q2' AND repeat = 3")
    assert fx.post(f"/recommendations/{rec}/retest").status_code == 403
    assert not fx.ws.run_now_calls


def test_a_start_does_not_probe_the_optional_system_tables(fx):  # noqa: F811
    rec = _group_retest(fx)
    ws_before = len(fx.ws.calls)
    assert fx.post(f"/recommendations/{rec}/retest").status_code == 200
    started = fx.ws.calls[ws_before:]
    assert not [c for c in started if "system." in c], started  # the optional probes' warehouse checks
    assert "jobs.run_now" in started  # the job still starts
