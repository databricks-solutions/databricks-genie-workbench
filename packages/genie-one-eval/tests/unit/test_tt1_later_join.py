"""TT-1 (observation 1.32, option a): a run's grade also completes the still-pending joins of the
same asking group's earlier runs. W72 (dev run 18): every observation stayed gateway pending, because grade joined 7 to
10 minutes after the asks, before the system tables ingested them, and only a re-run of that run's grade filled a
pending join, which nothing started. Only the earlier run's observations change: its
scores keep what its own grade decided. Bounded: earlier runs that started within EARLIER_JOIN_DAYS before this run,
the newest EARLIER_JOIN_RUNS of them. Synthetic data only (the slice 004 wiring rig)."""

from datetime import timedelta

from genie_one_eval import pipeline
from genie_one_eval.pipeline import run_phase
from genie_one_eval.tracing.gateway_join import FakeSystemTables

from .test_s004_wiring import _audit_row, _obs, _prepared, _stored, _usage_row
from .test_wi_m1_08_job_phases import RUN_1, RUN_2, _workspace
from .test_wi_m2_03_datasets_and_experiment import fake_mlflow  # noqa: F401 (fixture)


def _scores(w, run_id):
    return sorted((r["question_id"], str(r["repeat"]), r["check_id"], r["outcome"], r.get("reason"))
                  for r in w.engine.table("scores").rows if r["run_id"] == run_id)


def _earlier_run_left_pending(w):
    config, s = _prepared(w, run_id=RUN_1)
    obs = _obs(run_id=RUN_1, agent=False)
    s.store.upsert_observation(obs, created_at=obs.asked_at)
    s.system_tables = FakeSystemTables()  # nothing ingested yet
    run_phase("grade", RUN_1, config, s)
    assert _stored(w, run_id=RUN_1).gateway.join_status == "pending"
    return obs


def _later_run_graded(w, earlier, *, now_ingested=True):
    config, s = _prepared(w, run_id=RUN_2)
    later = _obs(run_id=RUN_2, agent=False)
    s.store.upsert_observation(later, created_at=later.asked_at)
    tables = FakeSystemTables()
    if now_ingested:  # the system tables now hold the earlier asks' rows (and this run's)
        tables.usage, tables.audit = [_usage_row(earlier), _usage_row(later)], [_audit_row(earlier), _audit_row(later)]
    s.system_tables = tables
    run_phase("grade", RUN_2, config, s)
    return tables


def test_tt1_the_next_runs_grade_completes_an_earlier_runs_pending_join(fake_mlflow):  # noqa: F811
    w = _workspace()
    earlier = _earlier_run_left_pending(w)
    scores_before = _scores(w, RUN_1)

    _later_run_graded(w, earlier)

    done = _stored(w, run_id=RUN_1)
    assert done.gateway.join_status == "joined" and done.genie_one_tool_calls is not None
    # Only what the join owns changes on the earlier observation
    owned = {"gateway", "genie_one_tool_calls", "path_reasons", "trace"}
    assert done.model_dump(exclude=owned | {"path", "missing"}) == earlier.model_dump(exclude=owned | {"path", "missing"})
    assert _scores(w, RUN_1) == scores_before  # the earlier run's scores keep what its own grade decided


def test_tt1_a_joined_earlier_observation_is_not_read_again(fake_mlflow, monkeypatch):  # noqa: F811
    w = _workspace()
    earlier = _earlier_run_left_pending(w)
    _later_run_graded(w, earlier)  # joins it
    filled = []
    real = pipeline._fill_joins
    monkeypatch.setattr(pipeline, "_fill_joins", lambda obs, s, trace_reader=None: filled.append([o.run_id for o in obs]) or real(obs, s, trace_reader))

    config, s = _prepared(w, run_id="1a2b3c4d-5e6f-4a7b-8c9d-0e1f2a3b4c5d")
    s.system_tables = FakeSystemTables()
    run_phase("grade", "1a2b3c4d-5e6f-4a7b-8c9d-0e1f2a3b4c5d", config, s)
    assert all(RUN_1 not in runs for runs in filled)  # nothing pending is left on RUN_1, so it isn't read


def test_tt1_an_earlier_run_past_the_lookback_is_left_as_it_is(fake_mlflow):  # noqa: F811
    w = _workspace()
    earlier = _earlier_run_left_pending(w)
    for row in w.engine.table("runs").rows:
        if row["run_id"] == RUN_1:
            older = pipeline._aware(row["started_at"]) - timedelta(days=pipeline.EARLIER_JOIN_DAYS + 1)
            row["started_at"] = older if not isinstance(row["started_at"], str) else older.isoformat()

    _later_run_graded(w, earlier)

    assert _stored(w, run_id=RUN_1).gateway.join_status == "pending"


def test_tt1_the_bounds_are_stated():
    assert pipeline.EARLIER_JOIN_DAYS == 7 and pipeline.EARLIER_JOIN_RUNS == 5
