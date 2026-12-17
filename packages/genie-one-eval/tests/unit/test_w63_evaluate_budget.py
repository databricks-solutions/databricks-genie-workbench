"""W63 (dev run 17, 55a99984): a grade whose one evaluate call never returns must still finish and record its cause, not hold the
task to its 2-hour timeout. The real _grade runs; only evaluate_run blocks (until the test releases it), under a small budget."""

from __future__ import annotations

import threading

from genie_one_eval.contracts import mlflow_conventions
from genie_one_eval.scorers import run as run_mod

from . import test_lane_b28p_group_ask as g
from .test_p0_grade_trace_sync import _grade_two_repeats
from .test_wi_m2_23_trace_builder import local_mlflow  # noqa: F401 - MLflow's local store


def test_w63_a_hung_evaluate_is_abandoned_within_its_budget_and_recorded_and_the_grade_finishes(local_mlflow, monkeypatch):  # noqa: F811
    release = threading.Event()
    calls: list[int] = []

    def hung_evaluate(**kwargs):  # what dev run 17 did: no return, for as long as the scorers are stuck
        calls.append(1)
        release.wait(timeout=60)
        raise AssertionError("released after the grade had returned")

    monkeypatch.setattr(run_mod, "evaluate_run", hung_evaluate)
    monkeypatch.setattr(mlflow_conventions, "EVALUATE_BUDGET_S", 0.5)
    try:
        s, errors = _grade_two_repeats(local_mlflow, monkeypatch)
    finally:
        release.set()
    assert calls == [1]  # evaluate was entered once, and the grade went on past it
    assert "grade.evaluate: TimeoutError" in errors, errors
    observations = sorted(s.store.observations(g.RUN), key=lambda o: o.repeat)
    assert [o.trace_status for o in observations] == ["ok", "ok"]  # the traces were synced before evaluate, as before
