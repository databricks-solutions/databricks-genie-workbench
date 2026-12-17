"""(the pre-walk review's 2.12): the run's verdicts read sets up the app's MLflow use first, as the single
verdict read does, so a run whose traces live in Unity Catalog is read through the app's warehouse. Fakes only."""

from __future__ import annotations

from backend.services import genie_one_eval_live_ask as live
from backend.services.genie_one_eval_settings import EvalSettings


def test_m24d_the_run_verdicts_read_sets_up_the_apps_mlflow_before_reading(monkeypatch):
    calls: list[str] = []
    monkeypatch.setattr(live, "_app_mlflow", lambda settings=None: calls.append("mlflow"))
    monkeypatch.setattr(live, "principal_id", lambda token: "42")
    monkeypatch.setattr(live, "read_run_verdicts", lambda run_id, **kw: calls.append("read") or {"verdicts": []})
    for name in ("_run_config_reader", "_visible_run_answers", "_run_viewer"):
        monkeypatch.setattr(live, name, lambda *a, **k: (lambda *x, **y: None))
    live.read_run_verdicts_for_caller(EvalSettings.__new__(EvalSettings), "token", "run-1")
    assert calls == ["mlflow", "read"]
