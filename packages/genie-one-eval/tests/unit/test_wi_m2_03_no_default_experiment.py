"""G-SHR-10, AC-WI-M2-03.7: no task leaves MLflow's default experiment behind (C01B NO-DEFAULT-EXPERIMENTS,
mlflow_conventions 1.14 experiment.active and experiment.no_folder).

With no active experiment, an MLflow 3.11.1 call that needs one asks the default experiment provider, and on
Databricks ``DatabricksNotebookExperimentProvider`` creates an experiment at the task's file path: dev's four
empty ones. Here that lookup is a recorder, so a call that would have created one shows, whichever call it was.
Synthetic data only.
"""

from dataclasses import dataclass

import mlflow
import pytest
from mlflow.tracking import fluent
from mlflow.tracking.default_experiment import registry as default_experiment

from genie_one_eval.contracts.run import PHASES
from genie_one_eval.jobs import generate_entry as rg
from genie_one_eval.jobs.entry import run_task
from genie_one_eval.pipeline import PreflightError, run_phase, services_from_workspace
from genie_one_eval.scorers.prompts import registry
from genie_one_eval.scorers.prompts.registry import FakeRegistry, PromptRegistry
from genie_one_eval.tracing import experiment

from .test_wi_m1_08_job_phases import QS_PATH, RUN_1, _start, _target, _workspace
from .test_wi_m2_03_datasets_and_experiment import FOLDER, _cfg, fake_mlflow  # noqa: F401 (the fixture)
from .test_wi_m3g_10_entry import W, FakePhases, _argv, _row, _store, mlf  # noqa: F401 (the fixture)

real_activate = experiment.activate
PARAMS = {"run_id": RUN_1, "catalog": "main", "schema": "genie_one_eval", "question_set_ref": QS_PATH,
          "repeats": "1", "concurrency": "2", "warehouse_id": "wh-1",
          "llm_endpoint": "g1e-route"}


@pytest.fixture
def lookups(monkeypatch):
    """Each time MLflow asked the default experiment provider: the call that would have created one. The task
    starts with no active experiment and neither variable set (conftest puts back what was there)."""
    asked: list[str] = []
    monkeypatch.setattr(default_experiment, "get_experiment_id", lambda: asked.append("default"))
    monkeypatch.setattr(fluent, "_active_experiment_id", None)
    for key in ("MLFLOW_EXPERIMENT_ID", "MLFLOW_EXPERIMENT_NAME"):
        monkeypatch.delenv(key, raising=False)
    return asked


@dataclass
class ResolvingRegistry(FakeRegistry):
    """FakeRegistry, resolving the active experiment first as MLflow's prompt calls do (load_prompt links each
    prompt it loads to it). ``log`` gets each call, in order with the other MLflow fakes'."""

    log: list | None = None

    def _check(self, method: str, name: str) -> None:
        if self.log is not None:
            self.log.append(f"prompts.{method}")
        fluent._get_experiment_id()
        super()._check(method, name)


def _resolving_registry(monkeypatch, log):
    monkeypatch.setattr(registry, "MlflowRegistry", lambda: ResolvingRegistry(log=log))


# --- without a folder: no MLflow call at all ------------------------------------------------------


def test_wi_m2_03_g_shr_10_no_folder_builds_no_registry_judge_or_drafter_even_with_an_llm_endpoint():
    s = services_from_workspace(_workspace(), _cfg(experiment_folder=None, llm_endpoint="g1e-route"), _target())
    assert (s.prompts, s.judge, s.drafter) == (None, None, None)


def test_wi_m2_03_g_shr_10_a_no_folder_run_with_an_llm_endpoint_makes_no_mlflow_call(lookups, fake_mlflow,
                                                                                      monkeypatch):
    f = fake_mlflow(resolving=True)
    log: list[str] = []
    _resolving_registry(monkeypatch, log)
    w = _workspace()
    _start(w)
    target = _target()
    for phase in PHASES:
        assert run_task(phase, PARAMS, workspace_client=w, target=target) == RUN_1
    (run,) = w.engine.table("runs").rows
    assert run["status"] == "succeeded" and (run["mlflow_experiment_id"], run["mlflow_run_id"]) == (None, None)
    assert (f.calls, log, lookups) == ([], [], [])


# --- with a folder: the run's experiment first ------------------------------------------------------


def test_wi_m2_03_g_shr_10_each_phase_sets_the_runs_experiment_before_any_other_mlflow_call(lookups, fake_mlflow,
                                                                                            monkeypatch):
    f = fake_mlflow(resolving=True)
    _resolving_registry(monkeypatch, f.calls)
    w = _workspace()
    config = _cfg(repeats=1)
    s = _start(w, config=config)
    s.prompts = PromptRegistry(config.catalog, config.schema)  # prepare's prompt sync, as with an llm_endpoint
    for phase in PHASES:
        before = len(f.calls)
        run_phase(phase, RUN_1, config, s)
        calls = [c for c in f.calls[before:] if c not in ("get_experiment_by_name", "create_experiment")]
        assert calls[:1] == ["activate"], (phase, calls)
    (run,) = w.engine.table("runs").rows
    assert run["status"] == "succeeded" and run["mlflow_experiment_id"] in f.experiments.values()
    assert "prompts.add" in f.calls and lookups == []


def test_wi_m2_03_g_shr_10_a_failed_activation_still_never_falls_back_to_the_default(lookups, fake_mlflow,
                                                                                   monkeypatch):
    fake_mlflow(resolving=True)
    w = _workspace()
    config = _cfg(repeats=1)
    s = _start(w, config=config)
    run_phase("prepare", RUN_1, config, s)
    monkeypatch.setattr(experiment, "activate", real_activate)

    def unavailable(experiment_name=None, experiment_id=None):
        raise RuntimeError("503 from https://workspace.example.com/api/2.0/mlflow")

    monkeypatch.setattr(mlflow, "set_experiment", unavailable)
    fluent._active_experiment_id = None  # the next phase's task
    run_phase("ask", RUN_1, config, s)
    with pytest.raises(Exception, match="MLFLOW_EXPERIMENT_ID"):
        fluent._get_experiment_id()  # what the phase's next MLflow call does: it raises; nothing is created
    (run,) = w.engine.table("runs").rows
    assert (run["status"], run["phase"]) == ("running", "ask") and lookups == []


def test_wi_m2_03_g_shr_10_a_later_phase_of_a_folder_run_with_no_experiment_stops_before_any_mlflow_call(
        lookups, fake_mlflow):
    f = fake_mlflow(resolving=True)
    w = _workspace()
    config = _cfg(repeats=1)
    s = _start(w, config=config)
    run_phase("prepare", RUN_1, _cfg(repeats=1, experiment_folder=None), s)  # a snapshot with no experiment
    try:
        run_phase("ask", RUN_1, config, s)  # then asked with a folder: ADR-111 never lets this past prepare
    except PreflightError:
        pass
    (run,) = w.engine.table("runs").rows
    assert (run["status"], run["error"]) == ("failed", "ask: mlflow_unavailable:run UnregisteredSnapshot")
    assert (f.calls, lookups) == ([], [])


# --- the generate task ------------------------------------------------------------------------------


def test_wi_m3g_10_g_shr_10_generate_without_a_folder_fails_resolve_before_any_mlflow_call(lookups, mlf,
                                                                                         monkeypatch):
    log: list[str] = []
    _resolving_registry(monkeypatch, log)
    _, store = _store()
    phases = FakePhases(store)
    assert rg.main(_argv(experiment_folder=""), store=store, phases=phases, workspace_client=W) == 1
    row = _row(store)
    assert (row["status"], row["error"], row["benchmark_version"]) == ("failed", "resolve: no_experiment_folder", None)
    assert (phases.calls, log, mlf.datasets, lookups) == ([], [], {}, [])


def test_wi_m3g_10_g_shr_10_generate_sets_the_scopes_experiment_before_its_prompt_sync(lookups, mlf, monkeypatch):
    log: list[str] = []
    _resolving_registry(monkeypatch, log)

    def activate(experiment_id):
        log.append(f"activate {experiment_id}")
        fluent._active_experiment_id = experiment_id

    monkeypatch.setattr(rg.experiment, "activate", activate)
    _, store = _store()
    assert rg.main(_argv(), store=store, phases=FakePhases(store), workspace_client=W) == 0, _row(store)["error"]
    assert log[0] == "activate exp-1" and any(c.startswith("prompts.") for c in log) and lookups == []

