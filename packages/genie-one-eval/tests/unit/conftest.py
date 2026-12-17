"""No unit test reaches a real Prompt Registry: a ``PromptRegistry`` built without a backend gets the
in-memory ``FakeRegistry``. ``MlflowRegistry``'s own tests import the class and give it stand-ins for MLflow.

Traces export synchronously here, as in the repo root's conftest.py (which doesn't load when this package runs on
its own): with MLflow's async export, each flush_trace_async_logging() waits up to a second on an idle consumer
thread, and the trace builder flushes once per traced ask. Set before any test module starts a tracer."""

import os

import pytest

os.environ.setdefault("MLFLOW_ENABLE_ASYNC_TRACE_LOGGING", "false")
os.environ.setdefault("MLFLOW_DISABLE_TELEMETRY", "true")

# The asks run as their asking groups. Tests bind an in-process submitter (the child run as the group,
# against the test's fake target) into every services object they build; production binds the real one (jobs/entry.py).
from ._group_jobs import install as _install_in_process_submitter  # noqa: E402

_install_in_process_submitter()


@pytest.fixture(autouse=True)
def _no_live_prompt_registry(monkeypatch):
    from genie_one_eval.scorers.prompts import registry

    monkeypatch.setattr(registry, "MlflowRegistry", registry.FakeRegistry)


@pytest.fixture(autouse=True)
def _no_active_experiment_carried_over(monkeypatch):
    """A task sets MLflow's active experiment and MLFLOW_EXPERIMENT_ID (mlflow_conventions 1.14 experiment.active);
    whatever a test's task sets is undone, back to what the test started with (a module's own experiment)."""
    import os

    from mlflow.tracking import fluent

    monkeypatch.setattr(fluent, "_active_experiment_id", fluent._active_experiment_id)
    for key in ("MLFLOW_EXPERIMENT_ID", "MLFLOW_EXPERIMENT_NAME"):
        if key in os.environ:
            monkeypatch.setenv(key, os.environ[key])
        else:
            monkeypatch.setenv(key, "")  # recorded as absent first, so the undo removes a value the task set
            monkeypatch.delenv(key)


ACTIVE_MODEL_ENV = ("MLFLOW_ACTIVE_MODEL_ID", "_MLFLOW_ACTIVE_MODEL_ID")


def active_models() -> list[str]:
    """Where an MLflow active model is held: any thread's slot (a new trace reads every thread's,
    ``_get_active_model_id_global``), the environment, or the prediction context."""
    import os

    from mlflow.tracing.utils import maybe_get_logged_model_id
    from mlflow.tracking import fluent

    held = [f"thread {t}: {c.model_id}" for t, c in fluent._ACTIVE_MODEL_CONTEXT.get_all_thread_values().items()
            if c.model_id]
    held += [f"env {key}: {os.environ[key]}" for key in ACTIVE_MODEL_ENV if os.environ.get(key)]
    if model_id := maybe_get_logged_model_id():
        held.append(f"prediction context: {model_id}")
    return held


def clear_active_models() -> None:
    import os

    from mlflow.pyfunc import context
    from mlflow.tracking import fluent

    for key in ACTIVE_MODEL_ENV:
        os.environ.pop(key, None)
    slots = fluent._ACTIVE_MODEL_CONTEXT._ThreadLocalVariable__global_thread_values
    for thread, held in list(slots.items()):
        if held.model_id:
            slots[thread] = fluent.ActiveModelContext()
    fluent._ACTIVE_MODEL_CONTEXT.set(fluent.ActiveModelContext())
    context._PREDICTION_REQUEST_CTX.set(None)


def active_model_guard():
    """Around one test: no active model held before or after; one held is cleared and fails the test."""
    before = active_models()
    if before:
        clear_active_models()
        pytest.fail(f"an MLflow active model was held before this test started: {before}")
    yield
    after = active_models()
    if after:
        clear_active_models()
        pytest.fail(f"this test left an MLflow active model held: {after}")


@pytest.fixture(autouse=True)
def _no_active_model_carried_over():
    """MLflow stamps a new trace with an active model held anywhere in the process, so one a test leaves held lands
    on a later test's traces (``test_wi_m2_20_draft_trace``'s flake under load). Each test starts and ends with
    none: one held is cleared, and fails the test it was found at, naming where it was held."""
    yield from active_model_guard()


@pytest.fixture(autouse=True)
def _no_verdict_write_carried_over():
    """Tracing/verdict.py carries each acknowledged verdict write for the process (read your writes), so a
    test's write would be laid over a later test's read of the same fake trace. Each test starts and ends with none."""
    from genie_one_eval.tracing import verdict

    verdict.reset_acknowledged_for_tests()
    yield
    verdict.reset_acknowledged_for_tests()


@pytest.fixture(autouse=True)
def _no_real_handoff_waits(monkeypatch):
    """Grade's hand-off re-read waits up to 105 s; a test that counts them passes its own sleep."""
    from genie_one_eval import pipeline

    monkeypatch.setattr(pipeline, "_sleep", lambda seconds: None)


@pytest.fixture(autouse=True)
def _no_real_trace_read_back_waits(monkeypatch):
    """A trace not yet readable is read again after 0.5 s and 1.0 s: a test that builds a trace the store
    never lands would wait that out per trace (129 s in one file). The schedule itself is pinned by
    ``test_wi_m2_23_the_read_back_retry_schedule_is_the_production_one``, which puts the production tuple back."""
    from genie_one_eval.tracing import build

    monkeypatch.setattr(build, "READ_BACK_DELAYS", (0.0, 0.0))


@pytest.fixture
def diagnostics_off(monkeypatch):
    """The SDK's diagnostics withheld by nothing when the test starts, put back after it. Importing ``pipeline``
    installs them for the whole process (``_no_real_handoff_waits`` above imports it for every test), so a leak test
    that didn't undo them would pass with its own read's ``install()`` deleted."""
    import builtins
    import http.client
    import logging

    from genie_one_eval import diagnostics

    monkeypatch.setitem(diagnostics._installed, "factory", None)
    monkeypatch.setattr(logging, "_logRecordFactory", logging.LogRecord)
    monkeypatch.setattr(http.client, "print", builtins.print, raising=False)
    for lg in diagnostics._tree_loggers():
        monkeypatch.setattr(lg, "filters", [f for f in lg.filters if f is not diagnostics.FILTER])
    assert not diagnostics.installed()
