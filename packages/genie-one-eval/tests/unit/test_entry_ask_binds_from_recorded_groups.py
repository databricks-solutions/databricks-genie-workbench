"""The ask task binds the asking runs' submitter when the run's recorded asking groups need it (found on the dev walk,
2026-12-07). job_params 1.6 carries no asking groups, so run_task can't decide from its parameters: it hands the
pipeline a binder, and the pipeline calls it once the run's row says a group asks. Synthetic data only."""

from __future__ import annotations

from types import SimpleNamespace

from genie_one_eval.jobs import entry
from genie_one_eval.pipeline import Services

RUN = "00000000-0000-4000-8000-000000000001"


def _ask(monkeypatch, **given):
    seen = {}
    monkeypatch.setattr(entry, "parse_job_params", lambda params: (RUN, SimpleNamespace(asking_groups=())))
    monkeypatch.setattr(entry, "services_from_workspace", lambda w, config, target: Services(store=None, files=None))
    monkeypatch.setattr(entry, "group_bindings", lambda w: seen.setdefault("bound", ("jobs", "ctx")))
    monkeypatch.setattr(entry, "run_phase", lambda phase, run_id, config, services: seen.update(services=services))
    entry.run_task("ask", {"run_id": RUN}, workspace_client=object(), **given)
    return seen


def test_the_ask_task_hands_the_pipeline_a_binder_even_when_its_parameters_name_no_group(monkeypatch):
    seen = _ask(monkeypatch)
    services = seen["services"]
    assert "bound" not in seen  # nothing is bound before the run's row is read
    assert callable(services.bind_groups) and services.bind_groups() == ("jobs", "ctx")


def test_given_bindings_are_used_as_they_are(monkeypatch):
    seen = _ask(monkeypatch, group_jobs="J", group_context="C")
    services = seen["services"]
    assert (services.group_jobs, services.group_context, services.bind_groups) == ("J", "C", None)
