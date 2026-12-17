"""The app sets the Genie One Eval generate job's run_as to its SP at startup (platform's
2026-11-05 generate run-as request).

Mirrors test_wi_m1_13_g1e_job_run_as.py for G1E_GENERATE_JOB_ID. The bundle's generate job
sets no run_as, so without this a terminal install would generate as the deployer.
"""

from __future__ import annotations

import ast
from pathlib import Path
from unittest.mock import Mock

import pytest


def _heal_calls(monkeypatch, *, job_id, sp_client, enabled="true"):
    from genie_space_optimizer.backend import job_launcher

    from backend.services import auth

    calls: list = []
    if enabled is None:
        monkeypatch.delenv("GENIE_ONE_EVAL_ENABLED", raising=False)
    else:
        monkeypatch.setenv("GENIE_ONE_EVAL_ENABLED", enabled)
    if job_id is None:
        monkeypatch.delenv("G1E_GENERATE_JOB_ID", raising=False)
    else:
        monkeypatch.setenv("G1E_GENERATE_JOB_ID", job_id)
    monkeypatch.delenv("DATABRICKS_CLIENT_ID", raising=False)
    monkeypatch.setattr(auth, "get_service_principal_client", sp_client)
    monkeypatch.setattr(job_launcher, "ensure_job_run_as", lambda *args: calls.append(args))
    return calls


def test_wi_m3g_19_startup_sets_the_generate_job_run_as_to_the_app_sp(monkeypatch):
    from backend import main

    sp = Mock()
    sp.config.client_id = "app-sp"
    calls = _heal_calls(monkeypatch, job_id="123456789", sp_client=lambda: sp)
    main._ensure_g1e_generate_job_run_as()
    assert calls == [(sp, 123456789, "app-sp")]


def test_wi_m3g_19_generate_run_as_falls_back_to_the_client_id_env(monkeypatch):
    from backend import main

    sp = Mock()
    sp.config.client_id = None
    calls = _heal_calls(monkeypatch, job_id="123456789", sp_client=lambda: sp)
    monkeypatch.setenv("DATABRICKS_CLIENT_ID", "env-sp")
    main._ensure_g1e_generate_job_run_as()
    assert calls == [(sp, 123456789, "env-sp")]


@pytest.mark.parametrize("job_id", [None, "", "__G1E_GENERATE_JOB_ID__", "none"])
def test_wi_m3g_19_generate_run_as_skips_an_unset_job_id(monkeypatch, job_id):
    from backend import main

    factory = Mock()
    calls = _heal_calls(monkeypatch, job_id=job_id, sp_client=factory)
    main._ensure_g1e_generate_job_run_as()
    assert calls == []
    factory.assert_not_called()


@pytest.mark.parametrize("enabled", [None, "", "false", "1"])
def test_wi_m3g_19_generate_run_as_skips_when_the_flag_is_off(monkeypatch, enabled):
    from backend import main

    factory = Mock()
    calls = _heal_calls(monkeypatch, job_id="123456789", sp_client=factory, enabled=enabled)
    main._ensure_g1e_generate_job_run_as()
    assert calls == []
    factory.assert_not_called()


def test_wi_m3g_19_generate_run_as_failure_only_warns(monkeypatch, caplog):
    from backend import main

    def unavailable():
        raise RuntimeError("SP client unavailable")

    calls = _heal_calls(monkeypatch, job_id="123456789", sp_client=unavailable)
    main._ensure_g1e_generate_job_run_as()
    assert calls == []
    assert "Could not verify Genie One Eval generate job run_as" in caplog.text


def test_wi_m3g_19_generate_run_as_leaves_the_runner_and_gso_jobs_alone(monkeypatch):
    from backend import main

    sp = Mock()
    sp.config.client_id = "app-sp"
    calls = _heal_calls(monkeypatch, job_id="123456789", sp_client=lambda: sp)
    monkeypatch.setenv("G1E_JOB_ID", "77")
    monkeypatch.setenv("GSO_JOB_ID", "42")
    main._ensure_g1e_generate_job_run_as()
    assert [args[1] for args in calls] == [123456789]


def test_wi_m3g_19_the_runner_run_as_leaves_the_generate_job_alone(monkeypatch):
    from backend import main

    sp = Mock()
    sp.config.client_id = "app-sp"
    calls = _heal_calls(monkeypatch, job_id="123456789", sp_client=lambda: sp)
    monkeypatch.setenv("G1E_JOB_ID", "77")
    main._ensure_g1e_job_run_as()
    assert [args[1] for args in calls] == [77]


def test_wi_m3g_19_startup_runs_the_generate_run_as_step_after_the_runners():
    source = (Path(__file__).resolve().parents[1] / "main.py").read_text()
    tree = ast.parse(source)
    lifespan = next(node for node in tree.body
                    if isinstance(node, ast.AsyncFunctionDef) and node.name == "lifespan")
    statements = [ast.unparse(statement) for statement in lifespan.body]
    runner = statements.index("_ensure_g1e_job_run_as()")
    assert statements.index("_ensure_g1e_generate_job_run_as()") == runner + 1
