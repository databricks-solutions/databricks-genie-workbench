"""The routes record the experiment folder as sent, and both routes
answer while the secret-value read raises (AC-.9's route half). removed the
secret scope: no scope 409 on POST /runs and no scope row any more.

Fakes only: the fake workspace's ``secrets.get_secret`` always raises.
"""

from __future__ import annotations

import json

import pytest

from backend.tests._g1e_fakes import (  # noqa: F401 - g1e is a fixture
    QS_DIR,
    g1e,
)
from backend.tests._g1e_fakes import M1_JOB_PARAMETERS


@pytest.fixture(autouse=True)
def _m1_era_job(g1e):
    """The rig's job is the deployed one; this file's runs start on the M1-era job it was written for."""
    g1e.ws.job_parameters = list(M1_JOB_PARAMETERS)

SCOPE = "eval-secret-scope"  # the fake's scope name; only the secret-read guard below uses it
FOLDER = "/Users/app-sp/genie-one-eval"
START = {"question_set_ref": f"{QS_DIR}/finance.yaml"}


@pytest.fixture
def m2(g1e):
    g1e.ws.declare_m2()
    g1e.monkeypatch.setenv("G1E_EXPERIMENT_FOLDER", FOLDER)
    g1e.warehouse.create_runs_table()
    g1e.warehouse.create_job_tables()
    return g1e


def test_wi_m2_35_start_records_scope_and_folder_as_sent(m2):
    """The job is sent the experiment folder only; the run's config records no secret scope."""
    response = m2.post("/runs", json=START)
    assert response.status_code == 200, response.text
    [row] = m2.warehouse.rows("runs")
    config = json.loads(row["config_json"])
    assert config["experiment_folder"] == FOLDER
    assert "eval_secret_scope" not in config
    sent = m2.ws.run_now_calls[0]["job_parameters"]
    assert sent["experiment_folder"] == FOLDER
    assert "eval_secret_scope" not in sent


def test_wi_m2_35_start_records_empty_when_not_sent(g1e):
    g1e.warehouse.create_runs_table()
    response = g1e.post("/runs", json=START)
    assert response.status_code == 200, response.text
    config = json.loads(g1e.warehouse.rows("runs")[0]["config_json"])
    assert config["experiment_folder"] == ""
    assert "eval_secret_scope" not in config


def test_wi_m2_35_routes_answer_when_secret_read_raises(m2):
    """The fake's secret-value read raises; GET /config and POST /runs still answer, and
    neither reached it."""
    with pytest.raises(AssertionError, match="secret value"):
        m2.ws.secrets.get_secret(scope=SCOPE, key="client-secret")  # the fake really raises
    m2.ws.calls.clear()
    assert m2.get("/config?refresh=true").status_code == 200
    assert m2.post("/runs", json=START).status_code == 200
    assert m2.get("/runs").status_code == 200
    assert not any(c.startswith("secrets.") for c in m2.ws.calls)
