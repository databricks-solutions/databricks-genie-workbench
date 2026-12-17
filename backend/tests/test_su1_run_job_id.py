"""A run whose job run id can't be recorded reads "running" with nothing to check it by.
The start records the job run id on its run row after the job starts; that write is retried, so one transient failure
doesn't leave the row without its job (the run-end reconciler, genie_one_eval_run_end, can only end a row whose job run
it can read). Synthetic names only."""

from __future__ import annotations

import pytest

from backend.routers import genie_one_eval as router_module
from backend.services import genie_one_eval_store as store
from backend.tests._g1e_fakes import g1e  # noqa: F401 - g1e is a fixture

START_BODY = {"question_set_ref": "main.genie_one_eval.dataset_finance__v1", "repeats": 1}


@pytest.fixture(autouse=True)
def _no_wait(monkeypatch):
    monkeypatch.setattr(router_module, "JOB_RUN_ID_RETRY_S", 0.0)


def test_su1_a_job_run_id_write_that_fails_once_is_retried_and_the_start_answers(g1e, monkeypatch):  # noqa: F811
    recorded: list[tuple[str, int]] = []
    attempts: list[int] = []
    real = store.set_job_run_id

    def flaky(settings, run_id, job_run_id):
        attempts.append(job_run_id)
        if len(attempts) == 1:
            raise RuntimeError("warehouse busy")
        recorded.append((run_id, job_run_id))
        return real(settings, run_id, job_run_id)

    monkeypatch.setattr(store, "set_job_run_id", flaky)
    response = g1e.post("/runs", json=START_BODY)
    assert response.status_code == 200, response.text
    assert len(attempts) == 2  # the first write failed; the retry is the one recorded
    assert recorded == [(response.json()["run_id"], response.json()["job_run_id"])]


def test_su1_a_job_run_id_write_that_keeps_failing_still_answers_the_start(g1e, monkeypatch):  # noqa: F811
    attempts: list[int] = []

    def broken(settings, run_id, job_run_id):
        attempts.append(job_run_id)
        raise RuntimeError("warehouse down")

    monkeypatch.setattr(store, "set_job_run_id", broken)
    response = g1e.post("/runs", json=START_BODY)
    assert response.status_code == 200, response.text  # the job is running; the response still links it
    assert len(attempts) == router_module.JOB_RUN_ID_ATTEMPTS
