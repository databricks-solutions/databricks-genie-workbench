"""api 1.56: the generate run's page is linked, never shown as a bare number (slice 1 smoke finding P8).

GenerateStarted and GenerateRun carry job_run_url, built the one way RunDetail builds its link, but on the
generate job: an eval-job link for a generate run would open the wrong job's run.
"""

from __future__ import annotations

from backend.services import genie_one_eval_jobs as jobs
from backend.tests._g1e_fakes import HOST, RUN_B, g1e  # noqa: F401 - g1e is a fixture
from backend.tests._g1e_scopes_rig import GENERATE_JOB_ID, SCOPE, rig  # noqa: F401
from backend.tests.test_wi_m3g_19_reads import _seed_run


def _url(job_run_id: int) -> str:
    return f"{HOST}/jobs/{GENERATE_JOB_ID}/runs/{job_run_id}"


def test_starting_generation_links_the_generate_jobs_run(rig):  # noqa: F811
    rig.saved_plan()
    response = rig.post(f"/scopes/{SCOPE}/generate", json={"plan_version": 1})
    assert response.status_code == 202, response.text
    body = response.json()
    assert body["job_run_url"] == _url(body["job_run_id"])


def test_a_stored_generate_run_reads_back_with_its_link(rig):  # noqa: F811
    rig.resolved()
    _seed_run(rig)
    body = rig.get(f"/scopes/{SCOPE}/generate/{RUN_B}").json()
    assert body["job_run_url"] == _url(987654321)
    assert rig.get(f"/scopes/{SCOPE}/generate/latest").json()["job_run_url"] == _url(987654321)


def test_no_host_means_no_link_and_the_read_still_answers(rig, monkeypatch):  # noqa: F811
    monkeypatch.setattr(jobs, "get_databricks_host", lambda: "")
    rig.resolved()
    _seed_run(rig)
    response = rig.get(f"/scopes/{SCOPE}/generate/{RUN_B}")
    assert response.status_code == 200, response.text
    assert response.json()["job_run_url"] is None


def test_the_one_url_shape_serves_both_jobs():
    assert jobs.run_page_url(None, 5) is None and jobs.run_page_url(7, None) is None
