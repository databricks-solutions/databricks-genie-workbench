"""A run whose job run ended while its row still read queued or running (a task timed out, the job crashed
or was cancelled in Jobs) reads as ended on every reader, through one rule (genie_one_eval_run_end.ended_rows), and
that end is written back to the row once, never over a row the job finished, and never when Jobs can't be read.
Synthetic IDs only.
"""

from __future__ import annotations

from datetime import UTC, datetime

import pytest

from backend.services import genie_one_eval_jobs as jobs
from backend.services import genie_one_eval_run_end as run_end
from backend.services import genie_one_eval_store as store
from backend.tests._g1e_fakes import (  # noqa: F401 - g1e is a fixture
    QS_DIR,
    contract,
    g1e,
    task,
    validate_against,
)

REF = f"{QS_DIR}/finance.yaml"
RUN_A = "11111111-1111-4111-8111-111111111111"
JOB_END_MS = 1_765_000_000_000  # a synthetic job run end, in ms
JOB_END = datetime.fromtimestamp(JOB_END_MS / 1000, tz=UTC)
OLD = "2026-12-06T10:00:00+00:00"


def _row(rig, run_id=RUN_A, *, status="running", phase="grade", job_run_id: int | None = 111, started_at=OLD,
         ref=REF):
    rig.warehouse.insert("runs", run_id=run_id, scope="finance-revenue", question_set_ref=ref, question_set_version=None,
                         status=status, phase=phase, triggered_by="admin@example.com", eval_identity="app", repeats=2,
                         config_json='{"schema_version": 1}', job_run_id=job_run_id, started_at=started_at,
                         finished_at=None, cost_json=None, error=None)


@pytest.fixture
def rig(g1e):
    g1e.warehouse.create_contract_tables("runs")  # with prepare's scope columns, as the per_set read needs
    return g1e


def _ended(rig, life="INTERNAL_ERROR", result="FAILED", grade="TIMEDOUT", grade_life="TERMINATED"):
    """The defect's job run: prepare and ask succeeded, grade ended ``grade``, publish upstream-failed."""
    rig.ws.job_run_state = (life, result, JOB_END_MS)
    rig.ws.job_run_tasks = [task("prepare", "TERMINATED", "SUCCESS", 1, 2), task("ask", "TERMINATED", "SUCCESS", 2, 3),
                            task("grade", grade_life, grade, 3, 4), task("publish", "TERMINATED", "UPSTREAM_FAILED")]


def _readers(rig, run_id=RUN_A) -> dict[str, dict]:
    """The run as every reader gives it: the run list, the Benchmarks tab's per_set list, RunDetail and RunProgress."""
    listed = {r["run_id"]: r for r in rig.get("/runs").json()}[run_id]
    per_set = {r["run_id"]: r for r in rig.get("/runs?per_set=true").json()}[run_id]
    detail = rig.get(f"/runs/{run_id}").json()
    progress = rig.get(f"/runs/{run_id}/progress").json()
    return {"list": listed, "per_set": per_set, "detail": detail, "progress": progress}


# ── the job's end, per result, on every reader ────────────────────────────────────────────────────────────────────

@pytest.mark.parametrize(("life", "result", "grade", "grade_life", "status", "error"), [
    ("INTERNAL_ERROR", "FAILED", "TIMEDOUT", "TERMINATED", "failed", "grade: timed_out"),  # the defect, as seen
    ("TERMINATED", "FAILED", "FAILED", "TERMINATED", "failed", "grade: failed"),
    ("TERMINATED", "CANCELED", "CANCELED", "TERMINATED", "cancelled", "grade: cancelled"),
    ("INTERNAL_ERROR", "FAILED", None, "INTERNAL_ERROR", "failed", "grade: internal_error"),
])
def test_w64_a_running_row_whose_job_ended_reads_ended_on_every_reader(rig, life, result, grade, grade_life, status,
                                                                       error):
    _row(rig)
    _ended(rig, life, result, grade, grade_life)

    read = _readers(rig)

    api = contract("api/openapi.yaml")
    for name in ("list", "per_set"):
        assert read[name]["status"] == status, name
        assert datetime.fromisoformat(read[name]["finished_at"]) == JOB_END, name
        validate_against(api, "RunSummary", read[name])
    assert read["detail"]["run"]["status"] == status
    assert read["detail"]["error"] == error
    validate_against(api, "RunDetail", read["detail"])
    assert (read["progress"]["status"], read["progress"]["error"]) == (status, error)
    validate_against(api, "RunProgress", read["progress"])
    # Written back once, as the row every other reader (the engine's guards, POST /runs' claim) reads.
    [row] = rig.warehouse.rows("runs")
    assert (row["status"], row["error"]) == (status, error)
    assert store.as_datetime(row["finished_at"]) == JOB_END


def test_w64_a_job_that_ended_with_no_task_named_reads_its_own_end_else_unrecorded(rig):
    _row(rig, phase="ask")
    rig.ws.job_run_state = ("INTERNAL_ERROR", None, JOB_END_MS)
    assert rig.get(f"/runs/{RUN_A}").json()["error"] == "ask: internal_error"

    run_end.clear_memo()
    other = "22222222-2222-4222-8222-222222222222"
    _row(rig, other, phase=None, job_run_id=222)
    rig.ws.job_run_state = ("TERMINATED", "SUCCESS", JOB_END_MS)
    assert rig.get(f"/runs/{other}").json()["error"] == "prepare: unrecorded"


def test_w64_a_job_still_running_keeps_the_run_running(rig):
    _row(rig)
    rig.ws.job_run_state = ("RUNNING", None, 0)

    read = _readers(rig)

    assert {read[n]["status"] for n in ("list", "per_set", "progress")} == {"running"}
    assert read["detail"]["run"]["status"] == "running" and read["detail"]["error"] is None
    assert not [s for s in rig.warehouse.statements if s.startswith("UPDATE")]


@pytest.mark.parametrize("unreadable", ["fail", "no_state"])
def test_w64_jobs_that_cant_be_read_keep_the_row(rig, unreadable):
    _row(rig)
    if unreadable == "fail":
        rig.ws.fail.add("get_run")  # else the fake answers a job run with no state: unknown too

    read = _readers(rig)

    assert read["list"]["status"] == read["progress"]["status"] == "running"
    assert read["detail"]["run"]["finished_at"] is None
    assert rig.warehouse.rows("runs")[0]["status"] == "running"


def test_w64_a_run_younger_than_the_grace_isnt_read(rig):
    _row(rig, started_at=datetime.now(UTC).isoformat())
    _ended(rig)

    assert rig.get("/runs").json()[0]["status"] == "running"
    assert "jobs.get_run" not in rig.ws.calls


def test_w64_a_row_with_no_job_run_isnt_read(rig):
    _row(rig, status="queued", job_run_id=None)
    _ended(rig)

    assert rig.get("/runs").json()[0]["status"] == "queued"
    assert "jobs.get_run" not in rig.ws.calls


# ── the write-back ────────────────────────────────────────────────────────────────────────────────────────────────

def test_w64_the_write_back_is_idempotent_and_reads_jobs_once(rig):
    _row(rig)
    _ended(rig)

    for _ in range(3):
        assert rig.get("/runs").json()[0]["status"] == "failed"

    updates = [s for s in rig.warehouse.statements if s.startswith("UPDATE")]
    assert len(updates) == 1  # the row no longer reads running, so it is never a candidate again
    assert rig.ws.calls.count("jobs.get_run") == 1


@pytest.mark.parametrize("status", ["succeeded", "partial", "failed", "cancelled"])
def test_w64_a_row_the_job_finished_is_never_touched(rig, status):
    _row(rig, status=status)
    _ended(rig)

    rig.get("/runs")
    rig.get(f"/runs/{RUN_A}")

    assert "jobs.get_run" not in rig.ws.calls
    assert rig.warehouse.rows("runs")[0]["status"] == status


def test_w64_the_write_never_replaces_an_end_the_job_wrote_first(rig):
    """The row read running, then the job's own end landed before the write: the conditional write is a no-op and the
    re-read gives the job's end."""
    _row(rig, status="succeeded")
    _ended(rig)
    stale = {**rig.warehouse.rows("runs")[0], "status": "running"}

    (shown,) = run_end.ended_rows(_settings(), [stale])

    assert shown["status"] == "succeeded"
    assert rig.warehouse.rows("runs")[0]["status"] == "succeeded"


def test_w64_a_failed_write_still_gives_the_reader_the_end(rig, monkeypatch):
    _row(rig)
    _ended(rig)

    def refuse(*args, **kwargs):
        raise store.StatementError("FAILED: synthetic")

    monkeypatch.setattr(store, "mark_run_ended_by_job", refuse)

    assert rig.get(f"/runs/{RUN_A}").json()["error"] == "grade: timed_out"
    assert rig.warehouse.rows("runs")[0]["status"] == "running"


def test_w64_the_store_write_refuses_any_other_status(rig):
    with pytest.raises(ValueError):
        store.mark_run_ended_by_job(_settings(), RUN_A, "succeeded", "grade: failed", JOB_END)


# ── cheap reads ───────────────────────────────────────────────────────────────────────────────────────────────────

def test_w64_the_lists_jobs_reads_are_bounded(rig):
    ids = [f"{i:08d}-0000-4000-8000-000000000000" for i in range(run_end.MAX_JOB_READS + 4)]
    for i, run_id in enumerate(ids):
        _row(rig, run_id, job_run_id=1000 + i, ref=f"{QS_DIR}/set{i}.yaml",
             started_at=f"2026-12-06T10:{i:02d}:00+00:00")
    rig.ws.job_run_state = ("RUNNING", None, 0)

    rig.get("/runs?per_set=true")
    assert rig.ws.calls.count("jobs.get_run") == run_end.MAX_JOB_READS

    rig.get("/runs?per_set=true")  # a going answer is held: no second read of the same job runs
    assert rig.ws.calls.count("jobs.get_run") == run_end.MAX_JOB_READS


def test_w64_ended_job_runs_converge_across_reads(rig):
    ids = [f"{i:08d}-0000-4000-8000-000000000000" for i in range(run_end.MAX_JOB_READS + 4)]
    for i, run_id in enumerate(ids):
        _row(rig, run_id, job_run_id=1000 + i, ref=f"{QS_DIR}/set{i}.yaml",
             started_at=f"2026-12-06T10:{i:02d}:00+00:00")
    _ended(rig)

    first = rig.get("/runs?per_set=true").json()
    assert sum(r["status"] == "failed" for r in first) == run_end.MAX_JOB_READS
    second = rig.get("/runs?per_set=true").json()
    assert {r["status"] for r in second} == {"failed"}


# ── the Jobs reader's words ───────────────────────────────────────────────────────────────────────────────────────

def test_w64_job_run_ended_and_job_run_end_read_one_state(rig):
    rig.ws.job_run_state = ("TERMINATED", "CANCELED", JOB_END_MS)
    end = jobs.job_run_end(111)
    assert end == jobs.JobRunEnd(phase=None, word="cancelled", cancelled=True, finished_at=JOB_END)
    assert jobs.job_run_ended(111) is True
    rig.ws.job_run_state = ("RUNNING", None, 0)
    assert (jobs.job_run_end(111), jobs.job_run_ended(111)) == (False, False)
    rig.ws.fail.add("get_run")
    assert (jobs.job_run_end(111), jobs.job_run_ended(111)) == (None, None)


def test_w64_the_words_are_the_closed_set_shown_error_keeps():
    from backend.services import genie_one_eval_results as results

    for word in jobs.JOB_END_WORDS:
        for phase in jobs.PHASES:
            assert results.shown_error(f"{phase}: {word}") == f"{phase}: {word}"
    assert results.shown_error("grade: timed_out_soon") == "grade: unrecognised"


def _settings():
    from backend.services.genie_one_eval_settings import load_settings

    return load_settings()
