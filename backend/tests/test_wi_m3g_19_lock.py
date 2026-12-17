"""F-095, batch 4 review P1-2: the per-scope generate start lock and the
round-trip endpoint check on POST /scopes/{scope_id}/generate (api 1.17).

In order: the cost cap, the configuration (the job, the two model endpoints, the job's
declared keys), then the lock, each refusing with no row and no run. The lock reads the
scope's live (queued or running) generate_runs rows before its insert and again after it:
another live row that isn't stale is 409 generate_running, and after the insert this start's
own row is cancelled. Jobs decides staleness (batch 5 review P1-1): a row with a
job run is stale once get_run reports it ended or doesn't have it; a row with none holds for
15 minutes, then only while one of the generate job's active runs carries its
generate_run_id. A Jobs read that fails holds until 72 hours after the row started (48 hours
queued in Jobs, then the job's 2-hour timeout, then margin). A stale
row never blocks and is never modified.
"""

from __future__ import annotations

import json
import logging
import threading
import uuid
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest
import requests
from databricks.sdk.errors import (
    DatabricksError,
    InvalidParameterValue,
    NotFound,
    PermissionDenied,
    ResourceDoesNotExist,
)
from databricks.sdk.errors.parser import _Parser

from backend.services import genie_one_eval_scopes as scopes
from backend.services.genie_one_eval_settings import load_settings
from backend.tests._g1e_fakes import contract, g1e, validate_against  # noqa: F401
from backend.tests._g1e_scopes_rig import (  # noqa: F401
    CALLER,
    GENERATE_JOB_ID,
    SCOPE,
    SECRET,
    rig,
)

API = "api/openapi.yaml"
OTHER_SCOPE = "finance-margin"
LIVE_JOB_RUN = 424242001
RUNNING = {"detail": "A generate run for this scope is already queued or running",
           "code": "generate_running"}
NOT_CONFIGURED = {"detail": "Benchmark generation isn't set up in this deployment",
                  "code": "generate_not_configured"}


def _generate(rig):  # noqa: F811
    return rig.post(f"/scopes/{SCOPE}/generate", json={"plan_version": 1})


def _seed(rig, *, scope=SCOPE, status="queued", job_run_id=None, age=timedelta(0),  # noqa: F811
          started_at=None) -> dict:
    """A generate_runs row another start wrote, ``age`` ago."""
    if "generate_runs" not in _tables(rig):
        rig.warehouse.create_contract_tables("generate_runs")
    row = {"generate_run_id": str(uuid.uuid4()), "scope_id": scope, "scope_version": 1,
           "plan_version": 1, "benchmark_version": None, "status": status, "phase": None,
           "triggered_by": "someone@example.com", "job_run_id": job_run_id, "summary_json": None,
           "started_at": started_at or (datetime.now(UTC) - age).isoformat(),
           "finished_at": None, "error": None, "kind": None,  # uc 1.51: kind null, a generate run
           "plan_json": None}  # uc 1.59: another start's row, its plan not recorded here
    rig.warehouse.insert("generate_runs", **row)
    return row


def _tables(rig) -> set[str]:  # noqa: F811
    return {r[0] for r in rig.warehouse.db.execute(
        "SELECT name FROM sqlite_master WHERE type = 'table'").fetchall()}


def _life(rig, states: dict[int, str | None]):  # noqa: F811
    """jobs.get_run answers each job run's life-cycle state (None: no state at all)."""
    def get_run(run_id, **kwargs):
        rig.ws.get_run_ids.append(run_id)
        life = states[run_id]
        state = None if life is None else SimpleNamespace(
            life_cycle_state=SimpleNamespace(value=life))
        return SimpleNamespace(run_id=run_id, state=state)

    rig.ws.get_run_ids = []
    rig.ws._jobs_get_run = get_run


def _get_run_raises(rig, exc: Exception):  # noqa: F811
    def get_run(run_id, **kwargs):
        rig.ws.get_run_ids.append(run_id)
        raise exc

    rig.ws.get_run_ids = []
    rig.ws._jobs_get_run = get_run


def _active_run(rig, generate_run_id: str, name: str = "generate_run_id"):  # noqa: F811
    """One of the generate job's active runs, as list_runs answers it (SDK BaseRun.job_parameters),
    carrying ``generate_run_id`` under ``name``."""
    params = {"scope_id": SCOPE, "generate_run_id": str(uuid.uuid4()), name: generate_run_id}
    rig.ws.active_runs.append(SimpleNamespace(run_id=LIVE_JOB_RUN + len(rig.ws.active_runs) + 1,
                                              job_parameters=[SimpleNamespace(name=k, value=v, default="")
                                                              for k, v in params.items()]))


def _looked_up_active_runs(rig):  # noqa: F811
    """Jobs was asked, every time, for the generate job's active runs only."""
    assert rig.ws.list_runs_calls
    assert all(c == {"job_id": GENERATE_JOB_ID, "active_only": True} for c in rig.ws.list_runs_calls)


def _refused(response, body, rig, *seeded):  # noqa: F811
    assert response.status_code == 409, response.text
    assert response.json() == body
    validate_against(contract(API), "ScopeErrorResponse", response.json())
    rows = rig.generate_rows()  # no row of this start, and none modified (on the keys each seed wrote)
    assert len(rows) == len(seeded) and all({k: r[k] for k in s} == s for r, s in zip(rows, seeded))
    assert rig.ws.run_now_calls == []


def _started(response, rig, *seeded):  # noqa: F811
    assert response.status_code == 202, response.text
    rows = rig.generate_rows()
    own = [r for r in rows if r["generate_run_id"] == response.json()["generate_run_id"]]
    assert [r["status"] for r in own] == ["queued"] and len(rig.ws.run_now_calls) == 1
    others = [r for r in rows if r not in own]  # a stale row is never modified (on the keys each seed wrote)
    assert len(others) == len(seeded) and all({k: r[k] for k in s} == s for r, s in zip(others, seeded))


# ── a live row blocks ────────────────────────────────────────────────────────────────

@pytest.mark.parametrize("status", ["queued", "running"])
@pytest.mark.parametrize("life", ["PENDING", "QUEUED", "RUNNING", "TERMINATING", "BLOCKED",
                                  "WAITING_FOR_RETRY", None])
def test_wi_m3g_19_a_live_row_whose_job_runs_is_409_generate_running_with_no_row(
        rig, status, life):  # noqa: F811
    rig.saved_plan()
    live = _seed(rig, status=status, job_run_id=LIVE_JOB_RUN)
    _life(rig, {LIVE_JOB_RUN: life})
    _refused(_generate(rig), RUNNING, rig, live)


@pytest.mark.parametrize("status", ["queued", "running"])
def test_wi_m3g_19_a_live_row_with_no_job_run_under_15_minutes_old_blocks(rig, status):  # noqa: F811
    # Its start may be between the insert and run_now, so Jobs isn't asked yet.
    rig.saved_plan()
    live = _seed(rig, status=status, age=timedelta(minutes=14))
    _refused(_generate(rig), RUNNING, rig, live)
    assert rig.ws.list_runs_calls == []


def test_wi_m3g_19_a_live_row_with_an_unreadable_started_at_blocks(rig):  # noqa: F811
    rig.saved_plan()
    live = _seed(rig, started_at="not a time")
    _refused(_generate(rig), RUNNING, rig, live)


def test_wi_m3g_19_a_failed_get_run_blocks_and_logs_no_run_id(rig, caplog):  # noqa: F811
    rig.saved_plan()
    live = _seed(rig, job_run_id=LIVE_JOB_RUN)
    rig.ws.deny.add("get_run")
    with caplog.at_level(logging.DEBUG):
        response = _generate(rig)
    _refused(response, RUNNING, rig, live)
    assert "jobs.get_run" in rig.ws.calls
    assert str(LIVE_JOB_RUN) not in caplog.text and live["generate_run_id"] not in caplog.text
    assert "permission denied" not in caplog.text


# Any failed get_run but Jobs' "no such run": a 400 or 404 that isn't the SDK's ResourceDoesNotExist
# included (batch 5 P1 re-review: a bare 404 or another INVALID_PARAMETER_VALUE says nothing about the run).
FAILED_GET_RUN = [PermissionDenied("denied"), DatabricksError("transport"), NotFound("gateway"),
                  InvalidParameterValue("run_id: something else")]


@pytest.mark.parametrize("error", FAILED_GET_RUN)
@pytest.mark.parametrize("age", [timedelta(hours=1), timedelta(hours=71)])
def test_wi_m3g_19_a_failed_get_run_under_72_hours_blocks(rig, error, age):  # noqa: F811
    rig.saved_plan()
    live = _seed(rig, status="running", job_run_id=LIVE_JOB_RUN, age=age)
    _get_run_raises(rig, error)
    _refused(_generate(rig), RUNNING, rig, live)
    assert rig.ws.get_run_ids == [LIVE_JOB_RUN]


# ── a live row with no job run: Jobs' active runs decide ──────────────────────────────

@pytest.mark.parametrize("status", ["queued", "running"])
@pytest.mark.parametrize("age", [timedelta(minutes=16), timedelta(hours=6), timedelta(days=365)])
def test_wi_m3g_19_a_live_row_with_no_job_run_that_jobs_still_runs_blocks_at_any_age(
        rig, status, age):  # noqa: F811
    rig.saved_plan()
    live = _seed(rig, status=status, age=age)
    _active_run(rig, live["generate_run_id"])
    _refused(_generate(rig), RUNNING, rig, live)
    _looked_up_active_runs(rig)


def test_wi_m3g_19_an_unrecorded_start_still_queued_in_jobs_after_15_minutes_blocks(rig):  # noqa: F811
    # Batch 5 review P2-2: a start that launched its job but didn't record the job run, its run
    # still queued in Jobs 20 minutes on. A second start would race it.
    rig.saved_plan()
    live = _seed(rig, status="queued", age=timedelta(minutes=20))
    _active_run(rig, str(uuid.uuid4()))
    _active_run(rig, live["generate_run_id"])
    _refused(_generate(rig), RUNNING, rig, live)
    assert rig.ws.run_now_calls == []
    _looked_up_active_runs(rig)


@pytest.mark.parametrize("carrier", ["another_generate_run", "another_parameter"])
def test_wi_m3g_19_an_active_job_run_of_another_generate_run_doesnt_hold(rig, carrier):  # noqa: F811
    rig.saved_plan()
    stale = _seed(rig, status="running", age=timedelta(hours=6))
    if carrier == "another_generate_run":
        _active_run(rig, str(uuid.uuid4()))
    else:  # the row's ID, but as some other parameter's value
        _active_run(rig, stale["generate_run_id"], name="scope_id")
    _started(_generate(rig), rig, stale)
    _looked_up_active_runs(rig)


@pytest.mark.parametrize("params", [None, [], [SimpleNamespace(name="scope_id", value=SCOPE, default="")]],
                         ids=["unlisted", "empty", "others-only"])
def test_wi_m3g_19_an_active_job_run_listed_without_a_generate_run_id_holds(rig, params):  # noqa: F811
    # Jobs' listing may leave job_parameters out; such a run can't be ruled out as this row's.
    rig.saved_plan()
    live = _seed(rig, status="queued", age=timedelta(hours=1))
    rig.ws.active_runs.append(SimpleNamespace(run_id=LIVE_JOB_RUN + 1, job_parameters=params))
    _refused(_generate(rig), RUNNING, rig, live)
    assert rig.ws.run_now_calls == []
    _looked_up_active_runs(rig)


@pytest.mark.parametrize("age", [timedelta(minutes=16), timedelta(hours=71)])
def test_wi_m3g_19_a_failed_active_run_lookup_under_72_hours_blocks_and_logs_no_id(
        rig, caplog, age):  # noqa: F811
    rig.saved_plan()
    live = _seed(rig, status="running", age=age)
    rig.ws.deny.add("list_runs")
    with caplog.at_level(logging.DEBUG):
        response = _generate(rig)
    _refused(response, RUNNING, rig, live)
    _looked_up_active_runs(rig)
    assert live["generate_run_id"] not in caplog.text and "permission denied" not in caplog.text
    assert "active runs unread (OSError)" in caplog.text  # the SDK's PermissionDenied, by class


def test_wi_m3g_19_no_generate_job_id_counts_as_a_failed_lookup(rig):  # noqa: F811
    # The start refuses an unset job ID before the lock; the rule itself still fails closed.
    now = datetime.now(UTC)

    def row(age):
        return {"generate_run_id": str(uuid.uuid4()), "status": "running", "job_run_id": None,
                "started_at": (now - age).isoformat()}

    assert scopes._stale(rig.ws, None, row(timedelta(hours=1)), now) is False
    assert scopes._stale(rig.ws, None, row(timedelta(hours=73)), now) is True
    assert rig.ws.list_runs_calls == []


# ── what doesn't block ───────────────────────────────────────────────────────────────

@pytest.mark.parametrize("life", ["TERMINATED", "SKIPPED", "INTERNAL_ERROR"])
@pytest.mark.parametrize("status", ["queued", "running"])
def test_wi_m3g_19_a_live_row_whose_job_ended_is_stale_and_doesnt_block(rig, life, status):  # noqa: F811
    rig.saved_plan()
    stale = _seed(rig, status=status, job_run_id=LIVE_JOB_RUN)
    _life(rig, {LIVE_JOB_RUN: life})
    _started(_generate(rig), rig, stale)
    assert LIVE_JOB_RUN in rig.ws.get_run_ids


@pytest.mark.parametrize("status", ["queued", "running"])
@pytest.mark.parametrize("age", [timedelta(minutes=16), timedelta(hours=6)])
def test_wi_m3g_19_a_live_row_with_no_job_run_over_15_minutes_and_no_active_job_run_is_stale(
        rig, status, age):  # noqa: F811
    # Batch 5 review P2-1: queued, the start crashed or never launched; running, the job died
    # before writing its terminal status.
    rig.saved_plan()
    stale = _seed(rig, status=status, age=age)
    _started(_generate(rig), rig, stale)
    _looked_up_active_runs(rig)


@pytest.mark.parametrize("age", [timedelta(hours=1), timedelta(days=90)])
def test_wi_m3g_19_a_live_row_whose_job_run_jobs_doesnt_have_is_stale(rig, age):  # noqa: F811
    # Batch 5 review P1-1: purged after Jobs' 60-day retention, or the job re-created.
    rig.saved_plan()
    stale = _seed(rig, status="running", job_run_id=LIVE_JOB_RUN, age=age)
    _get_run_raises(rig, ResourceDoesNotExist("Run 424242001 does not exist."))
    _started(_generate(rig), rig, stale)
    assert LIVE_JOB_RUN in rig.ws.get_run_ids


def _wire_error(status: int, code: str, message: str) -> Exception:
    """The error the SDK's own parser raises for a runs/get reply (example.com: no real host)."""
    resp = requests.Response()
    resp.status_code = status
    resp._content = json.dumps({"error_code": code, "message": message}).encode()
    resp.request = requests.Request("GET", f"https://workspace.example.com/api/2.2/jobs/runs/get"
                                           f"?run_id={LIVE_JOB_RUN}").prepare()
    resp.url = resp.request.url
    return _Parser().get_api_error(resp)


@pytest.mark.parametrize("age", [timedelta(hours=1), timedelta(days=90)])
def test_wi_m3g_19_jobs_runs_get_reply_for_a_missing_run_is_stale(rig, age):  # noqa: F811
    # Jobs answers a purged run with 400 INVALID_PARAMETER_VALUE "Run N does not exist", which the
    # SDK raises as ResourceDoesNotExist; that, and nothing wider, means the run has ended.
    error = _wire_error(400, "INVALID_PARAMETER_VALUE", f"Run {LIVE_JOB_RUN} does not exist.")
    assert isinstance(error, ResourceDoesNotExist)
    rig.saved_plan()
    stale = _seed(rig, status="running", job_run_id=LIVE_JOB_RUN, age=age)
    _get_run_raises(rig, error)
    _started(_generate(rig), rig, stale)
    assert LIVE_JOB_RUN in rig.ws.get_run_ids


@pytest.mark.parametrize("error", FAILED_GET_RUN)
def test_wi_m3g_19_a_failed_get_run_past_72_hours_is_stale(rig, error):  # noqa: F811
    rig.saved_plan()
    stale = _seed(rig, status="running", job_run_id=LIVE_JOB_RUN, age=timedelta(hours=73))
    _get_run_raises(rig, error)
    _started(_generate(rig), rig, stale)
    assert LIVE_JOB_RUN in rig.ws.get_run_ids


def test_wi_m3g_19_a_failed_active_run_lookup_past_72_hours_is_stale(rig):  # noqa: F811
    rig.saved_plan()
    stale = _seed(rig, status="running", age=timedelta(hours=73))
    rig.ws.fail.add("list_runs")
    _started(_generate(rig), rig, stale)
    _looked_up_active_runs(rig)


def test_wi_m3g_19_another_scopes_live_row_doesnt_block(rig):  # noqa: F811
    rig.saved_plan()
    other = _seed(rig, scope=OTHER_SCOPE, job_run_id=LIVE_JOB_RUN)
    _life(rig, {LIVE_JOB_RUN: "RUNNING"})
    _started(_generate(rig), rig, other)
    assert rig.ws.get_run_ids == []


@pytest.mark.parametrize("status", ["succeeded", "partial", "failed", "cancelled"])
def test_wi_m3g_19_a_finished_row_doesnt_block(rig, status):  # noqa: F811
    rig.saved_plan()
    done = _seed(rig, status=status, job_run_id=LIVE_JOB_RUN)
    _life(rig, {LIVE_JOB_RUN: "RUNNING"})
    _started(_generate(rig), rig, done)
    assert rig.ws.get_run_ids == []


def test_wi_m3g_19_a_second_start_after_the_first_is_refused(rig):  # noqa: F811
    rig.saved_plan()
    first = _generate(rig)
    assert first.status_code == 202
    _life(rig, {987654321: "RUNNING"})
    second = _generate(rig)
    assert second.status_code == 409 and second.json() == RUNNING
    assert [r["generate_run_id"] for r in rig.generate_rows()] == [first.json()["generate_run_id"]]
    assert len(rig.ws.run_now_calls) == 1


# ── the race: a live row appears between the insert and the read-back ─────────────────

def _race(rig, **other):  # noqa: F811
    """Another start's row lands right after this start's insert."""
    real = scopes._insert_generate_row
    landed: list[dict] = []

    def insert(settings, row):
        real(settings, row)
        landed.append(_seed(rig, **other))

    rig.monkeypatch.setattr(scopes, "_insert_generate_row", insert)
    return landed


def test_wi_m3g_19_a_race_cancels_the_own_row_and_never_calls_run_now(rig):  # noqa: F811
    rig.saved_plan()
    landed = _race(rig)
    response = _generate(rig)
    assert response.status_code == 409 and response.json() == RUNNING
    assert rig.ws.run_now_calls == []
    (other,) = landed
    rows = {r["generate_run_id"]: r for r in rig.generate_rows()}
    # the other start's row is untouched (compared on the keys it wrote: the table's late columns read as they are)
    assert {k: v for k, v in rows.pop(other["generate_run_id"]).items() if k in other} == other
    (own,) = rows.values()
    assert (own["status"], own["job_run_id"], own["error"]) == ("cancelled", None, None)
    assert own["finished_at"] is not None


def test_wi_m3g_19_a_stale_row_landing_in_the_race_doesnt_block(rig):  # noqa: F811
    rig.saved_plan()
    landed = _race(rig, age=timedelta(minutes=16))
    _started(_generate(rig), rig, *landed)


def test_wi_m3g_19_a_failed_cancel_still_refuses(rig, caplog):  # noqa: F811
    rig.saved_plan()
    _race(rig)
    real = scopes._live_update

    def live_update(settings, generate_run_id, sets, params):
        if "cancelled" in sets:
            raise RuntimeError("cancel refused " + generate_run_id)
        return real(settings, generate_run_id, sets, params)

    rig.monkeypatch.setattr(scopes, "_live_update", live_update)
    with caplog.at_level(logging.DEBUG):
        response = _generate(rig)
    assert response.status_code == 409 and response.json() == RUNNING
    assert rig.ws.run_now_calls == []
    assert "cancel refused" not in caplog.text and "RuntimeError" in caplog.text


@pytest.mark.parametrize("order", ["read_backs_together", "one_start_then_the_other"])
def test_wi_m3g_19_two_interleaved_starts_call_run_now_at_most_once(rig, order):  # noqa: F811
    """Batch 5 review P3-6: two real start_generate calls on one scope, through the rig's store.
    Both read before either inserts and both insert before either reads back. Then either both
    read back before either cancels, or one finishes its start before the other reads back."""
    rig.saved_plan()
    settings = load_settings()
    checked, inserted, read_back = (threading.Barrier(2, timeout=10) for _ in range(3))
    first_cancelled = threading.Event()
    first_reader: list[str] = []
    turn = threading.Lock()
    real_insert, real_held, real_cancel = scopes._insert_generate_row, scopes._held, scopes._cancel_own

    def insert(settings, row):
        real_insert(settings, row)
        inserted.wait()

    def held(settings, ws, scope_id, own=None):
        if own is None:
            answer = real_held(settings, ws, scope_id)
            checked.wait()
            return answer
        if order == "read_backs_together":
            answer = real_held(settings, ws, scope_id, own=own)
            read_back.wait()
            return answer
        with turn:
            first = not first_reader
            first_reader.append(own)
        if not first:
            assert first_cancelled.wait(10)
        return real_held(settings, ws, scope_id, own=own)

    def cancel_own(settings, generate_run_id):
        real_cancel(settings, generate_run_id)
        if first_reader and generate_run_id == first_reader[0]:
            first_cancelled.set()

    rig.monkeypatch.setattr(scopes, "_insert_generate_row", insert)
    rig.monkeypatch.setattr(scopes, "_held", held)
    rig.monkeypatch.setattr(scopes, "_cancel_own", cancel_own)
    outcomes: list = []

    def start():
        try:
            outcomes.append(scopes.start_generate(settings, SCOPE, 1, CALLER))
        except Exception as exc:  # noqa: BLE001 - the outcome is what the test reads
            outcomes.append(exc)

    threads = [threading.Thread(target=start) for _ in range(2)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(30)
    assert len(outcomes) == 2 and not any(t.is_alive() for t in threads)

    started = [o for o in outcomes if isinstance(o, scopes.GenerateStarted)]
    refused = [o for o in outcomes if isinstance(o, scopes.ScopeRefused)]
    assert len(started) + len(refused) == 2, outcomes
    assert all(o.code == "generate_running" for o in refused)
    assert len(rig.ws.run_now_calls) == len(started) <= 1
    rows = {r["generate_run_id"]: r for r in rig.generate_rows()}
    assert len(rows) == 2
    for s in started:
        assert (rows.pop(s.generate_run_id)["status"], s.job_run_id) == ("queued", 987654321)
    assert [r["status"] for r in rows.values()] == ["cancelled"] * len(refused)
    assert len(started) == (0 if order == "read_backs_together" else 1)


# ── a failed lock read starts nothing ────────────────────────────────────────────────

def _failing_live_read(rig, on_call: int):  # noqa: F811
    real = scopes.store._rows_or_empty
    calls = {"n": 0}

    def rows_or_empty(settings, sql, params):
        # the generate_runs live reads only: the start's asking check also reads the runs table's live rows
        if "generate_runs" in sql and "status IN ('queued', 'running')" in sql:
            calls["n"] += 1
            if calls["n"] == on_call:
                raise scopes.store.StatementError("FAILED: " + SECRET)
        return real(settings, sql, params)

    rig.monkeypatch.setattr(scopes.store, "_rows_or_empty", rows_or_empty)


def test_wi_m3g_19_a_failed_read_before_the_insert_is_502_with_no_row(rig):  # noqa: F811
    rig.saved_plan()
    _failing_live_read(rig, on_call=1)
    response = _generate(rig)
    assert response.status_code == 502 and SECRET not in response.text
    assert rig.generate_rows() == [] and rig.ws.run_now_calls == []


def test_wi_m3g_19_a_failed_read_back_cancels_the_own_row_and_is_502(rig):  # noqa: F811
    rig.saved_plan()
    _failing_live_read(rig, on_call=2)
    response = _generate(rig)
    assert response.status_code == 502 and SECRET not in response.text
    (own,) = rig.generate_rows()
    assert own["status"] == "cancelled" and rig.ws.run_now_calls == []


# ── the round-trip endpoint (generate_not_configured) ─────────────────────────────────

@pytest.mark.parametrize(("phrase", "round_trip"), [
    ("databricks-claude-sonnet-4-5", ""),                          # unset
    ("databricks-claude-sonnet-4-5", "my-round-trip-route"),       # no known family
    ("my-phrase-route", "databricks-gpt-oss-120b"),                # the phraser's unknown
    ("", "databricks-gpt-oss-120b"),                               # no phraser at all
    ("databricks-claude-sonnet-4-5", "databricks-claude-haiku-4"),  # the same family
    ("databricks-gpt-5", "databricks-gpt-oss-120b"),
])
def test_wi_m3g_19_a_round_trip_endpoint_unset_unknown_or_same_family_is_409_not_configured(
        rig, phrase, round_trip):  # noqa: F811
    rig.saved_plan()
    rig.monkeypatch.setenv("G1E_LLM_ENDPOINT", phrase)
    rig.monkeypatch.setenv("G1E_ROUND_TRIP_ENDPOINT", round_trip)
    _refused(_generate(rig), NOT_CONFIGURED, rig)
    assert "jobs.get" not in rig.ws.calls  # refused before the job is read


def test_wi_m3g_19_the_endpoint_check_reads_what_the_job_is_given(rig):  # noqa: F811
    """The families are those of the llm_endpoint and round_trip_endpoint run_now sends."""
    rig.saved_plan()
    rig.monkeypatch.setenv("G1E_LLM_ENDPOINT", "databricks-meta-llama-3-3-70b-instruct")
    rig.monkeypatch.setenv("G1E_ROUND_TRIP_ENDPOINT", "databricks-gemma-3-12b")
    assert _generate(rig).status_code == 202
    (call,) = rig.ws.run_now_calls
    assert (call["job_parameters"]["llm_endpoint"], call["job_parameters"]["round_trip_endpoint"]) == (
        "databricks-meta-llama-3-3-70b-instruct", "databricks-gemma-3-12b")


# ── the order: cost cap, then configuration, then the lock ────────────────────────────

def _over_cap(rig):  # noqa: F811
    body = {"scope_id": SCOPE, "definition": {
        "name": "Finance revenue", "domains": [],
        "assets": [{"kind": "metric_view", "ref": "main.demo.mv_revenue"}],
        "user_timezone": "Europe/London", "cost_cap": {"asks": 1, "model_calls": None}}}
    assert rig.post("/scopes", json=body).status_code == 201
    assert rig.post(f"/scopes/{SCOPE}/resolve").status_code == 200
    plan = rig.get(f"/scopes/{SCOPE}/plan").json()
    assert rig.put(f"/scopes/{SCOPE}/plan", json={"source": "default", "cells": plan["cells"]}
                   ).status_code == 200


def test_wi_m3g_19_the_timezone_comes_before_the_lock(rig):  # noqa: F811
    """A scope with no time zone is refused 422 even while another run holds the scope."""
    rig.saved_plan(user_timezone=None)
    live = _seed(rig, job_run_id=LIVE_JOB_RUN)
    _life(rig, {LIVE_JOB_RUN: "RUNNING"})
    response = _generate(rig)
    assert (response.status_code, response.json()["code"]) == (422, "user_timezone_missing")
    assert [r["generate_run_id"] for r in rig.generate_rows()] == [live["generate_run_id"]]
    assert rig.ws.run_now_calls == [] and rig.ws.get_run_ids == []


def test_wi_m3g_19_the_cost_cap_comes_before_the_configuration_and_the_lock(rig):  # noqa: F811
    _over_cap(rig)
    live = _seed(rig, job_run_id=LIVE_JOB_RUN)
    _life(rig, {LIVE_JOB_RUN: "RUNNING"})
    rig.monkeypatch.setenv("G1E_ROUND_TRIP_ENDPOINT", "")
    response = _generate(rig)
    assert response.status_code == 409 and response.json()["code"] == "over_cost_cap"
    assert [{k: r[k] for k in live} for r in rig.generate_rows()] == [live] and rig.ws.get_run_ids == []


@pytest.mark.parametrize("unset", ["G1E_GENERATE_JOB_ID", "G1E_ROUND_TRIP_ENDPOINT"])
def test_wi_m3g_19_the_configuration_comes_before_the_lock(rig, unset):  # noqa: F811
    rig.saved_plan()
    live = _seed(rig, job_run_id=LIVE_JOB_RUN)
    _life(rig, {LIVE_JOB_RUN: "RUNNING"})
    rig.monkeypatch.delenv(unset)
    _refused(_generate(rig), NOT_CONFIGURED, rig, live)
    assert rig.ws.get_run_ids == []


def test_wi_m3g_19_a_job_declaring_other_keys_comes_before_the_lock(rig):  # noqa: F811
    rig.saved_plan()
    live = _seed(rig, job_run_id=LIVE_JOB_RUN)
    _life(rig, {LIVE_JOB_RUN: "RUNNING"})
    rig.ws.job_parameters = list(scopes.GENERATE_JOB_KEYS)[:-1]
    _refused(_generate(rig), NOT_CONFIGURED, rig, live)
    assert rig.ws.get_run_ids == []
