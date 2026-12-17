"""api 1.24: what Run in progress and Setup read.

AC-WI-UX2-09.1 to 09.3: the progress route gives what clearing did, the run's error and the newest
recorded asks. AC-WI-UX2-09.6: the config route names the rows the install doesn't use.
AC-WI-UX2-10.1 (D-RUNERR): the run's error on both routes is a named form, or its phase and class.
Fictional rows only; every SDK call is a fake.
"""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

from backend.models import RECENT_ASKS
from backend.services import genie_one_eval_grants as grants
from backend.services import genie_one_eval_results as results
from backend.tests._g1e_fakes import M1_JOB_PARAMETERS, contract, g1e, validate_against  # noqa: F401 - g1e is a fixture


@pytest.fixture(autouse=True)
def _m1_era_job(g1e):
    """The rig's job is the deployed one; this file's runs start on the M1-era job it was written for."""
    g1e.ws.job_parameters = list(M1_JOB_PARAMETERS)
from backend.tests.test_wi_m2_35_grants import m2  # noqa: F401 - m2 is a fixture
from backend.tests.test_wi_ux2_18_api import R1, add_questions, add_run, add_score, day, ux  # noqa: F401

CLEARED = {"status": "cleared", "reason": None, "deleted": 18, "kept_recent": 0, "guard_at": None,
           "principal": "app-id", "blocking_run_ids": [], "verify_attempts": 1}


def _config_json(wh, run_id: str, config: object) -> None:
    text = config if isinstance(config, str) else json.dumps(config)
    wh.db.execute("UPDATE runs SET config_json = ? WHERE run_id = ?", (text, run_id))
    wh.db.commit()


def _ask(wh, qid: str, repeat: int, minute: int, *, status: str = "completed", latency: int | None = 14000,
         asked_at: str | None = None) -> None:
    doc = {"schema_version": 1, "status": status, **({"asked_at": asked_at} if asked_at else {})}
    wh.insert("observations", run_id=R1, question_id=qid, repeat=repeat, status=status, latency_ms=latency,
              observation=json.dumps(doc), created_at=f"2026-11-01T10:{minute:02d}:00+00:00")


def _progress(rig) -> dict:
    response = rig.get(f"/runs/{R1}/progress")
    assert response.status_code == 200, response.text
    validate_against(contract("api/openapi.yaml"), "RunProgress", response.json())
    return response.json()


@pytest.fixture
def running(ux):
    add_run(ux.warehouse, R1, status="running", started=day(1))
    add_questions(ux.warehouse, R1, ["q1", "q2", "q3"])
    return ux


# ── AC-WI-UX2-09.1 / 09.3: what clearing did and how the run ended ─────────────

def test_wi_ux2_09_progress_gives_what_clearing_did_as_counts_only(running):
    _config_json(running.warehouse, R1, {"schema_version": 1, "preflight": {"genie_one_history": CLEARED}})

    assert _progress(running)["history"] == {"status": "cleared", "reason": None, "deleted": 18}


def test_wi_ux2_09_a_clearing_that_failed_gives_its_reason_and_the_run_error(running):
    _config_json(running.warehouse, R1, {"preflight": {"genie_one_history": {
        **CLEARED, "status": "not_cleared", "reason": "forbidden", "deleted": 0}}})
    running.warehouse.db.execute("UPDATE runs SET status = 'failed', error = ? WHERE run_id = ?",
                                 ("prepare: genie_one_history forbidden", R1))
    running.warehouse.db.commit()

    body = _progress(running)
    assert body["history"] == {"status": "not_cleared", "reason": "forbidden", "deleted": 0}
    assert body["error"] == "prepare: genie_one_history forbidden"


def test_wi_ux2_09_before_prepare_records_it_there_is_no_history_and_no_error(running):
    body = _progress(running)
    assert (body["history"], body["error"], body["recent"]) == (None, None, [])


@pytest.mark.parametrize("config", [
    "not json",
    ["a list"],
    {"preflight": "text"},
    {"preflight": {"genie_one_history": "text"}},
    {"preflight": {"genie_one_history": json.dumps(CLEARED)}},  # an object written as a string
    {"preflight": {"genie_one_history": {**CLEARED, "status": "wiped"}}},
    {"preflight": {"genie_one_history": {**CLEARED, "deleted": -1}}},
    {"preflight": {"genie_one_history": {**CLEARED, "deleted": "18"}}},
    {"preflight": {"genie_one_history": {**CLEARED, "deleted": True}}},
    {"preflight": {"genie_one_history": {**CLEARED, "reason": 5}}},
    {"preflight": {"genie_one_history": {**CLEARED, "status": "not_cleared", "reason": ["forbidden"]}}},
    # G-SHR-08: a reason its status doesn't allow, or one the engine never writes.
    {"preflight": {"genie_one_history": {**CLEARED, "reason": "forbidden"}}},
    {"preflight": {"genie_one_history": {**CLEARED, "reason": "opted_out"}}},
    {"preflight": {"genie_one_history": {**CLEARED, "status": "not_cleared", "deleted": 0,
                                         "reason": "PERMISSION_DENIED: user someone@example.test lacks X"}}},
    {"preflight": {"genie_one_history": {**CLEARED, "status": "not_cleared", "deleted": 0}}},  # no reason
    {"preflight": {"genie_one_history": {**CLEARED, "status": "not_cleared", "reason": "opted_out"}}},
    {"preflight": {"genie_one_history": {**CLEARED, "status": "not_cleared", "reason": "Forbidden"}}},
    {"preflight": {"genie_one_history": {"status": "skipped", "reason": None, "deleted": 0}}},
    {"preflight": {"genie_one_history": {"status": "skipped", "reason": "forbidden", "deleted": 0}}},
], ids=["not_json", "list", "preflight_text", "record_text", "record_as_string", "status", "negative",
        "count_text", "count_bool", "reason_number", "reason_list", "cleared_forbidden", "cleared_opted_out",
        "not_cleared_message", "not_cleared_no_reason", "not_cleared_opted_out", "not_cleared_case",
        "skipped_no_reason", "skipped_forbidden"])
def test_wi_ux2_09_a_record_of_the_wrong_shape_gives_no_history(running, config):
    _config_json(running.warehouse, R1, config)

    assert _progress(running)["history"] is None


@pytest.mark.parametrize(("status", "reason"), [
    ("cleared", None), ("skipped", "opted_out"),
    *[("not_cleared", r) for r in ("preview_off", "forbidden", "run_in_progress", "delete_failed", "error")],
])
def test_wi_ux2_09_every_reason_its_status_allows_is_shown(running, status, reason):
    """G-SHR-08: the allow-list refuses nothing the engine writes."""
    _config_json(running.warehouse, R1, {"preflight": {"genie_one_history": {
        **CLEARED, "status": status, "reason": reason, "deleted": 0}}})

    assert _progress(running)["history"] == {"status": status, "reason": reason, "deleted": 0}


def test_wi_ux2_09_the_clearing_reasons_mirror_the_engines():
    """G-SHR-08: each status's reasons are the engine's (``history.py`` and the pipeline's in-progress guard). ADR-118:
    skipped/opted_out is a run's from before asking groups; a group run's skipped/asking_run reads as no clearing."""
    from genie_one_eval import history, pipeline

    assert results.CLEARING_REASONS == {
        history.CLEARED: frozenset({None}), "skipped": frozenset({"opted_out"}),
        history.NOT_CLEARED: history.NOT_CLEARED_REASONS | {pipeline.RUN_IN_PROGRESS}}
    assert results._history_clearing({"status": "skipped", "reason": results.ASKING_RUN_CLEARS, "deleted": 0}) is None


def test_wi_ux2_09_a_skipped_clearing_has_no_count_to_show(running):
    _config_json(running.warehouse, R1, {"preflight": {"genie_one_history": {
        "status": "skipped", "reason": "opted_out", "deleted": 0, "kept_recent": 0}}})
    no_count = {"preflight": {"genie_one_history": {"status": "skipped", "reason": "opted_out", "deleted": None}}}

    assert _progress(running)["history"] == {"status": "skipped", "reason": "opted_out", "deleted": 0}
    _config_json(running.warehouse, R1, no_count)
    assert _progress(running)["history"] == {"status": "skipped", "reason": "opted_out", "deleted": None}


# ── AC-WI-UX2-10.1, D-RUNERR (G-SHR-01): a run's error is its named form only ───

# Built, not written out, so the push's leak scan doesn't match a fictional token.
TOKEN = "da" + "pi" + "a1b2c3d4" * 4
UPSTREAM = (f"ask: DatabricksError: PERMISSION_DENIED: User someone@example.test does not have SELECT on "
            f"table main.sales.orders. host=https://adb-0.example.test token={TOKEN}")
LEAKS = ("someone@example.test", "main.sales.orders", "example.test", TOKEN, "PERMISSION_DENIED", "SELECT")


def _set_error(wh, error: str | None) -> None:
    wh.db.execute("UPDATE runs SET status = 'failed', error = ? WHERE run_id = ?", (error, R1))
    wh.db.commit()


def _errors(rig) -> tuple[str | None, str | None]:
    response = rig.get(f"/runs/{R1}")
    assert response.status_code == 200, response.text
    validate_against(contract("api/openapi.yaml"), "RunDetail", response.json())
    return _progress(rig)["error"], response.json()["error"]


def test_wi_ux2_10_an_upstream_message_shows_as_its_phase_and_class_on_both_routes(running):
    _set_error(running.warehouse, UPSTREAM)

    progress, detail = _errors(running)

    assert progress == detail == "ask: DatabricksError"
    assert not [leak for leak in LEAKS for shown in (progress, detail) if leak in shown]


@pytest.mark.parametrize("error", [
    "prepare: genie_one_history forbidden",
    "prepare: genie_one_history run_in_progress",
    "prepare: mlflow_unavailable:dataset_import MlflowException",
    "prepare: mlflow_unavailable:run UnregisteredSnapshot",
    "prepare: genie_one_mcp missing",
    "prepare: retest version_changed",
    "prepare: benchmark_items context_unreadable",  # uc 1.32
    "prepare: single_attempt: persona scope missing",
    "ask: single_attempt: persona registry unreadable",
    "grade: single_attempt: trace repair refused",
    "publish: single_attempt: phase repair or out-of-order delivery refused",
    "ask: all 6 repeats errored",
    "grade: RuntimeError",
    "start: OSError",
    "cancel: admin@example.test",
    "cancel: admin@example.test (after ask: KeyboardInterrupt)",
    "cancel: admin@example.test (after prepare: genie_one_history forbidden)",
])
def test_wi_ux2_10_every_named_form_shows_as_written(running, error):
    _set_error(running.warehouse, error)

    assert _errors(running) == (error, error)


@pytest.mark.parametrize(("error", "shown"), [
    ("grade: KeyboardInterrupt: ", "grade: KeyboardInterrupt"),
    ("prepare: SqlError: PERMISSION_DENIED on main.sales.orders", "prepare: SqlError"),
    ("prepare: genie_one_history forbidden host=adb-0.example.test", "prepare: unrecognised"),
    ("prepare: genie_one_history wiped", "prepare: unrecognised"),
    (f"prepare: eval_identity key_missing {TOKEN}", "prepare: unrecognised"),
    ("prepare: eval_identity principal_mismatch someone@example.test", "prepare: unrecognised"),
    ("prepare: mlflow_unavailable:folder MlflowException", "prepare: unrecognised"),
    ("prepare: mlflow_unavailable:run denied for someone@example.test", "prepare: unrecognised"),
    ("prepare: retest main.sales.orders", "prepare: unrecognised"),
    ("ask: single_attempt: persona registry unreadable: main.sales.orders", "ask: unrecognised"),
    ("grade: single_attempt: trace repair refused\nadditional data", "grade: unrecognised"),
    ("ask: all six repeats errored", "ask: unrecognised"),
    (f"ask: {TOKEN}: refused", "ask: unrecognised"),
    ("start: run_now: probe transport error", "start: unrecognised"),
    ("cancel: admin@example.test (after ask: DatabricksError: PERMISSION_DENIED on main.sales.orders)",
     "cancel: admin@example.test (after ask: DatabricksError)"),
    ("cancel: User someone@example.test does not have SELECT", "cancel: unrecognised"),
    ("boom: DatabricksError", "unrecognised"),
    ("PERMISSION_DENIED: User someone@example.test", "unrecognised"),
    ("", "unrecognised"),
])
def test_wi_ux2_10_anything_else_shows_as_its_class_or_unrecognised(running, error, shown):
    _set_error(running.warehouse, error)

    assert _errors(running) == (shown, shown)


def test_wi_ux2_10_no_error_is_still_none_on_both_routes(running):
    assert _errors(running) == (None, None)


def test_wi_ux2_10_the_named_forms_mirror_the_engines_reasons():
    import genie_one_eval
    from genie_one_eval import history
    from genie_one_eval.contracts.run import PHASES
    from genie_one_eval import pipeline
    from genie_one_eval.pipeline import UNREGISTERED_SNAPSHOT

    assert results.ERROR_PHASES == PHASES
    assert set(results.HISTORY_REASONS) == history.NOT_CLEARED_REASONS | {pipeline.RUN_IN_PROGRESS}
    # The eval_identity forms (the removed eval_sp mode's credentials) are no longer named.
    assert not hasattr(results, "EVAL_IDENTITY_REASONS") and not hasattr(results, "EVAL_SECRET_KEYS")
    assert results.shown_error(f"prepare: mlflow_unavailable:run {UNREGISTERED_SNAPSHOT}").endswith(
        UNREGISTERED_SNAPSHOT)

    # Every named stop the engine writes from a literal shows as written.
    stop = re.compile(r'\b(?:PreflightError|RetestRefused)\("([^"]*)"\)')
    root = Path(genie_one_eval.__file__).parent
    literals = sorted({m for p in root.rglob("*.py") for m in stop.findall(p.read_text())})
    assert len(literals) >= 9, literals
    assert [results.shown_error(f"prepare: {s}") for s in literals] == [f"prepare: {s}" for s in literals]


# ── AC-WI-UX2-09.2: the live list ─────────────────────────────────────────────

def test_wi_ux2_09_recent_lists_recorded_asks_newest_first_with_graded_ticks(running):
    wh = running.warehouse
    _ask(wh, "q1", 1, 1)
    _ask(wh, "q2", 1, 2, status="failed", latency=None)
    _ask(wh, "q1", 2, 3, latency=22000)
    add_score(wh, R1, "q1", "pass")  # q1 has its combined verdict; q2 doesn't

    recent = [(r["question_id"], r["question"], r["repeat"], r["status"], r["latency_ms"], r["graded"])
              for r in _progress(running)["recent"]]

    assert recent == [("q1", "Question q1?", 2, "completed", 22000, True),
                      ("q2", "Question q2?", 1, "failed", None, False),
                      ("q1", "Question q1?", 1, "completed", 14000, True)]


def test_wi_ux2_09_a_repeat_verdict_alone_is_not_graded(running):
    _ask(running.warehouse, "q1", 1, 1)
    add_score(running.warehouse, R1, "q1", "pass", repeat=1)

    assert [r["graded"] for r in _progress(running)["recent"]] == [False]


def test_wi_ux2_09_recent_is_capped_and_the_counts_still_hold_every_ask(running):
    wh = running.warehouse
    add_questions(wh, R1, [f"x{i}" for i in range(RECENT_ASKS + 2)])
    for i in range(RECENT_ASKS + 2):
        _ask(wh, f"x{i}", 1, i)

    body = _progress(running)
    assert [r["question_id"] for r in body["recent"]] == [f"x{i}" for i in range(RECENT_ASKS + 1, 1, -1)]
    assert body["asks_done"] == RECENT_ASKS + 2


def _regraded(wh, qid: str, repeat: int, minute: int) -> None:
    """Grade's re-upsert (trace sync, path build, hand-off attach) re-writes created_at."""
    wh.db.execute("UPDATE observations SET created_at = ? WHERE run_id = ? AND question_id = ? AND repeat = ?",
                  (f"2026-11-01T10:{minute:02d}:00+00:00", R1, qid, repeat))
    wh.db.commit()


def test_wi_ux2_09_grading_never_reorders_the_list_or_restamps_an_ask(running):
    """Recent is ordered by, and gives, when each ask was made, as the question panel does."""
    wh = running.warehouse
    _ask(wh, "q1", 1, 1, asked_at="2026-11-01T10:01:00Z")
    _ask(wh, "q2", 1, 2, asked_at="2026-11-01T10:02:00Z")
    _regraded(wh, "q1", 1, 30)

    recent = [(r["question_id"], r["asked_at"]) for r in _progress(running)["recent"]]
    detail = running.get(f"/runs/{R1}/questions/q1").json()

    assert recent == [("q2", "2026-11-01T10:02:00Z"), ("q1", "2026-11-01T10:01:00Z")]
    assert [r["asked_at"] for r in detail["repeats"] if r["repeat"] == 1] == ["2026-11-01T10:01:00Z"]


def test_wi_ux2_09_recent_orders_by_time_not_by_the_texts_spelling(running):
    """09:02 an hour behind UTC is 10:02Z, after 10:01Z, though it sorts first as text; and
    created_at (10:00 for q2) isn't the order."""
    wh = running.warehouse
    _ask(wh, "q1", 1, 1, asked_at="2026-11-01T10:01:00Z")
    _ask(wh, "q2", 1, 0, asked_at="2026-11-01T09:02:00-01:00")
    _ask(wh, "q3", 1, 3)  # no asked_at in the document: created_at, 10:03

    assert [r["question_id"] for r in _progress(running)["recent"]] == ["q3", "q2", "q1"]


def test_wi_ux2_09_a_row_whose_numbers_the_contract_rejects_isnt_listed(running):
    """A repeat that isn't a whole number, or a negative latency, is no recorded ask."""
    wh = running.warehouse
    _ask(wh, "q1", 1, 1)
    _ask(wh, "q2", 1, 2, latency=-5)
    wh.insert("observations", run_id=R1, question_id="q3", repeat=1.9, status="completed", latency_ms=1,
              observation="{}", created_at="2026-11-01T10:03:00+00:00")

    body = _progress(running)
    assert [r["question_id"] for r in body["recent"]] == ["q1"]
    assert body["asks_done"] == 3


def test_wi_ux2_09_another_runs_asks_are_never_listed(running):
    add_run(running.warehouse, "r-other", status="running", started=day(1))
    add_questions(running.warehouse, "r-other", ["q1"])
    running.warehouse.insert("observations", run_id="r-other", question_id="q1", repeat=1, status="completed",
                             latency_ms=1, observation="{}", created_at="2026-11-01T11:00:00+00:00")

    assert _progress(running)["recent"] == []


# ── AC-WI-UX2-09.6: the rows the install doesn't use ─────────────────────────

def _config(rig) -> dict:
    response = rig.get("/config?refresh=true")
    assert response.status_code == 200, response.text
    validate_against(contract("api/openapi.yaml"), "GenieOneEvalConfig", response.json())
    return response.json()


def _split(body: dict) -> tuple[list[str], dict[str, str]]:
    return [g["id"] for g in body["grants"]], {n["id"]: n["why"] for n in body["not_used"]}


def test_wi_ux2_09_an_m2_install_uses_every_row(m2):
    # No row is marked x-not-used any more (the eval_sp trace row is removed), so none is not used
    listed, unused = _split(_config(m2))
    assert unused == {}
    assert listed == [s.id for s in grants.GRANTS]


def test_wi_ux2_09_an_m1_install_does_not_use_the_m2_rows(g1e):
    body = _config(g1e)
    listed, unused = _split(body)
    assert unused == {s.id: "m2_not_installed" for s in grants.GRANTS if s.m2_gate}
    assert sorted(listed + list(unused)) == sorted(s.id for s in grants.GRANTS)
    assert all(n["needed_for"] == list(next(s for s in grants.GRANTS if s.id == n["id"]).needed_for)
               for n in body["not_used"])


def _unknown_ids() -> dict[str, str]:
    return {s.id: "install_unknown" for s in grants.GRANTS if s.m2_gate}


def _no_app_sp_client():
    raise RuntimeError("no app SP credentials")


@pytest.mark.parametrize("unread", ["job_get_fails", "no_job_set", "no_app_sp_client"])
def test_wi_ux2_09_a_job_the_app_couldnt_read_leaves_its_m2_rows_unknown_never_settled(m2, unread):
    """G-SHR-07: not reading the job is no proof isn't installed, so its rows are
    install_unknown, never m2_not_installed; and, as before, none of them is listed or blocks Start."""
    if unread == "job_get_fails":
        m2.ws.fail.add("job_get")
    elif unread == "no_job_set":
        m2.monkeypatch.delenv("G1E_JOB_ID")
    else:
        m2.monkeypatch.setattr(grants, "get_service_principal_client", _no_app_sp_client)

    body = _config(m2)
    listed, unused = _split(body)

    assert unused == _unknown_ids()
    assert listed == [s.id for s in grants.GRANTS if not s.m2_gate]
    assert not [g for g in body["grants"] if g["id"] in unused]


def test_wi_ux2_09_an_unread_job_blocks_start_no_more_than_an_m1_install(m2):
    """G-SHR-07: the unknown rows aren't required rows of the checklist."""
    m2.ws.fail.add("job_get")
    unread = _config(m2)
    m2.ws.fail.discard("job_get")
    m2.ws.job_parameters = []

    assert unread["can_start"] is _config(m2)["can_start"] is True


def test_wi_ux2_09_the_cached_checklist_keeps_what_was_known_of_the_install(m2):
    """G-SHR-07: a read from the cache gives the install state the checklist was probed with."""
    m2.ws.fail.add("job_get")
    probed = _config(m2)
    calls = len(m2.ws.calls)
    response = m2.get("/config")
    assert response.status_code == 200, response.text

    assert m2.ws.calls[calls:] == []  # the second read was the cache's
    assert response.json()["not_used"] == probed["not_used"]
    assert {n["why"] for n in probed["not_used"]} == {"install_unknown"}


def test_wi_ux2_09_a_job_read_without_m2_parameters_is_settled_not_installed(m2):
    """G-SHR-07: a read job that doesn't declare them is the one definite answer."""
    m2.ws.job_parameters = []
    assert _split(_config(m2))[1] == {s.id: "m2_not_installed" for s in grants.GRANTS if s.m2_gate}


