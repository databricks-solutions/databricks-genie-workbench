"""History clearing in the app, api 1.9.

the setup row ``eval_identity.genie_one_api.preview``; 32.2 the
``clear_history`` opt-out on POST /runs and its 409; 32.3 ``deep_links_expired`` on RunDetail
and QuestionDetail, by the clearing principal each run records; 32.4
``conversation`` citations and ``Scorecard.earlier_conversation_answers``; 32.5 the history
reason in ``RunDetail.error``. Every case goes through the routes, on fixture rows in the
uc/genie_one_eval.yaml shapes; the engine is never imported.
"""

from __future__ import annotations

import inspect
import json

import pytest

from backend.routers import genie_one_eval as router_module
from backend.services import genie_one_eval_grants as grants
from backend.services import genie_one_eval_jobs as jobs
from backend.services import genie_one_eval_results as results
from backend.tests._g1e_fakes import (  # noqa: F401 - g1e is a fixture
    APP_ID,
    MEMBER,
    QS_DIR,
    RUN_A,
    RUN_B,
    RUN_C,
    contract,
    g1e,
    validate_against,
)
from backend.tests._g1e_fakes import M1_JOB_PARAMETERS


@pytest.fixture(autouse=True)
def _m1_era_job(g1e):
    """The rig's job is the deployed one; this file's runs start on the M1-era job it was written for."""
    g1e.ws.job_parameters = list(M1_JOB_PARAMETERS)
from backend.tests._g1e_m2_fixtures import OBSERVATION_M2, insert_run, insert_score, seed_run_a

PREVIEW = "eval_identity.genie_one_api.preview"
START = {"question_set_ref": f"{QS_DIR}/finance.yaml"}
REFUSED = ("This deployment can't start a run without clearing history yet. Leave the box "
           "checked, or ask an admin to deploy the update.")
RUN_D = "44444444-4444-4444-8444-444444444444"
RUN_E = "55555555-5555-4555-8555-555555555555"
OWNER = APP_ID  # the app SP's application ID, as current_user.me() names it
OTHER_PRINCIPAL = "9f8e7d6c-5b4a-4392-8170-6f5e4d3c2b1a"


def _history(status="cleared", reason=None, *, principal=OWNER, deleted=4,
             guard_at="2026-10-30T12:00:00.000Z", **extra) -> dict:
    record = {"status": status, "reason": reason, "deleted": deleted, "kept_recent": 0,
              "guard_at": guard_at, "principal": principal, "blocking_run_ids": []}
    return record | extra


def _config(record) -> dict:
    return {"schema_version": 1, "preflight": {"genie_one_history": record}}


def _ok(rig, path: str, schema: str) -> dict:
    response = rig.get(path)
    assert response.status_code == 200, response.text
    body = response.json()
    validate_against(contract("api/openapi.yaml"), schema, body)
    return body


# ── the setup row ─────────────────────────────────────────────

@pytest.fixture
def runs(g1e):
    g1e.warehouse.create_runs_table()
    return g1e


def _record_run(rig, run_id, started_at, record=None, *, raw=None):
    config = raw if raw is not None else json.dumps(_config(record))
    rig.warehouse.insert(
        "runs", run_id=run_id, question_set_ref=f"{QS_DIR}/finance.yaml", status="succeeded",
        triggered_by="admin@example.com", eval_identity="app", repeats=2, config_json=config,
        started_at=started_at)


def _preview(rig) -> dict:
    body = rig.get("/config", params={"refresh": "true"}).json()
    [row] = [g for g in body["grants"] if g["id"] == PREVIEW]
    return row


def test_wi_m2_32_preview_row_is_probed_live_and_no_run_record_decides_it(runs):
    """FX-17 (audit gap 1) amends this: the preview row is probed run-free as the app's service principal, so a run's
    recorded clearing never decides it. With no app client the live probe can't decide: unknown, never the record's ok."""
    _record_run(runs, RUN_A, "2026-10-30T10:00:00+00:00", _history())

    def no_client():
        raise RuntimeError("no workspace client")

    runs.monkeypatch.setattr(grants, "get_service_principal_client", no_client)
    assert _preview(runs)["status"] == "unknown"
    # The runs read goes through the figure source (api 1.90): interactive runs are never a figure.
    # (api 1.70 owner_sources): besides those, the cold probe's one read of the Owners setting.
    assert all(s.startswith("SELECT run_id, started_at, config_json FROM (SELECT * FROM runs "
                            "WHERE COALESCE(get_json_object(config_json, '$.mode'), '') <> 'interactive') WHERE ")
               or s.endswith("FROM scope_owner_entries ORDER BY added_at DESC, entry_id")
               # SU-1 (b): the default asking group's one setting read (genie_one_eval_default_group.group)
               or s.startswith("SELECT setting_key, value, reads, source, set_by, set_at FROM app_settings")
               for s in runs.warehouse.statements)
    # The results and router modules never call Genie One; the grants module holds only the two run-free probes.
    for module in (results, router_module):
        source = inspect.getsource(module)
        for needle in ("/api/2.0/genie", "genie_one_eval.targets", "GenieOneApi", "httpx",
                       "requests.", "urllib.request"):
            assert needle not in source, (module.__name__, needle)


# ── the opt-out ───────────────────────────────────────────────

def _declare_clear_history(rig):
    rig.ws.job_parameters.append("clear_history")


@pytest.mark.parametrize(("body", "sent"), [
    ({"clear_history": False}, "false"),
    ({"clear_history": True}, "true"),
    ({}, "true"),
])
def test_wi_m2_32_declared_job_gets_clear_history(g1e, body, sent):
    _declare_clear_history(g1e)

    response = g1e.post("/runs", json=START | body)

    assert response.status_code == 200, response.text
    [call] = g1e.ws.run_now_calls
    params = call["job_parameters"]
    assert params["clear_history"] == sent
    assert set(params) == set(jobs.JOB_PARAMETER_KEYS) | {"clear_history"}
    spec = contract("package/job_params.yaml")["schema"]["properties"]["clear_history"]
    assert sent in spec["enum"]


@pytest.mark.parametrize("body", [{"clear_history": True}, {}])
def test_wi_m2_32_undeclared_job_gets_no_clear_history_when_clearing(g1e, body):
    response = g1e.post("/runs", json=START | body)

    assert response.status_code == 200, response.text
    [call] = g1e.ws.run_now_calls
    assert set(call["job_parameters"]) == set(jobs.JOB_PARAMETER_KEYS)


def _assert_refused(rig, response):
    assert response.status_code == 409, response.text
    body = response.json()
    assert body == {"detail": REFUSED, "missing_grants": [], "code": "clear_history_not_declared"}
    validate_against(contract("api/openapi.yaml"), "MissingGrantsError", body)
    assert rig.warehouse.rows("runs") == []  # no runs row
    assert rig.ws.run_now_calls == []  # no job run
    assert not any(s.startswith(("INSERT", "CREATE")) for s in rig.warehouse.statements)


def test_wi_m2_32_opt_out_on_an_undeclared_job_is_refused(g1e):
    g1e.warehouse.create_runs_table()  # so "no runs row" reads the table, not its absence

    _assert_refused(g1e, g1e.post("/runs", json=START | {"clear_history": False}))


def test_wi_m2_32_opt_out_on_an_unreadable_job_is_refused(g1e):
    """jobs.get failing reads as "can't tell what the job declares": never an opt-out."""
    g1e.warehouse.create_runs_table()
    calls = []
    real = jobs.declared_parameters

    def unread(settings):
        calls.append(real)
        return None

    g1e.monkeypatch.setattr(jobs, "declared_parameters", unread)

    _assert_refused(g1e, g1e.post("/runs", json=START | {"clear_history": False}))
    assert calls  # the router asked, and got "unknown"


def test_wi_m2_32_missing_grants_answer_first_with_no_code(g1e):
    g1e.ws.deny.add("catalog")

    response = g1e.post("/runs", json=START | {"clear_history": False})

    assert response.status_code == 409
    body = response.json()
    assert body["missing_grants"] == ["app_sp.catalog.use_catalog"]
    assert body["detail"] == router_module.MISSING_GRANTS_DETAIL
    assert "code" not in body  # absent, never null
    validate_against(contract("api/openapi.yaml"), "MissingGrantsError", body)
    assert g1e.ws.run_now_calls == []


ADMIN_ONLY = "Only a workspace admin can start a run with history clearing off."


def _as_member(rig):
    rig.monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", "genie-evaluators")
    rig.warehouse.create_runs_table()


@pytest.mark.parametrize("setup", ["declared", "undeclared", "grants_missing"])
def test_wi_m2_32_a_non_admin_opt_out_is_403_before_either_409(g1e, setup):
    """api 1.10: a group member who isn't an admin can't opt out, whatever the job
    declares or the grants say: 403 first, no row, no job run."""
    _as_member(g1e)
    if setup == "declared":
        _declare_clear_history(g1e)
    if setup == "grants_missing":
        g1e.ws.deny.add("catalog")

    response = g1e.post("/runs", json=START | {"clear_history": False}, headers=MEMBER)

    assert response.status_code == 403, response.text
    assert response.json() == {"detail": ADMIN_ONLY}
    validate_against(contract("api/openapi.yaml"), "ErrorResponse", response.json())
    assert g1e.warehouse.rows("runs") == []
    assert g1e.ws.run_now_calls == []
    assert not any(s.startswith(("INSERT", "CREATE")) for s in g1e.warehouse.statements)


@pytest.mark.parametrize("body", [{"clear_history": True}, {}])
def test_wi_m2_32_a_non_admin_still_starts_a_clearing_run(g1e, body):
    _as_member(g1e)
    _declare_clear_history(g1e)

    response = g1e.post("/runs", json=START | body, headers=MEMBER)

    assert response.status_code == 200, response.text
    [call] = g1e.ws.run_now_calls
    assert call["job_parameters"]["clear_history"] == "true"


def test_wi_m2_32_an_admin_opt_out_still_reaches_the_job(g1e):
    g1e.monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", "genie-evaluators")
    _declare_clear_history(g1e)

    assert g1e.post("/runs", json=START | {"clear_history": False}).status_code == 200
    [call] = g1e.ws.run_now_calls
    assert call["job_parameters"]["clear_history"] == "false"


def test_wi_m2_32_config_says_whether_the_caller_is_an_admin(g1e):
    g1e.monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", "genie-evaluators")
    openapi = contract("api/openapi.yaml")

    admin = g1e.get("/config").json()
    member = g1e.get("/config", headers=MEMBER).json()

    validate_against(openapi, "GenieOneEvalConfig", member)
    assert (admin["caller_is_admin"], member["caller_is_admin"]) == (True, False)
    # A near miss on the admins group name is not an admin.
    near = g1e.get("/config", headers={**MEMBER, "X-Forwarded-Groups": "admins-lite, genie-evaluators"})
    assert near.json()["caller_is_admin"] is False


def test_wi_m2_32_clear_history_must_be_a_boolean(g1e):
    _declare_clear_history(g1e)

    for value in ("no", "", 2, None):
        assert g1e.post("/runs", json=START | {"clear_history": value}).status_code == 422, value
    assert g1e.ws.run_now_calls == []


# ── deep_links, by the clearing principal (api 1.10) ──────────

@pytest.fixture
def m2(g1e):
    g1e.warehouse.create_contract_tables()
    seed_run_a(g1e.warehouse)
    return g1e


OWN = _history(guard_at="2026-10-30T10:05:00.000Z")  # RUN_A's own clearing, before asking


def _set_run_a(rig, record=None, *, finished_at="2026-10-30T10:30:00+00:00", raw=None,
               status="succeeded"):
    config = raw if raw is not None else json.dumps(
        _config(record) if record is not None else {"schema_version": 1})
    rig.warehouse.db.execute(
        "UPDATE runs SET config_json = ?, finished_at = ?, status = ? WHERE run_id = ?",
        (config, finished_at, status, RUN_A))
    rig.warehouse.db.commit()


def _other_run(rig, run_id, record=None, *, started_at="2026-10-30T11:00:00+00:00", raw=None,
               eval_identity="app", status="succeeded"):
    insert_run(rig.warehouse, run_id, started_at=started_at, status=status,
               config=_config(record) if record is not None else None)
    rig.warehouse.db.execute("UPDATE runs SET eval_identity = ? WHERE run_id = ?",
                             (eval_identity, run_id))
    if raw is not None:
        rig.warehouse.db.execute("UPDATE runs SET config_json = ? WHERE run_id = ?", (raw, run_id))
    rig.warehouse.db.commit()


def _links(rig) -> str:
    """deep_links from both routes, which must agree, with the 1.9 boolean true exactly
    when it is expired."""
    detail = _ok(rig, f"/runs/{RUN_A}", "RunDetail")
    drawer = _ok(rig, f"/runs/{RUN_A}/questions/q3", "QuestionDetail")
    assert detail["deep_links"] == drawer["deep_links"]
    for body in (detail, drawer):
        assert body["deep_links_expired"] is (body["deep_links"] == "expired")
    return detail["deep_links"]


def test_wi_m2_32_a_later_clearing_by_the_same_principal_expires_the_links(m2):
    _set_run_a(m2, OWN)
    _other_run(m2, RUN_B, _history(guard_at="2026-10-30T11:00:05.000Z"))
    m2.warehouse.db.execute(
        "UPDATE observations SET observation = ? WHERE run_id = ? AND question_id = 'q3' AND repeat = 1",
        (json.dumps(OBSERVATION_M2), RUN_A))
    m2.warehouse.db.commit()
    before = len(m2.ws.calls)

    assert _links(m2) == "expired"
    # deep_link stays as stored; only Delta is read, never the Genie One API.
    drawer = _ok(m2, f"/runs/{RUN_A}/questions/q3", "QuestionDetail")
    assert drawer["repeats"][0]["deep_link"] == OBSERVATION_M2["deep_link"]
    assert all(c.startswith("statement") or c.startswith("jobs.") for c in m2.ws.calls[before:])


def test_wi_m2_32_links_are_live_when_every_later_record_settles_it(m2):
    _set_run_a(m2, OWN)
    _other_run(m2, RUN_B, _history("skipped", "opted_out", principal=None, deleted=0, guard_at=None))
    _other_run(m2, RUN_C, _history("not_cleared", "preview_off", deleted=0),
               started_at="2026-10-30T12:00:00+00:00")
    _other_run(m2, RUN_D, _history("not_cleared", "delete_failed", deleted=3,
                                   principal=OTHER_PRINCIPAL),  # another principal's history
               started_at="2026-10-30T13:00:00+00:00")

    assert _links(m2) == "live"


def test_wi_m2_32_links_are_live_with_no_later_run(m2):
    _set_run_a(m2, OWN)

    assert _links(m2) == "live"


def test_wi_m2_32_another_principal_clearing_never_expires_the_links(m2):
    """Ruling 1: the record of who really deleted decides, not runs.eval_identity: the same
    eval_identity with another principal leaves the links live."""
    _set_run_a(m2, OWN)
    _other_run(m2, RUN_B, _history(principal=OTHER_PRINCIPAL))

    assert _links(m2) == "live"


def test_wi_m2_32_the_same_principal_under_another_eval_identity_expires_the_links(m2):
    """moves clearing to the dedicated identity: runs.eval_identity changes, and a
    clearing by the same recorded principal still deletes this run's conversations."""
    _set_run_a(m2, OWN)
    _other_run(m2, RUN_B, _history(), eval_identity="eval_sp")

    assert _links(m2) == "expired"


def test_wi_m2_32_a_running_later_run_that_already_cleared_expires_the_links(m2):
    """The record is written once, before any ask: a clearing done is done."""
    _set_run_a(m2, OWN)
    _other_run(m2, RUN_B, _history(), status="running")

    assert _links(m2) == "expired"


def test_wi_m2_32_an_earlier_run_never_decides_the_links(m2):
    _set_run_a(m2, OWN)
    # Started before RUN_A: its record can't be read as a clearing of RUN_A's conversations.
    _other_run(m2, RUN_B, _history(guard_at="2026-10-30T11:00:00.000Z"),
               started_at="2026-10-30T09:00:00+00:00")
    _other_run(m2, RUN_C, raw="{not json", started_at="2026-10-29T09:00:00+00:00")

    assert _links(m2) == "live"


@pytest.mark.parametrize("own", [_history("not_cleared", "preview_off", deleted=0),
                                 _history("not_cleared", "delete_failed", deleted=2)])
def test_wi_m2_32_a_run_that_stopped_before_asking_has_no_links_to_expire(m2, own):
    _set_run_a(m2, own, status="failed")
    _other_run(m2, RUN_B, _history())

    assert _links(m2) == "live"


# Each case: the records can't settle it, so deep_links is unknown, never live and never
# expired, and the 1.9 boolean stays false (the three reproductions first).
NO_LATER = object()
UNSETTLED = {
    "own_record_absent": dict(own=None, later=NO_LATER),  # review r1 reproduction 1
    "own_record_absent_with_a_later_clearing": dict(own=None),
    "own_unreadable": dict(own_raw='{"preflight": ', later=NO_LATER),  # reproduction 2
    "own_opted_out": dict(own=_history("skipped", "opted_out", principal=None, deleted=0, guard_at=None)),
    "own_cleared_without_principal": dict(own=_history(principal=None), later=NO_LATER),
    "own_still_running": dict(own_status="running", finished_at=None, later=NO_LATER),
    "own_queued": dict(own_status="queued", finished_at=None, later=NO_LATER),
    "own_running_with_a_finish_time": dict(own_status="running", later=NO_LATER),  # status decides
    "own_not_finished": dict(finished_at=None),
    "later_record_absent": dict(later=None),  # reproduction 3
    "later_queued_no_record": dict(later=None, later_status="queued"),
    "later_running_opted_out": dict(later=_history("skipped", "opted_out", principal=None, deleted=0,
                                                   guard_at=None), later_status="running"),
    "later_running_not_cleared": dict(later=_history("not_cleared", "preview_off", deleted=0),
                                      later_status="running"),
    "later_run_status_unlisted": dict(later=_history(principal=OTHER_PRINCIPAL), later_status="paused"),
    "later_unreadable": dict(later_raw='{"preflight": {"genie_one_history": '),
    "later_record_not_an_object": dict(later_raw=json.dumps(_config("cleared"))),
    "later_principal_missing": dict(later=_history(principal=None)),
    "later_principal_blank": dict(later=_history(principal=" ")),
    "later_partial_delete": dict(later=_history("not_cleared", "delete_failed", deleted=3)),
    "later_partial_delete_unnamed": dict(later=_history("not_cleared", "delete_failed", deleted=3,
                                                        principal=None)),
    "later_status_unlisted": dict(later=_history("deleted")),
    "later_cleared_with_a_reason": dict(later=_history(reason="opted_out", principal=OTHER_PRINCIPAL)),
    "later_guard_before_finish": dict(later=_history(guard_at="2026-10-30T10:20:00.000Z")),
    "later_guard_at_finish": dict(later=_history(guard_at="2026-10-30T10:30:00.000Z")),
    "later_guard_missing": dict(later=_history(guard_at=None)),
    "later_guard_malformed": dict(later=_history(guard_at="yesterday")),
}


def _seed_unsettled(rig, spec):
    _set_run_a(rig, spec.get("own", OWN), raw=spec.get("own_raw"),
               finished_at=spec.get("finished_at", "2026-10-30T10:30:00+00:00"),
               status=spec.get("own_status", "succeeded"))
    later = spec.get("later", _history())
    if later is not NO_LATER:
        _other_run(rig, RUN_B, later, raw=spec.get("later_raw"),
                   status=spec.get("later_status", "succeeded"))


@pytest.mark.parametrize("case", list(UNSETTLED), ids=list(UNSETTLED))
def test_wi_m2_32_an_unsettled_record_is_unknown_never_live_or_expired(m2, case):
    _seed_unsettled(m2, UNSETTLED[case])

    assert _links(m2) == "unknown"  # and so deep_links_expired is false (in _links)


def test_wi_m2_32_an_expiry_settles_it_beside_an_unsettled_record(m2):
    _set_run_a(m2, OWN)
    _other_run(m2, RUN_B, raw="{not json")
    _other_run(m2, RUN_C, _history(), started_at="2026-10-30T12:00:00+00:00")

    assert _links(m2) == "expired"
    m2.warehouse.db.execute("DELETE FROM runs WHERE run_id = ?", (RUN_C,))
    m2.warehouse.db.commit()
    assert _links(m2) == "unknown"  # the unreadable one alone can't settle it


def test_wi_m2_32_unknown_run_is_still_404(m2):
    assert m2.get(f"/runs/{RUN_E}").status_code == 404
    assert m2.get(f"/runs/{RUN_E}/questions/q3").status_code == 404


# ── conversation citations and the earlier-conversation count ─

def test_wi_m2_32_a_conversation_citation_is_returned_on_both_routes(m2):
    url = "https://workspace.example.com/one/chat/threads/c-earlier"
    page = OBSERVATION_M2["citations"][0]
    earlier = {"kind": "conversation", "ref": "c-earlier", "label": "Earlier chat", "url": url}
    doc = {**OBSERVATION_M2, "citations": [earlier, page]}
    m2.warehouse.db.execute(
        "UPDATE observations SET observation = ? WHERE question_id = 'q3' AND repeat = 1",
        (json.dumps(doc),))
    m2.warehouse.db.commit()

    drawer = _ok(m2, f"/runs/{RUN_A}/questions/q3", "QuestionDetail")["repeats"][0]
    run = _ok(m2, f"/runs/{RUN_A}", "RunDetail")
    [q3] = [q for q in run["questions"] if q["question_id"] == "q3"]

    assert drawer["citations"] == [earlier, page]
    assert q3["repeats"][0]["citations"] == [earlier, page]
    kinds = contract("api/openapi.yaml")["components"]["schemas"]["Citation"]["properties"]["kind"]["enum"]
    assert results._CITATION_KINDS == frozenset(kinds)


def test_wi_m2_32_scorecard_counts_failing_earlier_conversation_answers(m2):
    before = _ok(m2, f"/runs/{RUN_A}/scorecard", "Scorecard")
    assert before["earlier_conversation_answers"] == 0

    insert_score(m2.warehouse, RUN_A, "q1", "earlier_conversation", "fail", repeat=1)
    insert_score(m2.warehouse, RUN_A, "q1", "earlier_conversation", "fail", repeat=2)
    insert_score(m2.warehouse, RUN_A, "q2", "earlier_conversation", "fail", repeat=1)
    insert_score(m2.warehouse, RUN_A, "q2", "earlier_conversation", "pass", repeat=2)  # a pass
    insert_score(m2.warehouse, RUN_A, "q3", "earlier_conversation", "fail", repeat=0)  # combined
    insert_score(m2.warehouse, RUN_A, "q3", "earlier_conversations", "fail", repeat=1)  # near miss
    insert_score(m2.warehouse, RUN_A, "q5", "earlier_conversation", "not_evaluable", repeat=1)
    insert_score(m2.warehouse, RUN_B, "q1", "earlier_conversation", "fail", repeat=1)  # other run

    after = _ok(m2, f"/runs/{RUN_A}/scorecard", "Scorecard")

    assert after["earlier_conversation_answers"] == 3
    # It changes no measure, no miss count.
    assert {k: v for k, v in after.items() if k != "earlier_conversation_answers"} == {
        k: v for k, v in before.items() if k != "earlier_conversation_answers"}


# ── the history reason in RunDetail.error ─────────────────────

@pytest.mark.parametrize("reason", ["preview_off", "forbidden", "run_in_progress",
                                    "delete_failed", "error"])
def test_wi_m2_32_run_detail_error_carries_the_history_reason(m2, reason):
    error = f"prepare: genie_one_history {reason}"
    m2.warehouse.db.execute("UPDATE runs SET status = 'failed', error = ? WHERE run_id = ?",
                            (error, RUN_A))
    m2.warehouse.db.commit()

    assert _ok(m2, f"/runs/{RUN_A}", "RunDetail")["error"] == error
