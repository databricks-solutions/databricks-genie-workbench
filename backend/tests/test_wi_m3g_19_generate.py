"""the estimate and POST /scopes/{scope_id}/generate.

In order: a scope with no user_timezone is 422 user_timezone_missing (api 1.18), over the cost
cap is 409 over_cost_cap, then no generate job is 409 generate_not_configured, each with no row
and no run; otherwise the generate_runs row is
written, queued, before run_now, which gets exactly package/job_params.yaml 1.5's
generate_job keys, and the reply is 202 with both IDs. A failed run_now marks the row failed
with ``start: <class>`` and is 502. jobs/generate_entry.py's own reader and parser accept the row
and the parameters as written.
"""

from __future__ import annotations

import json
import logging
import uuid

from databricks.sdk.errors import PermissionDenied

from backend.services import genie_one_eval_scopes as scopes
from backend.tests._g1e_fakes import (  # noqa: F401
    CATALOG,
    SCHEMA,
    WAREHOUSE,
    contract,
    g1e,
    validate_against,
)
from backend.tests._g1e_scopes_rig import (  # noqa: F401
    CALLER,
    GENERATE_JOB_ID,
    SCOPE,
    SECRET,
    rig,
)

API = "api/openapi.yaml"


def _generate(rig, plan_version=1):  # noqa: F811
    return rig.post(f"/scopes/{SCOPE}/generate", json={"plan_version": plan_version})


# ── the estimate ────────────────────────────────────────────────────────────────────

def test_wi_m3g_19_the_estimate_is_the_engines_for_the_saved_plan(rig):  # noqa: F811
    from genie_one_eval.generate.plan import estimate
    from genie_one_eval.generate.semantics_read import read_plan_semantics

    saved = rig.saved_plan()
    response = rig.get(f"/scopes/{SCOPE}/estimate")
    assert response.status_code == 200, response.text
    row = rig.scope_rows()[-1]
    resolution = json.loads(row["resolved_assets_json"])
    expected = estimate(json.loads(row["plan_json"]), json.loads(row["definition_json"]), repeats=scopes.REPEATS,
                        resolution=resolution, semantics=read_plan_semantics(rig.ws, resolution),
                        pace=(None, None))  # api 1.44: no finished runs yet
    assert response.json() == expected
    assert (response.json()["plan_version"], response.json()["scope_version"]) == (
        saved["plan_version"], saved["scope_version"])
    validate_against(contract(API), "CostEstimate", response.json())
    assert rig.get(f"/scopes/{SCOPE}/estimate", params={"plan_version": 1}).json() == expected


def test_wi_m3g_19_an_estimate_with_no_saved_plan_or_an_unknown_one_is_404(rig):  # noqa: F811
    rig.resolved()
    assert rig.get(f"/scopes/{SCOPE}/estimate").status_code == 404
    plan = rig.get(f"/scopes/{SCOPE}/plan").json()
    assert rig.put(f"/scopes/{SCOPE}/plan", json={"source": "default", "cells": plan["cells"]}
                   ).status_code == 200
    assert rig.get(f"/scopes/{SCOPE}/estimate", params={"plan_version": 2}).status_code == 404
    assert rig.get("/scopes/nope/estimate").status_code == 404


# ── generate ───────────────────────────────────────────────────────────────────────

def _over_cap(rig, user_timezone="Europe/London"):  # noqa: F811
    """A saved plan whose estimate is over its scope's cap: the cap set to one ask."""
    body = {"scope_id": SCOPE, "definition": {
        "name": "Finance revenue", "domains": [],
        "assets": [{"kind": "metric_view", "ref": "main.demo.mv_revenue"}],
        "user_timezone": user_timezone, "cost_cap": {"asks": 1, "model_calls": None}}}
    assert rig.post("/scopes", json=body).status_code == 201
    assert rig.post(f"/scopes/{SCOPE}/resolve").status_code == 200
    plan = rig.get(f"/scopes/{SCOPE}/plan").json()
    assert rig.put(f"/scopes/{SCOPE}/plan", json={"source": "default", "cells": plan["cells"]}
                   ).status_code == 200


def test_wi_m3g_19_over_the_cost_cap_is_409_over_cost_cap_with_no_row_and_no_run(rig):  # noqa: F811
    from genie_one_eval.generate.plan import estimate
    from genie_one_eval.generate.semantics_read import read_plan_semantics

    _over_cap(rig)
    rig.monkeypatch.delenv("G1E_GENERATE_JOB_ID")
    response = _generate(rig)
    assert response.status_code == 409
    row = rig.scope_rows()[-1]
    resolution = json.loads(row["resolved_assets_json"])
    est = estimate(json.loads(row["plan_json"]), json.loads(row["definition_json"]), repeats=scopes.REPEATS,
                   resolution=resolution, semantics=read_plan_semantics(rig.ws, resolution))
    assert est["over_cap"] is True
    assert response.json() == {
        "detail": "This plan's estimate is over the scope's cost cap", "code": "over_cost_cap",
        "asks": est["asks"], "model_calls": sum(est["model_calls"].values()),
        "cost_cap": {"asks": 1, "model_calls": None}}
    assert rig.generate_rows() == []
    assert rig.ws.run_now_calls == [] and "jobs.get" not in rig.ws.calls


NO_TIMEZONE = {"detail": "This scope has no time zone to pin its dates to", "code": "user_timezone_missing",
               "field": "definition.user_timezone"}


def test_wi_m3g_19_a_scope_with_no_timezone_is_422_user_timezone_missing_with_no_row(rig):  # noqa: F811
    rig.saved_plan(user_timezone=None)
    response = _generate(rig)
    assert response.status_code == 422
    assert response.json() == NO_TIMEZONE
    validate_against(contract(API), "ScopeErrorResponse", response.json())
    assert rig.generate_rows() == []
    assert rig.ws.run_now_calls == [] and "jobs.get" not in rig.ws.calls


def test_wi_m3g_19_the_timezone_is_checked_before_the_cost_cap_and_the_configuration(rig):  # noqa: F811
    _over_cap(rig, user_timezone=None)
    rig.monkeypatch.delenv("G1E_GENERATE_JOB_ID")
    response = _generate(rig)
    assert (response.status_code, response.json()) == (422, NO_TIMEZONE)
    assert rig.generate_rows() == [] and rig.ws.run_now_calls == []


def test_wi_m3g_19_the_timezone_refusal_is_on_the_routes_documented_422():
    doc = contract(API)
    op = doc["paths"]["/api/genie-one-eval/scopes/{scope_id}/generate"]["post"]
    assert "user_timezone_missing" in json.dumps(op["responses"]["422"])
    assert "user_timezone_missing" in doc["components"]["schemas"]["ScopeErrorResponse"]["properties"]["code"]["enum"]


def test_wi_m3g_19_no_generate_job_is_409_generate_not_configured_with_no_row(rig):  # noqa: F811
    rig.saved_plan()
    rig.monkeypatch.delenv("G1E_GENERATE_JOB_ID")
    response = _generate(rig)
    assert response.status_code == 409
    assert response.json() == {"detail": "Benchmark generation isn't set up in this deployment",
                               "code": "generate_not_configured"}
    assert rig.generate_rows() == [] and rig.ws.run_now_calls == []


def test_wi_m3g_19_a_job_that_declares_other_parameters_is_409_with_no_row(rig):  # noqa: F811
    rig.saved_plan()
    for declared in (list(scopes.GENERATE_JOB_KEYS)[:-1], [*scopes.GENERATE_JOB_KEYS, "extra"]):
        rig.ws.job_parameters = declared
        response = _generate(rig)
        assert response.status_code == 409 and response.json()["code"] == "generate_not_configured"
    assert rig.generate_rows() == [] and rig.ws.run_now_calls == []


def test_wi_m3g_19_an_unreadable_job_is_502_with_no_row(rig):  # noqa: F811
    rig.saved_plan()
    rig.ws.deny.add("job_get")
    response = _generate(rig)
    assert response.status_code == 502
    assert response.json() == {"detail": "Starting the generate job failed: OSError"}
    assert rig.generate_rows() == [] and rig.ws.run_now_calls == []


def test_wi_m3g_19_the_row_is_written_queued_before_run_now_with_the_exact_keys(rig):  # noqa: F811
    saved = rig.saved_plan()
    # SU-1 (b): the default asking group's starting row is written by its first read (app.yaml's value, once). Seed it,
    # so the order below holds only the generate run's own writes.
    rig.warehouse.create_contract_tables("app_settings")
    rig.warehouse.insert("app_settings", setting_key="default_asking_group", value="ask-group", reads="ask-group",
                         source="app_yaml", set_by="app.yaml", set_at="2026-12-01T00:00:00+00:00")
    rig.monkeypatch.setenv("G1E_LLM_ENDPOINT", "phrase-claude-route")
    rig.monkeypatch.setenv("G1E_ROUND_TRIP_ENDPOINT", "round-trip-gpt-route")
    rig.monkeypatch.setenv("G1E_EXPERIMENT_FOLDER", "/Workspace/Shared/g1e")
    order: list[str] = []
    rig.ws.events = order
    rig.warehouse.events = order
    at_run_now: list[list[dict]] = []
    real_run_now = rig.ws._jobs_run_now

    def run_now(job_id, **kwargs):
        at_run_now.append(rig.generate_rows())
        return real_run_now(job_id, **kwargs)

    rig.ws._jobs_run_now = run_now
    response = _generate(rig)
    assert response.status_code == 202, response.text
    body = response.json()
    assert set(body) == {"generate_run_id", "job_run_id", "job_run_url"} and body["job_run_id"] == 987654321
    assert uuid.UUID(body["generate_run_id"]).version == 4
    assert [e for e in order if e in ("sql:INSERT", "run_now", "sql:UPDATE")] == ["sql:INSERT", "run_now", "sql:UPDATE"]
    assert [len(rows) for rows in at_run_now] == [1]
    queued = at_run_now[0][0]
    assert (queued["generate_run_id"], queued["status"], queued["phase"], queued["job_run_id"],
            queued["benchmark_version"]) == (body["generate_run_id"], "queued", None, None, None)
    (call,) = rig.ws.run_now_calls
    assert call["job_id"] == GENERATE_JOB_ID
    assert call.get("idempotency_token") == body["generate_run_id"]
    assert call["job_parameters"] == {
        "generate_run_id": body["generate_run_id"], "catalog": CATALOG, "schema": SCHEMA,
        "scope_id": SCOPE, "scope_version": str(saved["scope_version"]),
        "plan_version": str(saved["plan_version"]), "warehouse_id": WAREHOUSE,
        "llm_endpoint": "phrase-claude-route", "round_trip_endpoint": "round-trip-gpt-route",
        "experiment_folder": "/Workspace/Shared/g1e",
        "holdout_seed": "0", "holdout_share": "0.2"}
    (row,) = rig.generate_rows()
    assert row == {
        "generate_run_id": body["generate_run_id"], "scope_id": SCOPE,
        "scope_version": saved["scope_version"], "plan_version": saved["plan_version"],
        "benchmark_version": None, "status": "queued", "phase": None, "triggered_by": CALLER,
        "job_run_id": 987654321, "summary_json": None, "started_at": row["started_at"],
        "finished_at": None, "error": None, "kind": None,  # uc 1.51: kind null, a generate run
        # uc 1.59: the plan it started from, exactly as the scopes row held it at start.
        "plan_json": json.dumps({k: v for k, v in saved.items() if k != "not_planned"}, sort_keys=True,
                                separators=(",", ":")),
        # uc 1.65: the default group the start chose, in runs' shape.
        "config_json": json.dumps({"schema_version": 1, "asking_groups": [
            {"group_name": "ask-group", "group_id": "1001", "source": "default"}]}, sort_keys=True)}
    validate_against(contract(API), "GenerateStarted", body)


# ── (AU-4 decision 1): the group the run's hand-off asks are asked as, chosen and written at start ──────────

def _config(row) -> dict:
    return json.loads(row["config_json"])


def test_adr118_a_start_with_no_last_used_group_takes_the_default_role_and_writes_it_before_run_now(rig):  # noqa: F811
    rig.saved_plan()
    at_run_now: list[list[dict]] = []
    real_run_now = rig.ws._jobs_run_now

    def run_now(job_id, **kwargs):
        at_run_now.append(rig.generate_rows())
        return real_run_now(job_id, **kwargs)

    rig.ws._jobs_run_now = run_now
    assert _generate(rig).status_code == 202
    [[queued]] = at_run_now
    assert _config(queued) == {"schema_version": 1, "asking_groups": [
        {"group_name": "ask-group", "group_id": "1001", "source": "default"}]}


def test_adr118_a_later_start_asks_as_the_last_used_group_of_the_scope(rig):  # noqa: F811
    rig.monkeypatch.setenv("G1E_DEFAULT_ASK_GROUP", "finance-analysts")
    rig.saved_plan()
    assert _generate(rig).status_code == 202
    with rig.warehouse.lock:  # the first run is over, so the scope is free for the second start
        rig.warehouse.db.execute("UPDATE generate_runs SET status = 'succeeded'")
        rig.warehouse.db.commit()
    rig.monkeypatch.setenv("G1E_DEFAULT_ASK_GROUP", "ask-group")  # the default would name another group
    assert _generate(rig).status_code == 202
    second = [r for r in rig.generate_rows() if r["status"] == "queued"]
    assert len(second) == 1
    assert _config(second[0])["asking_groups"] == [
        {"group_name": "finance-analysts", "group_id": "1001", "source": "chosen"}]


def test_adr118_a_start_with_no_group_is_409_no_asking_group_with_no_row_and_no_run(rig):  # noqa: F811
    rig.monkeypatch.delenv("G1E_DEFAULT_ASK_GROUP")
    rig.saved_plan()
    response = _generate(rig)
    assert response.status_code == 409, response.text
    body = response.json()
    assert body["code"] == "no_asking_group" and body["missing_grants"] == []
    assert "default asking group" in body["detail"]  # SU-1 (b): the setting in Setup, not the env name
    assert rig.generate_rows() == [] and rig.ws.run_now_calls == []


def test_adr118_a_group_the_person_cant_act_as_refuses_the_generate_start_with_no_row(rig, monkeypatch):  # noqa: F811
    from backend.models import GroupCheck
    from backend.services import genie_one_eval_asking as asking

    refused = GroupCheck(name="ask-group", group_id="1001", status="cannot_act", member=False,
                         you_can_act="missing", app_can_act="unknown", manager_request=None)
    monkeypatch.setattr(asking, "check_group", lambda name, **kwargs: refused)
    rig.saved_plan()
    response = _generate(rig)
    assert response.status_code == 409, response.text
    assert response.json()["code"] == "act_as_missing"
    assert response.json()["act_as"][0]["group_name"] == "ask-group"
    assert rig.generate_rows() == [] and rig.ws.run_now_calls == []


def test_wi_m3g_19_the_keys_are_package_job_params_generate_job_and_run_generates(rig):  # noqa: F811
    from genie_one_eval.jobs import generate_entry as run_generate
    from jsonschema import Draft202012Validator

    schema = contract("package/job_params.yaml")["generate_job"]["schema"]
    # job_params 1.7: generate_job declares no eval_secret_scope, and the app sends none, so
    # the app's keys are the engine's and the contract's, exactly.
    assert scopes.GENERATE_JOB_KEYS == (*run_generate.REQUIRED, *run_generate.OPTIONAL)
    assert set(scopes.GENERATE_JOB_KEYS) == set(schema["properties"])
    assert "eval_secret_scope" not in schema["properties"]
    assert scopes.HOLDOUT_DEFAULTS == {k: run_generate.DEFAULTS[k] for k in scopes.HOLDOUT_DEFAULTS}
    rig.saved_plan()
    rig.monkeypatch.setenv("G1E_EXPERIMENT_FOLDER", "/Workspace/Shared/g1e")
    assert _generate(rig).status_code == 202
    (call,) = rig.ws.run_now_calls
    assert list(Draft202012Validator(schema).iter_errors(call["job_parameters"])) == []


def test_wi_m3g_19_run_generate_accepts_the_parameters_and_the_row_as_written(rig):  # noqa: F811
    from genie_one_eval.jobs import generate_entry as run_generate
    from genie_one_eval.store.ddl import GENERATE_RUNS

    rig.saved_plan()
    rig.monkeypatch.setenv("G1E_EXPERIMENT_FOLDER", "/Workspace/Shared/g1e")
    response = _generate(rig)
    assert response.status_code == 202
    (call,) = rig.ws.run_now_calls
    params = run_generate.parse_params(call["job_parameters"])
    (row,) = rig.generate_rows()
    assert list(row) == [c.name for c in GENERATE_RUNS.columns]
    assert (row["scope_id"], row["scope_version"], row["plan_version"]) == (
        params.scope_id, params.scope_version, params.plan_version)
    assert row["status"] in ("queued", "running")


def test_wi_m3g_19_a_failed_run_now_marks_the_row_failed_with_its_class_and_is_502(rig, caplog):  # noqa: F811
    rig.saved_plan()
    rig.ws.deny.add("run_now")
    with caplog.at_level(logging.DEBUG):
        response = _generate(rig)
    assert response.status_code == 502
    assert response.json() == {"detail": "Starting the generate job failed: OSError"}
    (row,) = rig.generate_rows()
    assert (row["status"], row["error"], row["job_run_id"]) == ("failed", "start: OSError", None)
    assert row["finished_at"] is not None
    assert "run_now: permission denied" not in caplog.text


def test_wi_m3g_19_a_run_now_failure_outside_the_allow_list_is_start_other(rig, caplog):  # noqa: F811
    rig.saved_plan()

    class Strange(Exception):
        pass

    def run_now(job_id, **kwargs):
        raise Strange(SECRET)

    rig.ws._jobs_run_now = run_now
    with caplog.at_level(logging.DEBUG):
        response = _generate(rig)
    assert response.status_code == 502
    assert response.json() == {"detail": "Starting the generate job failed: other"}
    (row,) = rig.generate_rows()
    assert row["error"] == "start: other"
    assert SECRET not in caplog.text and SECRET not in response.text


def test_wi_m3g_19_generate_for_an_unknown_plan_version_is_404_with_no_row(rig):  # noqa: F811
    rig.saved_plan()
    assert _generate(rig, plan_version=7).status_code == 404
    assert rig.generate_rows() == [] and rig.ws.run_now_calls == []


def test_wi_m3g_19_start_errors_name_only_run_generates_allow_listed_classes():
    from genie_one_eval.jobs import generate_entry as run_generate

    allowed = {name for _, name in run_generate.ERROR_CLASSES}
    assert {name for _, name in scopes.ERROR_CLASSES} <= allowed
    assert scopes.error_class(PermissionDenied("x")) == "OSError"  # the SDK's errors are OSErrors
    assert scopes.error_class(PermissionError()) == "PermissionError"
    assert scopes.error_class(KeyboardInterrupt()) == "other"
