"""The Genie One Eval router's access check, config, and starting a run.

and the contract-shape step of, against a fake warehouse and
a fake Jobs API (backend/tests/_g1e_fakes.py).
"""

from __future__ import annotations

import json
import re
from types import SimpleNamespace
from typing import get_args

import pytest

from backend import models
from backend.routers import genie_one_eval as genie_one_eval_router
from backend.routers._validators import RUN_ID_PATTERN
from backend.services import genie_one_eval_identity as identity
from backend.services import genie_one_eval_jobs as jobs
from backend.tests._g1e_fakes import (  # noqa: F401 - g1e is a fixture
    ADMIN,
    CATALOG,
    JOB_ID,
    MEMBER,
    OTHER,
    QS_DIR,
    RUN_A,
    RUN_B,
    SCHEMA,
    WAREHOUSE,
    contract,
    g1e,
    validate_against,
)
from backend.tests._g1e_fakes import M1_JOB_PARAMETERS


@pytest.fixture(autouse=True)
def _m1_era_job(g1e):
    """The rig's job is the deployed one; this file's runs start on the M1-era job it was written for."""
    g1e.ws.job_parameters = list(M1_JOB_PARAMETERS)

START = {"question_set_ref": f"{QS_DIR}/finance.yaml", "repeats": 2}

PREFIX = "/api/genie-one-eval"
# A valid body for each route that takes one; every other route takes none.
BODIES = {("POST", "/runs"): START}
# A valid value for each path parameter, and the required query of the routes that have one.
PATH_VALUES = {"{run_id}": RUN_A, "{question_id}": "q-07", "{recommendation_id}": "a" * 64}
QUERIES = {"/runs/{run_id}/compare": f"?with={RUN_B}"}


def _router_routes() -> tuple[tuple[str, str, dict | None], ...]:
    """Every route the router serves, with a valid request, so a new route is gated too."""
    found = []
    for route in genie_one_eval_router.router.routes:
        template = route.path.removeprefix(PREFIX)
        path = template
        for name, value in PATH_VALUES.items():
            path = path.replace(name, value)
        for method in sorted(route.methods):
            found.append((method, path + QUERIES.get(template, ""),
                          BODIES.get((method, template))))
    return tuple(sorted(found))


ROUTES = _router_routes()


def _writes(rig) -> list[str]:
    """Warehouse statements other than reads: a refused start must send none."""
    return [s for s in rig.warehouse.statements if not s.startswith("SELECT ")]


def _call(rig, method, path, body, headers):
    return rig.client.request(method, f"/api/genie-one-eval{path}", json=body, headers=headers)


class _Tripwire:
    def __init__(self, hits, name):
        self._hits, self._name = hits, name

    def __call__(self, *args, **kwargs):
        self._hits.append(self._name)
        raise AssertionError(f"{self._name} ran before the access check")


@pytest.fixture
def tripwired(g1e):
    """Every service the routes use raises and records if touched."""
    hits: list[str] = []
    for target in (
        "backend.services.genie_one_eval_store.execute",
        "backend.services.genie_one_eval_grants.get_service_principal_client",
        "backend.services.genie_one_eval_jobs.get_service_principal_client",
        "backend.services.genie_one_eval_question_sets.get_service_principal_client",
    ):
        g1e.monkeypatch.setattr(target, _Tripwire(hits, target))
    g1e.hits = hits
    return g1e


# ── ────────────────────────────────────────────────────────────

def test_wi_m1_13_admin_start_run_writes_row_then_run_now_with_declared_params(g1e):
    events: list[str] = []
    g1e.warehouse.events = events
    g1e.ws.events = events

    response = g1e.post("/runs", json=START)

    assert response.status_code == 200, response.text
    body = response.json()
    assert re.match(RUN_ID_PATTERN, body["run_id"])
    assert body["job_run_id"] == 987654321
    # The row is written before the job starts.
    assert events.index("sql:INSERT") < events.index("run_now")

    [row] = g1e.warehouse.rows("runs")
    assert row["run_id"] == body["run_id"]
    assert row["triggered_by"] == "admin@example.com"
    assert (row["status"], row["phase"], row["eval_identity"], row["repeats"]) == (
        "queued", None, "group", 2)  # (ID-5 item 4): a new run records the kind group
    assert row["job_run_id"] == 987654321
    assert json.loads(row["config_json"])["schema_version"] == 1

    [call] = g1e.ws.run_now_calls
    assert call["job_id"] == JOB_ID
    params = call["job_parameters"]
    assert params == {
        "run_id": body["run_id"], "catalog": CATALOG, "schema": SCHEMA,
        "question_set_ref": START["question_set_ref"], "repeats": "2", "concurrency": "4",
        "warehouse_id": WAREHOUSE,  # job_params 1.6: no eval_identity
    }
    assert all(isinstance(v, str) for v in params.values())


def test_wi_m1_13_run_now_keys_are_exactly_the_job_params_contract(g1e):
    document = contract("package/job_params.yaml")
    declared = document["schema"]
    # The router sends exactly the required keys. The optional keys default to ""
    # and are sent only from, once the job declares them. 1.3's
    # clear_history defaults to "true" and goes only to a job that declares it ,
    # test_wi_m2_32); the rig's job doesn't.
    assert jobs.JOB_PARAMETER_KEYS == tuple(declared["required"])
    optional = {k: spec.get("default") for k, spec in declared["properties"].items()
                if k not in declared["required"]}
    # job_params 1.6: eval_secret_scope is retired, so the optional keys are exactly the backend's mirror.
    expected = {"llm_endpoint": "", "experiment_folder": "", "clear_history": "true"}
    mirrored = dict.fromkeys(jobs.M2_JOB_PARAMETER_KEYS, "") | jobs.CLEAR_HISTORY_JOB_DEFAULTS
    assert list(optional.items()) == list(expected.items())
    assert list(mirrored.items()) == list(expected.items())

    g1e.post("/runs", json={"question_set_ref": START["question_set_ref"]})
    [call] = g1e.ws.run_now_calls
    params = call["job_parameters"]
    assert set(params) == set(declared["required"])
    for key, spec in declared["properties"].items():
        if key not in params:
            continue
        if "pattern" in spec:
            assert re.match(spec["pattern"], params[key]), key
        if "enum" in spec:
            assert params[key] in spec["enum"], key
    assert params["repeats"] == "2"  # StartRunRequest's default


def test_wi_m1_13_start_run_creates_runs_table_with_contract_columns(g1e):
    from backend.services import genie_one_eval_jobs as jobs

    # This test starts the set twice; the first job run has ended by the second start.
    g1e.monkeypatch.setattr(jobs, "job_run_ended", lambda job_run_id: True)
    assert g1e.post("/runs", json=START).status_code == 200
    created = [s for s in g1e.warehouse.statements if s.startswith("CREATE TABLE IF NOT EXISTS runs")]
    assert len(created) == 1
    # uc 1.1 and 1.16: exactly the v1 runs columns (pinned and checked against the contract
    # in test_wi_m1_13_runs_ddl_and_upstream.py); the 1.16 columns are prepare's.
    import re

    from backend.tests.test_wi_m1_13_runs_ddl_and_upstream import V1_RUNS_COLUMNS

    match = re.fullmatch(r"CREATE TABLE IF NOT EXISTS runs \((.*)\)", created[0])
    assert match, created[0]
    assert [c.strip() for c in match.group(1).split(",")] == [
        f"{name} {kind}{'' if nullable else ' NOT NULL'}" for name, kind, nullable in V1_RUNS_COLUMNS]

    assert g1e.post("/runs", json=START).status_code == 200
    assert len([s for s in g1e.warehouse.statements if s.startswith("CREATE TABLE")]) == 1


def test_wi_m1_13_start_run_rejects_ref_outside_question_sets_volume(g1e):
    for ref in (f"{QS_DIR}/../raw/x.yaml", "/Volumes/other/genie_one_eval/question_sets/a.yaml",
                f"{QS_DIR}/finance.yml", f"{QS_DIR}/nested/a.yaml"):
        response = g1e.post("/runs", json={"question_set_ref": ref})
        assert response.status_code == 422, ref
        assert response.json()["detail"][0]["loc"] == ["body", "question_set_ref"]
    assert g1e.ws.run_now_calls == []
    assert not any(s.startswith("INSERT") for s in g1e.warehouse.statements)


def test_wi_m1_13_start_run_job_failure_marks_row_failed(g1e):
    g1e.ws.fail.add("run_now")

    response = g1e.post("/runs", json=START)

    assert response.status_code == 502
    assert "Starting the job" in response.json()["detail"]
    [row] = g1e.warehouse.rows("runs")
    assert row["status"] == "failed"
    assert row["error"] == "start: RuntimeError"  # the class, never the upstream message (D-RUNERR)
    assert row["finished_at"]


def test_wi_m1_13_repeats_below_one_is_invalid(g1e):
    response = g1e.post("/runs", json={**START, "repeats": 0})
    assert response.status_code == 422
    assert g1e.ws.run_now_calls == []


# ── ────────────────────────────────────────────────────────────

@pytest.mark.parametrize(("method", "path", "body"), ROUTES, ids=[f"{m} {p}" for m, p, _ in ROUTES])
def test_wi_m1_13_non_admin_non_group_403(tripwired, method, path, body):
    tripwired.monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", "genie-evaluators")

    response = _call(tripwired, method, path, body, OTHER)

    assert response.status_code == 403
    assert response.json() == {
        "detail": "Genie One Eval access requires a workspace admin or the configured group"}
    assert tripwired.hits == []


def test_wi_m1_13_group_member_allowed(g1e):
    g1e.monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", "Genie-Evaluators ")

    config = g1e.get("/config", headers=MEMBER)
    started = g1e.post("/runs", json=START, headers=MEMBER)

    assert config.status_code == 200
    assert config.json()["group_configured"] is True
    assert started.status_code == 200, started.text
    assert g1e.warehouse.rows("runs")[0]["triggered_by"] == "member@example.com"


@pytest.mark.parametrize("group", ["", "   "])
def test_wi_m1_13_empty_group_admins_only(g1e, group):
    g1e.monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", group)

    assert g1e.get("/config", headers=MEMBER).status_code == 403
    assert g1e.post("/runs", json=START, headers=MEMBER).status_code == 403
    admin = g1e.get("/config", headers=ADMIN)
    assert admin.status_code == 200
    assert admin.json()["group_configured"] is False


def test_wi_m1_13_group_whole_name_match(g1e):
    g1e.monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", "eval")

    def groups(value):
        return {"X-Forwarded-Groups": value, "X-Forwarded-Email": "u@example.com"}

    assert g1e.get("/config", headers=groups("eval-readers")).status_code == 403
    assert g1e.get("/config", headers=groups("users,my-eval")).status_code == 403
    assert g1e.get("/config", headers=groups("users, EVAL ")).status_code == 200


@pytest.mark.parametrize("group", ["", "genie-evaluators"])
@pytest.mark.parametrize("groups", [
    "not-admins", "admins-readonly", "workspace_admins_x", "users,not-admins", "Admins2",
])
def test_wi_m1_13_admin_is_an_exact_group_name_match(tripwired, group, groups):
    tripwired.monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", group)
    headers = {"X-Forwarded-Groups": groups, "X-Forwarded-Email": "u@example.com"}

    for method, path, body in ROUTES:
        response = _call(tripwired, method, path, body, headers)
        assert response.status_code == 403, (path, groups)
    assert tripwired.hits == []


@pytest.mark.parametrize("group", ["", "genie-evaluators"])
@pytest.mark.parametrize("groups", ["admins", "users, admins", " ADMINS ,users"])
def test_wi_m1_13_exact_admins_group_passes(g1e, group, groups):
    g1e.monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", group)
    headers = {"X-Forwarded-Groups": groups, "X-Forwarded-Email": "a@example.com"}
    assert g1e.get("/config", headers=headers).status_code == 200


def test_wi_m1_13_local_dev_modes_count_as_admin(g1e):
    g1e.monkeypatch.setenv("DEV_ADMIN", "true")
    assert g1e.get("/config", headers=OTHER).status_code == 200
    g1e.monkeypatch.delenv("DEV_ADMIN")
    g1e.monkeypatch.setenv("DEV_USER_EMAIL", "dev@example.com")
    assert g1e.get("/config", headers={}).status_code == 200
    # With a forwarded user, DEV_USER_EMAIL doesn't apply.
    assert g1e.get("/config", headers=OTHER).status_code == 403


# Inside Databricks Apps the groups header is ignored whatever it holds ,
# permissions.md §2 "When the header is trusted"; qa m1-post-apply finding 3).

def _in_apps(rig, *, me=None, directory=None):
    """Run as a deployed app. ``me`` is what the user token's current_user.me()
    returns (None: the scope is missing); ``directory`` is what the SCIM lookup
    returns (None: it fails)."""
    rig.monkeypatch.setenv("DATABRICKS_APP_NAME", "genie-workbench")

    def obo():
        if me is None:
            raise PermissionError("iam.current-user:read not granted")
        return SimpleNamespace(current_user=SimpleNamespace(me=lambda: me))

    def sp():
        if directory is None:
            raise RuntimeError("directory lookup failed")
        return SimpleNamespace(users=SimpleNamespace(list=lambda **_: iter(directory)))

    rig.monkeypatch.setattr(identity, "get_workspace_client", obo)
    rig.monkeypatch.setattr(identity, "get_service_principal_client", sp)


def _user(name, *groups):
    return SimpleNamespace(user_name=name, groups=[SimpleNamespace(display=g) for g in groups])


FORGED = {"X-Forwarded-Groups": "admins, genie-evaluators", "X-Forwarded-Email": "other@example.com"}


@pytest.mark.parametrize("directory", [None, [_user("other@example.com", "users")]],
                         ids=["lookups-fail", "directory-says-users"])
def test_wi_m1_13_in_apps_forged_groups_header_403(tripwired, directory):
    tripwired.monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", "genie-evaluators")
    _in_apps(tripwired, directory=directory)

    for method, path, body in ROUTES:
        response = _call(tripwired, method, path, body, FORGED)
        assert response.status_code == 403, (method, path)
    assert tripwired.hits == []


@pytest.mark.parametrize("source", ["user-token", "directory"])
def test_wi_m1_13_in_apps_admin_without_header_passes(g1e, source):
    admin = _user("admin@example.com", "admins", "users")
    if source == "user-token":
        _in_apps(g1e, me=admin)
    else:
        _in_apps(g1e, me=_user("app-sp-id"), directory=[admin])
    headers = {"X-Forwarded-Email": "admin@example.com", "X-Forwarded-User": "123"}

    assert g1e.get("/config", headers=headers).status_code == 200
    started = g1e.post("/runs", json=START, headers=headers)
    assert started.status_code == 200, started.text


def test_wi_m1_13_outside_apps_groups_header_still_works(g1e):
    g1e.monkeypatch.setenv("DATABRICKS_WORKSPACE_ID", "1234567890")  # dev sessions and CI set it
    assert g1e.get("/config", headers=FORGED).status_code == 200
    g1e.monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", "genie-evaluators")
    member = {"X-Forwarded-Groups": "genie-evaluators", "X-Forwarded-Email": "m@example.com"}
    assert g1e.get("/config", headers=member).status_code == 200


def test_wi_m1_13_in_apps_dev_user_email_without_forwarded_user_is_not_admin(g1e):
    _in_apps(g1e)
    g1e.monkeypatch.setenv("DEV_USER_EMAIL", "dev@example.com")
    assert g1e.get("/config", headers={}).status_code == 403
    # DEV_ADMIN is an app.yaml setting, not client input, so it still applies.
    g1e.monkeypatch.setenv("DEV_ADMIN", "true")
    assert g1e.get("/config", headers={}).status_code == 200


# ── ────────────────────────────────────────────────────────────

@pytest.mark.parametrize("flag", [None, "false", "1", ""])
@pytest.mark.parametrize(("method", "path", "body"), ROUTES + (("GET", "/runs/not-a-uuid", None),),
                         ids=[f"{m} {p}" for m, p, _ in ROUTES] + ["GET malformed run_id"])
def test_wi_m1_13_flag_off_404(tripwired, method, path, body, flag):
    if flag is None:
        tripwired.monkeypatch.delenv("GENIE_ONE_EVAL_ENABLED")
    else:
        tripwired.monkeypatch.setenv("GENIE_ONE_EVAL_ENABLED", flag)

    response = _call(tripwired, method, path, body, ADMIN)

    assert response.status_code == 404
    assert response.json() == {"detail": "Not Found"}
    assert tripwired.hits == []


def test_wi_m1_13_flag_off_routes_are_the_router_routes():
    served = {(m, r.path.removeprefix(PREFIX))
              for r in genie_one_eval_router.router.routes for m in r.methods}

    def template(path):
        path = path.split("?", 1)[0]
        for name, value in PATH_VALUES.items():
            path = path.replace(value, name)
        return path

    assert {(m, template(p)) for m, p, _ in ROUTES} == served
    assert {("GET", "/config"), ("GET", "/question-sets"), ("GET", "/runs"), ("POST", "/runs"),
            ("GET", "/runs/{run_id}"), ("GET", "/runs/{run_id}/progress")} < served
    # api 1.86: Chat's routes (/chat/...) are served by backend/routers/genie_one_eval_chat.py, mounted beside this router.
    contracted = {(m.upper(), p.removeprefix(PREFIX))
                  for p, ops in contract("api/openapi.yaml")["paths"].items() for m in ops
                  if not p.startswith(PREFIX + "/chat/")}
    assert served == contracted


# ── ────────────────────────────────────────────────────────────

def test_wi_m1_13_config_reports_configured(g1e):
    body = g1e.get("/config").json()
    assert (body["enabled"], body["configured"], body["can_start"]) == (True, True, True)
    assert (body["catalog"], body["schema"], body["job_id"]) == (CATALOG, SCHEMA, JOB_ID)


@pytest.mark.parametrize(("name", "value"), [
    ("G1E_JOB_ID", None), ("G1E_JOB_ID", "__G1E_JOB_ID__"), ("G1E_JOB_ID", "abc"),
    ("GSO_CATALOG", None), ("GSO_CATALOG", "__GSO_CATALOG__"), ("G1E_SCHEMA", "bad name;"),
])
def test_wi_m1_13_config_reports_not_configured(g1e, name, value):
    if value is None:
        g1e.monkeypatch.delenv(name)
    else:
        g1e.monkeypatch.setenv(name, value)

    body = g1e.get("/config").json()

    assert body["configured"] is False
    assert body["can_start"] is False
    if name == "G1E_JOB_ID":
        assert body["job_id"] is None
    if name == "GSO_CATALOG":
        assert body["catalog"] is None


def test_wi_m1_13_schema_defaults_to_genie_one_eval(g1e):
    g1e.monkeypatch.delenv("G1E_SCHEMA")
    body = g1e.get("/config").json()
    assert (body["schema"], body["configured"]) == ("genie_one_eval", True)


# ── ────────────────────────────────────────────────────────────

def test_wi_m1_13_missing_required_access_409_and_no_run(g1e):
    g1e.ws.deny.update({"catalog", "job_permissions"})

    response = g1e.post("/runs", json=START)

    assert response.status_code == 409
    assert response.json() == {
        "detail": "Required grants are missing",
        "missing_grants": ["app_sp.catalog.use_catalog", "app_sp.job.can_manage"],
    }
    assert g1e.ws.run_now_calls == []
    assert _writes(g1e) == []  # only the checklist's read of the recorded Genie One probe


def test_wi_m1_13_not_configured_409_and_no_run(g1e):
    g1e.monkeypatch.delenv("G1E_JOB_ID")

    response = g1e.post("/runs", json=START)

    assert response.status_code == 409
    assert "app_sp.job.can_manage" in response.json()["missing_grants"]
    assert g1e.ws.run_now_calls == []
    assert _writes(g1e) == []


def test_wi_m1_13_start_run_rechecks_access_past_the_cache(g1e):
    assert g1e.get("/config").json()["can_start"] is True  # cached: all ok
    g1e.ws.deny.add("catalog")

    response = g1e.post("/runs", json=START)

    assert response.status_code == 409
    assert response.json()["missing_grants"] == ["app_sp.catalog.use_catalog"]


# ── contract shapes (step 7) ─────────────────────────────────────────────

def test_wi_m1_13_config_and_start_run_bodies_match_contract(g1e):
    openapi = contract("api/openapi.yaml")
    validate_against(openapi, "GenieOneEvalConfig", g1e.get("/config").json())
    validate_against(openapi, "StartRunResponse", g1e.post("/runs", json=START).json())
    g1e.ws.deny.add("catalog")
    validate_against(openapi, "MissingGrantsError", g1e.post("/runs", json=START).json())
    g1e.monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", "genie-evaluators")
    validate_against(openapi, "ErrorResponse", g1e.get("/config", headers=OTHER).json())
    # The contract's own examples are valid request and response bodies for the models.
    paths = openapi["paths"]["/api/genie-one-eval/config"]["get"]["responses"]["200"]
    models.GenieOneEvalConfig.model_validate(paths["content"]["application/json"]["example"])
    request = openapi["paths"]["/api/genie-one-eval/runs"]["post"]["requestBody"]
    models.StartRunRequest.model_validate(request["content"]["application/json"]["example"])


def _model_enum(prop: dict) -> set | None:
    options = prop.get("anyOf", [prop])
    values = set()
    for option in options:
        if "enum" in option:
            values.update(option["enum"])
        elif "const" in option:
            values.add(option["const"])
        elif option.get("type") == "null":
            values.add(None)
        else:
            return None
    return values


def _contract_enum(prop: dict) -> set | None:
    return set(prop["enum"]) if "enum" in prop else None



def _string_enum_mirror(name: str, schema: dict) -> bool:
    """api 1.159: a top-level string enum (MapLayer) mirrors as a Literal alias with the contract's values, in order.
    True when the schema is one (and the alias matched), False when it isn't one."""
    if schema.get("type") != "string" or "enum" not in schema:
        return False
    alias = getattr(models, name, None)
    assert alias is not None, f"backend/models.py has no {name}"
    assert list(get_args(alias)) == list(schema["enum"]), name
    return True


def test_wi_m1_13_models_match_contract_schemas_field_for_field():
    schemas = contract("api/openapi.yaml")["components"]["schemas"]
    for name, schema in schemas.items():
        if _string_enum_mirror(name, schema):
            continue
        model = getattr(models, name, None)
        assert model is not None, f"backend/models.py has no {name}"
        generated = model.model_json_schema(by_alias=True, mode="serialization")
        assert set(generated["properties"]) == set(schema["properties"]), name
        required_in = model.model_json_schema(by_alias=True, mode="validation").get("required", [])
        assert set(required_in) == set(schema.get("required", [])) - {
            k for k, v in schema["properties"].items() if "default" in v}, name
        for field_name, prop in schema["properties"].items():
            expected = _contract_enum(prop)
            if expected is None:
                continue
            assert _model_enum(generated["properties"][field_name]) == expected, (name, field_name)


def test_wi_m1_13_status_literals_follow_adr_105():
    assert set(get_args(models.RunStatus)) == {
        "queued", "running", "succeeded", "partial", "failed", "cancelled"}
    assert get_args(models.RunPhase) == ("prepare", "ask", "grade", "publish")


def test_wi_m1_13_router_mounted_in_main_app():
    from backend.main import app

    mounted = {(m, r.path) for r in app.routes if hasattr(r, "methods") for m in r.methods}
    for method, path in (
        ("GET", "/api/genie-one-eval/config"), ("GET", "/api/genie-one-eval/question-sets"),
        ("GET", "/api/genie-one-eval/runs"), ("POST", "/api/genie-one-eval/runs"),
        ("GET", "/api/genie-one-eval/runs/{run_id}"),
        ("GET", "/api/genie-one-eval/runs/{run_id}/progress"),
    ):
        assert (method, path) in mounted
    openapi = contract("api/openapi.yaml")
    contracted = {
        (m.upper(), p) for p, ops in openapi["paths"].items() for m in ops
    }
    ours = {(m, p) for m, p in mounted if p.startswith("/api/genie-one-eval")}
    assert ours == contracted


# ── when Setup last checked (api 1.54) ────────────────────────

def test_wi_ux2_10_config_says_when_its_probes_started_and_the_cache_keeps_that_time(g1e):
    from datetime import UTC, datetime

    before = datetime.now(UTC)
    first = g1e.get("/config").json()["checked_at"]
    assert first is not None
    checked = datetime.fromisoformat(first)
    assert before <= checked <= datetime.now(UTC)

    assert g1e.get("/config").json()["checked_at"] == first  # served from the cache: the probe's time, not now


def test_wi_ux2_10_a_refresh_probes_again_and_moves_checked_at(g1e):
    first = g1e.get("/config").json()["checked_at"]
    again = g1e.get("/config?refresh=true").json()["checked_at"]
    assert again is not None and again > first
