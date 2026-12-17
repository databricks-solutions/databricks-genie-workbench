""", app-backend's part: the route stubs (api 1.15 and 1.16).

The scope, plan, generate, benchmark, pattern and scorecard-by-level routes
exist as stubs that return 501 until their items land. The access check comes first, before the
body is read: the flag off gives 404 and a caller outside the group 403, for every method
and any body. FastAPI's validation of path, query and body comes next, and only then
the stub, which reads nothing. GET /scopes/assets is declared before
/scopes/{scope_id}, and scope_id "assets" is reserved. The contracts are read as files.

The helpers here are shared with test_wi_m3_20_route_stubs_and_models.py (the routes).
"""

from __future__ import annotations

import pytest

from tests.contract.g1e.contract_yaml import load_yaml
from backend.tests._g1e_fakes import (  # noqa: F401 - g1e is a fixture
    ADMIN,
    CONTRACTS,
    MEMBER,
    OTHER,
    RUN_A,
    RUN_B,
    contract,
    g1e,
    validate_against,
)

PREFIX = "/api/genie-one-eval"
SCOPE = "finance-revenue"
PATH_VALUES = {
    "{scope_id}": SCOPE, "{run_id}": RUN_A, "{generate_run_id}": RUN_B,
    "{benchmark_version}": "1", "{pattern_id}": "revenue.net_revenue:aggregation",
    "{persona_id}": "finance-analyst",
    "{entry_id}": "5f0c3c9a-8f4e-4a1b-9c2d-1e2f3a4b5c6d",  # api 1.70: an owner entry (synthetic)
}
GROUP = "genie-evaluators"  # MEMBER's group

_OPENAPI = CONTRACTS / "api" / "openapi.yaml"
_DOC = load_yaml(_OPENAPI) if _OPENAPI.is_file() else {}


def m3_operations(milestone: str) -> list[tuple[str, str, dict]]:
    """(method, contract path, operation) of every route with that x-milestone."""
    return sorted((method, path, op) for path, ops in _DOC.get("paths", {}).items()
                  for method, op in ops.items()
                  if isinstance(op, dict) and op.get("x-milestone") == milestone)


def url(path: str) -> str:
    out = path.removeprefix(PREFIX)
    for name, value in PATH_VALUES.items():
        out = out.replace(name, value)
    return out


def example_body(op: dict) -> dict | None:
    body = op.get("requestBody")
    return body["content"]["application/json"]["example"] if body else None


def call(rig, method: str, path: str, op: dict, headers: dict, **kwargs):
    if "json" not in kwargs and "content" not in kwargs and op.get("requestBody"):
        kwargs["json"] = example_body(op)
    return rig.client.request(method.upper(), f"{PREFIX}{url(path)}", headers=headers, **kwargs)


def untouchable_rig(rig):
    """Every service a stub could reach records and raises if touched."""
    hits: list[str] = []

    def trip(name):
        def touched(*args, **kwargs):
            hits.append(name)
            raise AssertionError(f"{name} ran")
        return touched

    for target in (
        "backend.services.genie_one_eval_store.execute",
        "backend.services.genie_one_eval_scopes.get_service_principal_client",
        "backend.services.genie_one_eval_scopes.require_obo_workspace_client",
        "backend.services.genie_one_eval_grants.get_service_principal_client",
        "backend.services.genie_one_eval_jobs.get_service_principal_client",
        "backend.services.genie_one_eval_question_sets.get_service_principal_client",
        "backend.services.genie_one_eval_results.run_progress",
        "backend.services.genie_one_eval_results.run_detail",
    ):
        rig.monkeypatch.setattr(target, trip(target))
    rig.hits = hits
    return rig


def _schema_facts(document: dict, schema: dict) -> tuple:
    """(type, pattern, minimum, maximum, maxLength, enum, default) of a parameter schema, the
    non-null option when FastAPI writes an Optional one as anyOf."""
    options = [o for o in schema.get("anyOf", [schema]) if o.get("type") != "null"]
    (one,) = options
    enum = one.get("enum")
    return (one.get("type"), one.get("pattern"), one.get("minimum"), one.get("maximum"),
            one.get("maxLength"), tuple(enum) if enum else None, schema.get("default"))


def parameters(document: dict, op: dict) -> set[tuple]:
    out = set()
    for parameter in op.get("parameters", []):
        if "$ref" in parameter:
            parameter = document["components"]["parameters"][parameter["$ref"].rsplit("/", 1)[-1]]
        out.add((parameter["name"], parameter["in"], parameter.get("required", False),
                 _schema_facts(document, parameter["schema"])))
    return out


def success(op: dict) -> tuple[str, str | None, bool]:
    """(status code, the schema's component name, whether it's an array of it)."""
    (code,) = [c for c in op["responses"] if c.startswith("2")]
    schema = op["responses"][code]["content"]["application/json"]["schema"]
    if schema.get("type") == "array":
        return code, schema["items"]["$ref"].rsplit("/", 1)[-1], True
    return code, schema["$ref"].rsplit("/", 1)[-1], False


def body_ref(op: dict) -> str | None:
    body = op.get("requestBody")
    if not body:
        return None
    return body["content"]["application/json"]["schema"]["$ref"].rsplit("/", 1)[-1]


def assert_declares_the_contract(method: str, path: str) -> None:
    from backend.main import app

    document = contract("api/openapi.yaml")
    served = app.openapi()
    ours, theirs = served["paths"][path][method], document["paths"][path][method]
    assert parameters(served, ours) == parameters(document, theirs)
    assert set(ours["responses"]) == set(theirs["responses"])
    assert success(ours) == success(theirs)
    assert body_ref(ours) == body_ref(theirs)
    if theirs.get("requestBody"):
        assert ours["requestBody"].get("required") is True


M3G = m3_operations("M3-G")
M3G_ROUTES = [(m, p) for m, p, _ in M3G]
M3G_IDS = [f"{m} {p.removeprefix(PREFIX)}" for m, p, _ in M3G]
M3G_OPS = {(m, p): op for m, p, op in M3G}
# Filled since the stubs (and; test_wi_m3g_19_*.py and
# test_wi_m3g_17_*.py have their bodies): they keep the access checks here, but no longer
# answer 501.
FILLED = {"listScopes", "createScope", "listScopeAssets", "getScope", "saveScope",
          "resolveScope", "getScopePlan", "saveScopePlan", "planFromBrief", "getScopeEstimate",
          "startGenerate", "getGenerateRun", "getLatestGenerateRun", "listScopeBenchmarks", "listBenchmarkItems",
          "listScopePatterns", "decidePattern", "getScopeAccess",
          "listImportedQuestions"}  # Test_lane_b12_imported_questions.py
# Built since: a run's route, not a scope's, so test_wi_m3g_19's scope containment doesn't
# cover it; its access checks and bodies are test_wi_m3g_15_level_scorecard.py's.
# api 1.212: the brief proposed in the background and polled; test_w20_brief_proposal.py has their bodies.
BUILT = {"getRunScorecardByLevel", "proposePlanFromBrief", "getBriefProposal"}
STUBS = [(m, p) for m, p, op in M3G if op["operationId"] not in FILLED | BUILT]
STUB_IDS = [f"{m} {p.removeprefix(PREFIX)}" for m, p in STUBS]


@pytest.fixture
def untouchable(g1e):
    return untouchable_rig(g1e)


# ── the stubs ────────────────────────────────────────────────────

def test_wi_m3g_01_the_m3g_routes_are_served():
    from backend.routers import genie_one_eval

    contract("api/openapi.yaml")  # skips without the contracts
    served = {(method.lower(), route.path) for route in genie_one_eval.router.routes
              for method in route.methods}
    # api 1.37: getLatestGenerateRun; 1.38: listImportedQuestions; 1.41: getScopeAccess; 1.212: the brief proposal's two
    assert len(M3G_ROUTES) == 22
    assert set(M3G_ROUTES) <= served


def test_wi_m3g_01_filled_routes_are_the_f095_ones():
    """And 's two; the scorecard by level is built (BUILT); since api 1.38's imported questions are
    filled too, so no route is a stub."""
    assert STUBS == []
    assert {op["operationId"] for _, _, op in M3G} - {
        op["operationId"] for m, p, op in M3G if (m, p) in STUBS} == FILLED | BUILT


@pytest.mark.parametrize(("method", "path"), STUBS, ids=STUB_IDS)
def test_wi_m3g_01_stub_answers_501_for_an_admin(untouchable, method, path):
    response = call(untouchable, method, path, M3G_OPS[(method, path)], ADMIN)

    assert response.status_code == 501, response.text
    assert response.json() == {"detail": "Not built yet"}
    validate_against(contract("api/openapi.yaml"), "ErrorResponse", response.json())
    assert untouchable.hits == []


@pytest.mark.parametrize("flag", [None, "false", ""])
@pytest.mark.parametrize(("method", "path"), M3G_ROUTES, ids=M3G_IDS)
def test_wi_m3g_01_stub_404_with_the_flag_off(untouchable, method, path, flag):
    if flag is None:
        untouchable.monkeypatch.delenv("GENIE_ONE_EVAL_ENABLED")
    else:
        untouchable.monkeypatch.setenv("GENIE_ONE_EVAL_ENABLED", flag)

    response = call(untouchable, method, path, M3G_OPS[(method, path)], ADMIN)

    assert (response.status_code, response.json()) == (404, {"detail": "Not Found"})
    assert untouchable.hits == []


@pytest.mark.parametrize(("method", "path"), M3G_ROUTES, ids=M3G_IDS)
def test_wi_m3g_01_stub_403_outside_the_group(untouchable, method, path):
    untouchable.monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", GROUP)

    response = call(untouchable, method, path, M3G_OPS[(method, path)], OTHER)

    assert response.status_code == 403
    assert untouchable.hits == []


@pytest.mark.parametrize(("method", "path"), STUBS, ids=STUB_IDS)
def test_wi_m3g_01_a_group_member_gets_501(untouchable, method, path):
    untouchable.monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", GROUP)
    assert call(untouchable, method, path, M3G_OPS[(method, path)], MEMBER).status_code == 501


BODY_ROUTES = [(m, p) for m, p, op in M3G if op.get("requestBody")]


@pytest.mark.parametrize(("method", "path"), BODY_ROUTES,
                         ids=[f"{m} {p.removeprefix(PREFIX)}" for m, p in BODY_ROUTES])
def test_wi_m3g_01_access_comes_before_the_body_is_read(untouchable, method, path):
    """FastAPI parses JSON before it runs dependencies; the router's route class checks
    access first, so a malformed body never reveals a route the caller can't use."""
    op, malformed = M3G_OPS[(method, path)], {"content": b"{not json",
                                              "headers": {"Content-Type": "application/json"}}
    send = lambda headers: untouchable.client.request(  # noqa: E731
        method.upper(), f"{PREFIX}{url(path)}", content=malformed["content"],
        headers={**headers, **malformed["headers"]})
    untouchable.monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", GROUP)
    assert send(OTHER).status_code == 403
    assert send(ADMIN).status_code == 422
    untouchable.monkeypatch.setenv("GENIE_ONE_EVAL_ENABLED", "false")
    assert send(ADMIN).status_code == 404
    assert untouchable.hits == [] and op


@pytest.mark.parametrize(("method", "path"), M3G_ROUTES, ids=M3G_IDS)
def test_wi_m3g_01_stub_declares_the_contract_parameters_responses_and_body(method, path):
    assert_declares_the_contract(method, path)


# ── AC-04 of requirements.md: validation before 501 ──────────────────────────────

def _scopes(suffix: str = "") -> str:
    return f"/scopes{suffix}"


@pytest.mark.parametrize(("method", "target", "body"), [
    ("get", f"/scopes/Finance{''}", None),  # upper case: off the pattern
    ("get", "/scopes/-finance", None),  # must start with a letter or digit
    ("get", "/scopes/" + "a" * 65, None),
    ("get", "/scopes/finance__v1a2b3c4d", None),  # the not rule: a dataset version
    ("get", "/scopes/finance-_v1a2b3c4d/plan", None),
    ("get", "/scopes/finance__b12/benchmarks", None),  # a benchmark dataset suffix
    ("post", "/scopes/finance__b3/resolve", None),
    ("get", f"/scopes/{SCOPE}/generate/not-a-uuid", None),
    ("get", f"/scopes/{SCOPE}/benchmarks/0/items", None),
    ("get", f"/scopes/{SCOPE}/benchmarks/one/items", None),
    ("get", f"/scopes/{SCOPE}/benchmarks/1/items?holdout=maybe", None),
    ("put", f"/scopes/{SCOPE}/patterns/no-shape/decision", {"decision": "approve"}),
    ("put", f"/scopes/{SCOPE}/patterns/revenue.net:pivot/decision", {"decision": "approve"}),
    ("get", "/scopes/assets?kind=notebook", None),
    ("get", "/scopes/assets?limit=0", None),
    ("get", "/scopes/assets?limit=501", None),
    ("get", "/scopes/assets?q=" + "x" * 201, None),
    ("get", f"/scopes/{SCOPE}?version=0", None),
    ("get", f"/scopes/{SCOPE}/estimate?plan_version=0", None),
    ("get", f"/scopes/{SCOPE}/patterns?benchmark_version=0", None),
    ("get", "/runs/not-a-uuid/scorecard/by-level", None),
])
def test_wi_m3g_01_stub_validates_before_501(untouchable, method, target, body):
    response = untouchable.client.request(method.upper(), f"{PREFIX}{target}", headers=ADMIN,
                                          json=body)
    assert response.status_code == 422, (target, response.text)
    assert untouchable.hits == []


@pytest.mark.parametrize(("method", "target"), [
    ("put", "/scopes/assets"),
    ("post", "/scopes/assets/resolve"),
    ("get", "/scopes/assets/plan"),
    ("get", "/scopes/assets/benchmarks"),
    ("get", "/scopes/assets/patterns"),
    ("get", "/scopes/assets/personas"),
])
def test_wi_m3g_01_reserved_and_suffixed_scope_ids_are_422(untouchable, method, target):
    op = M3G_OPS.get((method, PREFIX + target.replace("/assets", "/{scope_id}", 1)))
    body = example_body(op) if op else None
    response = untouchable.client.request(method.upper(), f"{PREFIX}{target}", headers=ADMIN,
                                          json=body)
    assert response.status_code == 422, response.text
    assert "assets is reserved" in response.text
    assert untouchable.hits == []


@pytest.mark.parametrize("scope_id", ["finance__v1a2b3c4d", "finance--va1b2c3d4", "finance__b7",
                                      "Finance", "finance revenue", ""])
def test_wi_m3g_01_create_scope_refuses_a_bad_scope_id(untouchable, scope_id):
    body = {**example_body(M3G_OPS[("post", f"{PREFIX}/scopes")]), "scope_id": scope_id}
    assert untouchable.post("/scopes", json=body).status_code == 422
    assert untouchable.hits == []


def test_wi_m3g_01_a_suffix_that_isnt_a_version_passes():
    from backend.routers._validators import scope_id_without_version_suffix

    refused = []
    for ok in ("finance__vault", "finance-b", "finance_v1a2b3c4d", "finance__b7x"):
        try:
            scope_id_without_version_suffix(ok)
        except ValueError:
            refused.append(ok)
    assert refused == []


def test_wi_m3g_01_scope_assets_is_declared_before_scope_id(untouchable):
    from backend.routers import genie_one_eval

    order = [(route.path, sorted(route.methods)) for route in genie_one_eval.router.routes]
    assets = [i for i, entry in enumerate(order) if entry == (f"{PREFIX}/scopes/assets", ["GET"])]
    scope_routes = [i for i, (path, _) in enumerate(order)
                    if path.startswith(f"{PREFIX}/scopes/{{scope_id}}")]
    assert len(assets) == 1 and scope_routes and assets[0] < min(scope_routes)
    response = untouchable.get("/scopes/assets?kind=table&q=orders&limit=5")
    # listScopeAssets reads the tables as the app service principal; getScope with the
    # reserved scope_id would be 422 before anything is read.
    assert response.status_code == 502, response.text
    assert untouchable.hits == ["backend.services.genie_one_eval_store.execute"]


@pytest.mark.parametrize(("method", "path", "mutate"), [
    ("post", "/scopes", lambda b: {k: v for k, v in b.items() if k != "definition"}),
    # ScopeDefinitionInput is closed (additionalProperties false); CreateScopeRequest isn't.
    ("post", "/scopes", lambda b: {**b, "definition": {**b["definition"], "surprise": True}}),
    ("post", "/scopes", lambda b: {**b, "definition": {**b["definition"], "name": ""}}),
    ("post", "/scopes", lambda b: {**b, "definition": {**b["definition"], "asset_cap": 0}}),
    ("put", "/scopes/{scope_id}", lambda b: {}),
    ("put", "/scopes/{scope_id}/plan", lambda b: {**b, "source": "guessed"}),
    ("put", "/scopes/{scope_id}/plan", lambda b: {**b, "cells": "not a list"}),
    ("post", "/scopes/{scope_id}/plan/brief", lambda b: {"brief": ""}),
    ("post", "/scopes/{scope_id}/plan/brief", lambda b: {"brief": "x" * 4001}),
    ("post", "/scopes/{scope_id}/generate", lambda b: {"plan_version": 0}),
    ("post", "/scopes/{scope_id}/generate", lambda b: {}),
    ("put", "/scopes/{scope_id}/patterns/{pattern_id}/decision", lambda b: {"decision": "maybe"}),
    ("put", "/scopes/{scope_id}/patterns/{pattern_id}/decision",
     lambda b: {**b, "reason": "x" * 2001}),
])
def test_wi_m3g_01_stub_bodies_are_validated(untouchable, method, path, mutate):
    op = M3G_OPS[(method, PREFIX + path)]
    response = call(untouchable, method, PREFIX + path, op, ADMIN, json=mutate(example_body(op)))
    assert response.status_code == 422, response.text
    assert untouchable.hits == []
