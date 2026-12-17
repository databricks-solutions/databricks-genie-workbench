""", app-backend's part: the route stubs and the backend models.

The routes in design §5.3 return 501 with the flag on for an admin, 404
with the flag off, 403 for a non-admin outside the group; the persona PUT is admins only
(api 1.15 x-access), checked before the body is read., the
backend half: every response and request model mirrors api 1.15/1.16 (the field-for-field
test is test_wi_m2_28_model_mirrors_the_contract_schema_field_for_field, over every schema),
every example round-trips unchanged, and the persisted Persona and memory result fields
match the backend models. question_set 1.7: the backend validator accepts the M3
keys. The contracts are read as files; the engine isn't imported.
"""

from __future__ import annotations

import pytest
from pydantic import TypeAdapter

from backend import models
from backend.services import genie_one_eval_question_sets as question_sets
from backend.tests._g1e_fakes import (  # noqa: F401 - g1e is a fixture
    ADMIN,
    MEMBER,
    OTHER,
    contract,
    g1e,
    validate_against,
)
from backend.tests.test_wi_m2_28_genie_one_eval_m2_contracts import _property_schema, _without_omitted_nulls
from backend.tests.test_wi_m3g_01_route_stubs import (
    GROUP,
    PREFIX,
    SCOPE,
    assert_declares_the_contract,
    call,
    example_body,
    m3_operations,
    untouchable_rig,
)

M3A = m3_operations("M3-A")
M3A_ROUTES = [(m, p) for m, p, _ in M3A]
M3A_IDS = [f"{m} {p.removeprefix(PREFIX)}" for m, p, _ in M3A]
M3A_OPS = {(m, p): op for m, p, op in M3A}
PERSONA_PUT = ("put", f"{PREFIX}/scopes/{{scope_id}}/personas/{{persona_id}}")
# Filled since the stubs (test_wi_m3_21_personas.py has their bodies): they
# keep the access checks here, but no longer answer 501.
FILLED = {"listScopePersonas", "upsertScopePersona", "listPersonaSuggestions", "getRunMatrix",  # getRunMatrix:
          "getRunMemory",  # getRunMemory:, test_wi_m3_24_memory_route.py
          # The Owners read, built (test_wi_m3_22_7_owner_setting.py);
          # its add and end routes are retired
          "listScopeOwnerEntries"}
STUBS = [(m, p) for m, p, op in M3A if op["operationId"] not in FILLED]
# api 1.70: admins only, so a group member gets their 403 before the body runs (a stub).
ADMIN_ONLY_STUBS = {(m, p) for m, p, op in M3A if op.get("x-access") == "admins only" and (m, p) in STUBS}
STUB_IDS = [f"{m} {p.removeprefix(PREFIX)}" for m, p in STUBS]


@pytest.fixture
def untouchable(g1e):
    return untouchable_rig(g1e)


# ── the stubs ────────────────────────────────────────────────

def test_wi_m3_20_the_m3a_routes_are_the_design_routes():
    contract("api/openapi.yaml")  # skips without the contracts
    assert sorted(p.removeprefix(PREFIX) for _, p in M3A_ROUTES) == sorted([
        "/scopes/{scope_id}/personas", "/scopes/{scope_id}/personas/{persona_id}",
        "/scopes/{scope_id}/persona-suggestions", "/runs/{run_id}/matrix",
        "/runs/{run_id}/memory",
        # api 1.70: the Owners read; 1.156: POST /owners and its end route retired
        "/owners"])


@pytest.mark.parametrize(("method", "path"), STUBS, ids=STUB_IDS)
def test_wi_m3_20_stub_answers_501_for_an_admin(untouchable, method, path):
    response = call(untouchable, method, path, M3A_OPS[(method, path)], ADMIN)

    assert (response.status_code, response.json()) == (501, {"detail": "Not built yet"})
    assert untouchable.hits == []


@pytest.mark.parametrize("flag", [None, "false", ""])
@pytest.mark.parametrize(("method", "path"), M3A_ROUTES, ids=M3A_IDS)
def test_wi_m3_20_stub_404_with_the_flag_off(untouchable, method, path, flag):
    if flag is None:
        untouchable.monkeypatch.delenv("GENIE_ONE_EVAL_ENABLED")
    else:
        untouchable.monkeypatch.setenv("GENIE_ONE_EVAL_ENABLED", flag)

    response = call(untouchable, method, path, M3A_OPS[(method, path)], ADMIN)

    assert (response.status_code, response.json()) == (404, {"detail": "Not Found"})
    assert untouchable.hits == []


@pytest.mark.parametrize(("method", "path"), M3A_ROUTES, ids=M3A_IDS)
def test_wi_m3_20_stub_403_outside_the_group(untouchable, method, path):
    untouchable.monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", GROUP)
    assert call(untouchable, method, path, M3A_OPS[(method, path)], OTHER).status_code == 403
    assert untouchable.hits == []


@pytest.mark.parametrize(("method", "path"), STUBS, ids=STUB_IDS)
def test_wi_m3_20_a_group_member_gets_501(untouchable, method, path):
    untouchable.monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", GROUP)
    expected = 403 if (method, path) in ADMIN_ONLY_STUBS else 501  # api 1.70: admins-only stubs
    assert call(untouchable, method, path, M3A_OPS[(method, path)], MEMBER).status_code == expected


def test_q26k_no_owner_route_is_admins_only_any_more(untouchable):
    """: the app's admin-only gate for domain owners is gone with its add and
    end routes; a domain's owners change in Catalog Explorer."""
    admins_only = {op["operationId"] for (m, p), op in M3A_OPS.items() if op.get("x-access") == "admins only"}
    assert admins_only == {"upsertScopePersona"}  # personas keep theirs; no owner route has one
    untouchable.monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", GROUP)
    assert untouchable.client.post(f"{PREFIX}/owners", json={}, headers=ADMIN).status_code in (404, 405)


def test_wi_m3_20_persona_upsert_is_admins_only(untouchable):
    """A group member who isn't an admin gets the contract's 403, before the body is read:
    a malformed body or one that breaks the schema still gets 403, never 422."""
    from backend.routers.genie_one_eval import PERSONA_ADMIN_ONLY_DETAIL

    untouchable.monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", GROUP)
    target = f"{PREFIX}/scopes/{SCOPE}/personas/finance-analyst"
    op = M3A_OPS[PERSONA_PUT]
    for kwargs in ({"json": example_body(op)}, {"json": {"name": ""}},
                   {"content": b"{not json", "headers": {"Content-Type": "application/json"}}):
        headers = {**MEMBER, **kwargs.pop("headers", {})}
        response = untouchable.client.put(target, headers=headers, **kwargs)
        assert (response.status_code, response.json()) == (
            403, {"detail": PERSONA_ADMIN_ONLY_DETAIL}), kwargs
    assert PERSONA_ADMIN_ONLY_DETAIL == (
        contract("api/openapi.yaml")["paths"][PERSONA_PUT[1]]["put"]["responses"]["403"]
        ["content"]["application/json"]["example"]["detail"])
    # An admin reaches the filled route: test_wi_m3_21_upsert_stores_and_returns_...
    assert untouchable.hits == []


def test_wi_m3_20_filled_routes_are_the_f098_ones():
    assert {op["operationId"] for _, _, op in M3A} - {
        op["operationId"] for m, p, op in M3A if (m, p) in STUBS} == FILLED


def test_wi_m3_20_the_persona_put_declares_its_x_access():
    from backend.main import app

    served = app.openapi()["paths"][PERSONA_PUT[1]]["put"]
    theirs = contract("api/openapi.yaml")["paths"][PERSONA_PUT[1]]["put"]
    assert served.get("x-access") == theirs["x-access"] == "admins only"


@pytest.mark.parametrize(("target", "body"), [
    (f"/scopes/{SCOPE}/personas/base", "example"),  # reserved for the evaluation identity
    (f"/scopes/{SCOPE}/personas/Finance", "example"),
    (f"/scopes/{SCOPE}/personas/finance-analyst", {"name": "x", "role_group": "g"}),  # domains
    ("/scopes/assets/personas/finance-analyst", "example"),
    ("/runs/not-a-uuid/matrix", None),
    ("/runs/not-a-uuid/memory", None),
    ("/scopes/finance__v1a2b3c4d/persona-suggestions", None),
])
def test_wi_m3_20_stub_validates_before_501(untouchable, target, body):
    if body == "example":
        body = example_body(M3A_OPS[PERSONA_PUT])
    method = "PUT" if "/personas/" in target else "GET"
    response = untouchable.client.request(method, f"{PREFIX}{target}", headers=ADMIN, json=body)
    assert response.status_code == 422, (target, response.text)
    assert untouchable.hits == []


@pytest.mark.parametrize(("method", "path"), M3A_ROUTES, ids=M3A_IDS)
def test_wi_m3_20_stub_declares_the_contract_parameters_responses_and_body(method, path):
    assert_declares_the_contract(method, path)


# ── the models ────────────────────────────────────────────────────

def _component(ref: str) -> str:
    return ref.rsplit("/", 1)[-1]


def _refs(node, out: set[str]) -> set[str]:
    if isinstance(node, dict):
        if "$ref" in node and node["$ref"].startswith("#/components/schemas/"):
            out.add(_component(node["$ref"]))
        for value in node.values():
            _refs(value, out)
    elif isinstance(node, list):
        for value in node:
            _refs(value, out)
    return out


def test_wi_m3_20_every_m3_schema_has_a_model():
    document = contract("api/openapi.yaml")
    schemas = document["components"]["schemas"]
    reached: set[str] = set()
    for _, _, op in m3_operations("M3-G") + M3A:
        _refs({k: v for k, v in op.items() if k in ("requestBody", "responses")}, reached)
    while True:  # every schema those reach, transitively
        more = set().union(*(_refs(schemas[name], set()) for name in reached)) - reached
        if not more:
            break
        reached |= more
    assert len(reached) >= 50
    assert [name for name in sorted(reached) if not hasattr(models, name)] == []


def _m3_examples() -> list[tuple[str, str, object, bool]]:
    """(operation id, schema name, example, is a list) of every request and success
    example, 201 and 202 included."""
    out = []
    for _, _, op in m3_operations("M3-G") + M3A:
        bodies = [(f"{op['operationId']}-request", op.get("requestBody", {}).get("content", {}))]
        bodies += [(f"{op['operationId']}-{code}", response.get("content", {}))
                   for code, response in op["responses"].items() if code.startswith("2")]
        for case, content in bodies:
            body = content.get("application/json")
            if not body or "example" not in body:
                continue
            schema = body["schema"]
            ref = schema.get("$ref") or schema.get("items", {}).get("$ref")
            out.append((case, _component(ref), body["example"], schema.get("type") == "array"))
    return out


@pytest.mark.parametrize("case", _m3_examples(), ids=lambda c: c[0])
def test_wi_m3_20_m3_examples_round_trip_unchanged(case):
    _case, name, example, is_list = case
    model = getattr(models, name)
    adapter = TypeAdapter(list[model] if is_list else model)
    dumped = adapter.dump_python(adapter.validate_python(example), mode="json", by_alias=True)

    document = contract("api/openapi.yaml")
    for body in dumped if is_list else [dumped]:
        validate_against(document, name, body)
    assert _without_omitted_nulls(dumped, example, document, name) == example


def test_wi_m3_20_every_m3_success_has_an_example():
    cases = {c[0] for c in _m3_examples()}
    for _, _, op in m3_operations("M3-G") + M3A:
        (code,) = [c for c in op["responses"] if c.startswith("2")]
        assert f"{op['operationId']}-{code}" in cases, op["operationId"]


def test_wi_m3_20_m1_and_m2_bodies_read_the_new_fields_null():
    run = models.RunSummary.model_validate({
        "run_id": "11111111-1111-4111-8111-111111111111", "status": "succeeded", "phase": None,
        "question_set_ref": "/Volumes/c/s/question_sets/finance.yaml",
        "question_set_name": "finance", "question_set_version": None,
        "triggered_by": "a@example.com", "eval_identity": "app", "repeats": 2,
        "started_at": "2026-11-01T10:00:00Z", "finished_at": None, "questions_total": None,
        "questions_passed": None, "questions_evaluable": None})
    assert (run.scope_id, run.scope_version, run.benchmark_version) == (None, None, None)
    detail = models.RunDetail(run=run, error=None, job_run_url=None, asks_failed=0, questions=[])
    assert (detail.scope_id, detail.scope_version, detail.benchmark_version) == (None, None, None)
    observation = {"repeat": 1, "status": "completed", "error": None,
                   "asked_at": "2026-11-01T10:00:00Z", "latency_ms": 10, "final_answer": "x",
                   "deep_link": None, "citations": [], "query_items": [], "handoff": None,
                   "observed": True, "path": [], "missing": [], "path_reasons": [],
                   "trace_id": None, "trace_status": None, "scores": []}
    view = models.ObservationView.model_validate(observation)
    assert (view.persona, view.run_as, view.turn) == (None, None, None)
    with pytest.raises(ValueError):
        models.ObservationView.model_validate({**observation, "turn": 0})


# A persisted row's columns map to the API model's fields exactly. A JSON column
# is parsed under its name without _json; setup_status_json is `setup` (api 1.15 Persona).
PERSONA_COLUMNS = {
    "scope_id": "scope_id", "persona_id": "persona_id", "name": "name",
    "role_group": "role_group", "description": "description", "domains_json": "domains",
    "expect_defaults_json": "expect_defaults", "setup_status_json": "setup",
    "created_by": "created_by", "updated_at": "updated_at",
    "evaluation_only_confirmed_at": "evaluation_only_confirmed_at",  # uc 1.39
}
MEMORY_KEY = {"run_id"}  # the route's path, not a field of each result
_SCALAR = {"STRING": {"string"}, "INT": {"integer"}, "BIGINT": {"integer"},
           "DOUBLE": {"number"}, "BOOLEAN": {"boolean"}, "TIMESTAMP": {"string"}}


def _field_shape(model, field: str) -> tuple[set[str], bool]:
    """(the JSON types a field takes besides null, whether it takes null)."""
    prop = model.model_json_schema(mode="serialization")["properties"][field]
    options = prop.get("anyOf", [prop])
    kinds = {o.get("type") or ("object" if "$ref" in o else None) for o in options}
    return kinds - {"null"}, "null" in kinds


def _columns(table: str) -> list[dict]:
    return next(t for t in contract("uc/genie_one_eval.yaml")["tables"]
                if t["name"] == table)["columns"]


def test_wi_m3_20_persona_and_memory_models_match_the_persisted_columns():
    personas = _columns("personas")
    assert [c["name"] for c in personas] == list(PERSONA_COLUMNS)
    assert list(models.Persona.model_fields) == list(PERSONA_COLUMNS.values())
    memory = _columns("memory_results")
    # uc 1.53: the two derived fields are stored too, appended (a _json column holds its list)
    memory_rename = {c["name"]: c["name"].removesuffix("_json") for c in memory if c["name"] not in MEMORY_KEY}
    assert set(models.MemoryResult.model_fields) == set(memory_rename.values())

    for model, columns, rename in ((models.Persona, personas, PERSONA_COLUMNS),
                                   (models.MemoryResult, memory, memory_rename)):
        for column in columns:
            if column["name"] in MEMORY_KEY and model is models.MemoryResult:
                continue
            field = rename[column["name"]] if rename else column["name"]
            kinds, nullable = _field_shape(model, field)
            if not column["nullable"]:
                assert not nullable, (model.__name__, field)  # a NOT NULL column is never null
            if column["name"].endswith("_json"):
                assert kinds <= {"object", "array"}, (model.__name__, field)
            else:
                assert kinds == _SCALAR[column["type"]], (model.__name__, field, kinds)
                assert nullable == column["nullable"], (model.__name__, field)


# ── every inline object modelled exactly and closed ──────────────

INLINE = {
    "BenchmarkItem.personas{}": models.BenchmarkItemPersona,
    "BenchmarkKey.columns[]": models.BenchmarkKeyColumn,
    "CostEstimate.estimated_cost": models.EstimatedCost,
    "CostEstimate.model_calls": models.ModelCallEstimate,
    "DraftQuestion.calculation_options[]": models.CalculationOption,
    "GenerateSummary.carried": models.GenerateCarried,  # api 1.53
    "GoldenRoute.agent": models.GoldenRouteAgent,
    "GoldenRoute.cross": models.GoldenRouteCross,  # api 1.67
    "GoldenRoute.cross.parts[]": models.GoldenRouteCrossPart,
    "GoldenRoute.cross.join": models.GoldenRouteCrossJoin,
    "GoldenRoute.cross.combination": models.GoldenRouteCrossCombination,
    "GoldenRoute.corroboration": models.GoldenRouteCorroboration,
    "GoldenRoute.curated": models.GoldenRouteCurated,
    "GoldenRoute.filters[]": models.RouteFilter,
    "PlanCell.filters[]": models.PlanCellFilter,
    "NotPlannedCell.filters[]": models.PlanCellFilter,
    "PlanCell.seeds[]": models.PlanCellSeed,
    "PlanCell.weight": models.PlanCellWeight,
    "PlanCell.cross": models.PlanCellCross,  # api 1.67
    "Plan.values_unread[]": models.ValuesUnread,  # api 1.72
    "VerificationDetail.control": models.VerificationControlDetail,  # api 1.165
    "VerificationDetail.fix": models.VerificationFixDetail,
    "VerificationDetail.held_out": models.VerificationHeldOutDetail,
    "VerificationDetail.inferred": models.VerificationCountDetail,
    "VerificationDetail.repeatability": models.VerificationCountDetail,
    "Qualification.repair": models.QualificationRepair,
    "Readiness.forecast_governed_or_trusted_share": models.ReadinessForecast,
    "Readiness.forecast_certified_or_defined_share": models.ReadinessForecast,  # api 1.48
    "Resolution.error": models.ResolutionError,
    "Resolution.excluded[]": models.ExcludedAsset,
    "ResolvedAsset.certification": models.AssetCertification,
    "ResolvedAsset.included_because[]": models.InclusionReason,
    "ScopeAssetOption.certification": models.AssetCertification,  # api 1.40
    "LevelScorecard.answer_quality": models.AnswerQuality,
    "LevelScorecard.contaminated": models.Contaminated,  # api 1.61
    "LevelScorecard.held_out": models.HeldOutScore,  # api 1.61
    "LevelScorecard.coverage": models.BenchmarkCoverage,
    "LevelScorecard.review": models.ReviewSummary,
    "LevelScorecard.route_and_relay": models.RouteAndRelay,
    "LevelScorecard.safety": models.SafetySummary,
    "ReviewChatBlocks.this_run[]": models.ReviewChatLine,
    "ReviewChatBlocks.next": models.ReviewChatNext,
    "ReviewChatBlocks.next.binding": models.ReviewChatBinding,
}


def _non_null(node: dict) -> dict:
    for key in ("oneOf", "anyOf"):
        if key in node:
            (option,) = [o for o in node[key] if o.get("type") != "null"]
            return option
    kinds = node.get("type")
    if isinstance(kinds, list):
        return {**node, "type": next(k for k in kinds if k != "null")}
    return node


def _inline_objects(document: dict) -> dict[str, dict]:
    """Every object the contract writes inline, by path, the null option removed."""
    found: dict[str, dict] = {}

    def walk(node, path, top):
        node = _non_null(node)
        if "properties" in node and not top:
            found[path] = node
        for field, sub in node.get("properties", {}).items():
            walk(sub, f"{path}.{field}", False)
        if isinstance(node.get("items"), dict):
            walk(node["items"], f"{path}[]", False)
        if isinstance(node.get("additionalProperties"), dict):
            walk(node["additionalProperties"], f"{path}{{}}", False)

    for name, schema in document["components"]["schemas"].items():
        walk(schema, name, True)
    return found


def _instance(node: dict, document: dict):
    """A minimal valid value for a contract schema node."""
    node = _non_null(_property_schema(node, document))
    if node.get("$ref") == "#/components/schemas/ReviewChatDestination" and "if" in node:
        return {"kind": "answer", "label": "Compare", "question_id": "q"}
    if "$ref" in node:
        return _instance(document["components"]["schemas"][node["$ref"].rsplit("/", 1)[-1]],
                         document)
    if "enum" in node:
        return [v for v in node["enum"] if v is not None][0]
    if "const" in node:
        return node["const"]
    kind = node.get("type")
    if "properties" in node:
        return {f: _instance(p, document) for f, p in node["properties"].items()
                if f in node.get("required", [])}
    if kind == "object":
        return {}
    if kind == "array":
        size = node.get("minItems", 0)
        return [f"item-{i}" if _non_null(node.get("items", {})).get("type") == "string"
                else _instance(node["items"], document) for i in range(size)]
    if kind == "string":
        if node.get("pattern") == "^g-[0-9a-f]{16}$":
            return "g-0123abcd4567ef89"
        if node.get("pattern") == r"\S":
            return "evidence"
        assert "pattern" not in node, node  # require a valid sample for each new pattern
        return "x" * max(1, node.get("minLength", 1))
    if kind in ("integer", "number"):
        return node.get("minimum", 0)
    if kind == "boolean":
        return True
    raise AssertionError(f"no instance for {node}")


def _mutations(schema: dict, document: dict):
    """(label, the broken instance) for every way the object must be refused."""
    valid = _instance(schema, document)
    yield "unknown key", {**valid, "unexpected_key": 1}
    for field in schema.get("required", []):
        yield f"missing {field}", {k: v for k, v in valid.items() if k != field}
    for field, prop in schema["properties"].items():
        prop = _non_null(_property_schema(prop, document))
        base = {**valid, field: _instance(prop, document)}
        if "enum" in prop or "const" in prop:
            yield f"{field} outside its values", {**base, field: "not-a-listed-value"}
        if "minimum" in prop:
            yield f"{field} below its minimum", {**base, field: prop["minimum"] - 1}
        if "maximum" in prop:
            yield f"{field} above its maximum", {**base, field: prop["maximum"] + 1}
        if "minLength" in prop:
            yield f"{field} too short", {**base, field: ""}
        if "pattern" in prop:
            invalid = "  " if prop["pattern"] == r"\S" else "not-a-generated-id"
            yield f"{field} outside its pattern", {**base, field: invalid}
        if "minItems" in prop:
            yield f"{field} too few items", {**base, field: []}
        if "maxItems" in prop:
            yield f"{field} too many items", {
                **base, field: [f"item-{i}" for i in range(prop["maxItems"] + 1)]}
        if prop.get("uniqueItems"):
            yield f"{field} repeated items", {**base, field: ["same"] * max(2, prop.get("minItems", 2))}


def test_wi_m3_20_every_inline_object_has_its_model():
    assert set(_inline_objects(contract("api/openapi.yaml"))) == set(INLINE)


def _inline_cases():
    document = contract("api/openapi.yaml")
    for path, schema in sorted(_inline_objects(document).items()):
        for label, broken in _mutations(schema, document):
            yield pytest.param(path, broken, id=f"{path}: {label}")


@pytest.mark.parametrize("path", sorted(INLINE))
def test_wi_m3_20_an_inline_objects_minimal_instance_validates(path):
    document = contract("api/openapi.yaml")
    INLINE[path].model_validate(_instance(_inline_objects(document)[path], document))


@pytest.mark.parametrize(("path", "broken"), list(_inline_cases()))
def test_wi_m3_20_an_inline_object_refuses_what_its_contract_refuses(path, broken):
    with pytest.raises(ValueError):
        INLINE[path].model_validate(broken)


def test_wi_m3_20_every_mutation_kind_is_exercised():
    labels = [c.id.split(": ", 1)[1] for c in _inline_cases()]
    for kind in ("unknown key", "missing ", "outside its values", "below its minimum",
                 "above its maximum", "too short", "too few items", "too many items",
                 "repeated items"):
        assert any(label.startswith(kind) or kind in label for label in labels), kind


# ── cost_cap may be omitted, never null ──────────────────────────

def _scope_body() -> dict:
    return example_body(m3_operations_by_id()["createScope"])


def m3_operations_by_id() -> dict[str, dict]:
    return {op["operationId"]: op for _, _, op in m3_operations("M3-G")}


def test_wi_m3_20_cost_cap_omitted_is_accepted_and_null_is_refused():
    definition = {k: v for k, v in _scope_body()["definition"].items() if k != "cost_cap"}
    assert models.ScopeDefinitionInput.model_validate(definition).cost_cap is None
    assert "cost_cap" not in models.ScopeDefinitionInput.model_validate(definition).model_dump(
        mode="json")
    with pytest.raises(ValueError, match="must not be null"):
        models.ScopeDefinitionInput.model_validate({**definition, "cost_cap": None})


def test_wi_m3_20_cost_cap_through_the_route(untouchable):
    body = _scope_body()
    omitted = {**body, "definition": {k: v for k, v in body["definition"].items()
                                      if k != "cost_cap"}}
    explicit_null = {**body, "definition": {**body["definition"], "cost_cap": None}}
    assert untouchable.post("/scopes", json=explicit_null).status_code == 422
    assert untouchable.client.put(f"{PREFIX}/scopes/{SCOPE}", headers=ADMIN,
                                  json={"definition": explicit_null["definition"]}).status_code == 422
    assert untouchable.hits == []
    # Omitted passes validation into the filled route, which reads the store first;
    # test_wi_m3g_19_scopes.py has what it stores.
    assert untouchable.post("/scopes", json=omitted).status_code == 502
    assert untouchable.hits[0] == "backend.services.genie_one_eval_store.execute"


def test_wi_m3_20_benchmark_item_created_at_null_is_refused():
    document = contract("api/openapi.yaml")
    item = next(e for c, n, e, is_list in _m3_examples() if n == "BenchmarkItem" and is_list)[0]
    assert models.BenchmarkItem.model_validate({k: v for k, v in item.items()
                                                if k != "created_at"}).created_at is None
    with pytest.raises(ValueError, match="must not be null"):
        models.BenchmarkItem.model_validate({**item, "created_at": None})
    assert document


# ── createScope refuses "assets" with scope_id_reserved ──────────

def test_wi_m3_20_create_scope_refuses_assets_with_the_reserved_code(untouchable):
    response = untouchable.post("/scopes", json={**_scope_body(), "scope_id": "assets"})
    assert response.status_code == 422
    assert response.json() == {"detail": "scope_id: assets is reserved",
                               "code": "scope_id_reserved", "field": "scope_id"}
    op = m3_operations_by_id()["createScope"]
    assert response.json() == op["responses"]["422"]["content"]["application/json"][
        "x-example-reserved"]
    validate_against(contract("api/openapi.yaml"), "ScopeErrorResponse", response.json())
    assert untouchable.hits == []


def test_wi_m3_20_create_scope_reserved_check_comes_after_access(untouchable):
    body = {**_scope_body(), "scope_id": "assets"}
    untouchable.monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", GROUP)
    assert untouchable.client.post(f"{PREFIX}/scopes", headers=OTHER, json=body).status_code == 403
    untouchable.monkeypatch.setenv("GENIE_ONE_EVAL_ENABLED", "false")
    assert untouchable.post("/scopes", json=body).status_code == 404


# ── question_set 1.7: the backend accepts the keys ────────────────────────────

def _refusal(document) -> str | None:
    try:
        question_sets.validate(document)
    except question_sets.QuestionSetError as exc:
        return str(exc)
    return None


def test_wi_m3_20_valid_m3_question_set_validates():
    spec = contract("package/question_set.yaml")
    assert _refusal(spec["examples"]["valid_m3"]) is None
    assert _refusal(spec["examples"]["valid"]) is None  # a schema 1 set without them, unchanged
    schema = spec["schema"]
    assert set(question_sets._TOP_KEYS) == set(schema["properties"])
