""", app-backend's part: the route stubs and the backend models.

Every route in design §5.3 returns 404 with the flag off and 403 for a
non-admin outside the group, with the access check and the path validators first. The
stubs answered 501 for an admin until them; now an admin reaches the
route and none answers 501 ('s own tests cover the bodies). backend/models.py mirrors every response
schema of api/openapi.yaml 1.3 field for field, and the persisted Diagnosis and
Recommendation fields of package/diagnosis.yaml and package/recommendation.yaml match the
backend models. The contracts are read as files; the engine isn't imported.
"""

from __future__ import annotations

from typing import get_args

import pytest

from backend import models
from tests.contract.g1e.contract_yaml import load_yaml
from backend.tests._g1e_fakes import (  # noqa: F401 - g1e is a fixture
    ADMIN,
    CONTRACTS,
    OTHER,
    RUN_A,
    RUN_B,
    contract,
    g1e,
    validate_against,
)

PREFIX = "/api/genie-one-eval"
PATH_VALUES = {"{run_id}": RUN_A, "{question_id}": "q-07", "{recommendation_id}": "a" * 64}
QUERIES = {"/runs/{run_id}/compare": f"?with={RUN_B}"}

# Read at collection for the parameter lists; empty (and every test skips through
# contract) when is stripped, as before an upstream pull request.
_OPENAPI = CONTRACTS / "api" / "openapi.yaml"
_DOC = load_yaml(_OPENAPI) if _OPENAPI.is_file() else {}


def _m2_operations() -> list[tuple[str, str, dict]]:
    """(method, contract path, operation) of every route. The routes api 1.21
    adds (-19) have their access, flag and declaration tests in test_wi_ux2_18_api.py."""
    return sorted((method, path, op) for path, ops in _DOC.get("paths", {}).items()
                  for method, op in ops.items()
                  if op.get("x-milestone") == "M2" and op.get("x-filled-by") == "WI-M2-13")


def _url(path: str) -> str:
    template = path.removeprefix(PREFIX)
    url = template
    for name, value in PATH_VALUES.items():
        url = url.replace(name, value)
    return url + QUERIES.get(template, "")


M2_ROUTES = [(m, p) for m, p, _ in _m2_operations()]
IDS = [p.removeprefix(PREFIX) for _, p in M2_ROUTES]


@pytest.fixture
def untouchable(g1e):
    """Every service a route could reach records and raises if touched."""
    hits: list[str] = []

    def trip(name):
        def call(*args, **kwargs):
            hits.append(name)
            raise AssertionError(f"{name} ran")
        return call

    for target in (
        "backend.services.genie_one_eval_store.execute",
        "backend.services.genie_one_eval_grants.get_service_principal_client",
        "backend.services.genie_one_eval_jobs.get_service_principal_client",
        "backend.services.genie_one_eval_question_sets.get_service_principal_client",
        "backend.services.genie_one_eval_results.run_progress",
    ):
        g1e.monkeypatch.setattr(target, trip(target))
    g1e.hits = hits
    return g1e


def _get(rig, path, headers):
    return rig.client.get(f"{PREFIX}{path}", headers=headers)


# ── the six route stubs ────────────────────────────────────

def test_wi_m2_28_the_six_m2_routes_are_the_design_routes():
    contract("api/openapi.yaml")  # skips without the contracts
    assert IDS == sorted([
        "/runs/{run_id}/questions/{question_id}", "/runs/{run_id}/scorecard",
        "/runs/{run_id}/recommendations", "/runs/{run_id}/report", "/runs/{run_id}/compare",
        "/recommendations/{recommendation_id}/artifact",
    ])


@pytest.mark.parametrize(("method", "path"), M2_ROUTES, ids=IDS)
def test_wi_m2_28_an_admin_reaches_the_filled_route_not_a_501(g1e, method, path):
    """ the stubs: with no tables yet the run (or recommendation) is
    unknown, so an admin gets the contract's 404, never 403 or 501."""
    response = _get(g1e, _url(path), ADMIN)

    assert response.status_code == 404, response.text
    assert response.json() == {"detail": "Not Found"}
    validate_against(contract("api/openapi.yaml"), "ErrorResponse", response.json())
    assert g1e.warehouse.statements  # the route read the tables


@pytest.mark.parametrize("flag", [None, "false", ""])
@pytest.mark.parametrize(("method", "path"), M2_ROUTES, ids=IDS)
def test_wi_m2_28_stub_returns_404_with_the_flag_off(untouchable, method, path, flag):
    if flag is None:
        untouchable.monkeypatch.delenv("GENIE_ONE_EVAL_ENABLED")
    else:
        untouchable.monkeypatch.setenv("GENIE_ONE_EVAL_ENABLED", flag)

    response = _get(untouchable, _url(path), ADMIN)

    assert response.status_code == 404
    assert untouchable.hits == []


@pytest.mark.parametrize(("method", "path"), M2_ROUTES, ids=IDS)
def test_wi_m2_28_stub_returns_403_for_a_non_admin_outside_the_group(untouchable, method, path):
    untouchable.monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", "genie-evaluators")

    response = _get(untouchable, _url(path), OTHER)

    assert response.status_code == 403
    assert untouchable.hits == []


def test_wi_m2_28_a_group_member_reaches_the_route(g1e):
    g1e.monkeypatch.setenv("GENIE_ONE_EVAL_GROUP", "genie-evaluators")
    member = {"X-Forwarded-Groups": "genie-evaluators", "X-Forwarded-Email": "m@example.com"}
    assert _get(g1e, f"/runs/{RUN_A}/scorecard", member).status_code == 404  # not 403


@pytest.mark.parametrize("url", [
    "/runs/not-a-uuid/scorecard",
    "/runs/not-a-uuid/recommendations",
    f"/runs/{RUN_A}/recommendations?verification_run_id=not-a-uuid",
    f"/runs/{RUN_A}/recommendations?verification_run_id=",
    "/runs/not-a-uuid/report",
    f"/runs/not-a-uuid/compare?with={RUN_B}",
    "/runs/not-a-uuid/questions/q-07",
    f"/runs/{RUN_A}/questions/-starts-with-a-dash",
    f"/runs/{RUN_A}/questions/{'q' * 129}",
    f"/recommendations/{'A' * 64}/artifact",
    f"/recommendations/{'a' * 63}/artifact",
    f"/runs/{RUN_A}/compare",
    f"/runs/{RUN_A}/compare?with=not-a-uuid",
])
def test_wi_m2_28_stub_validates_its_parameters_before_501(untouchable, url):
    assert _get(untouchable, url, ADMIN).status_code == 422


def _resolved_parameters(document: dict, operation: dict) -> set[tuple]:
    out = set()
    for parameter in operation.get("parameters", []):
        if "$ref" in parameter:
            parameter = document["components"]["parameters"][parameter["$ref"].rsplit("/", 1)[-1]]
        out.add((parameter["name"], parameter["in"], parameter.get("required", False),
                 parameter["schema"].get("pattern")))
    return out


@pytest.mark.parametrize(("method", "path"), M2_ROUTES, ids=IDS)
def test_wi_m2_28_stub_declares_the_contract_parameters_responses_and_body(method, path):
    from backend.main import app

    document = contract("api/openapi.yaml")
    ours = app.openapi()["paths"][path][method]
    theirs = document["paths"][path][method]

    assert _resolved_parameters(app.openapi(), ours) == _resolved_parameters(document, theirs)
    assert set(ours["responses"]) == set(theirs["responses"])
    ok_ours, ok_theirs = ours["responses"]["200"]["content"], theirs["responses"]["200"]["content"]
    assert set(ok_ours) == set(ok_theirs)
    if "application/json" in ok_theirs and "$ref" in ok_theirs["application/json"]["schema"]:
        name = ok_theirs["application/json"]["schema"]["$ref"].rsplit("/", 1)[-1]
        assert ok_ours["application/json"]["schema"]["$ref"].rsplit("/", 1)[-1] == name


# ── the backend models mirror the API contract ────────────────

_ANY = frozenset({("any",)})


def _contract_shape(prop: dict) -> frozenset:
    """A property's JSON shape: referenced schema names and types, arrays by item shape."""
    if "$ref" in prop:
        return frozenset({("ref", prop["$ref"].rsplit("/", 1)[-1])})
    for key in ("anyOf", "oneOf", "allOf"):
        if key in prop:
            return frozenset().union(*(_contract_shape(p) for p in prop[key]))
    kinds = prop.get("type")
    if kinds is None:
        return _ANY
    out = set()
    for kind in [kinds] if isinstance(kinds, str) else kinds:
        if kind == "array":
            out.add(("array", _contract_shape(prop.get("items", {}))))
        elif kind == "object":
            # A map's values, compared recursively; absent or true means any value.
            values = prop.get("additionalProperties", True)
            out.add(("object", _contract_shape(values) if isinstance(values, dict) else _ANY))
        elif kind == "string" and prop.get("format") == "date-time":
            out.add(("date-time",))
        else:
            out.add((kind,))
    return frozenset(out)


def _model_properties(model) -> tuple[dict, list[str]]:
    serialized = model.model_json_schema(by_alias=True, mode="serialization")
    required = model.model_json_schema(by_alias=True, mode="validation").get("required", [])
    return serialized["properties"], required


def _enum(prop: dict) -> set | None:
    values = set()
    for option in prop.get("anyOf", [prop]):
        if "enum" in option:
            values.update(option["enum"])
        elif "const" in option:
            values.add(option["const"])
        elif option.get("type") == "null":
            values.add(None)
        else:
            return None
    return values or None



def _string_enum_mirror(name: str, schema: dict) -> bool:
    """api 1.159: a top-level string enum (MapLayer) mirrors as a Literal alias with the contract's values, in order.
    True when the schema is one (and the alias matched), False when it isn't one."""
    if schema.get("type") != "string" or "enum" not in schema:
        return False
    alias = getattr(models, name, None)
    assert alias is not None, f"backend/models.py has no {name}"
    assert list(get_args(alias)) == list(schema["enum"]), name
    return True


SCHEMAS = sorted(_DOC.get("components", {}).get("schemas", {}))


@pytest.mark.parametrize("name", SCHEMAS)
def test_wi_m2_28_model_mirrors_the_contract_schema_field_for_field(name):
    schema = contract("api/openapi.yaml")["components"]["schemas"][name]
    if _string_enum_mirror(name, schema):
        return
    model = getattr(models, name, None)
    assert model is not None, f"backend/models.py has no {name}"

    assert mirror_diffs(model, schema, contract("api/openapi.yaml"), name) == []


# ── the recursive mirror (S7-04 review r1 P0-1) ──────────────────────────────────
# Both JSON schemas are walked together: a model's $ref into its $defs is followed wherever
# the contract writes the object inline, so an open map can never pass for a structured
# object. A reference on both sides is compared by component name (each component has its
# own case above). At every node: nullability, kind, properties in order, required,
# closedness (a contract-closed object must be closed; a model may close a contract-open
# response object), array items, map values and keys, enum and const values, format,
# default, and the bounds below. Every comparison is exact.

BOUNDS = ("minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum", "minLength",
          "maxLength", "minItems", "maxItems", "pattern", "uniqueItems")


def _split_null(node: dict) -> tuple[dict, bool]:
    """(the node without its null option, whether it takes null): a null union option, a
    "null" in a type list, and a null enum value all count."""
    nullable = False
    for key in ("anyOf", "oneOf"):
        if key in node:
            options = [o for o in node[key] if o.get("type") != "null"]
            nullable = len(options) != len(node[key])
            rest = {k: v for k, v in node.items() if k != key}
            node = {**rest, **options[0]} if len(options) == 1 else {**rest, key: options}
            break
    kinds = node.get("type")
    if isinstance(kinds, list):
        others = [k for k in kinds if k != "null"]
        nullable |= "null" in kinds
        node = {**node, "type": others[0] if len(others) == 1 else others}
    if "enum" in node and None in node["enum"]:
        nullable = True
        node = {**node, "enum": [v for v in node["enum"] if v is not None]}
    return node, nullable


def _ref_name(node: dict) -> str | None:
    ref = node.get("$ref")
    return ref.rsplit("/", 1)[-1] if ref else None


def _property_schema(node: dict, document: dict) -> dict:
    """An OpenAPI 3.1 property pointer carries the referenced bounds AND its siblings."""
    ref = node.get("$ref", "")
    if "/properties/" not in ref:
        return node
    root, components, schemas, model, properties, field = ref.split("/")
    assert (root, components, schemas, properties) == ("#", "components", "schemas", "properties")
    target = document["components"]["schemas"][model]["properties"][field]
    siblings = {k: v for k, v in node.items() if k != "$ref"}
    assert all(target[k] == siblings[k] for k in target.keys() & siblings.keys())
    return {**target, **siblings}


def test_wi_m2_28_property_pointers_check_both_referenced_bounds_and_siblings():
    authority = {"type": "string", "maxLength": 10}
    document = {"components": {"schemas": {"Proof": {"properties": {"handle": authority}}}}}
    ref = {"$ref": "#/components/schemas/Proof/properties/handle", "pattern": r"\S"}
    for missing in (None, "pattern", "maxLength"):
        ours = {**authority, "pattern": r"\S"}
        ours.pop(missing, None)
        diffs = []
        _compare(ours, {}, ref, document, "line", diffs)
        assert len(diffs) == int(missing is not None)
        if missing:
            assert missing in diffs[0]


def _values(node: dict) -> set | None:
    if "enum" in node:
        return set(node["enum"])
    if "const" in node:
        return {node["const"]}
    return None


def _kind(node: dict) -> str:
    if "$ref" in node:
        return "ref"
    if any(k in node for k in ("anyOf", "oneOf")):
        return "union"
    kind = node.get("type")
    if kind == "object" or "properties" in node:
        return "object" if "properties" in node else "map"
    return kind or "any"


def _compare(ours: dict, model_defs: dict, theirs: dict, document: dict, path: str,
             diffs: list[str], *, follow_ours: bool = True) -> None:
    ours, our_null = _split_null(ours)
    theirs, their_null = _split_null(_property_schema(theirs, document))
    if our_null != their_null:
        diffs.append(f"{path}: nullable {our_null} != {their_null}")
    # A field the contract leaves optional with no default is the model's `= None` (absent);
    # any default the contract declares, or any other model default, must match exactly.
    if "default" in theirs:
        if ours.get("default", "<none>") != theirs["default"]:
            diffs.append(f"{path}: default {ours.get('default')!r} != {theirs['default']!r}")
    elif ours.get("default") is not None:
        diffs.append(f"{path}: the model defaults to {ours['default']!r}; the contract has none")
    if _ref_name(ours) and _ref_name(theirs):
        if _ref_name(ours) != _ref_name(theirs):
            diffs.append(f"{path}: ref {_ref_name(ours)} != {_ref_name(theirs)}")
        return
    if _ref_name(ours) and follow_ours:  # the contract writes it inline: compare the shape
        ours = model_defs[_ref_name(ours)]
    if _ref_name(theirs):
        diffs.append(f"{path}: the model writes inline what the contract names "
                     f"{_ref_name(theirs)}")
        return
    if _kind(ours) != _kind(theirs):
        diffs.append(f"{path}: kind {_kind(ours)} != {_kind(theirs)}")
        return
    kind = _kind(ours)
    if kind == "union":
        key_o = "anyOf" if "anyOf" in ours else "oneOf"
        key_t = "anyOf" if "anyOf" in theirs else "oneOf"
        names_o = sorted(_ref_name(o) or _kind(o) for o in ours[key_o])
        names_t = sorted(_ref_name(o) or _kind(o) for o in theirs[key_t])
        if names_o != names_t:
            diffs.append(f"{path}: union {names_o} != {names_t}")
        return
    if _values(ours) != _values(theirs):
        diffs.append(f"{path}: values {_values(ours)} != {_values(theirs)}")
    if ours.get("format") != theirs.get("format"):
        diffs.append(f"{path}: format {ours.get('format')} != {theirs.get('format')}")
    if kind not in ("object", "map", "any") and ours.get("type") != theirs.get("type"):
        diffs.append(f"{path}: type {ours.get('type')} != {theirs.get('type')}")
    for bound in BOUNDS:
        if ours.get(bound) != theirs.get(bound):
            diffs.append(f"{path}: {bound} {ours.get(bound)!r} != {theirs.get(bound)!r}")
    if kind == "array":
        _compare(ours.get("items", {}), model_defs, theirs.get("items", {}), document,
                 f"{path}[]", diffs)
    elif kind == "map":
        o_values, t_values = ours.get("additionalProperties", True), theirs.get(
            "additionalProperties", True)
        if isinstance(o_values, dict) and isinstance(t_values, dict):
            _compare(o_values, model_defs, t_values, document, f"{path}{{}}", diffs)
        elif (o_values in (True, {})) != (t_values in (True, {})):
            diffs.append(f"{path}: map values {o_values!r} != {t_values!r}")
        o_keys, t_keys = ours.get("propertyNames", {}), theirs.get("propertyNames", {})
        if _values(o_keys) != _values(t_keys):
            diffs.append(f"{path}: map keys {_values(o_keys)} != {_values(t_keys)}")
    elif kind == "object":
        o_props, t_props = ours["properties"], theirs["properties"]
        if list(o_props) != list(t_props):
            diffs.append(f"{path}: properties {list(o_props)} != {list(t_props)}")
        defaulted = {k for k, v in t_props.items() if "default" in v}
        if set(ours.get("required", [])) != set(theirs.get("required", [])) - defaulted:
            diffs.append(f"{path}: required {sorted(ours.get('required', []))} != "
                         f"{sorted(set(theirs.get('required', [])) - defaulted)}")
        if theirs.get("additionalProperties") is False and ours.get("additionalProperties") is not False:
            diffs.append(f"{path}: the contract closes it and the model doesn't")
        for field in t_props:
            if field in o_props:
                _compare(o_props[field], model_defs, t_props[field], document,
                         f"{path}.{field}", diffs)


def mirror_diffs(model, schema: dict, document: dict, name: str) -> list[str]:
    """Every difference between ``model`` and its contract ``schema``, recursively."""
    ours = model.model_json_schema(by_alias=True, mode="validation")
    diffs: list[str] = []
    _compare(ours, ours.get("$defs", {}), schema, document, name, diffs)
    return diffs


# The comparator on its own: each wrong model below must be refused. The contract side is a
# parent with one inline, closed object (as PlanCell.weight is).
_INLINE_CONTRACT = {
    "type": "object", "required": ["weight"], "additionalProperties": False,
    "properties": {"weight": {
        "type": "object", "additionalProperties": False, "required": ["use", "source"],
        "properties": {"use": {"type": "number", "minimum": 0},
                       "source": {"type": "string", "enum": ["pagerank", "degree"]}}}}}


def _wrong_models():
    from typing import Any, Literal

    from pydantic import BaseModel, ConfigDict, Field

    class Weight(BaseModel):
        model_config = ConfigDict(extra="forbid")
        use: float = Field(ge=0)
        source: Literal["pagerank", "degree"]

    class OpenWeight(BaseModel):
        use: float = Field(ge=0)
        source: Literal["pagerank", "degree"]

    class EnumWeight(BaseModel):
        model_config = ConfigDict(extra="forbid")
        use: float = Field(ge=0)
        source: Literal["pagerank", "degree", "manual"]

    class BoundWeight(BaseModel):
        model_config = ConfigDict(extra="forbid")
        use: float
        source: Literal["pagerank", "degree"]

    class OptionalWeight(BaseModel):
        model_config = ConfigDict(extra="forbid")
        use: float = Field(default=0, ge=0)
        source: Literal["pagerank", "degree"]

    def parent(weight_type):
        class Parent(BaseModel):
            model_config = ConfigDict(extra="forbid")
            weight: weight_type  # type: ignore[valid-type]
        return Parent

    return {"right": parent(Weight), "open map": parent(dict[str, Any]),
            "object not closed": parent(OpenWeight), "nested enum": parent(EnumWeight),
            "nested bound": parent(BoundWeight), "nested required": parent(OptionalWeight)}


def test_wi_m2_28_the_mirror_compares_inline_objects_recursively():
    found = {label: mirror_diffs(model, _INLINE_CONTRACT, {}, "Parent")
             for label, model in _wrong_models().items()}
    assert found.pop("right") == []
    assert [label for label, diffs in found.items() if not diffs] == []
    assert any("kind map != object" in d for d in found["open map"])
    assert any("closes it" in d for d in found["object not closed"])
    assert any("values" in d for d in found["nested enum"])
    assert any("minimum" in d for d in found["nested bound"])
    assert any("default" in d or "required" in d for d in found["nested required"])


def _json_examples() -> list[tuple[str, str, dict, bool, bool]]:
    """(operation id, schema name, example, is a list, is M2) of every JSON 200 example."""
    out = []
    for _path, ops in _DOC.get("paths", {}).items():
        for op in ops.values():
            body = op["responses"].get("200", {}).get("content", {}).get("application/json")
            if not body or "example" not in body:
                continue
            schema = body["schema"]
            ref = schema.get("$ref") or schema.get("items", {}).get("$ref")
            if ref:
                out.append((op["operationId"], ref.rsplit("/", 1)[-1], body["example"],
                            schema.get("type") == "array", op.get("x-milestone") == "M2"))
    return out


def test_wi_m2_28_every_m2_response_has_an_example():
    contract("api/openapi.yaml")  # skips without the contracts
    assert {e[0] for e in _json_examples() if e[4]} == {
        "getRunQuestion", "getRunScorecard", "listRunRecommendations", "getRunReport",
        "compareRuns",
        # api 1.21: 's three and 's three
        "getRunChanges", "setRunAsBaseline", "cancelRun",
        "markRecommendationApplied", "retestRecommendation", "retestRecommendations",
        # api 1.144: the retest dialog's plan
        "planRetest"}


@pytest.mark.parametrize("case", _json_examples(), ids=lambda c: c[0])
def test_wi_m2_28_contract_example_round_trips_through_the_model(case):
    from pydantic import TypeAdapter

    _op, name, example, is_list, is_m2 = case
    model = getattr(models, name)
    adapter = TypeAdapter(list[model] if is_list else model)
    dumped = adapter.dump_python(adapter.validate_python(example), mode="json", by_alias=True)

    document = contract("api/openapi.yaml")
    for body in dumped if is_list else [dumped]:
        validate_against(document, name, body)
    if is_m2:  # nothing dropped or renamed; only optional nulls and defaults the example omits
        assert _without_omitted_nulls(dumped, example, document, name) == example


def _schema_ref(prop: dict | None) -> str | None:
    """The component a property holds, directly, as array items, or in a oneOf/anyOf."""
    if not isinstance(prop, dict):
        return None
    for option in [prop, prop.get("items") or {}, *prop.get("oneOf", []), *prop.get("anyOf", [])]:
        if isinstance(option, dict) and "$ref" in option:
            return option["$ref"].rsplit("/", 1)[-1]
    return None


def _without_omitted_nulls(dumped, example, document, name):
    """``dumped`` less the keys ``example`` doesn't carry that are null (optional fields such
    as CheckOutcome.object, api 1.5) or equal to that schema property's own contract default
    (api 1.9's deep_links_expired, earlier_conversation_answers), recursively."""
    properties = document["components"]["schemas"].get(name, {}).get("properties", {}) if name else {}
    if isinstance(dumped, dict) and isinstance(example, dict):
        def omitted(k, v):
            prop = properties.get(k, {})
            return v is None or ("default" in prop and v == prop["default"]
                                 and type(v) is type(prop["default"]))
        return {k: _without_omitted_nulls(v, example.get(k), document, _schema_ref(properties.get(k)))
                for k, v in dumped.items() if k in example or not omitted(k, v)}
    if isinstance(dumped, list) and isinstance(example, list) and len(dumped) == len(example):
        return [_without_omitted_nulls(d, e, document, name) for d, e in zip(dumped, example, strict=True)]
    return dumped


# ── AC-.5 / persisted Diagnosis and Recommendation fields ───

# API fields the backend derives, not persisted (each schema's description names them).
DIAGNOSIS_DERIVED = {"category_label", "layer", "sublayer"}  # from diagnosis.yaml categories
RECOMMENDATION_DERIVED = {"artifact", "open_asset_url",  # from recommendation.yaml levers
                          "fix_state", "applied", "verification",  # api 1.21, from uc 1.19 tables
                          "source_questions"}  # the run's questions' texts, read at the API, not persisted


def _fields(model) -> list[str]:
    return list(_model_properties(model)[0])


def test_wi_m2_28_diagnosis_model_matches_the_persisted_fields():
    persisted = contract("package/diagnosis.yaml")["schema"]
    assert set(_fields(models.Diagnosis)) == (
        set(persisted["properties"]) - {"schema_version"}) | DIAGNOSIS_DERIVED
    assert not DIAGNOSIS_DERIVED & set(persisted["properties"])
    item = persisted["properties"]["secondary"]["items"]
    assert set(_fields(models.SecondaryFinding)) == set(item["properties"])

    properties, _ = _model_properties(models.Diagnosis)
    assert _enum(properties["confidence"]) == set(persisted["properties"]["confidence"]["enum"])
    # Every persisted category maps to a label, layer and sublayer the API can carry.
    categories = {c["id"]: c for c in contract("package/diagnosis.yaml")["categories"]}
    assert set(persisted["properties"]["category"]["enum"]) <= set(categories)
    assert {c["layer"] for c in categories.values()} - {None} <= _enum(properties["layer"])


def test_wi_m2_28_recommendation_model_matches_the_persisted_fields():
    package = contract("package/recommendation.yaml")
    persisted = package["schema"]
    assert set(_fields(models.Recommendation)) == (
        set(persisted["properties"]) - {"schema_version"}) | RECOMMENDATION_DERIVED
    assert not RECOMMENDATION_DERIVED & set(persisted["properties"])

    properties, _ = _model_properties(models.Recommendation)
    for field in ("lever", "reach", "confidence", "verification_status"):
        assert _enum(properties[field]) == set(persisted["properties"][field]["enum"]), field
    # The JSON columns come back parsed, as objects.
    for field in ("evidence", "expected_effect", "prerequisites"):
        assert _contract_shape(properties[field]) == frozenset({("object", _ANY)}), field
    assert properties["recommendation_id"]["pattern"] == (
        persisted["properties"]["recommendation_id"]["pattern"])

    levers = package["levers"]
    assert {lever["id"] for lever in levers} == _enum(properties["lever"])
    artifact, _ = _model_properties(models.Artifact)
    assert {lever["media_type"] for lever in levers} == _enum(artifact["media_type"])


def test_wi_m2_28_scorecard_value_lists_match_the_diagnosis_contract():
    package = contract("package/diagnosis.yaml")
    measure, _ = _model_properties(models.Measure)
    assert _enum(measure["id"]) == {m["id"] for m in package["measures"]}
    assert _enum(measure["unit"]) == {m["unit"] for m in package["measures"]}
    layer_count, _ = _model_properties(models.LayerCount)
    assert _enum(layer_count["layer"]) == set(package["layers"])
    assert _enum(layer_count["sublayer"]) == set(package["context_sublayers"]) | {None}
    diagnosis, _ = _model_properties(models.Diagnosis)
    assert _enum(diagnosis["layer"]) == set(package["layers"]) | {None}
    assert _enum(diagnosis["sublayer"]) == set(package["context_sublayers"]) | {None}
