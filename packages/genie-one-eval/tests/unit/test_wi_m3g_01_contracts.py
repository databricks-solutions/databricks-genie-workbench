"""Contracts/scope.py and contracts/benchmark.py are package/scope.yaml 1.3 and
package/benchmark.yaml 1.3, name for name.

The allow-list tests walk every block of the YAML and the model that holds it: the field set, the
required set, closed or open, nullable or not, and every enum, all the way down. Any extra or
missing name fails (plants_wi_m3g_01.py proves each can)."""

import types
import typing
from datetime import datetime, timezone
from fractions import Fraction
from pathlib import Path

import pytest
from .contract_yaml import load_yaml
from genie_one_eval.contracts import benchmark as bm
from genie_one_eval.contracts import scope as sc
from pydantic import BaseModel, ValidationError

from .test_wi_m3_20_question_set import (
    test_wi_m3_20_m3g_item_fields_absent_read_as_absent as _absent_proof,
)

PKG = Path(__file__).resolve().parents[4] / "contracts" / "package"
needs_contracts = pytest.mark.skipif(not (PKG / "scope.yaml").is_file(), reason="contract files are not in this checkout")


@needs_contracts
def test_wi_m3g_01_a_schema_1_question_set_without_the_m3g_fields_loads_and_each_reads_as_absent():
    # AC-WI-M3G-01.1, under its own pattern (qa's m3-test-names request): the proof lives with the question set's
    # loader tests (test_wi_m3_20_question_set.py), run here under F-074's name.
    _absent_proof()


def _yaml(name):
    return load_yaml(PKG / name)


CORROBORATED = {"kind": "corroborated_sql", "asset_refs": [{"kind": "table", "ref": "main.demo.revenue"}],
                "corroboration": {"models": ["a", "b"], "agreed": True}}
ROUTE_AS_TURN_2 = "the item's own route as turn 2"


def _changed_item(change):
    """The contract's example BenchmarkItem with ``change`` applied, a dict value merged into a dict field."""
    item = _yaml("benchmark.yaml")["examples"]["BenchmarkItem"]
    for key, value in change.items():
        item[key] = {**item[key], **value} if isinstance(value, dict) and isinstance(item.get(key), dict) else value
    if item["turns"] == ROUTE_AS_TURN_2:
        item["turns"] = [{"turn": 2, "question": "And in EMEA?", "restatement": "Net revenue in EMEA.",
                          "golden_route": item["golden_route"]}]
    return item


SCOPE_MODELS = {"scope_definition": sc.ScopeDefinition, "resolved_asset": sc.ResolvedAsset,
                "resolution": sc.Resolution, "readiness": sc.Readiness, "plan_cell": sc.PlanCell, "plan": sc.Plan,
                "cost_estimate": sc.CostEstimate, "semantic_source": sc.SemanticSource,
                "table_semantics": sc.TableSemantics, "agent_semantics": sc.AgentSemantics,
                "dashboard_semantics": sc.DashboardSemantics}  # scope 1.25


# --- the walker ----------------------------------------------------------------------------------
def _flat(annotation):
    """Every leaf of an annotation: Annotated, unions, lists and dicts opened up."""
    origin = typing.get_origin(annotation)
    if origin is typing.Annotated:
        return _flat(typing.get_args(annotation)[0])
    if origin is typing.Literal:
        return [annotation]
    if origin in (typing.Union, types.UnionType, list, dict, tuple):
        return [leaf for arg in typing.get_args(annotation) for leaf in _flat(arg)]
    return [annotation]


def _literals(annotation, *, keys=False):
    leaves = _flat(annotation)
    if keys:  # a dict's key type only
        inner = typing.get_args(typing.get_args(annotation)[0]) if typing.get_origin(annotation) is typing.Annotated \
            else typing.get_args(annotation)
        leaves = _flat(inner[0])
    return {v for leaf in leaves if typing.get_origin(leaf) is typing.Literal for v in typing.get_args(leaf)}


def _models(annotation):
    return [leaf for leaf in _flat(annotation) if isinstance(leaf, type) and issubclass(leaf, BaseModel)]


def _deref(node, doc):
    """Follow ``$ref: "#/a/b"`` within one contract file, or ``"<file>.yaml#/a/b"`` into a sibling one, whose own
    refs are then read in that file."""
    while isinstance(node, dict) and "$ref" in node:
        name, _, pointer = node["$ref"].partition("#")
        target = _rebased(_yaml(name), name) if name else doc
        for part in pointer.lstrip("/").split("/"):
            target = target[part]
        node = target
    return node


def _rebased(node, name):
    """``node`` with each local ``$ref`` pointed at the file ``name``."""
    if isinstance(node, dict):
        return {k: f"{name}{v}" if k == "$ref" and isinstance(v, str) and v.startswith("#") else _rebased(v, name)
                for k, v in node.items()}
    if isinstance(node, list):
        return [_rebased(v, name) for v in node]
    return node


def _nullable(prop):
    kinds = prop.get("type")
    kinds = kinds if isinstance(kinds, list) else [kinds]
    return "null" in kinds or None in (prop.get("enum") or []) or any(o.get("type") == "null" for o in prop.get("oneOf", []))


def _object_schema(prop, doc):
    """The object schema a property holds itself, in its items, in a oneOf, or as a map's values."""
    prop = _deref(prop, doc)
    for candidate in (prop, prop.get("items"), *(o for o in prop.get("oneOf", []) if o.get("type") != "null"),
                      prop.get("additionalProperties") if isinstance(prop.get("additionalProperties"), dict) else None):
        candidate = _deref(candidate, doc) if candidate else None
        if candidate and "properties" in candidate:
            return candidate
    return None


def check(model, schema, doc, where, problems, strengths=()):
    fields = model.model_fields
    props = schema["properties"]
    if set(fields) != set(props):
        problems.append(f"{where}: fields differ: {sorted(set(fields) ^ set(props))}")
    required = {n for n, f in fields.items() if f.is_required()}
    if required != set(schema.get("required", [])):
        problems.append(f"{where}: required differ: {sorted(required ^ set(schema.get('required', [])))}")
    if (schema.get("additionalProperties") is False) != (model.model_config.get("extra") == "forbid"):
        problems.append(f"{where}: closed differs")
    for name in sorted(set(fields) & set(props)):
        prop, ann = _deref(props[name], doc), fields[name].annotation
        at = f"{where}.{name}"
        allows_none = type(None) in _flat(ann)
        if allows_none != _nullable(prop):
            problems.append(f"{at}: nullable differs")
        item = _deref(prop.get("items", {}), doc)
        enum = prop.get("enum") or item.get("enum")
        if enum is not None and {e for e in enum if e is not None} != _literals(ann):
            problems.append(f"{at}: enum differs: {sorted(map(str, {e for e in enum if e is not None} ^ _literals(ann)))}")
        if "x-values-from" in prop and _literals(ann) != set(strengths):
            problems.append(f"{at}: values differ from {prop['x-values-from']}")
        if "propertyNames" in prop and set(prop["propertyNames"]["enum"]) != _literals(ann, keys=True):
            problems.append(f"{at}: key enum differs")
        coded = "(codes)" in prop.get("description", "")  # "a check reason code (codes)": values from `codes`
        if coded and not (_literals(ann) and _literals(ann) <= set(doc.get("codes", ()))):
            problems.append(f"{at}: values aren't the file's codes")
        if enum is None and not coded and "x-values-from" not in prop and "propertyNames" not in prop \
                and _literals(ann):
            problems.append(f"{at}: the code holds an enum the contract doesn't")
        sub = _object_schema(prop, doc)
        subs = _models(ann)
        if sub is None and subs:
            problems.append(f"{at}: a model where the contract has none")
        elif sub is not None:
            if len(subs) != 1:
                problems.append(f"{at}: expected one model, found {subs}")
            else:
                check(subs[0], sub, doc, at, problems, strengths)


# --- scope.yaml ----------------------------------------------------------------------------------
@needs_contracts
def test_wi_m3g_01_scope_models_are_the_contract_properties():
    doc = _yaml("scope.yaml")
    blocks = {k for k, v in doc.items() if isinstance(v, dict) and v.get("type") == "object"}
    assert blocks == set(SCOPE_MODELS)
    assert set(doc["tables"]["scopes"]["columns"].values()) <= set(SCOPE_MODELS)
    strengths = [s["id"] for s in _yaml("benchmark.yaml")["key_strengths"]]
    problems = []
    for key, model in SCOPE_MODELS.items():
        check(model, doc[key], doc, key, problems, strengths)
    assert problems == []


@needs_contracts
def test_wi_m3g_01_scope_lists_are_the_contract_lists():
    doc = _yaml("scope.yaml")
    assert sc.SHAPES == tuple(doc["shapes"])
    assert sc.ROUTE_TYPES == tuple(doc["route_types"])
    assert sc.ASSET_KINDS == tuple(doc["asset_kinds"])
    assert sc.RESOLVED_KINDS == tuple(doc["resolved_kinds"])
    assert sc.IDENTITY == {k: tuple(v) for k, v in doc["identity"].items() if isinstance(v, list)}
    assert sc.CODES == tuple(c["code"] for c in doc["codes"])
    excluded = doc["resolution"]["properties"]["excluded"]["items"]["properties"]
    assert (sc.EXCLUDED_KINDS, sc.EXCLUDED_REASONS) == (tuple(excluded["kind"]["enum"]), tuple(excluded["reason"]["enum"]))


@needs_contracts
def test_wi_m3g_01_scope_definition_with_every_entry_kind_validates():
    doc = _yaml("scope.yaml")
    example = doc["examples"]["scope_definition"]
    assert sc.parse_scope_definition(example).scope_id == "demo-finance"
    every = {**example, "assets": [{"kind": k, "ref": f"main.demo.{k}"} for k in sc.ASSET_KINDS]}
    parsed = sc.parse_scope_definition(every)
    assert {a.kind for a in parsed.assets} == set(sc.ASSET_KINDS)  # domains, agents, tables, dashboards, a catalog
    assert parsed.domains[0].tag_key == "finance"


@needs_contracts
def test_wi_m3g_01_scope_with_no_domain_and_no_asset_fails_naming_both():
    example = _yaml("scope.yaml")["examples"]["scope_definition"]
    with pytest.raises(sc.ScopeError) as err:
        sc.parse_scope_definition({**example, "domains": [], "assets": []})
    # the contract's own message (scope.yaml rules, examples.invalid[0])
    assert str(err.value) == "domains, assets: scope_empty: a scope needs at least one domain or asset"
    assert err.value.path == "domains, assets"


@needs_contracts
@pytest.mark.parametrize("change, path, problem", [
    ({"domains": [{"domain_id": "a", "tag_key": "finance", "name": None},
                  {"domain_id": "b", "tag_key": "finance", "name": None}]}, "domains[1].tag_key", "listed twice"),
    ({"assets": [{"kind": "table", "ref": "main.demo.t"}, {"kind": "table", "ref": "main.demo.t"}]}, "assets[1]",
     "listed twice"),
    ({"scope_id": "assets"}, "scope_id", "scope_id_reserved: reserved for the asset picker"),
    ({"scope_id": "demo__b2"}, "scope_id", "must not hold a dataset version or benchmark suffix"),
    ({"scope_id": "demo__v1a2b3c4d"}, "scope_id", "must not hold a dataset version or benchmark suffix"),
    ({"user_timezone": "Mars/Olympus"}, "user_timezone", "must be an iana zone name"),
    ({"asset_cap": "500"}, "asset_cap", "input should be a valid integer"),
    ({"extra": 1}, "extra", "unknown key"),
    ({"schema_version": True}, "schema_version", "must be the integer 1"),
])
def test_wi_m3g_01_scope_definition_rules_fail_naming_the_field(change, path, problem):
    example = _yaml("scope.yaml")["examples"]["scope_definition"]
    with pytest.raises(sc.ScopeError) as err:
        sc.parse_scope_definition({**example, **change})
    assert (err.value.path, err.value.problem) == (path, problem)
    assert "Olympus" not in str(err.value)  # never the value


@needs_contracts
@pytest.mark.parametrize("field", ["asset_cap", "user_timezone", "cost_cap", "personas", "created_at"])
def test_wi_m3g_01_scope_definition_absent_field_is_required_never_a_default(field):
    example = dict(_yaml("scope.yaml")["examples"]["scope_definition"])
    example.pop(field)
    with pytest.raises(sc.ScopeError) as err:
        sc.parse_scope_definition(example)
    assert (err.value.path, err.value.problem) == (field, "required")


@needs_contracts
def test_wi_m3g_01_scope_domain_id_is_nullable_and_always_present():
    # scope 1.1: null while the Domains API can't be read; the key is still required, and never empty.
    example = _yaml("scope.yaml")["examples"]["scope_definition"]
    domain = {"domain_id": None, "tag_key": "finance", "name": None}
    assert sc.parse_scope_definition({**example, "domains": [domain]}).domains[0].domain_id is None
    for bad, problem in (({"tag_key": "finance", "name": None}, "required"), ({**domain, "domain_id": ""},
                                                                               "string should have at least 1 character")):
        with pytest.raises(sc.ScopeError) as err:
            sc.parse_scope_definition({**example, "domains": [bad]})
        assert (err.value.path, err.value.problem) == ("domains[0].domain_id", problem)


@needs_contracts
def test_wi_m3g_01_scope_examples_validate_and_the_invalid_ones_fail():
    ex = _yaml("scope.yaml")["examples"]
    sc.ResolvedAsset.model_validate(ex["resolved_asset"])
    sc.Resolution.model_validate(ex["resolution_too_large"])
    cell = sc.PlanCell.model_validate(ex["plan_cell"])
    with pytest.raises(ValidationError, match="filtered_dimension_grouped"):
        sc.PlanCell.model_validate({**ex["plan_cell"], "group_by": ["region"],
                                    "filters": [{"dimension": "region", "op": "eq", "values": ["West"]}]})
    plan = {"schema_version": 1, "scope_id": "demo-finance", "scope_version": 1, "plan_version": 1, "source": "default",
            "brief": None, "cells": [ex["plan_cell"], ex["plan_cell"]], "rubric_items": [], "created_by": "u",
            "created_at": "2026-11-04T10:00:00Z"}
    with pytest.raises(sc.ScopeError) as err:
        sc.parse_plan(plan)
    assert err.value.path == "cells[1].cell_id"
    assert sc.parse_plan({**plan, "cells": [ex["plan_cell"]]}).cells == [cell]


def test_wi_m3g_01_scope_shape_rules_fail_closed():
    cert = {"status": "unknown", "source": "certified_tag"}
    with pytest.raises(ValidationError, match="source is null exactly when"):
        sc.Certification.model_validate(cert)
    with pytest.raises(ValidationError, match="range takes two"):
        sc.PlanFilter.model_validate({"dimension": "d", "op": "range", "values": ["1"]})
    with pytest.raises(ValidationError, match="assets and excluded are empty"):
        sc.Resolution.model_validate({"schema_version": 1, "scope_id": "s", "scope_version": 1,
                                      "resolved_at": "2026-11-04T10:05:00Z", "assets": [],
                                      "excluded": [{"kind": "domain", "ref": "finance", "reason": "tags_unreadable"}],
                                      "error": {"code": "scope_too_large", "count": 905, "cap": 500}})
    estimate = {"scope_id": "s", "scope_version": 1, "plan_version": 1, "questions": 10, "repeats": 2, "personas": 3,
                "asks": 60, "model_calls": dict.fromkeys(("planning", "phrasing", "corroboration", "round_trip",
                                                          "quality", "repair", "rubric"), 0),
                "estimated_cost": {"amount": None, "unit": None, "label": "Proposed"}, "over_cap": False}
    # scope 1.52: each question is asked as base and once per persona, so the asks are questions x repeats x (1 + personas)
    assert sc.CostEstimate.model_validate({**estimate, "asks": 80}).asks == 80
    unbounded = {**estimate, "model_calls": {k: v for k, v in estimate["model_calls"].items() if k != "repair"}}
    with pytest.raises(ValidationError, match="repair"):  # 1.13: no estimate leaves the repair pass out
        sc.CostEstimate.model_validate(unbounded)
    with pytest.raises(ValidationError, match="questions x repeats x \\(1 \\+ personas\\)"):
        sc.CostEstimate.model_validate({**estimate, "asks": 60})  # the old factor (personas, not 1 + personas)
    no_personas = {**estimate, "personas": 0, "asks": 20}  # no registered persona: the base alone is asked
    assert sc.CostEstimate.model_validate(no_personas).asks == 20


def test_wi_m3g_01_a_stored_readiness_without_the_headlines_share_still_reads():
    """scope 1.14: a row resolved before it has no forecast_certified_or_defined_share, and none is made up."""
    old = {"schema_version": 1, "scope_id": "s", "scope_version": 1, "assets": 1, "no_metadata_access": 0,
           "certified_metric_views": 1, "tables_with_comments": 0, "pages": None, "agents": 0, "curated_sql": 0,
           "forecast_governed_or_trusted_share": {"value": 0.5, "label": "Proposed"}}
    read = sc.Readiness.model_validate(old)
    assert read.forecast_certified_or_defined_share is None
    assert "forecast_certified_or_defined_share" not in read.model_dump(mode="json")
    new = {**old, "forecast_certified_or_defined_share": {"value": 0.75, "label": "Proposed"}}
    assert sc.Readiness.model_validate(new).model_dump(mode="json") == {**new, "scope_check": None}


# --- benchmark.yaml ------------------------------------------------------------------------------
@needs_contracts
def test_wi_m3g_01_benchmark_models_are_the_contract_schemas():
    doc = _yaml("benchmark.yaml")
    models = {name: getattr(bm, name) for name in doc["schemas"]}
    problems = []
    for name, model in models.items():
        check(model, doc["schemas"][name], doc, name, problems, [s["id"] for s in doc["key_strengths"]])
    assert problems == []


@needs_contracts
def test_wi_m3g_01_benchmark_lists_are_the_contract_lists():
    doc = _yaml("benchmark.yaml")
    assert bm.KEY_STRENGTHS == tuple(s["id"] for s in doc["key_strengths"])
    assert bm.HEADLINE_STRENGTHS == tuple(doc["headline_strengths"]) == tuple(
        s["id"] for s in doc["key_strengths"] if s["headline"])
    assert bm.CALIBRATION_STRENGTHS == tuple(doc["calibration_strengths"])
    # 1.25: the calibration rule's numbers and reasons have one home, the contract.
    cal = doc["calibration"]
    assert (bm.CALIBRATION_BAR, bm.CALIBRATION_MIN_PAIRS, bm.CALIBRATION_REASONS) == (
        Fraction(cal["bar"]).limit_denominator(1000), cal["min_pairs"], tuple(cal["reasons"]))
    assert bm.STRENGTH_OF_KIND == {s["route_kind"]: s["id"] for s in doc["key_strengths"] if s["route_kind"]
                                   } | {"corroborated_sql": "corroborated"}
    # 1.19: the levels, what each strength reads as, and the route kinds each level may key
    assert bm.LEVELS == tuple(doc["levels"])
    assert bm.LEVEL_OF_STRENGTH == {s["id"]: s["level"] for s in doc["key_strengths"]}
    assert bm.NOT_LEVELS == doc["not_levels"] == {s: c for s, c in bm.NOT_LEVELS.items() if not bm.LEVEL_OF_STRENGTH[s]}
    assert set(bm.LEVEL_OF_STRENGTH.values()) - {None} == set(bm.LEVELS)
    kinds = {k: tuple(s["id"] for s in doc["key_strengths"] if k in s.get("route_kinds", ())) for k in bm.LEVELS_OF_KIND}
    assert bm.LEVELS_OF_KIND == kinds and set(bm.LEVELS_OF_KIND) == set(bm.GOLDEN_ROUTE_KINDS) - {"agent"}
    assert bm.ROUTE_FLAGS == tuple(doc["schemas"]["GoldenRoute"]["properties"]["flags"]["items"]["enum"])
    # 1.20 (F-141 step d): the job writes the levels, routing and draft, never an old word
    assert bm.WRITTEN_STRENGTHS == tuple(doc["written_strengths"]) == (*bm.LEVELS, *bm.NOT_LEVELS)
    for name in ("golden_route_kinds", "curated_sources", "time_grains", "filter_ops", "check_outcomes", "item_states",
                 "item_kinds", "expects", "provenance_origins", "item_from", "reviews", "retired_reasons",
                 "generate_statuses",
                 "generate_phases"):
        assert getattr(bm, name.upper()) == tuple(doc[name]), name
    assert bm.QUALIFICATION_CHECKS == tuple(c["id"] for c in doc["qualification_checks"])
    assert bm.KEY_CHECKS == tuple(c["id"] for c in doc["qualification_checks"] if c["needs_key"])
    assert bm.CODES == tuple(doc["codes"])
    assert bm.GENERATE_ERRORS == tuple((e["phase"], e["code"]) for e in doc["generate_errors"])
    assert set(bm.GENERATE_ERROR_CODES) == {c for _, c in bm.GENERATE_ERRORS} & set(doc["codes"])
    for name in ("CHECK_REASONS", "REPAIR_OUTCOMES", "DECISIONS"):
        assert set(getattr(bm, name)) <= set(doc["codes"]), name
    # Names benchmark.yaml shares with scope.yaml are scope.yaml's (its header).
    assert bm.PATTERN_ID_PATTERN.endswith(f":({'|'.join(sc.SHAPES)})$")
    assert set(bm.ROUTE_ASSET_KINDS) <= set(sc.ASSET_KINDS)
    assert bm.TIME_GRAINS == tuple(t for t in _yaml("scope.yaml")["plan_cell"]["properties"]["time_grain"]["enum"] if t)


@needs_contracts
def test_wi_m3g_01_benchmark_examples_validate():
    ex = _yaml("benchmark.yaml")["examples"]
    item = bm.BenchmarkItem.model_validate(ex["BenchmarkItem"])
    assert item.golden_route.as_of.isoformat() == "2026-10-15"
    assert item.qualification.key_at_generate.executed_at == datetime(2026, 10, 15, 14, 2, 11, tzinfo=timezone.utc)
    assert bm.GenerateSummary.model_validate(ex["GenerateSummary"]).strength_split["governed"] == 52


@needs_contracts
@pytest.mark.parametrize("change, match", [
    ({"golden_route": {"curated": {"source": "agent_benchmark", "ref": "a/b"}}}, "curated is set on kind curated_sql"),
    ({"golden_route": {"group_by": ["fiscal_quarter"]}}, "group_by holds a dimension"),
    ({"golden_route": {"timezone": "EST+5"}}, "iana zone"),
    ({"golden_route": {"run_as": "user"}}, "should match pattern"),
    ({"golden_route": {"as_of": "2026-10-15T00:00:00Z"}}, "iso 8601 date"),
    ({"qualification": {"reasons": ["round_trip:key_not_reproduced"]}}, "reasons is empty exactly when qualified"),
    ({"qualification": {"repair": {"attempted": True, "failed_before": [], "outcome": None}}}, "outcome is null"),
    ({"holdout": "false"}, "valid boolean"),
    ({"benchmark_version": 0}, "greater than or equal"),
    ({"item_id": "g-XYZ"}, "should match pattern"),
    ({"unknown": 1}, "Extra inputs"),
    ({"golden_route": {"schema_version": True}}, "must be the integer 1"),
    ({"golden_route": {"schema_version": 1.0}}, "must be the integer 1"),
    # batch 3 review P2-3: what the item kind and the route fix
    ({"expect": "clarify"}, "expect doesn't fit item_kind keyed"),
    ({"item_kind": "out_of_scope", "expect": "no_data", "key_strength": "draft"},
     "golden_route doesn't fit item_kind out_of_scope"),
    ({"golden_route": None, "key_strength": "draft"}, "golden_route doesn't fit item_kind keyed"),
    ({"item_kind": "follow_up"}, "turns doesn't fit item_kind follow_up"),
    ({"item_kind": "persona"}, "personas doesn't fit item_kind persona"),
    ({"personas": {"finance-analyst": {"expect": "answer"}}}, "personas doesn't fit item_kind keyed"),
    ({"item_kind": "persona", "personas": {"Finance Analyst": {"expect": "answer"}}}, "should match pattern"),
    ({"key_strength": "trusted"}, "key_strength is not the one the route fixes"),
    ({"item_kind": "ambiguous", "expect": "clarify"}, "key_strength is not the one the route fixes"),
    ({"golden_route": {**CORROBORATED, "corroboration": {"models": ["a", "b"], "agreed": False}},
      "key_strength": "corroborated"}, "key_strength is not the one the route fixes"),
    # 1.19: a level only where the route kind allows it; routing and draft take none
    ({"key_strength": "inferred"}, "key_strength is not the one the route fixes"),
    ({"golden_route": CORROBORATED, "key_strength": "certified"}, "key_strength is not the one the route fixes"),
    ({"golden_route": CORROBORATED, "key_strength": "defined"}, "key_strength is not the one the route fixes"),
    ({"item_kind": "ambiguous", "expect": "clarify", "key_strength": "certified"},
     "key_strength is not the one the route fixes"),
    ({"golden_route": {**CORROBORATED, "corroboration": {"models": ["a", "b"], "agreed": False}},
      "key_strength": "inferred"}, "key_strength is not the one the route fixes"),
    ({"golden_route": {"flags": ["deprecated_asset"]}}, "flags is set on kind corroborated_sql only"),
    ({"golden_route": {**CORROBORATED, "flags": ["deprecated_asset", "deprecated_asset"]}, "key_strength": "inferred"},
     "each flag once"),
    ({"golden_route": {**CORROBORATED, "flags": ["stale"]}, "key_strength": "inferred"}, "input should be"),
])
def test_wi_m3g_01_benchmark_item_rules_fail_closed(change, match):
    with pytest.raises(ValidationError, match=f"(?i){match}"):
        bm.BenchmarkItem.model_validate(_changed_item(change))


@needs_contracts
@pytest.mark.parametrize("change", [
    {"item_kind": "out_of_scope", "expect": "no_data", "golden_route": None, "key_strength": "draft"},
    {"item_kind": "ambiguous", "expect": "clarify", "key_strength": "draft"},
    {"item_kind": "persona", "expect": "refusal", "personas": {"finance-analyst": {"expect": "refusal"}}},
    {"item_kind": "follow_up", "turns": ROUTE_AS_TURN_2},
    {"golden_route": CORROBORATED, "key_strength": "corroborated"},
    {"golden_route": {**CORROBORATED, "corroboration": {"models": ["a", "b"], "agreed": False}},
     "key_strength": "draft"},
    # 1.19: the levels beside the old words, until F-141 step d removes the old ones from what's written
    {"key_strength": "certified"},
    {"key_strength": "defined"},
    {"golden_route": CORROBORATED, "key_strength": "inferred"},
    {"golden_route": {**CORROBORATED, "flags": ["deprecated_asset"]}, "key_strength": "inferred"},
])
def test_wi_m3g_01_benchmark_item_kinds_take_their_expect_route_and_strength(change):
    bm.BenchmarkItem.model_validate(_changed_item(change))


@needs_contracts
def test_wi_m3g_01_a_route_stored_before_1_19_reads_with_no_flags_and_its_old_strength_reads_as_its_level():
    stored = _yaml("benchmark.yaml")["examples"]["BenchmarkItem"]
    item = bm.BenchmarkItem.model_validate(stored)
    assert "flags" not in stored["golden_route"]
    assert item.golden_route.flags == [] and item.key_strength == "governed"
    # stored again byte for byte: an empty flags list isn't written; a set one is
    assert item.golden_route.model_dump(mode="json") == bm.GoldenRoute.model_validate(stored["golden_route"]).model_dump(mode="json")
    assert "flags" not in item.golden_route.model_dump(mode="json")
    flagged = bm.GoldenRoute.model_validate({**_changed_item({"golden_route": CORROBORATED})["golden_route"],
                                             "flags": ["deprecated_asset"]})
    assert flagged.model_dump(mode="json")["flags"] == ["deprecated_asset"]
    assert bm.LEVEL_OF_STRENGTH[item.key_strength] == "certified"
    assert [bm.LEVEL_OF_STRENGTH[s] for s in ("trusted", "corroborated", "routing", "draft")] == [
        "certified", "inferred", None, None]
    assert bm.NOT_LEVELS == {"routing": "hand_off_check", "draft": "not_scored"}


def test_wi_m3g_01_localtime_is_no_iana_zone_even_where_the_zone_files_list_it(monkeypatch):
    # batch 3 review P2-4: without tzdata, available_timezones() walks TZPATH, which can hold `localtime`
    monkeypatch.setattr(bm, "available_timezones", lambda: {"localtime", "Europe/Paris"})
    bm._zones.cache_clear()
    try:
        assert not bm.is_iana_zone("localtime") and bm.is_iana_zone("Europe/Paris")
    finally:
        bm._zones.cache_clear()


def test_wi_m3g_01_benchmark_check_reason_is_null_exactly_on_pass():
    bm.Check.model_validate({"check": "non_empty", "outcome": "fail", "reason": "no_rows", "detail": {}})
    for bad in ({"outcome": "pass", "reason": "no_rows"}, {"outcome": "fail", "reason": None},
                {"outcome": "not_run", "reason": None}, {"outcome": "fail", "reason": "made_up"}):
        with pytest.raises(ValidationError):
            bm.Check.model_validate({"check": "non_empty", "detail": {}, **bad})
