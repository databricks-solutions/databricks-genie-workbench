"""Offline Genie v2 handoff, not a provisioning client or a qualification check.

An administrator supplies the approved serving namespace and dedicated guide
volume in the portable definition. Neither the volume contents nor the actual
views, warehouse, caller, privileges or effective Agent settings are verified here.
"""

from __future__ import annotations

import json
import re
from itertools import count
from typing import Any

from genie_one_eval.advisor.definition import (
    build_advisor_definition,
    validate_advisor_definition,
)
from genie_one_eval.rules.publication_proofs import unique_fields
from genie_one_eval.rules.published_results import POLICY_VERSION


def _same_json(actual: Any, expected: Any) -> bool:
    """Ignore object key order only. Python equality alone equates False, 0 and 0.0."""
    if type(actual) is not type(expected):
        return False
    if isinstance(expected, dict):
        return actual.keys() == expected.keys() and all(_same_json(actual[k], v) for k, v in expected.items())
    if isinstance(expected, list):
        return len(actual) == len(expected) and all(_same_json(a, b) for a, b in zip(actual, expected))
    return actual == expected


def _canonical_definition(definition: dict[str, Any]) -> dict[str, Any]:
    # Take only explicit coordinates from the input. Rebuild *all* text and
    # queries, then require the entire input (including unused fields) to match.
    match definition:
        case {"data_sources": {
            "tables": [{"identifier": str() as identifier}, _, _, _],
            "volumes": [str() as volume],
        }} if identifier.count(".") == 2:
            catalog, schema, _ = identifier.split(".")
        case _:
            raise ValueError("invalid_advisor_sources")

    canonical = build_advisor_definition(
        serving_catalog=catalog,
        serving_schema=schema,
        knowledge_volume_path=volume,
        policy_version=POLICY_VERSION,
    )
    if not _same_json(definition, canonical):
        raise ValueError("noncanonical_advisor_definition")

    # UC identifiers are case insensitive; preserve the supplied spelling on output.
    parts = volume.casefold().split("/")
    if schema.casefold() == "genie_one_eval" or "genie_one_eval" in parts or parts[-1] in {"raw", "question_sets"}:
        raise ValueError("advisor_engine_source")
    valid, _ = validate_advisor_definition(canonical)
    if not valid:
        raise ValueError("invalid_advisor_definition")
    return canonical


def _advisor_space(definition: dict[str, Any]) -> dict[str, Any]:
    approved = _canonical_definition(definition)
    sources = approved["data_sources"]
    lines = list(approved["instructions"])
    lines.extend(f"{term}: {meaning}" for term, meaning in approved["glossary"].items())
    for pair in approved["paired_examples"]:
        for case in (pair["unsupported_case"], pair["proven_case"]):
            lines.append(f'{case["scenario"]} {case["required_response_rule"]}')

    # Sequential hex IDs preserve the authored order and are unique across sections.
    ids = count(1)
    return {
        "version": 2,
        "config": {
            "sample_questions": [
                {"id": f"{next(ids):032x}", "question": [question]}
                for question in approved["example_questions"]
            ],
        },
        "data_sources": {
            "tables": [
                {
                    "identifier": table["identifier"],
                    "column_configs": [{"column_name": col} for col in sorted(table["columns"])],
                }
                for table in sorted(sources["tables"], key=lambda t: t["identifier"])
            ],
            "volumes": [{
                "path": sources["volumes"][0],
                "description": [f"Genie One Eval guide for policy {POLICY_VERSION}."],
            }],
        },
        "instructions": {
            "text_instructions": [{"id": f"{next(ids):032x}", "content": [f"{line}\n" for line in lines]}],
            # These are complete SELECTs, not Genie filter, expression or measure snippets.
            "example_question_sqls": [
                {
                    "id": f"{next(ids):032x}",
                    "question": [example["description"]],
                    "sql": [example["sql"]],
                    "parameters": [
                        {"name": name, "type_hint": "STRING"}
                        for name in sorted(set(re.findall(r":(\w+)", example["sql"])))
                    ],
                }
                for example in approved["sql_snippets"]
            ],
        },
    }


def serialized_advisor_space(definition: dict[str, Any]) -> str:
    """Render the reviewable serialized_space string or reject a noncanonical definition."""
    return json.dumps(_advisor_space(definition), sort_keys=True, indent=2)


def advisor_space_matches(definition: dict[str, Any], serialized_space: str) -> bool:
    """Compare only the serialized payload, never inferring approval or live readiness."""
    if type(serialized_space) is not str:
        return False
    try:
        actual = json.loads(serialized_space, object_pairs_hook=unique_fields)
        return _same_json(actual, _advisor_space(definition))
    except (ValueError, RecursionError):
        return False
