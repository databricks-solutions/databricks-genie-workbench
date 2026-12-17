"""Shared helpers for the Genie One Eval contract tests (qa).

Loads the v1 contract files, validates documents against them with a strict
`date-time` checker, and holds qa's own reference rules (citation kinds, the
question-set error format) that the engine's code is later compared with.
The tests here read the contracts and the SPK-06 fixtures only; tests that need
builder modules skip, with a reason, until those modules are on the trunk.
"""

from __future__ import annotations

import calendar
import json
import re
from functools import lru_cache
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

import pytest
from jsonschema import Draft202012Validator, FormatChecker
from referencing import Registry, Resource
from referencing.jsonschema import DRAFT202012

from .contract_yaml import load_yaml

REPO_ROOT = Path(__file__).resolve().parents[3]
CONTRACTS_DIR = REPO_ROOT / "contracts"
FIXTURES_DIR = REPO_ROOT / "packages" / "genie-one-eval" / "tests" / "fixtures" / "mcp"
G1E_SRC = REPO_ROOT / "packages" / "genie-one-eval" / "src" / "genie_one_eval"

# The minimum version each module's tests were written for. Pins hold majors (contracts/README.md):
# a file passes its pin test when its major is the one qa pins (consumers.yaml, or the package
# file's inline `consumers`) and its version is at least this one. An additive minor bump stays
# green; a major bump, or a file older than the tests, fails (`pin_problems`).
PINS = {
    # 1.228: DraftEditResult.proposed_facts after accept_answer.
    # 1.227: Draft.revision_saved, so a Save reply for an already saved revision is confirmed exactly.
    # 1.226: opt-in review reply blocks and their explicit evidence-to-destination binding.
    # 1.92: a verdict on a run's answer, the GET verdict read-back, and ChatNote's three kinds (provisional)
    # 1.86: Chat's routes and the draft question-set routes (the Chat charter requests h and a)
    "api/openapi.yaml": "1.228",
    # 1.15: the operation set, the two obo routes and the optional run fields (the set)
    "uc/genie_one_eval.yaml": "1.42",  # 1.42: expectations_json holds domains and personas; 1.41: scores and diagnoses key on persona; 1.40: observations key_nulls persona: base; 1.39: observations' persona key
    # new in the set; qa pins major 1 (the file's inline consumers). 1.2: qa's codes case reads the three plan
    # refusals (brief_invalid, brief_call_failed, semantics_missing) and the exhaustive list (9a116031); 1.3: and
    # cell_id_invalid (470abb97); 1.4: the table semantics record; 1.5: a comment never defines a measure;
    # 1.6: readiness.scope_check; 1.7: the agent semantics record;
    # 1.8: the merge's more_sources and conflicts; 1.32: the Scope check's inferred_questions, not_built and strong_share_after
    "package/scope.yaml": "1.33",
    "package/benchmark.yaml": "1.0",  # new in the set; qa pins major 1 (the file's inline consumers)
    "package/job_params.yaml": "1.3",  # clear_history is in the closed key set (_history_keys)
    # 1.4: the conversation kind (has_conversation_kind still reads it from the file); the history round landed 1.6
    "package/observation.yaml": "1.19",  # 1.19: citation kind dashboard; 1.18: a live ask's observation; 1.17: reason scoring_pending; 1.16: error code persona_unavailable
    # 1.3: one dataset per YAML version, written once (F-073 option (c), test_wi_m2_03_yaml_import_matches)
    "package/question_set.yaml": "1.12",  # 1.12: the dashboard kind, every source cited; 1.11: expected_answer, provenance origin chat, contract_version
    "package/diagnosis.yaml": "1.2",  # in_measure (ADR-030 option A); the AC-WI-M2-13.1 oracle reads it
    "package/recommendation.yaml": 1,
}

WORKSPACE_HOST = "workspace.example.com"


def load_contract(rel: str) -> dict:
    """Parse one contract file; a missing file fails."""
    path = CONTRACTS_DIR / rel
    assert path.is_file(), f"contract {rel} is missing from {CONTRACTS_DIR}"
    return load_yaml(path)  # Parsed once per process, a fresh copy each call


def contract_version(rel: str, doc: dict) -> Any:
    return doc["info"]["version"] if rel == "api/openapi.yaml" else doc["version"]


def parse_version(value: Any) -> tuple[int, int]:
    """`1`, `"1"`, `"1.4"` -> (major, minor); anything else is an error naming the value."""
    m = re.fullmatch(r"(\d+)(?:\.(\d+))?", str(value).strip())
    assert m, f"not a contract version: {value!r}"
    return int(m.group(1)), int(m.group(2) or 0)


def pinned_major(rel: str) -> int:
    """The major qa pins: consumers.yaml for files it validates, else the file's inline consumers."""
    consumers = load_contract("consumers.yaml")
    pin = (consumers.get(rel) or {}).get("qa")
    if pin is None:
        pin = (load_contract(rel).get("consumers") or {}).get("qa")
    assert pin is not None, f"qa has no pin for {rel} in consumers.yaml or the file's consumers"
    return parse_version(pin)[0]


def pin_problems(rel: str, version: Any, major: int | None = None) -> list[str]:
    """Why `version` breaks qa's pin on `rel`, or [] when it holds."""
    got, floor = parse_version(version), parse_version(PINS[rel])
    major = pinned_major(rel) if major is None else major
    problems = []
    if floor[0] != major:
        problems.append(f"qa's tests are written for {PINS[rel]} but qa pins major {major}")
    if got[0] != major:
        problems.append(f"{rel} is {version}, major {got[0]}; qa pins major {major}: adapt and re-pin")
    elif got < floor:
        problems.append(f"{rel} is {version}, older than the {PINS[rel]} qa's tests were written for")
    return problems


def assert_pin(rel: str, doc: dict) -> None:
    problems = pin_problems(rel, contract_version(rel, doc))
    assert not problems, "; ".join(problems)


# --- strict date-time (RFC 3339), see qa-02-contract-tests-notes ---------------

_DATE_TIME = re.compile(
    r"(\d{4})-(\d{2})-(\d{2})[Tt](\d{2}):(\d{2}):(\d{2})(\.\d+)?([Zz]|([+-])(\d{2}):(\d{2}))"
)


def is_rfc3339_date_time(value: object) -> bool:
    if not isinstance(value, str):
        return True  # format applies to strings only; type is checked separately
    m = _DATE_TIME.fullmatch(value)
    if not m:
        return False
    year, month, day, hour, minute, second = (int(g) for g in m.groups()[:6])
    if not 1 <= month <= 12 or not 1 <= day <= calendar.monthrange(year, month)[1]:
        return False
    if hour > 23 or minute > 59 or second > 60:  # 60 allows a leap second
        return False
    if m.group(9) is not None and (int(m.group(10)) > 23 or int(m.group(11)) > 59):
        return False
    return True


FORMAT_CHECKER = FormatChecker(formats=())
FORMAT_CHECKER.checks("date-time")(is_rfc3339_date_time)


def validator(schema: dict, registry: Registry | None = None) -> Draft202012Validator:
    Draft202012Validator.check_schema(schema)
    kwargs = {"format_checker": FORMAT_CHECKER}
    if registry is not None:
        kwargs["registry"] = registry
    return Draft202012Validator(schema, **kwargs)


def errors(v: Draft202012Validator, instance: object) -> list[str]:
    return sorted(f"{'/'.join(map(str, e.absolute_path)) or '<root>'}: {e.message}" for e in v.iter_errors(instance))


# --- OpenAPI component schemas as JSON Schema 2020-12 -------------------------

OPENAPI_URI = "urn:genie-one-eval:openapi:1"


@lru_cache(maxsize=1)
def _openapi() -> tuple[dict, Registry]:
    doc = load_contract("api/openapi.yaml")
    resource = Resource(contents=doc, specification=DRAFT202012)
    return doc, Registry().with_resource(OPENAPI_URI, resource)


def openapi_doc() -> dict:
    return _openapi()[0]


def api_validator(pointer_or_schema: str | dict) -> Draft202012Validator:
    """Validator for a component (`"RunDetail"`) or an inline schema whose $refs point into the OpenAPI doc."""
    doc, registry = _openapi()
    if isinstance(pointer_or_schema, str):
        schema = {"$ref": f"{OPENAPI_URI}#/components/schemas/{pointer_or_schema}"}
    else:
        schema = _rebase_refs(pointer_or_schema)
    return validator(schema, registry)


def _rebase_refs(node: Any) -> Any:
    if isinstance(node, dict):
        return {
            k: (f"{OPENAPI_URI}{v}" if k == "$ref" and isinstance(v, str) and v.startswith("#") else _rebase_refs(v))
            for k, v in node.items()
        }
    if isinstance(node, list):
        return [_rebase_refs(x) for x in node]
    return node


def resolve(node: dict) -> dict:
    """Follow one local $ref (`#/components/...`) inside the OpenAPI doc."""
    ref = node.get("$ref")
    if not ref:
        return node
    target: Any = openapi_doc()
    for part in ref.lstrip("#/").split("/"):
        target = target[part]
    return target


# --- question-set first-error format (package/question_set.yaml comment) ------

def field_path(parts: list) -> str:
    out = ""
    for p in parts:
        out += f"[{p}]" if isinstance(p, int) else (f".{p}" if out else str(p))
    return out


# `not` rules: the subschema a field may not match, and the reason its contract documents. Keyed by the
# whole subschema, so a contract that changes the rule no longer finds its reason here, and a `not`
# this table doesn't know stays "<field>: not" until qa reads its contract.
NOT_RULES = {
    # question_set 1.3: a scope may not hold a dataset name's version suffix once - is written as _
    json.dumps({"pattern": "[_-]{2}v[0-9a-f]{8}"}, sort_keys=True): "must not contain __v and 8 hex characters",
}


def first_error(v: Draft202012Validator, document: object) -> str | None:
    """The first error as `<field path>: <reason>`, in document order (qa's reading of the contract)."""
    errs = list(v.iter_errors(document))
    if not errs:
        return None
    err = min(errs, key=lambda e: (len(e.absolute_path), [str(p) for p in e.absolute_path]))
    path = list(err.absolute_path)
    if err.validator == "required":
        missing = re.match(r"'([^']+)' is a required property", err.message)
        return f"{field_path(path + [missing.group(1)])}: required"
    if err.validator == "enum":
        return f"{field_path(path)}: must be {' or '.join(map(str, err.validator_value))}"
    if err.validator == "additionalProperties":
        extra = re.search(r"\('([^']+)' (?:was|were) unexpected\)", err.message)
        return f"{field_path(path + [extra.group(1)] if extra else path)}: unknown key"
    if err.validator == "not" and (reason := NOT_RULES.get(json.dumps(err.validator_value, sort_keys=True))):
        return f"{field_path(path)}: {reason}"
    return f"{field_path(path)}: {err.validator}"


# --- citation kinds by URL (package/observation.yaml comment) ----

_AGENT = re.compile(r"/genie/rooms/([0-9a-f]{32})/?")
_TABLE = re.compile(r"/explore/data/([^/]+)/([^/]+)/([^/]+)/?")
_PAGE = re.compile(r"/one/discover/pages/([0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12})/?")
_THREAD = re.compile(r"/one/chat/threads/([^/]+)/?")
_EMBED = re.compile(r"embed-query_(.+)")
_SNIPPET = re.compile(r"snippet-(.+)")
# observation 1.29: a link's text may hold balanced brackets one level deep (CommonMark),
# as fixture q21's "[[Metric] DOT On-Time Definition](…/pages/…)" does; before, that page wasn't read as cited.
MARKDOWN_LINK = re.compile(r"\[((?:[^\[\]]|\[[^\[\]]*\])*)\]\(([^)\s]+)\)")


@lru_cache(maxsize=1)
def has_conversation_kind() -> bool:
    """True when the observation contract on this tree lists the `conversation` citation kind."""
    path = CONTRACTS_DIR / "package" / "observation.yaml"
    if not path.is_file():
        return False
    doc = load_yaml(path)
    return "conversation" in doc["schema"]["properties"]["citations"]["items"]["properties"]["kind"]["enum"]


def classify_citation(url: str) -> tuple[str, str]:
    """(kind, ref) for one cited URL, by the contract's ordered rules; query strings ignored."""
    parts = urlsplit(url)
    if not parts.netloc:
        # observation.yaml@1.1: hostless links first; #snippet-<id> needs no path and a non-empty id.
        if not parts.path and (m := _SNIPPET.fullmatch(parts.fragment)):
            return "snippet", m.group(1)
        return "unknown", url
    if parts.hostname != WORKSPACE_HOST:
        return "web", url
    path = parts.path
    if m := _AGENT.fullmatch(path):
        return "agent", m.group(1)
    if m := _TABLE.fullmatch(path):
        return "table_or_metric_view", ".".join(m.groups())
    if m := _PAGE.fullmatch(path):
        return "page", m.group(1)
    # observation 1.19: the documented dashboard form, not yet proven against a live citation.
    if m := re.fullmatch(r"/sql/dashboardsv3/([0-9a-fA-F]{32})(?:/published)?/?", path):
        return "dashboard", m.group(1).lower()
    if t := _THREAD.fullmatch(path):
        if m := _EMBED.fullmatch(parts.fragment):
            return "query_result", m.group(1)
        # observation.yaml@1.4: a thread link with no #embed-query_ fragment is an earlier
        # conversation, ref = <id>. An empty <id> doesn't match _THREAD and stays unknown.
        if not parts.fragment.startswith("embed-query_") and has_conversation_kind():
            return "conversation", t.group(1)
    return "unknown", url


def oracle_citations(final_answer: str) -> list[dict]:
    """Each distinct cited URL once, in order of first appearance."""
    seen: dict[str, dict] = {}
    for label, url in MARKDOWN_LINK.findall(final_answer or ""):
        if url not in seen:
            kind, ref = classify_citation(url)
            seen[url] = {"kind": kind, "ref": ref, "label": label, "url": url}
    return list(seen.values())


# --- SPK-06 fixtures ----------------------------------------------------------

def fixture_paths() -> list[Path]:
    paths = sorted(FIXTURES_DIR.glob("*.json"))
    assert len(paths) == 20, f"expected the 20 SPK-06 fixtures, found {len(paths)}"
    return paths


def load_fixture(path: Path) -> dict:
    return json.loads(path.read_text())


def tool_calls(fixture: dict, tool: str) -> list[dict]:
    return [e for e in fixture["exchanges"] if (e.get("params") or {}).get("name") == tool]


def structured(exchange: dict) -> dict:
    return ((exchange.get("response") or {}).get("result") or {}).get("structuredContent") or {}
