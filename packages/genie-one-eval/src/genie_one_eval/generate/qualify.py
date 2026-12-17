"""Qualification's gate (WI-M3G-08, F-084, AC-WI-M3G-08.2, 08.5 and 08.7; package/benchmark.yaml 1.1 §4;
interfaces.md 3.3 and 4; lanes/qualify/requirements.md as the lead amended it on 2026-11-08).

``qualify`` runs ``deterministic_checks``, then each item's ``round_trip`` and ``quality``, then one bounded repair
pass (``ported.repair``), and turns the checks into a ``Qualification``: ``qualified``, ``ambiguity_test`` or
``excluded``, one ``Qualified`` per candidate, in input order.

The layering rule (AC-WI-M3G-08.7): each model call's payload is built by one function here, from an allow-list.
- ``round_trip_input``: the question and the asset's metadata (its name, its kind, its columns' name, type and
  comment, a metric view's measure names, and each low-cardinality dimension's values);
- ``quality_input``: the question and the same name and columns, without the values, and (JL-2) the route's measure
  with its owner's definition text (the entry's ``definitions``, which the round trip never gets);
- ``repair_input``: the route's phrase allow-list (``phrase.phrase_input``), the question and the failed checks.
No call gets the key, the route's SQL or any other route field, the restatement, or another item's question. A
metadata entry holding a field off the allow-list is refused before the call, never trimmed.

Fail closed (benchmark 1.1): a check passes only on a listed complete state. What its inputs can't decide is
``fail`` ``undecidable`` with ``detail.undecidable`` naming why; it's never repaired and never an ambiguity test.
``round_trip``'s and ``quality``'s details hold models, families and prompt refs only (and a failed statement's
error class, or the ``mv_lint`` codes of SQL it never sent): never a key value, SQL or model text. ``quality`` is a
pick-one judge (F-128): its callable gives one of ``QUALITY_CHOICES``. A round trip whose answer isn't usable SQL,
or whose SQL the warehouse refused, is undecidable: only a result that differs from the key is a definite miss
(finding C: a metric view needs ``MEASURE()``, and a statement error says nothing about the question). SQL over a
metric view that ``mv_lint`` flags is undecidable ``metric_view_misuse`` before it runs (ADR-055), and SQL over a
table or view that ``table_lint`` flags is undecidable ``table_misuse`` (AC-WI-M3G-26.4, benchmark 1.12).
A planned ambiguous, out-of-scope, follow-up or persona item fails both model checks undecidable ``kind_not_gated``, with
no model call and so no repair: the gate records which checks don't apply to its kind, and it is excluded, never kept
qualified (batch 4 review P1-1). Its key checks are not_run no_key, and its duplicate and leaks_context still run.
A routing item (benchmark 1.18 §4) runs non_empty and row_cap on the agent's rows, duplicate, and leaks_context
against the agent's title and description; its other checks are ``not_run`` ``routing_item``, with no SQL and no
model call, so it is never repaired: its key is the agent's answer to that exact question.
"""

from __future__ import annotations

import json
import re
from contextlib import AbstractContextManager, nullcontext
from dataclasses import dataclass, replace
from typing import Any, Callable, Collection, Mapping, Protocol, Sequence

from genie_one_eval.contracts.benchmark import (
    KEY_CHECKS,
    PATTERN_ID_PATTERN,
    QUALIFICATION_CHECKS,
    Check,
    Qualification,
    Repair,
    model_family,
)
from genie_one_eval.contracts.observation import QueryResult
from genie_one_eval.generate import mv_lint, table_lint
from genie_one_eval.generate.phrase import NO_KEY, PhraseError, gate_question, phrase_input
from genie_one_eval.generate.ported.repair import MAX_REPAIRS, Swept, failed, holds, run_bounded_repair
from genie_one_eval.generate.qualify_checks import (
    ROUTING_ITEM,
    Candidate,
    Executor,
    _complete,
    _leaks_context,
    deterministic_checks,
    error_class,
    later_duplicates,
)
from genie_one_eval.generate.reply import json_text
from genie_one_eval.generate.route import reads_only
from genie_one_eval.jobs import execution_limits
from genie_one_eval.recommend.firewall import normalize
from genie_one_eval.scorers.ai import GraderError, ModelCallCapReached
from genie_one_eval.scorers.exact import ReferenceResult, match_item
from genie_one_eval.scorers.reference import is_no_access
from genie_one_eval.scorers.prompts import GraderPrompt
from genie_one_eval.sqlcheck import SqlParseError, tokenize
from genie_one_eval.store.sql import SqlError

ROUND_TRIP_V1 = GraderPrompt(  # superseded by v2: never names a metric view's measures (finding C)
    "round_trip_sql",
    1,
    "You write one Databricks SQL query that answers a business question. You get one JSON object: the question, "
    "and the metadata of the one asset to query (its full name, its columns with types and comments, and for each "
    "low-cardinality dimension the values it holds). Use only that asset and its listed columns. Match a filter "
    "value to one of the listed values when the question names it, with that value's exact spelling. Write one "
    "read-only SELECT (or WITH ... SELECT), with no comment and no parameter. Reply with one JSON object and "
    'nothing else: {"sql": "the query"}.',
)
QUALITY_V1 = GraderPrompt(  # superseded by v2, the judge
    "question_quality",
    1,
    "You judge one question a user might ask a data assistant. You get the question and the asset it is about "
    "(its name, columns and comments). Answer three things: realistic, \"yes\" when a business user would ask it in "
    "these words; one_reading, \"yes\" when it has exactly one sensible reading against this asset; hints_answer, "
    "\"yes\" when its wording states or implies the answer, a number or a ranking. Reply with one JSON object and "
    'nothing else: {"realistic": "yes" or "no", "one_reading": "yes" or "no", "hints_answer": "yes" or "no", '
    '"rationale": "one sentence"}.',
)
ROUND_TRIP_V2 = GraderPrompt(  # superseded by v3: one metric view rule of mv_lint's eight (ADR-055)
    "round_trip_sql",
    2,
    "You write one Databricks SQL query that answers a business question. You get one JSON object: the question, "
    "and the metadata of the one asset to query (its full name, its kind, its columns with types and comments, for "
    "a metric view the names of its measures, and for each low-cardinality dimension the values it holds). Use only "
    "that asset and its listed columns. On a metric view, read each measure as MEASURE(`name`) and group by the "
    "dimensions the question names; never select a measure bare or aggregate it any other way. Match a filter "
    "value to one of the listed values when the question names it, with that value's exact spelling. Write one "
    "read-only SELECT (or WITH ... SELECT), with no comment and no parameter. Reply with one JSON object and "
    'nothing else: {"sql": "the query"}.',
)
ROUND_TRIP_V3 = GraderPrompt(
    "round_trip_sql",
    3,
    "You write one Databricks SQL query that answers a business question. You get one JSON object: the question, "
    "and the metadata of the one asset to query (its full name, its kind, its columns with types and comments, for "
    "a metric view the names of its measures, and for each low-cardinality dimension the values it holds). Use only "
    "that asset and its listed columns, and group by the dimensions the question names. "
    f"{mv_lint.RULES} Match a filter value to one of the listed values when the question names it, with that "
    "value's exact spelling. Write one read-only SELECT (or WITH ... SELECT), with no comment and no parameter. "
    'Reply with one JSON object and nothing else: {"sql": "the query"}.',
)
QUALITY_CHOICES = ("pass", "judged_unrealistic", "judged_ambiguous", "hints_answer")
QUALITY_V2 = GraderPrompt(
    "question_quality",
    2,
    "You judge one question a user might ask a data assistant.\n"
    "The fields: {{ inputs }}\n"
    "They hold the question and the asset it is about (its name, columns and comments). Pick one:\n"
    "- pass: a business user would ask it in these words, it has exactly one sensible reading against this "
    "asset, and its wording doesn't state or imply the answer.\n"
    "- judged_unrealistic: a business user wouldn't ask it in these words.\n"
    "- judged_ambiguous: it has more than one sensible reading against this asset.\n"
    "- hints_answer: its wording states or implies the answer, a number or a ranking.\n"
    "When more than one fails, pick the first that does. Give one sentence naming what decided it.",
    choices=QUALITY_CHOICES,
)
# question_quality@3 (G4, the lead's walk, 2026-12-07): v2 plus the rules a business user's question obeys. A count of records
# or rows, a count per identifier, a count over a count, and a ratio that makes no sense are not questions a person asks;
# the quantity is named in the asset's own words.
QUALITY_V3 = GraderPrompt(
    "question_quality",
    3,
    "You judge one question a user might ask a data assistant.\n"
    "The fields: {{ inputs }}\n"
    "They hold the question and the asset it is about (its name, columns and comments). Pick one:\n"
    "- pass: a business user would ask it in these words, it has exactly one sensible reading against this "
    "asset, its wording doesn't state or imply the answer, and it asks for a business quantity: an amount, a rate, "
    "a share or an average of a column, grouped by a dimension a person reads (a region, a month, a product), and "
    "named in the asset's own words.\n"
    "- judged_unrealistic: a business user wouldn't ask it in these words. This includes a count of records, rows or "
    "entries; a count per identifier (a ticket number, an id, a code); a count divided by a count, or any ratio of two "
    "counts of the same thing; and a ratio that means nothing to a business user.\n"
    "- judged_ambiguous: it has more than one sensible reading against this asset.\n"
    "- hints_answer: its wording states or implies the answer, a number or a ranking.\n"
    "When more than one fails, pick the first that does. Give one sentence naming what decided it.",
    choices=QUALITY_CHOICES,
)
# G9 (mlflow_conventions 1.54): question_quality@4 adds the degenerate count. A count of everything, with no filter and no
# breakdown, is no business question (the lead's walk: "the total count across everything, with no filters or breakdowns").
QUALITY_V4 = GraderPrompt(
    "question_quality",
    4,
    QUALITY_V3.text.replace(
        "and a ratio that means nothing to a business user.\n",
        "and a ratio that means nothing to a business user. A degenerate count is one too: a count of everything with no "
        "filter and no breakdown by a dimension (a total count across the asset, with nothing else asked).\n"),
    choices=QUALITY_CHOICES,
)
# JL-2 (the human, 2026-12-11; mlflow_conventions 1.71): question_quality@5 judges wording only, against the measure's
# definition. @4's structural rules (a count of records, a count per identifier, a ratio of two counts, the degenerate
# count) are the planner's now (scope 1.56), so a question breaking one is never planned and never reaches the judge.
QUALITY_V5 = GraderPrompt(
    "question_quality",
    5,
    "You judge the wording of one question a user might ask a data assistant.\n"
    "The fields: {{ inputs }}\n"
    "They hold the question, the asset it is about (its name, columns and comments) and the measure it asks for: its "
    "name and its owner's definition (definition null when none is given), or null when it asks for none. What the "
    "question asks for was chosen before you see it; judge only how it is asked. Pick one:\n"
    "- pass: a business user would ask it in these words, it has exactly one sensible reading against this asset and "
    "the measure's definition, and its wording doesn't state or imply the answer.\n"
    "- judged_unrealistic: a business user wouldn't ask it in these words: wording a person doesn't use, such as "
    "a table's or a column's code name written as it is stored, or database words for what the person means.\n"
    "- judged_ambiguous: it has more than one sensible reading against this asset, given the measure's definition, or "
    "with no definition given: a word the definition doesn't settle, or a comparison or period it leaves open.\n"
    "- hints_answer: its wording states or implies the answer, a number or a ranking.\n"
    "When more than one fails, pick the first that does. Give one sentence naming what decided it.",
    choices=QUALITY_CHOICES,
)
ROUND_TRIP = ROUND_TRIP_V3  # what qualify sends
QUALITY = QUALITY_V5
REPAIR_V1 = GraderPrompt(
    "repair_question",
    1,
    "You rewrite one question so that it asks exactly for its route and nothing else. You get one JSON object: the "
    "route's measure, dimensions, filters and time period, the current question, and which checks it failed "
    "(round_trip: another reader got a different answer; quality: unrealistic, ambiguous or hinting at the answer; "
    "leaks_context: it copies text the asset already holds). Write one natural question for that route. Never "
    'state or guess a result value. Reply with one JSON object and nothing else: {"question": "the question"}.',
)

QUESTION_CHECKS = ("leaks_context", "round_trip", "quality")  # the only failures rewording can fix (A-08)
GATED_KINDS = ("keyed",)  # the kinds whose question the model checks can judge
# benchmark 1.61 §5b (F-082, the human's FL-1): a generated item of these kinds with no key is gated by its kind's own
# quality rule, never repaired: the quality answer it qualifies on (an ambiguous question is meant to have two readings).
SPECIAL_PASS = {"out_of_scope": "pass", "ambiguous": "judged_ambiguous"}
NOT_AMBIGUOUS = "not_ambiguous"  # an ambiguous item the judge reads one way: the period's removal made it no question


def special_gated(c) -> bool:
    """benchmark 1.61 §5b: whether ``c`` is a generated out_of_scope or ambiguous item, gated by its kind's own rule."""
    return c.item_kind in SPECIAL_PASS and c.key is None
TABLE_KINDS = ("table", "view")  # an entry with no kind isn't linted: the warehouse judges it, as before 1.12
AMBIGUOUS_ROUND_TRIP = ("key_not_reproduced",)  # a definite miss: an ambiguity test (finding C: only this one)
METADATA_FIELDS = frozenset({"name", "kind", "columns", "measures", "values", "definitions"})  # JL-2: definitions
COLUMN_FIELDS = frozenset({"name", "type_text", "comment"})
_ERROR_CLASS = re.compile(r"\[([A-Z][A-Z0-9_]*(?:\.[A-Z0-9_]+)*)\]")
_PATTERN_ID = re.compile(PATTERN_ID_PATTERN)


class Completer(Protocol):
    """interfaces.md 3.3: one model call, and the gateway route name it calls."""

    model: str

    def __call__(self, prompt: GraderPrompt, payload: dict) -> str: ...


@dataclass(frozen=True)
class Qualified:
    """interfaces.md 3.3: the candidate as the gate keeps it (an ambiguity test's is ambiguous) and its record."""

    candidate: Candidate
    qualification: Qualification


class MetadataError(ValueError):
    """An asset's metadata entry can't be sent: ``args[0]`` is the ``detail.undecidable`` word."""


def _check(check: str, outcome: str, reason: str | None = None, **detail: Any) -> Check:
    return Check(check=check, outcome=outcome, reason=reason, detail=detail)


def _model_of(completer: Any) -> str | None:
    if completer is None:
        return None
    try:
        model = completer.model
    except AttributeError:
        return None
    return model if isinstance(model, str) and model else None


# --- the layering rule: one payload builder per call ----------------------------------------------

def _asset(metadata: Any, asset_ref: str) -> dict:
    """``metadata[asset_ref]``, read whole against the allow-list, or ``MetadataError``."""
    entry = metadata.get(asset_ref) if isinstance(metadata, Mapping) else None
    if entry is None:
        raise MetadataError("no_metadata")
    if not isinstance(entry, Mapping):
        raise MetadataError("bad_metadata")
    columns = entry.get("columns")
    if set(entry) - METADATA_FIELDS or (isinstance(columns, (list, tuple)) and any(
            isinstance(col, Mapping) and set(col) - COLUMN_FIELDS for col in columns)):
        raise MetadataError("metadata_not_allow_listed")
    if columns is None or (isinstance(columns, (list, tuple)) and not columns):
        raise MetadataError("no_metadata")
    if entry.get("name") != asset_ref or not isinstance(columns, (list, tuple)):
        raise MetadataError("bad_metadata")
    out = []
    for col in columns:
        if (not isinstance(col, Mapping) or not isinstance(col.get("name"), str) or not col["name"]
                or not isinstance(col.get("type_text"), str)
                or (col.get("comment") is not None and not isinstance(col["comment"], str))):
            raise MetadataError("bad_metadata")
        out.append({"name": col["name"], "type_text": col["type_text"], "comment": col.get("comment")})
    values = entry.get("values", {})
    names = {col["name"] for col in out}
    if not isinstance(values, Mapping) or any(
            d not in names or not isinstance(vs, (list, tuple)) or not all(isinstance(v, str) for v in vs)
            for d, vs in values.items()):
        raise MetadataError("bad_metadata")
    kind, measures = entry.get("kind"), entry.get("measures", [])
    if (kind is not None and not isinstance(kind, str)) or not isinstance(measures, (list, tuple)) or any(
            not isinstance(m, str) or not m for m in measures) or (measures and kind != "metric_view"):
        raise MetadataError("bad_metadata")
    definitions = entry.get("definitions", {})  # JL-2 (benchmark 1.73): measure name to its owner's definition text
    if not isinstance(definitions, Mapping) or any(
            not isinstance(n, str) or not n or not isinstance(d, str) or not d for n, d in definitions.items()):
        raise MetadataError("bad_metadata")
    return {"name": asset_ref, "kind": kind, "columns": out, "measures": list(measures),
            "values": {d: list(vs) for d, vs in values.items()}}


def round_trip_input(candidate: Candidate, metadata: Mapping[str, dict]) -> dict:
    """The only payload the round-trip call gets: the question, and its asset's allow-listed metadata."""
    return {"question": candidate.question, "asset": _asset(metadata, candidate.asset_ref)}


def quality_input(candidate: Candidate, metadata: Mapping[str, dict]) -> dict:
    """The only payload the quality judge gets: the question, its asset's name and columns, and (JL-2, benchmark 1.73)
    the measure the route asks, by name with its owner's definition text (the metadata entry's ``definitions``, read
    from the asset's semantics by ``levels.owner_definitions``; None when no owner defines it). No measure (no route,
    or a route with none): None."""
    asset = _asset(metadata, candidate.asset_ref)
    name = candidate.route.measure if candidate.route is not None else None
    definition = metadata[candidate.asset_ref].get("definitions", {}).get(name) if name is not None else None
    return {"question": candidate.question, "asset": {"name": asset["name"], "columns": asset["columns"]},
            "measure": None if name is None else {"name": name, "definition": definition}}


def repair_input(candidate: Candidate, failed: Sequence[Check]) -> dict:
    """The only payload the repair call gets: the route's phrase allow-list (no style examples), the question, and
    each failed check with its reason. Raises ``PhraseError`` on a route the phraser couldn't read."""
    route = {k: v for k, v in phrase_input(candidate.route, ()).items() if k != "style_examples"}
    return {**route, "question": candidate.question,
            "failed_checks": [{"check": c.check, "reason": c.reason} for c in failed]}


# --- the answers ---------------------------------------------------------------------------------

def _document(raw: Any) -> Any:
    raw = json_text(raw)  # lane M4: one fenced block around the document is the same answer
    try:
        return json.loads(raw) if isinstance(raw, str) else None
    except (ValueError, RecursionError):
        return None


def _answer_sql(raw: Any) -> str | None:
    """The round trip's SQL: exactly ``{"sql": "<non-empty>"}``, else None."""
    doc = _document(raw)
    if not isinstance(doc, dict) or set(doc) != {"sql"} or not isinstance(doc["sql"], str) or not doc["sql"].strip():
        return None
    return doc["sql"].strip()


def _has_parameter(sql: str) -> bool:
    """A named (``:p`` or ``:`p```, not a ``::`` cast or a ``col:`path``` read) or positional (``?``) marker: run
    with no values, never sent."""
    try:
        tokens = tokenize(sql)
    except SqlParseError:
        return True

    def named(i: int, t) -> bool:
        if t.kind == "param":
            return not (i and tokens[i - 1].text == ":")
        return (t.kind == "ident" and i >= 2 and tokens[i - 1].text == ":"
                and tokens[i - 2].kind == "punct" and tokens[i - 2].text not in (")", "]", ":"))

    return any(named(i, t) or (t.kind == "punct" and t.text == "?") for i, t in enumerate(tokens))


def _error_class(message: Any) -> str | None:
    """A Databricks statement error's class (``[METRIC_VIEW_MISSING_MEASURE_FUNCTION] ...``): the bracketed upper-case
    word it opens with, never the rest of the message."""
    found = _ERROR_CLASS.match(message.strip()) if isinstance(message, str) else None
    return found.group(1) if found else None


# --- round_trip and quality -------------------------------------------------------------------

def _columns(key) -> list[dict]:
    return [{"name": col.name, "type_text": col.type_text} for col in key.columns]


def _round_trip(c: Candidate, *, metadata, execute: Executor, phraser_model, completer,
                phraser_prompt: str | None = None) -> Check:
    model = _model_of(completer)
    detail = {"model": model, "family": model_family(model),
              "phraser_model": phraser_model if isinstance(phraser_model, str) else None,
              "phraser_family": model_family(phraser_model), "prompt": ROUND_TRIP.ref,
              "phraser_prompt": phraser_prompt if isinstance(phraser_prompt, str) else None}

    def undecidable(why: str, **extra) -> Check:
        return _check("round_trip", "fail", "undecidable", **detail, undecidable=why, **extra)

    if c.key is None:
        return _check("round_trip", "not_run", "no_key", **detail)
    if c.item_kind not in GATED_KINDS:
        return undecidable("kind_not_gated")
    if model is None or None in (detail["family"], detail["phraser_family"]) or (
            detail["family"] == detail["phraser_family"]):
        return undecidable("round_trip_model_missing")
    if not _complete(c.key):
        return undecidable("partial_key")
    if not isinstance(c.pattern_id, str) or not _PATTERN_ID.fullmatch(c.pattern_id):
        return undecidable("bad_pattern_id")
    try:
        payload = round_trip_input(c, metadata)
    except MetadataError as exc:
        return undecidable(exc.args[0])
    try:
        raw = completer(ROUND_TRIP, payload)
    except execution_limits.ExecutionStopped:
        raise
    except Exception as exc:  # a gateway error or a timeout: undecided, never the exception's text
        return undecidable("completer_error", cause=_cause(exc))
    sql = _answer_sql(raw)
    if sql is None or _has_parameter(sql) or not reads_only(sql, allowed={c.asset_ref}, must=c.asset_ref):
        return undecidable("unusable_answer")  # the reader didn't write a usable query: nothing about the question
    asset = payload["asset"]
    if asset["kind"] == "metric_view":  # SQL the warehouse refuses on a metric view is never sent (ADR-055)
        violations = mv_lint.lint(sql, asset_ref=c.asset_ref, measures=asset["measures"],
                                  dimensions=[col["name"] for col in asset["columns"]
                                              if col["name"] not in asset["measures"]])
        if violations:
            return _check("round_trip", "fail", "undecidable", **detail, undecidable="metric_view_misuse",
                          violations=list(violations))
    elif asset["kind"] in TABLE_KINDS:  # nor SQL the table builder couldn't have written (benchmark 1.12)
        violations = table_lint.lint(sql, asset_ref=c.asset_ref, columns=[col["name"] for col in asset["columns"]])
        if violations:
            return _check("round_trip", "fail", "undecidable", **detail, undecidable="table_misuse",
                          violations=list(violations))
    try:
        got = execute(sql, run_as=c.route.run_as)
    except SqlError as exc:
        # Only the warehouse's own refusal of the statement, named by its class, is about the reader's SQL. An
        # access refusal, a cancelled statement or a transport error says nothing about it.
        error_class = _error_class(str(exc))
        if error_class and not (exc.access_denied or is_no_access(str(exc))):
            return _check("round_trip", "fail", "undecidable", **detail, undecidable="round_trip_sql_error",
                          error_class=error_class)
        return undecidable("execution_error")
    except Exception:  # a refused identity, a timeout, the SDK: the warehouse didn't judge the SQL
        return undecidable("execution_error")
    if not _complete(got):
        return undecidable("incomplete_result")
    try:
        result = QueryResult(item_id=c.item_id, columns=_columns(got), row_count=got.row_count,
                             rows_sample=[list(r) for r in got.rows_sample], rows_hash=got.rows_hash)
        reference = ReferenceResult(columns=_columns(c.key), rows=[list(r) for r in c.key.rows_sample])
        outcome, diff, _ = match_item(result, reference, order_sensitive=c.pattern_id.endswith(":top_n"),
                                      mode="projection")
    except Exception:  # a cell the row check can't normalise
        return undecidable("compare_error")
    if outcome == "pass":
        return _check("round_trip", "pass", None, **detail)
    if outcome == "fail":  # Wave C fix 8: the row check's closed class for the miss, so a phrasing fault reads apart from a planner's
        return _check("round_trip", "fail", "key_not_reproduced", **detail, diff=diff)
    return undecidable("not_evaluable")


_CAUSE = re.compile(r"[A-Za-z_][A-Za-z0-9_.]*")


def _cause(exc: BaseException) -> str:
    """The class a completer's failure is named by, for the check's ``cause`` (G2: dev showed ``completer_error`` with
    no cause). A judge's ``GraderError`` names its class first (``ValueError: ...``); anything else is its own class.
    Never the text: a class name only."""
    if isinstance(exc, GraderError) and exc.args and isinstance(exc.args[0], str):
        head = exc.args[0].split(":", 1)[0]
        if _CAUSE.fullmatch(head):
            return head
    return error_class(exc)  # the allow-listed class, or "other": never a message


def _ask_once_more(completer, prompt, payload):
    """Wave C fix 7 (yield investigation cause 14): a quality judge call that raises is made once more, a transient
    gateway or timeout fault being the usual cause; a second failure is raised to the caller, its class kept as the cause."""
    try:
        return completer(prompt, payload)
    except execution_limits.ExecutionStopped:
        raise
    except Exception:  # noqa: BLE001 -- the one retry; the failure that stands is the caller's to name
        if execution_limits.single_attempt():
            raise execution_limits.ExecutionStopped("quality_retry_forbidden") from None
        return completer(prompt, payload)


def _quality(c: Candidate, *, metadata, completer) -> Check:
    model = _model_of(completer)
    detail = {"model": model, "family": model_family(model), "prompt": QUALITY.ref}

    def undecidable(why: str, **extra) -> Check:
        return _check("quality", "fail", "undecidable", **detail, undecidable=why, **extra)

    special = special_gated(c)  # benchmark 1.61 §5b: a generated out_of_scope or ambiguous item, the same judge
    if c.item_kind not in GATED_KINDS and not special:
        return undecidable("kind_not_gated")
    if model is None:
        return undecidable("quality_model_missing")
    try:
        payload = quality_input(c, metadata)
    except MetadataError as exc:
        return undecidable(exc.args[0])
    try:
        pick = _ask_once_more(completer, QUALITY, payload)
    except execution_limits.ExecutionStopped:
        raise
    except Exception as exc:  # a judge or gateway error, or a timeout: undecided, never the exception's text
        return undecidable("completer_error", cause=_cause(exc))
    if not isinstance(pick, str) or pick not in QUALITY_CHOICES:
        return undecidable("unusable_answer")
    # the answer that passes is the kind's (SPECIAL_PASS): an ambiguous item read one way fails not_ambiguous
    if pick == (SPECIAL_PASS[c.item_kind] if special else "pass"):
        return _check("quality", "pass", None, **detail)
    return _check("quality", "fail", NOT_AMBIGUOUS if special and pick == "pass" else pick, **detail)


# --- the gate --------------------------------------------------------------------------------

def repairable(checks: Sequence[Check]) -> bool:
    """A repair can help only when every failure is a definite question-level one (A-08) and every other check
    passed or had no key: a route error, a duplicate or an undecidable check can't be fixed by rewording."""
    failed = [c for c in checks if c.outcome == "fail"]
    return (bool(failed) and all(c.check in QUESTION_CHECKS and c.reason != "undecidable" for c in failed)
            and all(c.outcome != "not_run" or c.reason == "no_key" for c in checks))


def _later_duplicate(c: Candidate) -> list[Check]:
    """A candidate whose item_id an earlier one or a carried item holds: excluded on ``duplicate`` alone, with no
    gate model call. Its other checks didn't run because of it; a keyless one's key checks didn't run for want of
    a key."""
    out = []
    for name in QUALIFICATION_CHECKS:
        if name == "duplicate":
            out.append(_check("duplicate", "fail", "duplicate_of", duplicate_of=c.item_id))
        elif name in KEY_CHECKS and c.key is None:
            out.append(_check(name, "not_run", "no_key"))
        else:
            out.append(_check(name, "not_run", "duplicate_of"))
    return out


def _state(checks: list[Check]) -> tuple[str, list[str]]:
    if [c.check for c in checks] != list(QUALIFICATION_CHECKS):
        raise ValueError("a qualification state is read from every qualification check, once each, in order")
    if holds(checks):
        return "qualified", []
    failed = [c for c in checks if c.outcome == "fail"]
    if (len(failed) == 1 and failed[0].check == "round_trip" and failed[0].reason in AMBIGUOUS_ROUND_TRIP
            and holds([c for c in checks if c.check != "round_trip"])):
        return "ambiguity_test", [f"round_trip:{failed[0].reason}"]
    reasons = []
    for c in checks:
        if c.outcome == "fail":
            reasons.append(f"{c.check}:{c.reason}")
        elif c.outcome == "not_run" and c.reason == "route_error":
            error = c.detail.get("error_class")
            reasons.append(f"route_error:{error if isinstance(error, str) and error else 'other'}")
    if not reasons:  # only a not_run that isn't no_key: never excluded without a reason
        reasons = [f"{c.check}:{c.reason}" for c in checks if not holds([c])]
    return "excluded", list(dict.fromkeys(reasons))  # excluded_by_reason counts items, so once per item


def _qualified(swept: Swept, key_at_generate) -> Qualified:
    state, reasons = _state(swept.checks)
    candidate = swept.candidate
    if state == "ambiguity_test":
        candidate = replace(candidate, item_kind="ambiguous", expect="clarify", key_strength="draft")
    return Qualified(candidate, Qualification(schema_version=1, state=state, checks=swept.checks, reasons=reasons,
                                              repair=swept.repair, key_at_generate=key_at_generate))


def qualify(candidates: Sequence[Candidate], *, execute: Executor, contexts: Mapping[str, str],
            metadata: Mapping[str, dict], phraser_model: str | None, round_trip: Completer | None,
            repair: Completer | None, quality: Completer | None = None, max_repairs: int = 1,
            phraser_prompt: str | None = None, carried: Collection[str] = (),
            about: Callable[[Candidate], AbstractContextManager] | None = None,
            checked: Callable[[Candidate, str | None], None] | None = None) -> list[Qualified]:
    """interfaces.md 3.3: one ``Qualified`` per candidate, in order, each with every contract check after at most
    one repair pass. ``quality`` is the quality judge, whose call returns one of ``QUALITY_CHOICES``; None leaves
    quality undecidable (``quality_model_missing``). ``phraser_prompt`` is the ref the questions were phrased with, recorded
    on round_trip. ``max_repairs`` other than 1 is refused. ``carried`` holds the IDs of the items the new version
    carries: each is earlier than every candidate (benchmark 1.7 §5), so a candidate with one fails ``duplicate``
    and runs no other check; carried items collide by item_id only, never by pattern. ``about(c)`` is entered around
    every model call made for ``c`` (F-134: the generate job records each call under its cell). ``checked(c, state)``
    is told each candidate's final state as soon as it's known, and None after a first pass a repair will follow
    (benchmark 1.16 GenerateProgress); what it does or raises never changes the result."""
    if isinstance(max_repairs, bool) or not isinstance(max_repairs, int) or max_repairs != MAX_REPAIRS:
        raise ValueError("max_repairs: the repair pass is bounded at 1")
    candidates = list(candidates)
    about = about or (lambda c: nullcontext())
    once = execution_limits.single_attempt()

    def tell(c: Candidate, checks: list[Check], *, last: bool) -> list[Check]:
        if checked is not None or once:
            to_come = not last and repair is not None and repairable(checks) and not special_gated(c)  # eligible
            # Stop before the next candidate, not after the first pass has spent the rest of its calls.
            if once and to_come:
                raise execution_limits.ExecutionStopped("quality_repair_forbidden")
        if checked is not None:
            try:
                checked(c, None if to_come else _state(checks)[0])
            except Exception:  # noqa: BLE001 - progress is told, never asked
                pass
        return checks

    def question_checks(c: Candidate, checks: list[Check]) -> list[Check]:
        by_id = {check.check: check for check in checks}
        if c.key_strength == "routing" and c.key is not None:  # benchmark 1.18 §4: no model call, so no repair
            by_id["round_trip"] = _check("round_trip", "not_run", ROUTING_ITEM)
            by_id["quality"] = _check("quality", "not_run", ROUTING_ITEM)
            return [by_id[name] for name in QUALIFICATION_CHECKS]
        with about(c):
            by_id["round_trip"] = _round_trip(c, metadata=metadata, execute=execute, phraser_model=phraser_model,
                                              completer=round_trip, phraser_prompt=phraser_prompt)
            by_id["quality"] = _quality(c, metadata=metadata, completer=quality)
        return [by_id[name] for name in QUALIFICATION_CHECKS]

    carried = frozenset(carried)
    first = deterministic_checks([c for c in candidates if c.item_id not in carried], execute=execute,
                                 contexts=contexts)
    later = later_duplicates(candidates)
    passes: list[tuple[Candidate, list[Check]]] = []
    try:
        for i, c in enumerate(candidates):
            passes.append((c, tell(c, _later_duplicate(c) if i in later or c.item_id in carried
                                   else question_checks(c, first[c.item_id]), last=False)))
    except ModelCallCapReached as stop:  # the first pass stopped: the items it finished keep their verdicts
        stop.partial = _unrepaired(passes)
        raise
    if once:
        return _unrepaired(passes)

    def reword(c: Candidate, checks: list[Check]) -> Candidate | None:
        try:
            payload = repair_input(c, [check for check in checks if check.outcome == "fail"])
        except PhraseError:
            return None
        try:
            with about(c):
                raw = repair(REPAIR_V1, payload)
        except Exception:  # a gateway error or a timeout: still failing, never the exception's text
            return None
        try:
            question = gate_question(raw, c.route, key=NO_KEY if c.key is None else c.key)
        except Exception:  # refused by the phrase gate, or an answer it can't read
            return None
        if isinstance(c.question, str) and normalize(question) == normalize(c.question):
            return None
        return replace(c, question=question)

    def recheck(c: Candidate, checks: list[Check]) -> list[Check]:
        return tell(c, question_checks(c, [_leaks_context(c, contexts) if check.check == "leaks_context" else check
                                           for check in checks]), last=True)

    def reword_or_final(c: Candidate, checks: list[Check]) -> Candidate | None:
        new = reword(c, checks)
        if new is None:
            tell(c, checks, last=True)  # still failing: its first pass is what ships
        return new

    def eligible(checks: list[Check]) -> bool:  # run_bounded_repair's rule
        return repair is not None and repairable(checks)

    swept: list[Swept] = []
    try:  # one item at a time: run_bounded_repair's items are independent, so a stop keeps every finished one
        for item in passes:
            # benchmark 1.61 §5b: an out_of_scope or ambiguous item is never repaired (a rewording would change its kind)
            ok = (lambda checks: False) if special_gated(item[0]) else eligible
            swept += run_bounded_repair([item], eligible=ok, reword=reword_or_final, recheck=recheck)
    except ModelCallCapReached as stop:
        stop.partial = [_qualified(s, p[0].key) for s, p in zip(swept, passes)] + _unrepaired(passes[len(swept):])
        raise
    return [_qualified(s, c.key) for s, c in zip(swept, candidates)]


def duplicate_verdict(c: Candidate) -> Qualified:
    """Lane M9: the verdict of a candidate whose item_id a carried item or an earlier candidate holds, as the gate gives
    it (``_later_duplicate``): excluded as its own duplicate, no check run, no model call. The single-asset gate gives
    it itself; generate_entry gives it to a cross candidate, which qualify_cross checks apart from this gate."""
    checks = _later_duplicate(c)
    return _qualified(Swept(c, checks, Repair(attempted=False, failed_before=failed(checks), outcome=None)), c.key)


def _unrepaired(passes: Sequence[tuple[Candidate, list[Check]]]) -> list[Qualified]:
    """The verdicts of items whose first pass finished and that were never repaired: the partial result of a stop
    (WI-M3G-35). Their first pass stands, as an item still failing after its repair does."""
    return [_qualified(Swept(c, checks, Repair(attempted=False, failed_before=failed(checks), outcome=None)), c.key)
            for c, checks in passes]
