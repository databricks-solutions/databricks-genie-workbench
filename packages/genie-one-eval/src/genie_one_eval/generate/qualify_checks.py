"""Qualification's deterministic checks (08.3, 08.4, 08.6; package/benchmark.yaml
1.1 `qualification_checks`; interfaces.md 3.2 and 3.3).

`deterministic_checks` returns, by item_id, seven contract `Check`s in this order: `deterministic`, `non_empty`,
`row_cap`, `literal_values`, `degenerate_key`, `duplicate`, `leaks_context`. The checks execute only through the
injected executor (`execute(sql, *, run_as) -> Key`), and import no route code.

Fail closed (benchmark 1.1, Q-02): a check passes only on a listed complete state. Anything its inputs can't
decide is `fail` `undecidable`, with `detail.undecidable` naming why in one lower_snake word. Such a check is
never a pass and never repaired. An item with no key runs no key check (`not_run` `no_key`). An execution that
raises is `not_run` `route_error`, with `detail.error_class` from the explicit allow-list ``ERROR_CLASSES``, or
`other` (the lead's Q-08 ruling: no reflection grant).
"""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from typing import Any, Mapping, Protocol, Sequence

from databricks.sdk import errors as sdk_errors
from pydantic import ValidationError

from genie_one_eval.contracts.benchmark import (
    ITEM_ID_PATTERN,
    PATTERN_ID_PATTERN,
    Check,
    GoldenRoute,
    Key,
    Provenance,
)
from genie_one_eval.generate import question_rules
from genie_one_eval.generate.measure_sql import values_sql
from genie_one_eval.generate.ported.benchmark_checks import NO_SQL, UNPARSEABLE, shape_findings
from genie_one_eval.recommend.firewall import normalize
from genie_one_eval.sqlcheck import SqlParseError
from genie_one_eval.store.guard import OutsideSchemaError
from genie_one_eval.store.sql import SqlError

ROUTING_ITEM = "routing_item"  # benchmark 1.18 §4: not_run, a routing item's check that doesn't apply

# route_error:<ErrorClass> by an explicit allow-list (the lead's Q-08 ruling: no reflection grant). Subclasses
# come before their parents, so the first isinstance match is the most specific known class; anything else is
# "other". Never the exception's message.
def _openai_classes() -> tuple[tuple[type, str], ...]:
    """benchmark 1.38: the OpenAI SDK's errors, which the generate job's completers meet (the client is
    Auto-Optimize's). The package doesn't depend on the SDK, so where it isn't installed there is nothing to name."""
    try:
        import openai
    except ImportError:
        return ()
    return ((openai.APITimeoutError, "APITimeoutError"), (openai.APIConnectionError, "APIConnectionError"),
            (openai.BadRequestError, "BadRequestError"), (openai.AuthenticationError, "AuthenticationError"),
            (openai.PermissionDeniedError, "PermissionDeniedError"), (openai.NotFoundError, "NotFoundError"),
            (openai.ConflictError, "ConflictError"), (openai.UnprocessableEntityError, "UnprocessableEntityError"),
            (openai.RateLimitError, "RateLimitError"), (openai.InternalServerError, "InternalServerError"),
            (openai.APIStatusError, "APIStatusError"), (openai.APIError, "APIError"))


ERROR_CLASSES: tuple[tuple[type, str], ...] = (
    *_openai_classes(),
    (OutsideSchemaError, "OutsideSchemaError"),  # 1.38: before SqlError, its parent
    (sdk_errors.ResourceDoesNotExist, "ResourceDoesNotExist"),
    (sdk_errors.ResourceAlreadyExists, "ResourceAlreadyExists"),
    (sdk_errors.InvalidParameterValue, "InvalidParameterValue"),
    (sdk_errors.RequestLimitExceeded, "RequestLimitExceeded"),
    (sdk_errors.PermissionDenied, "PermissionDenied"),
    (sdk_errors.Unauthenticated, "Unauthenticated"),
    (sdk_errors.NotFound, "NotFound"),
    (sdk_errors.BadRequest, "BadRequest"),
    (sdk_errors.DeadlineExceeded, "DeadlineExceeded"),
    (sdk_errors.ResourceExhausted, "ResourceExhausted"),  # a TooManyRequests in the SDK
    (sdk_errors.TooManyRequests, "TooManyRequests"),
    (sdk_errors.TemporarilyUnavailable, "TemporarilyUnavailable"),
    (sdk_errors.InternalError, "InternalError"),
    (sdk_errors.Cancelled, "Cancelled"),
    (sdk_errors.OperationFailed, "OperationFailed"),
    (sdk_errors.OperationTimeout, "OperationTimeout"),
    (sdk_errors.DatabricksError, "DatabricksError"),
    (SqlError, "SqlError"),
    (SqlParseError, "SqlParseError"),  # 1.38: before ValueError, its parent
    (json.JSONDecodeError, "JSONDecodeError"),  # 1.38: a reply or record that doesn't parse
    (ValidationError, "ValidationError"),
    (TimeoutError, "TimeoutError"),
    (ConnectionError, "ConnectionError"),
    (PermissionError, "PermissionError"),  # 1.38: the base classes last, each after its subclasses above
    (OSError, "OSError"),
    (RecursionError, "RecursionError"),
    (KeyError, "KeyError"),
    (TypeError, "TypeError"),
    (ValueError, "ValueError"),
)
OTHER_ERROR = "other"


def _engine_classes() -> tuple[tuple[type, str], ...]:
    """1.38: the engine's own classes this check can meet: the route's (IncompleteResult among them, from the
    executor qualify shares with the route) and the model-call failures (scorers/ai.py). Read at call time: the
    route imports this module, so a module-level import would be circular."""
    from genie_one_eval.generate import route
    from genie_one_eval.scorers import ai

    # benchmark 1.40: why a reply had no text, each before NoText, its parent
    return (*route.OWN_CLASSES, (ai._ClientUnavailable, "ClientUnavailable"), (ai._Truncated, "Truncated"),
            (ai._ModelRefusal, "Refused"), (ai._NoText, "NoText"))


def _plain(exc: BaseException) -> str:
    """The allow-listed name of ``exc`` itself: the engine's classes, then ERROR_CLASSES, else other."""
    return next((name for cls, name in (*_engine_classes(), *ERROR_CLASSES) if isinstance(exc, cls)), OTHER_ERROR)


def error_class(exc: BaseException) -> str:
    """The allow-listed class name of ``exc`` for `route_error:<ErrorClass>`, or ``"other"`` (benchmark 1.38). A
    wrapper names what it wraps, outer then inner, each an allow-listed name and never a message:
    ``Exhausted:<the last attempt's class>`` (``Exhausted`` alone when that one isn't on the list),
    ``GenerateCallError:<code>`` (its ``exhausted`` code is ``Exhausted:<inner>``), ``PhraseError:<code>`` (and
    for ``completer_error``, ``:<the completer's name>`` after it)."""
    from genie_one_eval.generate.phrase import CODES as PHRASE_CODES, PhraseError
    from genie_one_eval.scorers import ai

    def inner(cause) -> str | None:
        name = error_class(cause) if isinstance(cause, BaseException) else OTHER_ERROR
        return None if name == OTHER_ERROR else name

    if isinstance(exc, ai._Exhausted):
        last = inner(exc.args[0] if exc.args else None)
        return f"Exhausted:{last}" if last else "Exhausted"
    if isinstance(exc, ai.GenerateCallError):
        code = exc.args[0] if exc.args else None
        if code == "exhausted":
            last = inner(exc.cause)
            return f"Exhausted:{last}" if last else "Exhausted"
        return f"GenerateCallError:{code}" if code in ai.GENERATE_CALL_ERRORS else "GenerateCallError"
    if isinstance(exc, PhraseError):
        code = exc.args[0] if exc.args else None
        if code not in PHRASE_CODES:
            return "PhraseError"
        cause = inner(exc.cause) if code == "completer_error" else None
        return f"PhraseError:{code}:{cause}" if cause else f"PhraseError:{code}"
    return _plain(exc)

SQL_DETAIL_FIELDS = ("condition", "sqlstate", "privilege", "securable_kind", "securable_name")


def sql_detail(exc: BaseException) -> dict:
    """GQ4 (benchmark): a failed statement's closed detail (``store.sql.sql_error_detail``, read at the raise) beside
    its class, so a qualify re-run's route_error says what the warehouse refused; {} for any other exception. A route's stop
    carries the same detail (``route._stop_detail``). Never the message."""
    detail = exc.detail if isinstance(exc, SqlError) else _stop_detail(exc)
    if not isinstance(detail, Mapping):
        return {}
    return {k: v for k, v in detail.items() if k in SQL_DETAIL_FIELDS and isinstance(v, str) and v}


def _stop_detail(exc: BaseException):
    from genie_one_eval.generate import route  # read at call time: the route imports this module

    return route._stop_detail(exc)


def route_error_check(check: str, exc: BaseException) -> Check:
    """A check whose execution raised: ``not_run`` ``route_error``, its allow-listed class and its closed statement detail."""
    return _check(check, "not_run", "route_error", error_class=error_class(exc), **sql_detail(exc))


ROW_CAP = 200  # benchmark 1.1 `row_cap`, Key.rows_sample's maxItems (a test holds it equal to the contract)
ORDER = ("deterministic", "non_empty", "row_cap", "literal_values", "degenerate_key", "duplicate", "leaks_context")
KEY_CHECKS = ("deterministic", "non_empty", "row_cap", "literal_values", "degenerate_key")
LITERAL_OPS = ("eq", "in")  # the ops whose values must exist; between, gte and lte hold bounds (A-11)
_ITEM_ID = re.compile(ITEM_ID_PATTERN)
_PATTERN_ID = re.compile(PATTERN_ID_PATTERN)


class Executor(Protocol):
    """One complete result as a Key, or any exception."""

    def __call__(self, sql: str, *, run_as: str) -> Key: ...


@dataclass(frozen=True)
class Candidate:
    """One phrased, routed item. The entry point builds it from a RouteOutcome and a Phrasing."""

    item_id: str
    cell_id: str
    question: str
    restatement: str
    item_kind: str
    expect: str
    route: GoldenRoute
    key: Key | None
    key_strength: str
    pattern_id: str
    provenance: Provenance
    asset_ref: str
    # benchmark 1.44: a follow_up's later turns (generate.follow_up.CandidateTurn), in turn order;
    # empty for every other kind.
    turns: tuple = ()
    # GQ-5 D2 (benchmark 1.60): the route's measure counts every row (question_rules.counts_every_row over the asset's
    # semantics, set by the entry point that builds the candidate); degenerate_key's count_of_everything reads it.
    counts_every_row: bool = False


def _check(check: str, outcome: str, reason: str | None = None, **detail: Any) -> Check:
    return Check(check=check, outcome=outcome, reason=reason, detail=detail)


def _pass(check: str, **detail: Any) -> Check:
    return _check(check, "pass", None, **detail)


def _fail(check: str, reason: str, **detail: Any) -> Check:
    return _check(check, "fail", reason, **detail)


def _undecidable(check: str, why: str) -> Check:
    return _check(check, "fail", "undecidable", undecidable=why)


def _complete(key: Any) -> bool:
    """A key shown whole: a non-empty hash, and every row in its sample."""
    return (isinstance(key, Key) and bool(key.rows_hash.strip()) and key.row_count == len(key.rows_sample))


# --- execution: deterministic, non_empty, row_cap -----------------------------------------------

def _deterministic(c: Candidate, execute: Executor) -> Check:
    findings = shape_findings(c.route.sql)
    if NO_SQL in findings:
        return _undecidable("deterministic", "no_sql")
    if UNPARSEABLE in findings:
        return _undecidable("deterministic", "unparseable")
    if findings:
        return _fail("deterministic", "results_differ", shapes=list(findings))
    if not c.key.rows_hash.strip():
        return _undecidable("deterministic", "no_rows_hash")
    try:
        again = execute(c.route.sql, run_as=c.route.run_as)
    except Exception as exc:  # the allow-listed class name and its closed detail only, never the message
        return route_error_check("deterministic", exc)
    if not isinstance(again, Key) or not again.rows_hash.strip():
        return _undecidable("deterministic", "no_rows_hash")
    if again.columns != c.key.columns:
        return _fail("deterministic", "results_differ", columns_differ=True)
    if again.rows_hash != c.key.rows_hash:
        return _fail("deterministic", "results_differ", columns_differ=False)
    return _pass("deterministic")


def _non_empty(key: Key) -> Check:
    return _pass("non_empty", row_count=key.row_count) if key.row_count > 0 else _fail("non_empty", "no_rows")


def _row_cap(key: Key) -> Check:
    if key.row_count > ROW_CAP:
        return _fail("row_cap", "over_row_cap", row_count=key.row_count, cap=ROW_CAP)
    return _pass("row_cap", row_count=key.row_count, cap=ROW_CAP)


# --- literal_values ---------------------------------------------------------------------------

def literal_values_sql(asset_ref: str, dimension: str, values: Sequence[str]) -> str | None:
    """The one read-only query that shows which of ``values`` exist (``measure_sql.values_sql``), or None
    when its inputs aren't safe to write."""
    return values_sql(asset_ref, dimension, values=values)


def _as_text(cell: Any) -> str | None:
    if isinstance(cell, str):
        return cell
    if isinstance(cell, int) and not isinstance(cell, bool):
        return str(cell)
    return None


def _literal_values(c: Candidate, execute: Executor) -> Check:
    asked: dict[str, list[str]] = {}
    for f in c.route.filters:
        if f.op in LITERAL_OPS:
            asked.setdefault(f.dimension, [])
            asked[f.dimension] += [v for v in f.values if v not in asked[f.dimension]]
    if not asked:
        return _pass("literal_values", missing=[])
    if not c.route.asset_refs:
        return _undecidable("literal_values", "no_asset")
    asset = c.route.asset_refs[0].ref
    missing: list[str] = []
    for dimension, values in asked.items():
        sql = literal_values_sql(asset, dimension, values)
        if sql is None:
            return _undecidable("literal_values", "unsafe_read")
        try:
            found = execute(sql, run_as=c.route.run_as)
        except Exception as exc:
            return route_error_check("literal_values", exc)
        if not _complete(found) and not (isinstance(found, Key) and found.row_count == 0 and not found.rows_sample):
            return _undecidable("literal_values", "partial_read")
        # a value counts only from the asked column, named in the asset's own case, as Databricks returns it
        if [str(col.name).casefold() for col in found.columns] != [dimension.casefold()]:
            return _undecidable("literal_values", "unexpected_columns")
        if found.row_count > len(values) or any(len(r) != 1 for r in found.rows_sample):
            return _undecidable("literal_values", "unexpected_rows")
        seen = [_as_text(r[0]) for r in found.rows_sample]
        if any(s is None or s not in values for s in seen):
            return _undecidable("literal_values", "unexpected_rows")
        missing += [v for v in values if v not in seen]
    if missing:
        return _fail("literal_values", "literal_not_found", missing=missing)
    return _pass("literal_values", missing=[])


# --- degenerate_key --------------------------------------------------------------------

def _column(key: Key, name: str | None) -> int | None:
    found = [i for i, col in enumerate(key.columns) if col.name == name]
    return found[0] if name and len(found) == 1 else None


def _grouping(c: Candidate, key: Key) -> list[str]:
    """The key's grouping columns: group_by, plus under a grain every other key column but the measure, since the
    time dimension a grain truncates may be unnamed in group_by (review A P1-A)."""
    named = list(c.route.group_by)
    if c.route.time_grain is None:
        return named
    return named + [col.name for col in key.columns if col.name != c.route.measure and col.name not in named]


def _words(text: str) -> str:
    return " ".join(re.findall(r"[a-z0-9]+", text.lower()))


def _constant_column(key: Key, d: str, i: int) -> Check | None:
    """benchmark 1.47: a grouping column that asks nothing the data varies on: every row its own name
    in words (header_value, a header loaded as data), or one distinct value, NULL counting as a value (single_value)."""
    values = [row[i] for row in key.rows_sample]
    if values and all(isinstance(v, str) and _words(v) == _words(d) for v in values):
        return _fail("degenerate_key", "header_value", dimension=d)
    if question_rules.single_valued(values):  # GQ-5 D3: the planner's rule too (scope 1.46 single_valued_dimension)
        return _fail("degenerate_key", "single_value", dimension=d)
    return None


_ROW_COUNT = "COUNT(*)"  # table_semantics.COUNT_ALL: a table's row count, the one measure the writer may alias freely


def _row_count_column(key: Key, groups: Sequence[str]) -> int | None:
    """benchmark 1.64: a row count's key names its aggregate by the writer's
    own alias ("count"), so the measure's name finds nothing. The one column beside the grouping columns is the count;
    two or more are a guess and stay undecidable."""
    rest = [i for i, col in enumerate(key.columns) if col.name not in groups]
    return rest[0] if len(rest) == 1 else None


def _degenerate_key(c: Candidate) -> Check:
    key = c.key
    if not _complete(key):
        return _undecidable("degenerate_key", "partial_key")
    if key.row_count == 0:  # nothing to grade: the non_empty check decides an empty key (not undecidable)
        return _check("degenerate_key", "not_run", "no_rows")
    if any(len(row) != len(key.columns) for row in key.rows_sample):
        return _undecidable("degenerate_key", "row_width")
    groups = _grouping(c, key)
    if c.route.measure is None:  # a lookup (benchmark 1.8): its dimensions are the answer, so none is only NULL
        dims = {d: _column(key, d) for d in groups}
        if not dims or any(i is None for i in dims.values()):
            return _undecidable("degenerate_key", "no_group_column")
        for d, i in dims.items():
            if all(row[i] is None for row in key.rows_sample):
                return _fail("degenerate_key", "null_group_only", dimension=d)
        for d, i in dims.items():
            if (constant := _constant_column(key, d, i)) is not None:
                return constant
        return _pass("degenerate_key", grouped=True)
    m = _column(key, c.route.measure)
    if m is None and c.route.measure == _ROW_COUNT:
        m = _row_count_column(key, groups)
    if m is None:
        return _undecidable("degenerate_key", "no_measure_column")
    valued = [row for row in key.rows_sample if row[m] is not None]
    if not valued:  # grouped or not: a golden answer of NULL is never a key (F-083 P1-1)
        return _undecidable("degenerate_key", "all_measures_null")
    if not groups:
        if c.route.time_grain is not None:
            return _undecidable("degenerate_key", "no_group_column")
        # GQ-5 D2 (benchmark 1.60): a total count across the asset is set aside by rule, before the quality judge
        if question_rules.asks_count_of_everything(c.counts_every_row, group_by=c.route.group_by,
                                                   filters=c.route.filters, time_grain=c.route.time_grain):
            return _fail("degenerate_key", "count_of_everything")
        return _pass("degenerate_key", grouped=False)
    dims = {d: _column(key, d) for d in groups}
    if any(i is None for i in dims.values()):
        return _undecidable("degenerate_key", "no_group_column")
    for d, i in dims.items():
        if all(row[i] is None for row in valued):
            return _fail("degenerate_key", "null_group_only", dimension=d)
    for d, i in dims.items():
        if (constant := _constant_column(key, d, i)) is not None:
            return constant
    return _pass("degenerate_key", grouped=True)


# --- duplicate and leaks_context ----------------------------------------------------------------

def _canonical(candidates: Sequence[Candidate]) -> list[int]:
    """The positions by ascending item_id, then cell_id, then question (benchmark 1.9): "first" and "later" never
    read plan order."""
    def by(i: int) -> tuple[str, ...]:
        c = candidates[i]
        return tuple(v if isinstance(v, str) else "" for v in (c.item_id, c.cell_id, c.question))
    return sorted(range(len(candidates)), key=by)


def _duplicates(candidates: Sequence[Candidate]) -> dict[int, Check]:
    """In ``_canonical`` order: the first item of a pattern_id (or an item_id) is kept; each later one records it."""
    by_pattern: dict[tuple, str] = {}  # benchmark 1.61: one item per pattern_id and item kind
    by_item: dict[str, str] = {}
    out: dict[int, Check] = {}
    for i in _canonical(candidates):
        c = candidates[i]
        if not isinstance(c.item_id, str) or not _ITEM_ID.fullmatch(c.item_id):
            out[i] = _undecidable("duplicate", "bad_item_id")
        elif not isinstance(c.pattern_id, str) or not _PATTERN_ID.fullmatch(c.pattern_id):
            out[i] = _undecidable("duplicate", "bad_pattern_id")
        elif c.item_id in by_item:
            out[i] = _fail("duplicate", "duplicate_of", duplicate_of=by_item[c.item_id])
        elif (c.pattern_id, c.item_kind) in by_pattern:
            out[i] = _fail("duplicate", "duplicate_of", duplicate_of=by_pattern[(c.pattern_id, c.item_kind)])
        else:
            by_pattern[(c.pattern_id, c.item_kind)] = by_item[c.item_id] = c.item_id
            out[i] = _pass("duplicate")
    return out


def leaks_context(question: Any, asset_ref: str, contexts: Mapping[str, str]) -> Check:
    """The leaks_context check of one question against its asset's context text (benchmark.yaml §4). Shared by
    generate's gate and prepare's run-start check, so both read the same rule."""
    if asset_ref not in contexts:
        return _undecidable("leaks_context", "no_context")
    text = contexts[asset_ref]
    if not isinstance(text, str):
        return _undecidable("leaks_context", "bad_context")
    normal = normalize(question) if isinstance(question, str) else ""
    if not normal:
        return _undecidable("leaks_context", "empty_question")
    if f" {normal} " in f" {normalize(text)} ":
        return _fail("leaks_context", "question_in_context")
    return _pass("leaks_context")


def _leaks_context(c: Candidate, contexts: Mapping[str, str]) -> Check:
    return leaks_context(c.question, c.asset_ref, contexts)


# --- the entry --------------------------------------------------------------------------------

def later_duplicates(candidates: Sequence[Candidate]) -> frozenset[int]:
    """The positions of candidates whose item_id an earlier one in ``_canonical`` order already holds: the gate
    excludes them by position, since ``deterministic_checks``' result can hold only one list per item_id."""
    seen: set[str] = set()
    later = set()
    for i in _canonical(candidates):
        if candidates[i].item_id in seen:
            later.add(i)
        seen.add(candidates[i].item_id)
    return frozenset(later)


def deterministic_checks(candidates: Sequence[Candidate], *, execute: Executor,
                         contexts: Mapping[str, str]) -> dict[str, list[Check]]:
    """By item_id, each candidate's seven checks in ``ORDER``. The interface keys by item_id, so when two
    candidates share one, the first's list in ``_canonical`` order is kept. The later one's `duplicate` fail can't
    be returned here, so the gate must drop it by position (``later_duplicates``) and never read the first's list
    for it."""
    duplicates = _duplicates(candidates)
    lists = []
    for i, c in enumerate(candidates):
        if c.key is None:
            checks = [_check(name, "not_run", "no_key") for name in KEY_CHECKS]
        elif c.key_strength == "routing":  # benchmark 1.18 §4: the agent's SQL is never run here
            checks = [_check("deterministic", "not_run", ROUTING_ITEM), _non_empty(c.key), _row_cap(c.key),
                      _check("literal_values", "not_run", ROUTING_ITEM), _check("degenerate_key", "not_run", ROUTING_ITEM)]
        else:
            checks = [_deterministic(c, execute), _non_empty(c.key), _row_cap(c.key), _literal_values(c, execute),
                      _degenerate_key(c)]
        lists.append(checks + [duplicates[i], _leaks_context(c, contexts)])
    out: dict[str, list[Check]] = {}
    for i in _canonical(candidates):
        out.setdefault(candidates[i].item_id, lists[i])
    return out
