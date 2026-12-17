"""Golden routes and their keys (design §6.18 step 3, ADR-044, AC-WI-M3G-05.1, 05.2 and 05.5), to
.harness/sprints/008/ai-engineer/interfaces.md §3.1 and §3.2.

``route_cell`` turns one plan cell into a ``RouteOutcome``: package/benchmark.yaml's ``GoldenRoute`` and ``Key``, or
an exclusion. It follows the cell's route type and its asset's certification (package/scope.yaml
``certification.status``), never the cell's ``forecast_strength`` (F-141, the human's term 2, baae21a53); the key's
level is ``levels``' rule, written itself (benchmark 1.20, F-141 step d):
- a metric_view cell over a view whose certification was read (certified or none): the semantics lane's
  ``measure_sql`` builds the SQL from the view's own names, a lookup's as well (ADR-055), and no completer is called.
  Certified over a certified view, defined over one that isn't (AC-WI-M3G-34.6);
- a table cell over a table whose certification was read, with one curated statement reading it (an agent's
  benchmark SQL or a dashboard dataset): the statement is executed as written, and its key is defined
  (AC-WI-M3G-34.5). No completer is called. Two such statements are ``AmbiguousCurated``;
- else a table cell over such a table whose measure's definition is an owner's (``levels.table_built``, benchmark
  1.22): the table builder (``table_sql``) writes one SELECT from the table's record in ``tables``, checked by
  ``table_lint``, and its key is defined (AC-WI-M3G-26.2). No completer is called. A record the route doesn't hold,
  or holds unlike the cell's semantics, is ``DefinitionUnread``, never corroborated in its place;
- anything else, and every cell over an asset whose certification is unknown or deprecated: corroborated. Two writers
  of different model families write SQL from the route's meaning; both run, and the key exists only when their keys
  agree under the row check's normalisation (inferred). Otherwise draft, no key. A deprecated asset's route is
  flagged ``deprecated_asset`` (AC-WI-M3G-34.2).

``route_agent`` routes a hand-off cell (AC-WI-M3G-05.3): the cell's Genie Agent is asked through the Conversation API
as the evaluation identity, and its SQL and rows are the key, strength ``routing``. An answer naming no conversation
or message is ``AgentUnanswered``, one without SQL ``AgentNoSql``.

Fail closed (lane routes R-01 to R-03):
- every name the route hands the builder or a writer is one of the asset's ``AssetSemantics`` names and passes
  ``semantics.is_field_name``; anything else is refused before any builder, writer or statement call;
- every statement is one read-only SELECT or WITH (``sqlcheck``), and what it reads is accounted for by the
  dashboard relation parser (``generate.scope.query_tables``) against what it may read, before it runs. A curated
  statement the parser can't place refuses the cell, since it may read the asset;
- a writer's statement names only the asset's fields, the asset, its own aliases, SQL words and allow-listed
  functions (``_fields_accounted``), before it runs;
- a writer's or a curated statement over a metric view breaks none of ``mv_lint``'s rules, which ROUTE_SQL_V3 states
  (``mv_lint.RULES``), before it runs: otherwise ``MetricViewMisuse`` (ADR-055);
- a writer's statement over a table breaks none of ``table_lint``'s rules, before it runs: otherwise ``TableMisuse``
  (AC-WI-M3G-26.4; an owner's curated statement is run as written, so the lint isn't its); a metric_view cell over a
  table's semantics (kind ``table``) is ``RouteRefused``;
- a route records its definition's source (``RouteOutcome.definition_source``, WI-M3G-26): the cell's measure's,
  or for a lookup the asset's; the view itself for a metric view. The answer-key level reads it (F-141, ADR-058);
  the stored GoldenRoute doesn't hold it;
- a key comes only from the executor, which builds it with ``key_from_result`` from one complete result;
- an exclusion is ``route_error:<ErrorClass>``: the route's own class, else the shared allow-list's
  (``qualify_checks.error_class``) or ``other``, never an exception's text. ``excluded`` names the entry point's
  exclusions the same way (``PatternRejected``, ``KindNotBuilt``, ``PatternUnnamed``).
"""

from __future__ import annotations

import re
from dataclasses import dataclass, replace
from datetime import datetime, timezone as _tz
from typing import TYPE_CHECKING, Callable, Mapping, Protocol, Sequence

from genie_one_eval import ask, diagnostics, persona_ask
from genie_one_eval.contracts.observation import Observation
from genie_one_eval.contracts.benchmark import (WRITTEN_STRENGTHS, QUESTION_FALLBACK_PATTERN, QUESTION_SOURCES, GoldenRoute,
                                                Key, model_family)
from genie_one_eval.contracts.rows import SAMPLE_ROWS, rows_hash
from genie_one_eval.contracts.scope import SemanticSource
from genie_one_eval.generate import curated_answer, levels, mv_lint, table_lint
from genie_one_eval.generate.curated_sql import CuratedSource as _CuratedSource
from genie_one_eval.generate.measure_sql import MeasureSqlError, measure_sql
from genie_one_eval.generate.qualify_checks import error_class
from genie_one_eval.generate.scope import _AGGREGATES, _SCALAR_FUNCTIONS, query_tables
from genie_one_eval.generate.semantics import is_field_name
from genie_one_eval.generate.table_semantics import (
    COUNT_ALL,
    aggregate_for,
    as_asset_semantics,
    current_flag_like,
    current_row_sql,
    validity_end_like,
)
from genie_one_eval.generate.table_sql import table_sql
from genie_one_eval.scorers.prompts import GraderPrompt
from genie_one_eval.sqlcheck import SqlParseError, is_read_only, tokenize
from genie_one_eval.store.sql import has_result_shape

if TYPE_CHECKING:  # the semantics lane's types (interfaces.md §2); routes read their fields only
    from genie_one_eval.contracts.scope import PlanCell, TableSemantics
    from genie_one_eval.generate.curated_sql import CuratedSource
    from genie_one_eval.generate.semantics import AssetSemantics
    from genie_one_eval.store.sql import SqlResult

ROUTE_TYPES = ("metric_view", "table_sql")
OP_OF = {"eq": "eq", "in": "in", "range": "between"}  # plan_cell ops -> GoldenRoute ops (lane routes A-07)

ROUTE_SQL_V2 = GraderPrompt(  # superseded by v3: no metric view rules, and no lookup or time dimension (ADR-055)
    id="route_sql",
    version=2,
    text=(
        "You write one SQL query that answers a benchmark route over one table or metric view. The input is a JSON "
        "object: the asset's full name, its measures and dimensions (names only), the measure to compute, the "
        "dimensions to group by, the filters (dimension, op, values) and the time grain. Read only that asset, use "
        "only those names, and write one read-only SELECT statement in Databricks SQL: FROM that asset alone, with "
        "at most a plain alias, and no WITH, subquery, JOIN, window or set operation. Reply with the SQL and nothing "
        "else."
    ),
)
ROUTE_SQL_V3 = GraderPrompt(
    id="route_sql",
    version=3,
    text=(
        "You write one SQL query that answers a benchmark route over one table or metric view. The input is a JSON "
        "object: the asset's kind (metric_view or table) and full name, its measures, dimensions and time dimensions "
        "(names only), the measure to compute (null for a lookup, which selects the dimensions to group by and no "
        "measure), the dimensions to group by, the filters (dimension, op, values) and the time grain. A time grain "
        "truncates one time dimension with DATE_TRUNC: the one among the dimensions to group by, else the asset's "
        "only time dimension. Read only that asset, use only those names, and write one read-only SELECT statement "
        "in Databricks SQL: FROM that asset alone, with at most a plain alias, and no WITH, subquery, JOIN, window or "
        f"set operation. {mv_lint.RULES} Reply with the SQL and nothing else."
    ),
)

# v4 (FD-12, the human's decision 2026-12-07): v3 plus the measure's alias. A writer's count came back as "count" beside
# the plan's "COUNT(*)", and the key's measure column was then unnamed (degenerate_key no_measure_column, dev). The alias is
# the plan's measure name, so the key names the measure as the plan does; no column is paired by guess.
ROUTE_SQL_V4 = GraderPrompt(
    id="route_sql",
    version=4,
    text=(
        ROUTE_SQL_V3.text.removesuffix(" Reply with the SQL and nothing else.")
        + " When the measure isn't null, name its aggregate's column with the alias `<measure>` exactly, the measure's"
        " name in backquotes, and name each grouping column as itself; no other alias for either. Reply with the SQL and"
        " nothing else."
    ),
)

# v5 (G4, the lead's walk): v4 plus the aggregate. A candidate measure of a table is its column's SUM or AVG (a rate),
# and a table's row count is COUNT(*); the payload's aggregate says which, so the two writers compute the same measure.
ROUTE_SQL_V5 = GraderPrompt(
    id="route_sql",
    version=5,
    text=(
        ROUTE_SQL_V4.text.removesuffix(" Reply with the SQL and nothing else.")
        + " The payload's aggregate, when it isn't null, is the one aggregate to compute over the measure's own column:"
        " SUM, AVG, or COUNT(*) for a row count. Compute that aggregate and no other. Reply with the SQL and nothing else."
    ),
)


def measure_aggregate(sem, measure: str | None) -> str | None:
    """The aggregate a table cell's measure is computed with (G4, route_sql@5): COUNT for COUNT(*), SUM or AVG for a
    candidate measure of the table, else None (a metric view's own measure, or an owner's definition)."""
    if measure is None or sem is None or sem.kind != "table":
        return None
    if measure == COUNT_ALL:
        return "COUNT"
    source = dict(sem.sources).get(measure)
    return aggregate_for(measure) if source is not None and source.kind == "table_columns" else None


class Execute(Protocol):
    """interfaces.md §3.2: one statement as ``run_as``, to its ``Key``; any failure raises."""

    def __call__(self, sql: str, *, run_as: str) -> Key: ...


class IncompleteResult(Exception):
    """The result isn't shown complete, or isn't a result at all."""


class RouteRefused(Exception):
    """A name, a statement or what it reads is outside what the route may use."""


class AmbiguousCurated(Exception):
    """Two or more curated statements read the cell's asset: the route never chooses between them."""


class NoWriters(Exception):
    """A corroborated cell with no writer pair (``writers=None``): no route can be built."""


class MetricViewMisuse(Exception):
    """A writer's or a curated statement over a metric view that ``mv_lint`` flags: never run, since the warehouse
    refuses it (ADR-055)."""


class TableMisuse(Exception):
    """A writer's statement over a table that ``table_lint`` flags: never run (AC-WI-M3G-26.4)."""


class PatternRejected(Exception):
    """A cell whose pattern_id review rejected (AC-WI-M3G-17.3): the entry point never routes it, or drops its route."""


class KindNotBuilt(Exception):
    """A cell whose route_type has no route builder yet (cross_asset, follow_up, persona, out_of_scope, ambiguous:
    F-080 and F-082 build them). The entry point never routes it. An agent_handoff cell is routed by
    ``route_agent`` (F-079 1.6b), never by ``route_cell``."""


class PatternUnnamed(Exception):
    """A route whose pattern_id can't be named (benchmark.yaml §5: an empty concept, or one off the pattern), so no
    item of it can be stored."""


class AgentUnanswered(Exception):
    """The Genie Agent's answer isn't a completed message naming its conversation and message."""


class NoEvalIdentity(Exception):
    """A hand-off cell with no asking group to ask as: the generate run's config_json names none (ADR-118, AU-4
    decision 2). The route's code is ``no_eval_identity``, kept from the contract's vocabulary."""


class EvalIdentityRejected(Exception):
    """Retired (ADR-118): no evaluation identity is built, so nothing raises this. Kept for the route's error names,
    which the benchmark's history may still hold."""


class RunInProgress(Exception):
    """An evaluation run of the identity is going, so the agent isn't asked (F-144's guard, the human's 1.6b)."""


class RunsUnread(Exception):
    """The runs that could be going can't be read: unknown is never "nothing running"."""


class QuestionUnwritten(Exception):
    """A hand-off cell whose agent has no usable question of its own and no call could write one; ``args[0]`` is a
    lower_snake reason, never workspace or model text."""


class AgentNoSql(Exception):
    """The Genie Agent answered without SQL, so there are no rows to key."""


class DefinitionUnread(Exception):
    """A table cell the builder builds (benchmark 1.22) whose table record, with its definitions' expressions, the
    route doesn't hold, or holds unlike the plan's semantics: never corroborated in its place."""


class CrossKeyError(ValueError):
    """A cross-asset key that can't be built, or doesn't hold (family 1, the human's 2026-11-22 decision (a)).
    ``args[0]`` is a lower_snake code (``cell_shape``, ``shared_dimension_missing``, ``filter_dimension_missing``,
    ``part_kind``, ``part_no_writers``, ``part_not_inferred``, ``part_writer``, ``part_disagree`` (a table part with no
    owner's definition, FD-10 follow-up), ``part_sql``, ``part_columns``,
    ``join_evidence``, ``fan_out``); it never carries source,
    model or warehouse text. A route error (``route_error:CrossKeyError``), never a plan refusal."""


AGENT_ROUTE_TYPE = "agent_handoff"
_FALLBACK = re.compile(QUESTION_FALLBACK_PATTERN)
CROSS_ALIASES = ("numerator", "denominator", "ratio")  # the composed statement's own column names, after the shared one
# benchmark.yaml GoldenRoute.run_as: the evaluation identity holds CAN_RUN on the Genie Agents; the app service
# principal holds none (SPK-30).
AGENT_RUN_AS = "eval_sp"


@dataclass(frozen=True)
class AgentReply:
    """One completed answer of a Genie Agent: its conversation and message, the SQL it ran (None when it ran none),
    and that SQL's result as a ``Key`` (None when the result isn't shown complete)."""

    conversation_id: str
    message_id: str
    sql: str | None
    key: Key | None


class AskAgent(Protocol):
    """Asks one Genie Agent one question through the Conversation API as the evaluation identity, and waits for its
    answer. Any failure raises."""

    def __call__(self, agent_id: str, question: str) -> AgentReply: ...


@dataclass(frozen=True)
class RouteOutcome:
    """interfaces.md §3.1."""

    cell_id: str
    route: GoldenRoute | None
    key: Key | None
    key_strength: str
    excluded: str | None
    definition_source: SemanticSource | None = None
    # G13 (benchmark 1.57 excluded_detail): the exclusion's structured reason beside its class; closed fields, never a message
    excluded_detail: dict | None = None


def _outcome(cell_id, route, key, key_strength, excluded, excluded_detail=None) -> RouteOutcome:
    """A ``RouteOutcome`` holding §3.1's invariants: excluded exactly when there is no route; no key only on a draft
    or an exclusion; a key only with a route; a word the job writes, never an old one (benchmark 1.20). ``excluded_detail``
    (G13): the exclusion's structured reason, closed fields only, and only with an exclusion."""
    if (excluded is None) != (route is not None) or key_strength not in WRITTEN_STRENGTHS:
        raise ValueError("RouteOutcome: excluded exactly when there is no route")
    if (key is None and excluded is None and key_strength != "draft") or (key is not None and route is None):
        raise ValueError("RouteOutcome: no key only on a draft or an exclusion")
    if excluded_detail is not None and excluded is None:
        raise ValueError("RouteOutcome: a detail only with an exclusion")
    return RouteOutcome(cell_id, route, key, key_strength, excluded, excluded_detail=excluded_detail)


def _utc(when: datetime) -> str:
    return when.astimezone(_tz.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def key_from_result(result: "SqlResult", *, executed_at: datetime) -> Key:
    """The ``Key`` of one complete result (interfaces.md §3.1): rows_hash by the row check's normalisation (F-039),
    the first 200 rows. Raises ``IncompleteResult`` on a result not shown complete, or rows without their columns."""
    columns, rows = result.columns, result.rows
    if (result.incomplete is not None or not has_result_shape(result)):
        raise IncompleteResult()
    return Key.model_validate({
        "columns": [{"name": c["name"], "type_text": c["type_text"]} for c in columns], "row_count": len(rows),
        "rows_hash": rows_hash(columns, rows), "rows_sample": [list(r) for r in rows[:SAMPLE_ROWS]],
        "executed_at": _utc(executed_at)})


class _Stop(Exception):
    """Internal: the route stops; ``args[0]`` is the exception class name it is excluded with, and ``args[1]`` (G9, benchmark
    1.54) the closed refusal code that says which check refused it (``route_error_reason``). ``detail`` (G13): the closed
    structured reason beside it (a statement's condition, SQLSTATE and securable, or a RouteRefused cell's field); never a message."""

    detail: dict | None = None  # set by _stop; the guard grants super().__init__() only with no arguments, so no __init__


def _stop(*args, detail: dict | None = None) -> _Stop:
    """A route stop with its structured detail (G13) set beside its class and code."""
    exc = _Stop(*args)
    exc.detail = detail
    return exc


def _stop_detail(exc: BaseException) -> dict | None:
    """The structured reason a route stop carries (G13), or None: a CrossKeyError or another class has none."""
    return exc.detail if isinstance(exc, _Stop) and exc.detail else None


def route_error_reason(exc: BaseException) -> str:
    """The reason a route's own refusal is excluded with (G9, benchmark 1.54): ``<ErrorClass>:<code>`` when the refusal
    carries a closed code (a ``_Stop`` with a code, a cross key's ``CrossKeyError``), else the class alone. Never a message
    or a value: only the code the check names."""
    if isinstance(exc, _Stop):
        return f"{exc.args[0]}:{exc.args[1]}" if len(exc.args) > 1 else str(exc.args[0])
    if isinstance(exc, CrossKeyError) and exc.args:
        return f"CrossKeyError:{exc.args[0]}"
    return _class_name(exc)


# The route's own classes, then the shared allow-list or "other" (benchmark 1.3; no reflection: the engine's
# reflection guard grants this module no type_name).
_OWN_CLASSES = ((IncompleteResult, "IncompleteResult"), (MeasureSqlError, "MeasureSqlError"),
                (PatternRejected, "PatternRejected"), (KindNotBuilt, "KindNotBuilt"), (PatternUnnamed, "PatternUnnamed"),
                (AgentUnanswered, "AgentUnanswered"), (AgentNoSql, "AgentNoSql"), (NoEvalIdentity, "no_eval_identity"),
                (EvalIdentityRejected, "EvalIdentityRejected"), (RunInProgress, "RunInProgress"),
                (RunsUnread, "RunsUnread"), (QuestionUnwritten, "QuestionUnwritten"),
                (DefinitionUnread, "DefinitionUnread"), (CrossKeyError, "CrossKeyError"))
OWN_CLASSES = _OWN_CLASSES  # benchmark 1.38: qualify names them too, from the executor the two share


def _class_name(exc: BaseException) -> str:
    return next((name for cls, name in _OWN_CLASSES if isinstance(exc, cls)), None) or error_class(exc)


def excluded(cell: PlanCell, exc: BaseException) -> RouteOutcome:
    """The exclusion the entry point records for a cell it doesn't route, or drops after routing:
    ``route_error:<ErrorClass>``, the class named as ``route_cell`` names its own."""
    return _outcome(cell.cell_id, None, None, levels.written(cell.forecast_strength),
                    f"route_error:{route_error_reason(exc)}")


def _run(execute: Execute, sql: str, run_as: str) -> Key:
    try:
        key = execute(sql, run_as=run_as)
    except Exception as exc:  # noqa: BLE001 -- R-01 error: the class name only, never the message
        from genie_one_eval.store.sql import SqlError  # G13: a statement's closed detail rides beside the class

        detail = exc.detail if isinstance(exc, SqlError) and exc.detail else None
        raise _stop(_class_name(exc), detail=detail) from None
    if not isinstance(key, Key):
        raise _Stop("IncompleteResult")
    return key


def _reads(sql, allowed: set[str], must: str) -> None:
    """One read-only statement, reading ``must`` and nothing outside ``allowed``, every relation accounted for, and
    calling only built-ins on the closed list: a curated statement runs as the app service principal."""
    if not isinstance(sql, str) or not sql.strip() or not is_read_only(sql):
        raise _Stop("RouteRefused", "statement_not_read_only")
    try:
        objects = set(query_tables(sql))
        calls_allowed = _calls_allowed(tokenize(sql))
    except (OSError, SqlParseError, RecursionError):  # the grammar recurses once per nesting level
        raise _Stop("RouteRefused", "statement_unparsed") from None
    if not calls_allowed:
        raise _Stop("RouteRefused", "call_not_built_in")
    if must not in objects:
        raise _Stop("RouteRefused", "view_not_read")
    if not objects <= allowed:
        raise _Stop("RouteRefused", "reads_outside_view")


def reads_only(sql, *, allowed: set[str], must: str) -> bool:
    """``_reads``' gate as a test, for model SQL outside a route (qualify's round trip): True only when ``sql`` is one
    read-only statement reading ``must`` and nothing outside ``allowed``, calling only built-ins on the closed list."""
    try:
        _reads(sql, allowed, must)
    except _Stop:
        return False
    return True


def _cell_parts(cell) -> tuple[list[str], list[dict]]:
    filters = []
    for f in cell.filters:
        if f.op not in OP_OF or not f.values or not all(isinstance(v, str) for v in f.values):
            raise _Stop("RouteRefused", "filter_shape")
        filters.append({"dimension": f.dimension, "op": OP_OF[f.op], "values": list(f.values)})
    return list(cell.group_by), filters


def _names(cell, sem, group_by: list[str], filters: list[dict]) -> None:
    """Every name the cell asks for is one of the semantics' own (R-03)."""
    measures = {f.name for f in sem.measures}
    dims = {f.name for f in sem.dimensions}
    if not all(is_field_name(n) for n in [*measures, *dims]):
        raise _Stop("RouteRefused", "name_not_field")
    m = cell.measure
    if (m is None and cell.shape != "lookup") or (m is not None and m not in measures):
        raise _Stop("RouteRefused", "measure_not_in_view")
    names = [*group_by, *(f["dimension"] for f in filters)]
    lacking = next((n for n in names if n not in dims), None)
    if lacking is not None:  # G13: the field the view lacks rides beside the refusal (its name, never a value)
        raise _stop("RouteRefused", "group_or_filter_not_in_view", detail={"field": lacking})


# Words a writer's statement may hold besides names: clauses, operators, literals, CAST types and time units.
_SQL_WORDS = frozenset({
    "SELECT", "FROM", "WHERE", "GROUP", "BY", "ORDER", "HAVING", "LIMIT", "AS", "AND", "OR", "NOT", "IN", "BETWEEN",
    "IS", "NULL", "CASE", "WHEN", "THEN", "ELSE", "END", "DISTINCT", "ALL", "ASC", "DESC", "NULLS", "FIRST", "LAST",
    "LIKE", "ILIKE", "TRUE", "FALSE", "WITH", "INTERVAL", "OVER", "PARTITION", "ROWS", "RANGE", "UNBOUNDED",
    "PRECEDING", "FOLLOWING", "CURRENT", "ROW", "FILTER", "STRING", "INT", "INTEGER", "BIGINT", "SMALLINT",
    "TINYINT", "DOUBLE", "FLOAT", "DECIMAL", "BOOLEAN", "YEAR", "QUARTER", "MONTH", "WEEK", "DAY", "HOUR", "MINUTE",
    "SECOND"})
_STAR_AFTER = frozenset({"SELECT", "DISTINCT", "ALL", ",", ".", "("})  # a * here projects columns nobody listed
_CALLS = _AGGREGATES | _SCALAR_FUNCTIONS
# Reserved words before which a parenthesis groups, lists or opens a subquery, never calls. A non-reserved word
# (CURRENT, ROWS, PARTITION...) before "(" is a function name to Databricks, so it isn't here.
_PAREN_WORDS = frozenset({"SELECT", "FROM", "WHERE", "AND", "OR", "NOT", "IN", "IS", "ON", "USING", "JOIN", "UNION",
                          "INTERSECT", "EXCEPT", "MINUS", "CASE", "WHEN", "THEN", "ELSE", "AS", "BY", "EXISTS",
                          "HAVING", "BETWEEN", "LIKE", "ILIKE", "RLIKE", "LATERAL", "WITH", "DISTINCT", "ALL"})
_AFTER_PAREN = frozenset({"OVER", "FILTER"})  # COUNT(*) FILTER (WHERE ...), SUM(x) OVER (...)
_TYPE_PARAMS = frozenset({"DECIMAL", "DEC", "NUMERIC", "VARCHAR", "CHAR"})  # CAST(x AS DECIMAL(18, 2))
_CAST_TYPES = _TYPE_PARAMS | frozenset({"STRING", "INT", "INTEGER", "BIGINT", "SMALLINT", "TINYINT", "DOUBLE", "FLOAT",
                                        "BOOLEAN", "DATE", "TIMESTAMP"})
# Databricks reads a digit-led token as a number only in these shapes (2fa_x, 1e5L are names to its lexer).
_NUMBER = re.compile(r"\d+[lLsSyY]|\d+(\.\d*)?([eE]\d+)?([dDfF]|[bB][dD])?", re.ASCII)


def _calls_allowed(tokens) -> bool:
    """Every call is a built-in on the closed list (batch 1 review Q8): before ``(`` stands punctuation, a reserved
    word of ``_PAREN_WORDS``, OVER or FILTER right after a ``)``, a parameterised type right after AS, or an aggregate
    or scalar built-in not after a dot. A back-quoted, qualified, digit-led or non-ASCII callee never runs."""
    for i, t in enumerate(tokens[:-1]):
        if tokens[i + 1].text != "(" or t.kind == "punct":
            continue
        if t.kind != "word" or (i > 0 and tokens[i - 1].text == ".") or not t.text.isascii():
            return False
        prev = tokens[i - 1] if i > 0 else None
        if (t.value in _PAREN_WORDS or (t.value in _AFTER_PAREN and prev is not None and prev.text == ")")
                or (t.value in _TYPE_PARAMS and prev is not None and prev.kind == "word" and prev.value == "AS")):
            continue
        if t.value not in _CALLS:
            return False
    return True


_ONE_BLOCK = frozenset({"WITH", "JOIN", "WINDOW", "LATERAL", "UNION", "INTERSECT", "EXCEPT", "MINUS", "VALUES", "TABLE",
                        "QUALIFY", "PIVOT", "UNPIVOT", "TABLESAMPLE"})
_AFTER_FROM = frozenset({"WHERE", "GROUP", "HAVING", "ORDER", "LIMIT", "OFFSET"})
_BARE_BUILT_INS = frozenset({"CURRENT_DATE", "CURRENT_TIMESTAMP"})


def _fields_accounted(sql: str, sem, ref: str, also=()) -> bool:  # ``also``: names the route asks for (G11), e.g. a join key
    """A writer's statement reads only the asset's listed fields (review r1 P1-4, batch 1 review P1-1 and its
    re-review). It is one query block, so every name has one scope: a single SELECT whose one FROM (not one inside a
    call, nor IS DISTINCT FROM's) names the asset, with at most a plain alias and then a clause or the end; no
    WITH, subquery, JOIN, window or set operation (ROUTE_SQL_V3 asks for that shape). A dotted name is a field
    qualified by the alias, or by a suffix of the ref when there is none. A bare name is a field, a SQL word, a call
    on the closed list, a select alias where it's defined or alone in the ORDER BY, a CAST type, CURRENT_DATE or
    CURRENT_TIMESTAMP, or DATE / TIMESTAMP before a literal. Anything else, a star outside ``COUNT(*)``, a number
    token Databricks reads as a name, or a parameter refuses. Names compare case-insensitively, as Databricks
    resolves them. So the check reads the statement Databricks will run, a comment, a carriage return, a
    double-quoted string (an identifier under ANSI quoting) and a name outside ASCII (casefold maps ß to ss) refuse."""
    if "--" in sql or "/*" in sql or "\r" in sql:
        return False
    try:
        tokens = tokenize(sql)
    except SqlParseError:
        return False
    if any((t.kind == "string" and t.text.lstrip("rR").startswith('"'))
           or (t.kind in ("word", "ident") and not t.value.isascii()) for t in tokens):
        return False
    if not _calls_allowed(tokens):
        return False
    fields = {f.name.casefold() for f in (*sem.measures, *sem.dimensions)} | {a.casefold() for a in also}
    parts = [p.casefold() for p in ref.split(".")]
    if not tokens or tokens[0].kind != "word" or tokens[0].value != "SELECT":
        return False
    if any(t.kind == "word" and (t.value in _ONE_BLOCK or (t.value == "SELECT" and i > 0)) for i, t in enumerate(tokens)):
        return False

    def name(i: int) -> str | None:
        t = tokens[i] if 0 <= i < len(tokens) else None
        return t.value.casefold() if t is not None and t.kind in ("word", "ident") else None

    def word(i: int) -> str | None:
        t = tokens[i] if 0 <= i < len(tokens) else None
        return t.value if t is not None and t.kind == "word" else None

    def text(i: int) -> str | None:
        return tokens[i].text if 0 <= i < len(tokens) else None

    def sql_word(i: int) -> bool:
        return word(i) is not None and word(i) in _SQL_WORDS

    depth, depths, select_list, order_by = 0, [], [], []
    clause = None  # the outermost query's clause each token is in: "select", "order" or another
    for i, t in enumerate(tokens):
        if t.text == ")":
            depth -= 1
        depths.append(depth)
        if depth == 0 and t.kind == "word":
            if t.value == "SELECT":
                clause = "select"
            elif t.value == "BY" and word(i - 1) == "ORDER":
                clause = "order"
            elif t.value in ("FROM", "WHERE", "GROUP", "HAVING", "LIMIT", "OFFSET", "QUALIFY", "WINDOW", "ORDER"):
                clause = "other"
        select_list.append(clause == "select")
        order_by.append(clause == "order" and t.value != "BY")
        if t.text == "(":
            depth += 1

    chains = {}  # start -> (end, names): a name and every ".name" after it
    i = 0
    while i < len(tokens):
        if name(i) is None:
            i += 1
            continue
        j = i + 1
        while text(j) == "." and name(j + 1) is not None:
            j += 2
        chains[i] = (j, [name(k) for k in range(i, j, 2)])
        i = j

    # The one relation: a FROM at the top level that isn't IS DISTINCT FROM's, then the ref, then at most an alias.
    froms = [k for k in range(len(tokens)) if word(k) == "FROM" and depths[k] == 0 and word(k - 1) != "DISTINCT"]
    if len(froms) != 1 or froms[0] + 1 not in chains or chains[froms[0] + 1][1] != parts:
        return False
    relation = froms[0] + 1
    end = chains[relation][0]
    alias_at = end + 1 if word(end) == "AS" else end
    alias = None
    if (alias_at in chains and chains[alias_at][0] == alias_at + 1 and not sql_word(alias_at)
            and word(alias_at) not in _AFTER_FROM):
        alias, end = name(alias_at), alias_at + 1
    elif alias_at != end:
        return False  # AS with no plain alias after it
    if text(end) is not None and word(end) not in _AFTER_FROM:
        return False  # a column-alias list, a comma join, a sample: anything that renames or adds a relation

    # Databricks reads x.f under any x but the relation's own name as the field f of a table column x.
    qualifier_ok = (lambda head: head == [alias]) if alias is not None else (
        lambda head: head == parts[len(parts) - len(head):])
    select_aliases = {name(s) for s in chains if word(s - 1) == "AS" and depths[s] == 0 and select_list[s]
                      and not sql_word(s)}

    for s, (e, names) in chains.items():
        if s in (relation, alias_at if alias is not None else -1):
            continue
        if len(names) > 1:
            if names[-1] not in fields or not qualifier_ok(names[:-1]):
                return False
            continue
        n = names[0]
        if text(e) == "(" or n in fields or sql_word(s):
            continue  # a call: _calls_allowed checked it
        if word(s - 1) == "AS" and depths[s] == 0 and select_list[s]:
            continue  # a select alias, where it's defined
        if word(s - 1) == "AS" and depths[s] > 0 and word(s) in _CAST_TYPES:
            continue
        if word(s) in _BARE_BUILT_INS or (word(s) in ("DATE", "TIMESTAMP") and e < len(tokens)
                                           and tokens[e].kind == "string"):
            continue
        if (n in select_aliases and depths[s] == 0 and order_by[s] and (word(s - 1) == "BY" or text(s - 1) == ",")
                and (text(e) in (None, ",") or word(e) in ("ASC", "DESC", "NULLS", "LIMIT", "OFFSET"))):
            continue
        return False

    for i, t in enumerate(tokens):
        if t.kind == "param" or (t.kind == "number" and not _NUMBER.fullmatch(t.text)):
            return False
        if (t.text == "*" and t.kind == "punct" and (text(i - 1) in _STAR_AFTER or word(i - 1) in _STAR_AFTER)
                and not (text(i - 1) == "(" and word(i - 2) == "COUNT" and text(i + 1) == ")")):
            return False
    return True


def _clean_sql(text) -> str | None:
    """A writer's answer: the SQL itself, or one fenced block holding only it. Lane M4: one trailing semicolon, the
    statement's own terminator, is dropped (Databricks runs the same statement); a second one, or a statement after
    it, stays, so the route refuses it as before."""
    if not isinstance(text, str):
        return None
    body = text.strip()
    fenced = re.fullmatch(r"```(?:sql)?\s*\n(.*?)\n?```", body, re.S | re.I)
    sql = (fenced.group(1) if fenced else body).strip()
    if sql.endswith(";") and not sql[:-1].rstrip().endswith(";"):
        sql = sql[:-1].rstrip()
    return sql or None


def _route(kind, cell, asset_refs, sql, group_by, filters, *, run_as, as_of, timezone, curated=None,
           corroboration=None, flags=()) -> GoldenRoute:
    return GoldenRoute.model_validate({
        "schema_version": 1, "kind": kind, "asset_refs": asset_refs, "sql": sql, "measure": cell.measure,
        "group_by": group_by, "filters": filters, "time_grain": cell.time_grain, "as_of": as_of,
        "timezone": timezone, "run_as": run_as, "curated": curated, "corroboration": corroboration, "agent": None,
        "accepted_sources": [dict(a) for a in asset_refs], "flags": list(flags)})


def route_cell(cell: "PlanCell", *, semantics: Mapping[str, "AssetSemantics"], curated: Sequence["CuratedSource"],
               execute: Execute, writers: Sequence[Callable[[GraderPrompt, dict], str]] | None, run_as: str,
               as_of: str | None, timezone: str, certification: str,
               tables: Mapping[str, "TableSemantics"] | None = None,
               standings: Mapping[str, str] | None = None) -> RouteOutcome:
    """interfaces.md §3.1. ``semantics`` by asset ref (the scope's assets that have them); ``curated`` the curated
    statements to choose from; ``writers`` a pair of completers, each with ``model``, or None (no model call);
    ``certification`` the cell's asset's ``certification.status`` (package/scope.yaml), as the resolution read it;
    ``tables`` the table records, by asset ref, for the cells the table builder builds (benchmark 1.22)."""
    diagnostics.install()  # an SDK or MLflow record about a refused statement reaches no handler with its text
    if cell.route_type not in ROUTE_TYPES:
        raise ValueError(f"route_type: {cell.route_type}")  # lane routes A-06: a caller error, not an exclusion
    if certification not in levels.CERTIFICATIONS:
        raise ValueError(f"certification: {certification!r}")  # a caller error: no route guesses one
    try:
        outcome = _build(cell, semantics, curated, execute, writers, run_as, as_of, timezone, certification,
                         tables or {}, standings)
        return replace(outcome, definition_source=_definition_source(cell, semantics[cell.asset_ref]))
    except _Stop as stop:
        return _outcome(cell.cell_id, None, None, levels.written(cell.forecast_strength),
                        f"route_error:{route_error_reason(stop)}", excluded_detail=_stop_detail(stop))


def route_agent(cell: "PlanCell", *, question: str, ask: AskAgent, as_of: str | None, timezone: str,
                source: str, fallback: str | None) -> RouteOutcome:
    """AC-WI-M3G-05.3: a hand-off cell's routing key. The cell's Genie Agent is asked ``question`` once, and its SQL
    and rows are kept, strength ``routing``: the key tests whether Genie One routed and relayed faithfully, not
    whether the agent is right. The SQL is kept for display and never run here; it must still be one read-only
    statement (benchmark.yaml GoldenRoute.sql). ``source`` and ``fallback`` are where the question came from
    (benchmark 1.18 GoldenRoute.agent), checked before the ask."""
    diagnostics.install()
    if cell.route_type != AGENT_ROUTE_TYPE:
        raise ValueError(f"route_type: {cell.route_type}")
    if not isinstance(question, str) or not question.strip():
        raise ValueError("question: a hand-off cell's route asks one")
    if source not in QUESTION_SOURCES or (fallback is not None) != (source == "model_written") or (
            fallback is not None and not (isinstance(fallback, str) and _FALLBACK.fullmatch(fallback))):
        raise ValueError("source: off benchmark 1.18 GoldenRoute.agent")
    try:
        return _ask_agent(cell, question.strip(), ask, as_of, timezone, source, fallback)
    except _Stop as stop:
        return _outcome(cell.cell_id, None, None, "routing", f"route_error:{route_error_reason(stop)}")


# scope 1.52 (L5, the human's persona model): the persona cell and its route builder are retired. A persona asks each
# question as its asking group (group_ask.group_for) and its expectation is derived from the group's access at grade
# (scorers/persona.py). ROLE_REFUSED stays in persona_ask's terms only.


@dataclass(frozen=True)
class CrossSpec:
    """One cross-asset question's meaning (benchmark 1.31, family 1): the numerator's view and measure, the denominator's
    view and measure, the shared dimension both carry, and the filters both parts apply (plan ops eq, in, range)."""

    first: str
    first_measure: str
    second: str
    second_measure: str | None  # G5: None for grouped_by (the second view is a dimension table, no measure)
    shared: str
    filters: tuple[tuple[str, str, tuple[str, ...]], ...] = ()
    kind: str = "ratio"  # G5 (benchmark 1.52): ratio (two facts) or grouped_by (a fact per a dimension's attribute)
    attribute: str | None = None  # G5: grouped_by's dimension attribute


def spec_of(cell: "PlanCell") -> CrossSpec:
    """The cross spec a plan cell asks (scope 1.26; G5): its asset and measure, its cross object, its filters. A grouped_by
    cell's attribute is its group_by."""
    if cell.cross is None or not isinstance(cell.measure, str):
        raise CrossKeyError("cell_shape")
    filters = tuple((f.dimension, f.op, tuple(f.values)) for f in cell.filters)
    kind = cell.cross.kind
    attribute = cell.group_by[0] if kind == "grouped_by" and len(cell.group_by) == 1 else None
    return CrossSpec(cell.asset_ref, cell.measure, cell.cross.second, cell.cross.second_measure, cell.cross.shared,
                     filters, kind, attribute)


def compose(first_sql: str, second_sql: str, first_measure: str, second_measure: str, shared: str, *,
            first_cols: tuple[str, str] | None = None, second_cols: tuple[str, str] | None = None) -> str:
    """The one statement the key runs (decision (a)): a CTE over the two parts' statements, inner-joined on the shared
    dimension, the ratio at six decimals (half up), NULL on a zero or missing denominator. ``first_cols`` and
    ``second_cols`` are each part's own (shared, measure) column names; by default the measure's name, as a
    ``measure_sql`` or ``table_sql`` statement names them (an inferred part names its columns as its writer did, G1)."""
    q = lambda name: f"`{name}`"  # noqa: E731 -- one identifier quote, here and in the select list
    (s1, m1), (s2, m2) = first_cols or (shared, first_measure), second_cols or (shared, second_measure)
    ratio = f"CAST(ROUND(part_1.{q(m1)} / NULLIF(part_2.{q(m2)}, 0), 6) AS DECIMAL(38,6))"
    return (f"WITH part_1 AS ({first_sql}), part_2 AS ({second_sql}) "
            f"SELECT part_1.{q(s1)} AS {q(shared)}, part_1.{q(m1)} AS `numerator`, "
            f"part_2.{q(m2)} AS `denominator`, {ratio} AS `ratio` "
            f"FROM part_1 INNER JOIN part_2 ON part_1.{q(s1)} = part_2.{q(s2)}")


def _cross_reads(sql: str, first: str, second: str) -> None:
    """The composed statement reads its two views and nothing else (the parts' own gates ran on each part)."""
    _reads(sql, {first, second}, first)
    try:
        objects = set(query_tables(sql))
    except (OSError, RecursionError):
        raise _Stop("RouteRefused", "statement_unparsed") from None
    if second not in objects:
        raise _Stop("RouteRefused", "second_view_not_read")


# G11 (benchmark 1.54): the bare words a grouped_by composed statement holds: its clauses, its two part aliases, the calls it
# makes and the validity literals. Every other bare word refuses.
_GROUPED_WORDS = frozenset({"WITH", "AS", "SELECT", "FROM", "INNER", "JOIN", "ON", "GROUP", "BY", "WHERE", "HAVING", "SUM",
                            "COUNT", "DISTINCT", "PART_1", "PART_2", "TRUE", "FALSE", "IS", "NULL", "OR", "AND", "NOT",
                            "CURRENT_DATE"})


def _tokens_or_none(sql: str) -> list:
    """The tokens of ``sql``, or none when it doesn't lex (the caller's own check then refuses it)."""
    try:
        return tokenize(sql)
    except SqlParseError:
        return []


def grouped_fields_accounted(sql: str, allowed) -> bool:
    """G11 (benchmark 1.54): a grouped_by composed statement reads only the names the cross asks for. Every backticked name
    is one of ``allowed`` (the fact's measure, the join key on both sides, the dimension's attribute, the validity column
    when the dimension has one, the output alias ``value``, the views' name parts); every bare word is one of
    ``_GROUPED_WORDS``. The statement is the route's own, so a name outside this list is a route fault, never run."""
    try:
        tokens = tokenize(sql)
    except SqlParseError:
        return False
    names = {a.casefold() for a in allowed}
    for t in tokens:
        if t.kind == "ident" and t.value.casefold() not in names:
            return False
        if t.kind == "word" and t.value not in _GROUPED_WORDS and t.value.casefold() not in names:
            return False
    return True


def _cross_key_shape(key: Key, shared: str) -> None:
    """The executed key holds the shared dimension and the three ratio columns, and when it is shown whole, the shared
    dimension holds each value once: a repeated value is a fan-out, never kept."""
    if [c.name for c in key.columns] != [shared, *CROSS_ALIASES]:
        raise CrossKeyError("part_columns")
    if key.row_count == len(key.rows_sample):
        values = [str(row[0]) for row in key.rows_sample]
        if len(set(values)) != len(values):
            raise CrossKeyError("fan_out")


def _part_level(sem: "AssetSemantics", measure: str, certification: str) -> tuple[str, str]:
    """A cross part's (level, reason) (FD-10): a metric view's by its certification, a table's by its owner's definition of
    ``measure``. The planner forecasts by the same two functions (``plan._part_forecast``)."""
    if sem.kind == "metric_view":
        return levels.part_forecast(certification)
    return levels.table_part_forecast(sem, measure, certification)


def _same_record(record, ref: str, sem) -> bool:
    """Whether a table record is the one the plan read: its asset is ``ref`` and it reads as the plan's semantics. A record
    holding a comment's measure (TableSemanticsError) is never the plan's."""
    try:
        return record is not None and record.asset_ref == ref and as_asset_semantics(record) == sem
    except ValueError:
        return False


def _table_part_sql(ref: str, measure: str, shared: str, filters: list, sem, tables) -> str:
    """A table cross part's statement (FD-10): table_sql's over the record the plan read, grouped by the shared dimension
    and filtered as the cross cell asks. A record unlike the plan's is refused as a route error, never built."""
    record = tables.get(ref)
    if not _same_record(record, ref, sem):
        raise CrossKeyError("definition_unread")
    return table_sql(record, measure, group_by=[shared], filters=filters)


def _inferred_part_sql(ref: str, measure: str, shared: str, filters: list, sem, writers, execute, run_as: str,
                       inferred: dict | None) -> tuple[str, tuple[str, str]]:
    """A table cross part with no owner's definition (FD-10 follow-up): the same writers, prompt and agreement rule as a
    table cell's corroborated route (``_corroborate``), over the part's own statement, grouped by the shared dimension and
    filtered as the cross cell asks. Its two statements must agree on their key, whose columns are the shared dimension
    and the measure, or the part is refused. The agreed statement is kept in ``inferred``, so the round trip and the
    deterministic check reuse it: a part is asked of the models once per run."""
    cache_key = (ref, measure, shared, tuple((f["dimension"], f["op"], tuple(f["values"])) for f in filters))
    if inferred is not None and cache_key in inferred:
        return inferred[cache_key]  # (sql, its column names)
    if writers is None or len(writers) != 2:
        raise CrossKeyError("part_no_writers")
    models = [w.model for w in writers]
    if not all(isinstance(m, str) and m for m in models) or len(set(models)) < 2:
        raise CrossKeyError("part_no_writers")
    families = [model_family(m) for m in models]
    if not all(families) or families[0] == families[1]:
        raise CrossKeyError("part_not_inferred")  # one family, or one unknown: no corroboration, as for a table cell
    payload = {"kind": "table", "asset": ref, "measures": [f.name for f in sem.measures],
               "dimensions": [f.name for f in sem.dimensions],
               "time_dimensions": [f.name for f in sem.time_dimensions], "measure": measure,
               "group_by": [shared], "filters": filters, "time_grain": None,
               "aggregate": measure_aggregate(sem, measure)}
    sqls = []
    for w in writers:
        try:
            text = w(ROUTE_SQL_V5, dict(payload))
        except Exception:  # noqa: BLE001 -- R-02 error: the part is refused, no gateway text kept
            raise CrossKeyError("part_writer") from None
        sql = _clean_sql(text)
        if sql is None:
            raise CrossKeyError("part_writer")
        _reads(sql, {ref}, ref)  # anything but one read-only statement over the table is never run
        # the corroborated route's own check, over the same statements; G11: the join key the statement groups by is asked for
        if not _fields_accounted(sql, sem, ref, also=(shared,)):
            raise _Stop("RouteRefused", "field_not_accounted")
        if _table_misuse(sql, sem, also=(shared,)):
            raise _Stop("TableMisuse")
        sqls.append(sql)
    keys = [_run(execute, s, run_as) for s in sqls]
    if not _agree(*keys):
        raise CrossKeyError("part_disagree")
    result = (sqls[0], _part_columns(keys[0], shared))
    if inferred is not None:
        inferred[cache_key] = result
    return result


def _part_columns(key: Key, shared: str) -> tuple[str, str]:
    """The writer's own names for the shared dimension and the measure, from the agreed key's two columns. A writer may
    alias its count otherwise than the measure's name (``COUNT(*)`` as ``count``), so the composed statement names the
    columns as the writer did. Refused ``part_columns`` unless the key is the shared dimension and one more column."""
    names = [col.name for col in key.columns]
    if len(names) != 2:
        raise CrossKeyError("part_columns")
    matches = [n for n in names if n.casefold() == shared.casefold()]
    if len(matches) != 1:
        raise CrossKeyError("part_columns")
    shared_col = matches[0]
    return shared_col, names[1] if names[0] == shared_col else names[0]


def _table_ref(ref: str) -> str:
    return ".".join(f"`{p}`" for p in ref.split("."))


def _grouped_route(spec: CrossSpec, *, semantics: Mapping[str, "AssetSemantics"], certification: Mapping[str, str],
                   evidence: Sequence[str], execute: Execute, run_as: str, as_of: str | None, timezone: str,
                   tables: Mapping[str, object] | None = None, writers=None, inferred: dict | None = None
                   ) -> tuple[GoldenRoute, Key, str]:
    """A grouped_by cross (G5, the lead's walk): the fact's measure per the shared key, joined to the dimension table's
    attribute on that key, summed per attribute. The fact is a metric view (MEASURE() per key, its key a dimension), a
    table's owner-defined measure (table_sql's statement, Defined), or a table's candidate measure (the agreed statement of
    two writers, Inferred, as a ratio's table part is). The dimension part is the attribute and the key, distinct. A key
    with two attributes would double count, so a probe refuses it (fan_out) before the join runs. The level is the weakest
    part's and the join's (``levels.cross_forecast``)."""
    fact, dim = semantics.get(spec.first), semantics.get(spec.second)
    if fact is None or fact.asset_ref != spec.first or fact.kind not in ("metric_view", "table"):
        raise CrossKeyError("part_kind")
    if dim is None or dim.asset_ref != spec.second or dim.kind != "table":
        raise CrossKeyError("part_kind")
    attr, shared, measure = spec.attribute, spec.shared, spec.first_measure
    if not isinstance(attr, str) or not is_field_name(attr) or attr == shared or attr in CROSS_ALIASES:
        raise CrossKeyError("cell_shape")
    if shared not in {f.name for f in dim.dimensions} | set(dim.keys) or shared not in {
            f.name for f in fact.dimensions} | set(fact.keys):
        raise CrossKeyError("shared_dimension_missing")
    if attr not in {f.name for f in dim.dimensions}:
        raise CrossKeyError("filter_dimension_missing")
    try:
        join = levels.join_level(list(evidence))
    except ValueError:
        raise CrossKeyError("join_evidence") from None
    if fact.kind == "metric_view":
        if shared not in {f.name for f in fact.dimensions}:
            raise CrossKeyError("key_not_dimension")
        try:
            fact_sql = measure_sql(semantics[spec.first], measure, group_by=[shared])
        except MeasureSqlError:
            raise CrossKeyError("part_sql") from None
        fact_names = (shared, measure)
        fact_part = levels.part_forecast(certification[spec.first])
    else:
        if measure is None or measure == COUNT_ALL:
            raise CrossKeyError("part_not_candidate")  # a row count is no measure to sum per attribute
        if levels.table_built(fact, measure, certification[spec.first]):
            if shared not in {f.name for f in fact.dimensions}:  # table_sql groups by a dimension; a key's type isn't kept
                raise CrossKeyError("key_not_dimension")
            try:
                fact_sql = _table_part_sql(spec.first, measure, shared, [], fact, tables)
            except MeasureSqlError:
                raise CrossKeyError("part_sql") from None
            fact_names = (shared, measure)
        else:  # no owner's definition: the agreed statement of two writers, as a ratio's table part (FD-10 follow-up)
            fact_sql, fact_names = _inferred_part_sql(spec.first, measure, shared, [], fact, writers, execute, run_as,
                                                      inferred)
        _reads(fact_sql, {spec.first}, spec.first)
        fact_part = levels.table_part_forecast(fact, measure, certification[spec.first])
    dim_table = _table_ref(spec.second)
    # G9 (benchmark 1.54): a dimension with validity columns is joined on its current row, the filter named in the SQL
    current = current_row_sql([(f.name, f.type) for f in dim.dimensions])
    where = f" WHERE {current}" if current else ""
    dim_sql = f"SELECT `{shared}`, `{attr}` FROM {dim_table}{where} GROUP BY `{shared}`, `{attr}`"
    _reads(dim_sql, {spec.second}, spec.second)
    probe = (f"SELECT `{shared}` FROM {dim_table}{where} GROUP BY `{shared}` "
             f"HAVING COUNT(DISTINCT `{attr}`) > 1")
    _reads(probe, {spec.second}, spec.second)
    if _run(execute, probe, run_as).row_count > 0:
        raise CrossKeyError("fan_out")  # a key with two attributes would count its fact twice
    fact_key, fact_measure = fact_names  # each part's own (shared, measure) column names
    composed = (f"WITH part_1 AS ({fact_sql}), part_2 AS ({dim_sql}) "
                f"SELECT part_2.`{attr}` AS `{attr}`, SUM(part_1.`{fact_measure}`) AS `value` "
                f"FROM part_1 INNER JOIN part_2 ON part_1.`{fact_key}` = part_2.`{shared}` "
                f"GROUP BY part_2.`{attr}`")
    # G11 (benchmark 1.54): the composed statement reads exactly the fields the cross asks for
    validity = {f.name for f in dim.dimensions if current_flag_like(f.name) or validity_end_like(f.name)} if current else set()
    # the fact's own statement (table_sql's, or a writer's agreed one) was checked when it was built: its names are the fact's
    # an owner's expression may write its column bare (SUM(amount)), so both kinds count
    fact_names = {t.value for t in _tokens_or_none(fact_sql) if t.kind in ("ident", "word")}
    allowed = {measure, shared, attr, fact_key, fact_measure, "value", *validity, *fact_names,
               *spec.first.split("."), *spec.second.split(".")}
    if not grouped_fields_accounted(composed, allowed):
        raise _Stop("RouteRefused", "composed_field_not_accounted")
    _cross_reads(composed, spec.first, spec.second)
    key = _run(execute, composed, run_as)
    if [c.name for c in key.columns] != [attr, "value"]:
        raise CrossKeyError("part_columns")
    dim_part = levels.lookup_part_forecast(certification[spec.second])
    level, _ = levels.cross_forecast([fact_part, dim_part], list(evidence))
    strongest = next(e for e in levels.JOIN_EVIDENCE if e in evidence)
    cross = {"parts": [{"asset_ref": spec.first, "measure": measure, "level": fact_part[0]},
                       {"asset_ref": spec.second, "measure": None, "level": dim_part[0]}],
             "shared": shared, "join": {"evidence": strongest, "level": join}, "combination": {"op": "grouped_by"}}
    own = [{"kind": fact.kind, "ref": spec.first}, {"kind": "table", "ref": spec.second}]
    route = GoldenRoute.model_validate({
        "schema_version": 1, "kind": "cross_asset", "asset_refs": own, "sql": composed,
        "measure": measure, "group_by": [attr], "filters": [], "time_grain": None,
        "as_of": as_of, "timezone": timezone, "run_as": run_as, "curated": None, "corroboration": None, "agent": None,
        "accepted_sources": [dict(a) for a in own], "flags": [], "cross": cross})
    return route, key, level


def cross_route(spec: CrossSpec, *, semantics: Mapping[str, "AssetSemantics"], certification: Mapping[str, str],
                evidence: Sequence[str], execute: Execute, run_as: str, as_of: str | None, timezone: str,
                tables: Mapping[str, object] | None = None, writers=None,
                inferred: dict | None = None) -> tuple[GoldenRoute, Key, str]:
    """The route, key and level of one cross-asset question (benchmark 1.31; the human's 2026-11-22 decisions; FD-10). Each
    view is a metric view or a table carrying the shared dimension (and the filters). A metric view's part is measure_sql's
    statement, a table's is table_sql's over its record (``tables``, by ref), and each must read only its own view; a table
    part's measure must be one its owner defines. The composed statement is run once. The level is
    ``levels.cross_forecast``'s, from each part's level (``_part_level``) and the join's ``evidence``. Raises
    ``CrossKeyError`` or ``_Stop``."""
    diagnostics.install()
    if spec.kind == "grouped_by":  # G5: a fact per a dimension's attribute, its own statement
        return _grouped_route(spec, semantics=semantics, certification=certification, evidence=evidence,
                              execute=execute, run_as=run_as, as_of=as_of, timezone=timezone, tables=tables or {},
                              writers=writers, inferred=inferred)
    tables = tables or {}
    for ref in (spec.first, spec.second):
        sem = semantics.get(ref)
        if sem is None or sem.asset_ref != ref or sem.kind not in ("metric_view", "table"):
            raise CrossKeyError("part_kind")
    shared = spec.shared
    if shared in CROSS_ALIASES or not is_field_name(shared):
        raise CrossKeyError("cell_shape")
    dims = {ref: {f.name for f in semantics[ref].dimensions} for ref in (spec.first, spec.second)}
    if any(shared not in names for names in dims.values()):
        raise CrossKeyError("shared_dimension_missing")
    filters = []
    for dimension, op, values in spec.filters:
        if op not in OP_OF or not values or not all(isinstance(v, str) for v in values):
            raise CrossKeyError("cell_shape")
        if shared == dimension:
            raise CrossKeyError("cell_shape")
        if any(dimension not in names for names in dims.values()):
            raise CrossKeyError("filter_dimension_missing")
        filters.append({"dimension": dimension, "op": OP_OF[op], "values": list(values)})
    try:
        evidence = list(evidence)
        join = levels.join_level(evidence)
    except ValueError:
        raise CrossKeyError("join_evidence") from None
    pairs = ((spec.first, spec.first_measure), (spec.second, spec.second_measure))
    sqls, parts, cols = [], [], []
    for ref, measure in pairs:
        sem = semantics[ref]
        if sem.kind == "table" and not levels.table_built(sem, measure, certification[ref]):
            # FD-10 follow-up: no owner's definition, so the agreed statement of two models, as a table cell is keyed
            sql, names = _inferred_part_sql(ref, measure, shared, filters, sem, writers, execute, run_as, inferred)
            parts.append(levels.table_part_forecast(sem, measure, certification[ref]))
            sqls.append(sql)
            cols.append(names)
            _reads(sql, {ref}, ref)
            continue
        part = _part_level(sem, measure, certification[ref])
        try:
            if sem.kind == "metric_view":
                sql = measure_sql(semantics[ref], measure, group_by=[shared], filters=filters)
            else:
                sql = _table_part_sql(ref, measure, shared, filters, sem, tables)
        except MeasureSqlError:
            raise CrossKeyError("part_sql") from None
        _reads(sql, {ref}, ref)
        sqls.append(sql)
        cols.append((shared, measure))
        parts.append(part)
    composed = compose(sqls[0], sqls[1], spec.first_measure, spec.second_measure, shared,
                       first_cols=cols[0], second_cols=cols[1])
    _cross_reads(composed, spec.first, spec.second)
    key = _run(execute, composed, run_as)
    _cross_key_shape(key, shared)
    level, _ = levels.cross_forecast(parts, evidence)
    strongest = next(e for e in levels.JOIN_EVIDENCE if e in evidence)
    cross = {"parts": [{"asset_ref": ref, "measure": measure, "level": part[0]}
                       for (ref, measure), part in zip(pairs, parts)],
             "shared": shared, "join": {"evidence": strongest, "level": join},
             "combination": {"op": "ratio"}}
    own = [{"kind": semantics[ref].kind, "ref": ref} for ref, _ in pairs]  # a table part names its own kind (FD-10)
    route = GoldenRoute.model_validate({
        "schema_version": 1, "kind": "cross_asset", "asset_refs": own, "sql": composed,
        "measure": spec.first_measure, "group_by": [shared], "filters": filters, "time_grain": None,
        "as_of": as_of, "timezone": timezone, "run_as": run_as, "curated": None, "corroboration": None, "agent": None,
        "accepted_sources": [dict(a) for a in own], "flags": [], "cross": cross})
    return route, key, level


def route_cross(cell: "PlanCell", *, semantics: Mapping[str, "AssetSemantics"], certification: Mapping[str, str],
                evidence: Sequence[str], execute: Execute, run_as: str, as_of: str | None,
                timezone: str, tables: Mapping[str, object] | None = None, writers=None,
                inferred: dict | None = None) -> RouteOutcome:
    """A cross_asset plan cell's outcome (benchmark 1.31): its route and key, or ``route_error:<ErrorClass>`` with
    ``CrossKeyError`` for the cross key's own refusals. A cell of another kind is a caller error. ``tables``: the table
    records a table part is built from (FD-10)."""
    if cell.route_type != "cross_asset":
        raise ValueError(f"route_type: {cell.route_type}")
    try:
        route, key, level = cross_route(spec_of(cell), semantics=semantics, certification=certification,
                                        evidence=evidence, execute=execute, run_as=run_as, as_of=as_of,
                                        timezone=timezone, tables=tables, writers=writers, inferred=inferred)
    except (_Stop, CrossKeyError) as exc:
        return _outcome(cell.cell_id, None, None, levels.written(cell.forecast_strength),
                        f"route_error:{route_error_reason(exc)}", excluded_detail=_stop_detail(exc))
    return _outcome(cell.cell_id, route, key, level, None)


def cross_error_class(exc: BaseException) -> str:
    """The class a cross key's refusal is recorded with (``route_error:<class>``): the internal stop's own name, else the
    route's allow-list class. Never the exception's text."""
    return exc.args[0] if isinstance(exc, _Stop) else _class_name(exc)


def _named(value) -> bool:
    return isinstance(value, str) and bool(value.strip())


def _ask_agent(cell, question, ask, as_of, timezone, source, fallback) -> RouteOutcome:
    try:
        reply = ask(cell.asset_ref, question)
    except Exception as exc:  # noqa: BLE001 -- R-01 error: the class name only, never the message
        raise _Stop(_class_name(exc)) from None
    if not isinstance(reply, AgentReply) or not _named(reply.conversation_id) or not _named(reply.message_id):
        raise _Stop("AgentUnanswered")
    if not _named(reply.sql):
        raise _Stop("AgentNoSql")
    try:
        read_only = is_read_only(reply.sql)
    except (SqlParseError, RecursionError):
        read_only = False
    if not read_only:
        raise _Stop("RouteRefused", "agent_sql_not_read_only")
    if not isinstance(reply.key, Key):
        raise _Stop("IncompleteResult")
    own = [{"kind": "genie_agent", "ref": cell.asset_ref}]
    route = GoldenRoute.model_validate({
        "schema_version": 1, "kind": "agent", "asset_refs": own, "sql": reply.sql, "measure": cell.measure,
        "group_by": [], "filters": [], "time_grain": None, "as_of": as_of, "timezone": timezone,
        "run_as": AGENT_RUN_AS, "curated": None, "corroboration": None,
        "agent": {"agent_id": cell.asset_ref, "conversation_id": reply.conversation_id,
                  "message_id": reply.message_id, "question_source": source, "question_fallback": fallback},
        "accepted_sources": [dict(a) for a in own]})
    return _outcome(cell.cell_id, route, reply.key, "routing", None)


def _build(cell, semantics, curated, execute, writers, run_as, as_of, timezone, certification,
           tables, standings=None) -> RouteOutcome:
    ref = cell.asset_ref
    sem = semantics.get(ref)
    if sem is None or sem.asset_ref != ref:
        raise _Stop("RouteRefused", "asset_not_in_scope")
    if cell.route_type == "metric_view" and sem.kind != "metric_view":
        raise _Stop("RouteRefused", "kind_mismatch")
    group_by, filters = _cell_parts(cell)
    _names(cell, sem, group_by, filters)
    kind = "metric_view" if cell.route_type == "metric_view" else "table"
    own = [{"kind": kind, "ref": ref}]
    common = {"run_as": run_as, "as_of": as_of, "timezone": timezone}

    owner = levels.owner_defined(certification)
    if owner and cell.route_type == "metric_view":  # a lookup too (ADR-055); certified or not (AC-WI-M3G-34.6)
        try:
            sql = measure_sql(sem, cell.measure, group_by=group_by, filters=filters, time_grain=cell.time_grain)
        except ValueError as exc:  # the builder refuses (MeasureSqlError): no guess
            raise _Stop(_class_name(exc)) from None
        _reads(sql, {ref}, ref)
        matching = _over(curated, ref)  # an owner's statement over the view is its proof (AC-WI-M3G-36.1)
        if len(matching) > 1:
            raise _Stop("AmbiguousCurated")
        if matching:  # every check that refuses comes before any statement runs
            (c, _), = matching
            _proof_checks(c, ref, sem)
        key = _run(execute, sql, run_as)
        if not matching:
            return _outcome(cell.cell_id, _route("metric_view", cell, own, sql, group_by, filters, **common), key,
                            levels.route_level("metric_view", certification), None)
        ckey = _run(execute, c.sql, run_as)
        if not _agree(ckey, key):  # the statement's key isn't the MEASURE() key: never stored
            raise _Stop("CuratedMismatch")
        route = _route("curated_sql", cell, own, c.sql, group_by, filters,
                       curated={"source": c.source, "ref": c.ref}, **common)
        return _outcome(cell.cell_id, route, ckey, levels.route_level("curated_sql", certification, proven=True), None)

    if owner:  # a table cell: the owner's statement that answers it is its key (AC-WI-M3G-34.5; benchmark 1.71)
        matching = _over(curated, ref)
        for c, _ in matching:  # every statement over the table is checked before any is picked or runs, as before
            if c.source not in ("agent_benchmark", "dashboard_dataset") or not isinstance(c.ref, str):
                raise _Stop("RouteRefused", "curated_source_or_ref")
            _reads(c.sql, set(semantics), ref)
        # DB5: curated_answer.answering, the one rule the planner's forecast calls too (curated_owner, plan.py)
        answer = curated_answer.answering([c for c, _ in matching], sem, cell.measure, group_by, filters,
                                          cell.time_grain)
        if answer.conflict:  # two statements answer the cell differently: never a silent pick (F-140)
            raise _Stop("AmbiguousCurated")
        if answer.statement is not None:
            c, read = next((s, r) for s, r in matching if s is answer.statement)
            asset_refs = [{"kind": "table", "ref": r} for r in sorted(set(read))]
            key = _run(execute, c.sql, run_as)
            route = _route("curated_sql", cell, asset_refs, c.sql, group_by, filters,
                           curated={"source": c.source, "ref": c.ref}, **common)
            # AC-WI-M3G-34.9/34.10: the planner's forecast calls the same levels.curated_level with the same inputs
            level = levels.curated_level(certification, c.ref.split("/", 1)[0], standings or {},
                                         confirmed=levels.measure_confirmed(tables.get(ref), cell.measure))
            return _outcome(cell.cell_id, route, key, level, None)

    if levels.table_built(sem, cell.measure, certification):  # the measure's owner's definition (benchmark 1.22)
        record = tables.get(ref)
        if not _same_record(record, ref, sem):
            raise _Stop("DefinitionUnread")
        try:
            sql = table_sql(record, cell.measure, group_by=group_by, filters=filters, time_grain=cell.time_grain)
        except ValueError as exc:  # the builder refuses (MeasureSqlError): no guess
            raise _Stop(_class_name(exc)) from None
        _reads(sql, {ref}, ref)
        key = _run(execute, sql, run_as)
        return _outcome(cell.cell_id, _route("table_sql", cell, own, sql, group_by, filters, **common), key,
                        levels.route_level("table_sql", certification), None)

    return _corroborate(cell, sem, own, group_by, filters, execute, writers, common, certification)


def curated_context(resolution: Mapping, semantics: Mapping[str, "AssetSemantics"]) -> dict:
    """AC-WI-M3G-34.9/34.10 (D5; benchmark 1.36): the curated inputs one level rule reads, from the resolution and the
    semantics alone, so the planner (default_plan, plan_from_brief, forecast_cells) and the route (generate) see the same
    statements, standings and confirmations. ``statements``: by asset, the curated statements that read it (a
    statement the parser can't place refuses the route, never trusted here); which one keys a cell is
    ``curated_owner``'s question, per cell (DB5, benchmark 1.71); ``standings``: levels.source_standings;
    ``confirmed``: the (asset, measure) pairs a second source confirms."""
    statements = (resolution.get("curated") or {}).get("statements") or []
    over: dict[str, list] = {}
    for s in statements:
        try:
            read = query_tables(s["sql"])
        except (OSError, RecursionError):  # the route refuses such a cell (RouteRefused); nothing is trusted from it
            continue
        for ref in dict.fromkeys(read):
            if ref in semantics:
                over.setdefault(ref, []).append(
                    _CuratedSource(s["source"], s["ref"], s["sql"], f"{s['source']}:{s['ref']}"))
    confirmed = frozenset((ref, m) for ref, sem in semantics.items() for m in sem.confirmed)
    return {"statements": {ref: tuple(v) for ref, v in over.items()}, "standings": levels.source_standings(resolution),
            "confirmed": confirmed}


def curated_owner(context: Mapping, cell: Mapping, sem) -> str | None:
    """DB5 (benchmark 1.71): the owner (a Genie Agent or dashboard ID) of the curated statement that keys a planned
    table cell: curated_answer.answering over ``context``'s statements (curated_context), the call route_cell's table
    branch makes. None when no statement answers the cell, or two answer it differently (the route then refuses it
    AmbiguousCurated)."""
    filters = curated_answer.route_filters(cell.get("filters"))
    answer = curated_answer.answering((context.get("statements") or {}).get(cell["asset_ref"], ()), sem,
                                      cell.get("measure"), cell.get("group_by") or (), filters, cell.get("time_grain"))
    return None if answer.statement is None else answer.statement.ref.split("/", 1)[0]


def _over(curated: Sequence["CuratedSource"], ref: str) -> list[tuple["CuratedSource", set]]:
    """The curated statements that read the asset ``ref``, with what each reads. A statement the parser can't place
    may read the asset, so it refuses the cell (RouteRefused) rather than being routed around."""
    matching = []
    for c in curated:
        if not isinstance(c.sql, str):
            raise _Stop("RouteRefused", "curated_not_text")
        try:
            read = query_tables(c.sql)
        except (OSError, RecursionError):  # one the parser can't place may read the asset: never routed around
            raise _Stop("RouteRefused", "curated_unparsed") from None
        if ref in read:
            matching.append((c, read))
    return matching


def _proof_checks(c: "CuratedSource", ref: str, sem) -> None:
    """Before a metric view's curated statement runs as the proof of its MEASURE() key (AC-WI-M3G-36.1): an owner's
    source and ref, only the view read, and no mv_lint rule broken (benchmark 1.8)."""
    if c.source not in ("agent_benchmark", "dashboard_dataset") or not isinstance(c.ref, str):
        raise _Stop("RouteRefused", "proof_source_or_ref")
    _reads(c.sql, {ref}, ref)
    if _misuse(c.sql, sem):
        raise _Stop("MetricViewMisuse")


def _misuse(sql: str, sem) -> tuple[str, ...]:
    """The metric view rules ``sql`` breaks on the view ``sem`` reads (``mv_lint``); () when it breaks none."""
    return mv_lint.lint(sql, asset_ref=sem.asset_ref, measures=[f.name for f in sem.measures],
                        dimensions=[f.name for f in sem.dimensions])


def _table_misuse(sql: str, sem, also=()) -> tuple[str, ...]:
    """The table rules ``sql`` breaks on the table ``sem`` reads (``table_lint``), against every name the route lists
    for it (a writer is handed only these), and ``also`` (G11: the join key a grouped cross groups by); () when it breaks none."""
    return table_lint.lint(sql, asset_ref=sem.asset_ref,
                           columns=[f.name for f in (*sem.measures, *sem.dimensions)] + list(also))


def _definition_source(cell, sem) -> SemanticSource | None:
    """The source of the definition the cell's route is built or written from: a metric view's is the view; a table
    measure's is the one its record lists (none listed, or a record the table reader didn't build: unknown, never
    guessed); a table lookup's the table's columns."""
    if cell.route_type == "metric_view":
        return SemanticSource(kind="metric_view", id=sem.asset_ref)
    if sem.kind != "table":
        return None
    if cell.measure is None:
        return SemanticSource(kind="table_columns", id=sem.asset_ref)
    return dict(sem.sources).get(cell.measure)


def _agree(a: Key, b: Key) -> bool:
    """Two keys agree under the row check's normalisation: as many columns, and the same rows_hash."""
    return len(a.columns) == len(b.columns) and a.rows_hash == b.rows_hash


def _corroborate(cell, sem, own, group_by, filters, execute, writers, common, certification) -> RouteOutcome:
    ref = cell.asset_ref
    common = {**common, "flags": levels.route_flags("corroborated_sql", certification)}
    if writers is None or len(writers) != 2:
        raise _Stop("NoWriters")
    models = [w.model for w in writers]
    if not all(isinstance(m, str) and m for m in models) or models[0] == models[1]:
        raise _Stop("NoWriters")
    families = [model_family(m) for m in models]
    payload = {"kind": own[0]["kind"], "asset": ref, "measures": [f.name for f in sem.measures],
               "dimensions": [f.name for f in sem.dimensions],
               "time_dimensions": [f.name for f in sem.time_dimensions], "measure": cell.measure,
               "group_by": group_by, "filters": filters, "time_grain": cell.time_grain,
               "aggregate": measure_aggregate(sem, cell.measure)}

    def draft(sql) -> RouteOutcome:
        route = _route("corroborated_sql", cell, own, sql, group_by, filters,
                       corroboration={"models": models, "agreed": False}, **common)
        return _outcome(cell.cell_id, route, None, "draft", None)

    if None in families or families[0] == families[1]:
        return draft(None)  # one family, or one unknown: no corroboration, and no model call
    sqls: list[str | None] = []
    for w in writers:
        try:
            text = w(ROUTE_SQL_V5, dict(payload))
        except Exception:  # noqa: BLE001 -- R-02 error: draft, no gateway text kept
            sqls.append(None)
            continue
        sql = _clean_sql(text)
        _reads(sql, {ref}, ref)  # anything but one read-only statement over the asset is never run
        if not _fields_accounted(sql, sem, ref):
            raise _Stop("RouteRefused", "field_not_accounted")  # a field the asset doesn't list is never run
        if own[0]["kind"] == "metric_view" and _misuse(sql, sem):
            raise _Stop("MetricViewMisuse")
        if own[0]["kind"] == "table" and _table_misuse(sql, sem):
            raise _Stop("TableMisuse")
        sqls.append(sql)
    if None in sqls:
        return draft(sqls[0])
    keys = [_run(execute, s, common["run_as"]) for s in sqls]
    if not _agree(*keys):
        return draft(sqls[0])
    route = _route("corroborated_sql", cell, own, sqls[0], group_by, filters,
                   corroboration={"models": models, "agreed": True}, **common)
    return _outcome(cell.cell_id, route, keys[0], levels.route_level("corroborated_sql", certification, agreed=True),
                    None)
