"""Benchmark shapes (contract package/benchmark.yaml@1.5).

One closed model per ``schemas`` entry: GoldenRoute, Key, Check, Qualification, Provenance,
BenchmarkItem, GenerateSummary. Every field the contract lists as required has no default, so an
absent field fails, never reads as a value that passes. Models are strict: ``"1"`` is not 1 and
``"true"`` is not True.

This module also holds what every shape shares (the closed base, dates, IANA zones, error
paths); scope.py and question_set.py import them from here.
"""

from __future__ import annotations

import re
from datetime import date, datetime
from fractions import Fraction
from functools import lru_cache
from typing import Annotated, Any, Literal
from zoneinfo import available_timezones

from pydantic import (
    AfterValidator,
    AwareDatetime,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    ValidationError,
    model_validator,
)
from pydantic_core import PydanticCustomError

from genie_one_eval.contracts.persona import PERSONA_EXPECTS, PERSONA_ID_PATTERN

# --- value lists (benchmark.yaml) --------------------------------------------------------------
KEY_STRENGTHS = ("governed", "trusted", "corroborated", "routing", "draft", "certified", "defined", "inferred")
HEADLINE_STRENGTHS = ("governed", "trusted", "certified", "defined")  # benchmark 1.28
CALIBRATION_STRENGTHS = ("governed", "trusted", "certified", "defined")  # benchmark 1.28
# 1.25 calibration: the bar (Cohen's kappa), the pair minimum, and why a judge stays uncalibrated.
CALIBRATION_BAR = Fraction(7, 10)
CALIBRATION_MIN_PAIRS = 30
CALIBRATION_REASONS = ("below_bar", "fewer_than_30_pairs", "no_variation", "calibration_failed")  # 1.33
GOLDEN_ROUTE_KINDS = ("metric_view", "curated_sql", "corroborated_sql", "agent", "table_sql", "cross_asset")  # 1.31
# kind -> key_strength; corroborated_sql is corroborated only when corroboration.agreed, else draft. 1.22: table_sql
# came after the old words, so its strength is its level.
STRENGTH_OF_KIND = {"metric_view": "governed", "curated_sql": "trusted", "corroborated_sql": "corroborated",
                    "agent": "routing", "table_sql": "defined"}
# 1.19: the levels a keyed route kind may hold instead of its old strength (§1 route_kinds).
# 1.70: curated_sql may be inferred, the level levels.source_level gives an agent's or dashboard's statement
# found only from a table, uncertified and unconfirmed, so the item rule and the route are one rule.
LEVELS_OF_KIND = {"metric_view": ("certified", "defined"), "curated_sql": ("certified", "defined", "inferred"),
                  "corroborated_sql": ("inferred",), "table_sql": ("defined",),
                  "cross_asset": ("defined", "inferred")}  # 1.31: never certified
# 1.19 §1b: the level a reader shows for a stored strength, for good; routing and draft have none.
LEVELS = ("certified", "defined", "inferred")
LEVEL_OF_STRENGTH = {"governed": "certified", "trusted": "certified", "corroborated": "inferred", "routing": None,
                     "draft": None, "certified": "certified", "defined": "defined", "inferred": "inferred"}
NOT_LEVELS = {"routing": "hand_off_check", "draft": "not_scored"}
# 1.20: every key_strength is written at least once; an old word is read, never written.
WRITTEN_STRENGTHS = (*LEVELS, *NOT_LEVELS)
ROUTE_FLAGS = ("deprecated_asset",)
CURATED_SOURCES = ("agent_benchmark", "dashboard_dataset")
# 1.18: GoldenRoute.agent's question_source and question_fallback.
QUESTION_SOURCES = ("agent_sample", "agent_benchmark", "model_written")
NO_AGENT_QUESTIONS = "no_agent_questions"
READ_ERROR = "read_error:<ErrorClass>"
QUESTION_FALLBACK_PATTERN = r"^(no_agent_questions|read_error:[A-Za-z_][A-Za-z0-9_]*)$"
TIME_GRAINS = ("day", "week", "month", "quarter", "year")
FILTER_OPS = ("eq", "in", "between", "gte", "lte")
ROUTE_ASSET_KINDS = ("genie_agent", "metric_view", "table", "view", "dashboard")
QUALIFICATION_CHECKS = ("deterministic", "non_empty", "row_cap", "literal_values", "round_trip", "degenerate_key",
                        "quality", "duplicate", "leaks_context")
KEY_CHECKS = ("deterministic", "non_empty", "row_cap", "literal_values", "round_trip", "degenerate_key")
CHECK_OUTCOMES = ("pass", "fail", "not_run")
CHECK_REASONS = ("results_differ", "no_rows", "over_row_cap", "literal_not_found", "key_not_reproduced",
                 "round_trip_sql_failed", "null_group_only",
                 # benchmark 1.47: degenerate_key's constant column; 1.60 (GQ-5 D2):
                 # count_of_everything, its total count across the asset, in the contract's order
                 "single_value", "count_of_everything", "header_value",
                 "judged_unrealistic", "judged_ambiguous", "hints_answer", "not_ambiguous",  # 1.61 (F082)
                 "duplicate_of", "question_in_context", "undecidable", "no_key", "route_error",
                 "routing_item", "follow_up_turn")  # 1.1: undecidable; 1.18: routing_item; 1.44: follow_up_turn
ITEM_STATES = ("qualified", "ambiguity_test", "excluded")
REPAIR_OUTCOMES = ("repaired", "still_failing")
ITEM_KINDS = ("keyed", "out_of_scope", "ambiguous", "follow_up", "persona")
EXPECTS = ("answer", "partial", "refusal", "clarify", "no_data")
PROVENANCE_ORIGINS = ("generated", "real")
ITEM_FROM = (*PROVENANCE_ORIGINS, "import")  # 1.17: an imported question's From
# 1.17 §10: question_set.yaml's kinds and id pattern (question_set.py imports this module, so they're restated here).
SET_KINDS = ("target", "must_never_break")
SET_QUESTION_ID_PATTERN = r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$"
REVIEWS = ("auto_qualified", "reviewed")
DECISIONS = ("approve", "reject", "edit")
RETIRED_REASONS = ("route_failed", "key_wrong", "rotated", "stale", "over_target", "rejected")  # 1.3: over_target; 1.10: rejected
FRESH_SHARE = 0.25  # 1.34 (Proposed): the least share of a version's live items fresh when candidates are unused
KEY_FACTS_MAX_ROWS = 3  # 1.35: a key with 1 to this many rows gives its item expected facts at grade
GENERATE_STATUSES = ("queued", "running", "succeeded", "partial", "failed", "cancelled")
# 1.13: GenerateSummary.scope_verdict, as package/scope.yaml 1.6 readiness.scope_check holds them (contracts/scope.py
# reads these).
SCOPE_VERDICTS = ("adequate", "thin", "not_plannable")
SCOPE_THIN_REASONS = ("few_questions", "small_holdout", "no_strong_keys", "low_strong_share", "kinds_not_built",
                      "assets_unread", "forecast_unknown")
GENERATE_PHASES = ("resolve", "plan", "route", "phrase", "qualify", "store")
# benchmark.yaml §8 generate_errors (1.3; 1.11 resolve: no_experiment_folder): (phase, code), phase "*" any phase.
GENERATE_ERRORS = (("resolve", "scope_too_large"), ("resolve", "no_experiment_folder"),
                   ("resolve", "prompt_mismatch"),  # The registry being off is never a code here
                   ("plan", "no_cells"), ("plan", "over_cost_cap"),
                   ("*", "model_call_cap"),  # 1.24: the run-time stop at cost_cap.model_calls
                   ("phrase", "no_llm_endpoint"), ("qualify", "round_trip_model_missing"),
                   ("store", "no_experiment_folder"), ("store", "none_qualified"), ("*", "module_unavailable"),
                   ("*", "phase_error"))
GENERATE_ERROR_CODES = ("no_cells", "none_qualified", "module_unavailable", "phase_error")  # the ones `codes` defines
ONE_PER_CELL = "phrase:one_per_cell"  # 1.5: GenerateSummary's reason for a routed cell's targets beyond its one question
# 1.1 `model_families`, in its order: the first family with a token that is a whole word of the route name wins.
MODEL_FAMILIES = (("anthropic", ("claude",)), ("openai", ("gpt", "o1", "o3", "o4")), ("google", ("gemini", "gemma")),
                  ("meta", ("llama",)), ("mistral", ("mistral", "mixtral", "codestral")), ("alibaba", ("qwen",)),
                  ("databricks", ("dbrx",)))
RUN_AS_PATTERN = rf"^(app_sp|eval_sp|persona:{PERSONA_ID_PATTERN[1:-1]})$"
ITEM_ID_PATTERN = r"^g-[0-9a-f]{16}$"
PATTERN_ID_PATTERN = r"^[a-z0-9_.]{1,200}:(aggregation|lookup|comparison|time_filter|top_n)$"
# Every key of benchmark.yaml `codes`, as written (two are templates).
CODES = (
    *KEY_STRENGTHS, *NOT_LEVELS.values(), *ROUTE_FLAGS, *GOLDEN_ROUTE_KINDS, *CURATED_SOURCES, "agent_sample", "model_written", NO_AGENT_QUESTIONS,
    READ_ERROR, "app_sp", "eval_sp", "persona:<persona_id>",
    *QUALIFICATION_CHECKS, *CHECK_OUTCOMES, *CHECK_REASONS, *ITEM_STATES, "route_error:<ErrorClass>:<code>", "route_error:<ErrorClass>",
    "<check>:<reason>", ONE_PER_CELL, *REPAIR_OUTCOMES, *ITEM_KINDS, *EXPECTS, *ITEM_FROM, *REVIEWS, *DECISIONS,
    *RETIRED_REASONS, *GENERATE_ERROR_CODES,
)


# --- what every shape shares ----------------------------------------------------------------
class Closed(BaseModel):
    """Unknown keys are errors, nothing is coerced, and a value never changes after parsing."""

    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)


_DATE_TIME = re.compile(r"^\d{4}-\d{2}-\d{2}[Tt ]\d{2}:\d{2}:\d{2}(\.\d+)?([Zz]|[+-]\d{2}:\d{2})$")
_DATE = re.compile(r"^\d{4}-\d{2}-\d{2}$")


def _date_time_text(value: Any) -> Any:
    # A YAML loader may already have made a datetime; a number is never a time.
    if isinstance(value, datetime) or (isinstance(value, str) and _DATE_TIME.match(value)):
        return value
    raise PydanticCustomError("date_time", "must be an ISO 8601 date-time with a UTC offset")


def _date_text(value: Any) -> Any:
    if (isinstance(value, date) and not isinstance(value, datetime)) or (isinstance(value, str) and _DATE.match(value)):
        return value
    raise PydanticCustomError("date", "must be an ISO 8601 date")


@lru_cache(maxsize=1)
def _zones() -> frozenset[str]:
    # Without the tzdata package the list is TZPATH's files, and Debian's zoneinfo holds `localtime`, a link to the
    # host's own zone, not an IANA name.
    return frozenset(available_timezones()) - {"localtime"}


def is_iana_zone(name: object) -> bool:
    """An IANA zone name the runtime's tz database knows. With no database, nothing is (fail closed)."""
    return isinstance(name, str) and name in _zones()


def _iana(name: str) -> str:
    if not is_iana_zone(name):
        raise PydanticCustomError("iana_zone", "must be an IANA zone name")
    return name


def _the_integer(value: Any) -> Any:
    # Strict mode still takes True and 1.0 for Literal[1].
    if type(value) is not int:
        raise PydanticCustomError("schema_version", "must be the integer 1")
    return value


SchemaVersion = Annotated[Literal[1], BeforeValidator(_the_integer)]
DateTime = Annotated[AwareDatetime, BeforeValidator(_date_time_text), Field(strict=False)]
Date = Annotated[date, BeforeValidator(_date_text), Field(strict=False)]
IanaZone = Annotated[str, AfterValidator(_iana)]
NonEmpty = Annotated[str, Field(min_length=1)]


def field_path(loc: tuple) -> str:
    """A pydantic error location as the contracts write it: ``questions[2].personas.exec.expect``."""
    out = ""
    for part in loc:
        if isinstance(part, int):
            out += f"[{part}]"
        else:
            out += f".{part}" if out else str(part)
    return out


def field_problem(err: dict) -> str:
    """What's wrong, in the contracts' words. Never the value: a message names fields and allowed values only."""
    kind = err["type"]
    if kind == "missing":
        return "required"
    if kind == "extra_forbidden":
        return "unknown key"
    if kind == "literal_error":
        # pydantic renders the choices as "'a' or 'b'" (and "'a', 'b' or 'c'").
        return "must be " + err["ctx"]["expected"].replace("'", "")
    if kind == "string_pattern_mismatch":
        return f"must match {err['ctx']['pattern']}"
    if kind == "too_short":
        return "must not be empty"
    return err["msg"].lower()


def first_error(exc: ValidationError) -> tuple[str, str]:
    """(path, problem) of the first error. A rule's own error may name its field in ``ctx["field"]``,
    relative to where it was raised (``domains[1].tag_key``, or ``domains, assets`` for scope_empty)."""
    err = exc.errors(include_url=False)[0]
    base, field = field_path(err["loc"]), (err.get("ctx") or {}).get("field", "")
    return (f"{base}.{field}" if base and field else base or field), field_problem(err)


class ContractError(ValueError):
    """A document that doesn't match its contract. ``path`` names the field and ``problem`` says what's
    wrong; the message is ``<path>: <problem>`` and never holds a value. Built by ``contract_error``."""

    path: str = ""
    problem: str = ""


def contract_error(error: type[ContractError], path: str, problem: str) -> ContractError:
    exc = error(f"{path}: {problem}" if path else problem)
    exc.path, exc.problem = path, problem
    return exc


def parse(model: type[BaseModel], document: object, error: type[ContractError] = ContractError):
    """Validate one parsed document as ``model``; raise ``error`` naming the first invalid field."""
    if not isinstance(document, dict):
        raise contract_error(error, "", "must be a mapping")
    try:
        return model.model_validate(document)
    except ValidationError as exc:
        raise contract_error(error, *first_error(exc)) from None


# --- shapes --------------------------------------------------------------------------------------
class RouteAsset(Closed):
    kind: Literal[ROUTE_ASSET_KINDS]
    ref: str


class RouteFilter(Closed):
    dimension: str
    op: Literal[FILTER_OPS]
    values: Annotated[list[str], Field(min_length=1)]


class Curated(Closed):
    source: Literal[CURATED_SOURCES]
    ref: str  # <agent or dashboard ID>/<benchmark question or dataset ID>


class Corroboration(Closed):
    models: Annotated[list[str], Field(min_length=2, max_length=2)]
    agreed: bool

    @model_validator(mode="after")
    def _two_different(self):
        if len(set(self.models)) != len(self.models):
            raise PydanticCustomError("unique_items", "models must be two different models")
        return self


class AgentAsk(Closed):
    agent_id: str
    conversation_id: str
    message_id: str
    question_source: Literal[QUESTION_SOURCES]
    question_fallback: Annotated[str, Field(pattern=QUESTION_FALLBACK_PATTERN)] | None

    @model_validator(mode="after")
    def _fallback_when_written(self):
        if (self.question_fallback is not None) != (self.question_source == "model_written"):
            raise PydanticCustomError("question_fallback", "question_fallback is set exactly when a model wrote the question")
        return self


class CrossPart(Closed):
    """benchmark 1.31: one part of a cross_asset route, a metric view's measure with its own level."""

    asset_ref: str
    measure: str | None  # None for a grouped_by dimension table's part (it has no measure)
    level: Literal["certified", "defined", "inferred"]


class CrossJoin(Closed):
    evidence: Literal["uc_key", "owner_join_edge", "name_match"]
    level: Literal["defined", "inferred"]


class CrossCombination(Closed):
    op: Literal["ratio", "grouped_by"]  # G5 (benchmark 1.52): grouped_by is a fact's measure per a dimension's attribute


class Cross(Closed):
    """benchmark 1.31: the numerator's and denominator's parts, the shared dimension, the join, the ratio."""

    parts: Annotated[list[CrossPart], Field(min_length=2, max_length=2)]
    shared: str
    join: CrossJoin
    combination: CrossCombination


class GoldenRoute(Closed):
    schema_version: SchemaVersion
    kind: Literal[GOLDEN_ROUTE_KINDS]
    asset_refs: Annotated[list[RouteAsset], Field(min_length=1)]
    sql: str | None
    measure: str | None
    group_by: list[str]
    filters: list[RouteFilter]
    time_grain: Literal[TIME_GRAINS] | None
    as_of: Date | None
    timezone: IanaZone
    run_as: Annotated[str, Field(pattern=RUN_AS_PATTERN)]
    curated: Curated | None
    corroboration: Corroboration | None
    agent: AgentAsk | None
    accepted_sources: list[RouteAsset]
    # Left out when empty, so a route with no flag is stored byte for byte as before 1.19.
    flags: Annotated[list[Literal[ROUTE_FLAGS]], Field(default_factory=list, exclude_if=lambda flags: not flags)]
    # 1.31: set on cross_asset only; left out when absent, so every other route is stored byte for byte as before.
    cross: Annotated[Cross | None, Field(default=None, exclude_if=lambda cross: cross is None)]

    @model_validator(mode="after")
    def _kind_rules(self):
        # Each of curated, corroboration and agent is set on its own kind only.
        for value, name, kind in ((self.curated, "curated", "curated_sql"),
                                  (self.corroboration, "corroboration", "corroborated_sql"), (self.agent, "agent", "agent"),
                                  (self.cross, "cross", "cross_asset")):
            if (value is not None) != (self.kind == kind):
                raise PydanticCustomError("route_kind", "{field} is set on kind {kind} only",
                                          {"field": name, "kind": kind})
        if self.flags and (self.kind != "corroborated_sql" or len(set(self.flags)) != len(self.flags)):
            raise PydanticCustomError("route_flags", "flags is set on kind corroborated_sql only, each flag once")
        if set(self.group_by) & {f.dimension for f in self.filters}:
            raise PydanticCustomError("filtered_dimension_grouped", "group_by holds a dimension filters holds")
        return self


class KeyColumn(BaseModel):
    # Open, as the contract's column items and observation's result columns are.
    model_config = ConfigDict(frozen=True, strict=True)

    name: str
    type_text: str


class Key(Closed):
    columns: list[KeyColumn]
    row_count: Annotated[int, Field(ge=0)]
    rows_hash: str
    rows_sample: Annotated[list[list[Any]], Field(max_length=200)]
    executed_at: DateTime


class Check(Closed):
    check: Literal[QUALIFICATION_CHECKS]
    outcome: Literal[CHECK_OUTCOMES]
    reason: Literal[CHECK_REASONS] | None
    detail: dict[str, Any]

    @model_validator(mode="after")
    def _reason_iff_not_pass(self):
        if (self.reason is None) != (self.outcome == "pass"):
            raise PydanticCustomError("check_reason", "reason is null on pass and a reason code otherwise")
        return self


class Repair(Closed):
    attempted: bool
    failed_before: list[str]
    outcome: Literal[REPAIR_OUTCOMES] | None

    @model_validator(mode="after")
    def _outcome_iff_attempted(self):
        if (self.outcome is None) == self.attempted:
            raise PydanticCustomError("repair_outcome", "outcome is null exactly when not attempted")
        return self


class Qualification(Closed):
    schema_version: SchemaVersion
    state: Literal[ITEM_STATES]
    checks: list[Check]
    reasons: list[str]
    repair: Repair
    key_at_generate: Key | None

    @model_validator(mode="after")
    def _reasons_iff_not_qualified(self):
        if bool(self.reasons) == (self.state == "qualified"):
            raise PydanticCustomError("qualification_reasons", "reasons is empty exactly when qualified")
        if self.state == "ambiguity_test" and (len(self.reasons) != 1 or not self.reasons[0].startswith("round_trip:")):
            raise PydanticCustomError("qualification_reasons", "an ambiguity_test's one reason is its round_trip's")
        return self


UNDECIDABLE_WORD = re.compile(r"[a-z][a-z0-9_]{0,63}")  # a check's detail.undecidable: one closed lower_snake word


def undecidable_of(reason: object, checks: Any) -> str | None:
    """1.73: the word an excluded item's ``<check>:undecidable`` reason stands for, its check's
    ``detail.undecidable`` (no_metadata, completer_error, ...), so the generate summary and the review's set aside name
    it beside the class. ``checks``: Check models or their stored mappings. None for any other reason, or a word that
    isn't one closed lower_snake word (never a message or a value)."""
    if not isinstance(reason, str) or not reason.endswith(":undecidable"):
        return None
    name = reason[: -len(":undecidable")]
    for c in checks or ():
        row = c.model_dump() if isinstance(c, BaseModel) else c
        if not isinstance(row, dict) or row.get("check") != name or row.get("reason") != "undecidable":
            continue
        detail = row.get("detail")
        word = detail.get("undecidable") if isinstance(detail, dict) else None
        return word if isinstance(word, str) and UNDECIDABLE_WORD.fullmatch(word) else None
    return None


class Provenance(Closed):
    schema_version: SchemaVersion
    origin: Literal[PROVENANCE_ORIGINS]
    source: str | None


class Turn(Closed):
    turn: Annotated[int, Field(ge=2)]
    question: NonEmpty
    restatement: NonEmpty
    golden_route: GoldenRoute
    # benchmark 1.44: this turn's own gate checks; left out when absent, so a turn stored without
    # it reads, and is written, byte for byte as before. Optional, never null.
    qualification: Annotated[Qualification, Field(default=None, exclude_if=lambda q: q is None)]


class PersonaAccess(Closed):
    """BenchmarkItem.personas.<persona_id>: the expect only (question_set 1.7's entry also takes facts)."""

    expect: Literal[PERSONA_EXPECTS]


# benchmark.yaml's "expect by kind".
EXPECTS_OF_KIND = {"keyed": ("answer",), "follow_up": ("answer",), "out_of_scope": ("no_data",),
                   "ambiguous": ("clarify",), "persona": PERSONA_EXPECTS}


def strength_of(item_kind: str, route: GoldenRoute | None) -> str:
    """The key strength an item's kind and route fix (benchmark.yaml §1 and §2): draft with no key (no route, a kind
    that has none, or corroborating models that didn't agree), else the route kind's."""
    if route is None or item_kind in ("out_of_scope", "ambiguous"):
        return "draft"
    if route.kind == "corroborated_sql" and not route.corroboration.agreed:
        return "draft"
    if route.kind == "cross_asset":  # 1.31: its level is the weakest of its parts' and its join's (choice 1)
        return cross_level(route.cross)
    return STRENGTH_OF_KIND[route.kind]


def cross_level(cross: "Cross") -> str:
    """benchmark 1.31: a cross_asset route's level, the weakest of its two parts' and its join's, never certified. The one place the rule is written; plan and route read it."""
    rank = {"inferred": 0, "defined": 1, "certified": 2}
    weakest = min([p.level for p in cross.parts] + [cross.join.level], key=lambda level: rank[level])
    return "defined" if weakest == "certified" else weakest


def strengths_of(item_kind: str, route: GoldenRoute | None) -> tuple[str, ...]:
    """1.19: the key strengths an item may hold: the one ``strength_of`` fixes, or, when that is a keyed route's,
    a level its route kind allows. routing and draft stay the only strength they are."""
    strength = strength_of(item_kind, route)
    if strength in NOT_LEVELS or route.kind == "cross_asset":  # 1.31: a cross route holds exactly its computed level
        return (strength,)
    return (strength, *LEVELS_OF_KIND.get(route.kind, ()))


def model_family(route: object) -> str | None:
    """benchmark 1.1: the family of a gateway route name, the first ``MODEL_FAMILIES`` entry with a token that is a
    whole word (split on - _ . /) of the lower-cased name; None (unknown) when none is, or for a non-string."""
    if not isinstance(route, str):
        return None
    words = set(re.split(r"[-_./]", route.lower()))
    return next((family for family, tokens in MODEL_FAMILIES if words & set(tokens)), None)


class CorrectedSource(Closed):
    """1.16: an expected source of a correction, question_set.yaml's expected source (restated: that module
    imports this one)."""

    kind: Literal["page", "table_or_metric_view", "agent", "snippet", "dashboard", "mcp_server", "skill"]  # 1.48: 1.32's kinds
    ref: NonEmpty
    # 1.17: the source's display name, as question_set's expected source carries it; left out when absent.
    name: Annotated[str, Field(default=None, min_length=1, exclude_if=lambda name: name is None)]  # optional, never null


class Calculation(Closed):
    """1.74: a confirmed reference to a qualified route, never a client-supplied expression."""

    schema_version: SchemaVersion
    base_version: Annotated[int, Field(ge=1)]
    source_item_id: Annotated[str, Field(pattern=ITEM_ID_PATTERN)]
    route_hash: Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]


class Correction(Closed):
    """1.102: a person's correction of a generated item's ground truth, saved from a draft. It rides on the item, so every version that carries the item carries it."""

    expected_answer: str | None
    expected_facts: list[str]
    expected_sources: list[CorrectedSource] | None  # None: the route's accepted sources stay
    corrected_by: NonEmpty
    corrected_at: Annotated[datetime, Field(strict=False)]  # read back from its row's JSON text
    # 1.46 (pre-walk 4.13; curated_version.identity): the draft and revision whose save wrote it, so a
    # version names the save that made it. Left out when absent (a correction saved before it reads as none).
    draft_id: NonEmpty | None = Field(default=None, exclude_if=lambda value: value is None)
    draft_revision: Annotated[int, Field(ge=1)] | None = Field(default=None, exclude_if=lambda value: value is None)
    calculation: Calculation = Field(default=None, exclude_if=lambda value: value is None)  # optional, never null


# Internal confirmation details: neither ItemCorrection reader exposes these.
CORRECTION_DRAFT_KEYS = ("draft_id", "draft_revision", "calculation")


class BenchmarkItem(Closed):
    item_id: Annotated[str, Field(pattern=ITEM_ID_PATTERN)]
    scope_id: str
    scope_version: Annotated[int, Field(ge=1)]
    benchmark_version: Annotated[int, Field(ge=1)]
    question: NonEmpty
    restatement: NonEmpty
    item_kind: Literal[ITEM_KINDS]
    expect: Literal[EXPECTS]
    turns: list[Turn]
    personas: dict[Annotated[str, Field(pattern=PERSONA_ID_PATTERN)], PersonaAccess]
    golden_route: GoldenRoute | None
    key_strength: Literal[KEY_STRENGTHS]
    provenance: Provenance
    pattern_id: Annotated[str, Field(pattern=PATTERN_ID_PATTERN)]
    qualification: Qualification
    holdout: bool
    review: Literal[REVIEWS]
    retired_reason: Literal[RETIRED_REASONS] | None
    correction: Correction | None = None  # 1.102: optional; None when no person corrected it

    @model_validator(mode="after")
    def _kind_rules(self):
        # The item kind fixes expect, turns, personas and whether there is a route; the route fixes the strength.
        kind = self.item_kind
        for field, fits in (("expect", self.expect in EXPECTS_OF_KIND[kind]),
                            ("turns", bool(self.turns) == (kind == "follow_up")),
                            ("personas", len(self.personas) == (kind == "persona")),
                            ("golden_route", (self.golden_route is None) == (kind == "out_of_scope"))):
            if not fits:
                raise PydanticCustomError("item_kind", "{field} doesn't fit item_kind {kind}",
                                          {"field": field, "kind": kind})
        if self.key_strength not in strengths_of(kind, self.golden_route):
            raise PydanticCustomError("key_strength", "{field} is not the one the route fixes", {"field": "key_strength"})
        if self.qualification.state == "ambiguity_test" and kind != "ambiguous":
            raise PydanticCustomError("item_kind", "an ambiguity_test is item_kind ambiguous (benchmark.yaml §4)")
        return self


class ScopeVerdict(Closed):
    """1.13: GenerateSummary.scope_verdict, copied from the scopes row the run read."""

    verdict: Literal[SCOPE_VERDICTS]
    reasons: list[Literal[SCOPE_THIN_REASONS]]


class ImportedSet(Closed):
    """1.17 §10: one imported question set, as the Benchmark's line shows it."""

    kind: Literal[SET_KINDS]
    file: Annotated[str, Field(pattern=r"^[^/]+\.ya?ml$")]
    ref: Annotated[str, Field(min_length=1)]
    version: Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]
    question_count: Annotated[int, Field(ge=1)]


class ImportedSets(Closed):
    """1.17 §10: GenerateSummary.imported_sets, at most one set per kind, each under its kind."""

    target: ImportedSet | None
    must_never_break: ImportedSet | None

    @model_validator(mode="after")
    def _kind_is_its_key(self):
        for key, held in (("target", self.target), ("must_never_break", self.must_never_break)):
            if held is not None and held.kind != key:
                raise PydanticCustomError("imported_sets", "{key} holds a {kind} set", {"key": key, "kind": held.kind})
        return self


class ImportedQuestion(Closed):
    """1.17 §10: one question of an imported set, listed From import; never a BenchmarkItem."""

    set_kind: Literal[SET_KINDS]
    question_id: Annotated[str, Field(pattern=SET_QUESTION_ID_PATTERN)]
    question: Annotated[str, Field(min_length=1)]
    has_reference_sql: bool


class GenerateCarried(Closed):
    """1.23: the carried items the version can still ask, apart from qualified (this run's fresh items)."""

    count: Annotated[int, Field(ge=0)]
    strength_split: dict[Literal[KEY_STRENGTHS], Annotated[int, Field(ge=0)]]

    @model_validator(mode="after")
    def _split_adds_up(self):
        if sum(self.strength_split.values()) != self.count:
            raise PydanticCustomError("carried", "strength_split adds up to {got}, not count {count}",
                                      {"got": sum(self.strength_split.values()), "count": self.count})
        return self


class ExcludedDetail(Closed):
    """benchmark 1.57: a set-aside candidate's structured reason beside its class. Closed fields; never a message or
    a data value. ``count`` is the planned items it counts (its cell's target)."""

    reason: str
    condition: str | None = None
    sqlstate: str | None = None
    privilege: str | None = None
    securable_kind: str | None = None
    securable_name: str | None = None
    field: str | None = None
    # 1.73: a <check>:undecidable reason's word (undecidable_of); absent before it and for any other reason
    # optional, never null (as Turn.qualification): absent when there is no word
    undecidable: Annotated[str, Field(default=None, pattern=f"^{UNDECIDABLE_WORD.pattern}$",
                                      exclude_if=lambda value: value is None)]
    count: Annotated[int, Field(ge=1)]


class GenerateSummary(Closed):
    schema_version: SchemaVersion
    status: Literal[GENERATE_STATUSES]
    planned: Annotated[int, Field(ge=0)]
    qualified: Annotated[int, Field(ge=0)]
    excluded_by_reason: dict[str, Annotated[int, Field(ge=0)]]
    excluded_detail: list[ExcludedDetail] | None = None  # 1.57: absent on a summary written before it
    strength_split: dict[Literal[KEY_STRENGTHS], Annotated[int, Field(ge=0)]]
    holdout_count: Annotated[int, Field(ge=0)]
    retired_count: Annotated[int, Field(ge=0)]
    holdout_seed: int
    holdout_share: Annotated[float, Field(ge=0, le=1)]
    scope_verdict: ScopeVerdict | None = None  # 1.13: absent when the scopes row has no check
    traces_unwritten: Annotated[int, Field(ge=0)] = 0  # 1.14: absent on a summary written before it
    imported_sets: ImportedSets | None = None  # 1.17: absent before it, or when the version has none
    carried: GenerateCarried | None = None  # 1.23: absent when nothing was stored, or before it: not known
    rubric_items: list[Annotated[str, Field(min_length=1)]] | None = None  # 1.26: the plan's rubric rules; absent: none


class GenerateProgress(Closed):
    """1.16: what a generate run has decided so far (generate_progress.progress_json)."""

    schema_version: SchemaVersion
    planned: Annotated[int, Field(ge=0)]
    generated: Annotated[int, Field(ge=0)]
    ready: Annotated[int, Field(ge=0)]
    set_aside: Annotated[int, Field(ge=0)]
    seconds_left: Annotated[int, Field(ge=0)] | None
    stop_reason: str | None
    updated_at: DateTime

    @model_validator(mode="after")
    def _counts_add_up(self):
        if self.generated != self.ready + self.set_aside:
            raise PydanticCustomError("progress", "generated is ready + set_aside")
        if self.generated > self.planned:
            raise PydanticCustomError("progress", "generated is at most planned")
        return self
