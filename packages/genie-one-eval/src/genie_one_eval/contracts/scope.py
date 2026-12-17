"""Scope shapes (contract package/scope.yaml@1.10).

One closed model per block: ScopeDefinition, ResolvedAsset, Resolution, Readiness, PlanCell, Plan,
CostEstimate, SemanticSource, TableSemantics and AgentSemantics. Field names and types are the YAML's ``properties``.
Every required field has no default, so an absent one fails; nothing is coerced. Validation fails on the first
invalid entry naming its path (``domains[0].tag_key: required``), as the question-set loader does.
"""

from __future__ import annotations

import re
from typing import Annotated, Literal

from pydantic import Field, field_validator, model_validator
from pydantic_core import PydanticCustomError

from genie_one_eval.contracts.benchmark import (
    CURATED_SOURCES,
    KEY_STRENGTHS,
    SCOPE_THIN_REASONS,
    SCOPE_VERDICTS,
    TIME_GRAINS,
    Closed,
    ContractError,
    DateTime,
    IanaZone,
    ImportedSets,
    NonEmpty,
    SchemaVersion,
    parse,
)

# --- value lists (scope.yaml) ------------------------------------------------------------------
SHAPES = ("aggregation", "lookup", "comparison", "time_filter", "top_n")
# scope 1.52: persona is legacy only: a cell a plan saved under planner 5 may hold is read here (never planned)
ROUTE_TYPES = ("metric_view", "table_sql", "agent_handoff", "cross_asset", "follow_up", "persona", "out_of_scope",
               "ambiguous")
ASSET_KINDS = ("genie_agent", "metric_view", "table", "view", "dashboard", "catalog", "schema")
RESOLVED_KINDS = ("genie_agent", "metric_view", "table", "view", "dashboard")  # scope 1.33: a found dashboard
EXCLUDE_KINDS = ("genie_agent", "metric_view", "table", "view")  # 1.9 excludes: unchanged by scope 1.33
IDENTITY = {"user_token": ("genie_agent",),  # scope 1.54: dashboards are read as the app SP
            "app_sp": ("dashboard", "metric_view", "table", "view", "catalog", "schema")}
CODES = ("scope_empty", "scope_id_reserved", "scope_too_large", "no_metadata_access", "tags_unreadable",
         "asset_outside_scope", "over_cost_cap", "filtered_dimension_grouped",
         "brief_invalid", "brief_call_failed", "semantics_missing",  # 1.2: the planner's refusals; exhaustive
         "cell_id_invalid",  # 1.3: a saved plan's stale or repeated cell_id
         "excluded_by_user",  # 1.9: a resolved asset the definition's excludes names
         "no_visible_tagged_assets",  # 1.20: a domain no complete tag read shows a visible asset for
         "system_table")  # 1.30: an explicit ref to a materialization table, listed excluded, never dropped
INCLUDED_VIA = ("domain", "genie_agent", "dashboard", "catalog", "schema", "explicit", "found_from_table")  # scope 1.33 / api 1.84
CERTIFICATION_STATUSES = ("certified", "deprecated", "none", "unknown")
CERTIFICATION_SOURCES = ("system.certification_status", "certified_tag")
ASSET_STATUSES = ("ok", "no_metadata_access")
READ_AS = ("app_sp", "user")
EXCLUDED_KINDS = ("domain", "genie_agent", "dashboard", "catalog", "schema", "metric_view", "table", "view")
EXCLUDED_REASONS = ("no_metadata_access", "tags_unreadable", "excluded_by_user", "no_visible_tagged_assets", "system_table")
RESOLUTION_ERRORS = ("scope_too_large",)
PLAN_FILTER_OPS = ("eq", "in", "range")
CENTRALITY_SOURCES = ("pagerank", "degree")
SEED_PROVENANCES = ("history", "agent_benchmark", "feedback")
PLAN_SOURCES = ("default", "brief", "edited")
SHARE_LABELS = ("Proposed",)
VERDICTS = SCOPE_VERDICTS  # 1.6: readiness.scope_check
NOT_PLANNABLE = ("scope_empty", "scope_too_large", "semantics_missing")
THIN_REASONS = SCOPE_THIN_REASONS
CURATION_ACTIONS = ("certify_metric_view", "create_metric_view", "add_measure_definition", "add_comment",
                    "add_curated_sql", "widen_scope", "request_access")
OWNER_ROLES = ("curator", "metric_view_author", "domain_curator", "source_owner", "platform_admin", "agent_author",
               "question_set_author", "admin")  # package/diagnosis.yaml owner_roles

SCOPE_ID_PATTERN = r"^[a-z0-9][a-z0-9_-]{0,63}$"
# A dataset's version suffix (question_set 1.3) or a benchmark dataset's __b<N> (mlflow_conventions 1.7).
_SUFFIXED_SCOPE_ID = re.compile(r"[_-]{2}(v[0-9a-f]{8}|b[0-9]+$)")
RESERVED_SCOPE_IDS = ("assets",)  # GET /scopes/assets (api 1.15)
CELL_ID_PATTERN = r"^c-[0-9a-f]{16}$"


class ScopeError(ContractError):
    """A scope shape that doesn't match package/scope.yaml. ``path`` names the field."""


# --- 1. ScopeDefinition -> scopes.definition_json -------------------------------------------------
class Domain(Closed):
    domain_id: NonEmpty | None  # 1.1: always sent, null while the Domains API can't be read; never matched on
    tag_key: NonEmpty
    name: str | None


class AssetEntry(Closed):
    kind: Literal[ASSET_KINDS]
    ref: NonEmpty


class Exclude(Closed):
    """1.9: a resolved asset the user left out."""

    kind: Literal[EXCLUDE_KINDS]
    ref: NonEmpty


class CostCap(Closed):
    asks: Annotated[int, Field(ge=1)] | None
    model_calls: Annotated[int, Field(ge=1)] | None


class ScopeDefinition(Closed):
    schema_version: SchemaVersion
    scope_id: Annotated[str, Field(pattern=SCOPE_ID_PATTERN)]
    version: Annotated[int, Field(ge=1)]
    name: Annotated[str, Field(min_length=1, max_length=200)]
    domains: list[Domain]
    assets: list[AssetEntry]
    excludes: Annotated[list[Exclude], Field(default_factory=list)]
    personas: list[NonEmpty]
    owners: list[NonEmpty]
    rubric_items: list[NonEmpty]
    user_timezone: IanaZone | None
    asset_cap: Annotated[int, Field(ge=1)]
    cost_cap: CostCap
    created_by: NonEmpty
    created_at: DateTime

    @field_validator("scope_id")
    @classmethod
    def _scope_id(cls, scope_id: str) -> str:
        if _SUFFIXED_SCOPE_ID.search(scope_id):
            raise PydanticCustomError("scope_id_suffix", "must not hold a dataset version or benchmark suffix")
        if scope_id in RESERVED_SCOPE_IDS:
            raise PydanticCustomError("scope_id_reserved", "scope_id_reserved: reserved for the asset picker")
        return scope_id

    @model_validator(mode="after")
    def _rules(self):
        if not self.domains and not self.assets:
            raise PydanticCustomError("scope_empty", "scope_empty: a scope needs at least one domain or asset",
                                      {"field": "domains, assets"})
        _no_repeat([d.tag_key for d in self.domains], "domains[{i}].tag_key")
        _no_repeat([(a.kind, a.ref) for a in self.assets], "assets[{i}]")
        _no_repeat([(e.kind, e.ref) for e in self.excludes], "excludes[{i}]")
        return self


def _no_repeat(keys: list, where: str) -> None:
    seen = set()
    for i, key in enumerate(keys):
        if key in seen:
            raise PydanticCustomError("duplicate", "listed twice", {"field": where.format(i=i)})
        seen.add(key)


# --- 2. ResolvedAsset and Resolution -> scopes.resolved_assets_json ------------------------------
class IncludedBecause(Closed):
    via: Literal[INCLUDED_VIA]
    ref: str
    # 1.28, optional, via domain only: where the domain's tag was found (catalog or schema inherited, table, entity)
    level: Annotated[Literal["catalog", "schema", "table", "entity"] | None,
                     Field(default=None, exclude_if=lambda level: level is None)]


class Certification(Closed):
    status: Literal[CERTIFICATION_STATUSES]
    source: Literal[CERTIFICATION_SOURCES] | None

    @model_validator(mode="after")
    def _source_iff_read(self):
        # null exactly when status is none or unknown: an unread tag never has a source.
        if (self.source is None) != (self.status in ("none", "unknown")):
            raise PydanticCustomError("certification_source", "source is null exactly when status is none or unknown",
                                      {"field": "source"})
        return self


class ResolvedAsset(Closed):
    ref: str
    kind: Literal[RESOLVED_KINDS]
    included_because: Annotated[list[IncludedBecause], Field(min_length=1)]
    certification: Certification
    has_comment: bool | None
    use_30d: Annotated[int, Field(ge=0)] | None
    status: Literal[ASSET_STATUSES]
    read_as: Literal[READ_AS]


class Excluded(Closed):
    kind: Literal[EXCLUDED_KINDS]
    ref: str
    reason: Literal[EXCLUDED_REASONS]

    @model_validator(mode="after")
    def _by_user(self):
        # 1.9: a data kind is excluded by the user only; the user excludes resolved kinds only.
        by_user = self.reason == "excluded_by_user"
        if (self.kind in ("metric_view", "table", "view") and not by_user) or (by_user and self.kind not in EXCLUDE_KINDS):
            raise PydanticCustomError("excluded_kind", "kind {kind} isn't excluded {reason}",
                                      {"field": "kind", "kind": self.kind, "reason": self.reason})
        return self


class ResolutionError(Closed):
    code: Literal[RESOLUTION_ERRORS]
    count: Annotated[int, Field(ge=0)]
    cap: Annotated[int, Field(ge=1)]


class CuratedStatement(Closed):
    """scope 1.23: an owner's curated statement read at resolve with the user's token, as curated_sql.py accepts it."""

    source: Literal[CURATED_SOURCES]
    ref: str
    sql: str


class CuratedRefused(Closed):
    source: Literal[CURATED_SOURCES]
    ref: str | None
    code: str


class CuratedUnread(Closed):
    kind: Literal["genie_agent", "dashboard"]
    ref: str
    reason: str


class ResolutionCurated(Closed):
    """scope 1.23: the only curated statements generate routes with."""

    statements: list[CuratedStatement]
    refused: list[CuratedRefused]
    unread: list[CuratedUnread]


class DomainOwners(Closed):
    """scope 1.37: one scope domain's owner fields, as the resolving person saw them."""

    tag_key: NonEmpty
    business_owner_ids: list[str]
    technical_owner_ids: list[str]


class Resolution(Closed):
    schema_version: SchemaVersion
    scope_id: str
    scope_version: Annotated[int, Field(ge=1)]
    resolved_at: DateTime
    assets: list[ResolvedAsset]
    excluded: list[Excluded]
    error: ResolutionError | None
    curated: ResolutionCurated | None = None  # 1.23, optional: absent before 1.23 (routes with none)
    # 1.156: the domains' owners, read at resolve; absent when unread or resolved before
    domain_owners: Annotated[list[DomainOwners], Field(default_factory=list, exclude_if=lambda d: not d)]

    @model_validator(mode="after")
    def _rules(self):
        if self.error is not None and (self.assets or self.excluded):
            raise PydanticCustomError("resolution_error", "assets and excluded are empty when error is set",
                                      {"field": "error"})
        _no_repeat([a.ref for a in self.assets], "assets[{i}].ref")
        return self


# --- 3. Readiness -> scopes.readiness_json -------------------------------------------------------
class Share(Closed):
    value: Annotated[float, Field(ge=0, le=1)] | None
    label: Literal[SHARE_LABELS]


Fraction = Annotated[float, Field(ge=0, le=1)]
Count = Annotated[int, Field(ge=0)]


class Forecast(Closed):
    questions: Count | None
    held_out: Count | None
    certified: Fraction | None
    defined: Fraction | None
    inferred: Fraction | None
    strong: Fraction | None
    inferred_questions: Count | None = None  # 1.32, optional (D4 decision 3)
    not_built: Count | None = None  # 1.32, optional (D4 decision 4)


FORECAST_REASONS = ("certified_metric_view", "uncertified_metric_view", "owner_definition", "no_owner_definition",
                    "certification_unknown", "deprecated_asset", "handoff", "join_backed", "join_name_match")  # 1.24, 1.26


class PlanCross(Closed):
    """scope 1.26: a cross_asset cell's second view, its measure and the shared dimension. G5 (scope 1.41): ``kind`` is
    ratio (two facts; the default when absent, as a stored cell has it) or grouped_by (a dimension table: second_measure is
    None, and the cell's group_by names the dimension table's attribute)."""

    second: str
    second_measure: str | None = None  # optional in scope 1.41: null for grouped_by
    shared: str
    kind: Literal["ratio", "grouped_by"] = "ratio"


class CurationAction(Closed):
    action: Literal[CURATION_ACTIONS]
    owner_role: Literal[OWNER_ROLES]
    asset_ref: str | None
    grant: str | None
    questions: Annotated[int, Field(ge=0)] | None = None  # 1.24, optional
    raises_to: Literal["certified", "defined"] | None = None  # 1.24, optional
    strong_share_after: Fraction | None = None  # 1.32, optional (D4 decision 1)


class ThinReason(Closed):
    code: Literal[THIN_REASONS]
    number: Annotated[int | float, Field(ge=0)] | None
    actions: list[CurationAction]


class Thresholds(Closed):
    questions: Literal[25]
    held_out: Literal[5]
    strong_share: Literal[0.6]
    label: Literal[SHARE_LABELS]


class ScopeCheck(Closed):
    verdict: Literal[VERDICTS]
    refusal: Literal[NOT_PLANNABLE] | None
    forecast: Forecast
    reasons: list[ThinReason]
    thresholds: Thresholds
    # 1.58 (walk W23): the planner that built the default plan the check forecast from; absent on a check stored before.
    planner_version: Annotated[int | None, Field(default=None, ge=1, strict=True, exclude_if=lambda v: v is None)]


class Readiness(Closed):
    schema_version: SchemaVersion
    scope_id: str
    scope_version: Annotated[int, Field(ge=1)]
    assets: Annotated[int, Field(ge=0)]
    no_metadata_access: Annotated[int, Field(ge=0)]
    certified_metric_views: Annotated[int, Field(ge=0)]
    tables_with_comments: Annotated[int, Field(ge=0)]
    pages: Annotated[int, Field(ge=0)] | None
    agents: Annotated[int, Field(ge=0)]
    curated_sql: Annotated[int, Field(ge=0)]
    forecast_governed_or_trusted_share: Share
    # 1.14: the headline's share; absent on a row resolved before it
    forecast_certified_or_defined_share: Annotated[Share | None, Field(default=None, exclude_if=lambda s: s is None)]
    scope_check: ScopeCheck | None = None  # 1.6: null on a row resolved before it



# --- 4. PlanCell ---------------------------------------------------------------------------------
class PlanFilter(Closed):
    """The contract's filter item (plan_cell.filters); no lane defines its own."""

    dimension: str
    op: Literal[PLAN_FILTER_OPS]
    values: Annotated[list[str], Field(min_length=1)]

    @model_validator(mode="after")
    def _range_takes_two(self):
        if self.op == "range" and len(self.values) != 2:
            raise PydanticCustomError("range_values", "range takes two values", {"field": "values"})
        return self


class Weight(Closed):
    use: Annotated[float, Field(ge=0)]
    centrality: Annotated[float, Field(ge=0)]
    centrality_source: Literal[CENTRALITY_SOURCES]


class Seed(Closed):
    question: NonEmpty
    provenance: Literal[SEED_PROVENANCES]
    source_ref: str | None


class PlanCell(Closed):
    cell_id: Annotated[str, Field(pattern=CELL_ID_PATTERN)]
    asset_ref: str
    shape: Literal[SHAPES]
    route_type: Literal[ROUTE_TYPES]
    measure: str | None
    group_by: list[str]
    filters: list[PlanFilter]
    time_grain: Literal[TIME_GRAINS] | None
    target_count: Annotated[int, Field(ge=0)]
    forecast_strength: Literal[KEY_STRENGTHS]
    forecast_reason: Literal[FORECAST_REASONS] | None = None  # 1.24, optional
    # 1.26: required with route_type cross_asset; left out when absent, so every other cell is stored as before
    cross: Annotated[PlanCross | None, Field(default=None, exclude_if=lambda cross: cross is None)]
    weight: Weight
    seeds: list[Seed]

    @model_validator(mode="after")
    def _cross_on_cross_asset(self):
        # scope 1.26: cross is set exactly on a cross_asset cell.
        if (self.cross is not None) != (self.route_type == "cross_asset"):
            raise PydanticCustomError("cross_route_type", "cross is set on route_type cross_asset only, and always there",
                                      {"field": "cross"})
        return self

    @model_validator(mode="after")
    def _filtered_dimension_grouped(self):
        if set(self.group_by) & {f.dimension for f in self.filters}:
            raise PydanticCustomError("filtered_dimension_grouped",
                                      "filtered_dimension_grouped: a dimension is in both group_by and filters",
                                      {"field": "group_by"})
        return self


# --- 5. Plan -> scopes.plan_json -----------------------------------------------------------------
class Plan(Closed):
    schema_version: SchemaVersion
    scope_id: str
    scope_version: Annotated[int, Field(ge=1)]
    plan_version: Annotated[int, Field(ge=1)]
    source: Literal[PLAN_SOURCES]
    brief: str | None
    cells: list[PlanCell]
    rubric_items: list[NonEmpty]
    # 1.10: left out when null, so a plan without imported sets is stored byte for byte as before.
    imported_sets: Annotated[ImportedSets | None, Field(default=None, exclude_if=lambda sets: sets is None)]
    # scope 1.36: a resolve after the save changed the resolution the plan was checked against.
    # Left out when false, so a plan checked against its resolution is stored byte for byte as before.
    needs_recheck: Annotated[bool, Field(default=False, strict=True, exclude_if=lambda flag: not flag)]
    # scope 1.46: the planner the plan was built or saved under (generate.plan's
    # PLANNER_VERSION). Left out when absent: a plan stored before 1.46 reads as an older planner's.
    planner_version: Annotated[int | None, Field(default=None, ge=1, strict=True, exclude_if=lambda v: v is None)]
    # scope 1.46: why needs_recheck is true, set on a read (never stored); left out when absent.
    recheck_reason: Annotated[Literal["resolution_changed", "planner_changed"] | None,
                              Field(default=None, exclude_if=lambda v: v is None)]
    created_by: NonEmpty
    created_at: DateTime

    @model_validator(mode="after")
    def _unique_cells(self):
        _no_repeat([c.cell_id for c in self.cells], "cells[{i}].cell_id")
        return self


# --- 6. CostEstimate (not stored) ----------------------------------------------------------------
class ModelCalls(Closed):
    planning: Annotated[int, Field(ge=0)]
    phrasing: Annotated[int, Field(ge=0)]
    corroboration: Annotated[int, Field(ge=0)]
    round_trip: Annotated[int, Field(ge=0)]
    quality: Annotated[int, Field(ge=0)]
    repair: Annotated[int, Field(ge=0)]  # 1.13
    rubric: Annotated[int, Field(ge=0)]


class EstimatedCost(Closed):
    amount: Annotated[float, Field(ge=0)] | None
    unit: str | None
    label: Literal[SHARE_LABELS]


class EstimatedMinutes(Closed):
    generate: Annotated[int, Field(ge=0, strict=True)] | None
    run: Annotated[int, Field(ge=0, strict=True)] | None


class CostEstimate(Closed):
    scope_id: str
    scope_version: Annotated[int, Field(ge=1)]
    plan_version: Annotated[int, Field(ge=1)]
    questions: Annotated[int, Field(ge=0)]
    repeats: Annotated[int, Field(ge=1)]
    personas: Annotated[int, Field(ge=0)]  # 1.50: the registered personas; 0 when none (the base is asked too)
    asks: Annotated[int, Field(ge=0)]
    model_calls: ModelCalls
    estimated_cost: EstimatedCost
    over_cap: bool
    # 1.11: left out where no history was read, so generate's own estimate is as before.
    estimated_minutes: Annotated[EstimatedMinutes | None, Field(default=None, exclude_if=lambda m: m is None)]

    @model_validator(mode="after")
    def _asks(self):
        if self.asks != self.questions * self.repeats * (1 + self.personas):  # 1.50: the base is asked too
            raise PydanticCustomError("asks", "asks must be questions x repeats x (1 + personas)", {"field": "asks"})
        return self


# --- 7. TableSemantics (1.4, 1.5, not stored) ---------------------------------------------------------
SOURCE_KINDS = ("metric_view", "table_columns", "genie_snippet", "dashboard_field", "comment")
JOIN_KEY_KINDS = ("primary", "foreign")
SKIP_REASONS = ("no_definition", "unsupported_type", "no_type", "bad_name", "name_reserved", "bad_constraint",
                "identifier", "time_part")  # An identifier-like column is never a measure; G5: a time part isn't one


class SemanticSource(Closed):
    kind: Literal[SOURCE_KINDS]
    id: NonEmpty


class TableMeasure(Closed):
    name: NonEmpty
    type: NonEmpty | None
    expr: NonEmpty
    source: SemanticSource
    more_sources: list[SemanticSource] = Field(default_factory=list, exclude_if=lambda value: not value)  # 1.8


class DefinitionConflict(Closed):
    code: Literal["conflicting_definitions"]
    name: NonEmpty
    sources: Annotated[list[SemanticSource], Field(min_length=2)]
    owner_roles: Annotated[list[Literal[OWNER_ROLES]], Field(min_length=2)]


class TableDimension(Closed):
    name: NonEmpty
    type: NonEmpty
    source: SemanticSource


class JoinKey(Closed):
    kind: Literal[JOIN_KEY_KINDS]
    columns: Annotated[list[str], Field(min_length=1)]
    parent_table: str | None
    parent_columns: list[str]
    source: SemanticSource


class Skipped(Closed):
    name: str
    reason: Literal[SKIP_REASONS]


class TableSemantics(Closed):
    asset_ref: NonEmpty
    columns: list[str]
    measures: Annotated[list[TableMeasure], Field(min_length=1)]
    dimensions: list[TableDimension]
    time_dimensions: list[str]
    join_keys: list[JoinKey]
    skipped: list[Skipped]
    conflicts: list[DefinitionConflict] = Field(default_factory=list, exclude_if=lambda value: not value)  # 1.8


# --- 7b. AgentSemantics (1.7, not stored) --------------------------------------------------------------
AGENT_SKIP_KINDS = ("space", "measure", "filter", "expression", "join")
AGENT_SKIP_REASONS = ("space_unreadable", "bad_entry", "duplicate_id", "not_one_table", "table_unread",
                      "alias_qualified", "unknown_name", "function_not_allowed", "not_an_expression", "wrong_kind",
                      "bad_join")


class AgentMeasure(Closed):
    asset_ref: NonEmpty
    name: NonEmpty
    expr: NonEmpty
    source: SemanticSource


class AgentFilter(Closed):
    asset_ref: NonEmpty
    expr: NonEmpty
    source: SemanticSource


class AgentDimension(Closed):
    asset_ref: NonEmpty
    name: NonEmpty
    expr: NonEmpty
    source: SemanticSource


class JoinEdge(Closed):
    left_table: NonEmpty
    right_table: NonEmpty
    left_columns: Annotated[list[str], Field(min_length=1)]
    right_columns: Annotated[list[str], Field(min_length=1)]
    source: SemanticSource


class CommentedColumns(Closed):
    asset_ref: NonEmpty
    columns: Annotated[list[str], Field(min_length=1)]


class AgentSkipped(Closed):
    kind: Literal[AGENT_SKIP_KINDS]
    id: str
    reason: Literal[AGENT_SKIP_REASONS]


class AgentSemantics(Closed):
    agent_id: NonEmpty
    measures: list[AgentMeasure]
    filters: list[AgentFilter]
    dimensions: list[AgentDimension]
    join_edges: list[JoinEdge]
    commented_columns: list[CommentedColumns]
    skipped: list[AgentSkipped]


DASHBOARD_SKIP_KINDS = ("dashboard", "dataset", "field", "filter")  # scope 1.25
DASHBOARD_SKIP_REASONS = ("dashboard_unreadable", "joined_dataset", "computed_column", "parameterized", "unparseable_sql",
                          "not_one_table", "table_unread", "not_one_aggregate", "function_not_allowed", "unknown_name",
                          "duplicate_field")


class DashboardSkipped(Closed):
    kind: Literal[DASHBOARD_SKIP_KINDS]
    id: str
    reason: Literal[DASHBOARD_SKIP_REASONS]


class DashboardSemantics(Closed):
    """scope 1.25: a dashboard's measure definitions and filter candidates, from SPK-39's shape; not stored."""

    dashboard_id: NonEmpty
    measures: list[AgentMeasure]
    filters: list[AgentFilter]
    skipped: list[DashboardSkipped]


def parse_scope_definition(document: object) -> ScopeDefinition:
    """Validate a parsed definition; raise ScopeError naming the first invalid field."""
    return parse(ScopeDefinition, document, ScopeError)


def parse_plan(document: object) -> Plan:
    """Validate a parsed plan; raise ScopeError naming the first invalid field (a cell names its index)."""
    return parse(Plan, document, ScopeError)
