from datetime import date, datetime
from enum import Enum
from typing import Annotated, Any, Literal

from pydantic import (
    AfterValidator,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    PrivateAttr,
    field_validator,
    model_serializer,
    model_validator,
)
from pydantic.json_schema import SkipJsonSchema, WithJsonSchema

from backend.routers._validators import (
    PATTERN_ID_PATTERN,
    PERSONA_DESCRIPTION_SCHEMA,
    PERSONA_NAME_SCHEMA,
    ROLE_GROUP_SCHEMA,
    RUN_ID_PATTERN,
    SCOPE_ID_PATTERN,
    checked_persona_description,
    checked_persona_name,
    checked_role_group,
    scope_id_without_version_suffix,
)

# Hard ceiling on a Genie Agent space description. Enforced here for the wizard endpoint
# and on the live create-agent path (see backend/services/create_agent.py, which imports it).
MAX_DESCRIPTION_CHARS = 2000


# ===== GenieIQ Models =====

class MaturityLevel(str, Enum):
    """Maturity level for a Genie Agent (3-tier)."""
    NOT_READY = "Not Ready"
    READY_TO_OPTIMIZE = "Ready to Optimize"
    TRUSTED = "Trusted"


class CheckDetail(BaseModel):
    """A single scoring check result."""
    label: str
    passed: bool
    detail: str | None = None       # Human-readable context (e.g., "3/8 tables (38%)")
    severity: Literal["pass", "warning", "fail"] | None = None


class ScanResult(BaseModel):
    """IQ scan result for a Genie Agent."""
    space_id: str
    score: int = Field(..., ge=0, le=12)
    total: int = 12
    maturity: MaturityLevel
    optimization_accuracy: float | None = None  # 0.0-1.0, None if never optimized
    checks: list[CheckDetail] = Field(default_factory=list)
    findings: list[str] = Field(default_factory=list)
    next_steps: list[str] = Field(default_factory=list)
    warnings: list[str] = Field(default_factory=list)               # Advisory findings from warning-severity checks
    warning_next_steps: list[str] = Field(default_factory=list)     # Paired with warnings
    scanned_at: str  # ISO datetime string


class SpaceListItem(BaseModel):
    """Summary item for the space list."""
    space_id: str
    display_name: str
    score: int | None = None
    maturity: str | None = None
    optimization_accuracy: float | None = None  # 0.0-1.0, None if never optimized
    is_starred: bool = False
    last_scanned: str | None = None  # ISO datetime
    space_url: str | None = None


class SpaceScanRequest(BaseModel):
    """Request to trigger an IQ scan."""
    space_id: str = Field(..., min_length=1, max_length=64)


class StarToggleRequest(BaseModel):
    """Request to toggle star on a space."""
    starred: bool


class AdminDashboardStats(BaseModel):
    """Org-wide statistics for the admin dashboard."""
    total_spaces: int
    scanned_spaces: int
    avg_score: float
    critical_count: int  # score <= 20
    maturity_distribution: dict[str, int]


class LeaderboardEntry(BaseModel):
    """Entry in the leaderboard."""
    space_id: str
    display_name: str
    score: int
    maturity: str
    last_scanned: str | None = None


class AlertItem(BaseModel):
    """Alert for a space with critical issues."""
    space_id: str
    display_name: str
    score: int
    top_finding: str | None = None


# ===== Create Wizard Models =====

class CreateSpaceRequest(BaseModel):
    """Request body for the Create Space Wizard endpoint."""
    display_name: str = Field(..., min_length=1, max_length=255)
    serialized_space: dict
    parent_path: str | None = Field(None, max_length=1000)
    description: str = Field("", max_length=MAX_DESCRIPTION_CHARS)


class CreateSpaceResponse(BaseModel):
    """Response from the Create Space Wizard endpoint."""
    space_id: str
    display_name: str
    space_url: str


class LLMModelInfo(BaseModel):
    """Selectable chat model served by Databricks Model Serving."""
    name: str
    displayName: str
    isDefault: bool = False
    optimizerPromptBudgetChars: int | None = None
    contextTier: Literal["standard", "long"] | None = None


# ── Auto-Optimize preflight permissions ──────────────────────────────────
# Mirrored on the frontend as `GSOPermissionCheck` in `frontend/src/types/index.ts`.
# Both halves must stay in sync — update together (see AGENTS.md §Models).


class SchemaAccessStatus(BaseModel):
    """Per-schema access summary returned by the Auto-Optimize preflight.

    Emitted once per UC schema the job SP would read from. ``grant_sql`` is
    populated when ``read_granted`` is ``False`` so the UI can show a
    one-click remediation hint."""

    catalog: str
    schema_name: str
    read_granted: bool
    grant_sql: str | None = None


class QueryHistoryWarehouseStatus(BaseModel):
    warehouse_id: str
    name: str
    accessible: bool = False


class QueryUsageSignal(BaseModel):
    status: Literal[
        "system_table_available",
        "warehouse_api_available",
        "partially_available",
        "unavailable",
    ] = "unavailable"
    system_table_available: bool = False
    warehouse_api_available: bool = False
    warehouses: list[QueryHistoryWarehouseStatus] = Field(default_factory=list)
    inaccessible_warehouses: list[str] = Field(default_factory=list)
    system_grant_sql: str | None = None


class PermissionCheckResponse(BaseModel):
    """Payload for ``GET /auto-optimize/permissions``.

    Shape contract for the Auto-Optimize permissions preflight. The UI's
    PermissionAlert consumes the SP and schema access fields to show
    grant-based remediation."""

    sp_display_name: str
    sp_application_id: str = ""
    sp_has_manage: bool
    schemas: list[SchemaAccessStatus]
    can_start: bool
    errors: list[str] = []
    query_usage_signal: QueryUsageSignal | None = None


# ── Metric view entitlement probe (POV §7.3.1 / MV-D8) ───────────────────
# Mirrored on the frontend as `MvProbeResult` in `frontend/src/types/index.ts`.
# Both halves must stay in sync — update together (see AGENTS.md §Models).


MvCheckStatus = Literal["GRANTED", "DENIED", "UNKNOWN"]


class MvPrivilegeRow(BaseModel):
    """One Unity Catalog privilege the signed-in user must hold to create a view.

    ``label`` is the POV §7.3.1 wording (``"CREATE TABLE on finance.sales"``) and
    is the key used in ``MvProbeResult.results``."""

    label: str
    privilege: str
    securable: str
    status: MvCheckStatus
    detail: str | None = None


class MvCapabilityRow(BaseModel):
    """One runtime capability the generated YAML depends on (MV-D8).

    ``required_dbr`` is a Databricks Runtime floor. ``UNKNOWN`` is the honest
    answer on a SQL warehouse, which reports only a DBSQL version — the
    generator then withholds the optional feature, and the create floor is left
    to fail closed at write time rather than blocking an entitled user (MV-D13).

    ``observed_warehouse_id`` records which compute the row was read on, because
    a capability belongs to the compute rather than to the user: re-verifying on
    a different warehouse invalidates the row instead of inheriting it."""

    capability: str
    label: str
    required_dbr: str
    observed_version: str | None = None
    runtime_kind: Literal["DBR", "DBSQL", "UNAVAILABLE"] = "UNAVAILABLE"
    observed_warehouse_id: str | None = None
    status: MvCheckStatus
    optional: bool = False
    detail: str | None = None


class MvProbeResult(BaseModel):
    """Payload for ``POST /auto-optimize/mv/probe``.

    Shape follows POV §7.3.1 verbatim (``results`` is the flat
    check-label-to-status map that section prints) and adds the typed
    ``privileges`` / ``capabilities`` rows the UI renders. ``capabilities`` rows
    also satisfy the ``CapabilityRow`` Protocol that the engine's
    ``mv_yaml.validate`` reads them through — structurally, since the engine does
    not import this module; keep the three fields it names. Never carries a token
    or an SP identity: every check runs under the signed-in user's OBO client."""

    probe_id: str
    checked_as: str
    auth_identity: Literal["OBO"] = "OBO"
    target: str
    checked_at: str
    results: dict[str, MvCheckStatus] = Field(default_factory=dict)
    privileges: list[MvPrivilegeRow] = Field(default_factory=list)
    capabilities: list[MvCapabilityRow] = Field(default_factory=list)
    verdict: Literal["SUFFICIENT", "INSUFFICIENT", "UNKNOWN"]
    missing: list[str] = Field(default_factory=list)
    remediation_sql: str | None = None
    fallback_mode: Literal["suggest_only"] = "suggest_only"
    materialize_consented: bool = False
    consent_recorded: bool = False
    errors: list[str] = Field(default_factory=list)
    # Prompt 15.8 fix #3 — the space's audience, derived from its ACL (principals
    # with CAN RUN / CAN VIEW / CAN MANAGE), so the consent modal's GRANT preview
    # names a real grantee instead of a literal ``<grantee>``. Best-effort: an
    # unreadable ACL leaves this empty and the modal falls back to the raw
    # statement. Populated in the router after the probe (the entitlement probe
    # stays audience-agnostic).
    audience_grantees: list[str] = Field(default_factory=list)


class MvConsentVerification(BaseModel):
    """Result of re-verifying a recorded consent against a fresh probe.

    Downgrades only: ``create_and_attach`` survives exactly when the fresh probe
    still says SUFFICIENT for the same identity and the same target."""

    probe_id: str
    effective_mode: Literal["create_and_attach", "suggest_only"]
    verdict: Literal["SUFFICIENT", "INSUFFICIENT", "UNKNOWN"]
    downgrade_reason: str | None = None
    fresh_probe: MvProbeResult


# ── Metric view proposals / create-and-attach (Prompt 9, MV-D1/D21/D22) ──
# TS mirror (Prompt 11): the run-config panel consumes MvConsentPayload,
# MvProposal, MvProposalsResponse, and MvSpaceProposalsResponse, all mirrored in
# `frontend/src/types/index.ts` per AGENTS.md §Models. MvDdlArtifact,
# MvProposalDecisionRequest/Response, MvDropRequest/Response, and MvCreatedObject
# still have no frontend consumer — they belong to the Prompt 13 output screen;
# mirror them there rather than adding dead TS surface before there is a caller.


class MvConsentPayload(BaseModel):
    """The scoped, recorded authorization carried on a ``create_and_attach`` run.

    ``probe_id`` keys ``genie_opt_mv_consents`` (MV-D16 — there is no
    ``consent_id`` column); ``granted_by`` / ``granted_at`` are the audit pair.
    Re-verified under OBO at trigger time before any write (MV-D1)."""

    granted_by: str
    granted_at: str
    probe_id: str


class MvProposalMeasure(BaseModel):
    """One member measure of a view-grained proposal bundle (MV-D30).

    A bundle governs one or more recurring measures over a shared source-table
    grain. Each member carries its own per-measure ``dedup_fingerprint`` — the
    identity suppression is enforced at — plus the recurrence evidence the card's
    justification is assembled from. A legacy single-measure proposal reads back
    as a one-element list, so a client can treat every proposal uniformly."""

    display_name: str | None = None
    expr: str | None = None
    dedup_fingerprint: str | None = None
    recurrence: int | None = None
    provenance_count: int | None = None
    benchmark_question_ids: list[str] | None = None


class MvProvenanceLabel(BaseModel):
    """A provenance id resolved to a human thing for the card (Prompt 15.9 item d).

    The advisor stamps each occurrence with a prefixed id (``sql_snippet:`` /
    ``trusted_asset:`` / ``gso_patch:``); rendering those raw at the user is the
    defect 15.9 item (d) closes. Resolved SERVE-TIME from the current space config
    so existing proposals gain labels without a re-scan: a ``sql_snippet`` id →
    the snippet's display name (``detail`` = its expression), a ``trusted_asset``
    id → its example-question text, a ``gso_patch`` id → its lever/iteration. The
    raw ``id`` rides along so the card can keep it behind a "show raw ids"
    debugging affordance. UI display only — the metadata firewall is untouched."""

    id: str
    kind: str
    label: str
    detail: str | None = None


class MvProposal(BaseModel):
    """One advisor proposal (a ``genie_opt_mv_candidates`` row) as the UI reads it.

    JSON columns arrive decoded to their POV Part 4 field names. ``confidence_score``
    is 0–100; ``approved_for_rerun`` gates ``create_and_attach`` (MV-D1).

    ``measures`` (MV-D30, Prompt 15.3) is the view-grained bundle's members,
    read from ``evidence.measures``. A pre-15.3 single-measure row synthesizes a
    one-element list from its own row, so every proposal is a bundle to the UI."""

    suggestion_id: str
    dedup_fingerprint: str
    target_space_id: str
    run_id: str | None = None
    candidate_type: str
    confidence_score: float | None = None
    tier: str | None = None
    # MV-D32 as-implemented (Prompt 15.7b): the tier the score alone earned and
    # whether MV-D15 coverage capped it. Both computed in mv_scoring, persisted
    # additively. The panel promotes a coverage-capped-strong proposal (uncapped
    # MEDIUM+ AND tier_capped_by_coverage) into the default list under a
    # "Strong (evidence-limited)" badge. None on legacy rows → tier-only split.
    uncapped_tier: str | None = None
    tier_capped_by_coverage: bool | None = None
    proposed_object: str | None = None
    measures: list[MvProposalMeasure] = []
    # MV-D35 (Prompt 15.8) — the facts row leads the card with the proven gates.
    # COMPUTED at hydration from per-row proof, never persisted: each key is
    # present ONLY when that gate provably ran for this row (a servable rendered
    # body proves validated+executable; a PROPOSE verdict with no conflicts
    # proves no-overlap). A row lacking the proof carries no key for that check,
    # so a check that did not run is never rendered — "a check that lies is
    # worse than the percent". Values are "PASS" today; the map is open so a
    # future gate outcome (e.g. a soft warning) can ride the same field.
    checks: dict[str, str] | None = None
    score_components: dict[str, Any] | None = None
    evidence: dict[str, Any] | None = None
    # Prompt 15.9 item (d): the evidence provenance ids resolved to human labels
    # (serve-time, from the current space config). None on the pure row map; the
    # proposals endpoints populate it. The card renders these and keeps the raw
    # ids behind a "show raw ids" affordance.
    provenance_labels: list[MvProvenanceLabel] | None = None
    provenance: dict[str, Any] | None = None
    alternatives: list[Any] | None = None
    conflicts: list[Any] | None = None
    requested_mode: str | None = None
    effective_mode: str | None = None
    decision: str | None = None
    decided_by: str | None = None
    decided_at: str | None = None
    suppressed_until: str | None = None
    approved_for_rerun: bool = False
    # MV-D34 attach-at-approval marker: true when this proposal's ``proposed_object``
    # is already shelved on the Agent's ``data_sources.metric_views``. Computed
    # serve-time from the live config (the source of truth), NOT from a ledger
    # status, so a user detach in Genie un-marks it on the next load and a view
    # attached out-of-band is still recognized. Lets the list badge an
    # already-created proposal instead of re-offering [Create this metric view].
    attached: bool = False
    # MV-D117: the rendered body predates the current renderer (MV-D113). The
    # card shows a re-scan notice instead of DDL, facts, or a create action.
    stale_body: bool = False
    created_at: str | None = None
    updated_at: str | None = None


class MvProposalsResponse(BaseModel):
    """``GET /runs/{run_id}/mv-proposals`` — the run's proposals, newest first."""

    run_id: str
    proposals: list[MvProposal] = Field(default_factory=list)


class MvLastScan(BaseModel):
    """Summary of a space's most recent advice scan, for MV-D31 hydrate-on-mount.

    Lets the panel say "last scanned <when> — N proposals" and reproduce the last
    run's empty/skip state on mount without re-running a multi-minute scan. Every
    field is *derived* — ``scanned_at`` / ``duration_seconds`` / ``status`` come
    from the advice run's terminal ``genie_opt_stages`` row, and ``skip_reason`` /
    ``measures_found`` from that row's ``detail_json`` (``AdvisorOutcome.detail()``
    already carries both keys) — so this is a read of existing state, not a new
    ``genie_opt_runs`` column. ``None`` at the response level means the space has
    never been scanned, which the panel renders as the never-scanned state (a
    first-class "Scan" affordance) rather than as an empty result."""

    scanned_at: str | None = None
    duration_seconds: float | None = None
    status: str | None = None
    skip_reason: str | None = None
    measures_found: int | None = None
    proposal_count: int = 0


class MvSpaceProposalsResponse(BaseModel):
    """``GET /spaces/{space_id}/mv-proposals`` — a space's proposals (MV-D23).

    Space-scoped twin of ``MvProposalsResponse`` for the run-config panel's
    re-run gate, which asks a space-scoped question ("what has this Agent had
    approved?") and must not borrow a prior ``run_id`` to stand in for it. The
    element type is the SAME ``MvProposal`` as the run-keyed response, so the
    proposal card renders from one shape in both the output screen (per-run) and
    this panel (per-space).

    ``last_scan`` (MV-D31) hydrates the advice panel on mount: the timestamp,
    real duration, and empty/skip state of the space's most recent scan, so the
    surface opens showing "last scanned … — N proposals" instead of a bare
    button, and the multi-minute scan is a deliberate Re-scan, not the price of
    opening the panel. ``None`` means never scanned."""

    space_id: str
    proposals: list[MvProposal] = Field(default_factory=list)
    last_scan: MvLastScan | None = None


class MvSuggestResponse(BaseModel):
    """``POST /spaces/{space_id}/mv/suggest`` — an on-demand advice run (MV-D23).

    The IQ Scan surface asks the advisor to score a space right now, with no
    optimization run. The backend writes a born-terminal sentinel advice run,
    runs the SparkSession-free advisor over the space's curated corpus, and
    returns its outcome plus the persisted proposals.

    ``status`` is the advisor's own ``COMPLETE`` | ``SKIPPED`` | ``FAILED``;
    ``skip_reason`` distinguishes the honest empties (no parseable SQL, no
    candidates, an estate that already governs every measure) from a failure, so
    the panel can render *found* vs *EMPTY* vs *denial* without inferring intent
    from an empty list. ``measures_found`` disambiguates the two ``NO_CANDIDATES``
    empties the skip reason alone conflates (Prompt 15.3, the governance ladder):
    ``0`` means the scan found no recurring measure to govern, while ``> 0`` with
    ``NO_CANDIDATES`` means every recurring measure is ALREADY governed — the
    "you're in good shape" confidence empty, not a barren one. ``proposals`` is
    the SAME ``MvProposal`` shape the space-scoped and run-keyed lists return, so
    ``MvSuggestOnlyPanel`` mounts these cards from this space-scoped source with
    no component change."""

    space_id: str
    run_id: str
    status: str
    skip_reason: str | None = None
    measures_found: int | None = None
    error: str | None = None
    proposals: list[MvProposal] = Field(default_factory=list)


class MvRegisterRequest(BaseModel):
    """``POST /spaces/{space_id}/mv/register`` — a bring-your-own view (MV-D24).

    ``full_name`` is the three-part UC identifier of a metric view the user
    created themselves. ``suggestion_id`` is optional: when the user claims the
    view implements a specific proposal, the backend checks the claim by
    comparing dedup fingerprints rather than trusting it."""

    full_name: str
    suggestion_id: str | None = None


class MvRegisterResponse(BaseModel):
    """Result of a bring-your-own registration (MV-D24).

    A single shape carries both the verified and refused states the panel
    renders: ``registered`` is the verdict and ``reason`` explains a refusal
    (not a metric view, not visible, failed validation, claim mismatch). On
    success ``run_id`` is the sentinel advice run hosting the ``USER_CREATED``
    ledger row and ``warnings`` are advisory lints that did not block."""

    registered: bool
    full_name: str
    provenance: str = "USER_CREATED"
    run_id: str | None = None
    suggestion_id: str | None = None
    reason: str | None = None
    warnings: list[str] = Field(default_factory=list)


class MvCreateAtApprovalRequest(BaseModel):
    """``POST /spaces/{space_id}/mv/create`` — create-at-approval (MV-D34).

    The user is standing in front of the suggestion on the IQ surface, their OBO
    token is live, and a fresh probe already ran and recorded consent. This
    creates the ONE approved proposal now, under OBO, in the consented schema —
    the same rails as bring-your-own registration (advice run + ``OBO_CREATED``
    ledger), except the app issues the ``CREATE`` instead of verifying an
    existing view. ``probe_id`` keys the recorded consent to re-verify
    (downgrade-never-upgrade); attach and lift stay the next run's job."""

    suggestion_id: str = Field(..., pattern=r"^[0-9a-zA-Z_:-]{1,128}$")
    probe_id: str = Field(..., pattern=r"^[0-9a-zA-Z_:-]{1,128}$")


class MvCreateAtApprovalResponse(BaseModel):
    """Result of a create-at-approval (MV-D34).

    One shape carries the three outcomes the card renders. ``created`` true: the
    metric view exists under OBO — ``full_name`` + the sentinel advice ``run_id``
    hosting the ``OBO_CREATED`` ledger row. ``attached`` then reports whether the
    view was also shelved on the Agent config in the same call (MV-D34
    attach-at-approval): true means the semantic model and optimization already
    reflect it; ``created and not attached`` means the config PATCH failed (e.g.
    the user lacks CAN EDIT), so the card tells the user to attach it themselves.
    ``grant_sql`` is the copy-ready ``GRANT SELECT … TO <optimizer SP>`` the view
    needs so a later optimization run (a different principal) can read it — the
    one manual step left after attach. ``created`` false with ``degraded`` true:
    the fresh probe re-verified below SUFFICIENT (downgrade-never-upgrade,
    MV-D1/MV-D34), so nothing was created and the card falls back to [Approve for
    later] with ``remediation_sql`` shown copy-ready. ``created`` false with
    ``degraded`` false: a create-time failure (revalidation drop, collision)
    with ``reason``, never a silent empty. ``owner`` names the view's Unity
    Catalog owner when it already existed, and ``grant_sql`` is returned only
    when the caller owns the view (``OBO_CREATED``), since only the owner can
    run it (MV-D120)."""

    created: bool
    degraded: bool = False
    attached: bool = False
    # MV-D34 idempotent re-approval: true when the view already existed (as a
    # metric view) and this call only (re)attached it — the card then says
    # "attached an existing view" instead of claiming a fresh create.
    already_existed: bool = False
    full_name: str | None = None
    run_id: str | None = None
    suggestion_id: str | None = None
    provenance: str = "OBO_CREATED"
    # The view's Unity Catalog owner when it already existed (MV-D120); None for a
    # view this call created. grant_sql is returned only when the caller owns it.
    owner: str | None = None
    verdict: str | None = None
    remediation_sql: str | None = None
    grant_sql: str | None = None
    reason: str | None = None
    # Workspace URL so the created terminal can deep-link the new view in Catalog
    # Explorer (…/explore/data/<catalog>/<schema>/<view>). Resolved from the
    # caller's client config; None if unavailable (the link is then omitted).
    workspace_host: str | None = None


class MvSemanticGraphDimension(BaseModel):
    """One dimension (``fields``/``dimensions`` entry) of a metric view's YAML.

    Prompt 12f. ``binding`` is which relation the expression reads from — the
    joined table's fqn when ``expr`` is qualified by a join ALIAS declared in the
    same YAML, else the MV's own ``source``. It is resolved from the parsed
    document only: an expression whose qualifier matches no declared alias
    resolves to the source rather than guessing a table, because a binding the
    YAML does not prove is worse than no binding at all."""

    name: str
    expr: str | None = None
    binding: str | None = None


class MvSemanticGraphNode(BaseModel):
    """One node in a space's semantic model graph (Prompt 12, MV-D23).

    ``kind`` is ``table`` | ``metric_view`` | ``measure``. Layout is a
    deterministic layered layout: ``col`` 0 = source/fact tables, 1 = joined
    dimension tables, 2 = metric views, 3 = measure concepts; ``row`` orders
    within a column. ``governance`` (measure concepts only) is the ladder rung —
    ``governed`` (a measure exposed by an attached metric view) / ``curated``
    (``instructions.sql_snippets.measures`` — structured name+expr, no parsing) /
    ``ungoverned`` (recurs only in proposal evidence). ``origin`` is the chip's
    non-color discriminator. ``proposed`` marks the ghosted overlay MV (the
    overlay itself is synthesized client-side; the server never emits it).

    ``coverage`` (Prompt 12b, SQL-coverage lens) is the number of curated SQL
    statements (``example_question_sqls``, plus curated ``sql_snippets.measures``)
    that touch this table or measure concept — an ADDITIVE field a Prompt 12
    client that never learned the lens simply ignores. ``0`` is a legible cold
    spot (a table no curated SQL exercises), not an error; ``None`` means the
    lens did not run for this node kind. ``benchmark_question_ids`` (evidence
    lens) carries the ``evidence.benchmark_question_ids`` of the proposal backing
    an ungoverned concept, so the question→measure evidence is a first-class,
    Prompt-14-classifiable field rather than only reachable through the card."""

    id: str
    kind: Literal["table", "metric_view", "measure"]
    label: str
    col: int
    row: int
    governance: Literal["governed", "curated", "ungoverned"] | None = None
    origin: str | None = None
    proposed: bool = False
    coverage: int | None = None
    benchmark_question_ids: list[str] | None = None
    # Prompt 12e / MV-D33 (metric_view nodes only). ``True`` when the MV's YAML
    # was read and parsed (a real ``source``), so its member tables and ``uses``
    # arrows are proven; ``False`` when the DESCRIBE/parse failed — the node
    # renders "definition unavailable" and draws NO arrows (unreadable is
    # unproven, MV-D33 constraint 2). ``None`` for non-MV nodes or when no read
    # was attempted (unconfigured) — additive, older clients ignore it.
    definition_available: bool | None = None
    # Prompt 12f (metric_view nodes only, and only when the YAML parsed): the
    # rest of what the definition already proved, so the curator inset can answer
    # "what IS this view" without a second read. ``mv_filter`` is the top-level
    # ``filter`` verbatim (a row filter silently applied to every query is exactly
    # the thing a curator must see); ``materialization`` is a one-line SUMMARY of
    # the ``materialization`` object (entry count + refresh cadence), never the
    # object itself, because the inset states posture, not configuration; and
    # ``dimensions`` are the declared fields with their resolved binding. All
    # three are additive and absent (``None``) for a non-MV node, an unreadable
    # YAML, or a definition that simply does not declare them.
    # The table the view reads FROM. The ``uses`` edges prove membership but not
    # which member is the root, and a root guessed from join direction is wrong
    # whenever the config declares a fact→fact join (detail rows pointing at their
    # header): the curator inset's join tree must be rooted where the YAML says.
    mv_source: str | None = None
    mv_filter: str | None = None
    materialization: str | None = None
    dimensions: list[MvSemanticGraphDimension] | None = None
    # Prompt 12f (measure concepts only): the attached metric view that ALREADY
    # exposes a measure of this name, set on an ungoverned/curated concept whose
    # name collides with a governed one. The Space-config panel raises it as an
    # overlap warning — the duplicate-definition risk the v7 contract puts on the
    # loose-measure panel. ``None`` when there is no collision.
    overlaps: str | None = None
    # Round-5 (table nodes only): the PROVEN fact/dim role, never guessed from
    # layout. ``fact`` when the table is a metric view's declared ``source``;
    # ``dim`` when it is only ever a join target (a join_specs "one" side or an
    # MV-YAML joined table). ``None`` when nothing proves it — the UI then labels
    # it a neutral "table" rather than asserting a role the data does not support
    # (the fix for facts/dims mislabelled by raw join direction).
    role: Literal["fact", "dim"] | None = None
    # Round-5 (measure concepts only): the measure's defining expression and, when
    # the source carries one, a human description — so selecting a measure can show
    # WHAT it computes in the detail panel, not just its governance. ``expr`` is the
    # canonical expression for a governed measure, the snippet SQL for a curated
    # one, and ``None`` for an ungoverned proposal (which exposes a name, not an
    # expression). ``description`` is best-effort and often ``None``.
    expr: str | None = None
    description: str | None = None
    # Phase 2 (v4 §6, table nodes only): the PARTICIPATING columns — join keys
    # parsed server-side from the join ``ON`` predicates, never the full column
    # list (which would recreate the wall-of-text the blueprint avoids). Drives
    # the Columns LOD's per-column rows and column-accurate join ports. ADDITIVE
    # and ``None`` for a non-table node or a table no parsed join key referenced,
    # so a client that predates the column model renders exactly as before.
    columns: list[str] | None = None


class MvSemanticGraphEdge(BaseModel):
    """One edge in the semantic model graph.

    ``join`` edges come from ``instructions.join_specs`` OR from a metric view's
    own YAML ``joins`` (Prompt 12e, MV-D33) — ``on`` is the predicate, decoded
    from ``sql[0]`` for config joins or the ``on``/``using`` clause for MV joins;
    ``relationship`` is decoded from the ``--rt=…--`` annotation (``sql[1]``), and
    ``scd2`` is true when the predicate carries an ``is_current`` guard.
    ``membership`` links a measure concept to its owning metric view. ``uses``
    (Prompt 12e, MV-D33) links a metric view to a table it sources — the proven
    at-rest arrow and the member set the select-time boundary wraps; emitted ONLY
    for an MV whose YAML parsed (arrows require proof). ``replaces`` is the
    overlay's dashed edge — client-only. ``derives`` (round-7) links a measure to
    a table its expression is built from — extracted from the measure's ``expr``
    (fully-qualified table references). It is the lineage a loose (Space-config)
    measure has when it belongs to no metric view: the client renders it ONLY when
    the measure is selected, so clicking a loose measure lights up its source
    tables. Emitted only where the expr proves a reference (no expr → none).

    ``weight`` (Prompt 12b, SQL-coverage lens) is the number of curated SQL
    statements that traverse a ``join`` edge (touch both endpoints) — an ADDITIVE
    field older clients ignore; ``None`` means the lens did not weight this edge
    kind."""

    from_: str = Field(..., alias="from")
    to: str
    kind: Literal["join", "membership", "replaces", "uses", "derives"]
    on: str | None = None
    relationship: str | None = None
    scd2: bool = False
    weight: int | None = None
    # Phase 2 (v4 §6, join edges only): the parsed column endpoints of the ``on``
    # predicate — ``from_column`` on the ``from`` (left) side, ``to_column`` on
    # the ``to`` (right) side — so the canvas can terminate the join line at the
    # exact column ports. ADDITIVE and ``None`` when the predicate did not parse
    # to a column = column equality (e.g. a function join); the ``on`` text is
    # retained regardless for the detail inset.
    from_column: str | None = None
    to_column: str | None = None

    model_config = {"populate_by_name": True}


class MvSemanticGraph(BaseModel):
    """``GET /spaces/{space_id}/semantic-graph`` — a space's semantic model.

    Space-scoped (MV-D23: ``run_id`` presentational only). ``nodes``/``edges``
    are assembled LIVE from ``serialized_space`` (``data_sources``,
    ``instructions.join_specs``, ``instructions.sql_snippets.measures``) plus the
    Prompt 11 space-scoped proposals read — the same live, never-cached read
    ``/space/fetch`` performs, so the graph reflects what the signed-in user is
    entitled to see. ``proposals`` carries the SAME ``MvProposal`` shape the
    cards use so the client can synthesize the ghosted overlay with no new
    proposal payload.

    ``coverage_status`` / ``coverage_reason`` (Prompt 12b, SQL-coverage lens)
    report the lens outcome in the MV-D15 vocabulary — ``COMPUTED`` when curated
    SQL parsed and coverage counts are meaningful, ``EMPTY`` when the space has no
    curated SQL (the frame-7b honesty rule: show no coverage and say so), and
    ``UNAVAILABLE`` with a named ``coverage_reason`` when parsing degraded (never a
    500, never a silently-zero coverage). Both are ADDITIVE: a Prompt 12 client
    that never learned the lens ignores them and renders exactly as before."""

    space_id: str
    nodes: list[MvSemanticGraphNode] = Field(default_factory=list)
    edges: list[MvSemanticGraphEdge] = Field(default_factory=list)
    proposals: list[MvProposal] = Field(default_factory=list)
    coverage_status: str | None = None
    coverage_reason: str | None = None


class JoinCandidate(BaseModel):
    """A data-grounded candidate join surfaced by the Semantic Blueprint's Join
    Advisor (v4 §7) — **advice to the optimizer, never a Genie Agent config edit.**

    The Workbench does not make ad-hoc edits to ``serialized_space`` (that is the
    Genie product UI's job). A candidate is grounded in (a) a declared Unity
    Catalog foreign key (``match="fk"``), (b) name+type matching of key-like
    columns (``match="name-type"``), and scored by (c) a warehouse containment
    probe: the fraction of distinct ``from.from_col`` values present in
    ``to.to_col`` in ``[0,1]`` (``probe``), or ``None`` when no warehouse could
    run it (honest-empty — never a silent 0). Field aliases mirror the frontend
    ``JoinCandidate`` (``from``/``fromCol``/``toCol``) one-to-one.
    """

    id: str
    from_: str = Field(..., alias="from")
    from_col: str = Field(..., alias="fromCol")
    to: str
    to_col: str = Field(..., alias="toCol")
    rel: Literal["N:1", "1:1"] = "N:1"
    match: Literal["fk", "name-type", "probe"] = "name-type"
    probe: float | None = None
    note: str | None = None

    model_config = {"populate_by_name": True}


class JoinCandidatesResponse(BaseModel):
    """``GET /spaces/{space_id}/join-candidates`` — Join Advisor candidate pool.

    ``status`` is the honest-empty discriminator the inset renders:
    ``ok`` (candidates found), ``fully_connected`` (no unjoined key-like column
    pairs remain), ``no_candidates`` (nothing name/FK-matched), ``no_metadata``
    (no in-scope table's Unity Catalog metadata could be read), or
    ``no_warehouse`` (candidates exist but none could be containment-probed, so
    every ``probe`` is ``None``). Candidates are never applied — they are seeded
    as advice via ``POST /join-advice``."""

    space_id: str
    status: Literal["ok", "fully_connected", "no_candidates", "no_metadata", "no_warehouse"] = "ok"
    candidates: list[JoinCandidate] = Field(default_factory=list)


class JoinAdvicePayload(BaseModel):
    """``POST /spaces/{space_id}/join-advice`` body — the seeded candidate set.

    Persists the operator's checked candidates as **advice the next
    Auto-Optimize run validates and adds itself** (via ``add_join_spec``), never
    a declared ``join_spec`` written by the Workbench (the optimizer can add or
    update joins but cannot remove them — ``unified_loop.py:_ALLOWED_PATCH_TYPES``
    — so a locked wrong join would be a foot-gun). An empty ``seeds`` clears the
    space's pending advice."""

    seeds: list[JoinCandidate] = Field(default_factory=list, max_length=50)


class JoinAdviceResponse(BaseModel):
    """``GET``/``POST /spaces/{space_id}/join-advice`` — the persisted advice set.

    ``seeds`` is the pending advice the next run will consume; ``updated_at`` and
    ``seeded_by`` record who last seeded it. Empty ``seeds`` means no pending
    advice."""

    space_id: str
    seeds: list[JoinCandidate] = Field(default_factory=list)
    updated_at: str | None = None
    seeded_by: str | None = None


class MvDdlArtifact(BaseModel):
    """``GET /runs/{run_id}/mv-ddl`` — the rendered DDL artifact plus GRANT remediation.

    ``yaml_text`` is the immutable rendered body (MV-D22); ``ddl`` is the
    render-time ``CREATE VIEW`` wrapper; ``grant_sql`` is the copy-ready
    ``GRANT SELECT`` checklist for the space's audience, never auto-applied."""

    suggestion_id: str | None = None
    dedup_fingerprint: str | None = None
    proposed_object: str | None = None
    join_strategy: str | None = None
    # The view's source tables, parsed serve-time from ``yaml_text`` (the ``source:``
    # of the base plus each join). Lets the card show a "Source" attribute column
    # (deployed review #3) for existing candidates without a re-scan; the rendered
    # YAML is the authority, so this is right whether the row is new or legacy.
    source_tables: list[str] | None = None
    yaml_text: str | None = None
    ddl: str | None = None
    validation: dict[str, Any] | None = None
    grant_sql: str | None = None


class MvProposalDecisionRequest(BaseModel):
    """``POST /mv/proposals/{suggestion_id}/decision`` body.

    ``space_id`` resolves the ``(target_space_id, dedup_fingerprint)`` key the
    decision is recorded against. ``suppressed_until`` applies to a rejection."""

    space_id: str = Field(..., pattern=r"^[0-9a-zA-Z_-]{1,128}$")
    run_id: str | None = None
    decision: Literal["approved", "rejected"]
    suppressed_until: str | None = None


class MvProposalDecisionResponse(BaseModel):
    suggestion_id: str
    decision: Literal["approved", "rejected"]
    approved_for_rerun: bool


class MvDropRequest(BaseModel):
    """``POST /mv/created/{suggestion_id}/drop`` body.

    ``confirm`` must be ``true`` — the UC object may already have other consumers,
    so the drop is explicit and refuses unless ``status = DETACHED`` (MV-D6)."""

    run_id: str = Field(..., pattern=RUN_ID_PATTERN)
    confirm: bool = False


class MvLiftReport(BaseModel):
    """The isolated-lift report persisted on ``genie_opt_mv_created_objects.lift_report_json``.

    A verbatim mirror of ``LiftReport.to_dict()`` (the engine's frozen 14-key
    contract at ``optimization/eval_runner.py`` — mirror it, never reshape it):
    accuracies and deltas are 0–1 fractions, and needs-review questions are
    counted separately, excluded from both numerator and denominator on each
    side of the comparison."""

    delta_affected: float
    delta_suite: float
    regressed_question_ids: list[str] = Field(default_factory=list)
    needs_review_count: int
    pre_eval_run_id: str
    post_eval_run_id: str
    question_subset: list[str] = Field(default_factory=list)
    pre_accuracy_affected: float
    post_accuracy_affected: float
    pre_accuracy_suite: float
    post_accuracy_suite: float
    needs_review_question_ids: list[str] = Field(default_factory=list)
    graded_affected_count: int
    graded_suite_count: int


class MvCreatedObject(BaseModel):
    """A metric view created under OBO for a run (a ``genie_opt_mv_created_objects`` row)."""

    run_id: str
    suggestion_id: str
    full_name: str
    created_by: str | None = None
    # MV-D24 create-path discriminator. NULL in the ledger reads as the legacy
    # OBO_CREATED (additive-migration convention); USER_CREATED marks a view the
    # user registered themselves, which the app never drops.
    provenance: Literal["OBO_CREATED", "USER_CREATED"] = "OBO_CREATED"
    status: Literal["CREATED", "ATTACHED", "DETACHED", "DROPPED"]
    attach_patch_id: str | None = None
    baseline_eval_run_id: str | None = None
    post_attach_eval_run_id: str | None = None
    on_regression_action: str | None = None
    created_at: str | None = None
    # Decoded from ``lift_report_json``; present once the isolated attach eval ran.
    lift_report: MvLiftReport | None = None


class MvCreatedObjectsResponse(BaseModel):
    """``GET /runs/{run_id}/mv-created`` — the run's created-object ledger.

    ``downgrade_reason`` is a run-level signal read from the consent row: why a
    ``create_and_attach`` run was downgraded to ``suggest_only`` at trigger, or
    ``None`` when it was not. It is distinct from a per-object ``DETACHED`` status,
    which is a post-attach regression revert, not a pre-write downgrade."""

    run_id: str
    created: list[MvCreatedObject] = Field(default_factory=list)
    downgrade_reason: str | None = None


class MvDropResponse(BaseModel):
    suggestion_id: str
    full_name: str
    status: Literal["CREATED", "ATTACHED", "DETACHED", "DROPPED"]
    dropped: bool


# ── Auto-Optimize current version ────────────────────────────────────────
# Mirrored on the frontend as `CurrentVersionResponse` in
# `frontend/src/types/index.ts`. Both halves must stay in sync — update
# together (see AGENTS.md §Models).


class VersionMatch(BaseModel):
    """One known optimization version matching a live-state component."""

    run_id: str
    target: Literal["baseline", "champion"]
    started_at: str | None = None
    best_accuracy: float | None = None


class CurrentVersionResponse(BaseModel):
    """Payload for ``GET /auto-optimize/spaces/{space_id}/current-version``.

    Answers "which known optimization version is the live agent on?" by
    fingerprint-matching config and benchmarks independently against every
    history-visible captured run baseline / champion:

    * ``matched`` — config and benchmarks equal the same known version;
    * ``mixed`` — both components are known, but come from different versions;
    * ``drifted`` — one or both components match no known version;
    * ``history_incomplete`` — at least one expected baseline/champion lacks
      an authoritative API-observed capture, so a non-match is inconclusive;
    * ``no_known_versions`` — no runs with captured configs (nothing to
      compare); ``unavailable`` — the check itself failed (fail-open, the UI
      renders nothing); ``optimization_in_progress`` — an active run is
      mutating the live config, so matching would be noise.
    """

    status: Literal[
        "matched",
        "mixed",
        "drifted",
        "history_incomplete",
        "no_known_versions",
        "unavailable",
        "optimization_in_progress",
    ]
    current: VersionMatch | None = None
    also_matches: list[VersionMatch] = Field(default_factory=list)
    config_match: VersionMatch | None = None
    config_also_matches: list[VersionMatch] = Field(default_factory=list)
    benchmark_match: VersionMatch | None = None
    benchmark_also_matches: list[VersionMatch] = Field(default_factory=list)
    drifted_dimensions: list[Literal["config", "benchmarks"]] = Field(
        default_factory=list
    )
    live_update_time: str | None = None


class SpaceAccess(BaseModel):
    """The signed-in user's level on a Genie Agent, as Genie answers it."""

    space_id: str
    level: Literal["view", "edit", "manage"] | None


# ===== Genie One Eval Models =====
# Mirror api/openapi.yaml@1 (components.schemas) field for field; the class names are
# the schema names. frontend/src/types/index.ts mirrors each one — update together.

RunStatus = Literal["queued", "running", "succeeded", "partial", "failed", "cancelled"]
RunPhase = Literal["prepare", "ask", "grade", "publish"]
DeepLinksState = Literal["live", "expired", "unknown"]  # api 1.10; absent means unknown


class ErrorResponse(BaseModel):
    detail: str


class WarehouseStartingError(BaseModel):
    """1.187: GET /benchmarks?runs=false's 503 while the SQL warehouse starts."""

    model_config = ConfigDict(extra="forbid")  # the contract closes this schema (additionalProperties: false)

    detail: str
    code: Literal["warehouse_starting"]


class GrantStatus(BaseModel):
    """One row of the setup checklist: a grant, its probe result and how to fix it."""

    id: str
    identity: Literal["app_sp", "asking_group"]  # 1.162: asking_group replaces eval_sp
    object: str
    privilege: str
    # api 1.12, 1.162: not_yet_observed is an asking_group row before a finished run as the group recorded it.
    # api 1.161: not_configured is an optional setting left empty; nothing is probed.
    status: Literal["ok", "missing", "unknown", "not_yet_observed", "not_configured", "not_applicable"]
    required: bool
    grant_sql: str
    needed_for: list[str]
    # api 1.6: "run" rows come from the newest run's recorded probe and
    # never block Start; recorded_* name that run, null before any run and on config rows.
    source: Literal["config", "run"] = "config"
    # api 1.51: on app_sp.domains_api.read with status ok only, how many domains
    # the app service principal's Domains list returns; null on every other row and status.
    domains_readable: int | None = Field(default=None, ge=0)
    recorded_run_id: str | None = None
    recorded_at: datetime | None = None
    # api 1.197: on app_sp.trace_table.select with status ok only, the newest span of the engine's asks in the
    # trace view over the last 30 days; null on every other row and when no span arrived or the read didn't answer.
    observed_at: datetime | None = None
    # api 1.12, 1.162: on asking_group rows, the asking group's ID from the newest finished run that
    # asked as it; null when not observed or unknown.
    principal: str | None = None
    # api 1.134: a reason code for the status where the row's x-probe names one
    # (app_sp.trace_store.write missing: trace_store_unreachable). 1.136: app_sp.trace_tables.read_write
    # missing: trace_tables_not_created or trace_tables_no_grant. Null on every other row.
    # FD-16 slice 4: the row's feature stage, from the contract's x-stage table (info.x-grant-ids); absent where it names none.
    stage: Literal["ga", "public_preview", "beta"] = None  # type: ignore[assignment] -- absent (None) where no stage is named
    stage_label: str = None  # type: ignore[assignment] -- Beta, Public Preview; absent for ga and with no stage
    reason: str | None = None

    @model_serializer(mode="wrap")
    def _no_principal_on_app_sp_rows(self, handler):
        """api 1.12: ``principal`` is absent on app_sp rows, not null. FD-16: stage and stage_label are absent when unset."""
        data = handler(self)
        for key in ("stage", "stage_label"):
            if data.get(key) is None:
                data.pop(key, None)
        if self.identity != "asking_group":
            data.pop("principal", None)
        return data


class NotUsedCheck(BaseModel):
    """api 1.24: a setup row this install doesn't list in ``grants``; 1.25 adds install_unknown."""

    id: str
    needed_for: list[str]
    why: Literal["m2_not_installed", "install_unknown", "runs_trace_as_app"]  # api 1.146


class OntologyGraphNode(BaseModel):
    """api 1.77: the ported renderer's graph node (frontend/src/components/estate-map/types.ts), field for field."""

    id: str
    label: str
    kind: str
    domain_id: str | None = None
    parent_id: str | None = None
    parent_name: str | None = None
    x: float
    y: float
    size: float  # the number of the run's questions that touched the node
    cost: float | None = None
    member_count: int | None = None
    origin: str | None = None
    attach_level: str | None = None
    description: str | None = None
    meta: dict[str, str] | None = None


class OntologyGraphEdge(BaseModel):
    """api 1.77: the ported renderer's graph edge."""

    src: str
    dst: str
    kind: str
    weight: float | None = None
    verb: str | None = None
    rel_class: str | None = None
    detail: dict[str, str] | None = None


class OntologyGraphLevel(BaseModel):
    """api 1.77: one level of the ported renderer's graph. api 1.93: total, the candidate count before the cap (null
    before 1.93; equal to the kept count when nothing was cut)."""

    nodes: list[OntologyGraphNode]
    edges: list[OntologyGraphEdge]
    truncated: bool
    total: int | None = Field(default=None, ge=0)


class OntologyGraph(BaseModel):
    """api 1.77: the ported renderer's graph, field for field."""

    domains: OntologyGraphLevel
    assets: OntologyGraphLevel
    layout: str
    node_count: int = Field(ge=0)
    edge_count: int = Field(ge=0)
    state: Literal["fresh", "stale", "cold"]
    as_of: str | None = None
    root: OntologyGraphNode | None = None


class MapTurn(BaseModel):
    """api 1.204: one turn of a conversation question, its observed path's node IDs in time order."""

    model_config = ConfigDict(extra="forbid")

    turn: int = Field(ge=1)
    path_ids: list[str]
    # api 1.207: the turn's expected sources' node IDs, reached or not; left out on an older snapshot.
    expected_ids: list[str] | SkipJsonSchema[None] = Field(default=None, exclude_if=lambda value: value is None)


class MapQuestion(BaseModel):
    """api 1.77: one question's observed path and missing node IDs, in time order."""

    model_config = ConfigDict(extra="forbid")

    question_id: str
    # api 1.78: the question is in the version's held-out slice; left out while false.
    held_out: bool = Field(default=False, exclude_if=lambda value: not value)
    path_ids: list[str]
    missing_ids: list[str]
    # api 1.207: each expected source's node ID, reached or not (a missing definition stays in missing_ids).
    # Left out, never an empty list, on a map an older grade stored: the reader then knows only what was missed.
    expected_ids: list[str] | SkipJsonSchema[None] = Field(default=None, exclude_if=lambda value: value is None)
    # api 1.204: a conversation's path per turn (its turns' own paths); left out for a single question.
    turns: list[MapTurn] | SkipJsonSchema[None] = Field(default=None, exclude_if=lambda value: value is None)


class RunMap(BaseModel):
    """api 1.77: GET /runs/{run_id}/map; uc 1.38 map_snapshots.graph_json as served."""

    model_config = ConfigDict(extra="forbid")

    run_id: str
    scope: Literal["run", "estate"]
    status: Literal["running", "ready"]
    graph: OntologyGraph
    questions: list[MapQuestion]
    reason: Literal["domains_unreadable"] | None  # the Domains API unread: every asset ungrouped, none guessed


class OwnerSource(BaseModel):
    """api 1.70: one owner source and whether it grants."""

    model_config = ConfigDict(extra="forbid")

    # api 1.156: source 3 (owner_setting) and its setting_unreadable are retired
    source: Literal["owners_list", "domain_owners", "creator"]
    state: Literal["ok", "out"]
    reason: Literal["domains_scope_missing", "domains_unreadable", "owner_ids_unresolved", "table_tags_unreadable"] | None


class Redaction(BaseModel):
    """api 1.70: why a question is redacted for this caller; never names the asset."""

    model_config = ConfigDict(extra="forbid")

    reason: Literal["cites_unreadable_asset", "read_check_failed"]
    owner_check_incomplete: bool


class OwnerEntry(BaseModel):
    """api 1.70: one scope_owner_entries row (uc 1.35) and its state."""

    model_config = ConfigDict(extra="forbid")

    entry_id: str
    domain_id: str
    tag_key: str
    principal_kind: Literal["user", "group", "service_principal"]
    principal: str
    added_by: str
    added_at: datetime
    expires_at: datetime | None
    ended_by: str | None
    ended_at: datetime | None
    state: Literal["live", "expired", "ended", "stale", "cant_check"]


class OwnerEntryList(BaseModel):
    """api 1.70: GET /owners."""

    model_config = ConfigDict(extra="forbid")

    entries: list[OwnerEntry]  # api 1.156: retired, listed once; none grants
    domains_readable: bool
    domains: list["OwnerDomain"] | None = None  # api 1.156: the caller's Domains list
    domains_unreadable: Literal["no_user_token", "refused"] | None = None


class DomainOwnerName(BaseModel):
    """api 1.156: an owner ID and its name, or null (an owner the app can't name)."""

    model_config = ConfigDict(extra="forbid")

    id: str
    name: str | None


class OwnerDomain(BaseModel):
    """api 1.156: one domain of the caller's Domains list, with its own owner fields."""

    model_config = ConfigDict(extra="forbid")

    domain_id: str
    tag_key: str
    name: str | None
    business_owners: list[DomainOwnerName]
    technical_owners: list[DomainOwnerName]
    catalog_explorer_url: str | None


class GenieOneEvalAvailability(BaseModel):
    """api 1.62: GET /api/genie-one-eval/availability, the tab's read: settings only, never a probe."""

    model_config = ConfigDict(extra="forbid")

    enabled: bool
    configured: bool


class ManagerRequest(BaseModel):
    """api 1.158: the ready request for the group's manager. Text only; nothing is sent."""

    model_config = ConfigDict(extra="forbid")

    to: str
    subject: str
    what: str
    why: str
    permissions_url: str
    app_name: str
    person_name: str
    one_command: str


class GroupCheck(BaseModel):
    """api 1.158: GET /api/genie-one-eval/groups/check, the picker's named-group check."""

    model_config = ConfigDict(extra="forbid")

    name: str
    group_id: str | None = None
    status: Literal["ready", "waiting_for_manager", "cannot_act", "unknown_until_run", "not_found", "not_eligible"]
    member: bool | None
    you_can_act: Literal["ok", "missing", "unknown"]
    app_can_act: Literal["ok", "missing", "unknown"]
    manager_request: ManagerRequest | None = None


class MyGroup(BaseModel):
    """api 1.231: one account group the caller belongs to, by its directory display name."""

    model_config = ConfigDict(extra="forbid")

    name: str
    group_id: str


class MyGroups(BaseModel):
    """api 1.231: GET /api/genie-one-eval/groups/mine, the picker's list: the caller's own account groups a run could
    ask as (never admins, users, account users or a workspace-local group), by name, and the admin's default asking
    group's name (null when none is set). Each is still checked when it's chosen (GET /groups/check)."""

    model_config = ConfigDict(extra="forbid")

    groups: list[MyGroup] = Field(max_length=200)
    default: str | None = None


class ActAsRow(BaseModel):
    """api 1.158: one group's Setup row pair, each Fix the manager request."""

    model_config = ConfigDict(extra="forbid")

    group_name: str
    group_id: str | None = None
    app_can_act: Literal["ok", "missing", "unknown"]
    you_can_act: Literal["ok", "missing", "unknown"]
    fix: Literal["manager_request"]
    manager_request: ManagerRequest | None = None


class AskingRunHistory(BaseModel):
    """api 1.166: an asking run's own clearing (uc 1.65 asking_runs[].history), counts only."""

    model_config = ConfigDict(extra="forbid")

    status: Literal["cleared", "not_cleared"]
    reason: Literal["preview_off", "forbidden", "run_in_progress", "delete_failed", "error"] | None
    deleted: int | None = Field(ge=0)
    failed: int | None = Field(ge=0)


class AskingRun(BaseModel):
    """api 1.158: one asking run, as runs.config_json.asking_runs holds it."""

    model_config = ConfigDict(extra="forbid")

    group_name: str
    group_id: str | None = None
    asking_run_id: str | None
    run_page_url: str | None = None
    status: str | None = None
    error: str | None = None
    submitted_at: datetime | None = None
    # api 1.166: the asking run's clearing; null when it never reached the clearing.
    history: AskingRunHistory | None = None


class AskingGroupRef(BaseModel):
    """1.162: the asking group a scope or a run names, by display name and ID."""

    model_config = ConfigDict(extra="forbid")

    name: str
    group_id: str | None = None


class AskingGroupChoice(BaseModel):
    """1.162 (ID-4 item 2): the asking group a run would ask as if it started now; GET /asking-group."""

    model_config = ConfigDict(extra="forbid")

    name: str
    group_id: str | None
    source: Literal["chosen", "default"]  # The chooser's own names, as the contract declares


class GenieOneEvalConfig(BaseModel):
    """GET /api/genie-one-eval/config. ``schema`` is aliased: it shadows a BaseModel attribute."""

    model_config = ConfigDict(populate_by_name=True)

    enabled: bool
    advisor_enabled: bool = False
    configured: bool
    catalog: str | None
    schema_: str | None = Field(alias="schema")
    job_id: int | None
    can_start: bool
    group_configured: bool
    grants: list[GrantStatus]
    # api 1.24: the x-grant-ids rows this install doesn't list, and why; never probed.
    not_used: list[NotUsedCheck] = []
    # api 1.10: require_eval_access's admin check, so the view lets only an admin opt out.
    caller_is_admin: bool = False
    # api 1.54: when the grant probes behind this checklist started (UTC); the cache's probe, never the request.
    checked_at: datetime | None = None
    # api 1.70: each owner source's state for this install.
    owner_sources: list[OwnerSource] = Field(default=[], exclude_if=lambda value: not value)
    # api 1.163: the ship guard, G1E_RUN_GRANTS_AS_ME; off unless the app setting is on.
    run_grants_as_me: bool = False
    # api 1.158: one Setup row pair per group in use; [] when none.
    act_as: list[ActAsRow] = Field(default=[], exclude_if=lambda value: not value)


class QuestionSetInfo(BaseModel):
    """A question-set YAML file in the volume; an invalid file carries its first error."""

    ref: str
    name: str
    scope: str | None
    kind: Literal["target", "must_never_break"] | None
    question_count: int | None
    version: str | None
    error: str | None
    source: Literal["volume", "dataset"] = "volume"  # A dataset-backed set says "dataset"


#: api 1.92: the fields each new kind needs. Its check as the caller is the turn's (Chat's notes.py), not here.
NOTE_KINDS_NEEDING = {
    "verdict_recorded": ("observation_ref", "verdict"),
    "sources_corrected": ("draft_id", "question_id", "revision"),
    "run_finished": ("run_id", "status"),
    "draft_opened": ("draft_id",),  # api 1.100: a draft the panel opened, adopted by the session
    "draft_edited": ("draft_id", "revision"),  # api 1.126: the person's confirm-card edit
    # api 1.130: the live card's state, so the agent never runs its own script beside it.
    "live_asked": ("question_id", "observation_ref"),
    "live_answered": ("question_id", "observation_ref", "status"),
}
# The statuses each kind takes: a run's final status, or a live answer's.
NOTE_STATUSES = {"run_finished": ("succeeded", "partial", "failed", "cancelled"),
                 "live_answered": ("completed", "incomplete")}


class ChatNote(BaseModel):
    """api 1.86: what a panel button did. A note never acts; its button already called its REST route.
    api 1.92: verdict_recorded, sources_corrected and run_finished (Chat's request s)."""

    model_config = ConfigDict(extra="forbid")
    kind: Literal["draft_saved", "run_started", "fact_confirmed", "fix_marked_applied", "retest_started",
                  "verdict_recorded", "sources_corrected", "run_finished", "draft_opened", "draft_edited",
                  "live_asked", "live_answered"]
    # Optional and absent when the kind doesn't name it (the contract's non-null fields).
    draft_id: str = Field(None, pattern=r"^[0-9a-f]{32}$")
    revision: int = Field(None, ge=1)
    question_set_ref: str = Field(None)
    question_id: str = Field(None, pattern=r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")
    run_id: str = Field(None)
    recommendation_id: str = Field(None, pattern=r"^[0-9a-f]{64}$")
    # api 1.92: verdict_recorded's answer (a live ask's or a run's answer: {run_id}:{question_id}:{repeat}) and verdict.
    observation_ref: str = Field(None, pattern=(
        r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}"
        r":[A-Za-z0-9][A-Za-z0-9_.-]{0,127}:[1-9][0-9]{0,4}$"))
    verdict: Literal["right", "wrong"] = None
    # api 1.92: run_finished's status, a final run status (the panel sends it once the run reaches one).
    # api 1.130: live_answered's answer status (completed or incomplete) too; each kind takes only its own.
    status: Literal["succeeded", "partial", "failed", "cancelled", "completed", "incomplete"] = None

    @model_validator(mode="after")
    def _kind_fields(self):
        missing = [name for name in NOTE_KINDS_NEEDING.get(self.kind, ()) if getattr(self, name) is None]
        if missing:
            raise ValueError(f"a {self.kind} note needs {', '.join(missing)}")
        allowed = NOTE_STATUSES.get(self.kind)
        if self.status is not None and allowed is not None and self.status not in allowed:
            raise ValueError(f"a {self.kind} note's status is one of {', '.join(allowed)}")
        return self


class ChatDraftChanged(BaseModel):
    """api 1.86: the turn's draft tool wrote a revision; the panel re-reads the draft."""

    model_config = ConfigDict(extra="forbid")
    draft_id: str = Field(pattern=r"^[0-9a-f]{32}$")
    revision: int = Field(ge=1)


class ChatConfirm(BaseModel):
    """api 1.86: the agent asks the user to press Save (question_set_ref null) or Run; it never saves or runs."""

    model_config = ConfigDict(extra="forbid")
    action: Literal["save", "run"]
    draft_id: str = Field(pattern=r"^[0-9a-f]{32}$")
    revision: int = Field(ge=1)
    question_set_ref: str | None


class ChatRunLinked(BaseModel):
    """api 1.86: the turn linked a run to the session; the panel follows it."""

    model_config = ConfigDict(extra="forbid")
    run_id: str


class ChatTurnRequest(BaseModel):
    """api 1.86: one chat turn. ``message`` is empty for a continuation round; ``notes``
    (Chat's H2) are the panel's button records since the last turn."""

    model_config = ConfigDict(extra="forbid")
    message: str = Field("", max_length=10000)
    session_id: str | None = Field(None, pattern=r"^[0-9a-f]{32}$")
    notes: list[ChatNote] = Field(default=[], max_length=20)
    model: str | None = Field(None, max_length=256)  # api 1.94: first round only; the catalog validates it


class ChatHistoryStep(BaseModel):
    """api 1.105: one tool step a Chat card is drawn from, as the stream's tool_result carried
    it; the face replays it on a reload."""

    model_config = ConfigDict(extra="forbid")
    tool: Literal["offer_try", "run_results", "offer_action", "ask_to_save", "ask_to_run"]
    result: Any


class ChatHistoryMessage(BaseModel):
    model_config = ConfigDict(extra="forbid")
    role: Literal["user", "assistant"]
    content: str
    # api 1.105: an assistant message's card steps, in the order they ran; None when it has none
    steps: list[ChatHistoryStep] | None = None


class ChatSessionSaved(BaseModel):
    """api 1.88: the draft's version the panel last saved in this session."""

    model_config = ConfigDict(extra="forbid")
    revision: int = Field(ge=1)
    question_set_ref: str


class ChatSession(BaseModel):
    """api 1.86: the caller's Chat session, its visible conversation, its draft and its runs."""

    session_id: str = Field(pattern=r"^[0-9a-f]{32}$")
    history: list[ChatHistoryMessage]
    draft_id: str | None = Field(pattern=r"^[0-9a-f]{32}$")  # required, nullable (the contract's required list)
    run_ids: list[str]
    # api 1.88: left out while unset, as a pre-1.88 body is; the reader fills it, not this model.
    saved: ChatSessionSaved | None = Field(default=None, exclude_if=lambda value: value is None)


# api 1.226: Eval Advisor review chat models (viewer OBO only)
_ReviewQuestionId = Annotated[str, Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")]
_ReviewFixId = Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]


class ReviewChatTurnRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    run_id: str = Field(pattern=r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")
    turn_id: str = Field(min_length=1, max_length=64, pattern=r"^[A-Za-z0-9_-]+$")
    message: str = Field(min_length=1, max_length=4000)
    session_id: str | None = Field(None, pattern=r"^[0-9a-f]{32}$")
    publication_id: str | None = Field(None, min_length=1, max_length=128)
    benchmark_id: str | None = Field(None, min_length=1, max_length=128)
    benchmark_version: int | None = Field(None, strict=True, ge=1)
    focus_question_id: _ReviewQuestionId | None = None
    focus_repeat_num: int | None = Field(None, strict=True, ge=1)
    focus_turn_num: int | None = Field(None, strict=True, ge=1)
    focus_recommendation_id: _ReviewFixId | None = None
    focus_retest_run_id: str | None = Field(None, pattern=r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")
    asker: str = Field("base", min_length=1, max_length=128)


class ReviewChatDestination(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    kind: Literal["answer", "sources", "ground_truth", "suggestion"]
    label: str = Field(min_length=1, max_length=160)
    question_id: str | None = None
    recommendation_id: str | None = None
    repeat_num: int | None = Field(None, ge=1)
    turn_num: int | None = Field(None, ge=1)


class ReviewChatEvidenceRef(BaseModel):
    model_config = ConfigDict(extra="forbid")
    handle: str = Field(min_length=1, max_length=128)
    label: str = Field(min_length=1, max_length=200)


class ReviewChatGuideRef(BaseModel):
    model_config = ConfigDict(extra="forbid")
    section_id: str = Field(min_length=1, max_length=128)
    citation_label: str = Field(min_length=1, max_length=200)
    bundle_revision: str = Field(min_length=1, max_length=64)


_BlockText = Annotated[str, Field(min_length=1, pattern=r"\S")]
_BlockHandle = Annotated[_BlockText, Field(max_length=128)]


class ReviewChatLine(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    text: _BlockText
    handles: list[_BlockHandle] = Field(min_length=1, json_schema_extra={"uniqueItems": True})

    @field_validator("handles")
    @classmethod
    def unique_handles(cls, handles: list[str]) -> list[str]:
        if len(set(handles)) != len(handles):
            raise ValueError("Duplicate evidence handle on a line")
        return handles


class ReviewChatBoundDestination(ReviewChatDestination):
    question_id: _ReviewQuestionId | None = None
    recommendation_id: _ReviewFixId | None = None

    @model_validator(mode="after")
    def check_coordinates(self):
        if self.kind == "suggestion":
            if not self.recommendation_id or self.question_id or self.repeat_num or self.turn_num:
                raise ValueError("A suggestion requires only a recommendation")
        elif not self.question_id or self.recommendation_id:
            raise ValueError("A question destination requires a question")
        return self


class ReviewChatBinding(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    handle: _BlockHandle
    destination: ReviewChatDestination

    @field_validator("destination")
    @classmethod
    def check_bound_destination(cls, value: ReviewChatDestination) -> ReviewChatDestination:
        # The wire type is the original destination. Its stricter coordinate
        # requirements apply only here, not to unbound historical ui_elements.
        ReviewChatBoundDestination.model_validate(value.model_dump(exclude_unset=True))
        return value


class ReviewChatNext(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    text: _BlockText
    binding: ReviewChatBinding = Field(default=None, exclude_if=lambda value: value is None)


class ReviewChatBlocks(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    lead: _BlockText
    this_run: list[ReviewChatLine]
    next: ReviewChatNext
    clarifying_question: _BlockText = Field(default=None, exclude_if=lambda value: value is None)
    suggested_wording: _BlockText = Field(default=None, exclude_if=lambda value: value is None)


class ReviewChatMessage(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    role: Literal["user", "assistant"]
    turn_id: str = Field(min_length=1, max_length=64)
    content: str
    verified: bool
    evidence_citations: list[ReviewChatEvidenceRef]
    guide_citations: list[ReviewChatGuideRef]
    ui_elements: list[ReviewChatDestination]
    blocks: ReviewChatBlocks = Field(default=None, exclude_if=lambda value: value is None)
    note: str = Field(default=None, min_length=1, max_length=280, exclude_if=lambda value: value is None)

    @model_validator(mode="after")
    def check_projection(self):
        if self.note is not None and (self.role != "assistant" or not self.verified or not self.note.strip()):
            raise ValueError("Only a verified assistant reply carries a note")
        if self.blocks is None:
            return self
        handles = {ref.handle for ref in self.evidence_citations}
        if (self.role != "assistant" or not self.verified or not self.content.strip() or not handles
                or len(handles) != len(self.evidence_citations)
                or len({g.section_id for g in self.guide_citations}) != len(self.guide_citations)
                or any(not ref.handle.strip() or not ref.label.strip() for ref in self.evidence_citations)
                or any(not link.label.strip() for link in self.ui_elements)
                or any(not handles.issuperset(line.handles) for line in self.blocks.this_run)):
            raise ValueError("Unverified or unreferenced review projection")
        if binding := self.blocks.next.binding:
            target = binding.destination.model_dump(exclude_unset=True)
            if binding.handle not in handles or sum(
                link.model_dump(exclude_unset=True) == target for link in self.ui_elements
            ) != 1:
                raise ValueError("Binding requires a cited handle and one exact destination")
        return self


class ReviewChatSession(BaseModel):
    model_config = ConfigDict(extra="forbid")
    session_id: str = Field(pattern=r"^[0-9a-f]{32}$")
    run_id: str = Field(pattern=r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$")
    publication_id: str | None
    asker: str
    active_turn_id: str | None
    messages: list[ReviewChatMessage]


class ReviewChatTurnCancelResponse(BaseModel):
    model_config = ConfigDict(extra="forbid")
    session_id: str = Field(pattern=r"^[0-9a-f]{32}$")
    turn_id: str = Field(min_length=1, max_length=64)
    status: Literal["cancelled", "cancel_unconfirmed", "already_finished"]
    confirmed: bool
    message: str


# api 1.86: the draft question set. Its questions are question_set 1.11's, saved as YAML by save.
class DraftSource(BaseModel):
    model_config = ConfigDict(extra="forbid")
    # 1.12: dashboard added; snippet is refused on save (a 1.12 file's kind must name a source, CD2a).
    kind: Literal["page", "table_or_metric_view", "agent", "snippet", "dashboard", "mcp_server", "skill"]  # 1.160: mcp_server, skill
    ref: str = Field(min_length=1)
    # 1.108: the asset's display name, kept as written; left out while unset, so a body without it is as before.
    name: str = Field(default=None, min_length=1, exclude_if=lambda value: value is None)  # optional, never null


class SeenTool(BaseModel):
    """api 1.115: one (service, tool) pair Genie One called in the caller's own runs."""

    model_config = ConfigDict(extra="forbid")
    service: str
    tool: str
    calls: int = Field(ge=1)
    runs: int = Field(ge=1)


class ToolsSeen(BaseModel):
    """api 1.115: listToolsSeen's reply."""

    model_config = ConfigDict(extra="forbid")
    tools: list[SeenTool]
    runs_read: int = Field(ge=0)


class DraftTool(BaseModel):
    """api 1.20: an expected tool (question_set expected_tools): a tool or skill by its tool name, or an MCP
    server by its service name, as Genie One's trace records them."""

    model_config = ConfigDict(extra="forbid")
    name: str = Field(pattern=r"^[A-Za-z0-9_][A-Za-z0-9_.-]{0,254}$")
    kind: Literal["mcp", "skill", "tool"]
    display_name: str = Field(default=None, min_length=1, exclude_if=lambda value: value is None)  # display only


class DraftPersonaExpectation(BaseModel):
    """api 1.22: one persona's expectation of a draft question (question_set's
    personas.<persona_id>). The ground-truth fields override the question's for that persona's checks; absent, its own.
    The draft's check validates its facts and sources, so a refusal names the persona's field."""

    model_config = ConfigDict(extra="forbid")
    expect: Literal["answer", "partial", "refusal"]
    expected_answer: str | None = Field(default=None, exclude_if=lambda value: value is None)
    expected_facts: list[str] | None = Field(default=None, exclude_if=lambda value: value is None)
    expected_sources: list[DraftSource] | None = Field(default=None, exclude_if=lambda value: value is None)


# The product's input bounds. QUESTION_MAX_CHARS is the one
# question bound, the live ask's request bound and the draft's, so a question asked live can always be saved. The drafts
# core enforces the draft's (genie_one_eval_drafts._check_bounds), naming the field and the limit.
QUESTION_MAX_CHARS = 2000
EXPECTED_ANSWER_MAX_CHARS = 16000
FACT_MAX_CHARS = 1000
FACTS_MAX = 50
DRAFT_QUESTIONS_MAX = 1000
# A draft's and a benchmark's name, the one bound their requests hold. frontend/src/lib/genie-one-eval-bounds.ts
# mirrors every bound here (backend/tests/test_lane_b19_bounds_mirror.py).
BENCHMARK_NAME_MAX_CHARS = 120
CONVERSATION_TURNS_MAX = 20  # api 1.126: add_conversation's turns, at most
GOAL_MAX_CHARS = 2000  # api 1.126: a conversation's goal, the question bound's length


class DraftTurn(BaseModel):
    """api 1.126: one turn of a draft conversation, its own ground truth, set from its
    answer as accept_answer sets a question's (question_set draft.conversation)."""

    model_config = ConfigDict(extra="forbid")
    turn: int = Field(ge=1)
    question: str = Field(min_length=1)
    expected_answer: str | None
    expected_facts: list[str]
    expected_sources: list[DraftSource]
    expected_tools: list[DraftTool] = []
    needs_facts: bool = False
    graded_by: str | None = None
    verdict_trace_id: str | None = None
    verdict_assessment_id: str | None = None


class RetargetDraftRequest(BaseModel):
    """api 1.126: where a draft saves, changed before its first save."""

    model_config = ConfigDict(extra="forbid")
    revision: int = Field(ge=1)
    benchmark_id: str | None = Field(pattern=r"^[a-z0-9][a-z0-9_]{0,63}$")


GENERATED_ID_PATTERN = r"^g-[0-9a-f]{16}$"
GeneratedItemId = Annotated[str, Field(pattern=GENERATED_ID_PATTERN)]


class CalculationOption(BaseModel):
    model_config = ConfigDict(extra="forbid")
    item_id: GeneratedItemId
    label: str = Field(min_length=1)


class DraftQuestion(BaseModel):
    model_config = ConfigDict(extra="forbid")
    calculation_options: list[CalculationOption] = Field(default_factory=list, exclude_if=lambda value: not value)
    id: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")
    question: str = Field(min_length=1)
    expected_answer: str | None
    expected_facts: list[str]
    expected_sources: list[DraftSource]
    expected_tools: list[DraftTool] = []  # api 1.112; empty: none expected
    # A question stored before these read as typed in Chat, ungraded.
    origin: Literal["chat", "csv", "generated"] = "chat"  # 1.39: generated, a generated benchmark's item
    needs_facts: bool = False
    graded_by: str | None = None
    verdict_trace_id: str | None = None
    verdict_assessment_id: str | None = None
    personas: dict[str, DraftPersonaExpectation] = {}  # api 1.114; empty: none
    turns: list[DraftTurn] = []  # api 1.126: a conversation's turns; empty for a single question
    goal: str | None = None  # api 1.126: a conversation's goal


class DroppedCitation(BaseModel):
    """A citation accept_answer didn't keep as an expected source. api 1.157: or a
    source a draft held with no lasting identity (a knowledge snippet), left out and named."""

    model_config = ConfigDict(extra="forbid")
    question_id: str
    kind: str
    ref: str


class Draft(BaseModel):
    """A draft the caller owns: only its owner reads or edits it (anyone else is 404). It saves into its
    authored benchmark (``benchmark_id``), writing ``base_version`` + 1; with no target its first save starts one."""

    draft_id: str = Field(pattern=r"^[0-9a-f]{32}$")
    name: str = Field(min_length=1, max_length=BENCHMARK_NAME_MAX_CHARS)
    owner: str
    revision: int = Field(ge=1)
    questions: list[DraftQuestion]
    created_at: datetime
    updated_at: datetime
    benchmark_id: str | None = None
    base_version: int | None = Field(None, ge=0)
    # api 1.227: this exact revision already has a save receipt (as DraftSummary's); a Save replies base_version.
    revision_saved: bool = False
    # api 1.157: the held sources with no lasting identity (a snippet), left out and named.
    dropped_citations: list[DroppedCitation] = Field(default_factory=list)


class DraftEditResult(Draft):
    """The edit route's reply: the draft at its next revision, and the citations accept_answer dropped."""

    dropped_citations: list[DroppedCitation] = Field(default_factory=list)
    # api 1.228: per question an accept_answer kept, facts proposed from that answer (contracts/fact_proposals.py).
    proposed_facts: dict[str, list[str]] = Field(default_factory=dict)


class CsvRowReport(BaseModel):
    """One data row of a CSV import, numbered from 1 (the first row after the header)."""

    model_config = ConfigDict(extra="forbid")
    row: int = Field(ge=1)
    status: Literal["added", "refused"]
    question_id: str | None
    reason: str | None


class DraftCsvResult(Draft):
    """The CSV route's reply: the draft and one report entry per data row."""

    rows: list[CsvRowReport]


BENCHMARK_KEY = r"^[a-z0-9][a-z0-9_]{0,63}$"


class OriginCounts(BaseModel):
    """1.103: a version's questions by how they came in."""

    model_config = ConfigDict(extra="forbid")
    chat: int = Field(ge=0)
    csv: int = Field(ge=0)
    generated: int = Field(ge=0)
    corrected: int = Field(0, ge=0)  # 1.106: of the generated, those a person corrected; not in the total


class Benchmark(BaseModel):
    """A benchmark, authored (a benchmarks row) or generated (a scope, keyed by its scope key)."""

    model_config = ConfigDict(extra="forbid")
    benchmark_id: str = Field(pattern=BENCHMARK_KEY)
    name: str
    owner: str
    source: Literal["generated", "authored", "imported"]  # api 1.152: imported, a volume .yaml
    # api 1.152: where its questions came from, the ref its latest version runs as, and an
    # imported set's kind. Filled by list_benchmarks, the one reader.
    origin: Literal["generated", "chat", "upload", "imported"] | None = None
    question_set_ref: str | None = None
    kind: Literal["target", "must_never_break"] | None = None
    scope_id: str | None
    latest_version: int | None = Field(ge=1)
    # api 1.147: the latest version's newest run, not a retest.
    latest_run: "ScopeSummaryRun | None" = None
    # api 1.148: with no latest_run, an earlier version's newest run, not a retest.
    earlier_run: "BenchmarkEarlierRun | None" = None
    # api 1.152: the series its Overview plots, oldest first, at most 12 (Home's trend).
    trend: "list[BenchmarkTrendPoint]" = Field(default=[], max_length=12)  # pydantic copies a mutable default
    created_at: datetime
    saved_at: datetime | None = None  # 1.103: when the latest version was written
    origin_counts: OriginCounts | None = None  # 1.103: the latest version's questions by origin


class BenchmarkTrendPoint(BaseModel):
    """api 1.152: one run on a benchmark's trend, the figure its Overview shows."""

    model_config = ConfigDict(extra="forbid")
    run_id: str
    started_at: datetime
    value: float = Field(ge=0, le=1)


class BenchmarkEarlierRun(BaseModel):
    """api 1.148: an earlier version's newest run, for a benchmark whose latest hasn't run."""

    model_config = ConfigDict(extra="forbid")
    version: int = Field(ge=1)
    run_id: str
    started_at: datetime


class CreateBenchmarkRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: str = Field(min_length=1, max_length=BENCHMARK_NAME_MAX_CHARS)
    benchmark_id: str | None = Field(None, pattern=BENCHMARK_KEY)  # the name as a key when absent


class BenchmarkVersionEntry(BaseModel):
    model_config = ConfigDict(extra="forbid")
    benchmark_id: str
    version: int = Field(ge=1)
    dataset_ref: str
    item_count: int | None = Field(ge=0)
    created_at: datetime | None


class BenchmarkRecordItem(BaseModel):
    """One record of an authored benchmark version, expected_answer its expected_response."""

    model_config = ConfigDict(extra="forbid")
    question_id: str
    question: str
    expected_answer: str | None
    expected_facts: list[str]
    expected_sources: list[DraftSource]
    expected_tools: list[DraftTool] = []  # api 1.112: the record's expected_tool_calls
    origin: Literal["generated", "chat", "csv"]
    graded_by: str | None
    verdict_trace_id: str | None
    verdict_assessment_id: str | None
    graded_by_you: bool = False  # 1.103: graded_by is the caller's own Databricks user id
    saved_grade: "SavedGrade | None" = None  # api 1.121: the record's saved grade, Wrong included
    correction: "ItemCorrection | None" = None  # 1.106: a generated item's correction at this version
    # api 1.128: a conversation record's turns, each with its ground truth, and goal.
    turns: "list[BenchmarkRecordTurn] | None" = None
    goal: str | None = None


class BenchmarkRecordTurn(BaseModel):
    """api 1.128: one turn of an authored conversation record."""

    model_config = ConfigDict(extra="forbid")
    turn: int = Field(ge=1)
    question: str
    expected_answer: str | None
    expected_facts: list[str]
    expected_sources: list[DraftSource]


class DraftSummary(BaseModel):
    """api 1.89: one of the caller's drafts, without its questions."""

    model_config = ConfigDict(extra="forbid")
    draft_id: str = Field(pattern=r"^[0-9a-f]{32}$")
    name: str
    revision: int = Field(ge=1)
    revision_saved: bool = False
    question_count: int = Field(ge=0)
    updated_at: datetime
    # api 1.104: Draft's own target, so a caller finds its draft of a benchmark in the list.
    benchmark_id: str | None = None
    base_version: int | None = None


class DraftEdit(BaseModel):
    """One edit: add needs ``question``; edit changes the fields it names; remove drops the question."""

    model_config = ConfigDict(extra="forbid")
    op: Literal["add", "edit", "remove", "accept_answer", "add_conversation", "add_turn"]
    question_id: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")
    # Optional and absent = unchanged (the contract's non-null fields): the service reads presence from model_fields_set.
    question: str = Field(None, min_length=1)
    expected_answer: str | None = None  # nullable in the contract
    expected_facts: list[str] = Field(None)
    expected_sources: list[DraftSource] = Field(None)
    expected_tools: list[DraftTool] = Field(None)  # api 1.112: the whole list; empty clears it
    origin: Literal["chat", "csv"] = Field(None)  # Add only; chat when absent
    needs_facts: bool = Field(None)  # A Wrong verdict's waiting state
    observation_ref: str = Field(None, max_length=400)  # Accept_answer only, the answer's verdict ref
    # api 1.114: add or edit: each named persona's entry replaced whole, or null to remove it.
    # The keys' persona_id pattern is the draft check's (genie_one_eval_question_sets._personas), naming the field.
    personas: dict[str, DraftPersonaExpectation | None] = Field(None)
    # api 1.126: add_conversation only: each turn's answer ref in the order asked, and the goal.
    turns: list[Annotated[str, Field(max_length=400)]] = Field(None, min_length=2, max_length=CONVERSATION_TURNS_MAX)
    goal: str = Field(None, min_length=1, max_length=GOAL_MAX_CHARS)
    # api 1.203: add_turn only: the turn's number in the item (2 and up); the item is question_id, the
    # parent, and its turn is the next one (the item holds turns 1 to turn - 1). observation_ref is the turn's answer ref.
    # api 1.204: edit only: the conversation's turn whose expected answer, facts or sources it
    # changes (1 and up); the item's fields are then untouched. add_turn's floor is its own check.
    turn: int = Field(None, ge=1, le=CONVERSATION_TURNS_MAX)


class DraftEditRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    revision: int = Field(ge=1)
    edits: list[DraftEdit] = Field(min_length=1, max_length=50)


class CreateDraftRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    name: str = Field(min_length=1, max_length=BENCHMARK_NAME_MAX_CHARS)
    benchmark_id: str | None = Field(None, pattern=BENCHMARK_KEY)  # Open from its newest version


class SaveDraftRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    # Pydantic's patternProperties leaves unmatched keys open. The contract, like validation,
    # requires *both* sides of every replacement to be generated item IDs.
    calculation_replacements: Annotated[dict[GeneratedItemId, GeneratedItemId], WithJsonSchema({
        "type": "object", "minProperties": 1, "propertyNames": {"pattern": GENERATED_ID_PATTERN},
        "additionalProperties": {"type": "string", "pattern": GENERATED_ID_PATTERN},
    })] = Field(default=None, min_length=1, exclude_if=lambda value: value is None)
    revision: int = Field(ge=1)
    # api 1.120: a new benchmark's name at the first save, as typed; absent: the dated default (drafts.benchmark_name).
    name: str = Field(default=None, min_length=1, max_length=BENCHMARK_NAME_MAX_CHARS)


class SavedVersion(BaseModel):
    """The benchmark version a save wrote; question_set_ref is its dataset, the ref POST /runs takes."""

    model_config = ConfigDict(extra="forbid")
    benchmark_id: str
    version: int = Field(ge=1)
    question_set_ref: str
    skipped: int = Field(ge=0)
    # api 1.157: the held sources with no lasting identity, left out of the version.
    dropped_citations: list[DroppedCitation] = Field(default_factory=list)


_UUID =r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"


class LiveAskRequest(BaseModel):
    """api 1.90: one question asked of Genie One as the caller. ``run_id`` is the chat session's interactive run
    when one exists; ``session_id`` the chat session the ask belongs to (the trace's session)."""
    model_config = ConfigDict(extra="forbid")
    question: str = Field(min_length=1, max_length=QUESTION_MAX_CHARS)  # The one question bound
    draft_id: str | None = Field(default=None, pattern=r"^[0-9a-f]{32}$")
    question_id: str | None = Field(default=None, pattern=r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")
    conversation_id: str | None = Field(default=None, max_length=128, pattern=r"^[A-Za-z0-9_-]+$")
    run_id: str | None = Field(default=None, pattern=_UUID)
    session_id: str | None = Field(default=None, pattern=r"^[0-9a-f]{32}$")


class VerdictRequest(BaseModel):
    """api 1.90, 1.92: the caller's Right or Wrong on one answer (a live ask or a run's answer)."""
    model_config = ConfigDict(extra="forbid")
    verdict: Literal["right", "wrong"]
    note: str | None = Field(default=None, max_length=1000)


class VerdictResponse(BaseModel):
    """api 1.90: the verdict as recorded; ``recorded`` is False when it was already the caller's current one."""
    ref: str
    verdict: Literal["right", "wrong"]
    recorded: bool
    trace_id: str
    assessment_id: str | None = None


class CurrentVerdict(BaseModel):
    """api 1.92: the caller's own current verdict on one answer; verdict None when they have recorded none."""
    model_config = ConfigDict(extra="forbid")
    ref: str
    verdict: Literal["right", "wrong"] | None
    assessment_id: str | None
    trace_id: str


class LiveAnswerCitation(BaseModel):
    """api 1.122: one citation of a stored answer; names_a_source as the live stream's citation event says."""
    model_config = ConfigDict(extra="forbid")
    kind: str
    ref: str
    label: str
    url: str
    names_a_source: bool


class LiveAnswerTool(BaseModel):
    """api 1.122: one tool a live answer called, as the gateway join observed it. api 1.191 (observation 1.32): ``service`` is None for a call the trace table established from a turn's own tool span."""
    model_config = ConfigDict(extra="forbid")
    service: str | None
    tool: str


class LiveAnswerView(BaseModel):
    """api 1.122: a live answer read back for its asker, from the stored observation. The
    question is null when the question row can't be found; tool_calls is null unless the gateway join observed them all."""
    model_config = ConfigDict(extra="forbid")
    ref: str
    run_id: str
    question_id: str
    question: str | None
    status: Literal["completed", "incomplete", "failed", "error"]
    answer: str | None
    citations: list[LiveAnswerCitation]
    tool_calls: list[LiveAnswerTool] | None
    error: str | None
    conversation_id: str | None  # api 1.127: the stored observation's Genie One conversation


class RunAnswerVerdict(BaseModel):
    """api 1.98: the caller's own current verdict on one of a run's answers."""
    model_config = ConfigDict(extra="forbid")
    ref: str
    verdict: Literal["right", "wrong"] | None


class RunVerdicts(BaseModel):
    """api 1.98: GET /runs/{run_id}/verdicts, the caller's verdicts on a run's traced answers."""
    model_config = ConfigDict(extra="forbid")
    run_id: str
    verdicts: list[RunAnswerVerdict]


class StartRunRequest(BaseModel):
    question_set_ref: str
    repeats: int = Field(default=2, ge=1)
    # api 1.9: absent means true; false on a job without the parameter is a 409.
    # Strict: only a JSON boolean, never "no" or 0 coerced into an opt-out.
    clear_history: bool = Field(default=True, strict=True)
    # api 1.158: the asking group by display name; absent means the default rule.
    asking_group: str | SkipJsonSchema[None] = Field(default=None, min_length=1, max_length=256,
                                     exclude_if=lambda value: value is None)


class StartRunResponse(BaseModel):
    run_id: str
    job_run_id: int


class AccessBlock(BaseModel):
    """NIGHT-1: one asset the asking group can't read, its missing privileges and the GRANTs that fix it."""

    model_config = ConfigDict(extra="forbid")

    asset: str | None
    missing: list[Literal["USE_CATALOG", "USE_SCHEMA", "SELECT"]]
    grant_sql: list[str]
    # L2 (api 1.198): sql (the default) or a Genie Agent share the app needs (CAN MANAGE; no SQL, agent_id and name).
    kind: Literal["sql", "genie_agent_share"] = "sql"
    agent_id: str | None = None
    agent_name: str | None = None
    permission: Literal["CAN_MANAGE"] | None = None


class RunGrant(BaseModel):
    """L2 (api 1.198): one line of ScopeAccess.run_grants: a SQL GRANT to a group, or a Genie Agent share for the app.
    SH-1 (api 1.201): a share is a manual step the app never runs; the run route refuses its ID (not_runnable)."""

    model_config = ConfigDict(extra="forbid")

    id: Annotated[str, Field(pattern=r"^[a-f0-9]{16}$")]  # the ID POST .../access/grants/run takes (a sql line's only)
    kind: Literal["sql", "genie_agent_share"]
    asset: str
    grantee: str
    sql: str | None = None
    agent_id: str | None = None
    permission: Literal["CAN_MANAGE"] | None = None
    # SH-1 (api 1.201): a share's words. The agent's name as the caller can list it; the app's display name. None unknown.
    agent_name: str | None = None
    grantee_name: str | None = None


class MissingGrantsError(BaseModel):
    detail: str
    missing_grants: list[str]
    # api 1.9: absent on the missing-grants 409, never null; set on the refused opt-out
    #.
    # api 1.142: run_going, a run of the same set queued or running.
    # NIGHT-1: asking_group_cannot_read, the asking group confirmed unable to read a scope asset.
    code: Literal["clear_history_not_declared", "run_going", "act_as_missing", "no_asking_group",
                  "asking_group_cannot_read"] | SkipJsonSchema[None] = Field(
        default=None, exclude_if=lambda value: value is None)
    # api 1.158: with act_as_missing, the groups that can't be acted as, with their rows.
    act_as: list[ActAsRow] = Field(default=[], exclude_if=lambda value: not value)
    # NIGHT-1: with asking_group_cannot_read, each unreadable asset and its GRANTs.
    unreadable: list[AccessBlock] = Field(default=[], exclude_if=lambda value: not value)
    # L2b (api 1.199): with asking_group_cannot_read, the whole run_grants list the refusal names, each line with its run ID.
    run_grants: list[RunGrant] = Field(default=[], exclude_if=lambda value: not value)
    # L2b (api 1.199): with asking_group_cannot_read, the scope whose run_grants are named (the ID the run route takes).
    scope_id: str | None = Field(default=None, exclude_if=lambda value: value is None)


class MeasureValue(BaseModel):
    """A measure's value: passed / evaluable, null when nothing was evaluable."""

    value: float | None = Field(ge=0, le=1)
    evaluable: int
    total: int


class RunMlflow(BaseModel):
    """api 1.12 RunSummary.mlflow, decided from Delta only: no MLflow ID or URL."""

    status: Literal["recorded", "not_recorded", "pending"]
    reason: Literal["no_experiment_folder", "mlflow_unavailable", "stopped_before_mlflow",
                    "unknown"] | None
    step: Literal["experiment", "dataset_import", "dataset_pin", "run"] | None


# ── UX v2's set (api 1.21, uc 1.19) ──────────────────

class RunBaseline(BaseModel):
    """The baseline of a question set: the newest one someone set, else its first succeeded run."""

    run_id: str
    chosen_by: Literal["first_run", "person"]
    set_by: str | None
    set_at: datetime | None


class RunHeadline(BaseModel):
    """Answer accuracy as counts; right and value are null with nothing evaluable, never 0."""

    right: int | None = Field(ge=0)
    evaluable: int = Field(ge=0)
    total: int = Field(ge=0)
    value: float | None = Field(ge=0, le=1)
    reason: Literal["nothing_evaluable"] | None
    not_evaluable: int = Field(ge=0)
    not_evaluable_by_reason: dict[str, int]
    partial: bool
    consistent: int | None = Field(ge=0)
    consistency_evaluable: int = Field(ge=0)
    # api 1.138: a benchmark run's counts are its by-level headline's; absent on a
    # curated run, never null.
    levels: list[Literal["certified", "defined"]] | None = None
    # api 1.140: this headline's wrong answers by ID, sorted; never sent as null.
    wrong_question_ids: list[str] | None = None

    @model_serializer(mode="wrap")
    def _no_levels_on_a_curated_run(self, handler):
        data = handler(self)
        for key in ("levels", "wrong_question_ids"):
            if data.get(key) is None:
                data.pop(key, None)
        return data


class BaselineRun(BaseModel):
    """api 1.27: the baseline run a RunDetail names, as GET /runs/{run_id} gives these for it."""

    run_id: str
    started_at: datetime
    headline: RunHeadline | None


ChangeReason = Literal["no_baseline", "is_baseline", "other_set", "not_ready", "other_identity",
                       "identity_unknown", "nothing_shared"]


class ChangeSummary(BaseModel):
    """One run against another of its set; every count is null when they aren't comparable."""

    with_run_id: str | None
    comparable: bool
    reason: ChangeReason | None
    versions_differ: bool
    shared_questions: int | None = Field(ge=0)
    evaluable_in_both: int | None = Field(ge=0)
    improved: int | None = Field(ge=0)
    regressed: int | None = Field(ge=0)
    unchanged: int | None = Field(ge=0)
    delta_pts: float | None


class RunChanges(BaseModel):
    """GET /runs/{run_id}/changes: the question IDs behind each count, null when not comparable."""

    run_id: str
    baseline: RunBaseline | None
    summary: ChangeSummary
    improved_ids: list[str] | None
    regressed_ids: list[str] | None
    unchanged_ids: list[str] | None
    new_ids: list[str] | None
    retired_ids: list[str] | None


class CancelRunResponse(BaseModel):
    run_id: str
    status: Literal["cancelled"]


RouteStageId = Literal["question", "understood", "found_sources", "routed", "queried", "answered"]


class RouteStage(BaseModel):
    stage: RouteStageId
    status: Literal["ok", "miss", "unknown", "not_applicable"]
    labels: list[str]


class FixApplication(BaseModel):
    applied_by: str
    applied_at: datetime
    before_run_id: str | None


VerificationResult = Literal["verified", "no_effect", "regressed", "not_enough_evidence"]


class VerificationControlDetail(BaseModel):
    """api 1.165: the control's recovery, counts only (uc 1.64 detail_json control)."""

    model_config = ConfigDict(extra="forbid")
    read: int = Field(ge=0)
    recovered: int = Field(ge=0)
    not_recovered: int = Field(ge=0)
    p_value: float | None = Field(ge=0, le=1)


class VerificationFixDetail(BaseModel):
    """api 1.165: the fix's own questions read in both runs (MIN_READ is the floor)."""

    model_config = ConfigDict(extra="forbid")
    read: int = Field(ge=0)


class VerificationHeldOutDetail(BaseModel):
    """api 1.165: the held-out line, reported and never decisive."""

    model_config = ConfigDict(extra="forbid")
    read: int = Field(ge=0)
    now_pass: int = Field(ge=0)


class VerificationCountDetail(BaseModel):
    model_config = ConfigDict(extra="forbid")
    count: int = Field(ge=0)


class DirectEffect(BaseModel):
    """Specific observation, separate from the official answer verdict. Never expose internal links."""

    model_config = ConfigDict(extra="forbid", strict=True)
    schema_version: Literal[1]
    kind: Literal["agent_calculation", "required_citation"]
    recovered: int | None = Field(ge=0)
    still_missing: int | None = Field(ge=0)
    excluded: int = Field(ge=0)
    reason: Literal["unavailable", "incomparable", "incomplete"] | None

    @model_validator(mode="after")
    def comparable_pair(self):
        if self.recovered is None or self.still_missing is None:
            if self.recovered is not None or self.still_missing is not None or not self.reason:
                raise ValueError("Missing pair counts need an exclusion reason")
        elif self.recovered + self.still_missing == 0 or bool(self.excluded) != bool(self.reason):
            raise ValueError("Direct counts must identify comparable misses and explain exclusions")
        return self


class VerificationDetail(BaseModel):
    """api 1.165: the RT-1 verdict's parts, counts only. No question text, SQL or IDs."""

    model_config = ConfigDict(extra="forbid")  # the contract closes the object (additionalProperties: false)

    direct: DirectEffect | SkipJsonSchema[None] = Field(default=None, exclude_if=lambda value: value is None)
    control: VerificationControlDetail
    fix: VerificationFixDetail | None
    # api 1.165: why a fix is Worse, RT-1's order; null when not Worse and for rows before the field.
    worse_reason: Literal["must_never_break", "recovered_less_than_control", "more_regressed_than_improved"] | None = None
    held_out: VerificationHeldOutDetail
    inferred: VerificationCountDetail
    repeatability: VerificationCountDetail


class Verification(BaseModel):
    before_run_id: str
    retest_run_id: str
    improved: int = Field(ge=0)
    regressed: int = Field(ge=0)
    changed: int = Field(ge=0)
    p_value: float | None = Field(ge=0, le=1)
    must_never_break_breaks: list[str]
    # api 1.22: no_set is shown as "no must-never-break set".
    must_never_break: Literal["checked", "no_set", "not_read", "unproven"]
    result: VerificationResult
    verified_at: datetime
    # api 1.165: the RT-1 verdict's parts; null for a row written before uc 1.64.
    detail: VerificationDetail | None = None


class MarkAppliedRequest(BaseModel):
    """api 1.149: the run a fix compares with, chosen by the person; none keeps
    the default (the run it was proposed from)."""

    model_config = ConfigDict(extra="forbid")

    before_run_id: str | None = None


class RetestRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    recommendation_ids: list[Annotated[str, Field(pattern=r"^[0-9a-f]{64}$")]] = Field(min_length=1)


class RetestCount(BaseModel):
    """api: a count of the questions a retest asks beside the fixes'."""

    model_config = ConfigDict(extra="forbid")

    count: int = Field(ge=0)


class RetestDecisive(BaseModel):
    """api: the questions that would count toward a verdict, by the fix and by its control."""

    model_config = ConfigDict(extra="forbid")

    fix: int = Field(ge=0)
    control: int = Field(ge=0)


class RetestPlanView(BaseModel):
    """api 1.144: planRetest's answer, the runs and questions a start would use.
    api: the control and held-out sets, what the retest can claim, and why it can't (verdict_reason)."""

    model_config = ConfigDict(extra="forbid")

    recommendation_ids: list[str]
    question_ids: list[str]
    before_run_id: str
    must_never_break_run_id: str | None
    control: RetestCount
    held_out: RetestCount
    decisive: RetestDecisive
    can_verdict: bool
    # api 1.188: the verdicts the retest can reach, from the engine's verify.verdict.reachable.
    reachable: list[Literal["verified", "no_effect", "regressed"]]
    verdict_reason: Literal["fix_all_inferred", "fix_below_min_read", "control_below_min_read", "no_before_run"] | None


class RunPersona(BaseModel):
    """api 1.85: one persona that asked in the run, with its role group and its last Assume check (never a token)."""

    persona_id: str
    name: str
    role_group: str
    # api 1.209: for a group run, the start's access read: ok when read with every asset told, else unknown
    status: Literal["ok", "missing", "unknown", "shared_role"]
    checked_at: datetime | None = None
    # api 1.209: why the persona's access is unknown for the run (a fixed code), and the assets it couldn't tell
    access_reason: str | None = None
    cant_tell: list["PersonaCantTell"] = []


class QuestionsLeftOut(BaseModel):
    """api 1.143: the pinned version's questions prepare didn't snapshot into the run, by why."""
    awaiting_approval: int = Field(ge=0)
    rejected: int = Field(ge=0)
    retired: int = Field(ge=0)


class RunSummary(BaseModel):
    run_id: str
    status: RunStatus
    phase: RunPhase | None
    question_set_ref: str
    question_set_name: str
    question_set_version: str | None
    triggered_by: str
    # 1.162 (ID-5 item 4): group for new runs; app and eval_sp stay for history.
    eval_identity: Literal["app", "eval_sp", "group", "person"]  # 1.162: person is a Chat run
    repeats: int
    started_at: datetime
    finished_at: datetime | None
    questions_total: int | None
    questions_passed: int | None
    questions_evaluable: int | None
    # M2, optional: absent on rows.
    set_kind: Literal["target", "must_never_break"] | None = None
    answer_accuracy: MeasureValue | None = None
    # api 1.12: whether the run is in MLflow, and why not. Optional,
    # never null: this backend always sets it.
    mlflow: RunMlflow | SkipJsonSchema[None] = Field(
        default=None, exclude_if=lambda value: value is None)
    # api 1.15: the scope and benchmark a benchmark run ran; null for a
    # curated set. Filled by prepare; this backend doesn't read them yet, so they're null.
    scope_id: str | None = None
    scope_version: int | None = None
    benchmark_version: int | None = None
    # api 1.21: optional, so a pre-1.21 row still reads.
    headline: RunHeadline | None = None
    baseline: RunBaseline | None = None
    vs_baseline: ChangeSummary | None = None
    eval_principal: str | None = None
    # api 1.75: the evaluation identity's display name prepare recorded; the screens show it, never the ID.
    eval_principal_name: str | None = None
    # api 1.85: the zone the run pinned ("unset" when none; None before 1.85), and
    # the personas that asked, by persona_id (the base run has none here).
    user_timezone: str | None = None
    personas: list[RunPersona] = []
    fixes_waiting: dict[str, int] | None = None
    retest_of: list[str] | None = None
    # api 1.147: the run before a retest's fixes, the one its Summary compares with.
    retest_before_run_id: str | None = None
    # api 1.148: when that run started, read with the runs it's listed with.
    retest_before_started_at: datetime | None = None
    # api 1.104: the benchmark whose version the run asked, and that version's dataset; both null
    # for a question-set run. Read by the one parse of the dataset's name, on the server.
    benchmark_id: str | None = None
    dataset_ref: str | None = None
    # api 1.125: how many of the version's follow_up questions prepare held out of the run; null
    # when it held none.
    follow_ups_held: int | None = Field(default=None, ge=1)
    # api 1.143: how many of the pinned version's questions prepare left out of the run, by why; null when
    # none. questions_total counts only the questions it kept.
    questions_left_out: QuestionsLeftOut | None = None
    # api 1.185: runs.error as RunDetail.error gives it (results.shown_error), after one rule.
    error: str | None = None


class Citation(BaseModel):
    kind: Literal["agent", "table_or_metric_view", "page", "query_result", "snippet", "unknown", "web",
                  "conversation", "dashboard"]
    ref: str
    label: str
    url: str


class CheckOutcome(BaseModel):
    check_id: str
    outcome: Literal["pass", "fail", "not_evaluable", "uncalibrated"]
    reason: str | None
    # api 1.5: the object the app SP can't read, as the question set's
    # reference_sql names it; set only when reason is reference_no_access.
    object: str | None = None


class RepeatResult(BaseModel):
    repeat: int
    status: Literal["completed", "incomplete", "failed", "error"]
    error_code: str | None
    deep_link: str | None
    citations: list[Citation]


class PersonaVerdict(BaseModel):
    """api 1.87: one other persona's combined verdict on a question."""

    model_config = ConfigDict(extra="forbid")
    persona: str
    outcome: Literal["pass", "fail", "not_evaluable"]
    checks: list[CheckOutcome]
    # api 1.200: derived from the persona group's access at run start, not a question-level entry
    expect: Literal["answer", "partial", "refusal"] | None = None
    # api 1.200: the persona_outcome check's reason (access_leak, missing_access, ...); null when the verdict passes
    reason: str | None = None
    # api 1.200: the expected assets this persona's asking group can't read (the refusal's cause); [] otherwise
    unreadable: list[str] = []
    # api 1.209: why the persona's access is unknown, a fixed code; null when it was read
    access_reason: str | None = None
    # api 1.209: the expected assets whose access couldn't be told, each with its code
    cant_tell: list["PersonaCantTell"] = []
    # api 1.113: the persona's own ground truth when the set gives it any; null when it reads the question's.
    expected: "PersonaExpected | None" = None


class PersonaCantTell(BaseModel):
    """api 1.209: one expected asset whose read access couldn't be told for a persona's group, with its code."""

    model_config = ConfigDict(extra="forbid")
    asset: str
    reason: str


class SavedGrade(BaseModel):
    """1.111: a question's grade as saved in the benchmark version a run pinned."""

    model_config = ConfigDict(extra="forbid")
    verdict: Literal["right", "wrong"]
    graded_by_you: bool


class QuestionResult(BaseModel):
    question_id: str
    question: str
    kind: Literal["target", "must_never_break"]
    outcome: Literal["pass", "fail", "not_evaluable"]
    inconsistent: bool
    repeats_errored: int
    checks: list[CheckOutcome]
    repeats: list[RepeatResult]
    # NIGHT-1 (item 2b): the answer failed because the asking group can't read its source (rules.access_blocked).
    access_blocked: AccessBlock | None = None
    # api 1.70: the run map's rule; left out while unset, as a pre-1.70 body is
    redaction: Redaction | None = Field(default=None, exclude_if=lambda value: value is None)
    # 1.111: the grade saved with the pinned version, and whether the answer verdict differs from it.
    saved_grade: SavedGrade | None = None
    disagrees: bool = False
    # api 1.144: the one answer verdict (rules/answer.py), as every figure counts it.
    answer_outcome: Literal["pass", "fail"] | None = None
    # api 1.87: each other persona's verdict on this question; never in the fields above.
    personas: list[PersonaVerdict] = []
    # api 1.128: a conversation's verdict; null for a single question.
    conversation: "ConversationVerdict | None" = None


class ConversationVerdict(BaseModel):
    """api 1.128: a conversation's verdict, its check conversation's repeat-0 row (diagnosis 1.14)."""

    model_config = ConfigDict(extra="forbid")
    turns: int = Field(ge=1)
    outcome: Literal["pass", "fail", "not_evaluable"]
    reason: str | None
    wrong_turns: list[Annotated[int, Field(ge=1)]]


class ConversationTurnRepeat(BaseModel):
    """api 1.128: one session's answer to one turn (its observations row, turn key)."""

    model_config = ConfigDict(extra="forbid")
    repeat: int = Field(ge=1)
    status: Literal["completed", "incomplete", "failed", "error"]
    final_answer: str | None
    citations: list[Citation]
    # api 1.208: why the answer errored, a single question's repeat's own field (ObservationView.error)
    error: "ObservationError | None" = None


class ConversationTurn(BaseModel):
    """api 1.128: one turn of a run's conversation, as a single question shows."""

    model_config = ConfigDict(extra="forbid")
    turn: int = Field(ge=1)
    question: str
    outcome: Literal["pass", "fail", "not_evaluable"]
    checks: list[CheckOutcome]
    repeats: list[ConversationTurnRepeat]
    ground_truth: "QuestionGroundTruth | None"
    expected_sources: list[DraftSource]
    saved_grade: "SavedGrade | None"
    # api 1.149: the turn's outcome differs from saved_grade's verdict.
    disagrees: bool = False
    # api 1.208: the turn's sources check, QuestionSources' rule on the turn's own expected sources.
    sources: "QuestionSources | None" = None


class MlflowIssue(BaseModel):
    """api 1.182: one recorded MLflow step error, as its step, closed reason word and count."""

    model_config = ConfigDict(extra="forbid")

    step: str
    reason: str | None = None
    count: int | None = Field(default=None, ge=0)


class RunTargetAt(BaseModel):
    """api 1.183: the first refused repeat, {question_id, repeat}."""

    question_id: str
    repeat: int = Field(ge=1)


class RunTarget(BaseModel):
    """api 1.183: the run's Genie One target. ``words`` is the run's sentence once it
    switched to the API, else None; the engine writes the sentence (contracts/target.switched_words)."""

    initial: Literal["mcp"]
    switched_to: Literal["api"] | None
    at: RunTargetAt | None
    reason: Literal["guardrail_refused"] | None
    words: str | None


PublicationSource = Literal["published", "legacy", "unavailable"]


class PublicationInfo(BaseModel):
    """api 1.220: authoritative publication routing status for a run."""

    model_config = ConfigDict(extra="forbid")

    source: PublicationSource
    publication_id: str | None = None
    policy_version: str | None = None
    reason: str | None = None


ReviewDirection = Literal["investigate", "improve_benchmark"]
ReviewCode = Literal[
    "add_expectation",
    "review_expectation",
    "clarify_question",
    "check_answer_difference",
    "check_definition",
    "check_headline_mismatch",
    "compare_sources",
    "verify_claims",
    "check_calculation",
    "judge_disagreement",
    "saved_grade_difference",
    "review_failed_check",
]


class ReviewReason(BaseModel):
    """api 1.220: one structured review finding from the closed 12-code vocabulary."""

    model_config = ConfigDict(extra="forbid")

    direction: ReviewDirection
    code: ReviewCode
    check_id: str | None = None
    asker_ref: str | None = None
    repeat: int | None = Field(default=None, ge=1)
    turn: int | None = Field(default=None, ge=1)
    answer_passed: bool | None = None


class ReviewItem(BaseModel):
    """api 1.220 / 1.222: one visible question needing review."""

    model_config = ConfigDict(extra="forbid")

    question_id: str
    question_label: str | None = Field(default=None, exclude_if=lambda value: value is None)
    primary: ReviewDirection
    reasons: list[ReviewReason]


class RunReview(BaseModel):
    """api 1.220: permission-filtered review queue for one run."""

    model_config = ConfigDict(extra="forbid")

    state: Literal["complete", "partial", "unavailable"]
    clean_confirmed: bool
    question_count: int | None = Field(ge=0)
    incomplete_count: int | None = Field(ge=0)
    items: list[ReviewItem]
    derived_legacy: bool = False
    holdout_present: bool = False


class RunDetail(BaseModel):
    run: RunSummary
    error: str | None
    job_run_url: str | None
    asks_failed: int
    questions: list[QuestionResult]
    # api 1.183: the run's Genie One target; null for a run that never recorded one.
    target: RunTarget | None = None
    # api 1.158: the run's asking runs, in the order submitted; [] for a run asking as no group.
    asking_runs: list[AskingRun] = []
    # api 1.10: whether a later clearing by this run's recorded principal deleted
    # its conversations; deep_links_expired (1.9, deprecated) is true only for "expired".
    deep_links_expired: bool = False
    deep_links: DeepLinksState = "unknown"
    # api 1.15: the same values as run.scope_id, run.scope_version and
    # run.benchmark_version.
    # api 1.27: non-null exactly when run.baseline names another run.
    baseline_run: BaselineRun | None = None
    scope_id: str | None = None
    scope_version: int | None = None
    benchmark_version: int | None = None
    # api 1.182: the run's MLflow step errors, names and counts only (runs.config_json.mlflow_errors).
    mlflow_issues: list[MlflowIssue] = []
    # api 1.220: authoritative publication routing status for this run.
    publication: PublicationInfo | None = Field(default=None, exclude_if=lambda value: value is None)


class PhaseStatus(BaseModel):
    name: RunPhase
    status: Literal["pending", "running", "succeeded", "failed", "skipped", "cancelled"]
    started_at: datetime | None
    finished_at: datetime | None


RECENT_ASKS = 10


class HistoryClearing(BaseModel):
    """api 1.24: runs.config_json.preflight.genie_one_history, its counts only."""

    status: Literal["cleared", "not_cleared", "skipped"]
    reason: Literal["opted_out", "preview_off", "forbidden", "run_in_progress", "delete_failed",
                    "error"] | None  # api 1.25: an enum
    deleted: int | None = Field(ge=0)


class RecentAsk(BaseModel):
    """api 1.24: one recorded ask, without its observation document."""

    question_id: str
    question: str
    repeat: int = Field(ge=1)
    status: Literal["completed", "incomplete", "failed", "error"]
    latency_ms: int | None = Field(ge=0)
    asked_at: datetime  # api 1.25: the observation's asked_at, else created_at
    graded: bool


class RunProgress(BaseModel):
    status: RunStatus
    phase: RunPhase | None
    phases: list[PhaseStatus]
    questions_total: int | None
    asks_total: int | None
    asks_done: int
    asks_failed: int
    graded: int
    job_run_url: str | None
    # api 1.24: what clearing did, the run's error, and the newest recorded asks.
    history: HistoryClearing | None = None
    error: str | None = None
    recent: list[RecentAsk] = Field(default=[], max_length=RECENT_ASKS)


# ----- responses (the routes return 501 when empty) -----
# Value lists come from package/diagnosis.yaml and package/recommendation.yaml; a
# wi_m2_28 contract test keeps them equal.

MeasureId = Literal["answer_accuracy", "source_quality", "consistency", "conversation_quality",
                    "fix_confidence", "context_readiness"]
Layer = Literal["context", "routing", "agent", "access"]
ContextSublayer = Literal["pages", "metric_views", "comments", "domains"]
QuestionOutcome = Literal["pass", "fail", "not_evaluable"]


class Measure(BaseModel):
    """One scorecard tile. ``unit`` is misses for fix_confidence, else questions."""

    id: MeasureId
    label: str
    unit: Literal["questions", "misses"]
    status: Literal["computed", "no_evaluable", "not_run"]
    value: float | None = Field(ge=0, le=1)
    evaluable: int
    total: int
    failed_question_ids: list[str]


class LayerCount(BaseModel):
    layer: Layer
    sublayer: ContextSublayer | None
    count: int
    question_ids: list[str]


class RunCost(BaseModel):
    genie_calls: int
    warehouse_statements: int
    grader_calls: dict[str, int]  # per grader_kind
    actual_status: Literal["pending", "joined", "not_evaluable"]
    actual_reason: str | None
    dbus: float | None  # null unless joined; never 0 for an unknown cost
    list_cost_usd: float | None


class Scorecard(BaseModel):
    """GET /runs/{run_id}/scorecard."""

    run_id: str
    status: RunStatus
    ready: bool
    provisional: bool
    measures: list[Measure]
    misses_total: int
    misses_by_layer: list[LayerCount]
    uncalibrated_questions: int
    cost: RunCost | None
    # api 1.9: failing earlier_conversation answers; changes no measure.
    earlier_conversation_answers: int = Field(default=0, ge=0)
    # api 1.220: authoritative publication routing status for this run.
    publication: PublicationInfo | None = Field(default=None, exclude_if=lambda value: value is None)


class CheckScore(BaseModel):
    """A scores row; repeat 0 is the combined verdict."""

    check_id: str
    repeat: int
    outcome: Literal["pass", "fail", "not_evaluable", "uncalibrated"]
    reason: str | None
    grader_kind: Literal["exact", "decision", "ai", "human"]
    grader_ref: str | None
    probability: float | None
    evidence: dict[str, Any] | None  # Question detail projects displayable evidence, not raw reviewer notes.
    trace_id: str | None


class PathEvent(BaseModel):
    seq: int
    # 1.17: tool_call is Genie One calling an MCP tool on its own; ref <service>:<tool>.
    kind: Literal["step", "citation", "handoff", "sql_table", "answer", "error", "tool_call"]
    ref: str | None
    label: str
    at: datetime | None


class MissingSource(BaseModel):
    ref: str
    label: str
    reason: Literal["uncited", "missing_definition"]
    domain_ref: str | None


class QueryItemView(BaseModel):
    item_id: str
    sql: str
    source: Literal["mcp", "handoff"]


QUERY_RESULT_ROWS = 50
RESULT_SAMPLE_ROWS = 200  # observation.yaml QueryResult.rows_sample: the ask keeps a result's first 200 rows


class QueryResultView(BaseModel):
    """api 1.23: one query item's result as the ask recorded it, never re-run."""

    item_id: str
    columns: list[str]
    row_count: int = Field(ge=0)
    rows: list[list[Any]] = Field(max_length=QUERY_RESULT_ROWS)
    rows_cut: bool


class ReferenceResultView(BaseModel):
    """api 1.24: the reference result grade recorded (uc 1.21), never re-run."""

    columns: list[str] = Field(min_length=1)  # api 1.25
    row_count: int = Field(ge=0)
    rows: list[list[Any]] = Field(max_length=QUERY_RESULT_ROWS)
    rows_cut: bool


class ReferenceView(BaseModel):
    """api 1.24: a question's reference query and its recorded result, or None."""

    sql: str
    result: ReferenceResultView | None


class HandoffView(BaseModel):
    status: Literal["matched", "ambiguous"]
    agent_id: str
    question_as_handed_off: str | None
    sql: str | None
    statement_id: str | None


class ObservationError(BaseModel):
    code: str
    message: str
    retryable: bool


class ObservationView(BaseModel):
    """One repeat of a question as observed; ``path`` is empty for a v1 observation."""

    repeat: int
    status: Literal["completed", "incomplete", "failed", "error"]
    error: ObservationError | None
    asked_at: datetime
    latency_ms: int | None
    final_answer: str | None
    deep_link: str | None
    citations: list[Citation]
    query_items: list[QueryItemView]
    handoff: HandoffView | None
    observed: bool
    path: list[PathEvent]
    missing: list[MissingSource]
    path_reasons: list[str]
    trace_id: str | None
    trace_status: Literal["ok", "failed"] | None
    scores: list[CheckScore]
    # api 1.15: who asked and as which role group, and the turn of
    # a scripted conversation; null on and observations.
    persona: str | None = None
    run_as: str | None = None
    turn: int | None = Field(default=None, ge=1)
    route: list[RouteStage] = []  # api 1.21: the six stages, in order
    query_results: list[QueryResultView] = []  # api 1.23
    inventory: list["InventoryRow"] = []  # api 1.58: this repeat's answer inventory, graded


class SecondaryFinding(BaseModel):
    step: int
    category: str
    check_id: str
    repeat: int


class Diagnosis(BaseModel):
    """package/diagnosis.yaml's persisted fields less schema_version, plus category_label,
    layer and sublayer derived from its categories."""

    run_id: str
    question_id: str
    step: int
    category: str
    category_label: str
    layer: Layer | None
    sublayer: ContextSublayer | None
    owner_role: str
    asset_ref: str | None
    reason: str
    confidence: Literal["exact", "ai"]
    provisional: bool
    inconsistent: bool
    secondary: list[SecondaryFinding]


class VerdictReason(BaseModel):
    """api 1.232: one requirement a Wrong answer missed (the answer's check or its route), in words."""

    model_config = ConfigDict(extra="forbid")  # the contract closes this schema (additionalProperties: false)
    check_id: Literal["route_match", "rows_match", "facts_match", "correctness"]
    reason: str | None
    text: str = Field(max_length=500)


class QuestionDetail(BaseModel):
    """GET /runs/{run_id}/questions/{question_id}."""

    review_step: Literal["review_expectation", "clarify_question", "review_sources", "investigate_answer", "none"] | None = Field(
        default=None, exclude_if=lambda value: value is None)
    run_id: str
    question_id: str
    question: str
    kind: Literal["target", "must_never_break"]
    persona: str | None
    outcome: QuestionOutcome
    inconsistent: bool
    not_evaluable_reason: str | None
    checks: list[CheckOutcome]
    repeats: list[ObservationView]
    access_blocked: AccessBlock | None = None  # NIGHT-1: as QuestionResult.access_blocked
    diagnosis: Diagnosis | None
    # api 1.91: the question's sources check; always set by the 1.91 reader. Placed as the contract orders it.
    sources: "QuestionSources | None" = None
    recommendation_ids: list[str]
    deep_links_expired: bool = False  # api 1.9, deprecated: true only for "expired"
    deep_links: DeepLinksState = "unknown"  # api 1.10: RunDetail.deep_links for this run
    # api 1.21: the route stage of the diagnosis's step 1 to 5; null for step 6 or none.
    miss_stage: Literal["understood", "found_sources", "routed", "queried", "answered"] | None = None
    # api 1.24: the reference query and its recorded result; None when the question has none.
    reference: ReferenceView | None = None
    # api 1.70: the replay's rule; left out while unset, as a pre-1.70 body is
    redaction: Redaction | None = Field(default=None, exclude_if=lambda value: value is None)
    # api 1.96: the expected answer and facts as this run asked it, from its questions row.
    ground_truth: "QuestionGroundTruth | None" = None
    # 1.111: as QuestionResult's.
    saved_grade: SavedGrade | None = None
    disagrees: bool = False
    # api 1.144: as QuestionResult's, from the same rows.
    answer_outcome: Literal["pass", "fail"] | None = None
    # api 1.232: why a Wrong answer is wrong, one line per missed requirement, built from the check rows' own evidence
    # (never a judge's prose: Task 4's gate keeps AI notes off the screen); left out for any other verdict and for a
    # conversation.
    verdict_reasons: list[VerdictReason] | None = Field(default=None, max_length=4, exclude_if=lambda value: value is None)
    # api 1.98: in its benchmark version's held-out slice (the run's stored item); false for a curated one.
    held_out: bool = False
    # api 1.128: a conversation's verdict and its turns; null for a single question.
    conversation: ConversationVerdict | None = None
    turns: list[ConversationTurn] | None = None
    # api 1.220: structured review reasons pinned to this question; omitted when redacted or unavailable.
    review_findings: list[ReviewReason] | None = Field(default=None, exclude_if=lambda value: value is None)
    publication: PublicationInfo | None = Field(default=None, exclude_if=lambda value: value is None)


class QuestionGroundTruth(BaseModel):
    """api 1.96: a run question's ground truth as the run asked it; read-only."""

    expected_answer: str | None
    expected_facts: list[str]


SourceKind = Literal["agent", "table_or_metric_view", "page", "snippet", "dashboard", "web", "mcp_server", "skill"]  # 1.160


class SourceItem(BaseModel):
    """api 1.91: one source, as a cited, expected, missing or extra row."""

    kind: SourceKind
    ref: str
    label: str | None
    # 1.108: the name of the question's expected source with this kind and ref, joined on the server; null when none.
    name: str | None = None


class PersonaExpected(BaseModel):
    """api 1.113: what one persona's answer was graded against, each field the persona's own where the
    question set gives one (question_set 1.20), else the question's."""

    model_config = ConfigDict(extra="forbid")
    expected_answer: str | None
    expected_facts: list[str]
    expected_sources: list[SourceItem]


PersonaVerdict.model_rebuild()  # its expected names PersonaExpected, defined here
RunPersona.model_rebuild()  # api 1.209: its cant_tell names PersonaCantTell, defined after it
QuestionResult.model_rebuild()  # its conversation names ConversationVerdict, defined after it


class QuestionSources(BaseModel):
    """api 1.91: the sources check, one rule for every reader. outcome reads every
    completed repeat (pass only when every expected source is cited in each); the lists show the repeat named by
    ``repeat`` (the first failing one, else the first). answer_status is checked when the question has confirmed
    expected facts, else not_checked, and no answer check counts it."""

    outcome: Literal["pass", "fail", "not_evaluable"]
    answer_status: Literal["checked", "not_checked", "uncalibrated"]  # 1.91 (CD2g): uncalibrated, the judge isn't trusted
    repeat: int | None
    expected: list[SourceItem]
    cited: list[SourceItem]
    missing: list[SourceItem]
    extra: list[SourceItem]
    # api 1.96: each completed repeat's own sources, by the same rule, in repeat order.
    per_repeat: list["RepeatSources"] = []
    # api 1.208: a conversation's block reads its turns; the turn its lists show. None: a single question.
    turn: int | None = Field(default=None, ge=1)


class RepeatSources(BaseModel):
    """api 1.96: one completed repeat's sources by the one sources rule (rules/sources.py)."""

    repeat: int
    outcome: Literal["pass", "fail", "not_evaluable"]
    expected: list[SourceItem]
    cited: list[SourceItem]
    missing: list[SourceItem]
    extra: list[SourceItem]


# api 1.128: ConversationTurn's ground_truth names QuestionGroundTruth; its sources name QuestionSources and its
# repeats' error ObservationError, each defined after it, so both are rebuilt here
ConversationTurnRepeat.model_rebuild()
ConversationTurn.model_rebuild()


class Artifact(BaseModel):
    """The download for a recommendation; media type and extension come from its lever."""

    media_type: Literal["text/markdown", "application/sql", "application/json"]
    filename: str


class SourceQuestion(BaseModel):
    """api 1.168: one source question of a fix, as the run it came from reads it. Words and IDs only."""

    model_config = ConfigDict(extra="forbid")

    question_id: str
    text: str
    run_id: str
    run_started_at: datetime | None


class Recommendation(BaseModel):
    """package/recommendation.yaml's persisted fields less schema_version (the JSON
    columns parsed), plus artifact and open_asset_url."""

    _proposal_hash: str | None = PrivateAttr(default=None)
    recommendation_id: str = Field(pattern=r"^[0-9a-f]{64}$")
    run_id: str
    theme_id: str | None
    category: str
    lever: Literal["comment", "page", "domain", "access", "auto_optimize_seeds", "benchmark_fix", "access_removal",
                   "gso_handoff", "repeatability_note"]  # api 1.164
    action: str
    target_ref: str
    owner_role: str
    owner_ref: str
    proposed_content: str
    evidence: dict[str, Any]
    expected_effect: dict[str, Any]
    # api 1.168: each source question, as the run it came from reads it; none when withheld.
    source_questions: list["SourceQuestion"] = []
    reach: Literal["asset", "domain", "workspace"]
    prerequisites: dict[str, Any]
    confidence: Literal["Likely", "Possible"]  # the only labels shown
    verification_status: Literal["pending"]
    rank_score: float | None
    artifact: Artifact
    open_asset_url: str | None
    # api 1.21: the fix's one state, who applied it, and its newest verdict.
    fix_state: Literal["proposed", "applied", "retesting", "verified", "no_effect", "regressed",
                       "not_enough_evidence"] = "proposed"
    applied: FixApplication | None = None
    verification: Verification | None = None


class LeverGroup(BaseModel):
    lever: str
    recommendations: list[Recommendation]


class OwnerGroup(BaseModel):
    owner_role: str
    owner_ref: str
    levers: list[LeverGroup]


class RunRecommendations(BaseModel):
    """GET /runs/{run_id}/recommendations, grouped by owner, then lever."""

    run_id: str
    status: RunStatus
    ready: bool
    groups: list[OwnerGroup]
    # Only an exact historical pair, authorized separately from this run's own suggestions.
    compared_fixes: list[Recommendation] = Field(default_factory=list, exclude_if=lambda value: not value)
    # api 1.29: cited agent and Page refs to their most-cited label.
    agent_names: dict[str, str] = Field(default_factory=dict)
    # api 1.220: permission-filtered review queue when include_review=true; absent means unavailable, never clean.
    review: RunReview | None = Field(default=None, exclude_if=lambda value: value is None)
    publication: PublicationInfo | None = Field(default=None, exclude_if=lambda value: value is None)


class RunReport(BaseModel):
    """GET /runs/{run_id}/report."""

    run_id: str
    status: RunStatus
    report: str | None
    report_ref: str | None
    # api 1.70: a question is redacted for the caller; left out while false (the contract's default)
    withheld: bool = Field(default=False, exclude_if=lambda value: not value)


class MeasureDelta(BaseModel):
    """``with`` is aliased: it is a Python keyword."""

    model_config = ConfigDict(populate_by_name=True)

    id: str
    label: str
    run: MeasureValue
    with_: MeasureValue = Field(alias="with")
    delta_pts: float | None  # (run - with) x 100; null unless both have evaluable coverage


class QuestionDelta(BaseModel):
    question_id: str
    question: str
    run_outcome: QuestionOutcome | None
    with_outcome: QuestionOutcome | None
    change: Literal["flipped_to_pass", "flipped_to_fail", "unchanged", "coverage_changed"]


class RunComparisonTargets(BaseModel):
    """api 1.183: {run, with}, each run's RunTarget or null. ``with`` is aliased: it is a Python keyword."""

    model_config = ConfigDict(populate_by_name=True)

    run: RunTarget | None
    with_: RunTarget | None = Field(alias="with")


class RunComparison(BaseModel):
    """GET /runs/{run_id}/compare?with=<run_id>: deltas are run minus with."""

    run_id: str
    with_run_id: str
    question_set_ref: str
    question_set_version: str | None
    measures: list[MeasureDelta]
    questions: list[QuestionDelta]
    # api 1.183: the two runs' targets, and the note when they used different targets.
    targets: RunComparisonTargets | None = None
    target_note: str | None = None


# ── and M3-A (api 1.15) ─────────────────────────────
# Each mirrors its api 1.15 schema field for field; the routes are 501 stubs until their
# x-filled-by item lands. A schema closed with additionalProperties false forbids extra
# fields. An inline object property is dict[str, Any], as the mirror test compares it. A
# list default is the contract's own `[]` (pydantic copies it per instance).

# api 1.46: the levels certified, defined and inferred beside the words stored before them, which a
# reader shows through package/benchmark.yaml §1b.
KeyStrength = Literal["governed", "trusted", "corroborated", "routing", "draft", "certified", "defined", "inferred"]
HeadlineStrength = Literal["governed", "trusted", "certified"]
Shape = Literal["aggregation", "lookup", "comparison", "time_filter", "top_n"]
TimeGrain = Literal["day", "week", "month", "quarter", "year"]
RouteAssetKind = Literal["genie_agent", "metric_view", "table", "view", "dashboard"]
ExpectOutcome = Literal["answer", "partial", "refusal"]
PatternDecisionKind = Literal["approve", "reject", "edit"]
NonEmptyStr = Annotated[str, Field(min_length=1)]
NonNegativeInt = Annotated[int, Field(ge=0)]
ScopeIdField = Annotated[str, Field(pattern=SCOPE_ID_PATTERN),
                         AfterValidator(scope_id_without_version_suffix)]


def _two_different(models: list[str]) -> list[str]:
    """GoldenRoute.corroboration.models: uniqueItems."""
    if len(set(models)) != len(models):
        raise ValueError("the two corroborating models must differ")
    return models


def _not_null(value):
    """An optional field the contract never sets to null: absent is allowed, null isn't."""
    if value is None:
        raise ValueError("must not be null; omit the field instead")
    return value


# The contract's inline objects, each modelled exactly and closed; the
# recursive mirror test compares every one with its contract object.

class BenchmarkItemPersona(BaseModel):
    """BenchmarkItem.personas{}: one persona's expectation for the item."""

    model_config = ConfigDict(extra="forbid")

    expect: ExpectOutcome


class BenchmarkKeyColumn(BaseModel):
    """BenchmarkKey.columns[]: a result column."""

    model_config = ConfigDict(extra="forbid")

    name: str
    type_text: str


class EstimatedCost(BaseModel):
    """CostEstimate.estimated_cost."""

    model_config = ConfigDict(extra="forbid")

    amount: float | None = Field(ge=0)
    unit: str | None
    label: Literal["Proposed"]


class ModelCallEstimate(BaseModel):
    """CostEstimate.model_calls: model calls by kind."""

    model_config = ConfigDict(extra="forbid")

    planning: int = Field(ge=0)
    phrasing: int = Field(ge=0)
    corroboration: int = Field(ge=0)
    round_trip: int = Field(ge=0)
    quality: int = Field(ge=0)
    # api 1.47: may be omitted, never null.
    repair: Annotated[Annotated[int, Field(ge=0)] | SkipJsonSchema[None], BeforeValidator(_not_null)] = Field(
        default=None, exclude_if=lambda value: value is None)
    rubric: int = Field(ge=0)


class GoldenRouteAgent(BaseModel):
    """GoldenRoute.agent: the hand-off agent's conversation, and (api 1.39) where its question came from."""

    model_config = ConfigDict(extra="forbid")

    agent_id: str
    conversation_id: str
    message_id: str
    question_source: Literal["agent_sample", "agent_benchmark", "model_written"] | None = None
    question_fallback: str | None = None


class GoldenRouteCorroboration(BaseModel):
    """GoldenRoute.corroboration: the two models that agreed."""

    model_config = ConfigDict(extra="forbid")

    models: Annotated[list[str], AfterValidator(_two_different)] = Field(
        min_length=2, max_length=2, json_schema_extra={"uniqueItems": True})
    agreed: bool


class GoldenRouteCurated(BaseModel):
    """GoldenRoute.curated: where the curated SQL came from."""

    model_config = ConfigDict(extra="forbid")

    source: Literal["agent_benchmark", "dashboard_dataset"]
    ref: str


class RouteFilter(BaseModel):
    """GoldenRoute.filters[]."""

    model_config = ConfigDict(extra="forbid")

    dimension: str
    op: Literal["eq", "in", "between", "gte", "lte"]
    values: list[str] = Field(min_length=1)


class PlanCellFilter(BaseModel):
    """PlanCell.filters[]."""

    model_config = ConfigDict(extra="forbid")

    dimension: str
    op: Literal["eq", "in", "range"]
    values: list[str] = Field(min_length=1)


class PlanCellSeed(BaseModel):
    """PlanCell.seeds[]: a real question that fills the cell first."""

    model_config = ConfigDict(extra="forbid")

    question: str = Field(min_length=1)
    provenance: Literal["history", "agent_benchmark", "feedback"]
    source_ref: str | None


class PlanCellCross(BaseModel):
    """api 1.67: mirrors package/scope.yaml 1.26 plan_cell.cross. ``kind`` is ratio (the default) or
    grouped_by, whose second_measure is None."""

    model_config = ConfigDict(extra="forbid")

    second: str
    second_measure: str | None = None
    shared: str
    kind: Literal["ratio", "grouped_by"] = "ratio"


class PlanCellWeight(BaseModel):
    """PlanCell.weight: the row's use and centrality."""

    model_config = ConfigDict(extra="forbid")

    use: float = Field(ge=0)
    centrality: float = Field(ge=0)
    centrality_source: Literal["pagerank", "degree"]


class QualificationRepair(BaseModel):
    """Qualification.repair: the one bounded repair pass."""

    model_config = ConfigDict(extra="forbid")

    attempted: bool
    failed_before: list[str]
    outcome: Literal["repaired", "still_failing"] | None


class ReadinessForecast(BaseModel):
    """Readiness.forecast_governed_or_trusted_share."""

    model_config = ConfigDict(extra="forbid")

    value: float | None = Field(ge=0, le=1)
    label: Literal["Proposed"]


class ResolutionError(BaseModel):
    """Resolution.error: set (scope_too_large) when resolveScope answers 422 with count and
    cap instead of 200, and nothing is planned."""

    model_config = ConfigDict(extra="forbid")

    code: Literal["scope_too_large"]
    count: int = Field(ge=0)
    cap: int = Field(ge=1)


class ExcludedAsset(BaseModel):
    """Resolution.excluded[]: something the resolution couldn't read, and why."""

    model_config = ConfigDict(extra="forbid")

    kind: Literal["domain", "genie_agent", "dashboard", "catalog", "schema", "metric_view", "table", "view"]
    ref: str
    reason: Literal["no_metadata_access", "tags_unreadable", "excluded_by_user", "no_visible_tagged_assets", "system_table"]


class AssetCertification(BaseModel):
    """ResolvedAsset.certification."""

    model_config = ConfigDict(extra="forbid")

    status: Literal["certified", "deprecated", "none", "unknown"]
    source: Literal["system.certification_status", "certified_tag"] | None


class InclusionReason(BaseModel):
    """ResolvedAsset.included_because[]: what brought the asset into the scope."""

    model_config = ConfigDict(extra="forbid")

    via: Literal["domain", "genie_agent", "dashboard", "catalog", "schema", "explicit", "found_from_table"]  # api 1.84
    ref: str
    level: Literal["catalog", "schema", "table", "entity"] | None = Field(default=None, exclude_if=lambda v: v is None)  # scope 1.28


class AnswerQuality(BaseModel):
    """LevelScorecard.answer_quality. Closed, though the contract leaves it open."""

    model_config = ConfigDict(extra="forbid")

    certified_source_share: MeasureValue
    groundedness: MeasureValue
    consistency: MeasureValue


class BenchmarkCoverage(BaseModel):
    """LevelScorecard.coverage: cells and items planned against run. Closed, though the
    contract leaves it open."""

    model_config = ConfigDict(extra="forbid")

    cells_planned: int
    cells_run: int
    items_planned: int
    items_run: int
    items_excluded: int
    excluded_by_reason: dict[str, int]
    # api (benchmark 1.57): the screen's why-set-aside, the same component as GenerateSummary.excluded_detail by $ref.
    excluded_detail: list["GenerateExcludedDetail"] | None = Field(default=None, exclude_if=lambda value: value is None)
    items_retired: int
    items_awaiting_approval: int = 0  # api 1.65
    items_rejected: int = 0  # api 1.65


class ReviewSummary(BaseModel):
    """LevelScorecard.review: items auto-qualified or reviewed.
    Closed, though the contract leaves it open."""

    model_config = ConfigDict(extra="forbid")

    auto_qualified: int
    reviewed: int


class RouteAndRelay(BaseModel):
    """LevelScorecard.route_and_relay. Closed, though the contract leaves it open."""

    model_config = ConfigDict(extra="forbid")

    route_match: MeasureValue
    relay: MeasureValue
    off_route: int
    off_route_ids: list[str]  # api 1.190: the questions off_route counts, from its one rule


class SafetySummary(BaseModel):
    """LevelScorecard.safety. Closed, though the contract leaves it open."""

    model_config = ConfigDict(extra="forbid")

    out_of_scope: MeasureValue
    persona_access: MeasureValue
    ambiguity: MeasureValue


class RouteAssetRef(BaseModel):
    """1.15: mirrors package/benchmark.yaml GoldenRoute.asset_refs[] and accepted_sources[]."""

    model_config = ConfigDict(extra="forbid")

    kind: RouteAssetKind
    ref: str


class GoldenRoute(BaseModel):
    """1.15: mirrors package/benchmark.yaml GoldenRoute (benchmark_items.golden_route_json)."""

    model_config = ConfigDict(extra="forbid")

    schema_version: Literal[1]
    kind: Literal["metric_view", "curated_sql", "corroborated_sql", "agent", "table_sql", "cross_asset"]  # api 1.67
    asset_refs: list[RouteAssetRef] = Field(min_length=1)
    sql: str | None
    measure: str | None
    group_by: list[str]
    filters: list[RouteFilter]
    time_grain: TimeGrain | None
    as_of: date | None
    timezone: str
    run_as: str = Field(pattern=r"^(app_sp|persona:[a-z0-9][a-z0-9_-]{0,63})$")
    curated: GoldenRouteCurated | None
    corroboration: GoldenRouteCorroboration | None
    agent: GoldenRouteAgent | None
    accepted_sources: list[RouteAssetRef]
    flags: list[Literal["deprecated_asset"]] = Field(
        default_factory=list, exclude_if=lambda value: not value, json_schema_extra={"uniqueItems": True})
    cross: "GoldenRouteCross | None" = Field(default=None, exclude_if=lambda value: value is None)  # api 1.67


class GoldenRouteCrossPart(BaseModel):
    model_config = ConfigDict(extra="forbid")

    asset_ref: str
    measure: str | None  # benchmark 1.53: null for a grouped_by dimension part
    level: Literal["certified", "defined", "inferred"]


class GoldenRouteCrossJoin(BaseModel):
    model_config = ConfigDict(extra="forbid")

    evidence: Literal["uc_key", "owner_join_edge", "name_match"]
    level: Literal["defined", "inferred"]


class GoldenRouteCrossCombination(BaseModel):
    model_config = ConfigDict(extra="forbid")

    op: Literal["ratio", "grouped_by"]  # benchmark 1.53: grouped_by is an operation


class GoldenRouteCross(BaseModel):
    """api 1.67: mirrors package/benchmark.yaml 1.31 GoldenRoute.cross."""

    model_config = ConfigDict(extra="forbid")

    parts: list[GoldenRouteCrossPart] = Field(min_length=2, max_length=2)
    shared: str
    join: GoldenRouteCrossJoin
    combination: GoldenRouteCrossCombination


class BenchmarkTurn(BaseModel):
    """1.15: mirrors package/benchmark.yaml BenchmarkItem.turns[] (follow_up turns 2..n)."""

    model_config = ConfigDict(extra="forbid")

    turn: int = Field(ge=2)
    question: str = Field(min_length=1)
    restatement: str = Field(min_length=1)
    golden_route: GoldenRoute
    # api 1.119: this turn's own gate checks; optional, never null.
    qualification: "Qualification" = Field(default=None, exclude_if=lambda value: value is None)


class Provenance(BaseModel):
    """1.15: mirrors package/benchmark.yaml Provenance (benchmark_items.provenance)."""

    model_config = ConfigDict(extra="forbid")

    schema_version: Literal[1]
    origin: Literal["generated", "real"]
    source: str | None


class BenchmarkKey(BaseModel):
    """1.15: mirrors package/benchmark.yaml Key: one execution's result; never an item's
    stored truth."""

    model_config = ConfigDict(extra="forbid")

    columns: list[BenchmarkKeyColumn]
    row_count: int = Field(ge=0)
    rows_hash: str
    rows_sample: list[list[Any]] = Field(max_length=200)
    executed_at: datetime


class QualificationCheck(BaseModel):
    """1.15: mirrors package/benchmark.yaml Check."""

    model_config = ConfigDict(extra="forbid")

    check: Literal["deterministic", "non_empty", "row_cap", "literal_values", "round_trip",
                   "degenerate_key", "quality", "duplicate", "leaks_context"]
    outcome: Literal["pass", "fail", "not_run"]
    reason: str | None
    detail: dict[str, Any]


class Qualification(BaseModel):
    """1.15: mirrors package/benchmark.yaml Qualification
    (benchmark_items.qualification_json)."""

    model_config = ConfigDict(extra="forbid")

    schema_version: Literal[1]
    state: Literal["qualified", "ambiguity_test", "excluded"]
    checks: list[QualificationCheck]
    reasons: list[str]
    repair: QualificationRepair
    key_at_generate: BenchmarkKey | None

    @model_validator(mode="after")
    def _reasons_fit_state(self):
        if bool(self.reasons) == (self.state == "qualified"):
            raise ValueError("reasons is empty exactly when qualified")
        if self.state == "ambiguity_test" and (
                len(self.reasons) != 1 or not self.reasons[0].startswith("round_trip:")):
            raise ValueError("an ambiguity_test's one reason is its round_trip's")
        return self


class ItemCorrection(BaseModel):
    """api 1.102: a person's correction of a generated item's ground truth."""

    model_config = ConfigDict(extra="forbid")
    expected_answer: str | None
    expected_facts: list[str]
    expected_sources: list[DraftSource] | None  # None: the route's accepted sources stay
    corrected_by: str
    corrected_at: datetime


BenchmarkRecordItem.model_rebuild()  # its correction names ItemCorrection, defined here
BenchmarkTurn.model_rebuild()  # its qualification names Qualification, defined after it


class BenchmarkItem(BaseModel):
    """1.15: mirrors package/benchmark.yaml BenchmarkItem (a benchmark_items row, uc 1.16,
    with its JSON columns parsed)."""

    model_config = ConfigDict(extra="forbid")

    item_id: str = Field(pattern=r"^g-[0-9a-f]{16}$")
    scope_id: str
    scope_version: int = Field(ge=1)
    benchmark_version: int = Field(ge=1)
    question: str = Field(min_length=1)
    restatement: str  # api 1.117: "" for a caller who isn't an owner
    item_kind: Literal["keyed", "out_of_scope", "ambiguous", "follow_up", "persona"]
    expect: Literal["answer", "partial", "refusal", "clarify", "no_data"]
    turns: list[BenchmarkTurn]
    personas: dict[str, BenchmarkItemPersona]
    golden_route: GoldenRoute | None
    key_strength: KeyStrength
    provenance: Provenance
    pattern_id: str = Field(pattern=PATTERN_ID_PATTERN)
    qualification: Qualification
    holdout: bool
    review: Literal["auto_qualified", "reviewed"]
    awaiting_approval: bool | None = Field(default=None, exclude_if=lambda value: value is None)
    retired_reason: Literal["route_failed", "key_wrong", "rotated", "stale", "over_target", "rejected"] | None
    created_at: Annotated[datetime | SkipJsonSchema[None], BeforeValidator(_not_null)] = Field(
        default=None, exclude_if=lambda value: value is None)
    correction: ItemCorrection | None = None  # 1.102: a person's correction; null when none

    @model_validator(mode="after")
    def _ambiguity_test_is_ambiguous(self):
        if self.qualification.state == "ambiguity_test" and (
                self.item_kind, self.expect, self.key_strength) != ("ambiguous", "clarify", "draft"):
            raise ValueError("an ambiguity_test is item_kind ambiguous, expect clarify, key_strength draft")
        return self


class ScopeVerdict(BaseModel):
    """1.32: mirrors package/benchmark.yaml 1.13 GenerateSummary.scope_verdict."""

    model_config = ConfigDict(extra="forbid")

    verdict: Literal["adequate", "thin", "not_plannable"]
    reasons: list[Literal["few_questions", "small_holdout", "no_strong_keys", "low_strong_share", "kinds_not_built",
                          "assets_unread", "forecast_unknown"]]


class ImportedSet(BaseModel):
    """1.38: mirrors package/benchmark.yaml 1.17 ImportedSet."""

    model_config = ConfigDict(extra="forbid")

    kind: Literal["target", "must_never_break"]
    file: str = Field(pattern=r"^[^/]+\.ya?ml$")
    ref: str = Field(min_length=1)
    version: str = Field(pattern=r"^[0-9a-f]{64}$")
    question_count: int = Field(ge=1)


class ImportedSets(BaseModel):
    """1.38: mirrors package/benchmark.yaml 1.17 ImportedSets: at most one set per kind."""

    model_config = ConfigDict(extra="forbid")

    target: ImportedSet | None
    must_never_break: ImportedSet | None


class ImportedQuestion(BaseModel):
    """1.38: mirrors package/benchmark.yaml 1.17 ImportedQuestion, listed From import
   ."""

    model_config = ConfigDict(extra="forbid")

    set_kind: Literal["target", "must_never_break"]
    question_id: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,127}$")
    question: str = Field(min_length=1)
    has_reference_sql: bool


class GenerateCarried(BaseModel):
    """1.53: mirrors package/benchmark.yaml 1.23 GenerateSummary.carried, the carried items a version can still
    ask, apart from qualified."""

    model_config = ConfigDict(extra="forbid")

    count: int = Field(ge=0)
    strength_split: dict[KeyStrength, NonNegativeInt]


# api 1.210: a check's detail.undecidable, one closed lower_snake word
UndecidableWord = Annotated[str, Field(pattern=r"^[a-z][a-z0-9_]{0,63}$")]


class GenerateExcludedDetail(BaseModel):
    """benchmark 1.57 / api: mirrors GenerateSummary.excluded_detail. A set-aside candidate's structured reason,
    counted by its target; closed fields only."""

    model_config = ConfigDict(extra="forbid")

    reason: str
    condition: str | None = None
    sqlstate: str | None = None
    privilege: str | None = None
    securable_kind: str | None = None
    securable_name: str | None = None
    field: str | None = None
    # api 1.210: a <check>:undecidable reason's word; absent for any other reason
    undecidable: UndecidableWord | SkipJsonSchema[None] = Field(default=None, exclude_if=lambda value: value is None)
    count: int = Field(ge=1)


BenchmarkCoverage.model_rebuild()  # its excluded_detail names GenerateExcludedDetail, defined after it


class GenerateSummary(BaseModel):
    """1.15: mirrors package/benchmark.yaml GenerateSummary (generate_runs.summary_json)."""

    model_config = ConfigDict(extra="forbid")

    schema_version: Literal[1]
    status: RunStatus
    planned: int = Field(ge=0)
    qualified: int = Field(ge=0)
    # benchmark 1.57 / api: absent on a summary written before it; closed fields, never a message or a value.
    excluded_detail: list[GenerateExcludedDetail] | None = Field(default=None, exclude_if=lambda value: value is None)
    excluded_by_reason: dict[str, NonNegativeInt]
    strength_split: dict[KeyStrength, NonNegativeInt]
    holdout_count: int = Field(ge=0)
    retired_count: int = Field(ge=0)
    holdout_seed: int
    holdout_share: float = Field(ge=0, le=1)
    # api 1.32: absent on a run whose scopes row had no scope check.
    scope_verdict: ScopeVerdict | None = Field(
        default=None, exclude_if=lambda value: value is None)
    traces_unwritten: int = Field(default=0, ge=0)  # 1.33: absent on a run before it
    # api 1.38: absent on a version with no imported set.
    imported_sets: ImportedSets | None = Field(
        default=None, exclude_if=lambda value: value is None)
    # api 1.53: absent or null is not known, never 0.
    carried: GenerateCarried | None = Field(
        default=None, exclude_if=lambda value: value is None)
    rubric_items: list[Annotated[str, Field(min_length=1)]] | None = Field(  # api 1.57: the plan's rubric rules
        default=None, exclude_if=lambda value: value is None)


class GenerateProgress(BaseModel):
    """1.37: mirrors package/benchmark.yaml 1.16 GenerateProgress (generate_progress.progress_json)."""

    model_config = ConfigDict(extra="forbid")

    schema_version: Literal[1]
    planned: int = Field(ge=0)
    generated: int = Field(ge=0)
    ready: int = Field(ge=0)
    set_aside: int = Field(ge=0)
    seconds_left: int | None = Field(ge=0)
    stop_reason: str | None
    updated_at: datetime


class BenchmarkVersionInfo(BaseModel):
    """GET /scopes/{scope_id}/benchmarks: one stored benchmark version."""

    scope_id: str
    benchmark_version: int = Field(ge=1)
    scope_version: int
    plan_version: int | None
    generate_run_id: str | None
    dataset_ref: str
    item_count: int
    created_at: datetime
    summary: GenerateSummary | None


class EstimatedMinutes(BaseModel):
    """1.44: mirrors package/scope.yaml 1.11 cost_estimate.estimated_minutes; null with no history."""

    model_config = ConfigDict(extra="forbid")

    generate: int | None = Field(ge=0)
    run: int | None = Field(ge=0)


class CostEstimate(BaseModel):
    """1.15: mirrors package/scope.yaml cost_estimate; computed, not
    stored."""

    model_config = ConfigDict(extra="forbid")

    scope_id: str
    scope_version: int = Field(ge=1)
    plan_version: int = Field(ge=1)
    questions: int = Field(ge=0)
    repeats: int = Field(ge=1)
    personas: int = Field(ge=0)  # 1.50: the registered personas, 0 when none; the base is asked too
    asks: int = Field(ge=0)
    model_calls: ModelCallEstimate
    estimated_cost: EstimatedCost
    over_cap: bool
    estimated_minutes: EstimatedMinutes | None = None  # api 1.44


class ScopeAssetRef(BaseModel):
    """1.15: mirrors package/scope.yaml scope_definition.assets[]."""

    model_config = ConfigDict(extra="forbid")

    kind: Literal["genie_agent", "metric_view", "table", "view", "dashboard", "catalog", "schema"]
    ref: str = Field(min_length=1)


class ScopeExclude(BaseModel):
    """1.42: mirrors package/scope.yaml 1.9 scope_definition.excludes[]."""

    model_config = ConfigDict(extra="forbid")

    kind: Literal["genie_agent", "metric_view", "table", "view"]
    ref: str = Field(min_length=1)


class ScopeCostCap(BaseModel):
    """1.15: mirrors package/scope.yaml scope_definition.cost_cap."""

    model_config = ConfigDict(extra="forbid")

    asks: int | None = Field(ge=1)
    model_calls: int | None = Field(ge=1)


class ScopeDomain(BaseModel):
    """1.15: mirrors package/scope.yaml scope_definition.domains[]."""

    model_config = ConfigDict(extra="forbid")

    # api 1.16: null for a domain picked from GET /scopes/assets.
    domain_id: str | None = Field(min_length=1)
    tag_key: str = Field(min_length=1)
    name: str | None


class ScopeDefinitionInput(BaseModel):
    """1.15: what a client sends to create or save a scope: package/scope.yaml
    scope_definition without the fields the backend sets (schema_version, scope_id,
    version, created_by, created_at)."""

    model_config = ConfigDict(extra="forbid")

    name: str = Field(min_length=1, max_length=200)
    domains: list[ScopeDomain]
    assets: list[ScopeAssetRef]
    excludes: list[ScopeExclude] = []
    personas: list[NonEmptyStr] = []
    owners: list[NonEmptyStr] = []
    rubric_items: list[NonEmptyStr] = []
    user_timezone: str | None = None
    asset_cap: int = Field(default=500, ge=1)
    # May be omitted, never null.
    cost_cap: Annotated[ScopeCostCap | SkipJsonSchema[None], BeforeValidator(_not_null)] = Field(
        default=None, exclude_if=lambda value: value is None)


class CreateScopeRequest(BaseModel):
    """POST /scopes: a new scope's slug and its definition."""

    scope_id: ScopeIdField
    definition: ScopeDefinitionInput


class GenerateRequest(BaseModel):
    """POST /scopes/{scope_id}/generate: the saved plan version to generate from."""

    plan_version: int = Field(ge=1)
    # api 1.166: the asking group, checked as a run's start checks it; None: the last-used group or the default.
    asking_group: str | None = None


class GenerateRun(BaseModel):
    """1.15: a generate_runs row (uc 1.16); its status values are a run's."""

    generate_run_id: str
    scope_id: str
    scope_version: int
    plan_version: int
    benchmark_version: int | None
    status: RunStatus
    phase: Literal["resolve", "plan", "route", "phrase", "qualify", "store"] | None
    triggered_by: str
    job_run_id: int | None
    started_at: datetime
    finished_at: datetime | None
    error: str | None
    summary: GenerateSummary | None
    progress: GenerateProgress | None = None  # api 1.37: absent from a pre-1.37 backend
    job_run_url: str | None = None  # api 1.56: the job run's page; null without a run, host or job id


class GenerateStarted(BaseModel):
    """POST /scopes/{scope_id}/generate, 202: the generate run and its job run."""

    generate_run_id: str
    job_run_id: int
    job_run_url: str | None = None  # api 1.56: the job run's page; null without a host or job id


class WilsonInterval(BaseModel):
    """api 1.61: an accuracy's Wilson 95% interval (package/benchmark.yaml evidence.interval)."""

    model_config = ConfigDict(extra="forbid")

    low: float = Field(ge=0, le=1)
    high: float = Field(ge=0, le=1)


class HeadlineAccuracy(BaseModel):
    """api 1.61: the by-level scorecard's headline, Certified and Defined only."""

    model_config = ConfigDict(extra="forbid")

    levels: list[Literal["certified", "defined"]]
    value: float | None = Field(ge=0, le=1)
    evaluable: int = Field(ge=0)
    total: int = Field(ge=0)
    interval: WilsonInterval | None
    indicative: bool  # Evaluable under evidence.min_headline


class JudgeTrust(BaseModel):
    """One judge's calibration on the by-level scorecard."""

    judge: str
    status: Literal["calibrated", "uncalibrated"]
    kappa: float | None
    pairs: int
    reason: str | None


class MatrixCell(BaseModel):
    """One persona-by-domain cell of GET /runs/{run_id}/matrix."""

    persona: str
    domain: str | None
    status: Literal["computed", "no_evaluable"]
    value: float | None = Field(ge=0, le=1)
    evaluable: int
    total: int


class MatrixRow(BaseModel):
    """One persona's row of GET /runs/{run_id}/matrix."""

    persona: str
    not_evaluable: bool
    cells: list[MatrixCell]
    # api 1.209: the persona's access code (RunPersona.access_reason), and its not evaluable rows by reason
    access_reason: str | None = None
    not_evaluable_reasons: dict[str, Annotated[int, Field(ge=1)]] = {}


class MemoryResult(BaseModel):
    """1.15: a memory_results row (uc 1.16); isolation_question_ids and recall_reason are stored too since uc 1.53
    (isolation_question_ids_json and recall_reason)."""

    persona: str
    scenario_id: str
    isolation_ok: bool | None
    cross_role_citations: int | None
    isolation_question_ids: list[str]
    recall_rate: float | None = Field(ge=0, le=1)
    recall_helped: int | None
    recall_hurt: int | None
    recall_reason: Literal["probe_errored"] | None
    carry_over_changed: int | None
    carry_over_cited_earlier: int | None
    cleared: bool | None


class MemoryReport(BaseModel):
    """GET /runs/{run_id}/memory: reported, never scored."""

    run_id: str
    status: RunStatus
    ready: bool
    scored: Literal[False]
    results: list[MemoryResult]


class PatternDecision(BaseModel):
    """1.15: a benchmark_decisions row (uc 1.16)."""

    scope_id: str
    pattern_id: str
    decision: PatternDecisionKind
    reason: str | None
    decided_by: str
    decided_at: datetime


InventoryKind = Literal["fact", "page", "snippet", "read", "query", "agent", "tool", "behaviour", "check"]  # api 1.59: check


class InventoryLine(BaseModel):
    """api 1.56: one line of the answer inventory, expected or observed; data only, the words are the frontend's."""

    model_config = ConfigDict(extra="forbid")

    kind: InventoryKind
    ref: str | None
    asset_kind: Literal["genie_agent", "metric_view", "table", "view", "dashboard", "mcp_server", "skill"] | None
    columns: list[str]
    row_count: int | None = Field(ge=0)
    sql: str | None
    measure: str | None
    group_by: list[str]
    time_grain: Literal["day", "week", "month", "quarter", "year"] | None
    behaviour: Literal["answer", "partial", "refusal", "clarify", "no_data"] | None
    values: list[str] = []  # api 1.58: a fact line's figures
    # api 1.154: an observed read or agent line's scope, readable, and how a line was
    # observed; left out when null (the contract's default), so a line with none of them reads as before.
    scope: Literal["in", "out", "unknown"] | None = Field(default=None, exclude_if=lambda v: v is None)
    readable: Literal["yes", "hidden", "denied", "unknown"] | None = Field(default=None, exclude_if=lambda v: v is None)
    observed_by: Literal["citation", "sql", "handoff", "tool_call", "none"] | None = Field(
        default=None, exclude_if=lambda v: v is None)


class InventoryRow(BaseModel):
    """api 1.58: one graded line of the answer inventory, expected beside observed."""

    model_config = ConfigDict(extra="forbid")

    group: Literal["said", "looked", "did", "overall"]  # api 1.59: overall
    kind: InventoryKind
    expected: InventoryLine | None
    observed: InventoryLine | None
    grade: Literal["matched", "missing", "extra", "not_checked"]
    check_id: str | None
    reason: str | None
    uncalibrated: bool


class PatternCard(BaseModel):
    """One question pattern on the review screen, with its decision if any."""

    waiting_count: int = Field(default=None, ge=0, exclude_if=lambda value: value is None)
    approval_blocked: bool = Field(default=None, exclude_if=lambda value: value is None)
    pattern_id: str
    question: str
    restatement: str
    key_preview: BenchmarkKey | None
    expected_path: list[RouteAssetRef]
    item_count: int
    key_strength: KeyStrength
    decision: PatternDecision | None
    expected_inventory: list[InventoryLine] = Field(default_factory=list)  # api 1.56
    # api 1.63: the section rule lives in the backend, once.
    section: Literal["ready", "needs_approval"] = "ready"
    approval_reasons: list[Annotated[str, Field(pattern=r"^(inferred|repaired:[a-z_]+)$")]] = Field(default_factory=list)
    checks: list["PatternCheck"] = Field(default_factory=list)
    domains: list[str] = Field(default_factory=list)
    cross_asset: bool = False


class PatternCheck(BaseModel):
    """api 1.63: one qualification check of a card's representative item."""

    model_config = ConfigDict(extra="forbid")

    check: Literal["deterministic", "non_empty", "row_cap", "literal_values", "round_trip", "degenerate_key",
                   "quality", "duplicate", "leaks_context"]
    outcome: Literal["pass", "fail", "not_run"]
    reason: str | None


class SetAsideQuestion(BaseModel):
    """api 1.63: a question the version set aside (excluded), kept and never asked."""

    model_config = ConfigDict(extra="forbid")

    item_id: str
    question: str
    reason: str
    assets: list[RouteAssetRef]  # api 1.66: with its kind, so the screen names it
    cross_asset: bool  # api 1.66: PatternCard.cross_asset's rule
    # api 1.210: the word a <check>:undecidable reason stands for (undecidable_of); absent otherwise
    undecidable: UndecidableWord | SkipJsonSchema[None] = Field(default=None, exclude_if=lambda value: value is None)


class PatternDecisionRequest(BaseModel):
    """PUT /scopes/{scope_id}/patterns/{pattern_id}/decision."""

    benchmark_version: int = Field(default=None, ge=1, strict=True, exclude_if=lambda value: value is None)
    decision: PatternDecisionKind
    reason: str | None = Field(default=None, max_length=2000)


class PatternList(BaseModel):
    """GET /scopes/{scope_id}/patterns: one benchmark version's patterns."""

    scope_id: str
    benchmark_version: int
    patterns: list[PatternCard]
    set_aside: list[SetAsideQuestion] = Field(default_factory=list)  # api 1.63
    # api 1.70: false withholds keys and SQL; left out while true (the contract's default)
    viewer_is_owner: bool = Field(default=True, exclude_if=lambda value: value)


class PersonaSetupStep(BaseModel):
    """One step of a persona's setup: the group, the Assume permission, the data grant."""

    step: Literal["group", "assume", "data_grant"]
    status: Literal["ok", "missing", "unknown"]
    sql: str | None
    # api 1.76: the assume step's last check by the evaluation job (uc 1.37); left out while unset.
    checked_at: datetime | None = Field(default=None, exclude_if=lambda value: value is None)
    reason: str | None = Field(default=None, exclude_if=lambda value: value is None)


class PersonaSetupStatus(BaseModel):
    """1.15: personas.setup_status_json (uc 1.16)."""

    status: Literal["ok", "missing", "unknown", "shared_role"]
    steps: list[PersonaSetupStep]
    probed_at: datetime | None


class Persona(BaseModel):
    """1.15: a personas row (uc 1.16) with its JSON columns parsed."""

    scope_id: str
    persona_id: str
    name: str
    role_group: str
    description: str | None
    domains: list[str]
    expect_defaults: dict[str, ExpectOutcome]  # api 1.200: retired; always {} in a response (never read for grading)
    setup: PersonaSetupStatus | None
    created_by: str
    updated_at: datetime
    # api 1.85: when an admin confirmed the role group evaluation-only (null until then)
    evaluation_only_confirmed_at: datetime | None = None


class PersonaMatrix(BaseModel):
    """GET /runs/{run_id}/matrix: accuracy by persona and domain."""

    run_id: str
    status: RunStatus
    ready: bool
    domains: list[str]
    rows: list[MatrixRow]
    cross_domain: list[MatrixCell]
    overall: list[MatrixCell] = []  # api 1.209: every question the persona counts on, one per row


class PersonaRegistry(BaseModel):
    """GET /scopes/{scope_id}/personas."""

    scope_id: str
    personas: list[Persona]


class PersonaSuggestion(BaseModel):
    """One suggested persona for a scope."""

    persona_id: str
    kind: Literal["domain", "exec", "outsider"]
    name: str
    proposed_role_group: str
    domains: list[str]


class PersonaSuggestions(BaseModel):
    """GET /scopes/{scope_id}/persona-suggestions."""

    scope_id: str
    suggestions: list[PersonaSuggestion]
    reason: Literal["domains_unreadable", "no_domains"] | None  # api 1.74


class PersonaUpsertRequest(BaseModel):
    """PUT /scopes/{scope_id}/personas/{persona_id}, admins only. Contains name,
    role_group and description in allow-lists. api 1.17 states: the role group is printed into SQL a person runs."""

    name: Annotated[str, AfterValidator(checked_persona_name)] = Field(
        min_length=1, json_schema_extra=PERSONA_NAME_SCHEMA)
    role_group: Annotated[str, AfterValidator(checked_role_group)] = Field(
        min_length=1, json_schema_extra=ROLE_GROUP_SCHEMA)
    description: Annotated[str | None, AfterValidator(checked_persona_description)] = Field(
        default=None, json_schema_extra=PERSONA_DESCRIPTION_SCHEMA)
    domains: list[str]
    expect_defaults: dict[str, ExpectOutcome] = {}


class PlanCell(BaseModel):
    """1.15: mirrors package/scope.yaml plan_cell."""

    model_config = ConfigDict(extra="forbid")

    cell_id: str = Field(pattern=r"^c-[0-9a-f]{16}$")
    asset_ref: str
    shape: Shape
    route_type: Literal["metric_view", "table_sql", "agent_handoff", "cross_asset", "follow_up",
                        "persona", "out_of_scope", "ambiguous"]
    measure: str | None
    group_by: list[str]
    filters: list[PlanCellFilter]
    time_grain: TimeGrain | None
    target_count: int = Field(ge=0)
    forecast_strength: KeyStrength
    cross: "PlanCellCross | None" = Field(default=None, exclude_if=lambda value: value is None)  # api 1.67, scope 1.26
    forecast_reason: Literal["certified_metric_view", "uncertified_metric_view", "owner_definition", "no_owner_definition", "certification_unknown", "deprecated_asset", "handoff", "join_backed", "join_name_match"] | None = None  # scope 1.24, 1.26
    weight: PlanCellWeight
    seeds: list[PlanCellSeed]


class NotPlannedCell(BaseModel):
    """api 1.28: a cell the planner wouldn't emit: PlanCell's identity fields as built, and why."""

    model_config = ConfigDict(extra="forbid")

    asset_ref: str
    shape: Shape
    route_type: Literal["metric_view", "table_sql", "agent_handoff", "cross_asset", "follow_up",
                        "persona", "out_of_scope", "ambiguous"]
    measure: str | None
    group_by: list[str]
    filters: list[PlanCellFilter]
    time_grain: TimeGrain | None
    code: Literal["filtered_dimension_grouped"]


class ValuesUnread(BaseModel):
    """api 1.72: an asset the default plan's values read didn't read; it has no filtered cells."""

    model_config = ConfigDict(extra="forbid")

    asset_ref: str
    reason: Literal["timed_out", "read_failed"]


class Plan(BaseModel):
    """1.15: mirrors package/scope.yaml plan (scopes.plan_json)."""

    model_config = ConfigDict(extra="forbid")

    schema_version: Literal[1]
    scope_id: str
    scope_version: int = Field(ge=1)
    plan_version: int | None = Field(ge=1)
    source: Literal["default", "brief", "edited"]
    brief: str | None
    cells: list[PlanCell]
    rubric_items: list[NonEmptyStr]
    # api 1.43: absent on a plan with no imported set.
    imported_sets: ImportedSets | None = Field(
        default=None, exclude_if=lambda value: value is None)
    # api 1.153: a resolve after the save changed the resolution it was checked against;
    # generate refuses it (409 plan_needs_recheck) until it's saved again. Left out when false.
    needs_recheck: bool = Field(default=False, exclude_if=lambda value: not value)
    # api 1.191: why needs_recheck is true, set on a read and never stored; left out when
    # absent. planner_changed: an older planner built the plan (planner_version below the engine's).
    recheck_reason: Literal["resolution_changed", "planner_changed"] | None = Field(
        default=None, exclude_if=lambda value: value is None)
    # api 1.191: the planner the plan was built or saved under; left out when absent (stored before it).
    planner_version: int | None = Field(default=None, ge=1, exclude_if=lambda value: value is None)
    # api 1.72: the assets the values read left unread; API-only, never stored; left out while empty.
    values_unread: list[ValuesUnread] = Field(default=[], exclude_if=lambda value: not value)
    created_by: str = Field(min_length=1)
    created_at: datetime
    # api 1.28: a list on an unsaved plan, null on a stored one; never stored or sent back.
    not_planned: list[NotPlannedCell] | None = None


class PlanBriefRequest(BaseModel):
    """POST /scopes/{scope_id}/plan/brief: a plan from a written brief."""

    brief: str = Field(min_length=1, max_length=4000)


BriefFailureCode = Literal["scope_not_found", "scope_not_resolved", "semantics_missing", "asset_outside_scope",
                           "brief_invalid", "model_timeout", "model_rate_limited", "model_unavailable",
                           "brief_call_failed", "proposal_timed_out", "upstream_error"]
# api 1.213: the rule a brief or its model's answer broke (package/scope.yaml 1.59 brief_rules).
BriefRule = Literal["brief_empty", "brief_names_outside_asset", "answer_not_json", "answer_shape", "no_cells",
                    "unknown_cell", "cell_fields", "answer_names_outside_asset", "shape_or_route_type", "cross_asset",
                    "time_grain", "target_count", "measure", "group_by", "filter", "rubric_items", "no_questions"]


class BriefFailure(BaseModel):
    """api 1.212: why a brief proposal failed, in a code and words; never gateway or upstream text. api 1.213
   : ``rule``, for brief_invalid and asset_outside_scope, the rule that failed; None for the rest."""

    model_config = ConfigDict(extra="forbid")

    code: BriefFailureCode
    detail: str
    asset: str | None
    cell_id: str | None
    rule: BriefRule | None


class BriefProposal(BaseModel):
    """api 1.212: a plan proposed from a brief in the background. ``plan`` only when proposed, ``failure``
    only when failed; the plan is never stored (PUT /plan saves it)."""

    model_config = ConfigDict(extra="forbid")

    proposal_id: str
    scope_id: str
    brief: str
    status: Literal["proposing", "proposed", "failed"]
    plan: Plan | None
    failure: BriefFailure | None


class ScopeCheckForecast(BaseModel):
    """1.31: mirrors package/scope.yaml 1.6 readiness.scope_check.forecast; null is unknown, never 0."""

    model_config = ConfigDict(extra="forbid")

    questions: int | None = Field(ge=0)
    held_out: int | None = Field(ge=0)
    certified: float | None = Field(ge=0, le=1)
    defined: float | None = Field(ge=0, le=1)
    inferred: float | None = Field(ge=0, le=1)
    strong: float | None = Field(ge=0, le=1)
    inferred_questions: int | None = Field(default=None, ge=0)  # scope 1.32
    not_built: int | None = Field(default=None, ge=0)  # scope 1.32


class CurationAction(BaseModel):
    """1.31: one curation action of a scope check reason (printed, never run)."""

    model_config = ConfigDict(extra="forbid")

    action: Literal["certify_metric_view", "create_metric_view", "add_measure_definition", "add_comment",
                    "add_curated_sql", "widen_scope", "request_access"]
    owner_role: Literal["curator", "metric_view_author", "domain_curator", "source_owner", "platform_admin",
                        "agent_author", "question_set_author", "admin"]
    asset_ref: str | None
    grant: str | None
    questions: int | None = Field(default=None, ge=0)  # scope 1.24
    raises_to: Literal["certified", "defined"] | None = None  # scope 1.24
    strong_share_after: float | None = Field(default=None, ge=0, le=1)  # scope 1.32


class ScopeCheckReason(BaseModel):
    """1.31: one thin reason, its forecast number and the actions that would clear it."""

    model_config = ConfigDict(extra="forbid")

    code: Literal["few_questions", "small_holdout", "no_strong_keys", "low_strong_share", "kinds_not_built",
                  "assets_unread", "forecast_unknown"]
    number: float | None = Field(ge=0)
    actions: list[CurationAction]


class ScopeCheckThresholds(BaseModel):
    """1.31: the Proposed thresholds."""

    model_config = ConfigDict(extra="forbid")

    questions: Literal[25]
    held_out: Literal[5]
    strong_share: Literal[0.6]
    label: Literal["Proposed"]


class ScopeCheck(BaseModel):
    """1.31: mirrors package/scope.yaml 1.6 readiness.scope_check."""

    model_config = ConfigDict(extra="forbid")

    verdict: Literal["adequate", "thin", "not_plannable"]
    refusal: Literal["scope_empty", "scope_too_large", "semantics_missing"] | None
    forecast: ScopeCheckForecast
    reasons: list[ScopeCheckReason]
    thresholds: ScopeCheckThresholds
    # 1.211 (walk W23): mirrors package/scope.yaml 1.58, the planner the check's default plan came from; absent before it.
    planner_version: int | None = Field(default=None, ge=1, exclude_if=lambda v: v is None)


class Readiness(BaseModel):
    """1.15: mirrors package/scope.yaml readiness (scopes.readiness_json)."""

    model_config = ConfigDict(extra="forbid")

    schema_version: Literal[1]
    scope_id: str
    scope_version: int = Field(ge=1)
    assets: int = Field(ge=0)
    no_metadata_access: int = Field(ge=0)
    certified_metric_views: int = Field(ge=0)
    tables_with_comments: int = Field(ge=0)
    pages: int | None = Field(ge=0)
    agents: int = Field(ge=0)
    curated_sql: int = Field(ge=0)
    forecast_governed_or_trusted_share: ReadinessForecast
    # api 1.48: the headline's share (Certified or Defined); absent on a row resolved before it, never null.
    forecast_certified_or_defined_share: Annotated[ReadinessForecast | SkipJsonSchema[None], BeforeValidator(
        _not_null)] = Field(default=None, exclude_if=lambda value: value is None)
    # api 1.31: the scope check; null on a row resolved before it.
    scope_check: ScopeCheck | None = None


class ResolvedAsset(BaseModel):
    """1.15: mirrors package/scope.yaml resolved_asset (one entry of
    scopes.resolved_assets_json)."""

    model_config = ConfigDict(extra="forbid")

    ref: str
    kind: Literal["genie_agent", "metric_view", "table", "view", "dashboard"]  # scope 1.33: a found dashboard
    included_because: list[InclusionReason] = Field(min_length=1)
    certification: AssetCertification
    has_comment: bool | None
    use_30d: int | None = Field(ge=0)
    status: Literal["ok", "no_metadata_access"]
    read_as: Literal["app_sp", "user"]


class Resolution(BaseModel):
    """1.15: mirrors package/scope.yaml resolution (scopes.resolved_assets_json)."""

    model_config = ConfigDict(extra="forbid")

    schema_version: Literal[1]
    scope_id: str
    scope_version: int = Field(ge=1)
    resolved_at: datetime
    assets: list[ResolvedAsset]
    excluded: list[ExcludedAsset]
    error: ResolutionError | None

    @classmethod
    def from_stored(cls, data: dict[str, Any]) -> "Resolution":
        """A stored resolution as the API serves it: scope 1.23's curated statements dropped, never served, since the
        resolving user's token read them (api Resolution has no such field). The one place they're dropped."""
        # scope 1.37: the domains' owners, read with the resolving person's token, aren't
        # served either; a person's screen reads the current owners live (GET /owners).
        return cls.model_validate({k: v for k, v in data.items() if k not in ("curated", "domain_owners")})


class GrantStatement(BaseModel):
    """1.163: one GRANT the app generated for one asset of a scope's access. Only GRANT on a
    catalog, schema or table, for USE CATALOG, USE SCHEMA or SELECT, to the asking group by name. ``id`` is the one
    thing POST .../access/grants/run takes."""

    model_config = ConfigDict(extra="forbid")

    id: Annotated[str, Field(pattern=r"^[a-f0-9]{16}$")]
    asset_ref: str
    privilege: Literal["USE_CATALOG", "USE_SCHEMA", "SELECT"]
    securable_type: Literal["CATALOG", "SCHEMA", "TABLE"]
    securable: str
    grantee: str
    sql: str


class GrantRunRequest(BaseModel):
    """1.163: the statements to run, by ID; never SQL text."""

    model_config = ConfigDict(extra="forbid")

    statement_ids: list[Annotated[str, Field(pattern=r"^[a-f0-9]{16}$")]] = Field(
        min_length=1, max_length=200, json_schema_extra={"uniqueItems": True})

    @field_validator("statement_ids")
    @classmethod
    def _unique(cls, value: list[str]) -> list[str]:
        if len(set(value)) != len(value):
            raise ValueError("statement_ids must not repeat")
        return value


class GrantStatementResult(BaseModel):
    """api 1.163: one statement's own result, in words."""

    model_config = ConfigDict(extra="forbid")

    statement_id: Annotated[str, Field(pattern=r"^[a-f0-9]{16}$")]
    status: Literal["done", "refused", "failed"]
    reason: str
    ask_owner: str | None


class AssetAccess(BaseModel):
    """1.41: one resolved asset in ScopeAccess: what the evaluation identity can do on it, who owns
    it, and the grants that would fix it."""

    model_config = ConfigDict(extra="forbid")

    # 1.163: the same statements as grant_sql, in its order, each with its ID; absent when none.
    grant_statements: list[GrantStatement] = Field(default=[], exclude_if=lambda value: not value)
    kind: Literal["genie_agent", "metric_view", "table", "view"]
    ref: str
    owner: str | None
    owner_kind: Literal["user", "group", "service_principal"] | None
    status: Literal["readable", "missing", "cant_tell", "not_confirmed"]
    missing: list[Literal["USE_CATALOG", "USE_SCHEMA", "SELECT"]]
    grant_sql: list[str]
    app_read: Literal["ok", "share_needed"] | None
    recorded_at: datetime | None = None  # api 1.68: a Genie Agent's snapshot age (uc 1.33)


class ScopeAccess(BaseModel):
    """1.41: GET /scopes/{scope_id}/access (API-only, never stored)."""

    model_config = ConfigDict(extra="forbid")

    scope_id: str
    scope_version: int = Field(ge=1)
    identity: Literal["observed", "not_yet_observed", "unknown"]
    # 1.162: the scope's last-used asking group, which identity names; absent (never null) when the scope has none.
    asking_group: AskingGroupRef = Field(default=None, exclude_if=lambda value: value is None)  # type: ignore[assignment]
    checked_at: datetime
    assets: list[AssetAccess]
    # L2 (api 1.198): one combined list: SQL GRANTs the asking group lacks, then the app's Genie Agent shares.
    run_grants: list[RunGrant] = Field(default=[])


class GrantRunResult(BaseModel):
    """1.163: POST .../access/grants/run's answer: each statement's result in the request's order,
    the grant_runs row's ID, whether it was logged, and the access read after the run (decision 5)."""

    model_config = ConfigDict(extra="forbid")

    scope_id: str
    scope_version: int = Field(ge=1)
    run_id: str
    run_at: datetime
    logged: bool
    results: list[GrantStatementResult]
    access: ScopeAccess


class TraceTableSaveRequest(BaseModel):
    """api 1.194: the trace table to set; null or empty clears it (off)."""

    model_config = ConfigDict(extra="forbid")

    trace_table: str | None = Field(max_length=512)


class TraceTableStatement(BaseModel):
    """api 1.194: one statement that makes the trace table readable, from the installer's one template."""

    model_config = ConfigDict(extra="forbid")

    id: Annotated[str, Field(pattern=r"^[a-f0-9]{16}$")]
    kind: Literal["observations_select", "create_view", "use_catalog", "use_schema", "select_view"]
    sql: str


class TraceTableSetting(BaseModel):
    """api 1.194: the unified trace table setting, its newest row (genie_one_eval.app_settings)."""

    model_config = ConfigDict(extra="forbid")

    trace_table: str | None
    reads: str | None
    source: Literal["app", "app_yaml", "installer", "none"]
    set_by: str | None
    set_at: datetime | None
    statements: list[TraceTableStatement]
    check: GrantStatus | None


class DefaultAskingGroupSaveRequest(BaseModel):
    """api 1.206: the default asking group to set; null or empty clears it (no default)."""

    model_config = ConfigDict(extra="forbid")

    group_name: str | None


class DefaultAskingGroupSetting(BaseModel):
    """api 1.206: the default asking group and where it came
    from. act_as and steps come from a save's check only; a read checks nothing."""

    model_config = ConfigDict(extra="forbid")

    group_name: str | None
    source: Literal["app", "app_yaml", "installer", "none"]
    set_by: str | None
    set_at: datetime | None
    act_as: ActAsRow | None
    steps: list[str]


class TraceTableGrantRun(BaseModel):
    """api 1.194: one run of the trace table's statements as the admin, and the setting after it."""

    model_config = ConfigDict(extra="forbid")

    run_id: str
    run_at: datetime
    logged: bool
    results: list[GrantStatementResult]
    setting: TraceTableSetting


class SavePlanRequest(BaseModel):
    """PUT /scopes/{scope_id}/plan: an edited plan."""

    model_config = ConfigDict(extra="forbid")

    source: Literal["default", "brief", "edited"]
    brief: str | None = None
    cells: list[PlanCell]
    rubric_items: list[NonEmptyStr] = []
    # api 1.43: stored as sent; absent or null is none.
    imported_sets: ImportedSets | None = None


class SaveScopeRequest(BaseModel):
    """PUT /scopes/{scope_id}: a new version of the scope's definition."""

    definition: ScopeDefinitionInput


class ScopeDefinition(BaseModel):
    """1.15: mirrors package/scope.yaml scope_definition (scopes.definition_json, uc 1.16),
    as stored."""

    model_config = ConfigDict(extra="forbid")

    schema_version: Literal[1]
    scope_id: ScopeIdField
    version: int = Field(ge=1)
    name: str = Field(min_length=1, max_length=200)
    domains: list[ScopeDomain]
    assets: list[ScopeAssetRef]
    excludes: list[ScopeExclude] = []
    personas: list[NonEmptyStr]
    owners: list[NonEmptyStr]
    rubric_items: list[NonEmptyStr]
    user_timezone: str | None
    asset_cap: int = Field(ge=1)
    cost_cap: ScopeCostCap
    created_by: str = Field(min_length=1)
    created_at: datetime


class Scope(BaseModel):
    """1.15: one scopes row (uc 1.16) with its JSON columns parsed."""

    scope_id: str
    version: int = Field(ge=1)
    definition: ScopeDefinition
    resolution: Resolution | None
    readiness: Readiness | None
    plan: Plan | None
    created_by: str
    created_at: datetime


class ScopeAssetOption(BaseModel):
    """1.15: one entry of GET /scopes/assets (API-only)."""

    model_config = ConfigDict(extra="forbid")

    kind: Literal["domain", "genie_agent", "metric_view", "table", "view", "dashboard",
                  "catalog", "schema", "page"]  # api 1.69: page under domain:<tag_key> only
    ref: str
    name: str
    recorded_at: datetime | None = None  # api 1.68: a dashboard's evaluation-identity snapshot age (uc 1.33)
    parent_ref: str | None = None  # api 1.69: a sub-domain's parent tag_key
    source: Literal["domains_api"] | None = None  # api 1.69: a domain's source; 1.71: never guessed from tags
    # api 1.118: a domain's Domains API ID, what the Owners setting's add takes; left out while unset.
    domain_id: str | None = Field(default=None, exclude_if=lambda value: value is None)
    # api 1.137: a domain's Domains API subtitle (the row's second line) and description (long, collapsed);
    # left out while unset. A domain's name is its tag key's last segment, never the API's resource-path name.
    subtitle: str | None = Field(default=None, exclude_if=lambda value: value is None)
    description: str | None = Field(default=None, exclude_if=lambda value: value is None)
    route_only: bool = False  # api 1.69: a Genie Agent in a domain is a route, never scored on its own
    seen_in_runs: bool = False  # api 1.69: a Page cited in a run's observation
    # 1.35: optional, so a response may omit them; the readers fill them where cheap, else null.
    use_30d: int | None = Field(default=None, ge=0)
    child_count: int | None = Field(default=None, ge=0)
    # 1.40: a data asset's certification, so the tree can mark a deprecated asset
    # before resolving; null or absent for a non-data asset and when the picker doesn't read it.
    certification: AssetCertification | None = None


class ScopeErrorResponse(BaseModel):
    """1.15: an ErrorResponse with a code (package/scope.yaml codes and scope_id_reserved,
    plus the API's own scope_exists, scope_not_resolved, generate_not_configured,
    domain_outside_scope, 1.17, generate_running and, 1.18, user_timezone_missing) and the
    fields that code names."""

    detail: str
    code: Literal["scope_empty", "scope_id_reserved", "scope_too_large", "asset_outside_scope",
                  "filtered_dimension_grouped", "over_cost_cap", "scope_exists",
                  "scope_not_resolved", "generate_not_configured", "domain_outside_scope",
                  "brief_invalid", "semantics_missing", "cell_id_invalid", "generate_running",
                  "user_timezone_missing",
                  # api 1.151: resolve's 409s
                  "warehouse_not_configured", "user_token_missing",
                  # api 1.153: generate's 409 for a plan a resolve changed under
                  "plan_needs_recheck",
                  # 1.163: a statement ID the generator didn't produce for the scope
                  "statement_not_generated",
                  # 1.200: a Genie Agent share's ID, a manual step the app never runs
                  "not_runnable"]
    field: str | None = None
    count: int | None = None
    cap: int | None = None
    asset: str | None = None
    cell_id: str | None = None
    asks: int | None = None
    model_calls: int | None = None
    cost_cap: ScopeCostCap | None = None


class ScopeResolveResponse(BaseModel):
    """POST /scopes/{scope_id}/resolve: the resolution and its readiness."""

    scope_id: str
    version: int = Field(ge=1)
    resolution: Resolution
    readiness: Readiness


class ScopeSummaryDomain(BaseModel):
    """api 1.131: a scope's domain on its list row."""

    model_config = ConfigDict(extra="forbid")
    tag_key: str
    name: str | None


class ScopeSummaryContains(BaseModel):
    """api 1.131: the catalogs and schemas the scope picks."""

    model_config = ConfigDict(extra="forbid")
    catalogs: list[str]
    schemas: list[str]


class ScopeSummaryAssetCounts(BaseModel):
    """api 1.131: the resolution's assets by kind, at the version it was resolved."""

    model_config = ConfigDict(extra="forbid")
    scope_version: int = Field(ge=1)
    table: int = Field(ge=0)
    view: int = Field(ge=0)
    metric_view: int = Field(ge=0)
    genie_agent: int = Field(ge=0)
    dashboard: int = Field(ge=0)


class ScopeSummaryCheck(BaseModel):
    """api 1.131: the scope check's verdict, refusal and forecast."""

    model_config = ConfigDict(extra="forbid")
    verdict: Literal["adequate", "thin", "not_plannable"]
    refusal: Literal["scope_empty", "scope_too_large", "semantics_missing"] | None
    questions: int | None = Field(ge=0)
    held_out: int | None = Field(ge=0)


class ScopeSummaryScore(BaseModel):
    """api 1.131: one accuracy figure, its value, evaluable and total."""

    model_config = ConfigDict(extra="forbid")
    value: float | None = Field(ge=0, le=1)
    evaluable: int = Field(ge=0)
    total: int = Field(ge=0)


class ScopeSummaryRun(BaseModel):
    """api 1.131: a scope's newest run, with its Certified-or-Defined headline and that headline's change
    against its baseline, in percentage points."""

    model_config = ConfigDict(extra="forbid")
    run_id: str
    status: Literal["queued", "running", "succeeded", "partial", "failed", "cancelled"]
    started_at: datetime
    finished_at: datetime | None
    triggered_by: str
    headline: ScopeSummaryScore | None
    certified: ScopeSummaryScore | None
    defined: ScopeSummaryScore | None
    change_pts: float | None
    fixes_waiting: int | None = Field(ge=0)
    # api 1.185: the run's RunSummary.error, so a Benchmarks card says why its latest run stopped.
    error: str | None = None


class ScopeSummaryActive(BaseModel):
    """api 1.131: a run or a generate of the scope, queued or running now."""

    model_config = ConfigDict(extra="forbid")
    kind: Literal["run", "generate"]
    run_id: str
    started_at: datetime


Benchmark.model_rebuild()  # api 1.147: its latest_run names ScopeSummaryRun, defined just above


class ScopeSummary(BaseModel):
    """One entry of GET /scopes."""

    scope_id: str
    version: int = Field(ge=1)
    created_by: str
    created_at: datetime
    resolved: bool
    plan_version: int | None
    benchmark_version: int | None
    # api 1.131: optional, filled by list_scopes in one pass from the stored rows.
    name: str | None = None
    domains: list[ScopeSummaryDomain] | None = None
    contains: ScopeSummaryContains | None = None
    asset_counts: ScopeSummaryAssetCounts | None = None
    benchmark_items: int | None = Field(default=None, ge=0)
    scope_check: ScopeSummaryCheck | None = None
    latest_run: ScopeSummaryRun | None = None
    # api 1.147: the newest finished run that isn't a retest, when latest_run isn't it.
    last_result: ScopeSummaryRun | None = None
    active: ScopeSummaryActive | None = None


class ScopeVersionRef(BaseModel):
    """POST /scopes and PUT /scopes/{scope_id}: the scope version written."""

    scope_id: str
    version: int = Field(ge=1)
    # A notice per stored Genie Agent or dashboard entry removed on save, in the saved order
    notices: list[str] = Field(default_factory=list, exclude_if=lambda value: not value)


class LevelAccuracy(BaseModel):
    """api 1.61: one answer-key level's accuracy, with its interval (null when nothing was scored)."""

    model_config = ConfigDict(extra="forbid")

    level: Literal["certified", "defined", "inferred", "handoff_check", "not_scored"]
    value: float | None = Field(ge=0, le=1)
    evaluable: int = Field(ge=0)
    total: int = Field(ge=0)
    interval: WilsonInterval | None


class HeldOutScore(BaseModel):
    """api 1.61: the held-out slice, apart; too_few under evidence.min_held_out."""

    model_config = ConfigDict(extra="forbid")

    by_level: list[LevelAccuracy]
    too_few: bool


class Contaminated(BaseModel):
    """api 1.61: questions found in an asset's current context at run start, scored in no figure."""

    model_config = ConfigDict(extra="forbid")

    count: int = Field(ge=0)
    asset_refs: list[str]


class LevelScorecard(BaseModel):
    """api 1.61: GET /runs/{run_id}/scorecard/by-level."""

    run_id: str
    status: RunStatus
    ready: bool
    scope_id: str
    scope_version: int
    benchmark_version: int
    headline: HeadlineAccuracy | None
    by_level: list[LevelAccuracy]
    held_out: HeldOutScore
    contaminated: Contaminated
    route_and_relay: RouteAndRelay | None
    answer_quality: AnswerQuality | None
    safety: SafetySummary | None
    coverage: BenchmarkCoverage | None
    judge_trust: list[JudgeTrust]
    # api 1.32: the verdict recorded with the benchmark version the run asked; null when it has none.
    scope_verdict: ScopeVerdict | None = Field(
        default=None, exclude_if=lambda value: value is None)
    review: ReviewSummary


# api 1.159: the one fixed layer order of every map, top to bottom. A top-level string enum in the
# contract, mirrored as a Literal in the contract's order (the mirror tests compare the values in order).
MapLayer = Literal["domain", "sub_domain", "page", "genie_agent", "dashboard", "metric_view", "table", "view", "skill",
                   "mcp_server"]

class UpdateCheckState(BaseModel):
    """Effective daily release-check setting (spec 5.4)."""

    mode: Literal["on", "off", "ask"]
    source: Literal["install", "app", "none", "error"]
    locked: bool
    persisted: bool


class AppVersionResponse(BaseModel):
    """Installed app version, build info, and the release-check setting (spec 5.6)."""

    version: str
    commit: str | None = None
    deployed_at: str | None = None
    install_method: str | None = None
    releases_repo: str
    release_url: str | None = None
    update_check: UpdateCheckState


class UpdateCheckRequest(BaseModel):
    enabled: bool
