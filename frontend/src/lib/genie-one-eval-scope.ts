/**
 * Pure helpers for F-092's scope and plan screens (api 1.16): copy,
 * labels, the fail-closed checks that a reply belongs to what was asked for,
 * and the Generate gate. Copy follows the ux-spec (Scope picker, Plan grid) and
 * Harness/sprints/007/app-frontend/requirements.md.
 */
import { GLOSSARY, LEVEL_TERM_OF } from "@/lib/genie-one-eval-glossary"
import type {
  CostEstimate,
  EstimatedCost,
  ForecastShare,
  GenerateStarted,
  ImportedSet,
  ImportedSets,
  Plan,
  PlanCell,
  QuestionShape,
  Readiness,
  Resolution,
  RouteType,
  SavePlanRequest,
  Scope,
  ScopeAssetKind,
  ScopeAssetOption,
  ScopeAssetRef,
  ScopeCostCap,
  ScopeDefinition,
  ScopeDefinitionInput,
  ScopeDomain,
  ScopeExclude,
  ExcludableAssetKind,
  ScopeErrorCode,
  ScopeErrorResponse,
  ScopeResolveResponse,
  ScopeSummary,
  ScopeVersionRef,
  CertificationStatus,
  ExcludedReason,
  KeyStrength,
} from "@/types"
import { ApiError, scopeErrorOf } from "@/lib/api"
import { NOT_COUNTED, countOf, known, shownCount, total, unknown } from "@/lib/g1e-known"
import { assetDisplayName, domainDisplayName } from "@/lib/genie-one-eval-display"
import type { Count } from "@/lib/g1e-known"

// "version" means a scope's or a benchmark's here, never the app's build
export const SCOPES_NOT_BUILT_TEXT = "The app can't show scopes yet."
export const SCOPE_NOT_FOUND_TEXT = "This scope wasn't found."
// A scope is no place of its own; a scope screen's dead end goes back to Benchmarks.
export const BACK_TO_SCOPES_TEXT = "Back to Benchmarks"
export const NO_ASSETS_TEXT = "No assets you can pick."
// domains come from the Domains list (api 1.71), never from governed tags.
export const NO_DOMAINS_TEXT = "No domains to pick: the Domains list couldn't be read in full"
/** The Domains list answered with no domain (not unreadable): the setup words, as the frame shows. */
export const NO_DOMAINS_SETUP_TEXT = "No domains are set up yet in this workspace"
/** The summary's line for a workspace with no domains. */
export const NO_DOMAINS_SUMMARY_TEXT = "No domains: Genie One answers without domain context"
export const PICK_SOMETHING_TEXT = "Pick at least one domain or asset"
export const NOT_RESOLVED_TEXT = "Not resolved yet"
export const EMPTY_RESOLUTION_TEXT = "This scope resolves to no assets."
export const EMPTY_DEFINITION_TEXT = "This scope has nothing picked."
export const NEWER_VERSION_TEXT = "A newer version of this scope exists."

/*
 * The stale state (F-092-6, a ruling): one state for every
 * versioned boundary (scope save, resolve, plan load, brief plan, plan save,
 * estimate). A refused reply lands here, and Save, the brief, resolve and
 * Generate stay closed. The only way out is "Load the latest": a full context
 * reload (the scopes list, the scope and the plan) that drops every held
 * version and is validated exactly as a first load. A retry never re-sends a
 * write, and unsaved edits are kept on screen, never sent automatically.
 */
export const STALE_TEXT = "We couldn’t confirm the latest scope details."
export const LOAD_LATEST_TEXT = "Load the latest"
export const UNSAVED_CHANGES_HEADING = "Your unsaved changes"
export const UNSAVED_KEPT_TEXT = "They're kept here and nothing is sent. After loading the latest you can re-apply them."
export const CARRIED_TEXT = "Your unsaved changes from before the reload. Nothing has been sent."
export const REAPPLY_TEXT = "Re-apply my changes"
export const DISCARD_TEXT = "Discard them"
export const NOT_IN_LATEST_TEXT = "not in the latest version"
export const NO_METADATA_ACCESS_TEXT = "No metadata access"

/**
 * The one read model's readable set (walk W7): an asset the resolve listed ok is readable, one it listed
 * no_metadata_access isn't (scope 1.15). Every reader of "can read" takes it from the resolution's own rows, so the
 * summary's counts and the Every asset list can't disagree.
 */
export function isReadableAsset(asset: { status?: unknown }): boolean {
  return asset.status !== "no_metadata_access"
}

/**
 * N of M over the resolution's rows: N readable, M every asset the scope holds, which adds the ones the resolve
 * couldn't list (excluded, no_metadata_access) to the listed rows. FC-1 (F-147 recheck): ``unreadable`` is M minus N,
 * the listed rows isReadableAsset refuses and the excluded ones alike, so the Assets line's "N the app can't read" and
 * "The app can read N of M" are one set.
 */
export function readableCountsOf(resolution: Pick<Resolution, "assets" | "excluded">): { readable: number; total: number; unreadable: number } {
  const assets = Array.isArray(resolution.assets) ? resolution.assets : []
  const excluded = Array.isArray(resolution.excluded) ? resolution.excluded : []
  const unlisted = excluded.filter((e) => e.reason === "no_metadata_access").length
  const readable = assets.filter(isReadableAsset).length
  const total = assets.length + unlisted
  return { readable, total, unreadable: total - readable }
}
export const NOT_FORECAST_TEXT = "Not forecast yet"
export const NOT_COUNTED_TEXT = "Not counted"

export const RESOLVE_FIRST_TEXT = "Resolve the scope before planning"
export const NO_PLAN_SAVED_TEXT = "No plan saved"
export const NO_CELLS_TEXT = "This plan has no cells."
export const DEFAULT_PLAN_TEXT = "Default plan, not saved"
export const BRIEF_PLAN_TEXT = "Unsaved plan from your brief"
export const EMPTY_BRIEF_PLAN_TEXT = "Your brief gave no cells."
export const BRIEF_MAX_LENGTH = 4000
export const BRIEF_TOO_LONG_TEXT = "Briefs are 4,000 characters at most."
/**
 * ux-spec Plan grid: no certified metric views and no curated SQL. item 5 ("Most users
 * won't know what keys are here in this context or what inferred means or not scored"): plain words, no term unsaid.
 */
export const WEAK_KEYS_BANNER_TEXT =
  "Some calculations or sources may need confirmation. A certified metric view or an owner's definition can help."

/** item 5: how many assets the scope holds when the app can read none of them; null when it reads any (or unknown). */
export function unreadableAssetsOf(readiness: Pick<Readiness, "assets" | "no_metadata_access"> | null | undefined): number | null {
  if (readiness == null) return null
  const { assets, no_metadata_access: unread } = readiness
  return Number.isInteger(assets) && assets > 0 && unread === assets ? assets : null
}

/** "The app can't read this scope's 20 assets, so there are no questions to plan. Grant read access on the Access step, then come back." */
export function noReadableAssetsText(assets: number): string {
  const what = assets === 1 ? "this scope's 1 asset" : `this scope's ${assets} assets`
  return `The app can't read ${what}, so there are no questions to plan. Grant read access on the Access step, then come back.`
}
export const NO_READABLE_ASSETS_GENERATE_TEXT = "Nothing to generate: the app can't read any of this scope's assets yet."

export const NO_ESTIMATE_TEXT = "No estimate for this plan."
export const ZERO_QUESTIONS_TEXT = "This plan asks no questions."
export const GENERATE_NOT_CONFIGURED_TEXT = "Benchmark generation isn't set up in this deployment"
export const GENERATE_NOT_BUILT_TEXT = "The app can't generate benchmarks yet." // S10, as SCOPES_NOT_BUILT_TEXT
export const GENERATION_STARTED_TEXT = "Generation started"
/** api 1.17, architect's copy (requests/done/2026-11-05-architect-app-frontend-api-1-17.md). */
export const BRIEF_INVALID_TEXT = "Couldn't turn that brief into a plan. Reword it, or edit the default plan."
export const SEMANTICS_MISSING_TEXT = "Couldn't read this asset's measures and dimensions. Resolve the scope again."
/** api 1.17 generate_running: nothing was started. Two colliding starts may both be refused, so it offers a retry. */
export const GENERATE_RUNNING_TEXT =
  "Generation is already queued or running for this scope. If nothing is running, try again in a moment."
export const GENERATE_NO_RUN_ID_TEXT = "Generation was accepted but returned no run ID."
/** api 1.18 user_timezone_missing: nothing was started. */
export const USER_TIMEZONE_MISSING_TEXT =
  "This scope has no time zone to pin its relative dates, so it can't generate. Set one in the scope's Settings, or save the scope again from a browser that reports one."

/** api 1.151: resolve's two 409s, in the person's terms; nothing was read. */
export const WAREHOUSE_NOT_CONFIGURED_TEXT =
  "No SQL warehouse is set up for Genie One Eval in this deployment, so the scope can't be resolved. An admin sets one in the app's configuration."
export const USER_TOKEN_MISSING_TEXT =
  "The app couldn't read the scope as you: it isn't allowed to act on your behalf in this workspace. An admin turns on user authorization for the app."
/** api 1.153: a resolve after the save changed what the plan was checked against. */
export const PLAN_NEEDS_RECHECK_TEXT = "The scope changed since this plan was saved: check the plan again."
/** api 1.191: an older planner built the plan; saving it is the recheck. */
export const PLANNER_CHANGED_TEXT =
  "The planner changed since this plan was made, so it may miss questions today's planner asks: check the plan and save it again."

/** The words for why a plan needs a recheck (api 1.191 recheck_reason), or null when it needs none. A plan stored
 * before the reason existed reads as a scope change (api 1.153). One function for the Plan step and Settings. */
export function planRecheckText(plan: { needs_recheck?: boolean; recheck_reason?: string | null } | null | undefined): string | null {
  if (plan?.needs_recheck !== true) return null
  return plan.recheck_reason === "planner_changed" ? PLANNER_CHANGED_TEXT : PLAN_NEEDS_RECHECK_TEXT
}
/** A grant the run was asked for isn't one the scope generates now. Nothing ran. */
export const STATEMENT_NOT_GENERATED_TEXT =
  "The access changed since you read it, so these grants aren't current. Nothing ran. Read the access again."
/** api 1.201: a share is a manual step; the app never runs it, so a share's ID is refused. */
export const NOT_RUNNABLE_TEXT =
  "A Genie Agent share is a manual step, so the app didn't run it. Share the agent by hand, as the access step shows. Nothing ran."

/** Own keys only: a code like `constructor` is a code, never a label. */
function labelOf(labels: Record<string, string>, code: string): string {
  return Object.hasOwn(labels, code) ? labels[code] : code
}

/** W6 (decision 2): an asset's certification is the badge "Certified in Unity Catalog", never the answer level Certified. */
export const CERTIFICATION_LABEL: Record<CertificationStatus, string> = {
  certified: "Certified in Unity Catalog",
  deprecated: "Deprecated",
  none: "Not certified",
  // Unreadable tags: never shown as not certified (package/scope.yaml).
  unknown: "Certification unknown",
}
export const certificationText = (status: string) => labelOf(CERTIFICATION_LABEL, status)

export const EXCLUDED_REASON_LABEL: Record<ExcludedReason, string> = {
  no_metadata_access: NO_METADATA_ACCESS_TEXT,
  tags_unreadable: "Governed tags couldn't be read",
  excluded_by_user: "Excluded when choosing",
  // The tag read shows only assets the app can see, so this is never "no assets" (scope.yaml 1.20, A-04).
  no_visible_tagged_assets: "No asset the app can see carries this tag",
  // A materialized view's backing table: system-managed, never an asset (scope.yaml 1.30, a D3 choice).
  system_table: "A system-managed table, left out",
}
export const excludedReasonText = (reason: string) => labelOf(EXCLUDED_REASON_LABEL, reason)

/**
 * ADR-058's ground truth labels as the Benchmark shows them: package/benchmark.yaml
 * §1b's map, so a stored item or saved plan in ADR-044's words reads as its level, never re-graded.
 */
const KEY_STRENGTH_CODES: readonly KeyStrength[] = ["governed", "trusted", "corroborated", "routing", "draft", "certified", "defined", "inferred"]
// Derived, never written twice: the glossary's term for the strength's level, through the one old-to-new map.
export const KEY_STRENGTH_LABEL: Record<KeyStrength, string> = Object.fromEntries(KEY_STRENGTH_CODES.map((code) => {
  const key = LEVEL_TERM_OF[code] ?? code
  return [code, GLOSSARY.find((e) => e.key === key)?.term ?? code]
})) as Record<KeyStrength, string>
export const keyStrengthText = (strength: string) => labelOf(KEY_STRENGTH_LABEL, strength)

export const QUESTION_SHAPE_LABEL: Record<QuestionShape, string> = {
  aggregation: "Aggregation",
  lookup: "Lookup",
  comparison: "Comparison",
  time_filter: "Time filter",
  top_n: "Top N",
}
export const questionShapeText = (shape: string) => labelOf(QUESTION_SHAPE_LABEL, shape)

export const ROUTE_TYPE_LABEL: Record<RouteType, string> = {
  metric_view: "Metric view",
  table_sql: "Table SQL",
  agent_handoff: "Agent hand-off",
  cross_asset: "Cross-asset",
  follow_up: "Follow-up",
  persona: "Persona",
  out_of_scope: "Out of scope",
  ambiguous: "Ambiguous",
}
export const routeTypeText = (route: string) => labelOf(ROUTE_TYPE_LABEL, route)

const SCOPE_ASSET_KINDS: ReadonlySet<string> = new Set<ScopeAssetKind>(["genie_agent", "metric_view", "table", "view", "dashboard", "catalog", "schema"])
// D1 (scope 1.33): a Genie Agent or dashboard is found from the scope's tables (the reverse
// reach), never picked. scopeAssetRefOf still reads them, so a stored definition that names one loads, shows and saves.
const NOT_PICKABLE_KINDS: ReadonlySet<string> = new Set<ScopeAssetKind>(["genie_agent", "dashboard"])
const KEY_STRENGTHS: ReadonlySet<string> = new Set(Object.keys(KEY_STRENGTH_LABEL))
const QUESTION_SHAPES: ReadonlySet<string> = new Set(Object.keys(QUESTION_SHAPE_LABEL))
const ROUTE_TYPES: ReadonlySet<string> = new Set(Object.keys(ROUTE_TYPE_LABEL))

/** A cell whose shape, route type or strength the contract doesn't name is shown by its codes and can't be edited. */
export function isKnownCell(cell: Pick<PlanCell, "shape" | "route_type" | "forecast_strength">): boolean {
  return QUESTION_SHAPES.has(cell.shape) && ROUTE_TYPES.has(cell.route_type) && KEY_STRENGTHS.has(cell.forecast_strength)
}

/**
 * A picked domain (Q-01, architect 36484909, scope 1.1 and api 1.16): `domain_id`
 * is null and always sent, `tag_key` is the option's `ref`. Never a tag key in `domain_id`.
 */
export function scopeDomainOf(option: Pick<ScopeAssetOption, "ref" | "name"> & Partial<Pick<ScopeAssetOption, "subtitle">>): ScopeDomain {
  // The stored name is the one a person reads (the tag key's last segment), never a resource path.
  return { domain_id: null, tag_key: option.ref, name: domainDisplayName(option.ref, option.subtitle) }
}

/** A picked asset; null for a domain (see `scopeDomainOf`), an unknown kind or an empty ref, which can't be picked. */
export function scopeAssetRefOf(option: Pick<ScopeAssetOption, "kind" | "ref">): ScopeAssetRef | null {
  if (!SCOPE_ASSET_KINDS.has(option.kind) || option.ref === "") return null
  return { kind: option.kind as ScopeAssetKind, ref: option.ref }
}

/** An option the picker can add: a domain with a tag key, or a known asset kind with a ref. */
export function isPickable(option: Pick<ScopeAssetOption, "kind" | "ref">): boolean {
  if (option.kind === "domain") return option.ref !== ""
  if (NOT_PICKABLE_KINDS.has(option.kind)) return false // Never picked, under either lens
  return scopeAssetRefOf(option) != null
}

/**
 * D1 (scope 1.33): a Genie Agent or dashboard found from a table reads "Found from <table>" in plain words, the table
 * it was found from; null when no reason says it was found from a table.
 */
export function foundFromText(asset: { included_because?: unknown }): string | null {
  const reasons = Array.isArray(asset.included_because) ? asset.included_because : []
  const found = reasons.find((r): r is { via: string; ref: string } =>
    r != null && typeof r === "object" && (r as { via?: unknown }).via === "found_from_table"
    && typeof (r as { ref?: unknown }).ref === "string")
  return found ? `Found from ${found.ref}` : null
}

/** One key per pick, so a second pick of the same entry adds nothing. */
export const pickKey = (option: Pick<ScopeAssetOption, "kind" | "ref">) => `${option.kind}:${option.ref}`

/** One asset on a New scope screen: its key, its ref (never shown), its kind and its title when it has one. */
export interface AssetLabelInput {
  key: string
  ref: string
  kind: string | null | undefined
  title?: string | null
}

const DATA_KINDS: ReadonlySet<string> = new Set(["table", "view", "metric_view"])

/**
 * What each asset on a screen is called, by key (the display rule, `assetDisplayName`). Two data assets of one name
 * are told apart in words: the schema in parentheses, "orders (finance)"; when that schema name is shared by two
 * catalogs too, the catalog joins it, "orders (finance in main)". Nothing else is renamed.
 */
export function assetLabelsOf(items: readonly AssetLabelInput[]): Map<string, string> {
  const isData = (item: AssetLabelInput) => DATA_KINDS.has(item.kind ?? "")
  const plain = new Map(items.map((item) => [item.key, assetDisplayName(item.ref, item.kind, item.title)] as const))
  const refsByName = new Map<string, Set<string>>()
  for (const item of items) {
    if (!isData(item)) continue
    const name = plain.get(item.key)!
    refsByName.set(name, (refsByName.get(name) ?? new Set()).add(item.ref))
  }
  const labels = new Map<string, string>()
  for (const item of items) {
    const name = plain.get(item.key)!
    const parts = item.ref.split(".")
    const shared = isData(item) && (refsByName.get(name)?.size ?? 0) > 1 && parts.length === 3
    labels.set(item.key, shared ? `${name} (${parts[1]})` : name)
  }
  // A schema name that two catalogs share: the catalog joins it, so no two labels are the same.
  const refsByLabel = new Map<string, Set<string>>()
  for (const item of items) {
    const label = labels.get(item.key)!
    if (isData(item) && label !== plain.get(item.key)) refsByLabel.set(label, (refsByLabel.get(label) ?? new Set()).add(item.ref))
  }
  for (const item of items) {
    const label = labels.get(item.key)!
    const parts = item.ref.split(".")
    if (isData(item) && (refsByLabel.get(label)?.size ?? 0) > 1 && parts.length === 3) {
      labels.set(item.key, `${plain.get(item.key)} (${parts[1]} in ${parts[0]})`)
    }
  }
  return labels
}

/** The kinds a picked catalog or schema reaches, so the kinds the tree can leave out of one (api 1.42 `excludes`). */
const EXCLUDABLE_KINDS: ReadonlySet<string> = new Set<ExcludableAssetKind>(["metric_view", "table", "view"])

/** A data asset the tree can leave out of a picked catalog or schema; null for any other kind or an empty ref. */
export function scopeExcludeOf(option: Pick<ScopeAssetOption, "kind" | "ref">): ScopeExclude | null {
  if (!EXCLUDABLE_KINDS.has(option.kind) || typeof option.ref !== "string" || option.ref === "") return null
  return { kind: option.kind as ExcludableAssetKind, ref: option.ref }
}

/** A definition's stored `excludes` the screen can show; an entry of another kind is dropped (absent before 1.42). */
export function excludesOf(definition: { excludes?: unknown } | null | undefined): ScopeExclude[] {
  const list = definition?.excludes
  if (!Array.isArray(list)) return []
  return list.flatMap((entry) => {
    if (entry == null || typeof entry !== "object") return []
    const { kind, ref } = entry as Record<string, unknown>
    const exclude = typeof kind === "string" && typeof ref === "string" ? scopeExcludeOf({ kind: kind as ScopeAssetOption["kind"], ref }) : null
    return exclude ? [exclude] : []
  })
}

/** 1.40: an option marked deprecated (`system.certification_status` or a `certified` tag, deprecated winning). */
export function isDeprecated(option: { certification?: unknown }): boolean {
  const cert = option.certification
  return cert != null && typeof cert === "object" && (cert as { status?: unknown }).status === "deprecated"
}

/** A metric view certified (api 1.40); any other option, or one whose certification is unread, is not. */
export function isCertifiedMetricView(option: { kind?: unknown; certification?: unknown }): boolean {
  const cert = option.certification
  return option.kind === "metric_view" && cert != null && typeof cert === "object" && (cert as { status?: unknown }).status === "certified"
}

/** A deprecated asset to leave out after resolving, with the picked catalogs or schemas (pick keys) it came through. */
export interface DeprecatedLeftOut {
  exclude: ScopeExclude
  holders: string[]
}

/**
 * Daily item 26: the deprecated assets a resolution included only through catalogs or schemas picked in this edit
 * (`newContainers`, pick keys), so the tree may never have shown them. An asset also reached another way (picked,
 * a domain, a Genie Agent, a stored catalog or schema) stays in, and so does one in `keep` (checked again).
 */
export function deprecatedToLeaveOut(resolution: Resolution, newContainers: ReadonlySet<string>, keep: ReadonlySet<string>): DeprecatedLeftOut[] {
  if (newContainers.size === 0 || !Array.isArray(resolution.assets)) return []
  return resolution.assets.flatMap((asset) => {
    const exclude = isDeprecated(asset) ? scopeExcludeOf(asset) : null
    if (exclude == null || keep.has(pickKey(exclude)) || !Array.isArray(asset.included_because) || asset.included_because.length === 0) return []
    const holders = asset.included_because.map((why) => (why.via === "catalog" || why.via === "schema" ? pickKey({ kind: why.via, ref: why.ref }) : null))
    if (holders.some((h) => h == null || !newContainers.has(h))) return []
    return [{ exclude, holders: [...new Set(holders as string[])] }]
  })
}

/** A new scope's name from its picks until one is typed: their names joined with " + " (the prototype's "Finance + Sales"). */
export function nameFromPicks(names: readonly string[]): string {
  return names.map((n) => n.trim()).filter((n) => n !== "").join(" + ")
}

export const SCOPE_ID_PATTERN = /^[a-z0-9][a-z0-9_-]{0,63}$/
const SCOPE_ID_RESERVED_SUFFIX = /[_-]{2}(v[0-9a-f]{8}|b[0-9]+$)/

/** A scope slug from a name: lower case, runs of other characters as one "-", at most 64 characters. */
export function scopeIdFrom(name: string): string {
  return name.toLowerCase().replace(/[^a-z0-9_-]+/g, "-").replace(/^[-_]+|[-]+$/g, "").slice(0, 64)
}

/**
 * Walk W14: `name` when no listed scope has its ID, else the first of "name 2", "name 3", … whose ID is free and usable.
 * `name` itself when none is found (the create's 409 then says the name is taken).
 */
export function freeScopeName(name: string, taken: ReadonlySet<string>): string {
  const trimmed = name.trim()
  if (trimmed === "" || !taken.has(scopeIdFrom(trimmed))) return name
  for (let n = 2; n < 100; n++) {
    const suffix = ` ${n}`
    // Keep the number inside the ID's 64 characters, so a long name still gets a different ID.
    const candidate = `${scopeIdFrom(trimmed).length + suffix.length > 64 ? trimmed.slice(0, Math.max(1, 64 - suffix.length)).trim() : trimmed}${suffix}`
    const id = scopeIdFrom(candidate)
    if (!taken.has(id) && scopeIdProblem(id) == null) return candidate
  }
  return name
}

/** Walk W14: the hint under a new scope's name whose ID is taken, naming a free one. */
export const nameTakenText = (free: string) => `A scope with this name already exists. “${free}” is free.`
export const USE_FREE_NAME_LABEL = "Use it"
/** Walk W14: after a refused create, a name read from the picks moves to a free one. */
export const renamedToFreeText = (free: string) => `The name is now “${free}”. Save again to use it.`

/** Why a scope ID can't be used, or null: the contract's pattern, its reserved suffixes and `assets`. */
export function scopeIdProblem(scopeId: string): string | null {
  if (scopeId === "") return "Use a name with a letter or digit"
  if (!SCOPE_ID_PATTERN.test(scopeId)) return "Use lower-case letters, digits, - and _, starting with a letter or digit, at most 64 characters"
  if (SCOPE_ID_RESERVED_SUFFIX.test(scopeId)) return "A scope ID can't end like a version (--v<8 hex> or --b<number>)"
  if (scopeId === "assets") return "assets is reserved"
  return null
}

const isCount = (value: unknown): value is number => typeof value === "number" && Number.isSafeInteger(value) && value >= 0

/** "60% (Proposed)"; a null share is "Not forecast yet", never 0%. */
export function forecastShareText(share: ForecastShare | null | undefined): string {
  if (share == null || typeof share.value !== "number" || !Number.isFinite(share.value)) return NOT_FORECAST_TEXT
  return `${Math.round(share.value * 100)}% (Proposed)`
}

/** A readiness count: shown only when it is a count, so a missing one never reads 0. */
export function countText(value: number | null | undefined, missing: string = NOT_COUNTED_TEXT): string {
  return shownCount(countOf(value), missing)
}

/** ux-spec Plan grid banner: no certified metric views and no curated SQL; never without readiness. */
export function showWeakKeysBanner(readiness: Pick<Readiness, "certified_metric_views" | "curated_sql"> | null | undefined): boolean {
  return readiness != null && readiness.certified_metric_views === 0 && readiness.curated_sql === 0
}

export function scopeTooLargeText(count: number, cap: number): string {
  return `${count} assets: narrow it to ${cap} or fewer. Try a sub-domain.`
}

/** Kinds that each resolve to a single asset, so a pick counts as one in the pre-resolve estimate. */
const DATA_ASSET_KINDS: ReadonlySet<string> = new Set(["table", "view", "metric_view"])

/**
 * The pre-resolve asset estimate: a catalog or schema contributes
 * its `child_count`, a table, view or metric view counts as one; domains, agents and
 * dashboards resolve to an unknown number, so they're left out. It over-counts
 * (exclusions drop assets at resolve), so it only ever *informs* — the authoritative
 * block stays resolve's `scope_too_large`.
 */
export function capEstimateOf(picks: readonly { kind: string; childCount?: number | null }[]): number {
  let n = 0
  for (const pick of picks) {
    if (pick.kind === "catalog" || pick.kind === "schema") {
      if (typeof pick.childCount === "number" && Number.isFinite(pick.childCount) && pick.childCount >= 0) n += pick.childCount
    } else if (DATA_ASSET_KINDS.has(pick.kind)) {
      n += 1
    }
  }
  return n
}

/** The pre-resolve cap nudge: inform-only. It never blocks — resolve's `scope_too_large` does. */
export function scopeCapHintText(estimate: number, cap: number): string {
  return `About ${estimate} assets before exclusions, over this scope's cap of ${cap}. Resolving checks the real count; narrow it if you can.`
}

/** The over-cap line from an estimate or the 409's fields, naming only the limits that are set. */
export function overCapText(asks: number | null | undefined, modelCalls: number | null | undefined, cap: ScopeCostCap | null | undefined): string {
  const parts: string[] = []
  if (isCount(asks) && cap != null && isCount(cap.asks)) parts.push(`${asks} asks of ${cap.asks}`)
  if (isCount(modelCalls) && cap != null && isCount(cap.model_calls)) parts.push(`${modelCalls} model calls of ${cap.model_calls}`)
  return parts.length ? `This plan is over the scope's cost cap: ${parts.join(", ")}` : "This plan is over the scope's cost cap."
}

/** The estimate's cost, always labelled Proposed; an unpriced one never reads 0. */
export function estimatedCostText(cost: EstimatedCost | null | undefined): string {
  if (cost == null || typeof cost.amount !== "number" || !Number.isFinite(cost.amount)) return "No price yet (Proposed)"
  return `${cost.amount}${cost.unit ? ` ${cost.unit}` : ""} (Proposed)`
}

/** The estimate's minutes, each part null with no history to go by. */
export interface EstimatedMinutes {
  generate: number | null
  run: number | null
}

/**
 * `CostEstimate.estimated_minutes` (generate and run, from history across scopes, 2026-11-15 01:10),
 * the one reader for the Plan step, the Run step and Results. Read as unknown: an estimate without it, or a part
 * that isn't a number of minutes, is a part not known.
 */
export function estimatedMinutesOf(estimate: CostEstimate | null | undefined): EstimatedMinutes {
  const raw = estimate == null ? null : (estimate as unknown as { estimated_minutes?: unknown }).estimated_minutes
  const part = (value: unknown) => (typeof value === "number" && Number.isFinite(value) && value >= 0 ? value : null)
  if (raw == null || typeof raw !== "object") return { generate: null, run: null }
  const parts = raw as Record<string, unknown>
  return { generate: part(parts.generate), run: part(parts.run) }
}

const wholeMinutes = (minutes: number) => Math.max(1, Math.round(minutes))
export const NO_TIME_TEXT = "no time yet"
export const NO_TIME_HOW_TEXT = "No time yet: it's estimated from earlier generations and runs."

/** One part of an estimate's time as the Plan line reads it: "about N min", or null when that part isn't known. */
export function minutesPhraseOf(minutes: number | null): string | null {
  return minutes == null ? null : `about ${wholeMinutes(minutes)} min`
}

/** The Plan step's time, generation and the run together: shown only when both are known, so it never understates. */
export function planTimeText(minutes: EstimatedMinutes): string {
  if (minutes.generate == null || minutes.run == null) return NO_TIME_TEXT
  return `about ${wholeMinutes(minutes.generate) + wholeMinutes(minutes.run)} min`
}

/** "How this is estimated": each part that's known. */
export function planTimeSplitText(minutes: EstimatedMinutes): string {
  const parts = [
    ...(minutes.generate == null ? [] : [`about ${wholeMinutes(minutes.generate)} min to generate`]),
    ...(minutes.run == null ? [] : [`about ${wholeMinutes(minutes.run)} min to run`]),
  ]
  return parts.length === 0 ? NO_TIME_HOW_TEXT : parts.join(" · ")
}

/** The Run step's and an empty Results screen's time, the run only: "About r min.", or null when it isn't known. */
export function runTimeText(minutes: EstimatedMinutes): string | null {
  return minutes.run == null ? null : `About ${wholeMinutes(minutes.run)} min.`
}

/** Frame 03-overview norun's sentence, before the run's time. */
export function noRunStartedText(scopeName: string): string {
  return `Run the benchmark to see how Genie One answers in ${scopeName}.`
}

/** The estimate's model call kinds (scope.yaml `cost_estimate.model_calls`), in the order they are shown. */
export const MODEL_CALL_KIND_IDS = ["planning", "phrasing", "corroboration", "round_trip", "quality", "repair", "rubric"] as const

/** All model calls of an estimate; unknown when any kind is missing or isn't a count (fail closed). */
export function modelCallTotal(estimate: Pick<CostEstimate, "model_calls">): Count {
  // Read as unknown: the body is the server's, whatever the type says.
  const calls = estimate.model_calls as unknown as Record<string, unknown> | null | undefined
  if (calls == null || typeof calls !== "object") return unknown(NOT_COUNTED)
  const sum = total(MODEL_CALL_KIND_IDS.map((kind) => countOf(calls[kind])))
  return sum.kind === "known" ? countOf(sum.value) : sum
}

/**
 * A scope route error's copy, from its code and typed fields only; an
 * unknown or missing code is the screen's `fallback`, never the raw detail.
 */
export function scopeErrorText(error: ScopeErrorResponse | null, fallback: string): string {
  if (error == null) return fallback
  switch (error.code) {
    case "scope_empty": return PICK_SOMETHING_TEXT
    case "scope_id_reserved": return "assets is reserved; choose another scope ID"
    case "scope_exists": return "A scope with this name already exists."
    case "scope_too_large": return isCount(error.count) && isCount(error.cap) ? scopeTooLargeText(error.count, error.cap) : fallback
    case "scope_not_resolved": return RESOLVE_FIRST_TEXT
    case "asset_outside_scope": return error.asset ? `${error.asset} isn't in this scope.` : fallback
    case "filtered_dimension_grouped": return error.cell_id ? `Cell ${error.cell_id} groups by a dimension it also filters on.` : fallback
    case "over_cost_cap": return overCapText(error.asks, error.model_calls, error.cost_cap)
    case "generate_not_configured": return GENERATE_NOT_CONFIGURED_TEXT
    case "domain_outside_scope": return error.field ? `${error.field} isn't one of this scope's domains.` : fallback
    case "brief_invalid": return BRIEF_INVALID_TEXT
    // The asset leads, so "this asset" names one; without it the sentence still says what to do.
    // Never a Genie Agent (scope.yaml semantics_missing), so the ref's last part is its name; the ref never shows.
    case "semantics_missing": return error.asset ? `${assetDisplayName(error.asset, "table")}: ${SEMANTICS_MISSING_TEXT}` : SEMANTICS_MISSING_TEXT
    case "cell_id_invalid": return error.cell_id ? `Cell ${error.cell_id} has a stale or repeated ID, so the plan wasn't saved.` : fallback
    case "generate_running": return GENERATE_RUNNING_TEXT
    case "user_timezone_missing": return USER_TIMEZONE_MISSING_TEXT
    case "warehouse_not_configured": return WAREHOUSE_NOT_CONFIGURED_TEXT
    case "user_token_missing": return USER_TOKEN_MISSING_TEXT
    case "plan_needs_recheck": return PLAN_NEEDS_RECHECK_TEXT
    case "statement_not_generated": return STATEMENT_NOT_GENERATED_TEXT
    case "not_runnable": return NOT_RUNNABLE_TEXT
    default: return fallback
  }
}

/** The scope routes whose 409 or 422 carries a code, by their api operationId. */
export type ScopeRoute = "createScope" | "saveScope" | "resolveScope" | "getScopePlan" | "saveScopePlan" | "planFromBrief" | "getScopeEstimate" | "startGenerate"

/**
 * The allow-list: the codes api 1.18 documents for each route
 * and status. Only these get their own copy on that route; any other code, a
 * known one included, is the screen's generic failure. A test reads the same
 * lists out of the contract file.
 */
export const ROUTE_ERROR_CODES: Record<ScopeRoute, { 409?: readonly ScopeErrorCode[]; 422?: readonly ScopeErrorCode[] }> = {
  createScope: { 409: ["scope_exists"], 422: ["scope_empty", "scope_id_reserved"] },
  saveScope: { 422: ["scope_empty"] },
  // api 1.151: resolve's missing warehouse and missing user token.
  // api 1.153: a resolve is refused while a generate run reads the version's resolution.
  resolveScope: { 409: ["warehouse_not_configured", "user_token_missing", "generate_running"], 422: ["scope_too_large"] },
  // api 1.17: semantics_missing on the plan read's and the brief's 409, brief_invalid on the brief's 422,
  // cell_id_invalid on a plan save's 422, generate_running on generate's 409; api 1.18:
  // user_timezone_missing on generate's 422. A failed brief call (brief_call_failed) is a 502 with
  // no code: the Upstream state, never on a list. api 1.55: semantics_missing on the save's, the
  // estimate's and generate's 409, since each reads the semantics live.
  getScopePlan: { 409: ["scope_not_resolved", "semantics_missing"] },
  // api 1.153: a plan save waits for a live generate run; a plan a resolve changed under isn't
  // generated from until it's saved again.
  saveScopePlan: { 409: ["scope_not_resolved", "semantics_missing", "generate_running"], 422: ["asset_outside_scope", "filtered_dimension_grouped", "cell_id_invalid"] },
  planFromBrief: { 409: ["scope_not_resolved", "semantics_missing"], 422: ["asset_outside_scope", "brief_invalid"] },
  getScopeEstimate: { 409: ["semantics_missing"] },
  startGenerate: { 409: ["over_cost_cap", "generate_not_configured", "generate_running", "semantics_missing", "plan_needs_recheck"], 422: ["user_timezone_missing"] },
}

/** A route's 409 or 422, read only when its code is on that route's allow-list for that status; else null. */
export function routeErrorOf(error: unknown, route: ScopeRoute): ScopeErrorResponse | null {
  const read = scopeErrorOf(error)
  if (read == null || !(error instanceof ApiError)) return null
  const allowed = error.status === 409 ? ROUTE_ERROR_CODES[route][409] : error.status === 422 ? ROUTE_ERROR_CODES[route][422] : undefined
  return allowed?.includes(read.code) ? read : null
}

/**
 * The brief's length, on verified evidence only: FastAPI's 422 for the body's
 * `brief`, of type `string_too_long`. A 422 with any other body is not a length
 * error, whatever it says.
 */
export function isBriefTooLong(error: unknown): boolean {
  if (!(error instanceof ApiError) || error.status !== 422) return false
  const body = error.body
  const detail = body != null && typeof body === "object" && !Array.isArray(body) ? (body as Record<string, unknown>).detail : null
  if (!Array.isArray(detail)) return false
  return detail.some((item) => {
    if (item == null || typeof item !== "object") return false
    const { loc, type } = item as Record<string, unknown>
    return type === "string_too_long" && Array.isArray(loc) && loc.length === 2 && loc[0] === "body" && loc[1] === "brief"
  })
}

// ----- Fail closed: a reply renders only when it is for what was asked. -----

/** A `GET /scopes` row that can be opened. */
export function isScopeSummaryRow(row: unknown): row is ScopeSummary {
  if (row == null || typeof row !== "object") return false
  const r = row as Record<string, unknown>
  return typeof r.scope_id === "string" && r.scope_id !== "" && isCount(r.version) && r.version >= 1
    && (r.plan_version === null || isCount(r.plan_version))
}

/*
 * The one response-adoption rule. A reply is
 * adopted only when every identity it carries (scope_id, the scope version,
 * definition.version, plan_version) and every field the client sent come back
 * exactly as expected; anything else is refused whole, and the screen shows its
 * failure state. Identities are never "at least" or "above": a write that stores
 * a new version must answer with exactly the next one (create 1, save the shown
 * version + 1), and a resolve or a plan save, which write no version (lane M24j,
 * a Q25 and its follow-up), exactly the version they wrote on (a plan
 * save with the scope's next plan_version). Each `adopt…` below states its expectation as
 * values and compares through `same`.
 */

/** Deep equality of JSON values: same type, same array order, same key set. */
export function same(a: unknown, b: unknown): boolean {
  if (a === b) return true
  if (a == null || b == null || typeof a !== "object" || typeof b !== "object") return false
  if (Array.isArray(a) !== Array.isArray(b)) return false
  if (Array.isArray(a)) return a.length === (b as unknown[]).length && a.every((v, i) => same(v, (b as unknown[])[i]))
  const ka = Object.keys(a)
  const kb = Object.keys(b)
  return ka.length === kb.length && ka.every((k) => Object.hasOwn(b, k) && same((a as Record<string, unknown>)[k], (b as Record<string, unknown>)[k]))
}

/** Every key of `expected` is present in `actual` with exactly that value. */
export function matches(actual: unknown, expected: Record<string, unknown>): boolean {
  if (actual == null || typeof actual !== "object") return false
  return Object.entries(expected).every(([k, v]) => Object.hasOwn(actual, k) && same((actual as Record<string, unknown>)[k], v))
}

const isVersion = (value: unknown): value is number => isCount(value) && value >= 1

/** A create or save reply: this scope, at exactly `version` (1 for a create, the shown version + 1 for a save). */
export function adoptVersionRef(ref: ScopeVersionRef | null | undefined, scopeId: string, version: number): boolean {
  return matches(ref, { scope_id: scopeId, version })
}

/** A stored resolution and readiness of this scope version, or neither: never one without the other. */
function resolvedAt(scopeId: string, version: number, resolution: unknown, readiness: unknown): boolean {
  if (resolution == null && readiness == null) return true
  return matches(resolution, { scope_id: scopeId, scope_version: version, error: null })
    && matches(readiness, { scope_id: scopeId, scope_version: version })
}

/**
 * `GET /scopes/{scope_id}`: this scope, its definition stored as the same scope
 * and version, and its resolution, readiness and plan each of that version.
 * `version` pins it when the caller knows which version it asked for.
 */
export function adoptScope(scope: Scope | null | undefined, scopeId: string, version?: number): boolean {
  if (scope == null || scope.scope_id !== scopeId || !isVersion(scope.version)) return false
  if (version !== undefined && scope.version !== version) return false
  if (!matches(scope.definition, { scope_id: scopeId, version: scope.version })) return false
  if (!resolvedAt(scopeId, scope.version, scope.resolution, scope.readiness)) return false
  return scope.plan == null || (matches(scope.plan, { scope_id: scopeId, scope_version: scope.version }) && isVersion(scope.plan.plan_version))
}

/**
 * A resolve reply: stored on exactly `version`, the version it resolved (a resolve writes
 * no version), with its resolution and readiness of that version.
 */
export function adoptResolve(reply: ScopeResolveResponse | null | undefined, scopeId: string, version: number): boolean {
  return matches(reply, { scope_id: scopeId, version }) && reply!.resolution != null && reply!.readiness != null
    && resolvedAt(scopeId, version, reply!.resolution, reply!.readiness)
}

const isPlanShape = (plan: Plan | null | undefined): plan is Plan => plan != null && Array.isArray(plan.cells) && Array.isArray(plan.rubric_items)

/**
 * `GET /plan`: this scope version's plan. `planVersion` is what the scope says
 * was saved with that version (`Scope.plan`), or null, and then the reply is the
 * unsaved default plan.
 */
export function adoptLoadedPlan(plan: Plan | null | undefined, scopeId: string, scopeVersion: number, planVersion: number | null): boolean {
  if (!isPlanShape(plan) || !matches(plan, { scope_id: scopeId, scope_version: scopeVersion, plan_version: planVersion })) return false
  return planVersion !== null || plan.source === "default"
}

/** `POST /plan/brief`: an unsaved plan from exactly the brief sent, on the scope version shown. */
export function adoptBriefPlan(plan: Plan | null | undefined, scopeId: string, scopeVersion: number, brief: string): boolean {
  return isPlanShape(plan) && matches(plan, { scope_id: scopeId, scope_version: scopeVersion, plan_version: null, source: "brief", brief })
}

/** Cells compared whole, by identity: the same cell_ids, each with exactly the fields sent. */
export function sameCells(got: readonly PlanCell[] | null | undefined, sent: readonly PlanCell[]): boolean {
  if (!Array.isArray(got) || got.length !== sent.length) return false
  const byId = new Map<unknown, PlanCell>()
  for (const cell of got) {
    if (cell == null || byId.has(cell.cell_id)) return false
    byId.set(cell.cell_id, cell)
  }
  return sent.every((cell) => byId.has(cell.cell_id) && same(byId.get(cell.cell_id), cell))
}

export interface PlanSaveExpectation {
  scopeId: string
  /** The scope version the plan was edited on; the saved plan is stored as exactly the next one. */
  scopeVersion: number
  /** The scope's next plan_version: its last saved one + 1, or 1 with none. */
  planVersion: number
  request: SavePlanRequest
}

/** A plan's imported sets, one per kind (api 1.43): absent, null, or a set under the other kind is none. */
export function importedSetsOf(sets: ImportedSets | null | undefined): ImportedSets {
  const one = (kind: ImportedSet["kind"]) => {
    const set = sets?.[kind]
    return set != null && typeof set === "object" && set.kind === kind ? set : null
  }
  return { target: one("target"), must_never_break: one("must_never_break") }
}

/** What a plan save sends: the sets, or null when the plan holds neither. */
export function importedSetsToSend(sets: ImportedSets): ImportedSets | null {
  return sets.target == null && sets.must_never_break == null ? null : sets
}

/**
 * `PUT /plan`: the plan as sent, stored on the shown scope version itself (lane M24j follow-up, api 1.153: a plan save
 * writes no version) with the next plan_version, and checked: a just-saved plan never needs a recheck.
 */
export function adoptSavedPlan(plan: Plan | null | undefined, expected: PlanSaveExpectation): boolean {
  const { scopeId, scopeVersion, planVersion, request } = expected
  return isPlanShape(plan) && plan.needs_recheck !== true
    && matches(plan, {
      scope_id: scopeId, scope_version: scopeVersion, plan_version: planVersion,
      source: request.source, brief: request.brief ?? null, rubric_items: request.rubric_items ?? [],
    })
    && sameCells(plan.cells, request.cells)
    // Stored as sent: absent or null is none, and anything held is exactly the sets sent.
    && same(plan.imported_sets ?? null, request.imported_sets ?? null)
}

/** The whole selection: one bad target invalidates the sum. An empty plan is known empty. */
export function planTotalOf(cells: readonly PlanCell[]): number | null {
  if (!Array.isArray(cells)) return null
  const sum = cells.length === 0 ? known(0) : total(cells.map((cell) => countOf(cell?.target_count)))
  return sum.kind === "known" && Number.isSafeInteger(sum.value) ? sum.value : null
}

type EstimatedPlan = Pick<Plan, "scope_id" | "scope_version" | "plan_version" | "cells" | "rubric_items">

/**
 * scope.yaml cost_estimate: all cell targets (including Also), not the separate imported sets.
 * Registered personas come from the estimate, not the scope definition. The server owns pricing and caps.
 */
export function adoptEstimate(estimate: CostEstimate | null | undefined, plan: EstimatedPlan): boolean {
  const { scope_id, scope_version, plan_version, cells } = plan
  if (estimate == null || typeof scope_id !== "string" || !scope_id.trim() || !isVersion(scope_version) || !isVersion(plan_version)
    || !matches(estimate, { scope_id, scope_version, plan_version })) return false
  const { questions, repeats, personas, asks } = estimate
  return isCount(questions) && questions === planTotalOf(cells)
    && isCount(repeats) && repeats >= 1 && isCount(personas) && isCount(asks)
    && asks === questions * repeats * (1 + personas)
    // The generator's estimate includes one check per saved criterion for every ask.
    && Array.isArray(plan.rubric_items) && isCount(estimate.model_calls?.rubric)
    && estimate.model_calls.rubric === asks * plan.rubric_items.length
    && typeof estimate.over_cap === "boolean" && modelCallTotal(estimate).kind === "known"
}

/** The ScopeDefinitionInput fields (api 1.16): what a save sends, all of them, from the loaded definition. */
export const SCOPE_INPUT_KEYS = ["name", "domains", "assets", "excludes", "personas", "owners", "rubric_items", "user_timezone", "asset_cap", "cost_cap"] as const
/** The fields the backend sets on a stored definition; a save never sends them. */
export const SCOPE_SERVER_KEYS = ["schema_version", "scope_id", "version", "created_by", "created_at"] as const

/**
 * The body that saves an existing scope: every input field of
 * the loaded definition, with only this screen's fields replaced and nothing
 * the server owns. A field missing from the loaded definition is left out, so
 * the server keeps its own default rather than getting a guess.
 */
export function scopeInputFrom(definition: ScopeDefinition, screen: Pick<ScopeDefinitionInput, "domains" | "assets" | "excludes">): ScopeDefinitionInput {
  const input: Record<string, unknown> = {}
  for (const key of SCOPE_INPUT_KEYS) if (Object.hasOwn(definition, key)) input[key] = definition[key]
  return { ...input, domains: screen.domains, assets: screen.assets, ...(screen.excludes !== undefined ? { excludes: screen.excludes } : {}) } as ScopeDefinitionInput
}

/**
 * A new scope's `user_timezone`: the browser's IANA zone, or null when it reports none. Generate
 * refuses a scope without one (api 1.18 `user_timezone_missing`); an existing scope's is never replaced, and one
 * saved without any takes it on its next save, or in Settings (pre-walk review 2 A21).
 */
export function browserTimeZone(): string | null {
  try {
    const zone = Intl.DateTimeFormat().resolvedOptions().timeZone
    return typeof zone === "string" && zone !== "" ? zone : null
  } catch {
    return null
  }
}

/** A 202 that names its generate run. */
export function isGenerateStarted(reply: GenerateStarted | null | undefined): boolean {
  return reply != null && typeof reply.generate_run_id === "string" && reply.generate_run_id !== ""
}

export interface GenerateGate {
  /** The plan on screen: only a saved one (with a plan_version) can generate. */
  plan: EstimatedPlan | null
  /** The estimate loaded for it, already checked with `adoptEstimate`, or null. */
  estimate: CostEstimate | null
  /** A reply this screen refused (the adoption rule): nothing generates until the plan is read again. */
  rejected: boolean
  /** Unsaved edits in the grid. */
  dirty: boolean
  /** A save, estimate or generate request in flight. */
  busy: boolean
  /** A 409 over_cost_cap from generate for this plan version. */
  refusedOverCap: boolean
  /** A generate already accepted for this plan version: a second press would start a second run. */
  started: boolean
}

/**
 * **Generate** is enabled only for the shown saved plan's own estimate, with
 * over_cap exactly false and questions to ask, no unsaved edits, nothing in
 * flight, no over-cap refusal for this version, no generate already accepted
 * for it, and no refused reply on screen.
 */
export function canGenerate(gate: GenerateGate): boolean {
  const { plan, estimate, dirty, busy, refusedOverCap, started, rejected } = gate
  if (plan == null || plan.plan_version == null || estimate == null || dirty || busy || refusedOverCap || started || rejected) return false
  if (!adoptEstimate(estimate, plan)) return false
  return estimate.over_cap === false && estimate.questions > 0
}
