/**
 * W-05's own copy and error sorting: only what `lib/genie-one-eval-scope.ts`
 * doesn't hold (each screen's "Couldn't … ." and the asset kind labels).
 * Kept out of the component files so react-refresh sees components only.
 */
import { ApiError } from "@/lib/api"
import { formatRelative } from "@/lib/genie-one-eval"
import { grantWhatText, grantWhoText } from "@/lib/genie-one-eval-scope-assets"
import type { ScopeAssetOptionKind, ScopeCheck } from "@/types"

export const ASSETS_LOAD_ERROR_TEXT = "Couldn't list assets."
export const SCOPE_LOAD_ERROR_TEXT = "Couldn't load the scope."
export const SCOPE_SAVE_ERROR_TEXT = "Couldn't save the scope."
export const SCOPE_RESOLVE_ERROR_TEXT = "Couldn't check the saved data."
/** The feature flag off; inside the page a scope route's 404 is NOT_CONFIGURED_TEXT instead (the gate showed the page). */
export const EVAL_NOT_AVAILABLE_TEXT = "Genie One Eval isn't available"
/**
 * Lane Q27e (the scope routes' 404 on a page the gate already showed, an install with no catalog
 * for Genie One Eval to keep scopes in (genie_one_eval_settings: the catalog is GSO_CATALOG; G1E_SCHEMA defaults).
 */
export const NOT_CONFIGURED_TEXT =
  "This install has no catalog for Genie One Eval to keep scopes in. An admin sets GSO_CATALOG (the Auto-Optimize catalog) in the app's configuration, and G1E_SCHEMA if the schema isn't genie_one_eval, then redeploys the app."
export const RESOLVED_TEXT = "Resolved"

/** `GET /scopes/assets`'s default page (api 1.16). */
export const ASSET_PAGE_LIMIT = 100
export const SEARCH_DEBOUNCE_MS = 250

export const fullPageText = (limit: number) => `Showing the first ${limit}; search to narrow`
/** Walk W15: a branch cut at the page limit; "of N" when the parent's count says how many there are. */
export const pageFullText = (limit: number, total: number | null = null) =>
  total != null && total > limit ? `Showing the first ${limit} of ${total}; search to find the rest` : fullPageText(limit)
export const nothingMatchesText = (q: string) => `Nothing matches ${q}.`
export const planVersionText = (planVersion: number) => `Plan v${planVersion}`
export const versionText = (version: number) => `Version ${version}`

/** "Your scope" (UX-v2-11.4): counting reads this, never 0. */
export const COUNTING_TEXT = "Counting…"
export const NO_ROUTES_TEXT = "None"
export const YOUR_SCOPE_HEADING = "Your scope"
export const SAVE_AND_CHECK_TEXT = "Save and check data"
export const SAVE_AND_CHECK_HELP = "Saves your selection and checks what’s available without generating questions or starting a run."
export const SCOPE_KEEP_EDITS_TEXT = "Loading the latest version keeps your edits here. It won’t save anything."
export const SCOPE_REAPPLY_TEXT = "Compare your edits with the latest version below. Re-apply or discard them before continuing. Re-applying doesn’t save."
export const EMPTY_SELECTION_HELP = "Search or browse to select a table, view or domain. You can also select a whole catalog or schema."
export const GENERATION_BLOCKED_TEXT = "Generation blocked: the app can't read the selected data"
export const ACCESS_UNAVAILABLE_TEXT = "Couldn’t check access"
/** The rename affordance on a saved scope's header (UX-v2-11.4, "✎ Name"). */
export const RENAME_LABEL = "✎ Name"
export const RENAME_CANCEL_LABEL = "Cancel rename"
/** A saved scope's name can't be blanked; Save stays closed with this beside it. */
export const NAME_BLANK_TEXT = "Give the scope a name."
/** a stored pick this version can't send (an unknown kind) blocks Save, and says so. */
export const UNSENDABLE_PICK_TEXT = "One pick can't be saved by this version: remove it to save the scope."

/*
 * The browse tree (UX-v2-11.2): the picker has a flat List and a
 * nested Tree that coexist. The Tree lazily expands catalog › schema › asset over
 * api 1.36's `under` filter, with a checkbox, child_count and use_30d per node.
 * Two lenses: Catalog, and Domain once a domain is listed.
 */
export const LIST_VIEW_LABEL = "List"
export const TREE_VIEW_LABEL = "Tree"
export const LENS_CATALOG_LABEL = "Catalog"
export const LENS_DOMAIN_LABEL = "Domain"
/**
 * The wizard's View by note while the domain list can't be read; its one home (smoke C2). Walk W19:
 * it says why, and where the grant is.
 */
export const LENS_DOMAIN_LATER_TEXT = "The app can't read Domains yet, so this shows catalogs. Setup and access shows the grant."
export const OPEN_SETUP_LABEL = "Open Setup and access"
/*
 * The Domain lens (22.10; api 1.69): domain › sub-domain › asset over `under=domain:<tag_key>`, the
 * prototype's words. A domain named only by governed tags says so; a Genie Agent is a route, never picked or scored on
 * its own; a Page is only seen in runs (no Pages list is readable).
 */
export const DOMAIN_UNDER_PREFIX = "domain:"
export const ROUTE_ONLY_TEXT = "route only"
export const SEEN_IN_RUNS_TEXT = "seen in runs"
/** The By domain lens's search box, which matches a domain or sub-domain by name, path or subtitle. */
export const DOMAIN_SEARCH_LABEL = "Search domains"
/** A domain's long description, collapsed under its row. */
export const DOMAIN_DESCRIPTION_LABEL = "About this domain"
/** A node whose children couldn't be read says so under itself with Try again (the list's per-kind rule, never an empty branch). */
export const TREE_NODE_LOAD_ERROR_TEXT = "Couldn't load these."
/** A node that expands to nothing you can pick. */
export const TREE_NO_CHILDREN_TEXT = "Nothing to pick here."
/** A deprecated asset, left out of a picked catalog or schema by default. */
export const DEPRECATED_TEXT = "⚠ Deprecated"
export const DEPRECATED_EXCLUDED_TEXT = "⚠ Deprecated (excluded)"
/** A certified metric view's row. */
export const CERTIFIED_TEXT = "✓ Certified in Unity Catalog"
export const EXCLUDING_LABEL = "Excluding:"
/** Daily item 26: deprecated assets left out after resolving, under catalogs or schemas picked in this edit. */
export const leftOutDeprecatedText = (n: number) => `Left out ${n} deprecated ${n === 1 ? "asset" : "assets"}`
export const PUT_BACK_TEXT = "Put back"

/** A Genie Agent or dashboard in the search results has no checkbox; its reason, in plain words. */
export const FOUND_FROM_TABLES_TEXT = "Found from its tables when you pick them"

/** The summary's two access figures. The app's read is the resolve's; the asking group's is ScopeAccess's, once checked. */
export const APP_READ_LABEL = "The app can read"
export const ASKING_GROUP_READ_LABEL = "Asking group can read"
export const ACCESS_NOT_CHECKED_TEXT = "Not checked yet"
export const ofText = (readable: number, total: number) => `${readable} of ${total}`

/** Null when there's no share to forecast: never "0%". */
export function forecastText(share: number | null | undefined): string | null {
  return typeof share === "number" && Number.isFinite(share)
    ? `About ${Math.round(share * 100)}% Certified or Defined ground truth (forecast)`
    : null
}

/** The picker's group order: the contract's kind enum, domains first. */
export const ASSET_KIND_ORDER: readonly ScopeAssetOptionKind[] = [
  "domain", "genie_agent", "metric_view", "table", "view", "dashboard", "catalog", "schema",
]

const ASSET_KIND_GROUP_LABEL: Record<ScopeAssetOptionKind, string> = {
  domain: "Domains",
  genie_agent: "Genie Agents",
  metric_view: "Metric views",
  table: "Tables",
  view: "Views",
  dashboard: "Dashboards",
  catalog: "Catalogs",
  schema: "Schemas",
  page: "Pages seen in runs",  // api 1.69
}

const ASSET_KIND_LABEL: Record<ScopeAssetOptionKind, string> = {
  domain: "Domain",
  genie_agent: "Genie Agent",
  metric_view: "Metric view",
  table: "Table",
  view: "View",
  dashboard: "Dashboard",
  catalog: "Catalog",
  schema: "Schema",
  page: "Page",  // api 1.69
}

/** The listing is the app's snapshot, not evidence of an asking group's access. */
export const SHARE_DASHBOARD_TEXT = "For a missing dashboard, ask its owner about Can View for the app."
export const SHARE_AGENT_TEXT = "For hand-off checks, the agent owner can give the app’s service principal Can Manage."
export const NOT_CONFIRMED_RECORD_TEXT = "No complete record of the app’s access is available."

/** Scope 1.54: reading an agent definition is a personal check, not the app's later hand-off check. */
export function definitionHelpText(kind: string, n: number): string {
  if (kind === "domain") return "Ask a workspace admin to check the tags and which assets the app can see."
  const owner = grantWhoText(kind, n)
  if (kind === "genie_agent") return `Ask ${owner} to check Share for the person checking the scope.`
  if (kind === "dashboard") return `Ask ${owner} to check ${grantWhatText(kind)} for the app's service principal in Share.`
  return `Ask ${owner} to check ${grantWhatText(kind)} for the app's service principal.`
}

/** The dashboard group's note: what it lists, with the record's age (`ago` is "as of 2 h ago"). */
export const dashboardRecordText = (ago: string) =>
  `What the app could see, ${ago}. ${SHARE_DASHBOARD_TEXT}`
/** "as of 2 h ago" from a record's `recorded_at`; null when there's no record time, so no age is ever made up. */
export function recordedAgoText(recordedAt: string | null | undefined, now: number = Date.now()): string | null {
  if (typeof recordedAt !== "string" || recordedAt === "" || Number.isNaN(Date.parse(recordedAt))) return null
  return `as of ${formatRelative(recordedAt, now)}`
}

/** Own keys only: an unknown kind (even `constructor`) shows its code. */
export const assetKindGroupText = (kind: string) => (Object.hasOwn(ASSET_KIND_GROUP_LABEL, kind) ? ASSET_KIND_GROUP_LABEL[kind as ScopeAssetOptionKind] : kind)
export const assetKindText = (kind: string) => (Object.hasOwn(ASSET_KIND_LABEL, kind) ? ASSET_KIND_LABEL[kind as ScopeAssetOptionKind] : kind)
/** "2 tables", "1 Genie Agent", "1 deprecated table": a known kind's count in running text; an unknown kind keeps its code. */
export function kindCountText(kind: string, n: number, deprecated = false): string {
  const adjective = deprecated ? "deprecated " : ""
  if (!Object.hasOwn(ASSET_KIND_LABEL, kind)) return `${n} ${adjective}${kind}`
  const label = ASSET_KIND_LABEL[kind as ScopeAssetOptionKind]
  const word = label.startsWith("Genie") ? label : label.toLowerCase()
  return `${n} ${adjective}${n === 1 ? word : `${word}s`}`
}

/** An asset an edit left out of, or put back into, a picked catalog or schema. */
export interface ExcludeChange { kind: string; deprecated: boolean }

function byKind(items: readonly { kind: string; deprecated?: boolean }[]) {
  const counts = new Map<string, { kind: string; deprecated: boolean; n: number }>()
  for (const { kind, deprecated = false } of items) {
    const group = `${deprecated ? "deprecated:" : ""}${kind}`
    const count = counts.get(group)
    if (count) count.n += 1
    else counts.set(group, { kind, deprecated, n: 1 })
  }
  return [...counts.values()]
}

/** Count a selection as one choice, never a guess at how many assets it contains. */
export function selectedText(picks: readonly { kind: string }[]): string {
  // A deprecation warning belongs to the chip; it doesn't make a second type of table.
  const kinds = byKind(picks.map(({ kind }) => ({ kind }))).map(({ kind, n }) => kindCountText(kind, n))
  return `${picks.length} selected · ${kinds.join(", ")}`
}

/**
 * What an edit changes against the version opened, "Changes: +2 tables, −1 deprecated table,
 * −1 schema · renamed". What it adds (picks, and assets put back) then what it removes (picks, and assets left
 * out, 11.3), each by kind in the order first met; null when nothing changed.
 */
export function scopeChangesText(
  before: readonly { key: string; kind: string }[], after: readonly { key: string; kind: string }[], renamed: boolean,
  excludes: { left: readonly ExcludeChange[]; back: readonly ExcludeChange[] } = { left: [], back: [] },
): string | null {
  const was = new Set(before.map((p) => p.key))
  const now = new Set(after.map((p) => p.key))
  const parts = [
    ...byKind([...after.filter((p) => !was.has(p.key)), ...excludes.back]).map((g) => `+${kindCountText(g.kind, g.n, g.deprecated)}`),
    ...byKind([...before.filter((p) => !now.has(p.key)), ...excludes.left]).map((g) => `−${kindCountText(g.kind, g.n, g.deprecated)}`),
  ]
  if (parts.length === 0 && !renamed) return null
  return `Changes: ${[...(parts.length > 0 ? [parts.join(", ")] : []), ...(renamed ? ["renamed"] : [])].join(" · ")}`
}

/**
 * An edit's Save names the version the scope is at once saved and resolved: the save is the shown version + 1, and
 * its resolve is stored on that version (a resolve writes no version).
 */
export const saveAsVersionText = (shownVersion: number) => `Save as version ${shownVersion + 1}`

/** api 1.34: an unfiltered listing that couldn't list this kind. */
export const unlistedKindText = (kind: string) => `${assetKindGroupText(kind)} couldn't be listed.`

/** api 1.35: a table, view or metric view's 30-day use; null/absent reads nothing (never "0 uses"). */
export function assetUseText(use: number | null | undefined): string | null {
  return typeof use === "number" && Number.isFinite(use) && use >= 0 ? `${use} ${use === 1 ? "use" : "uses"} in 30 days` : null
}

/** api 1.35: a catalog or schema's resolvable-asset count; null/absent reads nothing. */
export function childCountText(count: number | null | undefined): string | null {
  return typeof count === "number" && Number.isFinite(count) && count >= 0 ? `${count} ${count === 1 ? "asset" : "assets"}` : null
}

/** How a failed read or write shows: the shared states, or the screen's own failure. */
export type FailureKind = "forbidden" | "not_found" | "upstream" | "failed"

export function failureKindOf(error: unknown): FailureKind {
  if (error instanceof ApiError) {
    if (error.status === 403) return "forbidden"
    if (error.status === 404) return "not_found"
    if (error.status === 502) return "upstream"
  }
  return "failed"
}

/** Upstream text as a string, or "" (a wrong-typed field never renders). */
export const textOf = (value: unknown): string => (typeof value === "string" ? value : "")

/** the scope check's words. An unknown code shows its code. */
const SCOPE_VERDICT_LABEL: Record<string, string> = { adequate: "Ready", thin: "Thin", not_plannable: "Can't plan" }
export const scopeVerdictText = (verdict: string) => (Object.hasOwn(SCOPE_VERDICT_LABEL, verdict) ? SCOPE_VERDICT_LABEL[verdict] : verdict)
export const UNKNOWN_NUMBER_TEXT = "unknown"

const countOrUnknown = (n: number | null) => (typeof n === "number" && Number.isFinite(n) ? String(n) : UNKNOWN_NUMBER_TEXT)
const shareOrUnknown = (n: number | null) => (typeof n === "number" && Number.isFinite(n) ? `${Math.round(n * 100)}%` : UNKNOWN_NUMBER_TEXT)
const plural = (n: number, one: string, many: string) => (n === 1 ? one : many)

/*
 * D4 (the approved mock): the verdict in plain words, then the figures against the proposed
 * minimums. Exact numbers, never "Most" (decision 3); "Not asked yet" counts questions (decision 4).
 */
export const READY_SENTENCE_TEXT = "The forecast meets the targets for questions, held-out questions and Certified or Defined ground truth."
export const NOTHING_TO_FIX_TEXT = "No coverage gaps flagged."
export const THIN_SENTENCE_TEXT = "Thin means limited coverage. It doesn’t block generation."
/** No estimate when the count is unknown or none is Inferred. */
export function inferredSentenceText(inferred: number | null, questions: number | null): string | null {
  if (typeof inferred !== "number" || typeof questions !== "number" || inferred <= 0) return null
  return `Ground truth for ${inferred} of ${questions} questions would be Inferred, so scores would be less certain.`
}
/** The verdict's sentence for Ready and Thin; Can't plan's words are the refusal's (scopeRefusalText). */
export function verdictSentenceText(verdict: string, inferred: number | null, questions: number | null): string {
  if (verdict === "adequate") return READY_SENTENCE_TEXT
  if (verdict === "thin") return [THIN_SENTENCE_TEXT, inferredSentenceText(inferred, questions)].filter(Boolean).join(" ")
  return ""
}
/** A figure as the mock draws it: its label, its value (set bold), and the words after the value. */
export interface FigureParts { label: string; value: string; tail: string }
const figureText = (f: FigureParts) => `${f.label} ${f.value}${f.tail}`
export const figureQuestionsParts = (n: number | null, recommended: number): FigureParts =>
  ({ label: "Questions", value: countOrUnknown(n), tail: `, recommended ${recommended}` })
export const figureHeldOutParts = (n: number | null, recommended: number): FigureParts =>
  ({ label: "Held out", value: countOrUnknown(n), tail: `, recommended ${recommended}` })
export const figureStrongParts = (share: number | null, recommended: number): FigureParts =>
  ({ label: "Certified or Defined ground truth", value: shareOrUnknown(share), tail: `, recommended ${Math.round(recommended * 100)}%` })
// NIGHT-1 item 4: the "Not asked yet … can't ask these kinds yet" figure is gone (stale since F-082 and SK2).
export const figureQuestionsText = (n: number | null, recommended: number) => figureText(figureQuestionsParts(n, recommended))
export const figureHeldOutText = (n: number | null, recommended: number) => figureText(figureHeldOutParts(n, recommended))
export const figureStrongText = (share: number | null, recommended: number) => figureText(figureStrongParts(share, recommended))
/** D4 decision 2: the gap from the thresholds, "1 question and 1 held-out short"; null when none is short. */
export function shortfallText(questionsShort: number, heldOutShort: number): string | null {
  const parts = [
    ...(questionsShort > 0 ? [`${questionsShort} ${plural(questionsShort, "question", "questions")}`] : []),
    ...(heldOutShort > 0 ? [`${heldOutShort} held-out`] : []),
  ]
  return parts.length > 0 ? `${parts.join(" and ")} short` : null
}

/*
 * D4 decision 5: a refusal's words and its next step come from the recorded refusal code and its
 * counts (resolution.error), never one fixed sentence for every refusal.
 */
const REFUSAL_LABEL: Record<string, string> = {
  scope_empty: "The scope resolved to no assets.",
  scope_too_large: "This scope resolves to more assets than Genie One can plan.",
  semantics_missing: "The app couldn't read definitions for the selected data.",
}
export function scopeRefusalText(code: string, error: { count: number; cap: number } | null): string {
  if (code === "scope_too_large" && error != null) {
    return `Can't plan this scope: it resolves to ${error.count.toLocaleString("en-US")} assets, and Genie One can plan up to ${error.cap}.`
  }
  return Object.hasOwn(REFUSAL_LABEL, code) ? REFUSAL_LABEL[code] : code
}
const NEXT_STEP: Record<string, (cap: number | null) => string> = {
  scope_too_large: (cap) => (cap != null
    ? `Narrow the picks on Choose so the scope resolves to ${cap} or fewer assets, then Re-check.`
    : "Narrow the picks on Choose, then Re-check."),
  scope_empty: () => "Pick a domain or an asset on Choose, then Re-check.",
  semantics_missing: () => "Check the scope's assets on Access, then Re-check.",
}
export function scopeNextStepText(code: string, cap: number | null): string {
  return Object.hasOwn(NEXT_STEP, code) ? NEXT_STEP[code](cap) : "Change the picks on Choose, then Re-check."
}
/** Walk W20: the Choose step's one line points to the full check, drawn once, on Plan. */
export const SCOPE_CHECK_ON_PLAN_TEXT = "The Plan step shows the full check and what would help."
export const NO_FORECAST_TEXT ="No forecast: the questions can't be counted, so no figures are shown."

/** D4 decision 6: Re-check is a full resolve, and shows that it's running. */
export const RECHECK_LABEL = "Re-check"
// a re-check is a full resolve, stored as the scope's next version, and says so.
// api 1.153: a re-check updates the scope's latest version in place; it saves no new version.
export const RECHECKING_TEXT = "Re-checking the scope: reading its assets and planning its questions again. This can take a minute."
export const BACK_TO_CHOOSE_LABEL = "Back to Choose"
/** the scope's grants sit in one place, the Access step's block. */
export const GRANTS_ON_ACCESS_TEXT = "The statements and steps are on the Access step, in one block."
export const OPEN_ACCESS_LABEL = "Open the grants on the Access step"

/** Walk W23: the note on a check whose default plan came from an earlier planner than the plan shown below it. */
export const CHECK_OUTDATED_TEXT = "This check is from an earlier plan. Re-check to update it."

/**
 * Walk W23, the one rule (scope 1.58): a check is from an earlier plan when the plan shown names its planner and the
 * check names none (stored before 1.58) or an older one. A saved plan older than the check is the plan's own note
 * (needs_recheck, planner_changed), not this one.
 */
export function checkIsFromEarlierPlan(check: ScopeCheck, planPlannerVersion: number | null | undefined): boolean {
  if (typeof planPlannerVersion !== "number") return false
  const checked = check.planner_version
  return typeof checked !== "number" || checked < planPlannerVersion
}

/** The access column: every row reads Yes or No read access, never empty. */
/** This column is the app's own read at resolve (the statuses the table holds), not the asking group's. */
export const ACCESS_HEAD_TEXT = "The app can read it"
export const READ_YES_TEXT = "Yes"
export const NO_READ_ACCESS_TEXT = "No read access"

/** The most action groups shown at the top (at most two, ranked by effect); the rest fold under one line. */
export const ACTION_GROUP_LIMIT = 2
/** The order the groups show in before they are ranked by effect: the way to a level first, then the access and the widened set. */
export const ACTION_GROUP_ORDER = [
  "add_measure_definition", "create_metric_view", "certify_metric_view", "request_access", "widen_scope",
  "add_comment", "add_curated_sql",
] as const
export const ASSET_DETAIL_SUMMARY_TEXT = "Every asset"
export const ASSET_DETAIL_HEAD_TEXT = "Asset"
export const CERTIFIED_COLUMN_TEXT = "Certified in Unity Catalog"
export const QUESTIONS_COLUMN_TEXT = "Questions"
export const moreGroupsText = (n: number) => `${n} more ${n === 1 ? "action" : "actions"}`

const RAISED_LEVEL_LABEL: Record<string, string> = { defined: "Defined", certified: "Certified" }
/** The level the group's questions move up from (the action's own meaning: a table's measure gives Inferred to Defined). */
const FROM_LEVEL_LABEL: Record<string, string> = {
  add_measure_definition: "Inferred", create_metric_view: "Inferred", certify_metric_view: "Defined",
  add_curated_sql: "Inferred",  // lane M24b (F-150): the check names it only for questions below Defined
}

/** Walk W25: a count with its noun and its verb, agreeing: "1 question moves", "2 questions move". The one helper. */
export function countAndVerbText(n: number, noun: { one: string; many: string }, verb: { one: string; many: string }): string {
  return n === 1 ? `${n} ${noun.one} ${verb.one}` : `${n} ${noun.many} ${verb.many}`
}

/** The group's questions' move: "1 question moves from Inferred to Defined", "7 questions move from …". */
export const questionsMoveText = (n: number, from: string, to: string): string =>
  `${countAndVerbText(n, { one: "question", many: "questions" }, { one: "moves", many: "move" })} from ${from} to ${to}`

/**
 * The group's one line: what it changes; its questions' move when counted; and the Certified or Defined share after
 * it (scope 1.32, the forecast's own figure, never a guess). A share that isn't computed shows no arrow.
 */
export function actionGroupParts(
  action: string, assets: number, questions: number | null, raisesTo: string | null,
  strong: { before: number | null; after: number | null }, shortfall: string | null = null,
): { title: string; detail: string } {
  if (action === "widen_scope") {
    return { title: "Add assets to the scope.", detail: shortfall != null ? `${shortfall}.` : "So there are enough questions to test." }
  }
  if (action === "request_access") {
    return { title: `Grant read access on ${assets} ${plural(assets, "asset", "assets")}`, detail: "→ we can check them and plan their questions" }
  }
  const title = action === "add_measure_definition"
    ? `Define measures on ${assets} ${plural(assets, "table", "tables")}.`
    : action === "create_metric_view"
      ? `Create a metric view on ${assets} ${plural(assets, "table", "tables")}.`
      : action === "certify_metric_view"
        ? `Certify ${assets} ${plural(assets, "metric view", "metric views")}.`
        : `${curationActionText(action)} on ${assets} ${plural(assets, "asset", "assets")}.`
  const level = raisesTo != null && Object.hasOwn(RAISED_LEVEL_LABEL, raisesTo) ? RAISED_LEVEL_LABEL[raisesTo] : null
  const from = Object.hasOwn(FROM_LEVEL_LABEL, action) ? FROM_LEVEL_LABEL[action] : null
  const moves = questions != null && level != null && from != null
    ? questionsMoveText(questions, from, level)
    : null
  const share = strong.after != null
    ? `Certified or Defined ground truth ${shareOrUnknown(strong.before)} → ${shareOrUnknown(strong.after)}`
    : null
  const detail = moves != null ? (share != null ? `${moves}: ${share}` : moves) : (share ?? "")
  return { title, detail }
}

/** The group's whole line: its bold title, then what it changes (the title and detail joined; the tests read the line). */
export function actionGroupLineText(
  action: string, assets: number, questions: number | null, raisesTo: string | null,
  strong: { before: number | null; after: number | null }, shortfall: string | null = null,
): string {
  const { title, detail } = actionGroupParts(action, assets, questions, raisesTo, strong, shortfall)
  return `${title} ${detail}`.trim()
}

/** The opened table's total line (the mock's): the questions over the rows, then the one way to do it, stated once. */
export function tableTotalText(questions: number | null, rows: number, noun: string): string {
  const rest = "The way to do it is stated once, above, not per row."
  if (questions == null) return rest
  return `Total ${questions} ${plural(questions, "question", "questions")} across ${rows} ${plural(rows, noun, `${noun}s`)}. ${rest}`
}

/** Why an action matters, in words, once per group (never per asset). */
export function groupWhyText(action: string): string | null {
  if (action === "add_curated_sql") return "Why: an owner's query supplies the ground truth instead of the model’s interpretation."
  return action === "add_measure_definition" ? "Why: without an owner’s definition, ground truth relies on the model’s interpretation of the table." : null
}

/** How to do the action, once per group, naming the ways (the mock's words). */
export function groupHowText(action: string): string {
  switch (action) {
    case "add_measure_definition": return "How: a metric view on the table, or the measure in a Genie Agent."
    case "create_metric_view": return "How: a metric view on the table."
    case "certify_metric_view": return "How: certify the metric view in Unity Catalog."
    case "add_curated_sql": return "How: one query over the asset, saved as a Genie Agent's benchmark SQL or a dashboard dataset; then Re-check."
    case "request_access": return "How: check who needs access before asking an owner."
    default: return curationActionText(action)
  }
}

/** The per-asset list's summary, folded under its action: "Show the 16 tables". */
export function assetListText(action: string, n: number, open = false): string {
  const verb = open ? "Hide" : "Show"
  if (action === "request_access") return `${verb} the ${n} ${plural(n, "asset", "assets")}`
  if (action === "certify_metric_view") return `${verb} the ${n} ${plural(n, "metric view", "metric views")}`
  return `${verb} the ${n} ${plural(n, "table", "tables")}`
}
/** The noun the group's rows are counted in, in the total line: tables for a table's measure, metric views, else assets. */
export function groupRowNoun(action: string): string {
  if (action === "add_measure_definition" || action === "create_metric_view") return "table"
  if (action === "certify_metric_view") return "metric view"
  return "asset"
}
/** The opened list's column head for the action's rows (the mock's "Table" for a table action). */
export function groupRowHeadText(action: string): string {
  if (action === "add_measure_definition" || action === "create_metric_view") return "Table"
  if (action === "certify_metric_view") return "Metric view"
  return ASSET_DETAIL_HEAD_TEXT
}

const ACTION_LABEL: Record<string, string> = {
  certify_metric_view: "Certify the metric view",
  create_metric_view: "Create a metric view",
  add_measure_definition: "Add a measure definition",
  add_comment: "Add a comment",
  add_curated_sql: "Add curated SQL",
  widen_scope: "Widen the scope",
  request_access: "Request access",
}
/** Owner roles in plain words: "the table's owner", never a role's label. */
const OWNER_LABEL: Record<string, string> = {
  curator: "the curator",
  metric_view_author: "the metric view's author",
  domain_curator: "the domain's curator",
  source_owner: "the table's owner",
  platform_admin: "a platform admin",
  agent_author: "the Genie Agent's author",
  question_set_author: "the question set's author",
  admin: "an admin",
}
export const curationActionText = (action: string) => (Object.hasOwn(ACTION_LABEL, action) ? ACTION_LABEL[action] : action)
export const ownerRoleText = (role: string) => (Object.hasOwn(OWNER_LABEL, role) ? OWNER_LABEL[role] : role)
/** Who fixes it: a measure definition is the table's owner's (the mock's words), whichever way they choose. */
export const ownerWhoText = (action: string, role: string) => (action === "add_measure_definition" ? "the table's owner" : ownerRoleText(role))
