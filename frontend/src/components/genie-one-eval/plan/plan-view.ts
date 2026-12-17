/**
 * The Plan grid's own copy, state types and pure helpers (W-06; ux-plan-f092
 * Screen 2). Copy the scope helpers already hold comes from `genie-one-eval-scope.ts`;
 * only the screen's "Couldn't … ." lines and its labels are here.
 */
import { knownErrorClassWords } from "@/components/genie-one-eval/v2/benchmark/generate-errors"
import { LEVELS, knownKeyWordOf, type AnswerKeyWord } from "../v2/benchmark/answer-key"
import { countOf, knownValue, total } from "@/lib/g1e-known"
import { isForbidden, isUpstream } from "@/lib/genie-one-eval"
import { askingRefusal, askingRefusalCode } from "@/lib/genie-one-eval-asking"
import { assetDisplayName, displayProblems, readableLabel } from "@/lib/genie-one-eval-display"
import {
  NOT_COUNTED_TEXT, ROUTE_ERROR_CODES, countText, estimatedMinutesOf, isKnownCell, minutesPhraseOf, modelCallTotal, questionShapeText, routeErrorOf, routeTypeText,
  planTotalOf, scopeErrorText,
} from "@/lib/genie-one-eval-scope"
import type { ScopeRoute } from "@/lib/genie-one-eval-scope"
import type {
  BenchmarkVersionInfo, BriefFailure, BriefRule, CostEstimate, ScopeErrorResponse, ImportedSet, ImportedSets, ModelCallCounts, NotPlannedCell, Plan, PlanCell, QuestionKind,
  QuestionSetInfo, Resolution, ScopeCostCap, ValuesUnread,
} from "@/types"

export const PLAN_LOAD_ERROR_TEXT = "Couldn't load the plan."
export const PLAN_SAVE_ERROR_TEXT = "Couldn't save the plan."
export const BRIEF_ERROR_TEXT = "Couldn't propose a change."
export const ESTIMATE_ERROR_TEXT = "Couldn't load the estimate."
export const GENERATE_ERROR_TEXT = "Couldn't start generation."
export const UNSAVED_CHANGES_TEXT = "Unsaved changes"
export const READ_ONLY_TEXT = "Read-only"

export const NOT_PLANNED_HEADING = "Not planned"
export const NOT_PLANNED_UNKNOWN_TEXT = "We couldn’t check which topics were left out."
export const NOT_PLANNED_REASON_TEXT: Record<NotPlannedCell["code"], string> = {
  filtered_dimension_grouped: "It filters on a dimension it also groups by, so every answer would be that one group.",
}
export const notPlannedReasonText = (code: string) =>
  Object.hasOwn(NOT_PLANNED_REASON_TEXT, code)
    ? NOT_PLANNED_REASON_TEXT[code as NotPlannedCell["code"]]
    : `Left out for a reason this screen doesn't name: ${code}`

export const planVersionText = (planVersion: number) => `Plan v${planVersion}`

/** The estimate panel's state; `ready` holds only an estimate that passed `isEstimateFor`. */
export type EstimateState =
  | { kind: "idle" }
  | { kind: "loading" }
  | { kind: "ready"; estimate: CostEstimate }
  | { kind: "not_found" }
  | { kind: "not_built" }
  | { kind: "upstream" }
  | { kind: "error" }
  /** api 1.55: a 409 the estimate route documents (semantics_missing), in its own words. */
  | { kind: "refused"; text: string }

/**
 * A write's failure as the screen shows it: the shared states, or copy from the
 * error's code and typed fields only (never its detail). `cellId` and `asset`
 * name what a 422 is about, so the grid can highlight it.
 */
export type ActionFailure =
  | { kind: "forbidden" }
  | { kind: "upstream" }
  | { kind: "text"; text: string; resolve: boolean; cellId: string | null; asset: string | null; code: string | null }

/** `route` picks the allow-list: a code the contract doesn't document for that route and status is the generic `fallback`. */
export function actionFailureOf(error: unknown, fallback: string, route: ScopeRoute): ActionFailure {
  if (isForbidden(error)) return { kind: "forbidden" }
  if (isUpstream(error)) return { kind: "upstream" }
  // A generate refused for its asking group reads the run start's words, with the same Change-group affordance.
  const refusal = route === "startGenerate" ? askingRefusalCode(error) : null
  if (refusal != null) return { kind: "text", text: askingRefusal(error) ?? fallback, resolve: false, cellId: null, asset: null, code: refusal }
  const read = routeErrorOf(error, route)
  return {
    kind: "text",
    text: scopeErrorText(read, fallback),
    // Resolving again re-reads an asset's semantics (api 1.17 semantics_missing).
    resolve: read?.code === "scope_not_resolved" || read?.code === "semantics_missing",
    cellId: read?.code === "filtered_dimension_grouped" || read?.code === "cell_id_invalid" ? read.cell_id ?? null : null,
    asset: read?.code === "asset_outside_scope" || read?.code === "semantics_missing" ? read.asset ?? null : null,
    code: read?.code ?? null,
  }
}

/** A plain-text failure with nothing to highlight. */
export const textFailure = (text: string): ActionFailure => ({ kind: "text", text, resolve: false, cellId: null, asset: null, code: null })

/** api 1.212: a brief proposal runs in the background; this shows while it does. */
export const BRIEF_PROPOSING_TEXT = "Proposing a change…"
/** api 1.212: a failed proposal's reason in words, by its code (never the server's detail). */
export const BRIEF_FAILURE_TEXT = {
  model_timeout: `${BRIEF_ERROR_TEXT} The model didn't answer in time. Try again, or shorten the description.`,
  model_rate_limited: `${BRIEF_ERROR_TEXT} The model is over its rate limit. Try again in a minute.`,
  model_unavailable: `${BRIEF_ERROR_TEXT} The model can't be reached right now, or no model is set for Genie One Eval. Ask an admin if this keeps happening.`,
  brief_call_failed: `${BRIEF_ERROR_TEXT} The model call failed. Try again.`,
  proposal_timed_out: `${BRIEF_ERROR_TEXT} It took longer than 4 minutes, so it was stopped. Try again.`,
  proposal_lost: `${BRIEF_ERROR_TEXT} The app restarted while proposing it. Try again.`,
  upstream_error: `${BRIEF_ERROR_TEXT} Reading the scope failed. Try again.`,
  scope_not_found: `${BRIEF_ERROR_TEXT} This scope wasn't found.`,
} as const
/** The codes a failed proposal shares with planFromBrief's 409 and 422: read with that route's copy and affordances. */
const BRIEF_REFUSALS: readonly string[] = [...(ROUTE_ERROR_CODES.planFromBrief[409] ?? []), ...(ROUTE_ERROR_CODES.planFromBrief[422] ?? [])]

/** api 1.213: package/scope.yaml 1.59 brief_rules, in the contract's order. */
export const BRIEF_RULES = [
  "brief_empty", "brief_names_outside_asset", "answer_not_json", "answer_shape", "no_cells", "unknown_cell", "cell_fields",
  "answer_names_outside_asset", "shape_or_route_type", "cross_asset", "time_grain", "target_count", "measure", "group_by",
  "filter", "rubric_items", "no_questions",
] as const satisfies readonly BriefRule[]
/** api 1.213: which rule a refused brief broke, in words (from BriefFailure.rule, never its detail). */
export const BRIEF_RULE_TEXT: Record<BriefRule, string> = {
  brief_empty: "The description is empty.",
  brief_names_outside_asset: "The description names an asset this scope doesn't hold.",
  answer_not_json: "The model's answer wasn't a plan.",
  answer_shape: "The model's answer wasn't shaped like a plan.",
  no_cells: "The proposal had no questions in it.",
  unknown_cell: "The proposal changed a cell the plan doesn't have.",
  cell_fields: "The proposal left out part of a cell.",
  answer_names_outside_asset: "The proposal named an asset this scope doesn't hold.",
  shape_or_route_type: "The proposal used a kind of question the plan doesn't have.",
  cross_asset: "The proposal asked for a question across two assets, which only the default plan adds.",
  time_grain: "The proposal used a time period the plan doesn't have.",
  target_count: "The proposal gave a question count that isn't a whole number.",
  measure: "The proposal named a measure its asset doesn't have.",
  group_by: "The proposal grouped by a field its asset doesn't have.",
  filter: "The proposal used a filter its asset can't apply.",
  rubric_items: "The proposal added an empty check.",
  no_questions: "The proposal would ask no questions.",
}
const BRIEF_RULE_LEAD = "Couldn't turn that brief into a plan."
const BRIEF_RULE_TAIL = "Reword it, or edit the default plan."

/** The words for a refusal's rule, or null when the old copy stands: no rule, one outside the list, or (asset_outside_scope)
 * the person's own description named the asset, which the old copy names. */
function briefRuleText(failure: BriefFailure): string | null {
  const rule = failure.rule
  if (rule == null || !Object.hasOwn(BRIEF_RULE_TEXT, rule)) return null
  if (failure.code === "asset_outside_scope" && rule !== "answer_names_outside_asset") return null
  if (failure.code !== "asset_outside_scope" && failure.code !== "brief_invalid") return null
  return `${BRIEF_RULE_LEAD} ${BRIEF_RULE_TEXT[rule]} ${BRIEF_RULE_TAIL}`
}

/** A failed brief proposal as the screen shows it: an old refusal as before (its copy, Resolve, the asset), else its reason in words.
 * api 1.213: a brief_invalid or the model's outside asset says which rule failed. */
export function briefProposalFailureOf(code: string, failure: BriefFailure | null): ActionFailure {
  if (failure != null && failure.code === code && BRIEF_REFUSALS.includes(code)) {
    const read = { detail: "", code: failure.code, asset: failure.asset, cell_id: failure.cell_id } as ScopeErrorResponse
    return {
      kind: "text",
      text: briefRuleText(failure) ?? scopeErrorText(read, BRIEF_ERROR_TEXT),
      resolve: code === "scope_not_resolved" || code === "semantics_missing",
      cellId: null,
      asset: code === "asset_outside_scope" || code === "semantics_missing" ? failure.asset : null,
      code,
    }
  }
  return textFailure(Object.hasOwn(BRIEF_FAILURE_TEXT, code) ? BRIEF_FAILURE_TEXT[code as keyof typeof BRIEF_FAILURE_TEXT] : BRIEF_ERROR_TEXT)
}

/** Any upstream value as text: a code outside the contract is shown as itself. */
export function codeOf(value: unknown): string {
  if (typeof value === "string") return value
  if (typeof value === "number" || typeof value === "boolean") return String(value)
  try {
    return JSON.stringify(value) ?? String(value)
  } catch {
    return String(value)
  }
}

const isCount = (value: unknown): value is number => countOf(value).kind === "known"

/** A count input's text as a whole number ≥ 0, or null when it isn't one. */
export function parseCount(text: string): number | null {
  if (!/^\d+$/.test(text.trim())) return null
  const n = Number(text.trim())
  return Number.isSafeInteger(n) ? n : null
}

/**
 * Only a cell with known enums, an asset in the scope's resolution and a count
 * that is a count can be edited; any other shows its codes and a read-only count.
 */
export function isEditableCell(cell: PlanCell, resolvedRefs: ReadonlySet<string>): boolean {
  return isKnownCell(cell) && typeof cell.asset_ref === "string" && resolvedRefs.has(cell.asset_ref) && isCount(cell.target_count)
}

/** One unsaved count change, kept across a reload: which cell, what it read, and what the user set. */
export interface UnsavedEdit {
  cellId: string
  label: string
  from: number
  to: number
}

/** The counts in `cells` that differ from `plan`'s, by cell_id: the user's unsaved changes. */
export function unsavedEditsOf(plan: Pick<Plan, "cells"> | null, cells: readonly PlanCell[]): UnsavedEdit[] {
  if (plan == null) return []
  const before = new Map(plan.cells.map((c) => [c.cell_id, c.target_count]))
  return cells.flatMap((cell) => {
    const from = before.get(cell.cell_id)
    if (from === undefined || from === cell.target_count) return []
    const row = rowOf(cell)
    const asset = isCrossRow(row) ? crossLineOf(row, cell.cross).name : assetLineOf(row, null).name
    return [{ cellId: cell.cell_id, label: `${asset} · ${questionShapeText(cell.shape)} · ${routeTypeText(cell.route_type)}`, from, to: cell.target_count }]
  })
}

/**
 * Re-applies kept changes onto the latest plan's cells, by the user's choice
 * only: a change lands on the cell with its cell_id when that cell is editable,
 * and the rest are returned as not applied. Nothing is sent.
 */
export function reapplyEdits(cells: readonly PlanCell[], edits: readonly UnsavedEdit[], resolvedRefs: ReadonlySet<string>): { cells: PlanCell[]; skipped: UnsavedEdit[] } {
  const skipped: UnsavedEdit[] = []
  const next = cells.map((cell) => ({ ...cell }))
  for (const edit of edits) {
    const target = next.find((c) => c.cell_id === edit.cellId)
    if (target == null || !isEditableCell(target, resolvedRefs) || !isCount(edit.to)) skipped.push(edit)
    else target.target_count = edit.to
  }
  return planTotalOf(next) == null ? { cells: [...cells], skipped: [...edits] } : { cells: next, skipped }
}

/** The grid's shape columns, in the mock's order: one per question shape, always all five. */
export const SHAPE_ORDER: readonly string[] = ["lookup", "aggregation", "comparison", "top_n", "time_filter"]

/** Generate's words while its scope's run is in flight, and the link to that run's progress. */
export const GENERATING_NOW_TEXT = "Generating now"
export const SEE_PROGRESS_TEXT = "See progress"

/** The one line above the grid: what its numbers are, and what the total does. */
export const GRID_EXPLAINER_TEXT = "Each number is how many questions we'll write about that asset, of that kind. Change any number to steer the benchmark; the total sets its size."

export interface GridColumn {
  key: string
  shape: string
}

export interface GridLayout {
  /** Assets and cross-asset combinations in first-seen order, with indexes into the same editable cells as the slots. */
  rows: string[]
  byRow: Map<string, number[]>
  /** One per question shape: the route type is the row's, never a column of its own (P2). */
  columns: GridColumn[]
  /** Indexes into the cells for each (row, shape) slot; a slot with none is "—". */
  slots: Map<string, number[]>
}

export const slotKey = (row: string, column: string) => `${row}\u0000${column}`

/** The routes the Also line counts instead of the grid. */
const ALSO_ROUTES = ["out_of_scope", "ambiguous", "follow_up", "persona"] as const
export type AlsoRoute = (typeof ALSO_ROUTES)[number]
export const ALSO_LEAD_TEXT = "Also:"
export const ALSO_LABEL_TEXT: Readonly<Record<AlsoRoute, string>> = {
  out_of_scope: "out-of-scope", ambiguous: "ambiguous", follow_up: "follow-up conversations", persona: "persona",
}

/**
 * A grid cell has an asset row: any cell whose route isn't an Also route. A route the contract doesn't name stays here too
 * (locked, with its codes), so no count drops out of view.
 */
export const isGridCell = (cell: PlanCell): boolean => !(ALSO_ROUTES as readonly string[]).includes(codeOf(cell.route_type))

/**
 * A cross_asset cell has its own row, "carrier × carrier_financials", so the person sees the cross-domain
 * question planned. Its key is its first asset and its second joined by a NUL, which no ref holds.
 */
export const CROSS_ROW_SEP = "\u0000"
export const isCrossRow = (row: string): boolean => row.includes(CROSS_ROW_SEP)

/** A cell's row: its asset, or for a cross_asset cell, the asset and its second metric view or table. */
export function rowOf(cell: PlanCell): string {
  const asset = codeOf(cell.asset_ref)
  const second = cell.cross?.second
  return codeOf(cell.route_type) === "cross_asset" && isText(second) ? `${asset}${CROSS_ROW_SEP}${second}` : asset
}

/** A name as a person says it: a Unity Catalog name's last part. */
const lastPart = (ref: string): string => ref.slice(ref.lastIndexOf(".") + 1)

/**
 * A cross row's two lines: "carrier × carrier_financials", then "Joined on carrier_name · across twin_operations_gold
 * and twin_commercial_gold", from the cell's cross block. A cross row with no cross block reads its two names.
 */
export function crossLineOf(row: string, cross: PlanCell["cross"]): { name: string; sub: string } {
  const [first = "", second = ""] = row.split(CROSS_ROW_SEP)
  const a = lastPart(first)
  const b = lastPart(second)
  const name = `${a} × ${b}`
  const shared = cross?.shared
  return {
    name,
    sub: isText(shared) ? `Joined on ${lastPart(shared)} · across ${a} and ${b}` : `Across ${a} and ${b}`,
  }
}

export function gridOf(cells: readonly PlanCell[]): GridLayout {
  const byRow = new Map<string, number[]>()
  const slots = new Map<string, number[]>()
  // A shape the contract doesn't name gets a column of its own after the five, so its counts never drop out of view.
  const shapes: string[] = [...SHAPE_ORDER]
  cells.forEach((cell, index) => {
    if (!isGridCell(cell)) return
    const row = rowOf(cell)
    const shape = codeOf(cell.shape)
    if (!byRow.has(row)) byRow.set(row, [])
    byRow.get(row)!.push(index)
    if (!shapes.includes(shape)) shapes.push(shape)
    const key = slotKey(row, shape)
    if (!slots.has(key)) slots.set(key, [])
    slots.get(key)!.push(index)
  })
  return { rows: [...byRow.keys()], byRow, columns: shapes.map((shape) => ({ key: shape, shape })), slots }
}

/**
 * Splits a slot's total across its cells: in proportion to their current counts, by largest remainder
 * (ties by cell order); when every count is 0, in proportion to each cell's weight.use (ties: the heavier, then cell
 * order); when no weight is either, evenly. The parts always sum to `total`, a whole number ≥ 0.
 */
export function splitCount(cells: readonly Pick<PlanCell, "target_count" | "weight">[], total: number): number[] {
  if (cells.length === 0) return []
  const counts = cells.map((c) => c.target_count)
  const uses = cells.map((c) => (typeof c.weight?.use === "number" && Number.isFinite(c.weight.use) && c.weight.use > 0 ? c.weight.use : 0))
  const byCount = counts.some((n) => n > 0)
  const byUse = !byCount && uses.some((u) => u > 0)
  const shares = byCount ? counts : byUse ? uses : cells.map(() => 1)
  const sum = shares.reduce((a, b) => a + b, 0)
  const quotas = shares.map((share) => (total * share) / sum)
  const parts = quotas.map((q) => Math.floor(q))
  const left = total - parts.reduce((a, b) => a + b, 0)
  const order = cells.map((_, i) => i).sort((a, b) => {
    const fractionDiff = (quotas[b] - parts[b]) - (quotas[a] - parts[a])
    if (fractionDiff !== 0) return fractionDiff
    return (byUse ? uses[b] - uses[a] : 0) || a - b
  })
  for (let k = 0; k < left; k++) parts[order[k]] += 1
  return parts
}

/** The cells at `indexes` with their counts split to `total` (splitCount); every other cell is kept as it was. */
export function withSplitTotal(cells: readonly PlanCell[], indexes: readonly number[], total: number): PlanCell[] {
  const parts = splitCount(indexes.map((i) => cells[i]), total)
  const next = [...cells]
  indexes.forEach((cellIndex, k) => { next[cellIndex] = { ...cells[cellIndex], target_count: parts[k] } })
  return next
}

/** Each shape's questions over every row: the Total row's figures. */
export function columnTotalsOf(grid: GridLayout, cells: readonly PlanCell[]): Map<string, number> {
  return new Map(grid.columns.map((column) => [
    column.key,
    grid.rows.reduce((acc, row) => acc + (grid.slots.get(slotKey(row, column.key)) ?? []).reduce((s, i) => s + cells[i].target_count, 0), 0),
  ]))
}

export interface ForecastPart {
  word: AnswerKeyWord | null
  count: number | null
  reasons: string[]
  /** Unrecognized strengths are labelled Unknown in the preview. Keep their codes on the locked row. */
  codes: string[]
}
const FORECAST_ORDER: readonly ForecastPart["word"][] = [...LEVELS, "handoff", "not_scored", null]

/**
 * One rule for the preview and each row, after target validation and any slot split. Count targets, not cells.
 * Scope-wide choices ("Also") and imports aren't grid questions. A hand-off isn't a numeric reference level.
 */
export function forecastOf(cells: readonly PlanCell[]): ForecastPart[] {
  const groups = new Map<ForecastPart["word"], PlanCell[]>()
  for (const cell of cells) {
    if (!isGridCell(cell) || cell.target_count === 0) continue
    const word = knownKeyWordOf(cell.forecast_strength)
    if (!groups.has(word)) groups.set(word, [])
    groups.get(word)!.push(cell)
  }
  return FORECAST_ORDER.flatMap((word) => {
    const selected = groups.get(word)
    if (selected == null) return []
    selected.sort((a, b) => b.target_count - a.target_count)
    return [{
      word,
      count: planTotalOf(selected),
      reasons: [...new Set(selected.flatMap((c) => c.forecast_reason ? [c.forecast_reason] : []))],
      codes: word == null ? [...new Set(selected.flatMap((c) => c.forecast_strength ? [c.forecast_strength] : []))] : [],
    }]
  })
}

const GRAIN_WORDS: Record<NonNullable<PlanCell["time_grain"]>, string> = {
  day: "daily", week: "weekly", month: "monthly", quarter: "quarterly", year: "yearly",
}

function topicWords(field: unknown): string | null {
  if (typeof field !== "string" || !/^[\p{L}\p{N}_ -]+$/u.test(field)) return null
  const words = field.replace(/[_ ]+/g, " ").trim()
  return words && readableLabel(words) && !displayProblems(words).length ? words : null
}

/** Literal combinations from selected cells, never a seed, a filter value, SQL or a guessed calculation. */
export function plannedTopicsOf(cells: readonly PlanCell[]): string[] {
  const topics = new Set<string>()
  for (const cell of cells) {
    if (topics.size === 3) break
    if (!isGridCell(cell) || cell.target_count === 0 || !isKnownCell(cell)) continue
    if (cell.route_type === "agent_handoff") {
      topics.add("Hand-off to a Genie Agent")
      continue
    }
    const measure = cell.measure === null && cell.shape === "lookup" && typeof cell.asset_ref === "string"
      ? topicWords(assetDisplayName(cell.asset_ref, "table"))
      : topicWords(cell.measure)
    if (!measure || !Array.isArray(cell.group_by)) continue
    const groups = cell.group_by.map(topicWords)
    if (groups.some((g) => !g)) continue
    let topic = measure[0].toUpperCase() + measure.slice(1)
    if (cell.route_type === "cross_asset" && cell.cross?.kind !== "grouped_by") {
      const second = topicWords(cell.cross?.second_measure)
      if (!second) continue
      topic += ` per ${second}`
    }
    if (groups.length) topic += ` by ${groups.join(" and ")}`
    const grain = cell.time_grain && GRAIN_WORDS[cell.time_grain]
    const shape = cell.shape === "aggregation" ? "" : questionShapeText(cell.shape).toLowerCase()
    const qualifier = [grain, shape].filter(Boolean).join(" ")
    topics.add(qualifier ? `${topic} (${qualifier})` : topic)
  }
  return [...topics]
}

const KIND_WORDS: Readonly<Record<string, string>> = {
  metric_view: "Metric view", table: "Table", view: "View", dashboard: "Dashboard", catalog: "Catalog", schema: "Schema", genie_agent: "Genie Agent",
}

/**
 * An asset's two lines in the grid: its name, then its kind and schema. Never the path: a table or
 * metric view is named by its last part and carries its schema; the ref is never shown.
 */
export function assetLineOf(ref: string, given: string | null | undefined): { name: string; sub: string } {
  const parts = ref.split(".")
  // A 32-hex ref the resolution doesn't list is a Genie Agent reached as a route; never named by its ID.
  const kind = given ?? (/^[0-9a-f]{32}$/i.test(ref) ? "genie_agent" : undefined)
  const name = assetDisplayName(ref, kind ?? "table")
  const word = (kind != null && KIND_WORDS[kind]) || "Asset"
  if (kind === "genie_agent" || parts.length < 3) return { name, sub: word }
  return { name, sub: `${word} · ${parts[parts.length - 2]}` }
}

/**
 * The Also line's kinds, in the mock's order: each with its cells' indexes and its total over all of
 * them. Persona is listed only when the plan holds a persona cell; the other three always read, at 0 when none.
 */
export function alsoKindsOf(cells: readonly PlanCell[]): { route: AlsoRoute; label: string; indexes: number[]; total: number }[] {
  return ALSO_ROUTES.flatMap((route) => {
    const indexes = cells.flatMap((cell, i) => (codeOf(cell.route_type) === route ? [i] : []))
    if (route === "persona" && indexes.length === 0) return []
    return [{ route, label: ALSO_LABEL_TEXT[route], indexes, total: indexes.reduce((s, i) => s + cells[i].target_count, 0) }]
  })
}

/**
 * A brief changes individual targets by stable cell_id (scope 1.59). Even when an asset/shape slot's total
 * stays put, moving a target from one measure to another can change both the topics and the forecast.
 */
export function changedKeysOf(current: readonly PlanCell[], proposed: readonly PlanCell[]): Set<string> {
  const before = new Map(current.map((cell) => [cell.cell_id, cell.target_count]))
  const changed = new Set<string>()
  for (const { cell_id, target_count } of proposed) {
    if ((before.get(cell_id) ?? 0) !== target_count) changed.add(cell_id)
    before.delete(cell_id)
  }
  for (const [id, count] of before) if (count > 0) changed.add(id)
  return changed
}

/** "Undo" copy: the applied text and how many counts it changed. */
export const countsChangedText = (changed: number) => `${plural(changed, "count")} changed`
export const appliedText = (text: string, changed: number) =>
  `Applied "${text}": ${countsChangedText(changed)}`

/** The unreadable-asset line (api 1.55): named by its last part, never its path. */
export const unreadAssetText = (asset: string) => `Couldn't read ${assetDisplayName(asset, "table")}'s measures and dimensions.`

/** api 1.72: why an asset the values read didn't read has no filtered questions. */
export const VALUES_UNREAD_REASON_TEXT: Readonly<Record<ValuesUnread["reason"], string>> = {
  timed_out: "reading its values took too long",
  read_failed: "its values couldn't be read",
}
const VALUES_UNREAD_OTHER_TEXT = "its values weren't read"

/**
 * The one line naming each asset the values read left unread (api 1.72 values_unread), by its display name and why,
 * or null when every asset was read (or the list isn't one). `kindOf` is the resolution's kind for a ref; an asset it
 * doesn't know is named by its kind in words, never by its ref.
 */
export function valuesUnreadText(unread: unknown, kindOf: (ref: string) => string | null | undefined): string | null {
  if (!Array.isArray(unread)) return null
  const parts = unread
    .filter((u): u is ValuesUnread => u != null && typeof u === "object" && isText((u as Record<string, unknown>).asset_ref))
    .map((u) => {
      const why = Object.hasOwn(VALUES_UNREAD_REASON_TEXT, u.reason) ? VALUES_UNREAD_REASON_TEXT[u.reason] : VALUES_UNREAD_OTHER_TEXT
      return `${assetDisplayName(u.asset_ref, kindOf(u.asset_ref) ?? null)} (${why})`
    })
  if (parts.length === 0) return null
  const list = parts.length === 1 ? parts[0] : `${parts.slice(0, -1).join(", ")} and ${parts[parts.length - 1]}`
  return `No filtered questions for ${list}.`
}

const isText = (value: unknown): value is string => typeof value === "string"
const isTextList = (value: unknown): value is string[] => Array.isArray(value) && value.every(isText)

function isNotPlannedCell(value: unknown): value is NotPlannedCell {
  if (value == null || typeof value !== "object") return false
  const c = value as Record<string, unknown>
  return isText(c.asset_ref) && isText(c.shape) && isText(c.route_type) && isText(c.code)
    && (c.measure === null || isText(c.measure)) && (c.time_grain === null || isText(c.time_grain))
    && isTextList(c.group_by) && Array.isArray(c.filters)
    && c.filters.every((f) => f != null && typeof f === "object"
      && isText((f as Record<string, unknown>).dimension) && isText((f as Record<string, unknown>).op)
      && isTextList((f as Record<string, unknown>).values))
}

export type NotPlannedState =
  /** A stored plan: nothing about cells left out is stored (api 1.28), so nothing is claimed. */
  | { kind: "stored" }
  | { kind: "known"; cells: NotPlannedCell[] }
  /** An unsaved plan whose list is missing or malformed: never read as "none left out". */
  | { kind: "unknown" }

export function notPlannedOf(plan: Plan): NotPlannedState {
  if (plan.plan_version !== null) return { kind: "stored" }
  const list: unknown = plan.not_planned
  return Array.isArray(list) && list.every(isNotPlannedCell) ? { kind: "known", cells: list } : { kind: "unknown" }
}

/** The cell as built: asset, shape and route, then whichever of measure, grouping, filters and grain it has. */
export function notPlannedCellText(cell: NotPlannedCell): string {
  return [
    cell.asset_ref, questionShapeText(cell.shape), routeTypeText(cell.route_type),
    ...(cell.measure === null ? [] : [cell.measure]),
    ...(cell.group_by.length === 0 ? [] : [`grouped by ${cell.group_by.join(", ")}`]),
    ...cell.filters.map((f) => `filtered on ${f.dimension} ${f.op} ${f.values.join(", ")}`),
    ...(cell.time_grain === null ? [] : [`by ${cell.time_grain}`]),
  ].join(" · ")
}

// ── Step 3's figures ──────────────────────────────────────────────

const plural = (n: number, one: string, many = `${one}s`) => `${n} ${n === 1 ? one : many}`

export { planTotalOf }
/** The grid's Total: its shape columns' sum, the questions in the grid (the Also line's are counted beside it). */
export const gridTotalOf = (cells: readonly PlanCell[]) => planTotalOf(cells.filter(isGridCell))

/** Walk W18: the grid total and the separate scope-wide choices. Neither is an estimate of how many will be kept. */
export function planSummaryText(source: Plan["source"], edited: boolean, total: number, extras = 0, scopeName?: string): string {
  const questions = plural(total, "question")
  const also = extras > 0 ? ` ${extras} more under Also, separate from the grid.` : ""
  if (scopeName?.trim() && readableLabel(scopeName) && !displayProblems(scopeName).length) {
    const origin = edited || source === "edited" ? ", with your changes"
      : source === "brief" ? ", based on your description"
      : source === "default" ? ", based on how often the data is used" : ""
    return `${questions} from ${scopeName.trim()}${origin}.${also}`
  }
  if (edited) return `A plan of ${questions}, with your changes.${also}`
  if (source === "brief") return `A plan of ${questions}, from your description.${also}`
  if (source === "default") return `A default plan of ${questions}, weighted by how often each asset is used.${also}`
  return `A plan of ${questions}, with your changes.${also}`
}

/** Each row's questions, by the grid's row key. */
export function rowTotalsOf(grid: GridLayout, cells: readonly PlanCell[]): Map<string, number> {
  const totals = new Map<string, number>()
  for (const [row, indexes] of grid.byRow) {
    totals.set(row, indexes.reduce((s, i) => s + cells[i].target_count, 0))
  }
  return totals
}

/**
 * How many of the grid's assets the benchmark tests: `total` is the rows the grid shows (its
 * itemised assets and All other assets), `covered` those with questions, a total over their grid cells above 0.
 * Also-line cells aren't grid cells, so they count for nothing here.
 */
export interface Coverage { covered: number; total: number; combinations?: boolean }

export function coverageOf(cells: readonly PlanCell[], totals = rowTotalsOf(gridOf(cells), cells)): Coverage {
  const covered = [...totals.values()].filter((n) => n > 0).length
  return { covered, total: totals.size, ...([...totals.keys()].some(isCrossRow) && { combinations: true }) }
}

/** Coverage is limited to the plan. A combination is a row, not another asset in the scope. */
export function coverageLineText(coverage: Coverage): string | null {
  const { covered, total } = coverage
  if (total === 0) return null
  const amount = covered < total ? `${covered} of ` : total > 1 ? "all " : ""
  const unit = coverage.combinations ? "row" : "asset"
  return `Covers ${amount}${plural(total, unit)} in this plan${coverage.combinations ? ", including combinations" : ""}.`
}

/** Only rows explicitly set to zero are gaps. Never recommend raising a locked count. */
export function coverageGapText(names: readonly string[], showAllAvailable: boolean, editable: boolean): string | null {
  if (!names.length) return null
  const list = names.slice(0, 3).join(", ") + (names.length > 3 ? ` and ${names.length - 3} more` : "")
  const path = showAllAvailable ? "Adjust coverage and select Show them" : "Adjust coverage"
  return `No questions for ${list}. Open ${path} to ${editable ? "raise a count" : "see the read-only counts"}.`
}

/** Rows past this many are "All other assets (not itemised)" until the viewer shows them all. */
export const ITEMISED_ROWS = 8

/**
 * The rows itemised and the rest, by the questions each had when the plan was shown (`base`), largest first; an
 * edit changes a row's figures, never its place.
 */
export function itemisedRowsOf(rows: readonly string[], base: ReadonlyMap<string, number>, limit = ITEMISED_ROWS): { shown: string[]; rest: string[] } {
  const ordered = rows.map((row, i) => ({ row, i, n: base.get(row) ?? 0 })).sort((a, b) => b.n - a.n || a.i - b.i).map((r) => r.row)
  return ordered.length <= limit ? { shown: ordered, rest: [] } : { shown: ordered.slice(0, limit), rest: ordered.slice(limit) }
}

/** A row's label: a Unity Catalog name as code, or a Genie Agent by its kind (its ref is an ID, never shown). */
export function rowLabelsOf(rows: readonly string[], agentRefs: ReadonlySet<string>): Map<string, { text: string; code: boolean }> {
  const labels = new Map<string, { text: string; code: boolean }>()
  let agents = 0
  const agentCount = rows.filter((r) => agentRefs.has(r)).length
  for (const row of rows) {
    if (agentRefs.has(row)) {
      agents += 1
      labels.set(row, { text: agentCount > 1 ? `Via a Genie Agent (${agents} of ${agentCount})` : "Via a Genie Agent", code: false })
    } else labels.set(row, { text: row, code: true })
  }
  return labels
}

/** Derive every view from the same selection. The saved counts affect only row order, so editing never moves a row. */
export function selectionOf(cells: readonly PlanCell[], base: readonly PlanCell[], resolution: Resolution | null) {
  const grid = gridOf(cells)
  const totals = rowTotalsOf(grid, cells)
  const baseTotals = cells === base ? totals : rowTotalsOf(gridOf(base), base)
  const { shown, rest } = itemisedRowsOf(grid.rows, baseTotals)
  const kindOf = new Map<string, string>()
  if (Array.isArray(resolution?.assets)) {
    for (const asset of resolution.assets) {
      if (typeof asset?.ref === "string" && asset.ref !== "") kindOf.set(asset.ref, asset.kind)
    }
  }
  const resolvedRefs = new Set(kindOf.keys())
  const editable = (indexes: readonly number[] = []) =>
    indexes.length > 0 && indexes.every((i) => isEditableCell(cells[i], resolvedRefs))
  const agents = new Set([...kindOf].filter(([, kind]) => kind === "genie_agent").map(([ref]) => ref))
  const labels = rowLabelsOf(grid.rows, agents)
  const rows = [...shown, ...rest].map((row) => {
    const selected = grid.byRow.get(row)!.map((i) => cells[i])
    const label = labels.get(row)
    const line = isCrossRow(row) ? crossLineOf(row, selected[0].cross)
      : label?.code === false ? { name: label.text, sub: "Genie Agent" } : assetLineOf(row, kindOf.get(row))
    return { row, ...line, count: totals.get(row)!, parts: forecastOf(selected) }
  })
  const gaps = rows.filter((row) => row.count === 0)
  const canRaise = gaps.some(({ row }) => grid.columns.some(({ key }) => editable(grid.slots.get(slotKey(row, key)))))
  const also = alsoKindsOf(cells)
  const extras = also.reduce((n, kind) => n + kind.total, 0)
  // Counts are validated on load, proposal, re-apply and edit, including the sum of all targets.
  const questions = gridTotalOf(cells)!
  const changed = cells === base ? 0 : changedKeysOf(base, cells).size
  return {
    cells, grid, kindOf, resolvedRefs, editable, rows, gaps, canRaise, changed, itemised: shown.length, columnTotals: columnTotalsOf(grid, cells),
    coverage: coverageOf(cells, totals), questions, also, extras, forecast: forecastOf(cells), topics: plannedTopicsOf(cells),
  }
}
export type PlanSelection = ReturnType<typeof selectionOf>

/**
 * A set-aside reason key is `<check>:<reason>` (benchmark.yaml GenerateSummary.excluded_by_reason and its codes).
 * The Plan and the Benchmark read these words, by the full code: ux-spec Screen 7's (empty answer, duplicate, gives
 * away the answer, read more than one way) where it names one, plain words for the rest. A reason this map doesn't
 * name reads as other, never as a fault in the question.
 */
export const SET_ASIDE_REASON_TEXT: Readonly<Record<string, string>> = {
  "phrase:one_per_cell": "a hand-off to a Genie Agent asks one question",
  "deterministic:results_differ": "answer changed between reads",
  "non_empty:no_rows": "empty answer",
  "row_cap:over_row_cap": "answer too long to check",
  "literal_values:literal_not_found": "asks for a value the data doesn't have",
  "round_trip:key_not_reproduced": "read more than one way, kept as ambiguity tests",
  "round_trip:round_trip_sql_failed": "couldn't be double-checked",
  "round_trip:undecidable": "couldn't be double-checked",
  "degenerate_key:null_group_only": "empty answer",
  // Lane M24h (3 L3-26; benchmark 1.47): a placeholder column's question is set aside, saying why.
  "degenerate_key:single_value": "asks about a column with only one value",
  // GQ-5 D2 (benchmark 1.60): a total count across the asset, with no breakdown or filter.
  "degenerate_key:count_of_everything": "a total count of everything, with nothing broken down or filtered",
  "degenerate_key:header_value": "asks about a column that holds only its own heading",
  "quality:judged_unrealistic": "not a realistic question",
  "quality:judged_ambiguous": "read more than one way",
  "quality:hints_answer": "gives away the answer",
  "duplicate:duplicate_of": "duplicate",
  "leaks_context:question_in_context": "gives away the answer",
}
/** route_error's reason is the route's exception class, so it reads by its check alone. */
const ROUTE_ERROR_TEXT = "couldn't be answered"
export const UNDECIDABLE_TEXT = "couldn't be checked"
/** Lane M24h (3 L3-27): an undecidable check (benchmark.yaml qualification_checks) by what couldn't be done. */
const UNDECIDABLE_BY_CHECK: Readonly<Record<string, string>> = {
  deterministic: "couldn't be run twice to compare",
  non_empty: "its answer couldn't be read",
  row_cap: "its answer couldn't be measured",
  literal_values: "its filter values couldn't be looked up",
  degenerate_key: "its answer's columns couldn't be read",
  quality: "the quality judge couldn't decide",
  duplicate: "couldn't be compared with the other questions",
  leaks_context: "the asset's description couldn't be read to check it",
}
export const OTHER_REASON_TEXT = "other"

export function setAsideReasonText(key: string): string {
  if (Object.hasOwn(SET_ASIDE_REASON_TEXT, key)) return SET_ASIDE_REASON_TEXT[key]
  const [check, reason] = key.split(":", 2)
  // The route's error class (benchmark 1.38, 1.40) says why, in words.
  if (check === "route_error") {
    const why = reason ? knownErrorClassWords(key.slice(check.length + 1)) : null
    return why ? `${ROUTE_ERROR_TEXT}: ${why}` : ROUTE_ERROR_TEXT
  }
  // A check that couldn't finish, never a fault in the question; lane M24h (3 L3-27): which check, in words.
  if (reason === "undecidable") return Object.hasOwn(UNDECIDABLE_BY_CHECK, check) ? UNDECIDABLE_BY_CHECK[check] : UNDECIDABLE_TEXT
  return OTHER_REASON_TEXT
}

/** api 1.210: a `<check>:undecidable` reason with its check's word, "couldn't be checked (no metadata)". The word is
 *  a closed lower_snake code (benchmark 1.73), never a message; one that isn't is left out. */
export function setAsideReasonWithWord(reason: string, undecidable?: string | null): string {
  const text = setAsideReasonText(reason)
  return typeof undecidable === "string" && /^[a-z][a-z0-9_]{0,63}$/.test(undecidable) && reason.endsWith(":undecidable")
    ? `${text} (${undecidable.replace(/_/g, " ")})`
    : text
}

export type SetAsideForecast =
  | { kind: "none" }
  | { kind: "unknown" }
  | { kind: "forecast"; total: number; reasons: { text: string; count: number }[] }

/**
 * "Expect about k set aside", scaled from the newest generation that planned anything: each reason's share of what it
 * planned, times this plan's questions. A forecast, never a count; none before a first generation.
 */
export function setAsideForecastOf(versions: readonly BenchmarkVersionInfo[], planned: number, scopeId: string): SetAsideForecast {
  if (!Array.isArray(versions) || !isCount(planned)) return { kind: "unknown" }
  let last: BenchmarkVersionInfo | undefined
  for (const version of versions) {
    if (version?.scope_id !== scopeId || !isCount(version.benchmark_version) || version.benchmark_version < 1) return { kind: "unknown" }
    if (version.summary === null) continue
    if (!isCount(version.summary?.planned)) return { kind: "unknown" }
    if (version.summary.planned > 0 && (!last || version.benchmark_version > last.benchmark_version)) last = version
  }
  if (last?.summary == null) return { kind: "none" }
  const { planned: was, excluded_by_reason: byReason } = last.summary
  if (!byReason || typeof byReason !== "object" || Array.isArray(byReason)) return { kind: "unknown" }
  const words = new Map<string, number>()
  for (const [key, n] of Object.entries(byReason)) {
    if (!isCount(n)) return { kind: "unknown" }
    const reason = setAsideReasonText(key)
    words.set(reason, (words.get(reason) ?? 0) + n)
  }
  const setAside = [...words.values()].reduce((a, b) => a + b, 0)
  if (setAside > was) return { kind: "unknown" }
  const reasons = [...words.entries()]
    .map(([text, n]) => ({ text, count: Math.round((planned * n) / was) }))
    .filter((r) => r.count > 0)
    .sort((a, b) => b.count - a.count || a.text.localeCompare(b.text))
  return { kind: "forecast", total: Math.round((planned * setAside) / was), reasons }
}

export const NO_FORECAST_TEXT = "How many get set aside is forecast after the first generation."

export function setAsideForecastText(forecast: SetAsideForecast): string {
  if (forecast.kind === "none") return NO_FORECAST_TEXT
  if (forecast.kind === "unknown") return "Couldn’t estimate how many questions will be set aside."
  if (forecast.total === 0) return "Expect few or none set aside after generation, going by the last one."
  const by = forecast.reasons.length > 0 ? ` (${forecast.reasons.map((r) => `${r.text} ${r.count}`).join(" · ")})` : ""
  return `Expect about ${forecast.total} set aside after generation${by}, going by the last one.`
}

export const NO_TIME_PART_TEXT = "no time yet"
export const NO_PRICE_TEXT = "no price yet"

/**
 * The estimate's one line: "N questions · R repeats · generating about X min · each run about Y min ·
 * a price or no price yet". Each time part is its own phrase, so an unknown one reads "no time yet", never 0.
 */
export function estimateLineText(estimate: CostEstimate): string {
  return estimateLineParts(estimate).map((p) => p.text).join(" · ")
}

/** One piece of the estimate line; `term` names the glossary term its ⓘ explains (the repeats word is lower case). */
export interface LinePart { text: string; term?: "repeats" }

export function estimateLineParts(estimate: CostEstimate): LinePart[] {
  const minutes = estimatedMinutesOf(estimate)
  const cost = estimate.estimated_cost
  const price = cost != null && typeof cost.amount === "number" && Number.isFinite(cost.amount) && cost.amount >= 0
    ? `proposed model cost ${cost.unit === "USD" ? `$${cost.amount}` : `${cost.amount} ${cost.unit || "(unit unavailable)"}`}`
    : NO_PRICE_TEXT
  // A figure that isn't a count reads "Not counted", never 0.
  const counted = (n: unknown, one: string) => (isCount(n) ? plural(n, one) : NOT_COUNTED_TEXT)
  return [
    { text: counted(estimate.questions, "question") },
    { text: counted(estimate.repeats, "repeat"), term: "repeats" },
    { text: `generating ${minutesPhraseOf(minutes.generate) ?? NO_TIME_PART_TEXT}` },
    { text: `each run ${minutesPhraseOf(minutes.run) ?? NO_TIME_PART_TEXT}` },
    { text: price },
  ]
}

/** The estimate is for all targets, including Also. The server alone decides whether either cap is binding. */
export function limitText(cap: ScopeCostCap | null, estimate: CostEstimate | null): string {
  const limit = (unit: string, value: number | null | undefined, proposed?: string) => {
    if (isCount(value)) return `${proposed ? `${proposed} of ` : ""}${value} ${unit}`
    return `${proposed ? `${proposed} ` : ""}${unit} (${value === null ? "no limit set" : "limit unknown"})`
  }
  const asks = limit("asks", cap?.asks, estimate ? countText(estimate.asks) : undefined)
  const calls = limit("model calls", cap?.model_calls, estimate ? `up to ${countText(knownValue(modelCallTotal(estimate)))}` : undefined)
  return `Limits: ${asks} · ${calls}.`
}

/** Each model call kind as "How we estimated this" words it, in the order the sentence lists them. */
const GENERATION_STEP_TEXT: readonly { kind: keyof ModelCallCounts; words: string }[] = [
  { kind: "planning", words: "plan from the description" },
  { kind: "phrasing", words: "write the questions" },
  { kind: "corroboration", words: "double-check the answers" },
  { kind: "round_trip", words: "recreate the answers from the questions" },
  { kind: "quality", words: "judge question quality" },
]

/**
 * "Generating makes about N model calls, at most M if every question needs a repair: …". About is the
 * generation calls; at most adds the repairs, the upper bound. The run's own calls (repeats, the rubric) come after.
 */
export function modelCallsSentence(estimate: CostEstimate): string {
  const calls = estimate.model_calls
  const about = total(GENERATION_STEP_TEXT.map(({ kind }) => countOf(calls?.[kind])))
  const maximum = total([about, countOf(calls?.repair)])
  const steps = GENERATION_STEP_TEXT.filter(({ kind }) => calls?.[kind] !== 0)
    .map(({ kind, words }) => `${words} (${countText(calls?.[kind])})`)
  steps.push(`repair any that fail (up to ${countText(calls?.repair)})`)
  const counted = (n: number, word: string) => isCount(n) ? plural(n, word) : `${word}s: ${NOT_COUNTED_TEXT}`
  // Use the estimated asks directly. A run asks as the base as well as each persona, not just questions × repeats.
  const personas = isCount(estimate.personas) ? `base plus ${plural(estimate.personas, "persona")}` : `personas: ${NOT_COUNTED_TEXT}`
  return [
    `Generating makes about ${countText(knownValue(about))} model calls, at most ${countText(knownValue(maximum))} if every question needs a repair: ${steps.join(", ")}.`,
    `Each run: ${counted(estimate.asks, "ask")} of Genie · ${counted(estimate.questions, "question")} · ${counted(estimate.repeats, "repeat")} · ${personas} · ${counted(calls?.rubric, "rubric model call")}.`,
    "Prices show once the gateway reports them.",
  ].join(" ")
}

// ── Imported question sets on the plan (daily item 24, a scope.yaml field) ─────────────

export const IMPORTED_KIND_TEXT: Readonly<Record<QuestionKind, string>> = { target: "What we want", must_never_break: "Must never break" }
export const IMPORTED_KINDS: readonly QuestionKind[] = ["target", "must_never_break"]
export const NO_IMPORTED_SETS: ImportedSets = { target: null, must_never_break: null }

/** "What we want: q4-finance.yaml", or "Must never break: none". */
export function importedSetLineText(kind: QuestionKind, set: ImportedSet | null): string {
  return `${IMPORTED_KIND_TEXT[kind]}: ${set == null ? "none" : `${set.file} (${countText(set.question_count)})`}`
}

/**
 * A question set as the plan would hold it, or null when it can't be: unreadable (an error), no kind, no count, no
 * file version, or a ref that doesn't end in a YAML file name.
 */
export function importedSetOf(info: QuestionSetInfo): ImportedSet | null {
  const file = info.ref.split("/").pop() ?? ""
  if (info.error != null || info.kind == null || !/^[^/]+\.ya?ml$/.test(file)) return null
  if (typeof info.question_count !== "number" || !Number.isSafeInteger(info.question_count) || info.question_count < 1) return null
  if (typeof info.version !== "string" || !/^[0-9a-f]{64}$/.test(info.version)) return null
  return { kind: info.kind, file, ref: info.ref, version: info.version, question_count: info.question_count }
}

/** The sets that can be added: importable, of a kind the plan doesn't hold yet. One per kind. */
export function addableSetsOf(sets: readonly QuestionSetInfo[], held: ImportedSets): ImportedSet[] {
  return sets.flatMap((info) => {
    const set = importedSetOf(info)
    return set != null && held[set.kind] == null ? [set] : []
  })
}
