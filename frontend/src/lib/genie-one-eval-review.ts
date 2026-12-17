/**
 * Pure helpers for F-093'sby pattern (api 1.16
 * `listScopePatterns` and `decidePattern`): copy, the fail-closed checks that a
 * reply is for what was asked (F-092's adoption rule, `same` and `matches`), and
 * which patterns are suggested. Copy follows the ux-spec (Step 4's Review
 * (optional) block, the Scope: Benchmark screen's Start review line, the Review
 * cards row) and the approved mock-up.
 */
import type {
  InventoryKind, InventoryLine, KeyStrength, PatternCard, PatternCheck, PatternDecision, PatternDecisionRequest, PatternList,
  RouteAssetRef, SetAsideQuestion,
} from "@/types"
import { checkLabel } from "@/lib/genie-one-eval"
import { assetDisplayName, refNameKey } from "@/lib/genie-one-eval-display"
import { glossaryEntry } from "@/lib/genie-one-eval-glossary"
import { KEY_STRENGTH_LABEL, matches, questionShapeText } from "@/lib/genie-one-eval-scope"
import { keyWordOf } from "@/components/genie-one-eval/v2/benchmark/answer-key"
import { setAsideReasonWithWord } from "@/components/genie-one-eval/plan/plan-view"
import { assetKindText, kindCountText } from "@/components/genie-one-eval/scope/scope-copy"

export const REVIEW_HEADING_TEXT = "Review (optional)"
export const REVIEW_NOT_BUILT_TEXT = "Review isn't in this version yet."
export const NO_BENCHMARK_TO_REVIEW_TEXT = "No benchmark to review yet."
export const NOTHING_TO_REVIEW_TEXT = "Nothing to review in this benchmark."
export const PATTERNS_LOAD_ERROR_TEXT = "Couldn't load the patterns."
export const UNREADABLE_PATTERN_TEXT = "Couldn't read this pattern"
export const SKIP_REVIEW_TEXT = "Skip review"
export const NOT_REVIEWED_TEXT = "No approval required"
// Lane M24h (3 L3-24): the one rule (package/benchmark.yaml approval, a decision 4): a pattern that
// waits for approval is left out of every run until approved. Every review line says so; none says auto-qualified for it.
export const WAITING_NOT_REVIEWED_TEXT = "Left out until approved."
/** What Skip review does, by how many questions wait for approval. */
export function skipReviewNoteText(waitingQuestions: number): string {
  return waitingQuestions > 0 ? `${questionsText(waitingQuestions)} waiting for approval won’t be asked.` : "You’ll confirm before running."
}
/** The step's heading: optional only when nothing waits. */
export function reviewHeadingText(waitingPatterns: number): string {
  if (waitingPatterns <= 0) return REVIEW_HEADING_TEXT
  return `Review: ${waitingPatterns} ${waitingPatterns === 1 ? "pattern waits" : "patterns wait"} for your approval`
}
export const NO_KEY_TEXT = "No calculated answer to preview"
export const REASON_LABEL_TEXT = "Reason (optional)"
export const REASON_MAX_LENGTH = 2000
export const DECISION_SAVED_TEXT = "Decision saved."
export const DECISION_FAILED_TEXT = "Couldn't save the decision."
export const DECISION_UPSTREAM_TEXT = "Couldn't save the decision: a Databricks call failed."
export const DECISION_NOT_FOUND_TEXT = "This pattern isn't in the scope any more."
export const DECISION_UNCONFIRMED_TEXT = "The decision was sent, but the reply didn't confirm it. Reload to see what's stored."
/** benchmark 1.30: prepare excludes rejected matches even before the next generation. */
export const REJECTED_NOTE_TEXT = "New runs skip this pattern. The next generation retires its questions."
export const START_REVIEW_TEXT = "Start review"

// ----- api 1.63: the three sections, the card's words, the filters. -----

/** The three sections, in the mock's order; the headings and their notes. The section itself is the backend's. */
export const READY_HEADING_TEXT = "Ready to run"
export const READY_NOTE_TEXT = "Eligible to run. This doesn’t verify the expected answers."
export const APPROVAL_HEADING_TEXT = "Needs your approval"
export const SET_ASIDE_HEADING_TEXT = "Set aside"
export const SET_ASIDE_NOTE_TEXT = "These questions won’t be asked."
export const REJECTED_HEADING_TEXT = "Rejected patterns"
export const WHY_GOOD_TEXT = "Checks passed by this example"
export const WHY_NEEDS_TEXT = "What to check"
export const ANY_ASSET_TEXT = "Any asset"
export const FILTER_ALL_TEXT = "All"
export const FILTER_SINGLE_TEXT = "Single asset"
export const FILTER_CROSS_TEXT = "Cross-asset"
/** Continue navigates. It never starts a run or decides a pattern. */
export const continueText = (ready: number) => `Continue with ${ready} ready`
/** A check that passed, in words (benchmark.yaml qualification_checks, one per check id). */
export const CHECK_PASSED_TEXT: Readonly<Record<PatternCheck["check"], string>> = {
  deterministic: "Ran twice, the same answer",
  non_empty: "Returned rows",
  row_cap: "Small enough to check in full",
  literal_values: "Its filter values exist in the data",
  round_trip: "Asked back a second way, it returned the same answer (round trip)",
  degenerate_key: "Its measure has real values",
  quality: "Reads clearly, with one meaning (quality judge)",
  duplicate: "Not a repeat of another question",
  leaks_context: "Doesn't give the answer away",
}
/** A check that failed before its one repair pass, in words (api 1.63 approval reasons). */
export const CHECK_FAILED_TEXT: Readonly<Record<PatternCheck["check"], string>> = {
  deterministic: "The repeat run gave a different answer",
  non_empty: "The answer had no rows",
  row_cap: "The answer had too many rows to check in full",
  literal_values: "A filter value wasn't in the data",
  round_trip: "Asked back a second way, it gave a different answer",
  degenerate_key: "Its measure was empty",
  quality: "The quality judge read it more than one way",
  duplicate: "It repeated another question",
  leaks_context: "It gave the answer away",
}
/** Asset kinds in the order the objects count reads them. */
const OBJECT_KIND_ORDER: readonly string[] = ["table", "view", "metric_view", "genie_agent", "dashboard"]

export const questionsText = (n: number) => `${n} ${n === 1 ? "question" : "questions"}`
export const answerKeyRowsText = (n: number) => `Expected at generation: ${n} ${n === 1 ? "row" : "rows"}`
export const firstRowsText = (shown: number, total: number) => `First ${shown} of ${total} rows`
export const meansText = (restatement: string) => `Means: ${restatement}`
/** The heading's words live with their glossary term, so the ⓘ always matches them. */
export { RIGHT_ANSWER_TEXT } from "./genie-one-eval-glossary"
/** The review's why and what approving does (the approved mock; smoke R1). */
export const REVIEW_INTRO_TEXT =
  "Check the proposed ground truth. A pattern decision covers matching questions across versions. Unsure? Leave it waiting."
/** A card's fold: its answer key, what a right answer uses, and the Inferred why, one button for all three. */
export const SHOW_KEY_TEXT = "See ground truth"
/** The Ready patterns past the first two, folded under one disclosure: their count and their questions (the mock). */
export const moreReviewPatternsText = (n: number, questions: number) =>
  `Show ${n} more ${n === 1 ? "pattern" : "patterns"} (${questionsText(questions)})`
export const SHOW_SQL_TEXT = "Show SQL"
export const HIDE_SQL_TEXT = "Hide SQL"
export const AGENT_LINE_TEXT = "a Genie Agent"

/** The answer-inventory lines' words (api 1.56): one home for them, read by every screen that shows a line. */
export const INVENTORY_LABEL_TEXT: Readonly<Record<InventoryKind, string>> = {
  fact: "Facts", page: "Pages", snippet: "Snippets", read: "Reads", query: "Query", agent: "Handed to", tool: "Tools", behaviour: "Behaviour",
  check: "Check",  // api 1.59: a check with no line of its own
}
/** A rubric check's row (api 1.59): it reads by its rule's own text, never its ID. */
export const RULE_LABEL_TEXT = "Rule"
export const RULE_TEXT_UNKNOWN = "a rubric rule"
export const BEHAVIOUR_TEXT: Readonly<Record<NonNullable<InventoryLine["behaviour"]>, string>> = {
  answer: "answers; doesn't need to ask",
  partial: "answers in part",
  refusal: "declines to answer",
  clarify: "asks which the user means first",
  no_data: "says there's no data",
}

const rowsText = (n: number) => `${n} ${n === 1 ? "row" : "rows"}`

/**
 * One inventory line in words, and its SQL (shown only behind Show SQL). `names` is the question's one name source (W14,
 * W15): a ref's name as the question and its citations give it. A Genie Agent with no name is named by its kind, never
 * its ID; a read whose kind isn't named is a table (its Unity Catalog name, as the sources rule names it).
 */
export function inventoryLineText(line: InventoryLine, names: ReadonlyMap<string, string> = new Map()): { label: string; text: string; sql: string | null } {
  const label = INVENTORY_LABEL_TEXT[line.kind]
  const named = line.ref == null ? undefined : names.get(refNameKey(line.ref))
  switch (line.kind) {
    case "fact": {
      const rows = line.row_count == null ? "" : rowsText(line.row_count)
      return { label, text: [line.columns.join(", "), rows].filter((part) => part !== "").join(" · "), sql: null }
    }
    case "read":
    case "page":
    case "snippet":
    case "tool": {
      const kind = line.kind === "read" && line.asset_kind == null ? "table" : line.asset_kind
      const name = line.ref == null ? "" : (named ?? assetDisplayName(line.ref, kind))
      return { label, text: line.asset_kind == null ? name : `${name} · ${assetKindText(line.asset_kind)}`, sql: null }
    }
    case "query": {
      const by = line.group_by.length > 0 ? ` by ${line.group_by.join(", ")}` : ""
      const grain = line.time_grain == null ? "" : ` · per ${line.time_grain}`
      return { label, text: `${line.measure ?? "a query"}${by}${grain}`, sql: line.sql }
    }
    case "agent":
      // The agent's name, as the question names it; never its ID.
      return { label: line.observed_by === "citation" ? "Cited agent" : label, text: named ?? AGENT_LINE_TEXT, sql: null }
    case "check": {
      const ref = line.ref ?? ""
      if (ref.startsWith("rubric:")) return { label: RULE_LABEL_TEXT, text: line.values?.[0] ?? RULE_TEXT_UNKNOWN, sql: null }
      return { label, text: checkLabel(ref), sql: null }
    }
    case "behaviour":
      return { label, text: line.behaviour == null ? "" : BEHAVIOUR_TEXT[line.behaviour], sql: null }
  }
}

/** "Why Inferred: …", the glossary's explanation of the level, for an Inferred card; null for the other levels. */
export function whyKeyText(strength: KeyStrength): string | null {
  if (keyWordOf(strength) !== "inferred") return null
  const entry = glossaryEntry("inferred")
  return entry == null ? null : `Why Inferred: ${entry.explanation}.`
}

/** The Scope: Benchmark line: "Review by pattern (optional) · 3 patterns need a look". */
export function startReviewLineText(needALook: number): string {
  // A pattern needing a look waits for approval, and runs leave its questions out until then.
  if (needALook <= 0) return "Review by pattern (optional) · nothing waits for approval"
  const one = needALook === 1
  return `Review by pattern · ${needALook} ${one ? "pattern waits" : "patterns wait"} for your approval; runs leave ${one ? "its" : "their"} questions out`
}

/**
 * A pattern's title in words (ux-spec Step 4): "Net revenue (mv_revenue) · Comparison", or "Lookup on orders" when it
 * has no measure. The measure and shape come from the pattern_id (benchmark.yaml: `<asset>.<measure>:<shape>`, or
 * `agent.<agent_id>.<measure>:<shape>`, the measure folded to `[a-z0-9_.]`), the asset from the expected path's
 * first ref. A Genie Agent is named by its kind, never its ID.
 */
export function patternTitleText(patternId: string, path: readonly RouteAssetRef[] = [],
  columns: readonly { name: string; type_text?: string | null }[] = []): string {
  const at = patternId.lastIndexOf(":")
  if (at < 0) return patternId
  const concept = patternId.slice(0, at).split(".")
  const shape = questionShapeText(patternId.slice(at + 1))
  const agent = path[0]?.kind === "genie_agent" || (path.length === 0 && concept[0] === "agent" && concept.length >= 3)
  const measureParts = concept.slice(agent ? 2 : 1)
  // Lane M24h (3 L3-25): a measure folded from a whole path (several parts) is named by the key's measure column,
  // its last column; the other key columns are its grouping, in the asset's words. Never the folded path itself.
  const folded = measureParts.length > 1
  const measureColumn = columns.length > 0 ? columns[columns.length - 1].name : null
  const measure = folded ? (measureColumn != null ? measureWords([measureColumn]) : null) : measureWords(measureParts)
  const groups = (measure != null && columns.length > 1 ? columns.slice(0, -1) : [])
    .map((c) => c.name.split(/[_.]+/).filter((w) => w !== "").join(" ")).filter((w) => w !== "")
  const asset = agent ? "via a Genie Agent" : (path[0]?.ref.split(".").pop() || concept[0])
  if (measure == null) return agent ? `${shape} ${asset}` : `${shape} on ${asset}`
  return `${measure}${groups.length ? ` by ${groups.join(" and ")}` : ""} (${asset}) · ${shape}`
}

/** A folded measure in words: `net_revenue` reads "Net revenue", COUNT(*)'s `count___` "Row count"; a lookup none. */
function measureWords(parts: readonly string[]): string | null {
  const words = parts.join(".").split(/[_.]+/).filter((w) => w !== "")
  if (words.length === 0 || (words.length === 1 && words[0] === "lookup")) return null
  const text = words.length === 1 && words[0] === "count" ? "row count" : words.join(" ")
  return text.charAt(0).toUpperCase() + text.slice(1)
}

/** A decision as stored, in words; `null` is the pattern's default, never "approved". */
export function decisionText(decision: Pick<PatternDecision, "decision" | "decided_by"> | null, waiting = false): string {
  if (decision == null) return waiting ? WAITING_NOT_REVIEWED_TEXT : NOT_REVIEWED_TEXT
  switch (decision.decision) {
    case "approve": return `Approved by ${decision.decided_by}`
    case "reject": return `Rejected by ${decision.decided_by}`
    case "edit": return `Marked for edit by ${decision.decided_by}`
  }
}

/** A key value as text: a string as is, anything else as JSON, null as "null". */
export function cellText(value: unknown): string {
  if (typeof value === "string") return value
  const json = JSON.stringify(value)
  return json === undefined ? String(value) : json
}

/** Group thousands for a numeric preview only. No type guessing, currency inference or float conversion. */
export function expectedValueText(value: unknown, type: string | undefined): string {
  if (value === null) return "No value (null)"
  const text = cellText(value)
  if (!/^(?:tinyint|smallint|int|integer|bigint|float|double|decimal(?:\(\d+,\s*\d+\))?)$/i.test(type ?? "")) return text
  const amount = /^(-?)([1-9]\d{3,37})(\.\d+)?$/.exec(text)
  if (!amount) return text
  return amount[1] + amount[2].replace(/\B(?=(\d{3})+$)/g, ",") + (amount[3] ?? "")
}

// ----- Fail closed: a reply renders only when it is for what was asked. -----

const PATTERN_ID_PATTERN = /^[a-z0-9_.]{1,200}:(aggregation|lookup|comparison|time_filter|top_n)$/
const KEY_STRENGTHS: ReadonlySet<string> = new Set(Object.keys(KEY_STRENGTH_LABEL))
const DECISIONS: ReadonlySet<string> = new Set(["approve", "reject", "edit"])
const isCount = (value: unknown): value is number => typeof value === "number" && Number.isSafeInteger(value) && value >= 0
const isText = (value: unknown): value is string => typeof value === "string" && value !== ""
const isObject = (value: unknown): value is Record<string, unknown> => value != null && typeof value === "object" && !Array.isArray(value)
const isTime = (value: unknown): value is string => isText(value) && !Number.isNaN(Date.parse(value))
const INVENTORY_KINDS: ReadonlySet<string> = new Set(Object.keys(INVENTORY_LABEL_TEXT))
const ASSET_KINDS: ReadonlySet<string> = new Set(["genie_agent", "metric_view", "table", "view", "dashboard"])
const TIME_GRAINS: ReadonlySet<string> = new Set(["day", "week", "month", "quarter", "year"])
const BEHAVIOURS: ReadonlySet<string> = new Set(Object.keys(BEHAVIOUR_TEXT))
const isStrings = (value: unknown): value is string[] => Array.isArray(value) && value.every((v) => typeof v === "string")
const isNullOr = (value: unknown, test: (v: unknown) => boolean) => value === null || test(value)

/** One line of the answer inventory (api 1.56): a known kind, and every field typed as the contract types it. */
export function isInventoryLine(value: unknown): value is InventoryLine {
  if (!isObject(value) || !INVENTORY_KINDS.has(value.kind as string)) return false
  return isNullOr(value.ref, (v) => typeof v === "string") && isNullOr(value.asset_kind, (v) => ASSET_KINDS.has(v as string))
    && isStrings(value.columns) && isNullOr(value.row_count, isCount) && isNullOr(value.sql, (v) => typeof v === "string")
    && isNullOr(value.measure, (v) => typeof v === "string") && isStrings(value.group_by)
    && isNullOr(value.time_grain, (v) => TIME_GRAINS.has(v as string)) && isNullOr(value.behaviour, (v) => BEHAVIOURS.has(v as string))
}

/** A stored decision of exactly this scope and pattern. */
export function isDecisionOf(value: unknown, scopeId: string, patternId: string): value is PatternDecision {
  if (!isObject(value) || value.scope_id !== scopeId || value.pattern_id !== patternId) return false
  return DECISIONS.has(value.decision as string) && (value.reason === null || typeof value.reason === "string")
    && isText(value.decided_by) && isTime(value.decided_at)
}

// benchmark 1.21: a metric view can retain an earlier decision under the other spelling.
// Only validate a decision the server attached to a card; never infer one or loosen the PUT check.
// Paired with test_a_historical_decision_keeps_its_stored_id_in_review.
export const patternReadKey = (id: string) => id.replace(/^mv_(?=[^.])/, "")

export function relatedPatternText(n: number): string {
  return `This decision may also affect ${n} other ${n === 1 ? "question" : "questions"} with a matching pattern in this version.`
}

export function rejectionWarning(count: number, related: number): string {
  return `New runs will skip this pattern (${questionsText(count)} in this ${related ? "group" : "version"}). Future generations retire it. You can’t undo this here.`
}

function isKeyPreview(value: unknown): boolean {
  if (value === null) return true
  if (!isObject(value) || !isCount(value.row_count) || !Array.isArray(value.columns) || !Array.isArray(value.rows_sample)) return false
  return value.rows_sample.length <= (value.row_count as number) && value.columns.every((c) => isObject(c) && typeof c.name === "string")
    && value.rows_sample.every((row) => Array.isArray(row) && row.length === (value.columns as unknown[]).length)
}

/** A card the screen can show and decide: every field it renders well formed, and its decision this pattern's. */
/** A list of route asset refs, each with its kind and ref (api 1.63 expected_path, 1.66 SetAsideQuestion.assets). */
const isAssetRefs = (value: unknown): boolean =>
  Array.isArray(value) && value.every((p) => isObject(p) && isText(p.kind) && isText(p.ref))

export function isPatternCard(card: unknown, scopeId: string): card is PatternCard {
  if (!isObject(card) || typeof card.pattern_id !== "string" || !PATTERN_ID_PATTERN.test(card.pattern_id)) return false
  if (!isText(card.question) || typeof card.restatement !== "string" || !isCount(card.item_count) || card.item_count < 1) return false
  if (!KEY_STRENGTHS.has(card.key_strength as string) || !isKeyPreview(card.key_preview)) return false
  if (!isAssetRefs(card.expected_path)) return false
  // api 1.56: absent from an older backend reads as no lines; a present list is all lines, else the card is unreadable.
  if (card.expected_inventory !== undefined && !(Array.isArray(card.expected_inventory) && card.expected_inventory.every(isInventoryLine))) return false
  // api 1.63: the section, reasons, checks, domains and flag, when sent, are the contract's; a card that doesn't read is unreadable.
  if (!isSection(card)) return false
  if (card.decision === null) return true
  const storedId = isObject(card.decision) ? card.decision.pattern_id : null
  return typeof storedId === "string" && PATTERN_ID_PATTERN.test(storedId)
    && patternReadKey(storedId) === patternReadKey(card.pattern_id) && isDecisionOf(card.decision, scopeId, storedId)
}

const SECTIONS: ReadonlySet<string> = new Set(["ready", "needs_approval"])
const isCheckRow = (value: unknown): value is PatternCheck => isObject(value) && CHECK_ORDER_SET.has(value.check as string)
  && ["pass", "fail", "not_run"].includes(value.outcome as string) && (value.reason === null || typeof value.reason === "string")
const CHECK_ORDER_SET: ReadonlySet<string> = new Set(Object.keys(CHECK_PASSED_TEXT))

/** The 1.63 fields of a card, each absent (an older backend) or the contract's type. */
function isSection(card: Record<string, unknown>): boolean {
  if (card.section !== undefined && !SECTIONS.has(card.section as string)) return false
  if (card.approval_reasons !== undefined && !(Array.isArray(card.approval_reasons)
    && card.approval_reasons.every((r) => typeof r === "string" && /^(inferred|repaired:[a-z_]+)$/.test(r)))) return false
  if (card.checks !== undefined && !(Array.isArray(card.checks) && card.checks.every(isCheckRow))) return false
  if (card.domains !== undefined && !isStrings(card.domains)) return false
  return card.cross_asset === undefined || typeof card.cross_asset === "boolean"
}

/** One set-aside question (api 1.63): its item, question, first reason and the assets its route reads. */
export function isSetAsideQuestion(value: unknown): value is SetAsideQuestion {
  return isObject(value) && isText(value.item_id) && isText(value.question) && isText(value.reason) && isAssetRefs(value.assets) && typeof value.cross_asset === "boolean"
    && (value.undecidable === undefined || typeof value.undecidable === "string")  // api 1.210, optional
}

/**
 * `GET /patterns`: this scope, the version asked for (any version when none
 * was), and a list of cards in which no pattern_id appears twice. A card that
 * isn't readable stays in the list (`isPatternCard` decides how it shows).
 */
export function adoptPatternList(list: unknown, scopeId: string, benchmarkVersion?: number): list is PatternList {
  if (!isObject(list) || list.scope_id !== scopeId || !isCount(list.benchmark_version) || list.benchmark_version < 1) return false
  if (benchmarkVersion !== undefined && list.benchmark_version !== benchmarkVersion) return false
  if (!Array.isArray(list.patterns)) return false
  // Absence means the pre-1.70 projection. An explicit restricted view cannot contain a preview.
  if (list.viewer_is_owner !== undefined && typeof list.viewer_is_owner !== "boolean") return false
  if (list.viewer_is_owner === false && list.patterns.some((card) =>
    !isObject(card) || card.restatement !== "" || card.key_preview !== null ||
    (card.expected_inventory !== undefined && (!Array.isArray(card.expected_inventory) ||
      card.expected_inventory.some((line: unknown) => !isObject(line) || line.sql != null ||
        (line.values != null && (!Array.isArray(line.values) || line.values.length > 0))))))) return false
  // api 1.63: the version's set aside, when sent, every entry of its contract (else the reply is refused whole).
  if (list.set_aside !== undefined && !(Array.isArray(list.set_aside) && list.set_aside.every(isSetAsideQuestion))) return false
  const ids = list.patterns.map((card) => (isObject(card) ? card.pattern_id : undefined)).filter((id) => typeof id === "string")
  return new Set(ids).size === ids.length
}

/** `PUT /decision`: the decision stored for this scope and pattern, with exactly the decision and reason sent. */
export function adoptDecision(reply: unknown, scopeId: string, patternId: string, request: PatternDecisionRequest): reply is PatternDecision {
  return isDecisionOf(reply, scopeId, patternId) && matches(reply, { decision: request.decision, reason: request.reason ?? null })
}

/** The section a card is in, as the backend sent it (api 1.63); absent reads as Ready, as the contract says. */
const sectionOf = (card: PatternCard): "ready" | "needs_approval" => card.section ?? "ready"

/**
 * The three sections of the review (the mock): a rejected card sits under Rejected by you, whatever its section; the
 * rest are the backend's Ready or Needs your approval. The screen never re-derives the section itself.
 */
export function groupBySection(cards: readonly PatternCard[]): { ready: PatternCard[]; needsApproval: PatternCard[]; rejected: PatternCard[] } {
  const groups = { ready: [] as PatternCard[], needsApproval: [] as PatternCard[], rejected: [] as PatternCard[] }
  for (const card of cards) {
    if (card.decision?.decision === "reject") groups.rejected.push(card)
    else if (sectionOf(card) === "needs_approval") groups.needsApproval.push(card)
    else groups.ready.push(card)
  }
  return groups
}

/** Whether a card waits for a look: the backend's needs-approval section and no decision, there or made since. */
const waits = (card: PatternCard, decided: Readonly<Record<string, PatternDecision>>) =>
  sectionOf(card) === "needs_approval" && card.decision == null && decided[card.pattern_id] == null

/** Patterns that need a look: the backend's needs-approval cards. */
export function needsALook(cards: readonly PatternCard[]): number {
  return cards.filter((card) => waits(card, NONE_DECIDED)).length
}

const NONE_DECIDED: Readonly<Record<string, PatternDecision>> = {}

/**
 * The pattern_ids that wait for a look: the one source the Benchmark's "Needs review" chip and its
 * "Review by pattern" line both read, so the two never disagree. `decided` holds decisions made on the screen since
 * the list was read.
 */
export function waitingPatternsOf(cards: readonly PatternCard[], decided: Readonly<Record<string, PatternDecision>> = NONE_DECIDED): ReadonlySet<string> {
  return new Set(cards.filter((card) => waits(card, decided)).map((card) => card.pattern_id))
}

/** The Ready questions, the number Continue runs with (questions, not patterns; a rejected card is never Ready). */
export function readyQuestions(cards: readonly PatternCard[]): number {
  return groupBySection(cards).ready.reduce((total, card) => total + card.item_count, 0)
}

/** The filter the review's chips set: single or cross-asset (the backend's flag) and one asset (a ref of its path). */
export interface ReviewFilter {
  shape: "all" | "single" | "cross"
  asset: string | null
}

export function reviewFilterMatches(card: Pick<PatternCard, "cross_asset" | "expected_path">, filter: ReviewFilter): boolean {
  if (filter.shape === "single" && card.cross_asset) return false
  if (filter.shape === "cross" && !card.cross_asset) return false
  return filter.asset == null || card.expected_path.some((ref) => ref.ref === filter.asset)
}

/** The asset chips: the distinct refs of every card's path, sorted. */
export function assetRefsOf(cards: readonly Pick<PatternCard, "expected_path">[]): RouteAssetRef[] {
  // api 1.66: each with its kind, so a filter chip names it through assetDisplayName, never its raw ref.
  const byRef = new Map(cards.flatMap((card) => card.expected_path.map((ref) => [ref.ref, ref] as const)))
  return [...byRef.values()].sort((a, b) => a.ref.localeCompare(b.ref))
}

/** The card's approval reasons in words (api 1.63): Inferred's glossary why, and a repaired check's failure. */
export function approvalReasonWords(card: Pick<PatternCard, "approval_reasons" | "key_strength">): string[] {
  return (card.approval_reasons ?? []).map((reason) => {
    if (reason === "inferred") return "The calculation or source needs confirmation."
    const check = reason.slice("repaired:".length) as PatternCheck["check"]
    const failed = Object.hasOwn(CHECK_FAILED_TEXT, check) ? CHECK_FAILED_TEXT[check] : checkLabel(check)
    return `${failed} before repair. Check the revised example.`
  })
}

/** The checks the card passed, in words, in the contract's order (the card's checks are already in it). */
export function passedCheckWords(card: Pick<PatternCard, "checks">): string[] {
  return (card.checks ?? [])
    .filter((c) => c.outcome === "pass")
    .map((c) => CHECK_PASSED_TEXT[c.check])
}

/** "3 objects: 2 tables, 1 metric view": the path's assets counted by kind, tables first. */
export function objectsText(path: readonly RouteAssetRef[]): string {
  const counts = new Map<string, number>()
  for (const ref of path) counts.set(ref.kind, (counts.get(ref.kind) ?? 0) + 1)
  const kinds = [...counts.keys()].sort((a, b) => OBJECT_KIND_ORDER.indexOf(a) - OBJECT_KIND_ORDER.indexOf(b))
  const total = path.length
  return `${total} ${total === 1 ? "object" : "objects"}: ${kinds.map((kind) => kindCountText(kind, counts.get(kind) ?? 0)).join(", ")}`
}

/** "Cross-asset · 2 domains" from two domains up; none for one or none. */
export function crossAssetText(domains: readonly string[]): string | null {
  return domains.length >= 2 ? `Cross-asset · ${domains.length} domains` : null
}

/** One set-aside question's reason in the set-aside words (the one reason-words map, plan-view's). */
export const setAsideReasonWords = (reason: string, undecidable?: string | null) =>
  setAsideReasonWithWord(reason, undecidable)  // api 1.210: an undecidable check's word

/** The review's own section counts (api 1.63): questions per section, and the set-aside count; the wizard's band reads them. */
export interface ReviewSections {
  ready: number
  needsApproval: number
  setAside: number
  /** Questions of patterns the user rejected: generated, in no section the band names. */
  rejected: number
  /** Pre-walk 4.9: the benchmark version these counts are of, so the band never shows another version's. */
  benchmarkVersion?: number
}

const questionsIn = (cards: readonly PatternCard[]): number => cards.reduce((total, card) => total + card.item_count, 0)

/** The version size counts kept questions, including rejected ones. Set-aside examples are a separate, partial list. */
export function reviewCountsMatch(sections: ReviewSections, kept?: number | null, setAside?: number | null): boolean {
  const total = sections.ready + sections.needsApproval + sections.rejected
  return [sections.ready, sections.needsApproval, sections.rejected, sections.setAside, total].every(isCount) &&
    (kept == null || total === kept) && (setAside == null || (isCount(setAside) && sections.setAside <= setAside))
}

/** The counts of one loaded review: each section's questions (the backend's `section`), and the set-aside list's length. */
export function reviewSectionsOf(cards: readonly PatternCard[], setAside: readonly SetAsideQuestion[]): ReviewSections {
  const groups = groupBySection(cards)
  return {
    ready: questionsIn(groups.ready),
    needsApproval: questionsIn(groups.needsApproval),
    setAside: setAside.length,
    rejected: questionsIn(groups.rejected),
  }
}
