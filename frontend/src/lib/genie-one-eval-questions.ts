/**
 * The Questions table and Question panel (ux-spec Screens 6 and 8; WI-UX2-05,
 * WI-UX2-06): what each question's answer was, the chips and filters, which
 * live in the URL as tokens, the default sort, and the panel's plain words.
 * Published results use the run's own IDs. Review chips reflect personal
 * decisions where present and otherwise use the server's answer verdict.
 */
import { reasonText } from "./genie-one-eval"
import type { Tone } from "./genie-one-eval-v2"
import type { CheckOutcome, CheckScore, DraftPersonaExpectation, ObservationView, QuestionDetail, QuestionResult, Recommendation, RunChanges } from "@/types"

export const ANSWER_CHECK = "rows_match"

/** the ground truth's labels, the question workspace's words, one source for the Screens and Chat. */
export const GROUND_TRUTH_LABELS = {
  answer: "Expected answer", facts: "Expected facts", sources: "Expected sources", tools: "Expected tools",
} as const

/** What a persona should get, in words: the one map the workspace's persona editor and Chat read. */
export const PERSONA_EXPECT_WORDS: Readonly<Record<DraftPersonaExpectation["expect"], string>> = {
  answer: "Should answer", partial: "Should answer in part", refusal: "Should refuse",
}

export type AnswerState = "right" | "wrong" | "not_evaluable" | "not_asked"

/**
 * A question's answer, as the judges decided it; unasked only in a run that stopped. Lane M24d (the pre-'s
 * P0 2.1; api 1.144): it is the server's one answer verdict (`answer_outcome`, rules/answer.py: rows_match, facts then
 * the Correctness judge, the Correctness judge alone, or a conversation's verdict), and never re-derived from the checks
 * here, so a facts-only question or a Chat question saved Right reads as the headline counts it. A person's own verdict
 * is composed over it by finalAnswerOf.
 */
export function answerStateOf(question: { answer_outcome?: "pass" | "fail" | null; repeats: readonly unknown[] },
  stopped: boolean): AnswerState {
  if (question.answer_outcome === "pass") return "right"
  if (question.answer_outcome === "fail") return "wrong"
  return stopped && question.repeats.length === 0 ? "not_asked" : "not_evaluable"
}

export const ANSWER_STATE_DISPLAY: Readonly<Record<AnswerState, { icon: string; word: string; tone: Tone }>> = {
  right: { icon: "✓", word: "Right", tone: "right" },
  wrong: { icon: "✕", word: "Wrong", tone: "wrong" },
  not_evaluable: { icon: "?", word: "Not evaluable", tone: "neutral" },
  not_asked: { icon: "–", word: "Not asked (run stopped)", tone: "neutral" },
}

/**
 * A person's own verdict on an answer is final where one exists. Your Right or Wrong (every
 * repeat you judged agreeing) is the answer's outcome; otherwise the judges' outcome stands. The judges' outcome is
 * shown beside yours, never over it. `yours` comes from the run's one verdicts read (api listRunVerdicts).
 */
export function finalAnswerOf(judged: AnswerState, yours: "right" | "wrong" | "varied" | "none" | null | undefined):
  { state: AnswerState; by: "you" | "judges" } {
  return yours === "right" || yours === "wrong" ? { state: yours, by: "you" } : { state: judged, by: "judges" }
}

/** Your verdict on a question's answers in one run: one Right or Wrong over every repeat you judged, or neither. */
export type YourVerdict = "right" | "wrong" | "varied" | "none"

/** Each question's verdict of yours, from the run's verdicts by ref ({run_id}:{question_id}:{repeat}) and an overlay
 *  of verdicts recorded since. Lane M24d: one helper for the workspace, the run table and the panel. */
export function yourVerdicts(runId: string, read: readonly { ref: string; verdict: "right" | "wrong" | null }[],
  overlay: Readonly<Record<string, "right" | "wrong">> = {}): Map<string, YourVerdict> {
  const byRef = new Map<string, "right" | "wrong" | null>(read.map((v) => [v.ref, v.verdict]))
  for (const [ref, v] of Object.entries(overlay)) byRef.set(ref, v)
  const seen = new Map<string, Set<"right" | "wrong">>()
  for (const [ref, v] of byRef) {
    const head = `${runId}:`
    const cut = ref.lastIndexOf(":")
    if (!ref.startsWith(head) || cut <= head.length) continue
    const questionId = ref.slice(head.length, cut)
    const set = seen.get(questionId) ?? new Set()
    if (v != null) set.add(v)
    seen.set(questionId, set)
  }
  const out = new Map<string, YourVerdict>()
  for (const [questionId, set] of seen) out.set(questionId, set.size === 0 ? "none" : set.size > 1 ? "varied" : [...set][0])
  return out
}

/** Lane M24d (the what a screen says when your verdicts couldn't be read. */
export const YOUR_VERDICTS_UNREAD_TEXT = "Couldn't read your verdicts on this run, so the judges' outcomes show."

export const ANSWERS_VARIED_TEXT = "◑ Answers varied"

/** Where the question moved since the baseline, from `GET /runs/{run_id}/changes`. */
export type ChangeState = "regressed" | "improved" | "unchanged" | "new" | null

export function changeIndex(changes: RunChanges | null): Map<string, Exclude<ChangeState, null>> {
  const out = new Map<string, Exclude<ChangeState, null>>()
  if (changes == null) return out
  for (const id of changes.regressed_ids ?? []) out.set(id, "regressed")
  for (const id of changes.improved_ids ?? []) out.set(id, "improved")
  for (const id of changes.unchanged_ids ?? []) out.set(id, "unchanged")
  for (const id of changes.new_ids ?? []) out.set(id, "new")
  return out
}

export const CHANGE_CELL: Readonly<Record<Exclude<ChangeState, null>, string>> = {
  regressed: "▼ was right",
  improved: "▲ was wrong",
  unchanged: "= same",
  new: "New",
}

// ── Chips and filters ────────────────────────────────────────────────────────

export type QuestionChip = "wrong" | "regressed" | "improved" | "not_evaluable" | "not_asked"

export const CHIPS: readonly QuestionChip[] = ["wrong", "regressed", "improved", "not_evaluable", "not_asked"]

export const CHIP_LABEL: Readonly<Record<QuestionChip | "all", string>> = {
  all: "All",
  wrong: "✕ Wrong",
  regressed: "✕ Regressed",
  improved: "✓ Improved",
  not_evaluable: "? Not evaluable",
  not_asked: "Not asked",
}

/**
 * A filter in the URL (`?filter=a,b`, AND): `is:<chip>` (and `is:unchanged`,
 * from the summary's unchanged count), `cause:<category>`, `owner:<role>`,
 * `measure:<measure id>`, `route:<route_match reason>`. Anything else is kept in the URL but matches nothing,
 * so a link from a newer version never widens to every question.
 */
export type FilterToken = string

export const IS_UNCHANGED = "is:unchanged"

export function chipToken(chip: QuestionChip): FilterToken {
  return `is:${chip}`
}

export function chipOfToken(token: FilterToken): QuestionChip | null {
  const value = token.startsWith("is:") ? token.slice(3) : null
  return value != null && (CHIPS as readonly string[]).includes(value) ? value as QuestionChip : null
}

/**
 * A source that couldn't be read (failed, not built, or describing another
 * pair): its filters match nothing and its counts are unknown, never 0.
 */
export const UNAVAILABLE = "unavailable"

/** A filter's source: null while it loads, UNAVAILABLE when it can't be read. */
export type Source<T> = T | null | typeof UNAVAILABLE

export type ChangeMap = ReadonlyMap<string, Exclude<ChangeState, null>>

/** The question IDs a cause, owner or measure token names. */
export interface FilterSources {
  recommendations: Source<readonly Recommendation[]>
  /** Each measure's failed question IDs, from the scorecard. */
  measures: Source<Readonly<Record<string, readonly string[]>>>
  /** From `GET /changes`; UNAVAILABLE also when the run isn't comparable. */
  changes: Source<ChangeMap>
}

function evidenceIds(rec: Recommendation): string[] {
  const ids = rec.evidence.question_ids
  return Array.isArray(ids) ? ids.filter((x): x is string => typeof x === "string") : []
}

/** The questions a token keeps; null when the source it reads hasn't loaded. */
export function tokenIds(token: FilterToken, sources: FilterSources): Set<string> | null {
  const [kind, ...rest] = token.split(":")
  const value = rest.join(":")
  if (kind === "cause" || kind === "owner") {
    const recs = sources.recommendations
    if (recs == null) return null
    if (recs === UNAVAILABLE) return new Set()
    return new Set(recs.filter((r) => (kind === "cause" ? r.category : r.owner_role) === value).flatMap(evidenceIds))
  }
  if (kind === "measure") {
    const measures = sources.measures
    if (measures == null) return null
    const ids = measures !== UNAVAILABLE && Object.hasOwn(measures, value) ? measures[value] : null
    return new Set(Array.isArray(ids) ? ids : [])
  }
  return new Set()
}

/** The token's source, when it reads one: what a no-match state must name when that source failed. */
export function sourceOf(token: FilterToken): keyof FilterSources | null {
  const chip = chipOfToken(token)
  if (chip === "regressed" || chip === "improved" || token === IS_UNCHANGED) return "changes"
  if (token.startsWith("cause:") || token.startsWith("owner:")) return "recommendations"
  if (token.startsWith("measure:")) return "measures"
  return null
}

export interface Row {
  question: QuestionResult
  state: AnswerState
  by?: "you" | "judges"
  change: ChangeState
}

/**
 * The route stage a question opens at: the diagnosis's stage, else the repeat's first stage the path
 * missed, so an off-route question that passed still opens where its path left the route. Null when neither is known.
 */
export function divergedStageOf(detail: { miss_stage?: string | null }, observation: Pick<ObservationView, "route"> | null): string | null {
  return detail.miss_stage ?? observation?.route?.find((s) => s.status === "miss")?.stage ?? null
}

/** The route check whose reason a `route:` token names (api 1.61's route_and_relay, per question). */
const ROUTE_CHECK = "route_match"
const ROUTE_TOKEN = "route:"

/** Resolve each list of IDs once, not once per row. */
function predicate(token: FilterToken, sources: FilterSources): ((row: Row) => boolean) | null {
  const chip = chipOfToken(token)
  if (chip === "regressed" || chip === "improved" || token === IS_UNCHANGED) {
    if (sources.changes == null) return null
    if (sources.changes === UNAVAILABLE) return () => false
    return (row) => row.change === (token === IS_UNCHANGED ? "unchanged" : chip)
  }
  if (chip === "not_evaluable") return (row) => row.state === "not_evaluable" || row.state === "not_asked"
  if (chip != null) return (row) => row.state === chip
  // `route:<reason>`: the questions whose route_match check gave that reason (off_route, deprecated_cited).
  if (token.startsWith(ROUTE_TOKEN)) return (row) => row.question.checks.some((c) => c.check_id === ROUTE_CHECK && c.reason === token.slice(ROUTE_TOKEN.length))
  const ids = tokenIds(token, sources)
  return ids == null ? null : (row) => ids.has(row.question.question_id)
}

/** The rows every token keeps (AND); null while one of them can't be told. */
export function filterRows(rows: readonly Row[], tokens: readonly FilterToken[], sources: FilterSources): Row[] | null {
  const predicates: ((row: Row) => boolean)[] = []
  for (const token of tokens) {
    const matches = predicate(token, sources)
    if (matches == null) return null
    predicates.push(matches)
  }
  return rows.filter((row) => predicates.every((matches) => matches(row)))
}

/** A chip's count: null while its source loads, UNAVAILABLE when it can't be read. */
export type ChipCount = number | null | typeof UNAVAILABLE

/**
 * The current review's chip counts: Wrong is the evaluable questions
 * that didn't pass, Not evaluable every other (unasked included), Regressed
 * and Improved the changes route's IDs.
 */
export function chipCounts(rows: readonly Row[], changes: FilterSources["changes"]): Record<QuestionChip | "all", ChipCount> {
  const count = (fn: (r: Row) => boolean) => rows.filter(fn).length
  const changed = (state: "regressed" | "improved"): ChipCount =>
    changes == null || changes === UNAVAILABLE ? changes : count((r) => r.change === state)
  return {
    all: rows.length,
    wrong: count((r) => r.state === "wrong"),
    not_evaluable: count((r) => r.state === "not_evaluable" || r.state === "not_asked"),
    not_asked: count((r) => r.state === "not_asked"),
    regressed: changed("regressed"),
    improved: changed("improved"),
  }
}

// ── Sort ─────────────────────────────────────────────────────────────────────

export type QuestionSort = "attention" | "question" | "id"

export const SORT_LABEL: Readonly<Record<QuestionSort, string>> = {
  attention: "Needs attention first",
  question: "Question, A to Z",
  id: "Question ID",
}

export function sortOf(raw: string | undefined): QuestionSort {
  return raw === "question" || raw === "id" ? raw : "attention"
}

function attentionRank(row: Row): number {
  if (row.change === "regressed") return 0
  if (row.state === "wrong") return 1
  if (row.state === "not_evaluable" || row.state === "not_asked") return 2
  return 3
}

/** The default puts Regressed, then Wrong, then Not evaluable first; ties by question ID. */
export function sortRows(rows: readonly Row[], sort: QuestionSort): Row[] {
  const byId = (a: Row, b: Row) => a.question.question_id.localeCompare(b.question.question_id)
  const copy = [...rows]
  if (sort === "question") return copy.sort((a, b) => a.question.question.localeCompare(b.question.question) || byId(a, b))
  if (sort === "id") return copy.sort(byId)
  return copy.sort((a, b) => attentionRank(a) - attentionRank(b) || byId(a, b))
}

// ── Plain words ──────────────────────────────────────────────────────────────

type AnswerSummary = Pick<QuestionDetail, "checks" | "answer_outcome" | "conversation" | "turns">

/** Pick one published comparison to explain next to the verdict, not again in the findings. */
export function answerBasisCheck(detail: AnswerSummary) {
  if (detail.turns?.length || (detail.answer_outcome !== "pass" && detail.answer_outcome !== "fail")) return
  for (const id of [ANSWER_CHECK, "facts_match", "correctness"]) {
    const check = detail.checks.find((c) => c.check_id === id && c.outcome === detail.answer_outcome)
    if (check) return check
  }
}

export function calculationMatched(detail: AnswerSummary) {
  return !detail.conversation && detail.answer_outcome === "pass" && answerBasisCheck(detail)?.check_id === ANSWER_CHECK
}

/** Qualify the published result only. A personal Right or Wrong remains the person's own words. */
export function resultLabel(detail: AnswerSummary, word: string) {
  if (word !== "Right" || !calculationMatched(detail)) return word
  return detail.checks.some((c) => c.check_id === "citation_match" && c.outcome === "fail")
    ? "Right by calculation" : "Calculation matched"
}

/** Only a complete single cell can be shown as the reference figure beside the response. */
export function referenceFigure(detail: Pick<QuestionDetail, "reference" | "redaction">) {
  const result = detail.reference?.result
  if (detail.redaction || result?.row_count !== 1 || result.rows_cut !== false || result.columns.length !== 1
    || result.rows.length !== 1 || result.rows[0]?.length !== 1) return null
  return `${result.columns[0]}: ${String(result.rows[0][0])}`
}

/** Explain a review separately from recorded checks. An answer verdict alone never proves a row comparison. */
export function whyLine(row: Row): string {
  if (row.state === "not_asked") return "The run stopped before this question was asked."
  const original = answerStateOf(row.question, false)
  if (row.state !== original) {
    return `You marked ${ANSWER_STATE_DISPLAY[row.state].word} · This run: ${resultLabel(row.question, ANSWER_STATE_DISPLAY[original].word)}`
  }
  const { checks, answer_outcome } = row.question
  const rows = checks.find((c) => c.check_id === ANSWER_CHECK)
  if (row.state === "not_evaluable") {
    return (rows?.outcome === "not_evaluable" && reasonText(rows.reason, rows)) || "Review answer"
  }
  if (row.state === "right" && checks.some((c) => c.check_id === "citation_match" && c.outcome === "fail")) {
    return "Missing a required citation"
  }
  if (rows && rows.outcome === answer_outcome) {
    return rows.outcome === "pass" ? "Matched the reference" : reasonText(rows.reason, rows) ?? "Results check failed"
  }
  if (row.state === "wrong" && checks.some((c) => c.check_id === "facts_match" && c.outcome === "fail" && c.reason === "expected_value_missing")) {
    return "Expected value missing"
  }
  if (checks.some((c) => c.check_id === "correctness" && c.outcome === answer_outcome)) {
    return answer_outcome === "pass" ? "AI found a match with the expected answer" : "AI found a difference from the expected answer"
  }
  return "Review answer"
}

/**
 * The answer check's score on a repeat that decided it: the first that failed, else the first
 * that passed, else the first. A right answer is decided by a pass, never by a repeat that wasn't
 * graded.
 */
export function decidingScore(repeats: readonly ObservationView[], checkId = ANSWER_CHECK): CheckScore | null {
  const scores = repeats.flatMap((r) => r.scores.filter((s) => s.check_id === checkId && s.repeat === r.repeat))
  return scores.find((s) => s.outcome === "fail") ?? scores.find((s) => s.outcome === "pass") ?? scores[0] ?? null
}

function num(value: unknown): number | null {
  return typeof value === "number" && Number.isFinite(value) ? value : null
}

function isRecord(value: unknown): value is Record<string, unknown> {
  return value != null && typeof value === "object" && !Array.isArray(value)
}

/**
 * The deciding query item's evidence. exact.rows_match@1 records a pass's at
 * the top and every compared item of a fail or a not-evaluable under `items`;
 * the deciding one is the first whose outcome and reason are the score's. None is: nothing (a
 * not-evaluable's items each failed for their own reason, and no one of them is its verdict).
 */
export function answerEvidence(score: CheckScore | null): Record<string, unknown> {
  const evidence = score?.evidence ?? {}
  const items = Array.isArray(evidence.items) ? evidence.items.filter(isRecord) : []
  if (items.length === 0) return evidence
  return items.find((i) => i.outcome === score?.outcome && i.reason === score?.reason) ?? {}
}

/** The query item the answer check decided on, when it recorded one. */
export function answerItemId(score: CheckScore | null): string | null {
  const id = answerEvidence(score).item_id
  return typeof id === "string" && id ? id : null
}

/**
 * The verdict sentence for a wrong answer, from the deciding check's evidence
 * (exact.rows_match@1), never from a model.
 */
export function wrongSentence(score: CheckScore | null, combined: CheckOutcome | null): string {
  const evidence = answerEvidence(score)
  const reason = score?.reason ?? combined?.reason ?? null
  if (reason === "row_count") {
    const got = num(evidence.row_count)
    const want = num(evidence.reference_row_count)
    if (got != null && want != null) return `Genie One returned ${rowsText(got)}; the reference returns ${rowsText(want)}.`
  }
  if (reason === "column_count") {
    const got = num(evidence.columns)
    const want = num(evidence.reference_columns)
    if (got != null && want != null) return `Genie One returned ${columnsText(got)}; the reference returns ${columnsText(want)}.`
  }
  if (reason === "no_sql") return "Genie One's answer ended without a query; the reference returns rows."  // any final status (review B P3-2)
  const diff = firstDifference(score)
  if (reason === "rows_differ" && diff != null) return `Genie One's rows differ from the reference, first at row ${diff.index + 1}.`
  const words = reasonText(reason, combined)
  return words ? `Genie One's answer didn't match the reference: ${lowerFirst(words)}.` : "Genie One's answer didn't match the reference."
}

function lowerFirst(text: string): string {
  return text.length > 1 && text[1] !== text[1].toUpperCase() ? text[0].toLowerCase() + text.slice(1) : text
}

export function rowsText(n: number): string {
  return n === 1 ? "1 row" : `${n} rows`
}

function columnsText(n: number): string {
  return n === 1 ? "1 column" : `${n} columns`
}

export interface FirstDifference {
  index: number
  row: unknown[]
  referenceRow: unknown[]
}

/** The first differing row the answer check recorded, Genie One's beside the reference's. */
export function firstDifference(score: CheckScore | null): FirstDifference | null {
  const diff = answerEvidence(score).first_difference
  if (!isRecord(diff)) return null
  const { index, row, reference_row: referenceRow } = diff as Record<string, unknown>
  if (typeof index !== "number" || !Array.isArray(row) || !Array.isArray(referenceRow)) return null
  return { index, row, referenceRow }
}

/** The reference column no answer column reproduced: by name, else by its 1-based position. */
export type UnmatchedColumn = { name: string } | { position: number } | "no_pairing"

/**
 * Why the reference's rows weren't reproduced when the check paired columns:
 * the reference column no answer column reproduced, or that no one pairing
 * fitted every row. Null when the check recorded neither.
 */
export function unmatchedColumn(score: CheckScore | null): UnmatchedColumn | null {
  const evidence = answerEvidence(score)
  if (!("unmatched_reference_column" in evidence)) return null
  const column = evidence.unmatched_reference_column
  if (column === null) return "no_pairing"
  if (!isRecord(column)) return null
  if (typeof column.name === "string" && column.name.trim()) return { name: column.name }
  return typeof column.index === "number" && Number.isInteger(column.index) && column.index >= 0 ? { position: column.index + 1 } : null
}

export const NO_PAIRING_TEXT = "Each reference column matches some column of the answer, but no one pairing of them matches every row."

/** The reference's side when the check recorded nothing to show of it. */
export const NOTHING_RECORDED_TEXT = "The check didn't record the reference's rows."

/** A cell as text: null reads "null", never blank. */
export function cellText(value: unknown, column: string | null = null): string {
  if (value === null || value === undefined) return "null"
  // A year column's value is never reformatted (run 5bfde345's "yr"; a "year" or "<x>_year").
  if (column != null && YEAR_COLUMN.test(column)) return typeof value === "object" ? JSON.stringify(value) : String(value)
  // Walk 3: a float reads as a number, never its binary tail; a whole number, a year among
  // them, is left as written (2020, not 2,020). Lane Q27i: so does a number the result sends as a string (every value
  // of run 5bfde345's result is one): "5686949.720000001" is 5,686,949.72.
  const number = typeof value === "string" && DECIMAL.test(value) ? Number(value) : value
  if (typeof number === "number" && Number.isFinite(number) && !Number.isInteger(number)) {
    return number.toLocaleString("en-US", { maximumFractionDigits: 2 })
  }
  return typeof value === "object" ? JSON.stringify(value) : String(value)
}

// A plain decimal written as text, nothing around it (no exponent, sign only in front): the only string read as a number.
const DECIMAL = /^-?\d+\.\d+$/
const YEAR_COLUMN = /^(yr|year|.*_year)$/i

/** A year column ("yr", "year", "<x>_year"), whose values are never reformatted. */
export const isYearColumn = (column: string): boolean => YEAR_COLUMN.test(column)

/** Display the recorded JUDGE-1 pick, not the outcome of a different check or repeat. */
function referencePick(repeat: ObservationView): unknown {
  return repeat.scores.find((s) => s.check_id === "reference_wrong" && s.repeat === repeat.repeat
    && s.grader_kind === "ai" && (s.outcome === "pass" || s.outcome === "fail"))?.evidence?.pick
}

export function keyLooksWrong(repeats: readonly ObservationView[]): boolean {
  return repeats.some((r) => referencePick(r) === "reference_wrong")
}

export const KEY_WRONG_TEXT = "The AI review questioned the ground truth. It couldn’t confirm Genie One’s answer."

/** The adjudicator's explanation only. It doesn't change the verdict, retire a question or route a fix. */
export function referenceReviewText(repeat: ObservationView): string | null {
  switch (referencePick(repeat)) {
    case "reference_wrong": return KEY_WRONG_TEXT
    case "genie_one_correct": return "The AI review favored Genie One’s answer over the ground truth."
    case "both_right": return "The AI review found two valid readings of the question."
    case "neither": return "The AI review questioned both the ground truth and Genie One’s answer."
    case "none_of_these": return "The AI review couldn’t tell which answer was right."
    default: return null
  }
}

/** A right answer whose sources check failed: what it cited, and what it should have. */
export function offRoute(question: Pick<QuestionResult, "checks">, repeats: readonly ObservationView[]): { used: string | null; expected: string | null } | null {
  if (question.checks.find((c) => c.check_id === "citation_match")?.outcome !== "fail") return null
  const first = repeats.find((r) => r.citations.length > 0 || r.missing.length > 0) ?? null
  return { used: first?.citations[0]?.label ?? null, expected: first?.missing[0]?.label ?? null }
}

/**
 * The repeats' words, the one source for the table, the panel and the note. `agree` is whether the verdicts agree.
 * `inconsistent` is the question's own flag (the combined verdict's: repeats differ on the verdict, the headline values or
 * the citations, which is what the repeatability figure counts). So: verdicts differ, "Answers varied: repeat 1 right,
 * repeat 2 wrong"; verdicts agree and the content differed, "Answers differed, both right" (never "varied"); verdicts
 * agree and match, "Both repeats right".
 */
export function repeatsText(repeats: readonly ObservationView[], inconsistent = false): { agree: boolean; differed: boolean; text: string } {
  const words = repeats.map((r) => {
    const s = r.scores.find((x) => x.check_id === ANSWER_CHECK && x.repeat === r.repeat)
    return { repeat: r.repeat, word: s?.outcome === "pass" ? "right" : s?.outcome === "fail" ? "wrong" : "not evaluable" }
  })
  const agree = new Set(words.map((w) => w.word)).size <= 1
  if (words.length === 0) return { agree: true, differed: false, text: "No repeats were recorded" }
  if (!agree) return { agree, differed: false, text: `Answers varied: ${words.map((w) => `repeat ${w.repeat} ${w.word}`).join(", ")}` }
  const word = words[0].word
  if (inconsistent && words.length > 1) {
    const who = words.length === 2 ? "both" : `all ${words.length}`
    const text = word === "not evaluable" ? "Answers differed, verdicts not evaluable" : `Answers differed, ${who} ${word}`
    return { agree, differed: true, text }
  }
  return { agree, differed: false, text: words.length === 1 ? `Repeat ${words[0].repeat} ${word}` : words.length === 2 ? `Both repeats ${word}` : `All ${words.length} repeats ${word}` }
}

/**
 * The table's line for a question whose repeats differed. The row holds no per-repeat verdicts, so it says only what
 * the combined answer proves: a right answer (every evaluable repeat passed) with answers that differed reads "both right"
 * (or "all N right"); any other outcome reads "Answers differed" with no verdict claimed. "Answers varied" is the panel's,
 * where the repeats' own verdicts are shown (repeatsText).
 */
export function variedLineText(repeatCount: number, outcome: "pass" | "fail" | "not_evaluable" | null | undefined): string {
  if (outcome !== "pass") return "◑ Answers differed"
  return `◑ Answers differed, ${repeatCount === 2 ? "both" : `all ${repeatCount}`} right`
}

/** All checks: the deciding (answer) check first, then the rest as the API ordered them. */
export function checksInOrder<T extends { check_id: string }>(checks: readonly T[]): T[] {
  return [...checks.filter((c) => c.check_id === ANSWER_CHECK), ...checks.filter((c) => c.check_id !== ANSWER_CHECK)]
}

/** An AI check's confidence word from its probability; never stronger than the number. */
export function confidenceWord(probability: number | null): string {
  if (probability == null) return "Unknown confidence"
  if (probability >= 0.8) return "High confidence"
  if (probability >= 0.5) return "Medium confidence"
  return "Low confidence"
}

/** An AI check's one-line reason: the rationale's first line, at most 160 characters. */
export function oneLine(text: unknown): string | null {
  if (typeof text !== "string") return null
  const line = text.trim().split(/\n/)[0].trim()
  if (line === "") return null
  return line.length > 160 ? `${line.slice(0, 159)}…` : line
}
