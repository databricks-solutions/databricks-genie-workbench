import { describe, expect, it } from "vitest"
import { M2_QUESTIONS, QUESTION_DETAIL_EXAMPLE, m2Question, recommendation } from "@/components/genie-one-eval/fixtures"
import type { CheckOutcome, CheckScore, ObservationView, QuestionResult, RunChanges } from "@/types"
import {
  IS_UNCHANGED, answerItemId, answerStateOf, changeIndex, checksInOrder, chipCounts, chipOfToken, chipToken, confidenceWord, decidingScore,
  divergedStageOf, filterRows, firstDifference, keyLooksWrong, offRoute, oneLine, repeatsText, sortOf, sortRows, tokenIds, variedLineText, whyLine,
  wrongSentence,
} from "./genie-one-eval-questions"
import type { FilterSources, Row } from "./genie-one-eval-questions"

const rowOf = (question: QuestionResult, change: Row["change"] = null, stopped = false): Row =>
  ({ question, state: answerStateOf(question, stopped), change })
const ROWS = M2_QUESTIONS.map((q) => rowOf(q))
const ids = (rows: readonly Row[] | null) => rows?.map((r) => r.question.question_id) ?? null
const NONE: FilterSources = { recommendations: [], measures: {}, changes: new Map() }

const OBS = QUESTION_DETAIL_EXAMPLE.repeats[0]
const score = (over: Partial<CheckScore>): CheckScore => ({ ...OBS.scores[0], ...over })
const obs = (repeat: number, scores: CheckScore[], over: Partial<ObservationView> = {}): ObservationView =>
  ({ ...OBS, ...over, repeat, scores: scores.map((s) => ({ ...s, repeat })) })

describe("wi_ux2_05 the answer state is the headline's rule (AC-WI-UX2-05.1, G-JDG-10)", () => {
  it("wi_ux2_05 the answer check decides: pass is right, fail is wrong, anything else not evaluable", () => {
    expect(ROWS.map((r) => r.state)).toEqual(["wrong", "right", "right", "not_evaluable", "right"])
  })

  it("wi_ux2_05 a facts-only miss is right, as the headline counts it (facts_match is out of the measure)", () => {
    expect(answerStateOf(m2Question("q", "fail", { rows_match: "pass", facts_match: "fail" }), false)).toBe("right")
  })

  // Lane M24d (the the screen reads the server's one answer verdict.
  it("M24d a facts-only question reads its answer verdict, never Not evaluable for want of rows_match", () => {
    const facts = { ...m2Question("q-f", "fail", { facts_match: "not_evaluable" }), answer_outcome: "pass" as const }
    expect(facts.checks.some((c) => c.check_id === "rows_match")).toBe(false)
    expect(answerStateOf(facts, false)).toBe("right")
    expect(answerStateOf({ ...facts, answer_outcome: "fail" }, false)).toBe("wrong")
  })

  it("M24d a Chat question saved Right, graded by the Correctness judge alone, reads its verdict", () => {
    const chat: QuestionResult = {
      ...m2Question("q-chat", "pass"), checks: [{ check_id: "correctness", outcome: "pass", reason: null }], answer_outcome: "pass",
    }
    expect(answerStateOf(chat, false)).toBe("right")
  })

  it("M24d the answer verdict is never re-derived from the checks: no verdict is Not evaluable", () => {
    const q = { ...m2Question("q", "pass", { rows_match: "pass" }), answer_outcome: null }
    expect(answerStateOf(q, false)).toBe("not_evaluable")
  })

  it("wi_ux2_05 not asked only in a stopped run, and only for a question with no repeats", () => {
    const unasked = { ...m2Question("q", "not_evaluable"), repeats: [] }
    expect(answerStateOf(unasked, true)).toBe("not_asked")
    expect(answerStateOf(unasked, false)).toBe("not_evaluable")
    expect(answerStateOf(m2Question("q", "not_evaluable"), true)).toBe("not_evaluable")
    // A graded answer stays graded in a stopped run.
    expect(answerStateOf({ ...m2Question("q", "pass", { rows_match: "pass" }), repeats: [] }, true)).toBe("right")
  })

  it("wi_ux2_05 the counts: Wrong the evaluable misses, Not evaluable every other with not asked in it (G-JDG-21)", () => {
    const rows = [...ROWS, rowOf({ ...m2Question("q-x", "not_evaluable"), repeats: [] }, null, true)]
    expect(chipCounts(rows, new Map())).toEqual({ all: 6, wrong: 1, not_evaluable: 2, not_asked: 1, regressed: 0, improved: 0 })
  })

  it("wi_ux2_05 Regressed and Improved are unknown, never 0, until the changes load", () => {
    const counts = chipCounts(ROWS, null)
    expect(counts.regressed).toBeNull()
    expect(counts.improved).toBeNull()
    expect(counts.wrong).toBe(1)
  })
})

describe("wi_ux2_05 filters are tokens that combine with AND (AC-WI-UX2-05.2)", () => {
  it("wi_ux2_05 a chip's token round-trips, and only a chip's", () => {
    expect(chipOfToken(chipToken("wrong"))).toBe("wrong")
    expect(chipOfToken("is:not_asked")).toBe("not_asked")
    expect(chipOfToken(IS_UNCHANGED)).toBeNull()
    expect(chipOfToken("is:anything")).toBeNull()
    expect(chipOfToken("cause:wrong")).toBeNull()
  })

  it("wi_ux2_05 two tokens keep only the rows both keep", () => {
    const sources: FilterSources = { ...NONE, recommendations: [recommendation({ category: "c1", evidence: { schema_version: 1, question_ids: ["q-07", "q-19"] } })] }
    expect(ids(filterRows(ROWS, ["cause:c1"], sources))).toEqual(["q-07", "q-19"])
    expect(ids(filterRows(ROWS, ["cause:c1", "is:wrong"], sources))).toEqual(["q-07"])
    expect(ids(filterRows(ROWS, ["is:wrong", "is:not_evaluable"], sources))).toEqual([])
  })

  it("wi_ux2_05 an owner and a measure name their questions", () => {
    const sources: FilterSources = {
      recommendations: [recommendation({ owner_role: "curator", evidence: { schema_version: 1, question_ids: ["q-23"] } })],
      measures: { source_quality: ["q-net-revenue-last-q"] },
      changes: new Map(),
    }
    expect(ids(filterRows(ROWS, ["owner:curator"], sources))).toEqual(["q-23"])
    expect(ids(filterRows(ROWS, ["measure:source_quality"], sources))).toEqual(["q-net-revenue-last-q"])
    expect(ids(filterRows(ROWS, ["measure:no_such"], sources))).toEqual([])
  })

  it("wi_m3g_18 a route token keeps the questions whose route check gave that reason (AC-WI-M3G-18.2)", () => {
    const routed = (question: QuestionResult, reason: string): QuestionResult =>
      ({ ...question, checks: [...question.checks, { check_id: "route_match", outcome: "fail", reason } as CheckOutcome] })
    const rows = [rowOf(routed(ROWS[0].question, "off_route")), rowOf(routed(ROWS[1].question, "deprecated_cited")), ROWS[2]]
    expect(ids(filterRows(rows, ["route:off_route"], NONE))).toEqual([ROWS[0].question.question_id])
    expect(ids(filterRows(rows, ["route:deprecated_cited"], NONE))).toEqual([ROWS[1].question.question_id])
  })

  it("wi_m3g_18 the question opens at the step where its path diverged: the diagnosis's stage, else the repeat's first missed stage (AC-WI-M3G-18.2)", () => {
    const route = (missAt: string | null): ObservationView["route"] => (["question", "understood", "found_sources", "routed", "queried", "answered"] as const)
      .map((stage) => ({ stage, status: stage === missAt ? "miss" as const : "ok" as const, labels: [] }))
    const repeat = (missAt: string | null) => ({ ...OBS, route: route(missAt) })
    expect(divergedStageOf({ miss_stage: "queried" }, repeat("routed"))).toBe("queried")
    expect(divergedStageOf({ miss_stage: null }, repeat("found_sources"))).toBe("found_sources")
    expect(divergedStageOf({ miss_stage: null }, repeat(null))).toBeNull()
    expect(divergedStageOf({ miss_stage: null }, null)).toBeNull()
  })

  it("wi_ux2_05 an unknown token matches nothing, never every question", () => {
    expect(ids(filterRows(ROWS, ["from-a-newer-version:x"], NONE))).toEqual([])
    expect(ids(filterRows(ROWS, ["is:anything"], NONE))).toEqual([])
    expect(tokenIds("bogus", NONE)).toEqual(new Set())
  })

  it("wi_ux2_05 evidence that isn't a list of strings names nothing", () => {
    const sources: FilterSources = { ...NONE, recommendations: [recommendation({ category: "c1", evidence: { schema_version: 1, question_ids: "q-07" } as never })] }
    expect(ids(filterRows(ROWS, ["cause:c1"], sources))).toEqual([])
  })

  it("reads membership once per token, even on a 500-question list", () => {
    let reads = 0
    const rec = recommendation({ category: "c1", evidence: { get question_ids() { reads++; return ["q-07"] } } })
    const rows = Array.from({ length: 500 }, (_, i) => ROWS[i % ROWS.length])
    expect(filterRows(rows, ["cause:c1"], { ...NONE, recommendations: [rec] })).toHaveLength(100)
    expect(reads).toBe(1)
    expect(filterRows(ROWS, ["measure:constructor"], NONE)).toEqual([])
  })

  it("wi_ux2_05 a token whose source hasn't loaded holds the whole list, never a guess", () => {
    expect(filterRows(ROWS, ["cause:c1"], { ...NONE, recommendations: null })).toBeNull()
    expect(filterRows(ROWS, ["measure:m"], { ...NONE, measures: null })).toBeNull()
    expect(filterRows(ROWS, ["is:regressed"], { ...NONE, changes: null })).toBeNull()
    expect(filterRows(ROWS, [IS_UNCHANGED], { ...NONE, changes: null })).toBeNull()
    // A chip on the answer state needs nothing loaded.
    expect(ids(filterRows(ROWS, ["is:wrong"], { recommendations: null, measures: null, changes: null }))).toEqual(["q-07"])
  })

  it("wi_ux2_05 a run that can't be compared has no regressed, improved or unchanged question", () => {
    const rows = ROWS.map((r) => ({ ...r, change: null }))
    for (const token of ["is:regressed", "is:improved", IS_UNCHANGED]) expect(filterRows(rows, [token], NONE)).toEqual([])
  })

  it("wi_ux2_05 the changes route's IDs set each row's change; a later list wins", () => {
    const changes = { run_id: "r", baseline: null, summary: null, regressed_ids: ["a"], improved_ids: ["b"], unchanged_ids: ["c"], new_ids: ["d"], retired_ids: ["e"] } as unknown as RunChanges
    expect([...changeIndex(changes)]).toEqual([["a", "regressed"], ["b", "improved"], ["c", "unchanged"], ["d", "new"]])
    expect(changeIndex(null).size).toBe(0)
  })
})

describe("wi_ux2_05 the default sort (AC-WI-UX2-05.3)", () => {
  it("wi_ux2_05 Regressed, then Wrong, then Not evaluable, then the rest; ties by question ID", () => {
    const rows = [
      rowOf(m2Question("q-a", "pass", { rows_match: "pass" })),
      rowOf(m2Question("q-b", "not_evaluable", { rows_match: "not_evaluable" })),
      rowOf(m2Question("q-c", "fail", { rows_match: "fail" })),
      rowOf(m2Question("q-d", "fail", { rows_match: "fail" }), "regressed"),
      rowOf({ ...m2Question("q-e", "not_evaluable"), repeats: [] }, null, true),
      rowOf(m2Question("q-0", "fail", { rows_match: "fail" })),
    ]
    expect(ids(sortRows(rows, "attention"))).toEqual(["q-d", "q-0", "q-c", "q-b", "q-e", "q-a"])
    expect(ids(sortRows(rows, "id"))).toEqual(["q-0", "q-a", "q-b", "q-c", "q-d", "q-e"])
  })

  it("wi_ux2_05 by question sorts on the text, and an unknown sort is the default", () => {
    expect(ids(sortRows(ROWS, "question"))).toEqual(["q-23", "q-churn-last-month", "q-net-revenue-last-q", "q-19", "q-07"])
    expect(sortOf(undefined)).toBe("attention")
    expect(sortOf("anything")).toBe("attention")
    expect(sortOf("id")).toBe("id")
  })
})

describe("wi_ux2_05 Why is one plain line from the deciding check (AC-WI-UX2-05.4)", () => {
  it("names a personal disagreement without claiming a reference comparison", () => {
    const pass = rowOf(m2Question("q", "pass", { rows_match: "pass" }))
    const fail = rowOf(m2Question("q", "fail", { rows_match: "fail" }))
    expect(whyLine({ ...pass, state: "wrong" })).toBe("You marked Wrong · This run: Calculation matched")
    expect(whyLine({ ...pass, state: "wrong", question: { ...pass.question, checks: [] } })).toBe("You marked Wrong · This run: Right")
    expect(whyLine({ ...fail, state: "right" })).toBe("You marked Right · This run: Wrong")
    expect(whyLine({ ...pass, question: { ...pass.question, answer_outcome: null } })).toBe("You marked Right · This run: Not evaluable")
  })

  it("distinguishes a missing citation and missing fact from an unproven reference comparison", () => {
    expect(whyLine(rowOf(m2Question("q", "fail", { rows_match: "pass", citation_match: "fail" })))).toBe("Missing a required citation")
    const question = m2Question("q", "fail")
    expect(whyLine(rowOf({ ...question, answer_outcome: "fail", checks: [
      { check_id: "facts_match", reason: "expected_value_missing", outcome: "fail" },
    ] }))).toBe("Expected value missing")
    for (const answer_outcome of ["pass", "fail"] as const) {
      expect(whyLine(rowOf({ ...question, answer_outcome }))).toBe("Review answer")
      expect(whyLine(rowOf({ ...question, answer_outcome, checks: [
        { check_id: "correctness", outcome: answer_outcome, reason: null },
      ] }))).not.toMatch(/reference/)
    }
  })

  it("wi_ux2_05 each state's line, the reason in plain words when there is one", () => {
    const withReason = (outcome: "fail" | "not_evaluable", reason: string) =>
      ({ ...m2Question("q", outcome, { rows_match: outcome }), checks: [{ check_id: "rows_match", outcome, reason }] })
    expect(whyLine(rowOf(m2Question("q", "pass", { rows_match: "pass" })))).toBe("Matched the reference")
    expect(whyLine(rowOf(m2Question("q", "fail", { rows_match: "fail" })))).toBe("Results check failed")
    expect(whyLine(rowOf(withReason("fail", "rows_differ")))).toBe("No set of the answer's columns reproduces the reference rows")
    expect(whyLine(rowOf(withReason("not_evaluable", "repeat_error")))).toBe("The repeat errored before the check could run")
    expect(whyLine(rowOf(m2Question("q", "not_evaluable")))).toBe("Review answer")
    expect(whyLine(rowOf({ ...m2Question("q", "not_evaluable"), repeats: [] }, null, true))).toBe("The run stopped before this question was asked.")
  })
})

describe("wi_ux2_06 the panel's plain words (AC-WI-UX2-06.2, 06.3)", () => {
  it("wi_ux2_06 the deciding score is the first failing repeat's, else the first passing, else the first", () => {
    const pass = score({ outcome: "pass" })
    const fail = score({ outcome: "fail", reason: "rows_differ" })
    expect(decidingScore([obs(1, [pass]), obs(2, [fail])])?.repeat).toBe(2)
    expect(decidingScore([obs(1, [pass]), obs(2, [pass])])?.repeat).toBe(1)
    expect(decidingScore([obs(1, [score({ outcome: "not_evaluable", reason: "handoff_unread" })]), obs(2, [pass])])?.repeat).toBe(2)
    expect(decidingScore([])).toBeNull()
  })

  it("wi_ux2_06 a score none of whose items is its verdict names no item", () => {
    const unread = score({ outcome: "not_evaluable", reason: "handoff_unread", evidence: { items: [
      { item_id: "i1", outcome: "fail", reason: "row_count", row_count: 3, reference_row_count: 5 },
    ] } })
    expect(answerItemId(unread)).toBeNull()
    expect(firstDifference(unread)).toBeNull()
  })

  // exact.rows_match@1's fail: every compared query item under `items`, the score's reason the first's.
  const fail = (reason: string, ...items: Record<string, unknown>[]) =>
    score({ outcome: "fail", reason, evidence: { items: items.map((e, i) => ({ item_id: `i${i + 1}`, outcome: "fail", reason, ...e })) } })

  it("wi_ux2_06 the wrong sentence comes from the check's evidence, never from a model", () => {
    expect(wrongSentence(fail("row_count", { row_count: 1, reference_row_count: 12 }), null))
      .toBe("Genie One returned 1 row; the reference returns 12 rows.")
    expect(wrongSentence(fail("column_count", { columns: 3, reference_columns: 1 }), null))
      .toBe("Genie One returned 3 columns; the reference returns 1 column.")
    expect(wrongSentence(fail("rows_differ", { compared: "rows", first_difference: { index: 4, row: [1], reference_row: [2] } }), null))
      .toBe("Genie One's rows differ from the reference, first at row 5.")
    expect(wrongSentence(score({ outcome: "fail", reason: "rows_differ", evidence: null }), null))
      .toBe("Genie One's answer didn't match the reference: no set of the answer's columns reproduces the reference rows.")
    expect(wrongSentence(null, null)).toBe("Genie One's answer didn't match the reference.")
  })

  it("wi_ux2_06 an answer with no SQL where the reference has rows says so (diagnosis 1.8)", () => {
    expect(wrongSentence(score({ outcome: "fail", reason: "no_sql", evidence: {} }), null))
      .toBe("Genie One's answer ended without a query; the reference returns rows.")
  })

  it("wi_ux2_06 the deciding item is the one whose outcome and reason are the score's", () => {
    const two = score({ outcome: "fail", reason: "rows_differ", evidence: { items: [
      { item_id: "i1", outcome: "fail", reason: "row_count", row_count: 3, reference_row_count: 4 },
      { item_id: "i2", outcome: "fail", reason: "rows_differ", first_difference: { index: 0, row: ["a"], reference_row: ["b"] } },
    ] } })
    expect(answerItemId(two)).toBe("i2")
    expect(firstDifference(two)?.referenceRow).toEqual(["b"])
    const pass = score({ outcome: "pass", reason: null, evidence: { match: "projection", item_id: "i3", compared: "rows" } })
    expect(answerItemId(pass)).toBe("i3")
    expect(answerItemId(score({ outcome: "pass", reason: null, evidence: { match: "exact" } }))).toBeNull()
  })

  it("wi_ux2_06 evidence of the wrong type falls back to the plain sentence", () => {
    expect(wrongSentence(fail("row_count", { row_count: "1", reference_row_count: 12 }), null))
      .toMatch(/^Genie One's answer didn't match the reference/)
    expect(firstDifference(fail("rows_differ", { first_difference: { index: "0", row: [], reference_row: [] } }))).toBeNull()
    expect(firstDifference(fail("rows_differ", { first_difference: { index: 0, row: "x", reference_row: [] } }))).toBeNull()
  })

  it("wi_ux2_06 the answer key looks wrong only when the judge picked the reference", () => {
    const judge = (pick: string) => score({ check_id: "reference_wrong", grader_kind: "ai", evidence: { pick } })
    expect(keyLooksWrong([obs(1, [judge("answer_wrong")]), obs(2, [judge("reference_wrong")])])).toBe(true)
    expect(keyLooksWrong([obs(1, [judge("answer_wrong")])])).toBe(false)
    expect(keyLooksWrong([])).toBe(false)
  })

  it("wi_ux2_06 off-route only when the sources check failed, with what was cited and what was expected", () => {
    const failed = { checks: [{ check_id: "citation_match", outcome: "fail" as const, reason: null }] }
    expect(offRoute(failed, [OBS])).toEqual({ used: "Revenue", expected: "mv_revenue" })
    expect(offRoute({ checks: [{ check_id: "citation_match", outcome: "pass", reason: null }] }, [OBS])).toBeNull()
    expect(offRoute(failed, [])).toEqual({ used: null, expected: null })
  })

  it("wi_ux2_06 repeats that agree say so; repeats that disagree say which said what", () => {
    const right = score({ outcome: "pass" })
    const wrong = score({ outcome: "fail" })
    expect(repeatsText([obs(1, [right])])).toEqual({ agree: true, differed: false, text: "Repeat 1 right" })
    expect(repeatsText([obs(1, [right]), obs(2, [right])])).toEqual({ agree: true, differed: false, text: "Both repeats right" })
    expect(repeatsText([obs(1, [wrong]), obs(2, [wrong]), obs(3, [wrong])])).toEqual({ agree: true, differed: false, text: "All 3 repeats wrong" })
    expect(repeatsText([obs(1, [right]), obs(2, [wrong])])).toEqual({ agree: false, differed: false, text: "Answers varied: repeat 1 right, repeat 2 wrong" })
    expect(repeatsText([])).toEqual({ agree: true, differed: false, text: "No repeats were recorded" })
  })

  it("W42: verdicts that agree while the answers differed say so, and never 'varied'", () => {
    const right = score({ outcome: "pass" })
    const wrong = score({ outcome: "fail" })
    expect(repeatsText([obs(1, [right]), obs(2, [right])], true)).toEqual({ agree: true, differed: true, text: "Answers differed, both right" })
    expect(repeatsText([obs(1, [wrong]), obs(2, [wrong]), obs(3, [wrong])], true).text).toBe("Answers differed, all 3 wrong")
    // The verdicts themselves differ: that is the one "varied".
    expect(repeatsText([obs(1, [right]), obs(2, [wrong])], true).text).toBe("Answers varied: repeat 1 right, repeat 2 wrong")
  })

  it("W42: the table's line claims only what the row proves: a right answer reads both right, anything else 'differed' alone", () => {
    expect(variedLineText(2, "pass")).toBe("◑ Answers differed, both right")
    expect(variedLineText(3, "pass")).toBe("◑ Answers differed, all 3 right")
    // Not right: the row holds no per-repeat verdicts, so it never says "varied" or a verdict it can't see.
    expect(variedLineText(2, "fail")).toBe("◑ Answers differed")
    expect(variedLineText(2, undefined)).toBe("◑ Answers differed")
  })

  it("wi_ux2_06 all checks put the deciding check first and keep the rest in order", () => {
    const checks = [{ check_id: "citation_match" }, { check_id: "correctness" }, { check_id: "rows_match" }]
    expect(checksInOrder(checks).map((c) => c.check_id)).toEqual(["rows_match", "citation_match", "correctness"])
  })

  it("wi_ux2_06 an AI check's confidence word is never stronger than its number", () => {
    expect([0.8, 0.79, 0.5, 0.49, 0, null].map(confidenceWord)).toEqual([
      "High confidence", "Medium confidence", "Medium confidence", "Low confidence", "Low confidence", "Unknown confidence",
    ])
  })

  it("wi_ux2_06 a rationale shows as one line of at most 160 characters", () => {
    expect(oneLine("  First line.\nSecond line.")).toBe("First line.")
    expect(oneLine("x".repeat(200))).toHaveLength(160)
    expect(oneLine("x".repeat(200))?.endsWith("…")).toBe(true)
    expect(oneLine("x".repeat(160))).toBe("x".repeat(160))
    expect(oneLine("   ")).toBeNull()
    expect(oneLine(42)).toBeNull()
  })
})
