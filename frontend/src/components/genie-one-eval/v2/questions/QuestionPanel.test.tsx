// @vitest-environment jsdom
import { act, useState } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { ApiError } from "@/lib/api"
import { displayProblems } from "@/lib/genie-one-eval-display"
import type { EvalQuestionsRoute } from "@/lib/navigation"
import type { CheckScore, Citation, InventoryLine, InventoryRow, ObservationView, QuestionDetail, Resolution, RouteStage } from "@/types"
import { AI_GATEWAY_GRANT, AI_GATEWAY_REASON, QUESTION_DETAIL_EXAMPLE, RUN_ID, answerOutcomeOf, m2Question, runDetail, settleLazyTabs } from "../../fixtures"
import { RESOLUTION_EXAMPLE, SCOPE_ID, scope } from "../../fixtures-m3"
import { resetAssetNamesForTests } from "../../scope/useAssetNames"

const api = vi.hoisted(() => ({
  getGenieOneEvalRun: vi.fn(),
  getGenieOneEvalRunProgress: vi.fn(),
  getGenieOneEvalRunScorecard: vi.fn(),
  getGenieOneEvalRunQuestion: vi.fn(),
  listGenieOneEvalRunRecommendations: vi.fn(),
  getGenieOneEvalScope: vi.fn(),
  listGenieOneEvalScopeAssets: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { RunScreen } from "../run/RunScreen"
import { PATH_TITLE, QuestionPanel } from "./QuestionPanel"
import type { QuestionPanelProps } from "./QuestionPanel"
import * as reviewerNotes from "./reviewer-note"

const OBS = QUESTION_DETAIL_EXAMPLE.repeats[0]
const STAGES: RouteStage[] = [
  { stage: "question", status: "ok", labels: [] },
  { stage: "understood", status: "ok", labels: ["Net revenue, last quarter"] },
  { stage: "found_sources", status: "ok", labels: ["Revenue"] },
  { stage: "routed", status: "ok", labels: ["Sales agent"] },
  { stage: "queried", status: "miss", labels: ["main.finance.orders"] },
  { stage: "answered", status: "unknown", labels: [] },
]
const score = (over: Partial<CheckScore>): CheckScore => ({ ...OBS.scores[0], ...over })
// exact.rows_match@1's shape: each compared query item under `items`.
const ROWS_FAIL = score({ outcome: "fail", reason: "rows_differ", evidence: { items: [{ item_id: "handoff-1", outcome: "fail", reason: "rows_differ",
  compared: "rows", first_difference: { index: 2, row: ["West", 120], reference_row: ["West", 125] } }] } })
const obs = (repeat: number, scores: CheckScore[], over: Partial<ObservationView> = {}): ObservationView =>
  ({ ...OBS, route: STAGES, ...over, repeat, scores: scores.map((s) => ({ ...s, repeat })) })
const RESULT = { item_id: "handoff-1", columns: ["region", "net"], row_count: 120, rows: [["West", 120], ["East", null]], rows_cut: true }

/** Wrong, by rows, with a cause, a fix, the route and a stored result. */
const WRONG: QuestionDetail = {
  ...QUESTION_DETAIL_EXAMPLE,
  outcome: "fail",
  inconsistent: false,
  checks: [
    { check_id: "citation_match", outcome: "pass", reason: null },
    { check_id: "rows_match", outcome: "fail", reason: "rows_differ" },
  ],
  repeats: [obs(1, [ROWS_FAIL], { query_results: [RESULT] })],
  miss_stage: "queried",
  answer_outcome: "fail",
}
/** api 1.144: the server's answer_outcome for these reference-SQL questions is rows_match's. */
describe("lane M24d (the pre-walk review's 2.2): the side panel takes the one rule", () => {
  it("M24d your verdict on this run decides the panel's outcome; without one, the judges' does", async () => {
    await render(WRONG, { mine: "right" })
    expect(host.querySelector('[data-testid="g1e-panel-verdict"]')?.getAttribute("data-answer")).toBe("right")
    await render(WRONG, { mine: null })
    expect(host.querySelector('[data-testid="g1e-panel-verdict"]')?.getAttribute("data-answer")).toBe("wrong")
  })
})

const detail = (over: Partial<QuestionDetail>): QuestionDetail => {
  const checks = over.checks ?? WRONG.checks
  return { ...WRONG, answer_outcome: answerOutcomeOf(checks.find((c) => c.check_id === "rows_match")?.outcome), ...over }
}

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  vi.stubGlobal("localStorage", { getItem: () => null, setItem: () => {}, removeItem: () => {} })
  vi.stubGlobal("matchMedia", () => ({ matches: false, addEventListener: () => {}, removeEventListener: () => {} }))
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
  vi.unstubAllGlobals()
})

async function render(data: QuestionDetail = WRONG, props: Partial<QuestionPanelProps> = {}) {
  api.getGenieOneEvalRunQuestion.mockResolvedValue({ built: true, data })
  const handlers = { onPrev: vi.fn(), onNext: vi.fn(), onClose: vi.fn(), onTogglePage: vi.fn(), onOpenFix: vi.fn(), onForbidden: vi.fn() }
  await act(async () => root.render(
    <QuestionPanel runId={RUN_ID} questionId={data.question_id} position={{ index: 2, total: 5 }} stopped={false} change={null}
      baselineLabel={null} evalIdentity="group" page={false} {...handlers} {...props} />,
  ))
  await act(async () => {})
  return handlers
}
const q = (testId: string) => host.querySelector(`[data-testid="${testId}"]`)
const qa = (testId: string) => [...host.querySelectorAll(`[data-testid="${testId}"]`)]
const text = (testId: string) => q(testId)?.textContent
const click = (el: Element | null) => act(async () => (el as HTMLElement).click())
const press = (k: string, target: EventTarget = window) =>
  act(async () => { target.dispatchEvent(new KeyboardEvent("keydown", { key: k, bubbles: true })) })

describe("wi_ux2_06 the panel's order (AC-WI-UX2-06.1)", () => {
  it("does not infer an absent benchmark answer from a legacy check reason", async () => {
    await render(detail({
      reference: null, checks: [], diagnosis: null, ground_truth: null, review_findings: null,
      outcome: "not_evaluable", answer_outcome: null, not_evaluable_reason: "no_ground_truth", repeats: [obs(1, [])],
    }))
    expect(text("g1e-panel-not-evaluable")).toEqual(expect.any(String))
    expect(text("g1e-panel-not-evaluable")).not.toMatch(/no saved expected answer/i)
    expect(text("g1e-answer-pair")).toContain("Expected answer unavailable")
  })

  it("does not turn a personal review into a reference match", async () => {
    await render(WRONG, { mine: "right" })
    expect(text("g1e-panel-verdict")).toContain("This run: Wrong")
    expect(text("g1e-panel-split")).toContain("From the original run")
    expect(text("g1e-panel-sentence")).toContain("differ")
    expect(text("g1e-panel-comparison")).not.toContain("Matched the reference")
  })

  it("shows both short answers for an AI review, without asserting row evidence", async () => {
    await render(detail({ answer_outcome: "pass", checks: [{ check_id: "correctness", outcome: "pass", reason: null }],
      ground_truth: { expected_answer: "Not below $3.8M.", expected_facts: [] }, repeats: [obs(1, [])] }))
    expect(text("g1e-answer-pair")).toMatch(/Not below \$3.8M.*\$3.9M/)
    expect(text("g1e-panel-sentence")).not.toContain("rows")
    expect(q("g1e-panel-comparison")).toBeNull()
  })

  it("keeps fix links independent of diagnosis and never selects the first of several", async () => {
    const onOpenFixes = vi.fn()
    const on = await render(detail({ diagnosis: null, recommendation_ids: ["b", "a"] }), { onOpenFixes })
    expect(text("g1e-panel-open-fix")).toBe("Review 2 related fixes")
    await click(q("g1e-panel-open-fix"))
    expect(onOpenFixes).toHaveBeenCalledWith(["b", "a"])
    expect(on.onOpenFix).not.toHaveBeenCalled()
    await render(detail({ diagnosis: null, recommendation_ids: ["b"] }))
    expect(text("g1e-panel-open-fix")).toBe("Review suggested fix")
  })

  it("shows a failed conversation turn beside its own expected answer and keeps the earlier context", async () => {
    const turn = (n: number) => ({
      turn: n, question: `Part ${n}`, outcome: n === 1 ? "pass" as const : "fail" as const, checks: [],
      repeats: [{ repeat: 1, status: "completed" as const, final_answer: `Answer ${n}`, citations: [] }],
      ground_truth: { expected_answer: `Expected ${n}`, expected_facts: [] }, expected_sources: [], saved_grade: null,
    })
    await render(detail({ repeats: [], checks: [], turns: [turn(1), turn(2)], answer_outcome: "fail",
      conversation: { outcome: "fail", reason: "wrong_turn", turns: 2, wrong_turns: [2] } }))
    expect(text("g1e-panel-meta")).not.toContain("not asked")
    expect(text("g1e-panel-split")).toContain("Wrong at turn 2")
    expect(text("g1e-panel-split")).toMatch(/Expected 1.*Answer 1.*Expected 2.*Answer 2/)
  })

  it("keeps evidence from different attempts separate when only one has source data", async () => {
    await render(detail({ repeats: [obs(1, [ROWS_FAIL]), obs(2, [ROWS_FAIL])],
      sources: { repeat: 1, expected: [], cited: [], extra: [], missing: [], outcome: "pass", answer_status: "checked" } }))
    await click(q("g1e-panel-repeat-2"))
    expect(q("g1e-panel-sources")).toBeNull()
    expect(text("g1e-panel-split")).toContain("Source details are unavailable for this attempt.")
  })

  it("wi_ux2_06 verdict, comparison, cause and owner, route, then the collapsed sections", async () => {
    await render()
    expect([...host.querySelectorAll("[data-section]")].map((s) => s.getAttribute("data-section")))
      .toEqual(["verdict", "comparison", "cause", "inventory", "route", "collapsed"])
    expect(text("g1e-panel-position")).toBe("Question 2 of 5")
    expect(text("g1e-panel-title")).toBe(WRONG.question)
    // Which identity, by kind (the asking group), never the bare category.
    expect(text("g1e-panel-meta")).toBe("asked once · Asked as the asking group")
    expect((q("g1e-panel-showed") as HTMLDetailsElement).open).toBe(false)
    expect(q("g1e-panel-repeats")).toBeNull()
  })

  it("wi_ux2_06 the verdict sentence is built from the deciding check's evidence", async () => {
    await render()
    expect(q("g1e-panel-verdict")?.getAttribute("data-answer")).toBe("wrong")
    expect(text("g1e-panel-verdict")).toContain("✕ Wrong")
    expect(text("g1e-panel-sentence")).toBe("Genie One's rows differ from the reference, first at row 3.")
  })

  it("wi_ux2_06 Genie One's answer beside the expected, differing cells marked ≠", async () => {
    await render()
    expect(q("g1e-panel-answered-table")).toBeNull()
    await click(q("g1e-panel-show-comparison"))
    expect(text("g1e-panel-answered")).toContain("Genie One answered")
    expect(text("g1e-panel-expected")).toContain("Expected (reference query)")
    const cells = (id: string) => [...(q(id)?.querySelectorAll("td") ?? [])].map((td) => [td.textContent, td.getAttribute("data-differs")])
    expect(cells("g1e-panel-answered-row")).toEqual([["West", null], ["120≠", "true"]])
    expect(cells("g1e-panel-expected-row")).toEqual([["West", null], ["125", "true"]])
  })

  it("W12: the reference's kept rows show beside the answer's, in the same table, capped as the answer's is", async () => {
    await render({ ...WRONG, reference: { sql: "SELECT region, SUM(v) AS v FROM t", result: {
      columns: ["region", "net"], row_count: 11, rows: [["West", 125], ["East", 40]], rows_cut: true } } })
    await click(q("g1e-panel-show-comparison"))
    const refRows = q("g1e-panel-reference-rows")
    expect([...(refRows?.querySelectorAll("tbody tr") ?? [])].map((tr) => [...tr.querySelectorAll("td")].map((td) => td.textContent))).toEqual([["West", "125"], ["East", "40"]])
    expect(text("g1e-panel-reference-rows")).toContain("Showing 2 of 11 rows")
    expect(text("g1e-panel-answered-table")).toContain("120")
    expect(text("g1e-panel-reference-rows-not-kept")).toBeUndefined()
  })

  it("W12: a reference whose rows weren't kept says so in words, never shows a count alone as its rows", async () => {
    await render({ ...WRONG, reference: { sql: "SELECT region, SUM(v) AS v FROM t", result: null } })
    await click(q("g1e-panel-show-comparison"))
    expect(text("g1e-panel-reference-rows-not-kept")).toContain("weren't kept")
    expect(q("g1e-panel-reference-rows")).toBeNull()
  })

  it("wi_ux2_06 the cause and owner, with Open the fix", async () => {
    const { onOpenFix } = await render()
    expect(text("g1e-panel-cause")).toContain("Conflicting definitions")
    expect(text("g1e-panel-owner")).toBe("Owner: Curator (owner of Revenue)")
    await click(q("g1e-panel-open-fix"))
    expect(onOpenFix).toHaveBeenCalledWith(WRONG.recommendation_ids[0])
  })

  it("wi_ux2_06 with no diagnosis, no cause section and no fix button", async () => {
    await render(detail({ diagnosis: null, recommendation_ids: [] }))
    expect(q("g1e-panel-cause")).toBeNull()
    expect(q("g1e-panel-open-fix")).toBeNull()
  })

  it("wi_ux2_06 a regressed question says when it was right", async () => {
    await render(WRONG, { change: "regressed", baselineLabel: "the run of 28 Oct, 05:00" })
    expect(text("g1e-panel-verdict")).toContain("✕ Wrong · Regressed (was right in the run of 28 Oct, 05:00)")
  })
})

describe("wi_ux2_06 the route strip (AC-WI-UX2-06.2)", () => {
  it("wi_ux2_06 six stages with the API's statuses, the miss stage emphasised, labelled Path, as observed", async () => {
    await render()
    expect(q("g1e-panel-route")?.textContent).toContain(PATH_TITLE)
    expect(PATH_TITLE).toBe("Path, as observed")
    const stages = qa("g1e-panel-stage")
    expect(stages.map((s) => [s.getAttribute("data-stage"), s.getAttribute("data-status")])).toEqual(STAGES.map((s) => [s.stage, s.status]))
    expect(stages.map((s) => s.querySelector("[data-stage-label]")?.textContent)).toEqual(["Question", "Understanding the question", "Finding the sources", "Routing", "Querying", "Answering"])
    // Each status is said in words too, not only by its mark.
    expect(stages.map((s) => s.querySelector("[data-stage-word]")?.textContent)).toEqual(["observed", "observed", "observed", "observed", "missed", "not observed"])
    expect(stages.filter((s) => s.getAttribute("data-emphasised")).map((s) => s.getAttribute("data-stage"))).toEqual(["queried"])
  })

  it("wi_m3g_18 an off-route question with no diagnosis opens at the stage its path missed (AC-WI-M3G-18.2)", async () => {
    const routed: RouteStage[] = STAGES.map((s) => s.stage === "queried" ? { ...s, status: "ok" } : s.stage === "found_sources" ? { ...s, status: "miss" } : s)
    await render({ ...WRONG, outcome: "pass", miss_stage: null, diagnosis: null, repeats: [obs(1, [], { route: routed })] })
    expect(qa("g1e-panel-stage").filter((s) => s.getAttribute("data-emphasised")).map((s) => s.getAttribute("data-stage"))).toEqual(["found_sources"])
  })

  it("wi_ux2_06 the path tile never shows raw markup or SQL, even when a label carries it (parity P1 1)", async () => {
    const dirty: RouteStage[] = STAGES.map((s) => s.stage === "understood" ? { ...s, labels: ["<!-- raw thinking -->Net revenue"] }
      : s.stage === "queried" ? { ...s, labels: ["SELECT sum(net_amount) FROM main.finance.orders"] } : s)
    await render(detail({ repeats: [obs(1, [ROWS_FAIL], { route: dirty })] }))
    const strip = q("g1e-panel-strip")?.textContent ?? ""
    expect(strip).not.toContain("<!--")
    expect(strip).not.toContain("SELECT")
    // The sourced label beside them stays.
    expect(strip).toContain("Sales agent")
    expect(qa("g1e-panel-stage")).toHaveLength(6)
  })

  it("wi_ux2_06 each repeat has its own path; the toggle switches it", async () => {
    const second = STAGES.map((s) => s.stage === "queried" ? { ...s, status: "ok" as const } : s)
    await render(detail({ repeats: [obs(1, [ROWS_FAIL]), obs(2, [ROWS_FAIL], { route: second })] }))
    expect(host.querySelector("[data-stage='queried']")?.getAttribute("data-status")).toBe("miss")
    await click(q("g1e-panel-repeat-2"))
    expect(host.querySelector("[data-stage='queried']")?.getAttribute("data-status")).toBe("ok")
    expect(q("g1e-panel-repeat-2")?.getAttribute("aria-pressed")).toBe("true")
  })

  it("wi_ux2_06 a repeat with no recorded path says so, never an empty strip", async () => {
    await render(detail({ repeats: [obs(1, [ROWS_FAIL], { route: [] })] }))
    expect(text("g1e-panel-route-empty")).toBe("No path was recorded for this repeat.")
    expect(qa("g1e-panel-stage")).toHaveLength(0)
  })
})

describe("wi_ux2_06 each variant's copy (AC-WI-UX2-06.3)", () => {
  it("keeps the official result and calls out the limit of a passing calculation", async () => {
    await render(detail({ answer_outcome: "pass", diagnosis: null, recommendation_ids: [],
      checks: [{ check_id: "rows_match", outcome: "pass", reason: null }],
      repeats: [obs(1, [score({ outcome: "pass" })], { final_answer: "$4.5M" })] }))
    expect(text("g1e-panel-outcome")).toContain("Calculation matched")
    expect(text("g1e-answer-pair")).toContain("Check the final figure")
  })

  it("keeps a personal Wrong beside the original calculation match, never an unqualified Right", async () => {
    await render(detail({ diagnosis: null, recommendation_ids: [],
      checks: [{ check_id: "rows_match", outcome: "pass", reason: null }],
      repeats: [obs(1, [score({ outcome: "pass" })], { final_answer: "$4.5M" })] }), { mine: "wrong" })
    expect(text("g1e-panel-outcome")).toContain("Wrong")
    expect(text("g1e-panel-verdict")).toContain("Your review · This run: Calculation matched")
    expect(text("g1e-answer-pair")).toContain("Check the final figure")
  })

  it("distinguishes identical answers with different judgments from answer drift", async () => {
    await render(detail({ inconsistent: true, repeats: [1, 2].map((n) => obs(n, [
      score({ check_id: "correctness", grader_kind: "ai", grader_ref: "correctness@1", outcome: n === 1 ? "pass" : "fail" }),
    ], { final_answer: "Sales were $4.2M.", citations: [] })) }))
    expect(text("g1e-panel-varied")).toContain("The reviews disagree")
    expect(text("g1e-panel-varied")).not.toContain("answers differed")
  })

  it("wi_ux2_06 right: the rows matched, with the comparison behind Show comparison", async () => {
    const right = detail({
      outcome: "pass",
      checks: [{ check_id: "rows_match", outcome: "pass", reason: null }, { check_id: "citation_match", outcome: "pass", reason: null }],
      repeats: [obs(1, [score({ outcome: "pass" })], { query_results: [RESULT] })],
    })
    await render(right)
    expect(text("g1e-panel-sentence")).toBe("The results matched the reference.")
    expect(text("g1e-panel-comparison")).toBe("Show comparison · 120 rows")
    expect(text("g1e-panel-method")).not.toMatch(/Try 1|Across this question/)
    expect(q("g1e-panel-method")?.querySelectorAll('[data-check="rows_match"]')).toHaveLength(1)
    expect(q("g1e-panel-method")?.querySelector('[data-check="rows_match"]')?.textContent).toContain("Exact check")
    expect(q("g1e-panel-comparison-table")).toBeNull()
    await click(q("g1e-panel-show-comparison"))
    expect(q("g1e-panel-comparison-table")).not.toBeNull()
  })

  it("wi_ux2_06 right: the comparison is the query item the check matched, never a guess among several", async () => {
    const other = { ...RESULT, item_id: "handoff-0", row_count: 3, rows: [["North", 1], ["South", 2], ["East", 3]], rows_cut: false }
    const checks = [{ check_id: "rows_match", outcome: "pass" as const, reason: null }]
    const named = score({ outcome: "pass", reason: null, evidence: { match: "projection", item_id: "handoff-1", compared: "rows" } })
    await render(detail({ outcome: "pass", checks, repeats: [obs(1, [named], { query_results: [other, RESULT] })] }))
    expect(text("g1e-panel-comparison")).toContain("Show comparison · 120 rows")

    const unnamed = score({ outcome: "pass", reason: null, evidence: { match: "exact" } })
    await render(detail({ outcome: "pass", checks, repeats: [obs(1, [unnamed], { query_results: [other, RESULT] })] }))
    expect(q("g1e-panel-comparison")).toBeNull()
    expect(q("g1e-panel-show-comparison")).toBeNull()
  })

  it("wi_ux2_06 right: a repeat that wasn't graded never shows its failed item as matching", async () => {
    const short = { ...RESULT, row_count: 3, rows: [["North", 1], ["South", 2], ["East", 3]], rows_cut: false }
    const unread = score({ outcome: "not_evaluable", reason: "handoff_unread", evidence: { items: [
      { item_id: "handoff-1", outcome: "fail", reason: "row_count", row_count: 3, reference_row_count: 5 }] } })
    const named = score({ outcome: "pass", reason: null, evidence: { match: "exact", item_id: "handoff-1", compared: "rows" } })
    const checks = [{ check_id: "rows_match", outcome: "pass" as const, reason: null }]
    await render(detail({ outcome: "pass", checks, repeats: [
      obs(1, [unread], { query_results: [short] }), obs(2, [named], { query_results: [RESULT] })] }))

    expect(text("g1e-panel-comparison")).toContain("Show comparison · 120 rows")
  })

  it("wi_ux2_06 right: rows are shown as matching only from a pass", async () => {
    const unread = score({ outcome: "not_evaluable", reason: "handoff_unread", evidence: { item_ids: ["handoff-1"] } })
    const checks = [{ check_id: "rows_match", outcome: "pass" as const, reason: null }]
    await render(detail({ outcome: "pass", checks, repeats: [obs(1, [unread], { query_results: [RESULT] })] }))

    expect(q("g1e-panel-comparison")).toBeNull()
    expect(q("g1e-panel-show-comparison")).toBeNull()
  })

  it("wi_ux2_06 right: the comparison is the deciding repeat's, whichever repeat the route shows", async () => {
    const short = { ...RESULT, row_count: 3, rows: [["North", 1], ["South", 2], ["East", 3]], rows_cut: false }
    const on = (id: string) => score({ outcome: "pass", reason: null, evidence: { match: "exact", item_id: id, compared: "rows" } })
    const checks = [{ check_id: "rows_match", outcome: "pass" as const, reason: null }]
    await render(detail({ outcome: "pass", checks, repeats: [
      obs(1, [on("handoff-1")], { query_results: [RESULT] }),
      obs(2, [on("handoff-2")], { query_results: [short, { ...RESULT, item_id: "handoff-2" }] })] }))
    const second = q("g1e-panel-repeat-2")
    expect(second).not.toBeNull()

    await click(second)

    expect(text("g1e-panel-comparison")).toContain("Show comparison · 120 rows · Try 1")
    expect((q("g1e-panel-repeats") as HTMLDetailsElement).open).toBe(false)
  })

  it("wi_ux2_06 separates a citation failure from a correct answer without guessing what it read", async () => {
    await render(QUESTION_DETAIL_EXAMPLE)
    expect(text("g1e-panel-verdict")).toContain("✓ Right")
    expect(text("g1e-panel-split")).toContain("An expected source didn't match.")
    expect(text("g1e-panel-verdict")).not.toContain("instead of")
  })

  it("wi_ux2_06 not evaluable: the reason, Request access with the owner, and no comparison", async () => {
    const ne = detail({
      outcome: "not_evaluable",
      checks: [{ check_id: "rows_match", outcome: "not_evaluable", reason: AI_GATEWAY_REASON }],
      repeats: [obs(1, [score({ outcome: "not_evaluable", reason: AI_GATEWAY_REASON })])],
    })
    const onOpenGrant = vi.fn()
    await render(ne, { grants: [AI_GATEWAY_GRANT], onOpenGrant })
    expect(q("g1e-panel-verdict")?.getAttribute("data-answer")).toBe("not_evaluable")
    expect(text("g1e-panel-not-evaluable")).not.toMatch(/not evaluable/i)
    expect(text("g1e-panel-not-evaluable")).toContain("from the owner of the AI Gateway usage table")
    expect(q("g1e-panel-comparison")).toBeNull()
    await click(q("g1e-panel-request-access"))
    expect(onOpenGrant).toHaveBeenCalledWith(AI_GATEWAY_GRANT.id)
  })

  it("wi_ux2_06 not evaluable on an object the app can't read names that object's owner", async () => {
    const ne = detail({
      outcome: "not_evaluable",
      checks: [{ check_id: "rows_match", outcome: "not_evaluable", reason: "reference_no_access", object: "main.finance.revenue" }],
      repeats: [obs(1, [])],
    })
    await render(ne)
    expect(text("g1e-panel-request-access-owner")).toBe("Request access from the owner of revenue.")
    expect(q("g1e-panel-request-access")).toBeNull()
    expect(q("g1e-panel-comparison")).toBeNull()
  })

  it("wi_ux2_06 repeats that disagree say which said what", async () => {
    await render(detail({ inconsistent: true, repeats: [obs(1, [score({ outcome: "pass" })]), obs(2, [ROWS_FAIL])] }))
    expect(text("g1e-panel-varied")).toBe("Row checks differed: Try 1 passed, Try 2 failed.")
    expect(text("g1e-panel-meta")).toContain("asked twice")
  })

  it("W42: inconsistency alone does not establish that Genie One gave different answers", async () => {
    await render(detail({ inconsistent: true, repeats: [obs(1, [score({ outcome: "pass" })]), obs(2, [score({ outcome: "pass" })])] }))
    expect(text("g1e-panel-varied")).toContain("Compare")
    expect(host.textContent).not.toMatch(/Answers (varied|differed)/)
  })

  it("wi_ux2_06 flags suspect ground truth as a judgment, with no calibration words (JUDGE-1), never as retired", async () => {
    const judge = score({ check_id: "reference_wrong", grader_kind: "ai", outcome: "fail", probability: 0.7, evidence: { pick: "reference_wrong" } })
    await render(detail({ repeats: [obs(1, [ROWS_FAIL, judge])] }))
    expect(text("g1e-panel-key-wrong")).toBe("The AI review questioned the ground truth. It couldn’t confirm Genie One’s answer.")
    expect(text("g1e-reference-review")).toContain("Review ground truth before acting on a suggested fix.")
    expect(host.textContent).not.toMatch(/retire/i)
  })

  it("wi_ux2_06 a stopped run's unasked question says so", async () => {
    await render(detail({ outcome: "not_evaluable", checks: [], repeats: [] }), { stopped: true })
    expect(q("g1e-panel-verdict")?.getAttribute("data-answer")).toBe("not_asked")
    expect(text("g1e-panel-sentence")).toBe("The run stopped before this question was asked.")
    expect(text("g1e-panel-meta")).toContain("not asked")
  })
})

describe("wi_ux2_06 What Genie One showed replays the stored response (AC-WI-UX2-06.4)", () => {
  it("wi_ux2_06 thinking, reads, SQL behind Show SQL, the result behind Show table, the answer and citations", async () => {
    await render()
    await act(async () => { (q("g1e-panel-showed") as HTMLDetailsElement).open = true })
    expect(text("g1e-panel-thinking")).toContain("Understanding the question")
    expect(text("g1e-panel-reads")).toContain("orders")
    expect(text("g1e-panel-reads")).not.toContain("main.finance.orders")
    expect(text("g1e-panel-reads")).toContain("Revenue")
    expect(q("g1e-panel-sql")?.textContent).not.toContain("SELECT")
    await click(q("g1e-panel-show-sql"))
    expect(q("g1e-panel-sql")?.textContent).toContain("SELECT sum(net_amount)")
    expect(q("g1e-panel-result-table")).toBeNull()
    await click(q("g1e-panel-show-table"))
    const table = q("g1e-panel-result-table")!
    expect([...table.querySelectorAll("th")].map((th) => th.textContent)).toEqual(["region", "net"])
    expect([...table.querySelectorAll("tbody tr")].map((tr) => [...tr.querySelectorAll("td")].map((td) => td.textContent))).toEqual([["West", "120"], ["East", "null"]])
    expect(table.textContent).toContain("Showing 2 of 120 rows.")
    expect(text("g1e-panel-answer")).toBe(`Answer${OBS.final_answer!.replace(/\*\*/g, "")}`)
    expect(q("g1e-panel-answer")?.querySelector("strong")?.textContent).toBe("$3.9M")
  })

  it("wi_ux2_06 nothing stored reads None recorded, never an empty part", async () => {
    await render(detail({ repeats: [obs(1, [ROWS_FAIL], { path: [], query_items: [], query_results: [], final_answer: null, citations: [] })] }))
    for (const id of ["g1e-panel-thinking", "g1e-panel-reads", "g1e-panel-sql", "g1e-panel-result", "g1e-panel-answer"]) {
      expect(q(id)?.textContent).toContain("None recorded")
    }
  })

  it("wi_ux2_06 a backend before api 1.23 sends no query_results: the result reads None recorded", async () => {
    const old: Partial<ObservationView> = obs(1, [ROWS_FAIL])
    delete old.query_results
    await render(detail({ repeats: [old as ObservationView] }))
    expect(text("g1e-panel-result")).toContain("None recorded")
  })

  it("wi_ux2_21 the Cited list is gone: a source is a read or page line of the inventory, never a Cited part", async () => {
    const cite = (kind: Citation["kind"], label: string): Citation => ({ kind, ref: `${kind}-ref`, label, url: `https://example.com/${kind}` })
    await render(detail({ repeats: [obs(1, [ROWS_FAIL], { citations: [cite("query_result", "Query Result"), cite("snippet", "Snippet"), cite("page", "Revenue")] })] }))
    await act(async () => { (q("g1e-panel-showed") as HTMLDetailsElement).open = true })
    expect(q("g1e-panel-cited")).toBeNull()
    expect(q("g1e-panel-showed")?.textContent).not.toContain("Query Result")
  })

  it("L3-21 Genie One's 'Query Result' label in the answer is a chip to the repeat's result, never prose (walk 3)", async () => {
    // Dev run 5bfde345, g-7c9d156634c7c2d0: the stored answer carries a plain "Query Result" after a sentence.
    const final_answer = "Passengers fell roughly 4.4%. Query Result\n- **COVID impact** cut the spring months."
    await render(detail({ repeats: [obs(1, [ROWS_FAIL], { final_answer, query_results: [RESULT] })] }))
    await act(async () => { (q("g1e-panel-showed") as HTMLDetailsElement).open = true })
    const answer = q("g1e-panel-answer")!
    const chip = answer.querySelector<HTMLButtonElement>("[data-testid='g1e-md-query-result']")!
    expect(q("g1e-panel-result-table")).toBeNull()
    await click(chip)
    expect(q("g1e-panel-result-table")).not.toBeNull()
    // With no result recorded, the label is dropped.
    await render(detail({ repeats: [obs(1, [ROWS_FAIL], { final_answer, query_results: [] })] }))
    await act(async () => { (q("g1e-panel-showed") as HTMLDetailsElement).open = true })
    expect(q("g1e-panel-answer")?.textContent).not.toContain("Query Result")
    expect(q("g1e-panel-answer")?.textContent).toContain("Passengers fell roughly 4.4%.")
  })

  it("L3-21 the result's first column doesn't wrap, and a number sent as a string reads as one (run 5bfde345)", async () => {
    const result = { item_id: "handoff-1", columns: ["yr", "passenger_revenue_usd_000s"], row_count: 2,
      rows: [["2015", "5686949.720000001"], ["2016", "5800000.1"]], rows_cut: false }
    await render(detail({ repeats: [obs(1, [ROWS_FAIL], { query_results: [result] })] }))
    await act(async () => { (q("g1e-panel-showed") as HTMLDetailsElement).open = true })
    await click(q("g1e-panel-show-table"))
    const table = q("g1e-panel-result-table")!
    const firsts = [...table.querySelectorAll<HTMLElement>("tr > :first-child")]
    expect(firsts.map((c) => c.textContent)).toEqual(["yr", "2015", "2016"])
    for (const c of firsts) {
      expect(c.className.split(" ")).toContain("whitespace-nowrap")
      expect(c.style.minWidth).toBe("4ch")  // fitted to its longest value
    }
    expect([...table.querySelectorAll("tbody tr")].map((tr) => tr.lastElementChild?.textContent)).toEqual(["5,686,949.72", "5,800,000.1"])
  })

  it("L3-21 READ names a cited agent and a snippet by their labels, never 'an asset' or the hand-off's kind (run 5bfde345)", async () => {
    const agent = "01f05a1e5a1e00000000000000000002"
    const path = [
      { seq: 1, kind: "handoff" as const, ref: `agent:${agent}`, label: "Genie Agent", at: null },
      { seq: 2, kind: "citation" as const, ref: `agent:${agent}`, label: "Airline Commercial Revenue", at: null },
      { seq: 3, kind: "citation" as const, ref: "snippet:6f1c2d3e-0-3", label: "Knowledge snippet", at: null },
      { seq: 4, kind: "answer" as const, ref: null, label: "## Passenger revenue", at: null },
    ]
    await render(detail({ repeats: [obs(1, [ROWS_FAIL], { path })] }))
    await act(async () => { (q("g1e-panel-showed") as HTMLDetailsElement).open = true })
    const reads = [...q("g1e-panel-reads")!.querySelectorAll("li")].map((li) => li.textContent)
    expect(reads).toEqual(["Airline Commercial Revenue", "Knowledge snippet"])
  })

  it("wi_ux2_06 the replay shows no raw markup or SQL from a step's label (parity P1 1)", async () => {
    const path = [...OBS.path, { seq: 9, kind: "step" as const, ref: null, label: "<!-- raw step -->", at: null }, { seq: 10, kind: "sql_table" as const, ref: null, label: "SELECT 1 FROM main.x", at: null }]
    await render(detail({ repeats: [obs(1, [ROWS_FAIL], { path })] }))
    await act(async () => { (q("g1e-panel-showed") as HTMLDetailsElement).open = true })
    expect(text("g1e-panel-thinking")).toContain("Understanding the question")
    expect(text("g1e-panel-thinking")).not.toContain("<!--")
    expect(text("g1e-panel-reads")).not.toContain("SELECT")
  })
})

const LINE = (over: Partial<InventoryLine>): InventoryLine => ({
  kind: "read", ref: null, asset_kind: null, columns: [], row_count: null, sql: null, measure: null, group_by: [],
  time_grain: null, behaviour: null, values: [], ...over,
})

describe("wi_ux2_21 the inventory replaces All checks (AC-WI-UX2-21.3)", () => {
  it("wi_ux2_21 All checks is gone: each check's result sits on the line it graded, an AI judge's with no calibration pill", async () => {
    const inventory: InventoryRow[] = [
      { group: "said", kind: "behaviour", expected: LINE({ kind: "behaviour", behaviour: "answer" }), observed: LINE({ kind: "behaviour", behaviour: "answer" }),
        grade: "matched", check_id: "understood", reason: null, uncalibrated: true },
      { group: "did", kind: "query", expected: LINE({ kind: "query", sql: "SELECT 1" }), observed: LINE({ kind: "query", sql: "SELECT 2" }),
        grade: "missing", check_id: "rows_match", reason: "rows_differ", uncalibrated: false },
    ]
    await render(detail({ repeats: [obs(1, [ROWS_FAIL], { inventory })] }))

    expect(q("g1e-panel-checks")).toBeNull()
    const lines = qa("g1e-inventory-line")
    expect(lines.map((l) => l.getAttribute("data-grade"))).toEqual(["matched", "missing"])
    // JUDGE-1 (api 1.195): even an older reply's flag shows no pill
    expect(lines[0].querySelector("[data-testid='g1e-inventory-uncalibrated']")).toBeNull()
    expect(lines[0].textContent?.toLowerCase()).not.toContain("calibrat")
    expect(lines[1].querySelector("[data-testid='g1e-inventory-checked-by']")?.textContent).toContain("Answer")
  })
})

describe("wi_ux2_21 the answer beside the inventory (AC-WI-UX2-21.1)", () => {
  it("wi_ux2_21 on the full page the answer sits left and the inventory right; in the panel they stack", async () => {
    await render(WRONG, { page: true })
    expect(q("g1e-panel-split")?.getAttribute("data-page")).toBe("true")
    expect(q("g1e-panel-split")?.className).toContain("lg:grid-cols-2")

    await render(WRONG, { page: false })
    expect(q("g1e-panel-split")?.getAttribute("data-page")).toBeNull()
    expect(q("g1e-panel-split")?.className).not.toContain("grid-cols-2")
  })

  it("wi_ux2_21 a right answer's inventory folds to n of n lines matched, and opens", async () => {
    const inventory: InventoryRow[] = [
      { group: "looked", kind: "read", expected: LINE({ ref: "mv_revenue", asset_kind: "metric_view" }), observed: LINE({ ref: "mv_revenue", asset_kind: "metric_view" }),
        grade: "matched", check_id: "citation_match", reason: null, uncalibrated: false },
    ]
    await render(detail({ checks: [{ check_id: "rows_match", outcome: "pass", reason: null }], repeats: [obs(1, [], { inventory })] }))

    expect(text("g1e-inventory-folded")).toContain("1 of 1 lines matched")
    await click(q("g1e-inventory-open"))
    expect(qa("g1e-inventory-line")).toHaveLength(1)
  })
})

describe("wi_ux2_06 keys and the page (AC-WI-UX2-06.6)", () => {
  it("wi_ux2_06 J and K move, Esc closes, ⤢ asks for the page", async () => {
    const h = await render()
    await press("j")
    expect(h.onNext).toHaveBeenCalledOnce()
    await press("K")
    expect(h.onPrev).toHaveBeenCalledOnce()
    await press("Escape")
    expect(h.onClose).toHaveBeenCalledOnce()
    await click(q("g1e-panel-expand"))
    expect(h.onTogglePage).toHaveBeenCalledOnce()
  })

  it("wi_ux2_06 keys with a modifier, or typed in a field, are left alone", async () => {
    const h = await render()
    await act(async () => { window.dispatchEvent(new KeyboardEvent("keydown", { key: "j", metaKey: true, bubbles: true })) })
    const input = document.createElement("input")
    host.appendChild(input)
    await press("j", input)
    await press("Escape", input)
    expect(h.onNext).not.toHaveBeenCalled()
    expect(h.onClose).not.toHaveBeenCalled()
  })

  it("wi_ux2_06 the first and last questions disable the step that goes nowhere", async () => {
    await render(WRONG, { position: { index: 1, total: 1 } })
    expect((q("g1e-panel-prev") as HTMLButtonElement).disabled).toBe(true)
    expect((q("g1e-panel-next") as HTMLButtonElement).disabled).toBe(true)
  })

  it("wi_ux2_06 focus lands on the question once it loads", async () => {
    await render()
    expect(document.activeElement?.id).toBe("g1e-panel-title")
    expect(document.activeElement?.textContent).toBe(WRONG.question)
  })

  // the page is the question workspace, not the panel stretched; Back to the run leaves it.
  it("wi_ux2_06 ⤢ opens it as a page with its own URL, the tabs out of view, and back again", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({ questions: [m2Question(WRONG.question_id, "fail", { rows_match: "fail" })], asks_failed: 0 }, { status: "succeeded" }))
    api.getGenieOneEvalRunScorecard.mockResolvedValue({ built: false, detail: "Not built yet" })
    api.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: false, detail: "Not built yet" })
    api.getGenieOneEvalRunQuestion.mockResolvedValue({ built: true, data: WRONG })
    const routes: EvalQuestionsRoute[] = []
    function Routed() {
      const [route, setRoute] = useState<EvalQuestionsRoute>({ question: WRONG.question_id })
      return <RunScreen runId={RUN_ID} tab="questions" onBack={() => {}} onForbidden={() => {}}
        questionsRoute={route} onQuestionsRouteChange={(next) => { routes.push(next); setRoute(next) }} />
    }
    await act(async () => root.render(<Routed />))
    await settleLazyTabs()
    expect(q("g1e-panel")?.getAttribute("data-page")).toBeNull()
    await click(q("g1e-panel-expand"))
    await settleLazyTabs()
    for (let i = 0; i < 4; i++) await act(async () => { await import("./RunQuestionWorkspace"); await new Promise((r) => setTimeout(r, 0)) })
    expect(routes.at(-1)).toMatchObject({ question: WRONG.question_id, questionPage: true })
    expect(q("g1e-workspace")).not.toBeNull()
    expect(q("g1e-panel")).toBeNull()
    expect(host.querySelector("[role='tablist']")?.closest("[data-page-hidden]")).not.toBeNull()
    await click(q("g1e-ws-back"))
    expect(routes.at(-1)?.questionPage).toBeFalsy()
    expect(host.querySelector("[role='tablist']")?.closest("[data-page-hidden]")).toBeNull()
  })
})

describe("wi_ux2_06 what isn't here yet (AC-WI-UX2-06.7)", () => {
  // NIGHT-1 item 7 (a) supersedes AC-WI-UX2-06.7's "no Open in Genie One": each repeat's link
  // is the header's one line (g1e-panel-genie-one, tested below); the collapsed sections still carry none.
  it("wi_ux2_06 no Replay on the map, and Open in Genie One only in the header", async () => {
    await render(detail({ repeats: [obs(1, [ROWS_FAIL]), obs(2, [ROWS_FAIL], { deep_link: null })] }))
    for (const id of ["g1e-panel-showed", "g1e-panel-repeats"]) {
      await act(async () => { (q(id) as HTMLDetailsElement).open = true })
    }
    expect(host.textContent).not.toMatch(/Replay/i)
    expect([...host.querySelectorAll("a[href*='/one/chat']")].map((a) => a.getAttribute("data-testid"))).toEqual(["g1e-panel-genie-one"])
    expect(host.querySelector("[data-testid*='deep-link']")).toBeNull()
  })
})

describe("wi_ux2_06 what the panel says, in words (AC-WI-UX2-06.1, 06.4)", () => {
  const MD = "## Flights\n\nThere were **12** flights. [Query Result](https://example.com/q)\n\n| a | b |\n|---|---|\n| 1 | 2 |\n\n<img src=x onerror=alert(1)>"

  it("wi_ux2_06 Genie One's answer is rendered, never its Markdown source, beside the expected and in What Genie One showed", async () => {
    await render(detail({ repeats: [obs(1, [ROWS_FAIL], { final_answer: MD, query_results: [RESULT] })] }))
    await act(async () => { (q("g1e-panel-showed") as HTMLDetailsElement).open = true })
    for (const id of ["g1e-panel-answered-text", "g1e-panel-answer-text"]) {
      const el = q(id)
      expect(el, id).not.toBeNull()
      expect(el!.querySelector("h5")?.textContent).toBe("Flights")  // "##" sits two below the h3 it's under
      expect(el!.querySelector("strong")?.textContent).toBe("12")
      expect(el!.querySelectorAll("table td").length).toBe(2)
      const link = el!.querySelector("a")!
      expect([link.getAttribute("href"), link.getAttribute("target"), link.getAttribute("rel")]).toEqual(["https://example.com/q", "_blank", "noopener noreferrer"])
      expect(el!.querySelector("img")).toBeNull()
      for (const source of ["##", "**", "|---", "](https"]) expect(el!.textContent).not.toContain(source)
    }
  })

  it("wi_ux2_06 the panel says who answered in words, never the identity's code", async () => {
    await render(WRONG, { evalIdentity: "app" })
    expect(text("g1e-panel-meta")).toBe("asked once · Asked as the app, before asking groups")
    await render(WRONG, { evalIdentity: null })
    expect(text("g1e-panel-meta")).toBe("asked once")
    await render(WRONG, { evalIdentity: "something_else" })
    expect(text("g1e-panel-meta")).toBe("asked once")
  })

  const pairing = (unmatched: unknown) => score({ outcome: "fail", reason: "rows_differ", evidence: { items: [{ item_id: "handoff-1",
    outcome: "fail", reason: "rows_differ", unmatched_reference_column: unmatched }] } })
  it.each([
    ["the reference column by name", { index: 1, name: "net" }, "No column of the answer reproduces the reference's net column on every row.", "net"],
    ["the reference column by position when unnamed", { index: 1, name: null }, "No column of the answer reproduces the reference's column 2 on every row.", null],
    ["that no one pairing fits", null, "Each reference column matches some column of the answer, but no one pairing of them matches every row.", null],
    ["nothing recorded, never that there were no rows", { index: -1 }, "The check didn't record the reference's rows.", null],
  ])("wi_ux2_06 a column-pairing miss says %s (G-JDG-23)", async (_label, unmatched, sentence, code) => {
    await render(detail({ repeats: [obs(1, [pairing(unmatched)])] }))
    await click(q("g1e-panel-show-comparison"))
    expect(text("g1e-panel-expected-note")).toBe(sentence)
    expect(q("g1e-panel-expected-note")?.querySelector("code")?.textContent ?? null).toBe(code)
  })
})

describe("wi_ux2_06 load states", () => {
  it("wi_ux2_06 a route not built says so; a failure offers Try again", async () => {
    api.getGenieOneEvalRunQuestion.mockResolvedValueOnce({ built: false, detail: "Not built yet" })
    await act(async () => root.render(
      <QuestionPanel runId={RUN_ID} questionId="q-x" position={null} stopped={false} change={null} baselineLabel={null} evalIdentity={null}
        page={false} onPrev={vi.fn()} onNext={vi.fn()} onClose={vi.fn()} onTogglePage={vi.fn()} onOpenFix={vi.fn()} onForbidden={vi.fn()} />,
    ))
    await act(async () => {})
    expect(text("g1e-panel-not-built")).toBe("Question details aren't in this version yet.")
    expect(text("g1e-panel-position")).toBe("Question")
  })

  it("wi_ux2_06 a failed load says so, and Try again loads it", async () => {
    api.getGenieOneEvalRunQuestion.mockRejectedValueOnce(new ApiError("The warehouse didn't answer", 500))
    await render()
    expect(q("g1e-panel-error")?.getAttribute("role")).toBe("alert")
    expect(text("g1e-panel-error")).toContain("Couldn't load this question.")
    expect(text("g1e-panel-error")).toContain("The warehouse didn't answer")
    await act(async () => (q("g1e-panel-error")!.querySelector("button") as HTMLButtonElement).click())
    await act(async () => {})
    expect(api.getGenieOneEvalRunQuestion).toHaveBeenCalledTimes(2)
    expect(q("g1e-panel-error")).toBeNull()
    expect(q("g1e-panel-title")).not.toBeNull()
  })

  it("wi_ux2_06 a Databricks call that failed upstream reads as that, with Try again", async () => {
    api.getGenieOneEvalRunQuestion.mockRejectedValueOnce(new ApiError("Reading the stored answer failed", 502))
    await render()
    expect(q("g1e-panel-error")).toBeNull()
    expect(text("g1e-panel-upstream-detail")).toBe("Reading the stored answer failed")
    await act(async () => (q("g1e-panel-upstream-retry") as HTMLButtonElement).click())
    await act(async () => {})
    expect(q("g1e-panel-upstream")).toBeNull()
    expect(q("g1e-panel-title")).not.toBeNull()
  })

  it("lane Q10 the panel's upstream error names no exception class and no API path", async () => {
    api.getGenieOneEvalRunQuestion.mockRejectedValueOnce(new ApiError("Reading the stored answer failed: RuntimeError", 502))
    await render()
    expect(text("g1e-panel-upstream-detail")).toContain("Reading the stored answer failed")
    expect(text("g1e-panel-upstream-detail")).not.toMatch(/RuntimeError/)
  })

  it("wi_ux2_06 focus is on the panel's heading while it loads, not left on the page behind", async () => {
    api.getGenieOneEvalRunQuestion.mockReturnValue(new Promise(() => {}))
    await act(async () => root.render(
      <QuestionPanel runId={RUN_ID} questionId="q-x" position={null} stopped={false} change={null} baselineLabel={null} evalIdentity={null}
        page={false} onPrev={vi.fn()} onNext={vi.fn()} onClose={vi.fn()} onTogglePage={vi.fn()} onOpenFix={vi.fn()} onForbidden={vi.fn()} />,
    ))
    expect(q("g1e-panel-loading")).not.toBeNull()
    expect(document.activeElement?.id).toBe("g1e-panel-title")
  })
})

describe("the display guard (M21): the panel names its assets in words, never a raw ID or a three-part path", () => {
  const PAGE_ID = "00000000-0000-4000-8000-000000000101"

  it("the owner of the diagnosed page is named by its title, not its ID", async () => {
    await render()
    expect(displayProblems(text("g1e-panel-owner") ?? "")).toEqual([])
  })

  it("a diagnosed page with no citation title reads as a Page", async () => {
    await render(detail({ repeats: [obs(1, [ROWS_FAIL], { citations: [] })] }))
    expect(text("g1e-panel-owner")).toBe("Owner: Curator (owner of a Page)")
  })

  it("a read table reads as its name, not its path", async () => {
    await render()
    expect(displayProblems(text("g1e-panel-reads") ?? "")).toEqual([])
  })

  it("a route label that is a path or an ID reads in words", async () => {
    const route = STAGES.map((s) => (s.stage === "found_sources" ? { ...s, labels: [PAGE_ID] } : s))
    await render(detail({ repeats: [obs(1, [ROWS_FAIL], { route })] }))
    expect(displayProblems(text("g1e-panel-strip") ?? "")).toEqual([])
    expect(text("g1e-panel-strip")).toContain("an asset")
  })

  it("a citation whose label is its own ID reads by its kind", async () => {
    await render(detail({ repeats: [obs(1, [ROWS_FAIL], { inventory: [{ group: "looked", kind: "page", expected: null,
      observed: LINE({ kind: "page", ref: PAGE_ID }), grade: "extra", check_id: null, reason: null, uncalibrated: false }] })] }))
    expect(displayProblems(text("g1e-inventory-table") ?? "")).toEqual([])
    expect(text("g1e-inventory-table")).toContain("Pages")
    // The page reads by the name its citation gives, never "an asset" and never its ID.
    expect(text("g1e-inventory-table")).toContain("Revenue")
    expect(text("g1e-inventory-table")).not.toContain("an asset")
  })

  it("a reason that names a reference object names it in words", async () => {
    const ne = detail({
      outcome: "not_evaluable",
      checks: [{ check_id: "rows_match", outcome: "not_evaluable", reason: "reference_no_access", object: "main.finance.revenue" }],
      repeats: [obs(1, [])],
    })
    await render(ne)
    expect(displayProblems(text("g1e-panel-not-evaluable") ?? "")).toEqual([])
  })
})

// The panel names a readable asset from the run's scope resolution; with no scope, the question's own words only.
describe("F-152 the panel names a readable asset from the run's scope resolution", () => {
  const AGENT_ID = "0123456789abcdef0123456789abcdef"
  const RESOLUTION: Resolution = {
    ...RESOLUTION_EXAMPLE,
    assets: [{ ...RESOLUTION_EXAMPLE.assets[0], ref: AGENT_ID, kind: "genie_agent" as const, status: "ok" as const }],
    excluded: [],
  }
  const agentLine = [{
    group: "did" as const, kind: "agent" as const, expected: null,
    observed: LINE({ kind: "agent", ref: AGENT_ID, asset_kind: "genie_agent", observed_by: "handoff" }),
    grade: "extra" as const, check_id: null, reason: null, uncalibrated: false,
  }]
  const AGENT_DETAIL = detail({ sources: null, repeats: [obs(1, [], { inventory: agentLine })] })
  const settle = async () => {
    await act(async () => {})
    await act(async () => {})
  }

  beforeEach(() => {
    resetAssetNamesForTests()
    api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: scope({ resolution: RESOLUTION }) })
    api.listGenieOneEvalScopeAssets.mockResolvedValue({ built: true, data: [{ ref: AGENT_ID, name: "Airline Flight Operations" }] })
  })

  it("F-152 with the run's scope, a readable Genie Agent is named by the scope's title", async () => {
    await render(AGENT_DETAIL, { scope: { id: SCOPE_ID, version: 2 } })
    await settle()
    expect(api.getGenieOneEvalScope).toHaveBeenCalledWith(SCOPE_ID, 2)
    expect(text("g1e-inventory-table")).toContain("Airline Flight Operations")
    expect(text("g1e-inventory-table")).not.toContain("a Genie Agent")
  })

  it("F-152 with no scope, no scope is read and the scope's title never names the agent", async () => {
    await render(AGENT_DETAIL, { scope: null })
    await settle()
    expect(api.getGenieOneEvalScope).not.toHaveBeenCalled()
    expect(text("g1e-inventory-table")).not.toContain("Airline Flight Operations")
  })
})

describe("NIGHT-1 item 6: a stored result table reads", () => {
  it("NIGHT-1 headers keep one line with their name as the title; numbers sit right-aligned", async () => {
    await render()
    await act(async () => { (q("g1e-panel-showed") as HTMLDetailsElement).open = true })
    await click(q("g1e-panel-show-table"))
    const table = q("g1e-panel-result-table")!
    const [region, net] = [...table.querySelectorAll<HTMLTableCellElement>("th")]
    expect([region.title, net.title]).toEqual(["region", "net"])
    expect(net.className).toContain("whitespace-nowrap")
    const [west, figure] = [...table.querySelectorAll<HTMLTableCellElement>("tbody tr:first-child td")]
    expect(west.className).not.toContain("text-right")
    expect(figure.className).toContain("text-right")
  })
})

describe("NIGHT-1 item 7: each repeat's Open in Genie One, in the panel", () => {
  const A = "https://workspace.example.com/one/chat/threads/00000000000000000000000000000041"
  const B = "https://workspace.example.com/one/chat/threads/00000000000000000000000000000042"
  const two = (over: Partial<QuestionDetail> = {}): QuestionDetail =>
    ({ ...WRONG, repeats: [obs(1, [ROWS_FAIL], { deep_link: A }), obs(2, [ROWS_FAIL], { deep_link: B })], ...over })

  it("NIGHT-1 a live run shows one link per repeat, as the asking group", async () => {
    await render(two({ deep_links: "live" }), { askingGroupId: "123" })
    const links = [...host.querySelectorAll<HTMLAnchorElement>("[data-testid='g1e-panel-genie-one']")]
    expect(links.map((a) => a.textContent)).toEqual(["Repeat 1", "Repeat 2"])
    expect(links[0].href).toContain("00000000000000000000000000000041")
    expect(links[0].href).toContain("aid=123")
    expect(links[0].target).toBe("_blank")
  })

  it("NIGHT-1 an expired link says so instead of hiding it", async () => {
    await render(two({ deep_links: "expired", deep_links_expired: true }))
    expect(q("g1e-panel-genie-one")).toBeNull()
    expect(text("g1e-panel-genie-one-expired")).toBe("Genie One link expired: a later run cleared this identity's history.")
  })
})

describe("Task 4: AI reviewer note disclosure in QuestionPanel", () => {
  it("shows the structured failure, not a well-formed judge rationale on a single attempt", async () => {
    const rationale = "The reviewer mentioned an unpublished total."
    const ai = score({ check_id: "correctness", outcome: "fail", grader_kind: "ai", grader_ref: "correctness@4",
      reason: null, evidence: { verdict: "fail", prompt: "correctness@4", rationale }, trace_id: "tr-1" })
    await render(detail({
      run_id: RUN_ID,
      answer_outcome: "fail", checks: [{ check_id: "correctness", outcome: "fail", reason: null }],
      repeats: [obs(1, [ai], { trace_id: "tr-1" })],
    }))
    expect(host.textContent).not.toContain(rationale)
    expect(q("g1e-ai-reviewer-note")).toBeNull()
    const checks = q("g1e-panel-method")!.querySelectorAll('[data-check="correctness"]')
    expect(checks).toHaveLength(1)
    expect(checks[0].textContent).toContain("The AI review found a difference from the expected answer.")
  })

  it("does not accept a prefilled reviewer note on a conversation check", async () => {
    const check = { check_id: "groundedness", outcome: "fail" as const, reason: "Unreviewed reason prose.", reviewerNote: "Unapproved turn prose." }
    await render(detail({ answer_outcome: "fail", checks: [], repeats: [],
      conversation: { outcome: "fail", reason: "wrong_turn", turns: 1, wrong_turns: [1] },
      turns: [{ turn: 1, question: "What changed?", outcome: "fail", checks: [check], repeats: [],
        ground_truth: null, expected_sources: [], saved_grade: null }],
    }))
    expect(text("g1e-ws-turn-checks")).toContain("Groundedness")
    expect(host.textContent).not.toContain(check.reviewerNote)
    expect(host.textContent).not.toContain(check.reason)
    expect(q("g1e-ai-reviewer-note")).toBeNull()
  })

  it("merges single-attempt failed AI check note and resets disclosure when switching attempts", async ({ onTestFinished }) => {
    const target = { runId: RUN_ID, questionId: WRONG.question_id, asker: "default", turn: null, checkId: "groundedness" }
    const gate = vi.spyOn(reviewerNotes, "displaySafeAiReviewerNote").mockImplementation(reviewerNotes.reviewerNoteGateForTests!([
      { ...target, repeat: 1, traceId: "tr-1", text: "Try one unsupported claim." },
      { ...target, repeat: 2, traceId: "tr-2", text: "Try two unsupported claim." },
    ]))
    onTestFinished(() => gate.mockRestore())
    const ai = (rep: number, rationale: string) => ({
      check_id: "groundedness",
      repeat: rep,
      outcome: "fail" as const,
      reason: null,
      grader_kind: "ai" as const,
      grader_ref: "groundedness@3",
      probability: null,
      evidence: { verdict: "fail", prompt: "groundedness@3", rationale },
      trace_id: `tr-${rep}`,
    })
    await render(detail({
      run_id: RUN_ID,
      outcome: "fail",
      answer_outcome: "fail",
      checks: [{ check_id: "groundedness", outcome: "fail", reason: null }],
      repeats: [
        obs(1, [ai(1, "Try one unsupported claim.")], { trace_id: "tr-1" }),
        obs(2, [ai(2, "Try two unsupported claim.")], { trace_id: "tr-2" }),
      ],
    }))
    const method = q("g1e-panel-method") as HTMLDetailsElement
    await act(async () => { method.open = true })
    const note1 = method.querySelector<HTMLDetailsElement>('[data-testid="g1e-ai-reviewer-note"]')!
    expect(note1).not.toBeNull()
    expect(note1.textContent).toContain("Try one unsupported claim.")
    await act(async () => { note1.open = true })
    expect(note1.open).toBe(true)

    await click(q("g1e-panel-repeat-2"))
    const note2 = method.querySelector<HTMLDetailsElement>('[data-testid="g1e-ai-reviewer-note"]')!
    expect(note2).not.toBeNull()
    expect(note2.open).toBe(false)
    expect(note2.textContent).toContain("Try two unsupported claim.")
    expect(note2.textContent).not.toContain("Try one unsupported claim.")
  })
})
