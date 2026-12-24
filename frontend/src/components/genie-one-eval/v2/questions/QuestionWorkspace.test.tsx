// @vitest-environment jsdom
// one question, full height, with the run's questions beside it. Behaviour
// only: what is read, what is mounted, and what each control calls. Synthetic data only.
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { ObservationView, QuestionDetail, QuestionResult, SourceItem } from "@/types"
import { QUESTION_DETAIL_EXAMPLE, RUN_ID, m2Question } from "../../fixtures"
import { ApiError } from "@/lib/api"

const api = vi.hoisted(() => ({ getGenieOneEvalRunQuestion: vi.fn(), listGenieOneEvalRunVerdicts: vi.fn() }))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { QuestionWorkspace, type GroundTruthEditing, type QuestionPathMapProps } from "./QuestionWorkspace"
import * as reviewerNotes from "./reviewer-note"
import type { DraftActions } from "../../chat/useDraft"

const Q = QUESTION_DETAIL_EXAMPLE.question_id
const PAGE = "00000000-0000-4000-8000-000000000101"
const item = (kind: SourceItem["kind"], ref: string, label: string | null): SourceItem => ({ kind, ref, label })
const base = QUESTION_DETAIL_EXAMPLE.repeats[0]
const repeat = (n: number, over: Partial<ObservationView> = {}): ObservationView => ({ ...base, repeat: n, ...over })

const LIST: QuestionResult[] = [
  m2Question("q-a", "pass", { rows_match: "pass" }), m2Question(Q, "fail", { rows_match: "fail" }),
  m2Question("q-c", "not_evaluable", { rows_match: "not_evaluable" }),
]

function detail(over: Partial<QuestionDetail> = {}): QuestionDetail {
  return {
    ...QUESTION_DETAIL_EXAMPLE,
    repeats: [repeat(1), repeat(2, { final_answer: "Second answer." }), repeat(3, { status: "incomplete", final_answer: null })],
    sources: {
      outcome: "fail", answer_status: "checked", repeat: 1,
      expected: [item("page", PAGE, "Revenue"), item("table_or_metric_view", "main.finance.mv_revenue", "mv_revenue")],
      cited: [item("page", PAGE, "Revenue"), item("table_or_metric_view", "main.finance.orders", "orders")],
      missing: [item("table_or_metric_view", "main.finance.mv_revenue", "mv_revenue")],
      extra: [item("table_or_metric_view", "main.finance.orders", "orders")],
      // Each completed repeat's own lists, from the server; repeat 3 didn't complete and has none.
      per_repeat: [
        {
          repeat: 1, outcome: "fail",
          expected: [item("page", PAGE, "Revenue"), item("table_or_metric_view", "main.finance.mv_revenue", null)],
          cited: [item("page", PAGE, "Revenue"), item("table_or_metric_view", "main.finance.orders", "orders")],
          missing: [item("table_or_metric_view", "main.finance.mv_revenue", "mv_revenue")],
          extra: [item("table_or_metric_view", "main.finance.orders", "orders")],
        },
        {
          repeat: 2, outcome: "pass",
          expected: [item("page", PAGE, "Revenue"), item("table_or_metric_view", "main.finance.mv_revenue", "mv_revenue")],
          cited: [item("page", PAGE, "Revenue"), item("table_or_metric_view", "main.finance.mv_revenue", "mv_revenue")],
          missing: [], extra: [],
        },
      ],
    },
    ground_truth: { expected_answer: "About 3.9 million (synthetic).", expected_facts: ["Net revenue is 3.9 million", "Refunds are out"] },
    ...over,
  }
}

let host: HTMLDivElement
let root: Root
let client: { verdict: ReturnType<typeof vi.fn>; current: ReturnType<typeof vi.fn> }

beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  api.listGenieOneEvalRunVerdicts.mockResolvedValue({ run_id: RUN_ID, verdicts: [] })
  client = {
    verdict: vi.fn(async (ref: string, body: { verdict: "right" | "wrong" }) => ({ ref, verdict: body.verdict, recorded: true, trace_id: "t", assessment_id: "a" })),
    current: vi.fn(async (ref: string) => ({ ref, verdict: null, assessment_id: null, trace_id: "t" })),
  }
  vi.stubGlobal("localStorage", { getItem: () => null, setItem: () => {}, removeItem: () => {} })
  vi.stubGlobal("matchMedia", () => ({ matches: false, addEventListener: () => {}, removeEventListener: () => {} }))
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})

afterEach(() => {
  act(() => root.unmount())
  host.remove()
  vi.unstubAllGlobals()
})

const $ = (sel: string) => host.querySelector<HTMLElement>(sel)
const $$ = (sel: string) => [...host.querySelectorAll<HTMLElement>(sel)]

async function render(data: QuestionDetail | Error, props: Partial<Parameters<typeof QuestionWorkspace>[0]> = {}) {
  if (data instanceof Error) api.getGenieOneEvalRunQuestion.mockRejectedValue(data)
  else api.getGenieOneEvalRunQuestion.mockResolvedValue({ built: true, data })
  const handlers = { onOpenQuestion: vi.fn(), onBack: vi.fn(), onOpenFix: vi.fn(), onForbidden: vi.fn() }
  await act(async () => root.render(
    <QuestionWorkspace runId={RUN_ID} questionId={Q} questions={LIST} stopped={false} evalIdentity={null} client={client}
      {...handlers} {...props} />,
  ))
  for (let i = 0; i < 3; i++) await act(async () => {})
  return handlers
}

describe("Review one answer", () => {
  const ref = `${RUN_ID}:${Q}:1`
  const selected = () => $("[data-testid='g1e-ws-repeat']:not([hidden])")!
  const published = { source: "published" as const, publication_id: "a".repeat(64), policy_version: "1.0" }
  it("a question reloading behind the returning Advisor leaves focus and the draft in the composer", async () => {
    const composer = document.createElement("textarea")
    document.body.append(composer)
    try {
      composer.value = "unfinished"
      composer.focus()
      await render(detail({}), { advisorOpen: true })
      expect($("[data-testid='g1e-ws-title']")).not.toBeNull()
      expect(document.activeElement).toBe(composer)
      expect(composer.value).toBe("unfinished")
    } finally {
      composer.remove()
    }
  })

  it.each([{ initialRepeat: 99 }, { initialRepeat: 3 }, { initialTurn: 2 }, { initialRepeat: 1, linkedAsker: "persona:other" }])(
    "does not substitute a different answer for an unavailable Advisor link %j", async patch => {
      await render(detail({ run_id: RUN_ID, publication: published, held_out: false, review_findings: [], persona: null }),
        { linkedAsker: "base", advisorPublication: published, ...patch })
      expect($("[data-testid='g1e-ws-repeat']")).toBeNull()
      expect($("[data-testid='g1e-ws-link-unavailable']")?.textContent).toContain("no longer available")
    })
  it("binds Explain to the selected completed attempt, not the initial repeat", async () => {
    const ask = vi.fn()
    await render(detail({ run_id: RUN_ID, publication: published, held_out: false, review_findings: [], persona: null }),
      { onAskAboutQuestion: ask, advisorPublication: published, initialRepeat: 1 })
    await act(async () => $("[data-testid='g1e-ws-repeat-2']")!.click())
    await act(async () => $("[data-testid='g1e-ws-explain-answer']")!.click())
    expect(ask).toHaveBeenCalledWith({ focusQuestionId: Q, focusRepeat: 2, focusTurn: null, asker: "base" }, expect.any(HTMLElement))
    await act(async () => $("[data-testid='g1e-ws-repeat-3']")!.click())
    expect($("[data-testid='g1e-ws-explain-answer']")).toBeNull()
  })

  it("opens and highlights only the linked attempt’s sources, not every attempt", async () => {
    await render(detail({ run_id: RUN_ID, publication: published, held_out: false, review_findings: [], persona: null }),
      { linkedAsker: "base", advisorPublication: published, initialRepeat: 2, initialSection: "sources" })
    expect($$("[data-testid='g1e-ws-sources-details'][open]")).toHaveLength(1)
    const source = $("[data-testid='g1e-ws-sources-details'][open]")
    expect(source?.closest("[data-repeat]")?.getAttribute("data-repeat")).toBe("2")
    expect(source?.getAttribute("data-review-target")).toBe("sources")
    expect($("[data-testid='g1e-ws-gt-editor']")).toBeNull()
    await act(async () => $("[data-testid='g1e-ws-repeat-1']")!.click())
    expect(selected().querySelector("[data-review-target]")).toBeNull()
    expect(selected().querySelector("[data-testid='g1e-ws-sources-details'][open]")).toBeNull()
  })

  it("does not attribute a whole-question link to the first available answer", async () => {
    await render(detail({ run_id: RUN_ID, publication: published, held_out: false, review_findings: [], persona: null }),
      { linkedAsker: "base", advisorPublication: published, initialSection: "answer" })
    expect($("[data-review-target='answer']")).toBe($("[data-testid='g1e-ws-answers']"))
    expect(selected().querySelector("[data-review-target]")).toBeNull()
  })

  it("opens the exact conversation turn and attempt for an approved destination", async () => {
    const turns = [1, 2].map(turn => ({
      turn, question: `Turn ${turn}`, outcome: "pass" as const, checks: [], ground_truth: null, expected_sources: [], saved_grade: null,
      repeats: [repeat(1), repeat(2)],
    }))
    await render(detail({ run_id: RUN_ID, publication: published, held_out: false, review_findings: [], persona: null, turns, repeats: [] }),
      { linkedAsker: "base", advisorPublication: published, initialRepeat: 2, initialTurn: 2, initialSection: "answer" })
    const target = $("[data-review-target='answer']")
    expect(target?.getAttribute("data-repeat")).toBe("2")
    expect(target?.closest("[data-turn]")?.getAttribute("data-turn")).toBe("2")
    expect($$("[data-review-target]")).toHaveLength(1)
  })

  it("opens the base link and explains a Task 3 default-persona attempt without optional group metadata", async () => {
    const ask = vi.fn()
    await render(detail({ run_id: RUN_ID, publication: published, held_out: false, review_findings: [],
      persona: "default", repeats: [repeat(1, { observed: true, persona: null, run_as: null })] }),
    { linkedAsker: "base", initialRepeat: 1, onAskAboutQuestion: ask, advisorPublication: published })
    expect($("[data-testid='g1e-ws-link-unavailable']")).toBeNull()
    await act(async () => $("[data-testid='g1e-ws-explain-answer']")!.click())
    expect(ask).toHaveBeenCalledWith({ focusQuestionId: Q, focusRepeat: 1, focusTurn: null, asker: "base" }, expect.any(HTMLElement))
  })
  it.each([{ persona: "other" }, { run_as: "another-group" }, { turn: 2 }, { observed: false }])(
    "will not open or explain a contradictory attempt %j", async patch => {
      const data = detail({ run_id: RUN_ID, publication: published, held_out: false, review_findings: [],
        persona: "base", repeats: [repeat(1, patch)] })
      const props = { onAskAboutQuestion: vi.fn(), advisorPublication: published, initialRepeat: 1, askingGroupName: "test-group" }
      await render(data, props)
      expect($("[data-testid='g1e-ws-explain-answer']")).toBeNull()
      await render(data, { ...props, linkedAsker: "base" })
      expect($("[data-testid='g1e-ws-link-unavailable']")).not.toBeNull()
    })
  it.each([{ held_out: true }, { publication: null }, { review_findings: null }, { question_id: "wrong" }, { persona: undefined }])(
    "has no Explain control for unconfirmed evidence %j", async (change) => {
      await render(detail({ run_id: RUN_ID, publication: published, held_out: false, review_findings: [], persona: null, ...change }),
        { onAskAboutQuestion: vi.fn(), advisorPublication: published })
      expect($("[data-testid='g1e-ws-explain-answer']")).toBeNull()
    })
  it("binds each conversation answer to its own turn and repeat", async () => {
    const ask = vi.fn()
    const turns = [1, 2].map(turn => ({
      turn, question: `Turn ${turn}`, outcome: "pass" as const, checks: [], ground_truth: null, expected_sources: [], saved_grade: null,
      repeats: [repeat(1), repeat(2), repeat(3, { status: "error" })],
    }))
    await render(detail({ run_id: RUN_ID, publication: published, held_out: false, review_findings: [], persona: null, turns, repeats: [] }),
      { onAskAboutQuestion: ask, advisorPublication: published })
    const controls = $$("[data-testid='g1e-ws-explain-answer']")
    expect(controls).toHaveLength(4)
    await act(async () => controls[3].click())
    expect(ask).toHaveBeenCalledWith({ focusQuestionId: Q, focusRepeat: 2, focusTurn: 2, asker: "base" }, expect.any(HTMLElement))
  })
  it.each([
    { finished: false, expected: [item("page", PAGE, "Revenue")], message: "No attempt finished, so we couldn't check the sources." },
    { finished: true, expected: [item("mcp_server", "service", "Sales")], message: "We couldn't verify all expected sources." },
    { finished: true, expected: [], message: "No expected sources to check." },
  ])("explains unavailable source checks: $message", async ({ finished, expected, message }) => {
    const check = { outcome: "not_evaluable" as const, expected, cited: [], missing: [], extra: [] }
    await render(detail({ checks: [], outcome: "not_evaluable", answer_outcome: null, diagnosis: null,
      sources: { ...check, answer_status: "not_checked", repeat: finished && expected.length ? 1 : null,
        per_repeat: finished ? [{ ...check, repeat: 1 }] : [] },
      repeats: [finished ? repeat(1) : repeat(1, { status: "incomplete", final_answer: null, scores: [] })] }))
    expect(selected().textContent?.split(message)).toHaveLength(2)
    expect(selected().textContent).toContain("This run didn't score the answer.")
    expect(selected().textContent).not.toContain("graded on its sources only")
  })

  it("explains a single AI comparison once, keeping any separate citation issue and the review notice", async () => {
    await render(detail({ repeats: [repeat(1, { scores: [] })], answer_outcome: "fail", checks: [
      { check_id: "correctness", outcome: "fail", reason: null },
      { check_id: "citation_match", outcome: "fail", reason: null },
    ] }))
    expect($("header")?.textContent).toContain("The AI review found a difference from the expected answer.")
    expect($$("[data-testid='g1e-ws-wrong-line']").map((e) => e.textContent)).toEqual([expect.stringContaining("mv_revenue")])
    expect(selected().textContent?.split("1 expected source missing.")).toHaveLength(2)
    expect(selected().textContent).not.toMatch(/correctness judge|across this question|from the original run|Try 1/i)
    expect(selected().textContent).toContain("It doesn't change this run's score or the benchmark.")
  })

  it("keeps the access warning instead of treating a restricted fact as missing", async () => {
    await render(detail({ repeats: [repeat(1)], answer_outcome: "fail", checks: [
      { check_id: "facts_match", outcome: "fail", reason: "access_leak" },
    ] }))
    expect($("header")?.textContent).toContain("The answer included a fact outside this group's access.")
    expect($("[data-testid='g1e-ws-wrong-line']")).toBeNull()
  })

  it("compares the two answers first and separates the citation finding from answer accuracy", async () => {
    await render(detail())
    const comparison = selected().querySelector("[data-testid='g1e-answer-pair']")!
    expect(comparison.textContent).toMatch(/Expected answer.*3.9 million.*Genie One's answer.*\$3.9M/)
    expect($("header")?.textContent).toContain("Right")
    expect($("[data-testid='g1e-ws-wrong-line']")?.textContent).toContain("mv_revenue")
    expect($("[data-testid='g1e-ws-wrong-line']")?.textContent).not.toContain("Revenue")
    expect(selected().textContent).not.toContain("AI verdict")
    expect(selected().querySelector("details summary")?.textContent).toContain("View sources")
    await act(async () => $("[data-testid='g1e-ws-repeat-2']")!.click())
    expect(selected().textContent).toContain("Second answer.")
    expect(selected().textContent).not.toContain("didn't cite")
    expect(selected().querySelector("[data-testid='g1e-live-right']")?.getAttribute("aria-pressed")).toBe("false")
  })

  it("sends a missing citation to the existing comparison, never a change to the cited asset", async () => {
    await render(detail({ review_step: "review_sources", diagnosis: null, recommendation_ids: [] }))
    const toggle = selected().querySelector("details summary")!
    expect(toggle.textContent).toContain("Review sources")
    await act(async () => (toggle as HTMLElement).click())
    expect(toggle.closest("details")?.open).toBe(true)
    expect(selected().textContent).toContain("mv_revenue")
    expect(selected().textContent).not.toMatch(/never read|ignored|consolidate/i)
    expect($("[data-testid='g1e-ws-open-fix']")).toBeNull()
    await act(async () => $("[data-testid='g1e-ws-repeat-2']")!.click())
    expect(selected().querySelector("details summary")?.textContent).toBe("View sources")
    expect(api.getGenieOneEvalRunQuestion).toHaveBeenCalledTimes(1)
  })

  it("labels the calculation in the list and gives a missing source priority in the answer", async () => {
    const q = m2Question(Q, "pass", { rows_match: "pass", citation_match: "fail" })
    await render(detail({ review_step: "review_sources", answer_outcome: "pass", checks: q.checks }),
      { questions: [{ ...q, answer_outcome: "pass" }] })
    expect($("[data-testid='g1e-ws-list-row']")?.textContent).toContain("Right by calculation")
    expect(selected().textContent).toContain("Review sources")
    expect(selected().textContent).not.toContain("Check the final figure")
  })

  it("qualifies a row match even when a different figure is prominent", async () => {
    await render(detail({ review_step: "none", answer_outcome: "pass", diagnosis: null, recommendation_ids: [],
      checks: [{ check_id: "rows_match", outcome: "pass", reason: null }], sources: null,
      repeats: [repeat(1, { final_answer: "$4.5M" })], ground_truth: { expected_answer: "$4.2M", expected_facts: [] } }))
    expect($("header")?.textContent).toContain("Calculation matched")
    expect($("header")?.textContent).not.toContain("Right")
    expect(selected().textContent).toContain("Check the final figure")
    expect(selected().textContent).not.toContain("wrong figure")
  })

  it.each([
    ["clarify_question", "Clarify the question"], ["review_expectation", "Review ground truth"],
    ["investigate_answer", "Check the calculation"],
  ] as const)("explains %s without an operative fix", async (step, action) => {
    await render(detail({ review_step: step, answer_outcome: "fail", diagnosis: null, recommendation_ids: [],
      checks: [{ check_id: "rows_match", outcome: "fail", reason: "rows_differ" }], repeats: [repeat(1)] }))
    expect(selected().textContent).toContain(action)
    expect(selected().textContent).not.toMatch(/No suggested fix|cause is unknown/)
    expect($("[data-testid='g1e-ws-open-fix']")).toBeNull()
  })

  it("opens all and only related fixes even without a diagnosis or failed checks", async () => {
    const onOpenFixes = vi.fn()
    const on = await render(detail({ diagnosis: null, checks: [], recommendation_ids: ["b", "a", "b"] }), { onOpenFixes })
    const button = $("[data-testid='g1e-ws-open-fix']")!
    expect(button.textContent).toBe("Review 2 related fixes")
    await act(async () => button.click())
    expect(onOpenFixes).toHaveBeenCalledWith(["b", "a"])
    expect(on.onOpenFix).not.toHaveBeenCalled()
  })

  it("explains which comparison decided the answer score when a separate AI check disagreed", async () => {
    await render(detail({
      answer_outcome: "pass", checks: [{ check_id: "rows_match", outcome: "pass", reason: null },
        { check_id: "correctness", outcome: "fail", reason: null }],
      repeats: [repeat(1, { final_answer: "$4.5M", scores: [base.scores[0], { ...base.scores[0],
        check_id: "correctness", outcome: "fail", grader_kind: "ai", evidence: { verdict: "fail" } }] })],
      reference: { sql: "SELECT SUM(amount) FROM orders", result: {
        columns: ["net_sales"], row_count: 1, rows: [["4500000"]], rows_cut: false,
      } },
      ground_truth: { expected_answer: "$4.2M", expected_facts: [] },
    }))
    const pair = selected().querySelector("[data-testid='g1e-answer-pair']")!
    expect(pair.textContent).toMatch(/Expected answer.*\$4\.2M.*At run time.*net_sales: 4500000.*Genie One's answer.*\$4\.5M/)
    expect(pair.textContent).toContain("The calculation decided the answer score. The saved answer and facts didn't override it.")
    expect(selected().textContent).toContain("The AI review found a difference from the expected answer.")
    expect(pair.textContent).not.toContain("not the saved answer")
    expect($("[data-testid='g1e-ws-answer']")?.dataset.answer).toBe("right")
  })

  it("reports an incidental row comparison without treating it as the answer score or denying it happened", async () => {
    await render(detail({ answer_outcome: null, sources: { ...detail().sources!, answer_status: "not_checked" },
      checks: [{ check_id: "rows_match", outcome: "pass", reason: null }], repeats: [repeat(1)],
      reference: { sql: "SELECT 1", result: null } }))
    expect(selected().textContent).toContain("This run didn't score the answer.")
    expect(selected().textContent).not.toMatch(/didn't compare|calculation decided the answer score|answer not checked/i)
    expect($("[data-testid='g1e-ws-answer']")?.dataset.answer).toBe("not_evaluable")
  })

  it("describes source matches across attempts without claiming each agent was literally cited", async () => {
    const lists = { expected: [item("agent", "sales", "Sales")], cited: [item("table_or_metric_view", "main.demo.sales", "Sales")],
      missing: [], extra: [], outcome: "pass" as const }
    await render(detail({ repeats: [repeat(1), repeat(2)], checks: [], sources: { ...lists, answer_status: "checked", repeat: 1,
      per_repeat: [1, 2].map((n) => ({ ...lists, repeat: n })) } }))
    expect(selected().textContent).toContain("Every completed attempt passed the source check.")
    expect(selected().textContent).not.toMatch(/every expected source is cited|cited all expected sources/i)
  })

  it("says under the expected answer that the answer must go through the expected Genie Agent, and nothing without sources", async () => {
    const lists = { expected: [{ ...item("agent", "0123456789abcdef0123456789abcdef", null), name: "Flight Operations" }],
      cited: [], missing: [], extra: [], outcome: "fail" as const }
    await render(detail({ repeats: [repeat(1)], sources: { ...lists, answer_status: "checked", repeat: 1 } }))
    const block = $("[data-testid='g1e-ws-expected-sources']")
    expect(block?.querySelector("h3")?.textContent).toBe("Expected route")
    expect([...block!.querySelectorAll("li")].map((li) => li.textContent)).toEqual(["Through the Genie Agent Flight Operations"])
    expect(block?.textContent).toContain("An answer that doesn't go through it is wrong")
    await render(detail({ repeats: [repeat(1)], sources: { ...lists, expected: [], answer_status: "checked", repeat: 1 } }))
    expect($("[data-testid='g1e-ws-expected-sources']")).toBeNull()
  })

  it.each([
    ["genie_one_correct", "pass", "favored Genie One’s answer"],
    ["reference_wrong", "fail", "questioned the ground truth"],
    ["both_right", "pass", "two valid readings"],
    ["neither", "pass", "questioned both"],
    ["none_of_these", "pass", "couldn’t tell"],
    ["reference_right", "pass", null],
  ] as const)(
    "respects the JUDGE-1 pick %s (%s) without overriding the published check or inventing a new fix", async (pick, outcome, words) => {
      const score = { ...base.scores[0], repeat: 1, check_id: "reference_wrong", grader_kind: "ai" as const,
        outcome, evidence: { pick } }
      const on = await render(detail({ recommendation_ids: ["existing"], answer_outcome: "fail",
        checks: [{ check_id: "rows_match", outcome: "fail", reason: "rows_differ" }, { check_id: "reference_wrong", outcome, reason: null }],
        repeats: [repeat(1, { scores: [{ ...base.scores[0], outcome: "fail", reason: "rows_differ" }, score] })] }))
      expect($("[data-testid='g1e-ws-answer']")?.dataset.answer).toBe("wrong")
      const note = $("[data-testid='g1e-reference-review']")
      const button = $("[data-testid='g1e-ws-open-fix']")!
      if (words === null) expect(note).toBeNull()
      else {
        expect(note?.textContent).toContain(words)
        expect(note?.textContent).toContain("Review ground truth before acting on a suggested fix.")
        expect(note!.textContent).not.toContain(pick)
        expect(note!.compareDocumentPosition(button) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
      }
      await act(async () => button.click())
      expect(on.onOpenFix).toHaveBeenCalledWith("existing")
    },
  )

  it("keeps the warning before a question-wide suggestion when the dispute is on another attempt", async () => {
    const judge = { ...base.scores[0], repeat: 2, check_id: "reference_wrong", grader_kind: "ai" as const,
      outcome: "pass" as const, evidence: { pick: "both_right" } }
    await render(detail({ recommendation_ids: ["existing"], answer_outcome: "fail",
      checks: [{ check_id: "rows_match", outcome: "fail", reason: "rows_differ" }],
      repeats: [repeat(1), repeat(2, { scores: [{ ...base.scores[0], outcome: "fail", repeat: 2 }, judge] })] }))
    const note = $("[data-testid='g1e-reference-review']")!
    expect(note?.textContent).toMatch(/Try 2: .*two valid readings.*Review ground truth/)
    expect(note.compareDocumentPosition($("[data-testid='g1e-ws-open-fix']")!) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
    await act(async () => $("[data-testid='g1e-ws-repeat-2']")!.click())
    expect($$("[data-testid='g1e-reference-review']")).toHaveLength(1)
    expect(selected().textContent).toContain("two valid readings")
  })

  it.each([
    ["another repeat", { repeat: 2 }],
    ["a human grade", { grader_kind: "human" }],
    ["a skipped check", { outcome: "not_evaluable" }],
    ["a confirmed reference", { evidence: { pick: "reference_right" } }],
  ] as const)("doesn't infer a dispute or score on an unscored answer from %s", async (_, over) => {
    const score = { ...base.scores[0], repeat: 1, check_id: "reference_wrong", grader_kind: "ai" as const,
      outcome: "pass" as const, evidence: { pick: "both_right" }, ...over }
    await render(detail({ answer_outcome: null, checks: [], reference: { sql: "SELECT 1", result: null },
      repeats: [repeat(1, { scores: [score] })] }))
    expect($("[data-testid='g1e-reference-review']")).toBeNull()
    expect(selected().textContent).not.toContain("The calculation decided the answer score")
  })

  it("reuses exact run verdicts, including an explicit null, and reports only recorded grades", async () => {
    const onVerdictRecorded = vi.fn()
    await render(detail(), { onVerdictRecorded, runVerdicts: { run_id: RUN_ID, verdicts: [
      { ref, verdict: "wrong" }, { ref: `${RUN_ID}:${Q}:2`, verdict: null },
    ] } })
    expect(api.listGenieOneEvalRunVerdicts).not.toHaveBeenCalled()
    expect(client.current).not.toHaveBeenCalled()
    expect(selected().querySelector("[data-testid='g1e-live-wrong']")?.getAttribute("aria-pressed")).toBe("true")
    await act(async () => selected().querySelector<HTMLElement>("[data-testid='g1e-live-right']")!.click())
    expect(onVerdictRecorded).toHaveBeenCalledWith(ref, "right")
  })

  it("waits for shared verdicts and never replaces a new grade with a late read", async () => {
    const onForbidden = vi.fn()
    await render(detail(), { runVerdicts: null, onForbidden })
    expect(client.current).not.toHaveBeenCalled()
    await act(async () => $("[data-testid='g1e-live-wrong']")!.click())
    await render(detail(), { runVerdicts: { run_id: RUN_ID, verdicts: [{ ref, verdict: "right" }] }, onForbidden })
    expect($("[data-testid='g1e-ws-answer']")?.dataset.answer).toBe("wrong")
    expect($("[data-testid='g1e-live-wrong']")?.getAttribute("aria-pressed")).toBe("true")
    expect(client.current.mock.calls.map(([id]) => id)).toEqual([`${RUN_ID}:${Q}:2`])
  })

  it("overlays a reconciled review on the answer and list even after an older bulk read arrives", async () => {
    const onVerdictRecorded = vi.fn()
    const onForbidden = vi.fn()
    client.verdict.mockRejectedValueOnce(Object.assign(new Error(), { status: 408 }))
    client.current.mockResolvedValueOnce({ ref, verdict: "wrong", trace_id: "t", assessment_id: "a" })
    const data = detail({ repeats: [repeat(1)] })
    await render(data, { runVerdicts: null, onForbidden, onVerdictRecorded })
    await act(async () => $("[data-testid='g1e-live-wrong']")!.click())
    const check = () => {
      expect($("[data-testid='g1e-live-wrong']")?.getAttribute("aria-pressed")).toBe("true")
      expect($("[data-testid='g1e-ws-answer']")?.dataset.answer).toBe("wrong")
      expect($(`[data-testid='g1e-ws-list-row'][data-question-id='${Q}']`)?.dataset.yourVerdict).toBe("wrong")
    }
    check()
    await render(data, { runVerdicts: { run_id: RUN_ID, verdicts: [{ ref, verdict: "right" }] }, onForbidden, onVerdictRecorded })
    check()
    expect(onVerdictRecorded).toHaveBeenCalledExactlyOnceWith(ref, "wrong")
    expect(client.verdict).toHaveBeenCalledOnce()
    expect(client.current).toHaveBeenCalledExactlyOnceWith(ref)
  })

  it("rejects verdicts from another run and warns when the parent could not read them", async () => {
    await render(detail(), { runVerdicts: { run_id: "other", verdicts: [{ ref, verdict: "wrong" }] } })
    expect($("[data-testid='g1e-ws-answer']")?.dataset.decidedBy).toBe("judges")
    const onRetryVerdicts = vi.fn()
    await render(detail(), { runVerdicts: null, verdictsUnread: true, onRetryVerdicts })
    expect($("[data-testid='g1e-ws-verdicts-unread']")).not.toBeNull()
    await act(async () => $("[data-testid='g1e-ws-verdicts-retry']")!.click())
    expect(onRetryVerdicts).toHaveBeenCalledOnce()
  })

  it("keeps recorded grades inside their viewer and run lifetime", async () => {
    const draw = async (viewer: string, runId: string) => {
      api.getGenieOneEvalRunQuestion.mockResolvedValue({ built: true, data: detail({ run_id: runId, repeats: [repeat(1)] }) })
      await act(async () => root.render(<QuestionWorkspace key={viewer} runId={runId} questionId={Q}
        questions={LIST} stopped={false} evalIdentity={null} client={client}
        runVerdicts={{ run_id: runId, verdicts: [{ ref: `${runId}:${Q}:1`, verdict: null }] }}
        onOpenFix={vi.fn()} onOpenQuestion={vi.fn()} onBack={vi.fn()} onForbidden={vi.fn()} />))
    }
    await draw("viewer-a", RUN_ID)
    await act(async () => $("[data-testid='g1e-live-wrong']")!.click())
    await draw("viewer-b", RUN_ID)
    expect($("[data-testid='g1e-live-wrong']")?.getAttribute("aria-pressed")).toBe("false")
    await act(async () => $("[data-testid='g1e-live-wrong']")!.click())
    await draw("viewer-b", "next-run")
    expect($("[data-testid='g1e-live-wrong']")?.getAttribute("aria-pressed")).toBe("false")
    expect(client.current).not.toHaveBeenCalled()
  })
})

describe("the grade given at save, in the workspace", () => {
  const withGrade = (q: QuestionResult, verdict: "right" | "wrong", disagrees: boolean): QuestionResult =>
    ({ ...q, saved_grade: { verdict, graded_by_you: true }, disagrees })
  const GRADED = [withGrade(LIST[0], "wrong", true), withGrade(LIST[1], "right", true), LIST[2]]
  const rowOf = (id: string) => $(`[data-testid='g1e-ws-list-row'][data-question-id='${id}']`)

  it("each listed question shows its grade at save and marks a disagreement; one with none shows nothing", async () => {
    await render(detail(), { questions: GRADED })
    expect(rowOf("q-a")?.querySelector<HTMLElement>("[data-testid='g1e-ws-saved-grade']")?.dataset.verdict).toBe("wrong")
    expect(rowOf("q-a")?.querySelector("[data-testid='g1e-ws-disagrees']")).not.toBeNull()
    expect(rowOf("q-c")?.querySelector("[data-testid='g1e-ws-saved-grade']")).toBeNull()
    expect(rowOf("q-c")?.querySelector("[data-testid='g1e-ws-disagrees']")).toBeNull()
  })

  it("the header shows the open question's grade at save beside its outcome, with the disagreement marked", async () => {
    await render(detail(), { questions: GRADED })
    const header = $("header")!
    expect(header.querySelector<HTMLElement>("[data-testid='g1e-ws-saved-grade']")?.dataset.verdict).toBe("right")
    expect(header.querySelector("[data-testid='g1e-ws-disagrees']")).not.toBeNull()
  })

  // "The judges disagree: confirm it" is a path to the answer's verdict.
  it("M24d confirm it takes you to the answer's verdict", async () => {
    await render(detail(), { questions: GRADED })
    const confirm = $("header")!.querySelector<HTMLButtonElement>("[data-testid='g1e-ws-confirm']")
    expect(confirm?.textContent).toContain("confirm it")
    await act(async () => confirm!.click())
    expect((document.activeElement as HTMLElement | null)?.dataset.testid).toBe("g1e-live-right")
  })

  it("M24d a failed read of your verdicts says so, with Try again, and the judges' outcomes show", async () => {
    api.listGenieOneEvalRunVerdicts.mockRejectedValue(Object.assign(new Error("x"), { status: 502 }))
    await render(detail())
    expect($("[data-testid='g1e-ws-verdicts-unread']")?.textContent).toContain("Couldn't read your verdicts")
    expect($("[data-testid='g1e-ws-verdicts-retry']")).not.toBeNull()
  })

  it("a run from before saved grades shows nothing of them", async () => {
    await render(detail())
    expect($$("[data-testid='g1e-ws-saved-grade']")).toHaveLength(0)
    expect($$("[data-testid='g1e-ws-disagrees']")).toHaveLength(0)
  })
})

describe("a persona graded against its own ground truth", () => {
  const EMEA_REF = "syn_cat.syn_fin.mv_revenue_emea"
  const withPersonas: QuestionResult[] = LIST.map((q) => q.question_id !== Q ? q : {
    ...q,
    personas: [
      { persona: "emea", outcome: "pass", checks: [], expect: "answer", expected: {
        expected_answer: "About 1.2 million.", expected_facts: ['"1.2 million"'],
        expected_sources: [{ kind: "table_or_metric_view", ref: EMEA_REF, label: null, name: "EMEA revenue" }] } },
      { persona: "analyst", outcome: "fail", checks: [], expect: "answer", expected: null },
    ],
  })

  it("shows what a persona with its own ground truth was graded against, by name, and nothing for one without", async () => {
    await render(detail(), { questions: withPersonas })
    const rows = $$("[data-testid='g1e-ws-personas'] li")
    const emea = rows.find((r) => r.textContent?.includes("emea"))!
    const analyst = rows.find((r) => r.textContent?.includes("analyst"))!
    const expected = emea.querySelector("[data-testid='g1e-ws-persona-expected']")
    expect(expected?.textContent).toContain("About 1.2 million.")
    expect(expected?.textContent).toContain("1.2 million")
    expect(expected?.textContent).toContain("EMEA revenue")
    expect(expected?.textContent).not.toContain(EMEA_REF)
    expect(analyst.querySelector("[data-testid='g1e-ws-persona-expected']")).toBeNull()
  })

  it("PX2: each persona's result is separate from the base comparison, saying why its access is unknown", async () => {
    const unknown: QuestionResult[] = LIST.map((q) => q.question_id !== Q ? q : {
      ...q,
      personas: [
        { persona: "analyst", outcome: "not_evaluable", checks: [], expect: null, reason: "access_unknown",
          access_reason: null, cant_tell: [{ asset: "syn_cat.syn_fin.table_b", reason: "grants_unreadable" }] },
        { persona: "exec", outcome: "pass", checks: [], expect: "answer" },
      ],
    })
    await render(detail(), { questions: unknown })
    const sections = $("[data-testid='g1e-ws-sections']")!
    expect(sections.firstElementChild?.getAttribute("data-testid")).toBe("g1e-ws-answers")
    const words = $$("[data-testid='g1e-ws-persona-words']").map((w) => w.textContent)
    expect(words[0]).toContain("the app can't see the grants on syn_cat.syn_fin.table_b")
    expect(words[1]).toBe("Answered, as expected")
    expect($("[data-testid='g1e-ws-answers'] [data-testid='g1e-ws-personas']")).toBeNull()
  })
})

describe("lane Q: the question workspace", () => {
  it("reads the question from the run's question route and shows it with each repeat's answer", async () => {
    await render(detail())
    expect(api.getGenieOneEvalRunQuestion).toHaveBeenCalledWith(RUN_ID, Q)
    expect($("[data-testid='g1e-ws-title']")?.textContent).toContain(QUESTION_DETAIL_EXAMPLE.question)
    // The answer check passed and the sources check failed: the headline is the question's overall outcome.
    expect($("[data-testid='g1e-ws-outcome']")?.dataset.outcome).toBe("fail")
    expect($$("[data-testid='g1e-ws-repeat']").map((r) => r.dataset.repeat)).toEqual(["1", "2", "3"])
    expect(host.textContent).not.toContain("Second answer.")
    await act(async () => $("[data-testid='g1e-ws-repeat-2']")!.click())
    expect($("[data-testid='g1e-ws-repeat'][data-repeat='2']")?.textContent).toContain("Second answer.")
  })

  it("mounts Chat's AnswerJudging once per completed repeat, on the run answer's verdict ref, and reads the verdict back", async () => {
    await render(detail())
    const judged = $$("[data-testid='g1e-ws-repeat']").filter((r) => r.querySelector("[data-testid='g1e-answer-judging']"))
    expect(judged.map((r) => r.dataset.repeat)).toEqual(["1", "2"])
    expect(client.current.mock.calls.map((c) => c[0]).sort()).toEqual([`${RUN_ID}:${Q}:1`, `${RUN_ID}:${Q}:2`])
    await act(async () => $("[data-testid='g1e-ws-repeat'][data-repeat='2'] [data-testid='g1e-live-wrong']")!.click())
    expect(client.verdict).toHaveBeenCalledWith(`${RUN_ID}:${Q}:2`, { verdict: "wrong" })
  })

  it("shows a redacted question's answers without any verdict buttons", async () => {
    await render(detail({ redaction: { reason: "cites_unreadable_asset", owner_check_incomplete: false } }))
    expect($("[data-testid='g1e-answer-judging']")).toBeNull()
    expect(client.current).not.toHaveBeenCalled()
  })

  it("shows each repeat's own cited, missing and extra sources, as the server listed them, in the shared sources section", async () => {
    await render(detail())
    const states = (n: number, state: string) => [...$(`[data-testid='g1e-ws-repeat'][data-repeat='${n}']`)!
      .querySelectorAll<HTMLElement>(`[data-section='sources'] [data-source-state='${state}']`)].map((e) => e.dataset.ref)
    expect(states(1, "missing")).toEqual(["main.finance.mv_revenue"])
    expect(states(1, "extra")).toEqual(["main.finance.orders"])
    expect(states(1, "cited")).toEqual([PAGE, "main.finance.orders"])
    expect(states(2, "missing")).toEqual([])
    expect(states(2, "cited")).toEqual([PAGE, "main.finance.mv_revenue"])
  })

  it("lists only what a repeat cited when the server gave that repeat no lists, never judging them itself", async () => {
    await render(detail())
    const third = $("[data-testid='g1e-ws-repeat'][data-repeat='3']")!
    expect(third.querySelector("[data-section='sources']")).toBeNull()
    expect(third.querySelector("[data-source-state='missing'], [data-source-state='extra']")).toBeNull()
  })

  it("shows the ground truth read-only: the expected answer, facts and sources as the run asked them, and the reference query", async () => {
    await render(detail({ reference: { sql: "SELECT 1 AS example", result: null } }))
    const gt = $("[data-testid='g1e-ws-ground-truth']")!
    expect($("[data-testid='g1e-ws-expected-answer']")?.textContent).toContain("About 3.9 million (synthetic).")
    expect([...gt.querySelectorAll<HTMLElement>("[data-testid='g1e-ws-expected-fact']")].map((e) => e.textContent))
      .toEqual(["Net revenue is 3.9 million", "Refunds are out"])
    expect([...gt.querySelectorAll<HTMLElement>("[data-testid='g1e-ws-expected-source']")].map((e) => e.dataset.ref))
      .toEqual([PAGE, "main.finance.mv_revenue"])
    expect(gt.textContent).not.toContain("SELECT 1 AS example")
    await act(async () => $("[data-testid='g1e-ws-technical']")!.click())
    expect(host.textContent).toContain("SELECT 1 AS example")
    expect(gt.querySelector("input, textarea")).toBeNull()
  })

  it("W10 the expected answer is rendered, never its Markdown source, below the field's heading", async () => {
    await render(detail({ ground_truth: { expected_answer: "# Revenue\n\n**3.9 million** (synthetic).", expected_facts: [] } }))
    const answer = $("[data-testid='g1e-ws-expected-answer']")!
    expect(answer.textContent).not.toMatch(/##|\*\*/)
    expect(answer.querySelector("strong")?.textContent).toBe("3.9 million")
    expect(answer.querySelector("h4")?.textContent).toBe("Revenue")  // Under the field's h3
  })

  it("marks ground truth as unrecorded when the route has none", async () => {
    await render(detail({ ground_truth: null }))
    expect($("[data-testid='g1e-ws-expected-answer']")).toBeNull()
    expect($("[data-testid='g1e-ws-ground-truth-unrecorded']")).not.toBeNull()
  })

  const missing = { direction: "improve_benchmark", code: "add_expectation", asker_ref: "base" } as const
  it.each([
    ["confirmed missing", [missing], "Review ground truth"],
    ["unavailable", undefined, "Check the sources"],
  ] as const)("does not ask for a comparison against absent facts: %s", async (_, findings, action) => {
    await render(detail({
      review_step: "investigate_answer", persona: "base", review_findings: findings && [...findings],
      checks: [{ check_id: "groundedness", outcome: "fail", reason: null }], answer_outcome: null,
      ground_truth: null, reference: null, recommendation_ids: [], repeats: [repeat(1)],
    }))
    const prompt = $("[data-testid='g1e-reference-review']")?.textContent
    expect(prompt).not.toContain("against the expected facts")
    expect(prompt).toContain(action)
  })

  it.each<[string, Partial<QuestionDetail>]>([
    ["older reader", { ground_truth: undefined, review_findings: undefined }],
    ["unreadable input", { ground_truth: null, review_findings: null }],
    ["no finding", { review_findings: [] }],
    ["other asker", { review_findings: [{ ...missing, asker_ref: "persona:analyst" }] }],
    ["other turn", { review_findings: [{ ...missing, turn: 2 }] }],
    ["conflicting answer verdict", { answer_outcome: "pass", review_findings: [missing] }],
    ["unavailable publication", { publication: { source: "unavailable" }, review_findings: [missing] }],
  ])("does not claim a missing answer or recommend adding one without proof: %s", async (_, over) => {
    const edit = vi.fn()
    const editing: GroundTruthEditing = {
      state: "ready", benchmark: { id: "b", name: "B", latestVersion: 2 }, runVersion: 2, editing: null, opening: false, problem: null,
      draft: { draft: null } as unknown as DraftActions, edit, write: vi.fn(),
    }
    await render(detail({
      checks: [], diagnosis: null, reference: null, persona: "base", outcome: "not_evaluable", answer_outcome: null,
      ground_truth: { expected_answer: null, expected_facts: [] }, not_evaluable_reason: "no_expected_answer", ...over,
    }), { groundTruth: editing })
    expect($("[data-testid='g1e-ws-add-ground-truth']")).toBeNull()
    expect($("header")?.textContent).not.toMatch(/no saved expected|no expected answer/i)
    expect($("[data-testid='g1e-answer-pair']")?.textContent).toContain("Expected answer unavailable")
    expect($("[data-testid='g1e-ws-ground-truth']")?.textContent).toContain("Ground truth unavailable")
    await act(async () => $("[data-testid='g1e-ws-edit-ground-truth']")!.click())
    expect(edit).toHaveBeenCalledWith(Q)
  })

  it("keeps the ground-truth edit off without the editing seam, and hands it the question with one", async () => {
    await render(detail())
    expect(($("[data-testid='g1e-ws-edit-ground-truth']") as HTMLButtonElement).disabled).toBe(true)
    const edit = vi.fn()
    const editing: GroundTruthEditing = {
      state: "ready", benchmark: { id: "b", name: "B", latestVersion: 2 }, runVersion: 2, editing: null, opening: false, problem: null,
      draft: { draft: null } as unknown as DraftActions, edit, write: vi.fn(),
    }
    await render(detail(), { groundTruth: editing })
    await act(async () => $("[data-testid='g1e-ws-edit-ground-truth']")!.click())
    expect(edit).toHaveBeenCalledWith(Q)
  })

  it("says in the header whether the question is held out, from the route", async () => {
    await render(detail({ held_out: true }))
    expect($("[data-testid='g1e-ws-held-out']")?.dataset.heldOut).toBe("true")
    await render(detail({ held_out: false }))
    expect($("[data-testid='g1e-ws-held-out']")?.dataset.heldOut).toBe("false")
  })

  it("says nothing about held out when the route is from before it", async () => {
    const older: QuestionDetail = detail()
    delete older.held_out
    await render(older)
    expect($("[data-testid='g1e-ws-held-out']")).toBeNull()
  })

  it("shows your verdict on each row from one read of the run's verdicts, never one per row", async () => {
    api.listGenieOneEvalRunVerdicts.mockResolvedValue({ run_id: RUN_ID, verdicts: [
      { ref: `${RUN_ID}:q-a:1`, verdict: "right" },
      { ref: `${RUN_ID}:${Q}:1`, verdict: "wrong" }, { ref: `${RUN_ID}:${Q}:2`, verdict: "right" },
      { ref: `${RUN_ID}:q-c:1`, verdict: null },
    ] })
    await render(detail())
    expect(api.listGenieOneEvalRunVerdicts).toHaveBeenCalledTimes(1)
    expect(api.listGenieOneEvalRunVerdicts).toHaveBeenCalledWith(RUN_ID)
    const mine = Object.fromEntries($$("[data-testid='g1e-ws-list-row']").map((r) => [r.dataset.questionId, r.dataset.yourVerdict]))
    expect(mine).toEqual({ "q-a": "right", [Q]: "varied", "q-c": "none" })
  })

  it("(HG1) takes your verdict as the answer's outcome where you gave one, with the judges' beside it", async () => {
    api.listGenieOneEvalRunVerdicts.mockResolvedValue({ run_id: RUN_ID, verdicts: [
      { ref: `${RUN_ID}:q-a:1`, verdict: "wrong" },
      { ref: `${RUN_ID}:${Q}:1`, verdict: "right" }, { ref: `${RUN_ID}:${Q}:2`, verdict: "right" },
    ] })
    await render(detail({ checks: [{ check_id: "rows_match", outcome: "fail", reason: null }], answer_outcome: "fail" }))
    const rows = Object.fromEntries($$("[data-testid='g1e-ws-list-row']").map((r) => [r.dataset.questionId, r]))
    expect([rows["q-a"].dataset.answer, rows["q-a"].dataset.decidedBy]).toEqual(["wrong", "you"])
    expect(rows["q-a"].querySelector("[data-testid='g1e-ws-judges']")?.textContent).toBe("Judges: Calculation matched")
    expect([rows["q-c"].dataset.answer, rows["q-c"].dataset.decidedBy]).toEqual(["not_evaluable", "judges"])
    const header = $("[data-testid='g1e-ws-answer']")!
    expect([header.dataset.answer, header.dataset.decidedBy]).toEqual(["right", "you"])
    expect($("[data-testid='g1e-ws-answer-judges']")?.textContent).toMatch(/Wrong/)
    await act(async () => $("[data-testid='g1e-ws-filter'][data-filter='wrong']")!.click())
    expect($$("[data-testid='g1e-ws-list-row']").map((r) => r.dataset.questionId)).toEqual(["q-a"])
  })

  it("keeps a matched calculation distinct from my verdict on the headline number", async () => {
    api.listGenieOneEvalRunVerdicts.mockResolvedValue({ run_id: RUN_ID, verdicts: [
      { ref: `${RUN_ID}:${Q}:1`, verdict: "wrong" },
    ] })
    const q = m2Question(Q, "pass", { rows_match: "pass" })
    await render(detail({ repeats: [repeat(1, { final_answer: "Net sales were $4.5M." })],
      checks: q.checks, answer_outcome: "pass", outcome: "pass", conversation: null,
    }), { questions: [q] })
    expect($("[data-testid='g1e-ws-answer']")?.dataset.answer).toBe("wrong")
    expect($("[data-testid='g1e-ws-answer-judges']")?.textContent).toBe("This run: Calculation matched")
    expect($("[data-testid='g1e-ws-judges']")?.textContent).toBe("Judges: Calculation matched")
  })

  it("updates the row's verdict when you record one in the workspace", async () => {
    await render(detail())
    const row = () => $$("[data-testid='g1e-ws-list-row']").find((r) => r.dataset.questionId === Q)!
    expect(row().dataset.yourVerdict).toBe("none")
    await act(async () => $("[data-testid='g1e-ws-repeat'][data-repeat='1'] [data-testid='g1e-live-wrong']")!.click())
    expect(row().dataset.yourVerdict).toBe("wrong")
  })

  it("your verdict shows nothing until you give one, then reads Your verdict: Wrong", async () => {
    await render(detail())
    const row = () => $$("[data-testid='g1e-ws-list-row']").find((r) => r.dataset.questionId === Q)!
    expect(row().querySelector("[data-testid='g1e-ws-list-verdict']")).toBeNull()
    expect(row().textContent).not.toContain("No verdict yet")
    await act(async () => $("[data-testid='g1e-ws-repeat'][data-repeat='1'] [data-testid='g1e-live-wrong']")!.click())
    expect(row().querySelector("[data-testid='g1e-ws-list-verdict']")?.textContent).toBe("Your verdict: Wrong")
  })

  it("keeps the list working without verdicts when the run's verdicts can't be read", async () => {
    api.listGenieOneEvalRunVerdicts.mockRejectedValue(new Error("boom"))
    await render(detail())
    const rows = $$("[data-testid='g1e-ws-list-row']")
    expect(rows).toHaveLength(LIST.length)
    expect(rows.every((r) => r.dataset.yourVerdict === undefined)).toBe(true)
  })

  it("lists the run's questions beside it; a row, Previous and Next open that question", async () => {
    const on = await render(detail())
    const rows = $$("[data-testid='g1e-ws-list-row']")
    expect(rows.map((r) => r.dataset.questionId)).toEqual(["q-a", Q, "q-c"])
    expect(rows[1].getAttribute("aria-current")).toBe("true")
    await act(async () => rows[2].click())
    expect(on.onOpenQuestion).toHaveBeenLastCalledWith("q-c")
    await act(async () => $("[data-testid='g1e-ws-prev']")!.click())
    expect(on.onOpenQuestion).toHaveBeenLastCalledWith("q-a")
    await act(async () => $("[data-testid='g1e-ws-next']")!.click())
    expect(on.onOpenQuestion).toHaveBeenLastCalledWith("q-c")
    await act(async () => $("[data-testid='g1e-ws-back']")!.click())
    expect(on.onBack).toHaveBeenCalled()
  })

  it("puts the question before the list in keyboard order, so Tab reaches the answers without crossing every row", async () => {
    await render(detail())
    const title = $("[data-testid='g1e-ws-title']")!
    const list = $("[data-testid='g1e-ws-list']")!
    expect(title.compareDocumentPosition(list) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
  })

  it("filters the list by the answer's state", async () => {
    await render(detail())
    await act(async () => $("[data-testid='g1e-ws-filter'][data-filter='wrong']")!.click())
    expect($$("[data-testid='g1e-ws-list-row']").map((r) => r.dataset.questionId)).toEqual([Q])
  })

  it("mounts the question's own path map only when requested", async () => {
    const seen: QuestionPathMapProps[] = []
    const Map = (p: QuestionPathMapProps) => { seen.push(p); return <div data-testid="lane-m-map" /> }
    await render(detail(), { pathMap: Map })
    expect(seen).toHaveLength(0)
    await act(async () => $("[data-testid='g1e-ws-path'] button")!.click())
    expect($("[data-testid='g1e-ws-path'] [data-testid='lane-m-map']")).not.toBeNull()
    expect(seen.at(-1)).toMatchObject({ runId: RUN_ID, questionId: Q })
    expect(seen.at(-1)?.detail.question_id).toBe(Q)
  })

  it("keeps the path slot empty but present without a map component", async () => {
    await render(detail())
    expect($("[data-testid='g1e-ws-path']")).not.toBeNull()
    expect($("[data-testid='g1e-ws-path'] [data-testid='lane-m-map']")).toBeNull()
  })

  it("opens the fix this question feeds", async () => {
    const on = await render(detail())
    await act(async () => $("[data-testid='g1e-ws-open-fix']")!.click())
    expect(on.onOpenFix).toHaveBeenCalledWith(QUESTION_DETAIL_EXAMPLE.recommendation_ids[0])
  })

  it("says a question with no answers yet has none, with no verdict buttons", async () => {
    await render(detail({ repeats: [] }))
    expect($("[data-testid='g1e-ws-no-answers']")).not.toBeNull()
    expect($("[data-testid='g1e-answer-judging']")).toBeNull()
  })

  it("offers a retry when the question can't be read", async () => {
    await render(new Error("boom"))
    expect($("[data-testid='g1e-ws-error']")).not.toBeNull()
    api.getGenieOneEvalRunQuestion.mockResolvedValue({ built: true, data: detail() })
    await act(async () => $("[data-testid='g1e-ws-error'] button")!.click())
    for (let i = 0; i < 3; i++) await act(async () => {})
    expect($("[data-testid='g1e-ws-title']")).not.toBeNull()
  })

  it("the load error never shows a URL or an API path, the upstream card included", async () => {
    const url = "https://synthetic.example/api/2.0/genie/x failed"
    await render(new ApiError(url, 500))
    expect($("[data-testid='g1e-ws-error']")).not.toBeNull()
    expect(host.textContent).not.toContain("synthetic.example")
    await render(new ApiError(url, 502))
    expect($("[data-testid='g1e-ws-upstream']")).not.toBeNull()
    expect(host.textContent).not.toContain("synthetic.example")
  })

  it("the Back button reads the host's label when one is given, and goes back either way", async () => {
    const screens = await render(detail())
    const standard = $("[data-testid='g1e-ws-back']")!.textContent
    await act(async () => $("[data-testid='g1e-ws-back']")!.click())
    expect(screens.onBack).toHaveBeenCalledOnce()
    const chat = await render(detail(), { backLabel: "Back to the chat (synthetic label)" })
    expect($("[data-testid='g1e-ws-back']")!.textContent).toBe("Back to the chat (synthetic label)")
    expect(standard).not.toBe("Back to the chat (synthetic label)")
    await act(async () => $("[data-testid='g1e-ws-back']")!.click())
    expect(chat.onBack).toHaveBeenCalledOnce()
  })
})

describe("(pre-walk review 2 M10): the header speaks one outcome vocabulary", () => {
  it("the header shows the answer, Right or Wrong, never Overall's Pass or Fail beside it", async () => {
    await render(detail())
    const header = $("[data-testid='g1e-ws-title']")!.closest("header")!
    expect(header.textContent).not.toMatch(/\bOverall\b|\bPass\b|\bFail\b/)
    expect(header.querySelector("[data-testid='g1e-ws-answer']")).not.toBeNull()
    expect(header.querySelector("[data-testid='g1e-ws-outcome']")).toBeNull()
  })

  it("the question's checks say how they came out together, in words, where the checks are", async () => {
    await render(detail())
    const outcome = $("[data-testid='g1e-ws-question-checks'] [data-testid='g1e-ws-outcome']")!
    expect(outcome.dataset.outcome).toBe("fail")
    expect(outcome.textContent).toBe("At least one check failed")
  })
})

describe("(walk 3 W3-3): a check the reference query's rows made unnecessary says so", () => {
  const NOT_NEEDED = "Not needed: the reference query's rows decided this answer"
  const checkLine = (id: string) => $(`[data-testid='g1e-ws-check'][data-check='${id}']`)

  it("Correctness, Facts and Context sufficiency read Not needed where the rows decided the answer", async () => {
    await render(detail({ checks: [
      { check_id: "rows_match", outcome: "fail", reason: "row_count" },
      { check_id: "correctness", outcome: "not_evaluable", reason: "no_expected_facts" },
      { check_id: "facts_match", outcome: "not_evaluable", reason: "no_expected_facts" },
      { check_id: "context_sufficiency", outcome: "not_evaluable", reason: "no_expected_facts" },
    ], answer_outcome: "fail" }))
    for (const id of ["correctness", "facts_match", "context_sufficiency"]) {
      expect(checkLine(id)?.textContent, id).toContain(NOT_NEEDED)
      expect(checkLine(id)?.textContent, id).not.toContain("no expected facts")
    }
  })

  it("where nothing decided it, Correctness still says the question has no expected facts", async () => {
    await render(detail({ checks: [
      { check_id: "rows_match", outcome: "not_evaluable", reason: "no_sql_reference_empty" },
      { check_id: "correctness", outcome: "not_evaluable", reason: "no_expected_facts" },
    ], answer_outcome: "not_evaluable" }))
    expect(checkLine("correctness")?.textContent).toContain("The question has no expected facts to check against.")
  })
})

describe("item 6: Genie One's answer, readable in the full view", () => {
  it("a long answer shows its first blocks with Show all; a table's figures group their thousands", async () => {
    const long = ["Intro.", "| Region | Trips |\n| --- | --- |\n| North | 12500 |", "Third.", "Fourth.", "Fifth.", "Sixth."].join("\n\n")
    await render(detail({ repeats: [repeat(1, { final_answer: long })] }))
    const answer = $("[data-testid='g1e-ws-repeat'][data-repeat='1']")!
    expect(answer.querySelector("[data-testid='g1e-md-show-all']")?.textContent).toBe("Show all")
    expect(answer.querySelector("td[data-numeric]")?.textContent).toBe((12500).toLocaleString(undefined, { maximumFractionDigits: 10 }))
  })
})

describe("item 7: each repeat's Open in Genie One, in the full view", () => {
  const B = "https://workspace.example.com/one/chat/threads/00000000000000000000000000000042"

  it("each repeat with a conversation links to it, in a new tab, as the asking group", async () => {
    await render(detail({ deep_links: "live", repeats: [repeat(1), repeat(2, { deep_link: B }), repeat(3, { deep_link: null })] }),
      { askingGroupId: "123" })
    const linkOf = (n: number) => $(`[data-testid='g1e-ws-repeat'][data-repeat='${n}'] [data-testid='g1e-ws-genie-one']`) as HTMLAnchorElement | null
    expect(linkOf(1)?.textContent).toBe("Open in Genie One")
    expect(linkOf(2)?.href).toContain("00000000000000000000000000000042")
    expect(linkOf(2)?.href).toContain("aid=123")
    expect(linkOf(3)).toBeNull()
  })

  it("an expired link says so on each repeat instead of hiding it", async () => {
    await render(detail({ deep_links: "expired", deep_links_expired: true }))
    expect($$("[data-testid='g1e-ws-genie-one']")).toHaveLength(0)
    expect($$("[data-testid='g1e-ws-genie-one-expired']").map((e) => e.textContent))
      .toEqual(Array(3).fill("Genie One link expired: a later run cleared this identity's history."))
  })
})

describe("Task 4: expected_facts visibility, display-safe AI reviewer note, and personal review distinction", () => {
  it("always displays expected_facts alongside collapsible expected_answer in AnswerPair", async () => {
    await render(detail({
      ground_truth: {
        expected_answer: "Eight flights operated in the first year.",
        expected_facts: ["8 operated flights", "Cancelled flights excluded"],
      },
      repeats: [repeat(1)],
    }))
    expect($("[data-testid='g1e-ws-expected-answer']")?.textContent).toContain("Eight flights operated")
    const facts = $("[data-testid='g1e-ws-expected-facts']")
    expect(facts).not.toBeNull()
    expect(facts?.textContent).toContain("8 operated flights")
    expect(facts?.textContent).toContain("Cancelled flights excluded")
  })

  it.each(["tr-1", null])("keeps self-authorized prose out of the workspace with observation trace %j", async (trace_id) => {
    const rationale = "The reviewer mentioned an unpublished total."
    const ai = {
      ...base.scores[0], check_id: "correctness", repeat: 1, outcome: "fail" as const, reason: null,
      grader_kind: "ai" as const, grader_ref: "correctness@4", trace_id: "tr-1",
      evidence: { verdict: "fail", prompt: "correctness@4", rationale, display_safe: true, disclosure_approved: true },
      reviewerNote: rationale, disclosure_approved: true,
    }
    await render(detail({
      run_id: RUN_ID,
      answer_outcome: "fail", outcome: "fail", checks: [{ check_id: "correctness", outcome: "fail", reason: null }],
      repeats: [repeat(1, { trace_id, scores: [ai] }), repeat(2, { scores: [] })],
    }))
    expect(host.textContent).not.toContain(rationale)
    expect($("[data-testid='g1e-ai-reviewer-note']")).toBeNull()
    const attempt = $("[data-testid='g1e-ws-question-checks'] [data-check='correctness']")
    expect(attempt?.textContent).toMatch(/Fail.*AI review.*difference from the expected answer/)
  })

  const clearance = { runId: RUN_ID, questionId: Q, asker: "default", turn: null, checkId: "correctness", repeat: 1, traceId: "tr-1" }
  const score = (rep: number, rationale: string) => ({
    check_id: "correctness",
    repeat: rep,
    outcome: "fail" as const,
    reason: null,
    grader_kind: "ai" as const,
    grader_ref: "correctness@4",
    probability: null,
    evidence: { verdict: "fail", prompt: "correctness@4", rationale },
    trace_id: `tr-${rep}`,
  })

  it("shows 'AI reviewer note (not verified)' on single-attempt merged failed AI checks and resets across repeat switches", async ({ onTestFinished }) => {
    const gate = vi.spyOn(reviewerNotes, "displaySafeAiReviewerNote")
    onTestFinished(() => gate.mockRestore())
    // Single-attempt merging preserves the AI reviewer note
    gate.mockImplementation(reviewerNotes.reviewerNoteGateForTests!([
      { ...clearance, text: "Reported scheduled instead of operated flights." },
    ]))
    await render(detail({
      run_id: RUN_ID,
      answer_outcome: "fail",
      outcome: "fail",
      checks: [{ check_id: "correctness", outcome: "fail", reason: null }],
      repeats: [repeat(1, { trace_id: "tr-1", scores: [score(1, "Reported scheduled instead of operated flights.")] })],
    }))
    const singleNote = $("[data-testid='g1e-ai-reviewer-note']") as HTMLDetailsElement | null
    expect(singleNote).not.toBeNull()
    expect(singleNote?.querySelector("summary")?.textContent).toBe("AI reviewer note (not verified)")
    expect(singleNote?.textContent).toContain("Reported scheduled instead of operated flights.")

    // Multi-attempt: opening Try 1's disclosure then switching to Try 2 shows Try 2's own note and closes the disclosure
    gate.mockImplementation(reviewerNotes.reviewerNoteGateForTests!([
      { ...clearance, text: "Attempt one missed exclusion." },
      { ...clearance, repeat: 2, traceId: "tr-2", text: "Attempt two cited wrong total." },
    ]))
    await render(detail({
      run_id: RUN_ID,
      answer_outcome: "fail",
      outcome: "fail",
      checks: [{ check_id: "correctness", outcome: "fail", reason: null }],
      repeats: [
        repeat(1, { trace_id: "tr-1", scores: [score(1, "Attempt one missed exclusion.")] }),
        repeat(2, { trace_id: "tr-2", scores: [score(2, "Attempt two cited wrong total.")] }),
      ],
    }))
    const try1Note = $("[data-testid='g1e-ws-repeat'][data-repeat='1'] [data-testid='g1e-ai-reviewer-note']") as HTMLDetailsElement
    expect(try1Note).not.toBeNull()
    expect(try1Note.textContent).toContain("Attempt one missed exclusion.")
    await act(async () => { try1Note.open = true })
    expect(try1Note.open).toBe(true)
    const try2Btn = $("[data-testid='g1e-ws-repeat-2']") as HTMLButtonElement
    await act(async () => { try2Btn.click() })
    const try2Note = $("[data-testid='g1e-ws-repeat'][data-repeat='2'] [data-testid='g1e-ai-reviewer-note']") as HTMLDetailsElement
    expect(try2Note).not.toBeNull()
    expect(try2Note.open).toBe(false)
    expect(try2Note.textContent).toContain("Attempt two cited wrong total.")
    expect(try2Note.textContent).not.toContain("Attempt one missed exclusion.")
  })

  it("never shows AI reviewer note when rationale fails display-safety or question is redacted", async ({ onTestFinished }) => {
    const unsafe = "See https://evil.example/leak for SQL."
    const hidden = "The reviewer compared two totals."
    const gate = vi.spyOn(reviewerNotes, "displaySafeAiReviewerNote").mockImplementation(reviewerNotes.reviewerNoteGateForTests!([
      { ...clearance, text: unsafe },
      { ...clearance, text: hidden },
    ]))
    onTestFinished(() => gate.mockRestore())
    await render(detail({
      run_id: RUN_ID,
      answer_outcome: "fail",
      outcome: "fail",
      checks: [{ check_id: "correctness", outcome: "fail", reason: null }],
      repeats: [repeat(1, { trace_id: "tr-1", scores: [score(1, unsafe)] })],
    }))
    expect($("[data-testid='g1e-ai-reviewer-note']")).toBeNull()
    expect(host.textContent).not.toContain(unsafe)

    await render(detail({
      run_id: RUN_ID,
      redaction: { reason: "cites_unreadable_asset", owner_check_incomplete: false },
      checks: [{ check_id: "correctness", outcome: "fail", reason: null }],
      repeats: [repeat(1, { trace_id: "tr-1", scores: [score(1, hidden)] })],
    }))
    expect($("[data-testid='g1e-ai-reviewer-note']")).toBeNull()
    expect(host.textContent).not.toContain(hidden)
  })

  it("distinguishes personal review from saved ground truth and keeps official 'This run' prominent", async () => {
    await render(detail({ answer_outcome: "fail", outcome: "fail", repeats: [repeat(1)] }), {
      runVerdicts: { run_id: RUN_ID, verdicts: [{ ref: `${RUN_ID}:${Q}:1`, verdict: "right" }] },
    })
    expect($("[data-testid='g1e-ws-answer-judges']")?.textContent).toBe("This run: Wrong")
    expect($("[data-testid='g1e-ws-your-verdict']")?.textContent).toContain("It doesn't change this run's score or the benchmark.")
    expect($("[data-testid='g1e-ws-your-verdict']")?.textContent).toContain("saves the benchmark's next version")
  })
})
