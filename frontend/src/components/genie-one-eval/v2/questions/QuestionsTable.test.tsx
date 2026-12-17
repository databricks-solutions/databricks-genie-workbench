// @vitest-environment jsdom
import { act, useState } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest"
import type { EvalQuestionsRoute, EvalTab } from "@/lib/navigation"
import type { ChangeSummary, Citation, QuestionResult, RunChanges, RunDetail, RunHeadline } from "@/types"
import { AI_GATEWAY_GRANT, AI_GATEWAY_REASON, QUESTION_DETAIL_EXAMPLE, RUN_ID, m2Question, recommendation, runDetail, settleLazyTabs } from "../../fixtures"

const api = vi.hoisted(() => ({
  getGenieOneEvalRun: vi.fn(),
  getGenieOneEvalRunProgress: vi.fn(),
  getGenieOneEvalRunScorecard: vi.fn(),
  getGenieOneEvalRunChanges: vi.fn(),
  getGenieOneEvalRunQuestion: vi.fn(),
  listGenieOneEvalRunRecommendations: vi.fn(),
  listGenieOneEvalRunVerdicts: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { RunScreen } from "../run/RunScreen"
import { NOT_COMPARED_FILTER_TEXT, NO_MATCHES_TEXT, QuestionsTable, ROW_PX, UNREADABLE_FILTER_TEXT, WINDOW_AFTER } from "./QuestionsTable"
import { conversationRowText } from "@/lib/genie-one-eval-conversation"
import * as questionRules from "@/lib/genie-one-eval-questions"

const BASE_ID = "r-base"
const VS: ChangeSummary = {
  with_run_id: BASE_ID, comparable: true, reason: null, versions_differ: false, shared_questions: 5,
  evaluable_in_both: 4, improved: 1, regressed: 1, unchanged: 2, delta_pts: 0,
}
// Two wrong, two right, one not evaluable: the headline's 2 of 4.
const QUESTIONS: QuestionResult[] = [
  m2Question("q-07", "fail", { rows_match: "fail", citation_match: "pass" }, "What was net revenue in Q3?"),
  m2Question("q-19", "fail", { rows_match: "fail", citation_match: "pass" }, "Top 5 regions by bookings?"),
  m2Question("q-net", "pass", { rows_match: "pass", citation_match: "fail" }, "Net revenue last quarter?"),
  m2Question("q-23", "not_evaluable", { rows_match: "not_evaluable" }, "Churn rate by segment?"),
  m2Question("q-churn", "pass", { rows_match: "pass" }, "Churn rate last month?"),
]
const HEADLINE: RunHeadline = {
  right: 2, evaluable: 4, total: 5, value: 0.5, reason: null, not_evaluable: 1,
  not_evaluable_by_reason: { not_graded: 1 }, partial: false, consistent: null, consistency_evaluable: 0,
}
const CHANGES: RunChanges = {
  run_id: RUN_ID, baseline: null, summary: VS,
  regressed_ids: ["q-19"], improved_ids: ["q-churn"], unchanged_ids: ["q-07", "q-net"], new_ids: [], retired_ids: [],
}
const CAUSE = recommendation({
  run_id: RUN_ID, category: "conflicting_definitions", owner_role: "curator",
  evidence: { schema_version: 1, question_ids: ["q-07", "q-net"] },
  expected_effect: { schema_version: 1, question_ids: ["q-07", "q-net"] },
})

function detailOf(questions = QUESTIONS, run: Partial<RunDetail["run"]> = {}): RunDetail {
  return runDetail({ questions, asks_failed: 0 }, { status: "succeeded", headline: HEADLINE, vs_baseline: VS, baseline: null, ...run })
}

// The run screen's tab bodies are React.lazy: their first import transforms and loads the chunk graph, several seconds on
// a loaded machine. That one-time load runs here, in the hook, so the first test's 5 s budget measures the test itself.
beforeAll(async () => {
  await settleLazyTabs()
})

let host: HTMLDivElement
let root: Root
let routes: EvalQuestionsRoute[]
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  vi.stubGlobal("localStorage", { getItem: () => null, setItem: () => {}, removeItem: () => {} })
  vi.stubGlobal("matchMedia", () => ({ matches: false, addEventListener: () => {}, removeEventListener: () => {} }))
  api.getGenieOneEvalRun.mockResolvedValue(detailOf())
  api.getGenieOneEvalRunChanges.mockResolvedValue(CHANGES)
  api.getGenieOneEvalRunScorecard.mockResolvedValue({ built: false, detail: "Not built yet" })
  api.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: true, data: { run_id: RUN_ID, status: "succeeded", ready: true, groups: [{ owner_role: "curator", owner_ref: "x", levers: [{ lever: "page", recommendations: [CAUSE] }] }] } })
  api.getGenieOneEvalRunQuestion.mockResolvedValue({ built: true, data: QUESTION_DETAIL_EXAMPLE })
  api.listGenieOneEvalRunVerdicts.mockResolvedValue({ run_id: RUN_ID, verdicts: [] })
  routes = []
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
  vi.unstubAllGlobals()
})

/** App.tsx's part: the Questions route lives in the URL, here in state, and every change is recorded. */
function Routed({ initial, tab = "questions" }: { initial: EvalQuestionsRoute; tab?: EvalTab }) {
  const [route, setRoute] = useState(initial)
  const [shown, setShown] = useState<EvalTab>(tab)
  return (
    <RunScreen runId={RUN_ID} tab={shown} onTabChange={setShown} onBack={() => {}} onForbidden={() => {}}
      questionsRoute={route} onQuestionsRouteChange={(next) => { routes.push(next); setRoute(next) }} />
  )
}
async function render(initial: EvalQuestionsRoute = {}, tab?: EvalTab) {
  await act(async () => root.render(<Routed initial={initial} tab={tab} />))
  await settleLazyTabs()
}
const q = (testId: string) => host.querySelector(`[data-testid="${testId}"]`)
const qa = (testId: string) => [...host.querySelectorAll(`[data-testid="${testId}"]`)]
const rowIds = () => qa("g1e-q-row").map((r) => r.getAttribute("data-question-id"))
const count = (chip: string) => q(`g1e-q-chip-${chip}-count`)?.textContent
async function click(el: Element | null) {
  await act(async () => (el as HTMLElement).click())
  await settleLazyTabs()
}
async function choose(testId: string, value: string) {
  const select = q(testId) as HTMLSelectElement
  await act(async () => { select.dispatchEvent(new MouseEvent("mousedown", { bubbles: true })) })
  await settleLazyTabs()
  await act(async () => {
    select.value = value
    select.dispatchEvent(new Event("change", { bubbles: true }))
  })
  await settleLazyTabs()
}
const nextFrame = () => act(async () => { await new Promise((done) => requestAnimationFrame(() => done(null))) })
async function press(k: string) {
  await act(async () => { window.dispatchEvent(new KeyboardEvent("keydown", { key: k, bubbles: true })) })
  await settleLazyTabs()
}

describe("R2 review queue", () => {
  const props = {
    detail: detailOf(QUESTIONS, { vs_baseline: null }), sort: "id" as const, tokens: [], active: true, openId: null,
    onOpen: vi.fn(), onOpenFixes: vi.fn(), onRouteChange: vi.fn(), onClearIdsFilter: vi.fn(), onForbidden: vi.fn(),
  }

  it("labels a row match by what passed without changing the cohort or a personal Right", async () => {
    await act(async () => root.render(<QuestionsTable {...props} />))
    const label = (id: string) => host.querySelector(`[data-question-id="${id}"] [data-testid="g1e-q-outcome"]`)?.textContent
    expect(label("q-churn")).toContain("Calculation matched")
    expect(label("q-net")).toContain("Right by calculation")
    expect(count("wrong")).toBe("2")
    await act(async () => root.render(<QuestionsTable {...props} yours={new Map([["q-churn", "right"]])} />))
    expect(label("q-churn")).toContain("Right")
    expect(api.getGenieOneEvalRunQuestion).not.toHaveBeenCalled()
  })

  it("keeps a published cohort through a scoped search reset and labels personal outcomes", async () => {
    const yours = new Map([["q-07", "right"], ["q-net", "wrong"]] as const)
    const filter = { label: "Wrong in this run", questionIds: ["q-07", "q-19"] }
    await act(async () => root.render(<QuestionsTable {...props} idsFilter={filter} yours={yours} />))
    expect(rowIds()).toEqual(["q-07", "q-19"])
    expect(q("g1e-q-why")?.textContent).toBe("You marked Right · This run: Wrong")
    expect(q("g1e-q-chip-wrong")?.textContent).toContain("Wrong after your review")
    expect(count("wrong")).toBe("1")
    const search = q("g1e-q-search")!
    await act(async () => {
      Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!.call(search, "Q3")
      search.dispatchEvent(new Event("input", { bubbles: true }))
    })
    expect(rowIds()).toEqual(["q-07"])
    expect(q("g1e-q-shown")?.textContent).toBe("1 of 2 shown")
    await click(q("g1e-q-clear"))
    expect(rowIds()).toEqual(["q-07", "q-19"])
    expect(props.onClearIdsFilter).not.toHaveBeenCalled()
    expect(api.getGenieOneEvalRunQuestion).not.toHaveBeenCalled()
  })

  it("keeps the active review order and returns to a remaining row after a grade removes the opener", async () => {
    const list = { ...props, tokens: ["is:wrong"] }
    const yours = new Map([["q-07", "right"]] as const)
    await act(async () => root.render(<QuestionsTable {...list} />))
    await click(q("g1e-q-open"))
    expect(props.onOpen).toHaveBeenCalledWith("q-07", expect.any(HTMLElement), ["q-07", "q-19"])
    await act(async () => root.render(<QuestionsTable {...list} active={false} openId="q-07" yours={yours} />))
    await act(async () => root.render(<QuestionsTable {...list} yours={yours} />))
    await nextFrame()
    expect(rowIds()).toEqual(["q-19"])
    expect(document.activeElement).toBe(q("g1e-q-open"))
    expect(q("g1e-q-moved")?.textContent).toContain("no longer matches")
  })

  it("targets the selected fix by its own run and effect, never by position or a cause alone", async () => {
    const recommendations = [
      { ...CAUSE, recommendation_id: "other-run", run_id: "other" },
      { ...CAUSE, recommendation_id: "other-effect", expected_effect: { question_ids: ["q-net"] } }, CAUSE,
    ]
    api.listGenieOneEvalRunRecommendations.mockResolvedValueOnce({
      built: true, data: { run_id: RUN_ID, ready: true, groups: [{ levers: [{ recommendations }] }] },
    })
    await act(async () => root.render(<QuestionsTable {...props} />))
    await click(q("g1e-q-select"))
    await click(q("g1e-q-bulk-fix"))
    expect(qa("g1e-q-bulk-fix-row")).toHaveLength(1)
    await click(q("g1e-q-bulk-fix-row")!.querySelector("button"))
    expect(props.onOpenFixes).toHaveBeenCalledWith([CAUSE.recommendation_id])
    expect(props.onOpen).not.toHaveBeenCalled()
  })

  it("keeps a pending recommendation read distinct from a known empty selection", async () => {
    api.listGenieOneEvalRunRecommendations.mockResolvedValueOnce({
      built: true, data: { run_id: RUN_ID, ready: false, groups: [] },
    })
    await act(async () => root.render(<QuestionsTable {...props} />))
    await click(q("g1e-q-select"))
    await click(q("g1e-q-bulk-fix"))
    expect(q("g1e-q-bulk-fixes")?.textContent).toContain("not ready")
    expect(q("g1e-q-bulk-fixes")?.textContent).not.toContain("No related fixes")
  })

  it("leaves typing, dialogs and text selection alone", async () => {
    await act(async () => root.render(<QuestionsTable {...props} />))
    const editor = document.createElement("div")
    editor.setAttribute("contenteditable", "true")
    host.appendChild(editor)
    await act(async () => {
      editor.dispatchEvent(new KeyboardEvent("keydown", { key: "j", bubbles: true }))
      window.dispatchEvent(new KeyboardEvent("keydown", { key: "j", isComposing: true }))
      editor.setAttribute("role", "dialog")
      editor.removeAttribute("contenteditable")
      editor.dispatchEvent(new KeyboardEvent("keydown", { key: "j", bubbles: true }))
    })
    expect(host.querySelector("[data-cursor]")).toBeNull()
    const button = q("g1e-q-open")!
    document.getSelection()!.selectAllChildren(button)
    await act(async () => { button.dispatchEvent(new MouseEvent("click", { bubbles: true, detail: 1 })) })
    document.getSelection()!.removeAllRanges()
    expect(props.onOpen).not.toHaveBeenCalled()
  })
})

describe("adr113_screen a run's conversation is one row with its verdict (ADR-113 increment 4)", () => {
  const conversation = (over: Partial<NonNullable<QuestionResult["conversation"]>>, outcome: QuestionResult["outcome"]) => ({
    ...m2Question("c-1", outcome, {}, "Busiest route?"),
    checks: [{ check_id: "conversation", outcome, reason: over.reason ?? null }],
    repeats: [],
    conversation: { turns: 3, outcome, reason: null, wrong_turns: [], ...over },
    // api 1.144: a conversation's answer verdict is its conversation verdict (rules/answer.py)
    answer_outcome: outcome === "pass" || outcome === "fail" ? outcome : null,
  })

  it("adr113_screen a wrong conversation is one row naming the turns that went wrong", async () => {
    const wrong = conversation({ reason: "wrong_turn", wrong_turns: [2, 3] }, "fail")
    api.getGenieOneEvalRun.mockResolvedValue(detailOf([wrong, QUESTIONS[0]]))
    await render()
    expect(rowIds()).toEqual(expect.arrayContaining(["c-1", "q-07"]))
    expect(rowIds().filter((id) => id === "c-1")).toHaveLength(1)
    const row = host.querySelector('[data-testid="g1e-q-row"][data-question-id="c-1"]')!
    expect(row.querySelector('[data-testid="g1e-q-conversation"]')?.textContent).toBe(conversationRowText(wrong.conversation))
    expect(conversationRowText(wrong.conversation)).toMatch(/2/)
    expect(conversationRowText(wrong.conversation)).toMatch(/3/)
  })

  it("adr113_screen a conversation's row reads its verdict as its answer: Wrong, Right, or Not evaluable", async () => {
    const wrong = { ...conversation({ reason: "wrong_turn", wrong_turns: [2] }, "fail"), checks: [] }
    const right = { ...conversation({}, "pass"), question_id: "c-2", checks: [] }
    api.getGenieOneEvalRun.mockResolvedValue(detailOf([wrong, right]))
    await render()
    const state = (id: string) => host.querySelector(`[data-testid="g1e-q-row"][data-question-id="${id}"]`)?.getAttribute("data-state")
    expect([state("c-1"), state("c-2")]).toEqual(["wrong", "right"])
  })

  it("adr113_screen a right conversation and a not evaluable one say so, the latter with its reason", async () => {
    const right = conversation({}, "pass")
    const errored = { ...conversation({ reason: "turn_errored" }, "not_evaluable"), question_id: "c-2" }
    api.getGenieOneEvalRun.mockResolvedValue(detailOf([right, errored]))
    await render()
    const text = (id: string) => host.querySelector(`[data-testid="g1e-q-row"][data-question-id="${id}"] [data-testid="g1e-q-conversation"]`)?.textContent
    expect(text("c-1")).toBe(conversationRowText(right.conversation))
    expect(text("c-2")).toBe(conversationRowText(errored.conversation))
    expect(text("c-2")).not.toBe(conversationRowText({ ...errored.conversation, reason: "no_graded_turn" }))
  })

  it("adr113_screen a single question has no conversation line", async () => {
    await render()
    expect(q("g1e-q-conversation")).toBeNull()
  })
})

describe("wi_ux2_05 chips carry the Run summary's counts (AC-WI-UX2-05.1)", () => {
  it("wi_ux2_05 All, Wrong, Regressed, Improved and Not evaluable count as the summary does", async () => {
    await render({}, "overview")
    expect(q("g1e-causes-wrong")?.textContent).toBe("2 wrong")
    expect(q("g1e-changes-regressed")?.textContent).toBe("✕ 1 regressed")
    expect(q("g1e-changes-improved")?.textContent).toBe("✓ 1 improved")
    await click(q("g1e-detail-tab-questions"))
    expect(count("all")).toBe(String(HEADLINE.total))
    expect(count("wrong")).toBe(String(HEADLINE.evaluable - HEADLINE.right!))
    expect(count("not_evaluable")).toBe(String(HEADLINE.not_evaluable))
    expect(count("regressed")).toBe(String(VS.regressed))
    expect(count("improved")).toBe(String(VS.improved))
    // Nothing went unasked, so that chip doesn't show.
    expect(q("g1e-q-chip-not_asked")).toBeNull()
  })

  it("wi_ux2_05 the summary's regression count opens exactly the published change", async () => {
    await render({}, "overview")
    await click(q("g1e-changes-regressed"))
    expect(rowIds()).toEqual(CHANGES.regressed_ids)
    expect(q("g1e-q")?.textContent).toContain("Regressed")
  })

  it("rejects a conflicting change list before the Summary opens any filter, then retries", async () => {
    api.getGenieOneEvalRunChanges.mockResolvedValueOnce({ ...CHANGES, retired_ids: ["q-19"] })
    await render({}, "overview")
    await click(q("g1e-changes-regressed"))
    expect(q("g1e-changes-error")?.textContent).toContain("can't be compared")
    expect(routes).toEqual([])
    await click(q("g1e-changes-regressed"))
    expect(rowIds()).toEqual(["q-19"])
  })

  it("rejects a changed baseline even when the requested list still matches its count", async () => {
    api.getGenieOneEvalRunChanges.mockResolvedValue({ ...CHANGES, baseline: { run_id: "r-later" } })
    await render({}, "overview")
    await click(q("g1e-changes-regressed"))
    expect(q("g1e-changes-error")).not.toBeNull()
    expect(routes).toEqual([])
  })

  it("rejects an internally valid comparison whose requested count changed since publication", async () => {
    api.getGenieOneEvalRunChanges.mockResolvedValue({
      ...CHANGES, summary: { ...VS, regressed: 2, unchanged: 1 }, regressed_ids: ["q-07", "q-19"], unchanged_ids: ["q-net"],
    })
    await render({}, "overview")
    await click(q("g1e-changes-regressed"))
    expect(q("g1e-changes-error")).not.toBeNull()
    expect(routes).toEqual([])
  })

  it("does not count a current-only question among the shared questions", async () => {
    api.getGenieOneEvalRunChanges.mockResolvedValue({ ...CHANGES, new_ids: ["q-23"] })
    await render({ filters: ["is:regressed"] })
    expect(q("g1e-q-changes-gone")).not.toBeNull()
    expect(count("regressed")).toBe("–unknown")
  })

  it("accepts fewer shared questions than run rows and retired questions in the other run only", async () => {
    const summary = { ...VS, shared_questions: 4, versions_differ: true }
    api.getGenieOneEvalRun.mockResolvedValue(detailOf(QUESTIONS, { vs_baseline: summary }))
    api.getGenieOneEvalRunChanges.mockResolvedValue({ ...CHANGES, summary, new_ids: ["q-23"], retired_ids: ["q-old"] })
    await render({ filters: ["is:regressed"] })
    expect(q("g1e-q-changes-gone")).toBeNull()
    expect(rowIds()).toEqual(["q-19"])
  })

  it("wi_ux2_05 a run that can't be compared shows no Regressed or Improved chip, and asks for no changes", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(detailOf(QUESTIONS, { vs_baseline: { ...VS, comparable: false, reason: "no_baseline" } }))
    await render()
    expect(q("g1e-q-chip-regressed")).toBeNull()
    expect(q("g1e-q-chip-improved")).toBeNull()
    expect(api.getGenieOneEvalRunChanges).not.toHaveBeenCalled()
    expect(qa("g1e-q-vs")).toHaveLength(0)
  })

  it("wi_ux2_05 a regressed link into a run that can't be compared matches nothing, never every question", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(detailOf(QUESTIONS, { vs_baseline: { ...VS, comparable: false, reason: "no_baseline" } }))
    await render({ filters: ["is:regressed"] })
    expect(q("g1e-q-no-match")?.textContent).toContain(NOT_COMPARED_FILTER_TEXT)
    expect(q("g1e-q-chip-regressed")).toBeNull()
    // Its chip isn't shown, so the active filter is a pill that can be removed.
    const pill = q("g1e-q-pill")
    expect([pill?.getAttribute("data-token"), pill?.textContent]).toEqual(["is:regressed", "✕ Regressed✕"])
  })

  it("wi_ux2_05 changes for another run, or against a baseline that has moved, match nothing and say why", async () => {
    for (const changes of [
      { ...CHANGES, run_id: "r-other" }, { ...CHANGES, summary: { ...VS, with_run_id: "r-later" } },
      { ...CHANGES, regressed_ids: null }, { ...CHANGES, regressed_ids: [] }, { ...CHANGES, improved_ids: CHANGES.regressed_ids },
      { ...CHANGES, new_ids: null }, { ...CHANGES, retired_ids: null }, { ...CHANGES, retired_ids: ["q-07"] },
      { ...CHANGES, new_ids: ["q-23"], retired_ids: ["q-23"] },
      { ...CHANGES, retired_ids: ["q-23"] }, { ...CHANGES, regressed_ids: ["not-in-this-run"] },
      { ...CHANGES, summary: { ...VS, improved: 0, unchanged: 3 }, improved_ids: [], unchanged_ids: ["q-07", "q-net", "q-churn"] },
      { ...CHANGES, summary: { ...VS, evaluable_in_both: 5 } },
      { ...CHANGES, baseline: { run_id: "r-later" } },
    ]) {
      api.getGenieOneEvalRunChanges.mockResolvedValue(changes)
      await render({ filters: ["is:regressed"] })
      expect(q("g1e-q-changes-gone")?.textContent).toBe("These runs can't be compared any more. Reload to see why.")
      expect(q("g1e-q-no-match")?.textContent).toContain(UNREADABLE_FILTER_TEXT)
      // Unknown, never 0: the summary's own count stands, and these IDs don't describe it.
      for (const chip of ["regressed", "improved"]) {
        expect(q(`g1e-q-chip-${chip}-count`)?.hasAttribute("data-unknown")).toBe(true)
        expect(count(chip)).toBe("–unknown")
      }
      await act(async () => root.unmount())
      root = createRoot(host)
    }
  })

  it("wi_ux2_05 a failed changes call says so with Try again, and Regressed matches nothing", async () => {
    api.getGenieOneEvalRunChanges.mockRejectedValueOnce(new Error("boom")).mockResolvedValue(CHANGES)
    await render({ filters: ["is:regressed"] })
    expect(q("g1e-q-changes-error")?.textContent).toContain("Couldn't load what changed since the baseline.")
    expect(q("g1e-q-no-match")?.textContent).toContain(UNREADABLE_FILTER_TEXT)
    expect(count("regressed")).toBe("–unknown")
    await click(q("g1e-q-changes-error")!.querySelector("button"))
    expect(rowIds()).toEqual(["q-19"])
    expect(count("regressed")).toBe("1")
  })
})

describe("wi_ux2_05 chips and filters combine with AND and live in the URL (AC-WI-UX2-05.2)", () => {
  it("wi_ux2_05 a chip and a cause keep only the questions both keep, in a sorted filter list", async () => {
    await render()
    await click(q("g1e-q-chip-wrong"))
    expect(routes.at(-1)?.filters).toEqual(["is:wrong"])
    expect(rowIds()).toEqual(["q-19", "q-07"])
    await choose("g1e-q-filter-cause", "conflicting_definitions")
    expect(routes.at(-1)?.filters).toEqual(["cause:conflicting_definitions", "is:wrong"])
    expect(rowIds()).toEqual(["q-07"])
    await choose("g1e-q-filter-owner", "curator")
    expect(routes.at(-1)?.filters).toEqual(["cause:conflicting_definitions", "is:wrong", "owner:curator"])
    expect(rowIds()).toEqual(["q-07"])
  })

  it("wi_ux2_05 the URL's filters and sort restore the table", async () => {
    await render({ filters: ["cause:conflicting_definitions", "is:wrong"], sort: "id" })
    expect(rowIds()).toEqual(["q-07"])
    expect((q("g1e-q-filter-cause") as HTMLSelectElement).value).toBe("conflicting_definitions")
    expect((q("g1e-q-sort") as HTMLSelectElement).value).toBe("id")
  })

  it("wi_ux2_05 a measure in the URL loads the scorecard and keeps its failed questions", async () => {
    api.getGenieOneEvalRunScorecard.mockResolvedValue({ built: true, data: { run_id: RUN_ID, ready: true, measures: [{ id: "source_quality", label: "Source quality", failed_question_ids: ["q-net"] }] } })
    await render({ filters: ["measure:source_quality"] })
    expect(rowIds()).toEqual(["q-net"])
    expect(q("g1e-q-pill")?.textContent).toContain("Measure: Source quality")
  })

  it.each([{ run_id: "another-run", ready: true }, { run_id: RUN_ID, ready: false }, { run_id: RUN_ID }])(
    "does not show a measure's IDs from the wrong or unconfirmed scorecard: %o", async (response) => {
      api.getGenieOneEvalRunScorecard.mockResolvedValue({ built: true, data: {
        ...response, measures: [{ id: "source_quality", label: "Source quality", failed_question_ids: ["q-net"] }],
      } })
      await render({ filters: ["measure:source_quality"] })
      expect(rowIds()).toEqual([])
      expect(count("all")).toBe("–unknown")
      expect(q("g1e-q-no-match")?.textContent).toContain(UNREADABLE_FILTER_TEXT)
    })

  // Each source alone: with both failed, the first filter excludes every row before the second is read.
  it("wi_ux2_05 a cause filter whose recommendations failed says so, with Try again, never a plain no-match", async () => {
    api.listGenieOneEvalRunRecommendations.mockRejectedValueOnce(new Error("boom"))
    await render({ filters: ["cause:conflicting_definitions"] })
    expect(q("g1e-q-no-match")?.textContent).toContain(UNREADABLE_FILTER_TEXT)
    expect(q("g1e-q-source-error-recommendations")?.textContent).toContain("Couldn't load this run's causes and fixes")
    const retry = q("g1e-q-source-error-recommendations")?.querySelector("button")
    expect(retry?.textContent).toBe("Try again")
    await click(retry!)
    expect(q("g1e-q-source-error-recommendations")).toBeNull()
    expect(rowIds()).toEqual(["q-07", "q-net"])
  })

  it("wi_ux2_05 a measure filter whose scorecard failed says so, with Try again, never a plain no-match", async () => {
    api.getGenieOneEvalRunScorecard.mockRejectedValueOnce(new Error("boom"))
    await render({ filters: ["measure:source_quality"] })
    expect(q("g1e-q-no-match")?.textContent).toContain(UNREADABLE_FILTER_TEXT)
    expect(q("g1e-q-source-error-measures")?.textContent).toContain("Couldn't load this run's scorecard")
    api.getGenieOneEvalRunScorecard.mockResolvedValue({ built: true, data: { run_id: RUN_ID, ready: true, measures: [{ id: "source_quality", label: "Source quality", failed_question_ids: ["q-07"] }] } })
    const retry = q("g1e-q-source-error-measures")?.querySelector("button")
    expect(retry?.textContent).toBe("Try again")
    await click(retry!)
    expect(q("g1e-q-source-error-measures")).toBeNull()
    expect(rowIds()).toEqual(["q-07"])
  })

  it("wi_ux2_05 Add to fix after the fixes failed to load says so, never that no fix covers them", async () => {
    api.listGenieOneEvalRunRecommendations.mockRejectedValue(new Error("boom"))
    await render()
    await click(qa("g1e-q-row")[0].querySelector("input[type='checkbox']"))
    await click(q("g1e-q-bulk-fix"))
    expect(q("g1e-q-bulk-fixes-error")?.textContent).toContain("Couldn't load this run's fixes")
    expect(q("g1e-q-bulk-fixes")?.textContent).not.toContain("No proposed fix covers")
  })

  it("wi_ux2_05 a token this version doesn't know matches nothing", async () => {
    await render({ filters: ["from:the-future"] })
    expect(q("g1e-q-no-match")?.textContent).toContain(NO_MATCHES_TEXT)
    expect(q("g1e-q-pill")?.textContent).toContain("Unknown filter: from:the-future")
  })

  // The walk of 2026-12-09: "1 off-route" opened Questions with route:off_route, whose rows the filter keeps
  // (filterRows' route: rule), but the pill read "Unknown filter: route:off_route": the pill's words knew no route kind.
  it.each([["route:off_route", "Route: Off-route"], ["route:deprecated_cited", "Route: The answer cites a deprecated source"]])(
    "wi_m3g_18 W70: the Summary's route filter %s is a known filter, named in words, never 'Unknown filter'", async (token, words) => {
      await render({ filters: [token] })
      expect(q("g1e-q-pill")?.textContent).toContain(words)
      expect(q("g1e-q-pill")?.textContent).not.toContain("Unknown filter")
    })

  it("wi_ux2_05 the recommendations load only once a filter or a fix needs them", async () => {
    await render()
    expect(api.listGenieOneEvalRunRecommendations).not.toHaveBeenCalled()
    expect(api.getGenieOneEvalRunScorecard).not.toHaveBeenCalled()
    await act(async () => { q("g1e-q-filter-cause")!.dispatchEvent(new MouseEvent("mousedown", { bubbles: true })) })
    await settleLazyTabs()
    expect(api.listGenieOneEvalRunRecommendations).toHaveBeenCalledOnce()
  })

  it("wi_ux2_05 Clear filters empties the URL's filters and the search", async () => {
    await render({ filters: ["is:wrong"] })
    const search = q("g1e-q-search") as HTMLInputElement
    await act(async () => {
      Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!.call(search, "Q3")
      search.dispatchEvent(new Event("input", { bubbles: true }))
    })
    expect(rowIds()).toEqual(["q-07"])
    await click(q("g1e-q-clear"))
    expect(routes.at(-1)?.filters).toEqual([])
    expect(search.value).toBe("")
    expect(rowIds()).toHaveLength(QUESTIONS.length)
  })
})

describe("wi_ux2_05 the default sort (AC-WI-UX2-05.3)", () => {
  it("wi_ux2_05 Regressed, then Wrong, then Not evaluable come first", async () => {
    await render()
    expect(rowIds()).toEqual(["q-19", "q-07", "q-23", "q-churn", "q-net"])
    expect(qa("g1e-q-vs").map((c) => c.textContent)).toEqual(["▼ was right", "= same", "–", "▲ was wrong", "= same"])
  })

  it("wi_ux2_05 choosing a sort puts it in the URL; the default leaves it out", async () => {
    await render()
    await choose("g1e-q-sort", "question")
    expect(routes.at(-1)?.sort).toBe("question")
    expect(rowIds()).toEqual(["q-23", "q-churn", "q-net", "q-19", "q-07"])
    await choose("g1e-q-sort", "attention")
    expect(routes.at(-1)?.sort).toBeUndefined()
  })
})

describe("wi_ux2_05 rows (AC-WI-UX2-05.4)", () => {
  it("wi_ux2_05 the reading queue leads with the question; technical columns are optional", async () => {
    await render()
    const heads = [...host.querySelectorAll("[data-testid='g1e-q-table'] thead th")].map((th) => th.textContent)
    expect(heads).toEqual(["", "Question", "Result", "Why", "Change"])
    expect(q("g1e-q-options")?.getAttribute("aria-expanded")).toBe("false")
    await click(q("g1e-q-options"))
    expect(q("g1e-q-options")?.getAttribute("aria-expanded")).toBe("true")
    await click(q("g1e-q-column-question_id"))
    expect(host.querySelectorAll("[data-testid='g1e-q-table'] thead th")).toHaveLength(6)
    expect(q("g1e-q-cell-question_id")?.textContent).toBe("q-19")
  })

  it("wi_ux2_05 the question wraps, never cut, and Why is one plain line from the deciding check", async () => {
    const long = "What was the net revenue for every region in the last fiscal quarter, after refunds and discounts, by product line?"
    api.getGenieOneEvalRun.mockResolvedValue(detailOf([
      { ...m2Question("q-long", "fail", { rows_match: "fail" }), question: long, checks: [{ check_id: "rows_match", outcome: "fail", reason: "rows_differ" }] },
    ]))
    await render()
    const open = q("g1e-q-open")!
    expect(open.textContent).toBe(long)
    expect(open.className).toContain("whitespace-normal")
    expect(open.className).not.toMatch(/truncate|line-clamp|text-ellipsis/)
    expect(q("g1e-q-why")?.textContent).toBe("No set of the answer's columns reproduces the reference rows")
  })

  it("wi_ux2_05 a missing grant in Why stays the link to its checklist row", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(detailOf([
      { ...m2Question("q-ne", "not_evaluable"), checks: [{ check_id: "rows_match", outcome: "not_evaluable", reason: AI_GATEWAY_REASON }] },
    ]))
    const onOpenGrant = vi.fn()
    await act(async () => root.render(
      <RunScreen runId={RUN_ID} tab="questions" onBack={() => {}} onForbidden={() => {}} grants={[AI_GATEWAY_GRANT]} onOpenGrant={onOpenGrant} />,
    ))
    await settleLazyTabs()
    const link = q("g1e-q-why")?.querySelector("[data-testid='g1e-reason-grant']") ?? null
    expect(link?.textContent).toBe("Not evaluable: no access to system.ai_gateway.usage")
    await click(link)
    expect(onOpenGrant).toHaveBeenCalledWith(AI_GATEWAY_GRANT.id)
  })

  it("wi_ux2_05 a grant reason with no grant row stays as stored, never a dead link", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(detailOf([
      { ...m2Question("q-ne", "not_evaluable"), checks: [{ check_id: "rows_match", outcome: "not_evaluable", reason: "no_access:unknown.grant" }] },
    ]))
    await render()
    expect(q("g1e-q-why")?.querySelector("[data-testid='g1e-reason-grant']")).toBeNull()
    expect(q("g1e-q-why")?.textContent).toBe("no_access:unknown.grant")
  })
})

describe("wi_ux2_05 a row opens the panel beside the table (AC-WI-UX2-05.5)", () => {
  it("NIGHT-1 a row opens its question's full view, a route of its own (the crumb and Back return to the list)", async () => {
    await render()
    await click(host.querySelector("[data-question-id='q-07'] [data-testid='g1e-q-open']"))
    expect(routes.at(-1)).toMatchObject({ question: "q-07", questionPage: true })
  })

  it("wi_ux2_05 the panel (a link to the question, ?q= without qpage) opens with the table still there, and J and K move between rows", async () => {
    // NIGHT-1: a row opens the full view; the panel stays for a question linked without qpage (the Path map's Open).
    await render({ question: "q-07" })
    expect(q("g1e-panel")).not.toBeNull()
    expect(q("g1e-q-table")).not.toBeNull()
    expect(q("g1e-panel-position")?.textContent).toBe("Question 2 of 5")
    await press("j")
    expect(routes.at(-1)?.question).toBe("q-23")
    expect(q("g1e-panel-position")?.textContent).toBe("Question 3 of 5")
    await press("k")
    await press("k")
    expect(routes.at(-1)?.question).toBe("q-19")
    // At the first row, K goes nowhere.
    await press("k")
    expect(routes.at(-1)?.question).toBe("q-19")
    expect(host.querySelector("[data-question-id='q-19']")?.getAttribute("aria-current")).toBe("true")
  })

  it("wi_ux2_05 with no panel open, J and K move a cursor between rows and leave the URL alone", async () => {
    await render()
    expect(host.querySelector("[data-testid='g1e-q-row'][data-cursor]")).toBeNull()
    await press("j")
    await press("j")
    expect(routes).toEqual([])
    expect(qa("g1e-q-row").findIndex((r) => r.hasAttribute("data-cursor"))).toBe(1)
  })

  it("wi_ux2_05 J typed in the search box is text, not a move", async () => {
    await render()
    const search = q("g1e-q-search") as HTMLInputElement
    await act(async () => { search.dispatchEvent(new KeyboardEvent("keydown", { key: "j", bubbles: true })) })
    expect(host.querySelector("[data-testid='g1e-q-row'][data-cursor]")).toBeNull()
  })

  it("wi_ux2_05 closing the panel keeps the filters and sort, and drops only the question", async () => {
    await render({ filters: ["is:wrong"], sort: "id", question: "q-07" })  // NIGHT-1: the panel, as a link opens it
    await press("Escape")
    expect(routes.at(-1)).toEqual({ filters: ["is:wrong"], sort: "id" })
    expect(q("g1e-panel")).toBeNull()
    expect(rowIds()).toEqual(["q-07", "q-19"])
  })

  it("wi_ux2_05 a question in the URL opens its panel on load", async () => {
    await render({ question: "q-23" })
    expect(api.getGenieOneEvalRunQuestion).toHaveBeenCalledWith(RUN_ID, "q-23")
    expect(q("g1e-panel-position")?.textContent).toBe("Question 3 of 5")
    // Opened by a link, so no opener: focus goes to the question's row.
    await click(q("g1e-panel-close"))
    await nextFrame()
    expect(document.activeElement).toBe(host.querySelector("[data-question-id='q-23'] [data-open]"))
  })
})

describe("wi_ux2_05 bulk actions on the selected rows (AC-WI-UX2-05.6)", () => {
  async function select(...ids: string[]) {
    for (const id of ids) await click(host.querySelector(`[data-question-id='${id}'] [data-testid='g1e-q-select']`))
  }

  it("wi_ux2_05 Open both opens the first, and J steps to the second only", async () => {
    await render()
    await select("q-net", "q-07")
    expect(q("g1e-q-bulk")?.textContent).toContain("With 2 selected:")
    expect(q("g1e-q-bulk-open")?.textContent).toBe("Open both")
    await click(q("g1e-q-bulk-open"))
    expect(routes.at(-1)?.question).toBe("q-07")
    expect(q("g1e-panel-position")?.textContent).toBe("Question 1 of 2")
    await press("j")
    expect(routes.at(-1)?.question).toBe("q-net")
    expect(q("g1e-panel-position")?.textContent).toBe("Question 2 of 2")
    // Closing puts focus on the row of the question closed, not the button that opened both.
    await click(q("g1e-panel-close"))
    await nextFrame()
    expect(document.activeElement).toBe(host.querySelector("[data-question-id='q-net'] [data-open]"))
  })

  it("wi_ux2_05 J on a focused row checkbox still moves the cursor", async () => {
    await render()
    const box = host.querySelector<HTMLInputElement>("[data-question-id='q-07'] [data-testid='g1e-q-select']")!
    await act(async () => { box.focus(); box.dispatchEvent(new KeyboardEvent("keydown", { key: "j", bubbles: true })) })
    expect(qa("g1e-q-row").findIndex((r) => r.hasAttribute("data-cursor"))).toBe(0)
  })

  it("wi_ux2_05 Copy questions copies the selected questions' text, one a line", async () => {
    const writeText = vi.fn().mockResolvedValue(undefined)
    vi.stubGlobal("navigator", { ...navigator, clipboard: { writeText } })
    await render()
    await select("q-07", "q-19")
    await click(q("g1e-q-bulk-copy"))
    expect(writeText).toHaveBeenCalledWith("What was net revenue in Q3?\nTop 5 regions by bookings?")
    expect(q("g1e-q-bulk-copied")?.textContent).toBe("Copied 2 questions.")
  })

  it("wi_ux2_05 a blocked clipboard says so, never claims a copy", async () => {
    vi.stubGlobal("navigator", { ...navigator, clipboard: { writeText: vi.fn().mockRejectedValue(new Error("denied")) } })
    await render()
    await select("q-07")
    await click(q("g1e-q-bulk-copy"))
    expect(q("g1e-q-bulk-copied")?.textContent).toBe("Couldn't copy. Your browser blocked the clipboard.")
  })

  it("wi_ux2_05 Add to fix lists the fixes that cover the selection, each opening the fix", async () => {
    await render()
    await select("q-07")
    await click(q("g1e-q-bulk-fix"))
    expect(qa("g1e-q-bulk-fix-row")).toHaveLength(1)
    // The fix's title, as its card reads, never the action code or the ref.
    const row = q("g1e-q-bulk-fix-row")!
    expect(row.querySelector("code")).toBeNull()
    expect(row.textContent).not.toMatch(/[a-z]+_[a-z_]+:|[a-z_]+:[\w.-]+/)
    await click(row.querySelector("button"))
    expect(q("g1e-detail-tab-recommendations")?.getAttribute("aria-selected")).toBe("true")
  })

  it("wi_ux2_05 Add to fix with no covering fix says none covers them", async () => {
    await render()
    await select("q-23")
    await click(q("g1e-q-bulk-fix"))
    expect(q("g1e-q-bulk-fixes")?.textContent).toContain("No related fixes to show")
  })

  it("wi_ux2_05 a row a filter hides drops out of the bulk actions", async () => {
    const writeText = vi.fn().mockResolvedValue(undefined)
    vi.stubGlobal("navigator", { ...navigator, clipboard: { writeText } })
    await render()
    await select("q-07", "q-churn")
    await click(q("g1e-q-chip-wrong"))
    expect(q("g1e-q-bulk")?.textContent).toContain("With 1 selected:")
    expect(q("g1e-q-bulk-open")?.textContent).toBe("Open 1")
    await click(q("g1e-q-bulk-copy"))
    expect(writeText).toHaveBeenCalledWith("What was net revenue in Q3?")
  })

  it("select all and deselect all only touch matching rows", async () => {
    await render()
    await select("q-churn")
    await click(q("g1e-q-chip-wrong"))
    await click(q("g1e-q-select-all"))
    expect(q("g1e-q-bulk")?.textContent).toContain("With 2 selected:")
    await click(q("g1e-q-select-all"))
    await click(q("g1e-q-clear"))
    expect(q("g1e-q-bulk")?.textContent).toContain("With 1 selected:")
    expect(host.querySelector('[data-question-id="q-churn"] input:checked')).not.toBeNull()
  })
})

describe("wi_ux2_05 each state's copy (AC-WI-UX2-05.7)", () => {
  it("wi_ux2_05 loading chips read …", async () => {
    api.getGenieOneEvalRunChanges.mockReturnValue(new Promise(() => {}))
    await render()
    expect(count("regressed")).toBe("…")
    expect(count("improved")).toBe("…")
    expect(count("wrong")).toBe("2")
    expect(qa("g1e-q-vs").every((c) => c.textContent === "…")).toBe(true)
  })

  it("wi_ux2_05 a filter waiting on its source shows the table loading, never a guess", async () => {
    api.listGenieOneEvalRunRecommendations.mockReturnValue(new Promise(() => {}))
    await render({ filters: ["cause:conflicting_definitions"] })
    expect(q("g1e-q-loading")).not.toBeNull()
    expect(qa("g1e-q-row")).toHaveLength(0)
  })

  it("keeps owner and cause filters pending together until the one matching source arrives", async () => {
    let finish!: (reply: unknown) => void
    api.listGenieOneEvalRunRecommendations.mockReturnValue(new Promise((done) => { finish = done }))
    await render({ filters: ["owner:curator", "cause:conflicting_definitions"], sort: "id" })
    expect(rowIds()).toEqual([])
    expect(q("g1e-q-no-match")).toBeNull()
    expect(host.querySelector("[role='status'][data-testid='g1e-q-filtering']")?.textContent).toBe("Filtering questions…")
    await act(async () => finish({ built: true, data: { run_id: RUN_ID, ready: true,
      groups: [{ levers: [{ recommendations: [CAUSE] }] }] } }))
    expect(rowIds()).toEqual(["q-07", "q-net"])
    expect(api.listGenieOneEvalRunRecommendations).toHaveBeenCalledTimes(1)
    expect(api.getGenieOneEvalRunScorecard).not.toHaveBeenCalled()
  })

  it("wi_ux2_05 no matches says so and offers Clear filters", async () => {
    await render({ filters: ["is:wrong", "is:not_evaluable"] })
    expect(q("g1e-q-no-match")?.textContent).toContain(NO_MATCHES_TEXT)
    await click(q("g1e-q-no-match-clear"))
    expect(rowIds()).toHaveLength(QUESTIONS.length)
  })

  it("wi_ux2_05 a stopped run's unasked questions read Not asked (run stopped), counted under Not evaluable", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(detailOf([...QUESTIONS, { ...m2Question("q-late", "not_evaluable"), repeats: [] }], { status: "partial" }))
    await render()
    expect(host.querySelector("[data-question-id='q-late'] [data-testid='g1e-q-outcome']")?.textContent).toBe("– Not asked (run stopped)")
    expect(count("not_asked")).toBe("1")
    expect(count("not_evaluable")).toBe("2")
    expect(host.querySelector("[data-question-id='q-late'] [data-testid='g1e-q-why']")?.textContent).toBe("The run stopped before this question was asked.")
  })

  it("wi_ux2_05 repeats that differed read Answers differed; 'varied' only where the verdicts differ (the panel shows them)", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(detailOf([{ ...QUESTIONS[0], inconsistent: true }, ...QUESTIONS.slice(1)]))
    await render()
    // q-07's combined answer is wrong, so the row claims no verdict: "Answers differed", never "varied".
    expect(host.querySelector("[data-question-id='q-07'] [data-testid='g1e-q-varied']")?.textContent).toBe("◑ Answers differed")
    expect(qa("g1e-q-varied")).toHaveLength(1)
  })
})

describe("wi_ux2_05 a long run renders only the visible rows (AC-WI-UX2-05.8)", () => {
  const many = (n: number) => Array.from({ length: n }, (_, i) => {
    const q = m2Question(`q-${String(i).padStart(3, "0")}`, "pass", { rows_match: "pass" })
    return { ...q, repeats: [1, 2, 3, 4, 5].map((repeat) => ({ ...q.repeats[0], repeat })) }
  })

  it.each([0, 1, 500])("keeps exact selection and order across windows for %i questions × 5 attempts", async (n) => {
    const questions = many(n)
    const expected = questions.map((q) => q.question_id)
    const onOpen = vi.fn()
    const props = { detail: detailOf(questions, { vs_baseline: null }), sort: "id" as const, tokens: [],
      onOpen, onOpenFixes: vi.fn(), onRouteChange: vi.fn(), onForbidden: vi.fn() }
    const filter = vi.spyOn(questionRules, "filterRows")
    const sort = vi.spyOn(questionRules, "sortRows")
    try {
      await act(async () => root.render(<QuestionsTable {...props} active openId={null} />))
      expect(filter).toHaveBeenCalled()
      expect(sort).toHaveBeenCalled()
      if (!n) {
        expect(q("g1e-q-select-all")).toBeNull()
        expect(q("g1e-q-no-match")).not.toBeNull()
        return
      }
      filter.mockClear()
      sort.mockClear()
      await click(q("g1e-q-select-all"))
      const scroller = q("g1e-q-scroll") as HTMLElement
      await act(async () => {
        scroller.scrollTop = Math.max(0, n - 6) * ROW_PX
        scroller.dispatchEvent(new Event("scroll"))
      })
      expect(rowIds().at(-1)).toBe(expected.at(-1))
      expect(qa("g1e-q-select").every((el) => (el as HTMLInputElement).checked)).toBe(true)
      await click(q("g1e-q-bulk-open"))
      expect(onOpen).toHaveBeenCalledExactlyOnceWith("q-000", null, expected)
      expect(filter).not.toHaveBeenCalled()
      expect(sort).not.toHaveBeenCalled()
    } finally {
      filter.mockRestore()
      sort.mockRestore()
    }
  })

  it("wi_ux2_05 at the window's edge every row renders; past it the table windows", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(detailOf(many(WINDOW_AFTER)))
    await render()
    expect(qa("g1e-q-row")).toHaveLength(WINDOW_AFTER)
    expect(q("g1e-q-table")?.getAttribute("data-windowed")).toBeNull()
  })

  it.each([51, 60, 500])("uses measured heights at %i rows without sorting on scroll", async (n) => {
    const observed = new Map<Element, (height: number) => void>()
    vi.stubGlobal("ResizeObserver", class {
      targets = new Set<Element>()
      callback: ResizeObserverCallback
      constructor(callback: ResizeObserverCallback) { this.callback = callback }
      observe(target: Element) {
        this.targets.add(target)
        observed.set(target, (height) => this.callback([
          { target, contentRect: { height }, borderBoxSize: [{ blockSize: height }] } as ResizeObserverEntry,
        ], this))
      }
      unobserve(target: Element) { this.targets.delete(target); observed.delete(target) }
      disconnect() { for (const target of this.targets) this.unobserve(target) }
    })
    api.getGenieOneEvalRun.mockResolvedValue(detailOf(many(n)))
    await render()
    const scroller = q("g1e-q-scroll") as HTMLElement
    const scroll = (top: number) => act(async () => {
      scroller.scrollTop = top
      scroller.dispatchEvent(new Event("scroll"))
    })
    const compare = vi.spyOn(String.prototype, "localeCompare")
    try {
      await scroll(5 * ROW_PX + 7)
      const first = q("g1e-q-row")!
      expect(observed.has(first)).toBe(true)
      await act(async () => observed.get(first)!(5 * ROW_PX))
      expect(scroller.scrollTop).toBe(9 * ROW_PX + 7)
      await scroll(20 * ROW_PX)
      expect(rowIds()[0]).toBe("q-008")
      expect(observed.has(first)).toBe(false)
      await scroll((n - 6) * ROW_PX)
      expect(rowIds().at(-1)).toBe(`q-${String(n - 1).padStart(3, "0")}`)
      await scroll(0)
      expect(rowIds()[0]).toBe("q-000")
      expect(compare.mock.calls.some(([other]) => String(other).startsWith("q-"))).toBe(false)
    } finally {
      compare.mockRestore()
    }
    await act(async () => root.render(null))
    expect(observed.size).toBe(0)
  })

  it("wi_ux2_05 500 questions × 5 repeats render a bounded number of rows, and scrolling moves the window", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(detailOf(many(500)))
    await render()
    expect(q("g1e-q-table")?.getAttribute("data-windowed")).toBe("true")
    const first = qa("g1e-q-row")
    expect(first.length).toBeLessThanOrEqual(Math.ceil(720 / ROW_PX) + 8)
    expect(first[0].getAttribute("data-question-id")).toBe("q-000")
    const scroller = q("g1e-q-scroll") as HTMLDivElement
    await act(async () => {
      scroller.scrollTop = 300 * ROW_PX
      scroller.dispatchEvent(new Event("scroll"))
    })
    const after = qa("g1e-q-row")
    expect(after.length).toBeLessThanOrEqual(Math.ceil(720 / ROW_PX) + 16)
    expect(after.map((r) => r.getAttribute("data-question-id"))).toContain("q-300")
    expect(after.map((r) => r.getAttribute("data-question-id"))).not.toContain("q-000")
    // The spacers keep the scroll height of every row.
    const spacers = [...host.querySelectorAll<HTMLTableRowElement>("[data-testid='g1e-q-table'] tbody tr[aria-hidden]")]
    const height = spacers.reduce((n, tr) => n + Number.parseInt(tr.style.height, 10), 0) + after.length * ROW_PX
    expect(height).toBe(500 * ROW_PX)
  })

  it("wi_ux2_05 J past the window scrolls the cursor's row into it", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(detailOf(many(500)))
    await render()
    const scroller = q("g1e-q-scroll") as HTMLDivElement
    for (let i = 0; i < 20; i++) await press("j")
    expect(scroller.scrollTop).toBeGreaterThan(0)
  })

  it("restores the stepped-to question outside the original window on return", async () => {
    const props = { detail: detailOf(many(500), { vs_baseline: null }), sort: "id" as const, tokens: [],
      onOpen: vi.fn(), onOpenFixes: vi.fn(), onRouteChange: vi.fn(), onForbidden: vi.fn() }
    await act(async () => root.render(<QuestionsTable {...props} active={false} openId="q-499" />))
    await act(async () => root.render(<QuestionsTable {...props} active openId={null} />))
    expect(rowIds().at(-1)).toBe("q-499")
    expect(document.activeElement).toBe(host.querySelector('[data-question-id="q-499"] [data-open]'))
    await press("k")
    expect(document.activeElement).toBe(host.querySelector('[data-question-id="q-498"] [data-open]'))
  })

  it("wi_ux2_05 a window scrolled to the end, then no match, then every row again starts at the top", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(detailOf(many(200)))
    await render()
    await act(async () => {
      const scroller = q("g1e-q-scroll") as HTMLDivElement
      scroller.scrollTop = 200 * ROW_PX
      scroller.dispatchEvent(new Event("scroll"))
    })
    expect(qa("g1e-q-row").map((r) => r.getAttribute("data-question-id"))).toContain("q-199")
    const search = q("g1e-q-search") as HTMLInputElement
    const type = (text: string) => act(async () => {
      Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!.call(search, text)
      search.dispatchEvent(new Event("input", { bubbles: true }))
    })
    await type("zzz")
    expect(q("g1e-q-no-match")).not.toBeNull()
    await type("")
    expect(qa("g1e-q-row")[0]?.getAttribute("data-question-id")).toBe("q-000")
  })
})

describe("wi_ux2_05 Cited lists sources only (parity P1 2)", () => {
  const cite = (kind: Citation["kind"], label: string): Citation => ({ kind, ref: `${kind}-ref`, label, url: `https://example.com/${kind}` })
  const withCitations = (citations: Citation[]): QuestionResult => ({
    ...m2Question("q-cite", "fail", { rows_match: "fail" }),
    repeats: [{ repeat: 1, status: "completed", error_code: null, deep_link: null, citations }],
  })

  it("wi_ux2_05 Genie One's own steps are not sources: a query result alone reads –", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(detailOf([withCitations([cite("query_result", "Query Result")])]))
    await render()
    await click(q("g1e-q-column-cited"))
    expect(q("g1e-q-cited")?.textContent).toBe("–")
  })

  it("wi_ux2_05 the first source is shown with a count of the other sources; query results don't count, snippets do (lane B26)", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(detailOf([withCitations([
      cite("query_result", "Query Result"), cite("page", "Revenue"), cite("snippet", "Snippet"), cite("web", "Docs"),
    ])]))
    await render()
    await click(q("g1e-q-column-cited"))
    expect(q("g1e-q-cited")?.textContent).toBe("Revenue +2")
    const link = q("g1e-q-citations")?.querySelector("a") as HTMLAnchorElement
    expect(link.getAttribute("data-kind")).toBe("page")
    expect(link.target).toBe("_blank")
    expect(link.rel).toBe("noopener noreferrer")
  })
})

describe("lane Q10 RM1: the grade given at save, beside the outcome", () => {
  const graded = (id: string, outcome: "pass" | "fail", verdict: "right" | "wrong" | null, disagrees: boolean): QuestionResult => ({
    ...m2Question(id, outcome, { rows_match: outcome }), saved_grade: verdict == null ? null : { verdict, graded_by_you: true }, disagrees,
  })
  const inRow = (id: string, testId: string) =>
    host.querySelector(`[data-testid="g1e-q-row"][data-question-id="${id}"] [data-testid="${testId}"]`)

  it("lane Q10 a row shows the grade given at save, and marks where the judges disagree with it", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(detailOf([
      graded("q-agree", "pass", "right", false), graded("q-differs", "fail", "right", true), graded("q-ungraded", "fail", null, false),
    ]))
    await render()
    expect(inRow("q-agree", "g1e-q-saved-grade")?.getAttribute("data-verdict")).toBe("right")
    expect(inRow("q-agree", "g1e-q-disagrees")).toBeNull()
    expect(inRow("q-differs", "g1e-q-saved-grade")?.getAttribute("data-verdict")).toBe("right")
    expect(inRow("q-differs", "g1e-q-disagrees")).not.toBeNull()
    expect(inRow("q-ungraded", "g1e-q-saved-grade")).toBeNull()
  })

  // Lane M24d (the one rule everywhere: your own verdict on this run decides, and
  // the grade given at save only marks where the judges disagree.
  it("M24d your verdict on this run is the row's outcome, the judges' beside it; a saved grade never decides", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(detailOf([
      graded("q-yours", "pass", null, false), graded("q-saved", "pass", "wrong", true),
    ]))
    api.listGenieOneEvalRunVerdicts.mockResolvedValue({ run_id: RUN_ID, verdicts: [{ ref: `${RUN_ID}:q-yours:1`, verdict: "wrong" }] })
    await render()
    const outcome = (id: string) => inRow(id, "g1e-q-outcome")?.textContent
    expect(outcome("q-yours")).toContain("Wrong")
    expect(inRow("q-yours", "g1e-q-why")?.textContent).toBe("You marked Wrong · This run: Calculation matched")
    expect(outcome("q-saved")).toContain("Calculation matched")  // the saved Wrong only marks the disagreement
    expect(inRow("q-saved", "g1e-q-disagrees")).not.toBeNull()
  })

  it("M24d with your verdicts unread, the rows keep the judges' outcome", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(detailOf([graded("q-yours", "pass", null, false)]))
    api.listGenieOneEvalRunVerdicts.mockRejectedValue(Object.assign(new Error("x"), { status: 502 }))
    await render()
    expect(inRow("q-yours", "g1e-q-outcome")?.textContent).toContain("Calculation matched")
  })

  it("lane Q10 a run from before saved grades shows nothing of them", async () => {
    await render()
    expect(qa("g1e-q-row").length).toBeGreaterThan(0)
    expect(qa("g1e-q-saved-grade")).toHaveLength(0)
    expect(qa("g1e-q-disagrees")).toHaveLength(0)
  })
})

describe("NIGHT-1 item 7: each repeat's Open in Genie One, on the questions list row", () => {
  const A = "https://workspace.example.com/one/chat/threads/00000000000000000000000000000041"
  const linked = QUESTIONS.map((x) => x.question_id === "q-07"
    ? { ...x, repeats: [{ ...x.repeats[0], deep_link: A }] } : x)
  const rowLink = (id: string) => host.querySelector(`[data-question-id='${id}'] [data-testid='g1e-q-row-genie-one']`) as HTMLAnchorElement | null

  it("NIGHT-1 a row shows its conversation's link without adding a column, and clicking it opens nothing in the app", async () => {
    api.getGenieOneEvalRun.mockResolvedValue({ ...detailOf(linked), deep_links: "live" })
    await render()
    expect(rowLink("q-07")?.href).toContain("00000000000000000000000000000041")
    expect(rowLink("q-07")?.textContent).toBe("Open in Genie One")
    expect(rowLink("q-19")).toBeNull()
    expect(routes).toEqual([])
  })

  it("NIGHT-1 an expired link says so on the row instead of hiding it", async () => {
    api.getGenieOneEvalRun.mockResolvedValue({ ...detailOf(linked), deep_links: "expired", deep_links_expired: true })
    await render()
    expect(rowLink("q-07")).toBeNull()
    expect(host.querySelector("[data-question-id='q-07'] [data-testid='g1e-q-row-genie-one-expired']")?.textContent)
      .toBe("Genie One link expired: a later run cleared this identity's history.")
  })
})
