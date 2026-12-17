// @vitest-environment jsdom
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest"
import { ApiError } from "@/lib/api"
import { arrowPoints } from "@/lib/genie-one-eval-v2"
import type { EvalTab } from "@/lib/navigation"
import type { RunDetail, RunHeadline, RunSummary } from "@/types"
import { M2_QUESTIONS, RECOMMENDATIONS_EXAMPLE, SCORECARD_EXAMPLE, runDetail as fixtureRunDetail, runProgress, scorecard, settleLazyTabs } from "../../fixtures"

const api = vi.hoisted(() => ({
  getGenieOneEvalRun: vi.fn(),
  getGenieOneEvalRunProgress: vi.fn(),
  getGenieOneEvalRunScorecard: vi.fn(),
  listGenieOneEvalRunRecommendations: vi.fn(),
  listGenieOneEvalRunVerdicts: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { RunScreen } from "./RunScreen"

// The tab bodies are React.lazy: their first import transforms and loads the chunk graph, several seconds on a loaded
// machine. That one-time load runs here, in the hook, so the first test's 5 s budget measures the test, not the import.
beforeAll(async () => {
  await settleLazyTabs()
})

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  api.getGenieOneEvalRun.mockResolvedValue(FINISHED)
  api.getGenieOneEvalRunScorecard.mockResolvedValue({ built: true, data: SCORECARD_EXAMPLE })
  api.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: true, data: RECOMMENDATIONS_EXAMPLE })
  api.listGenieOneEvalRunVerdicts.mockResolvedValue({ run_id: RUN_ID, verdicts: [] })
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
  vi.useRealTimers()
})

// Pin the route and detail to the run that produced the scorecard and its recommendations.
const RUN_ID = SCORECARD_EXAMPLE.run_id
const runDetail = (detail: Partial<RunDetail>, run: Partial<RunSummary>) => fixtureRunDetail(detail, { ...run, run_id: RUN_ID })

/** SCORECARD_EXAMPLE's accuracy as api 1.21's headline: 40 of 42, q-07 and q-19 wrong. */
const HEADLINE: RunHeadline = {
  right: 40, evaluable: 42, total: 42, value: 40 / 42, reason: null, not_evaluable: 0,
  not_evaluable_by_reason: {}, partial: false, consistent: 25, consistency_evaluable: 42,
}
const FINISHED = runDetail({ questions: M2_QUESTIONS, asks_failed: 0 }, { status: "succeeded", headline: HEADLINE })
const RUNNING = runDetail({ questions: [], asks_failed: 0 }, { status: "running", phase: "ask", finished_at: null })

async function render(tab?: EvalTab, onTabChange = vi.fn()) {
  await act(async () => root.render(<RunScreen runId={RUN_ID} tab={tab} onTabChange={onTabChange} onBack={() => {}} onForbidden={() => {}} />))
  await settleLazyTabs()
  return onTabChange
}
const q = (testId: string) => host.querySelector(`[data-testid="${testId}"]`)
async function click(testId: string) {
  await act(async () => (q(testId) as HTMLButtonElement).click())
  await settleLazyTabs()
}
const tab = (id: EvalTab) => q(`g1e-detail-tab-${id}`) as HTMLButtonElement
const visiblePanel = () => host.querySelector("[role='tabpanel']:not([hidden])")
const rowIds = () => [...host.querySelectorAll("[role='tabpanel']:not([hidden]) [data-testid='g1e-q-row']")]
  .map((r) => r.getAttribute("data-question-id"))
function expectCohort(label: string, ids: string[]) {
  expect(rowIds()).toEqual(ids)
  expect(q("g1e-q-ids-pill")?.textContent).toContain(`${label}: ${ids.length} question${ids.length === 1 ? "" : "s"}`)
  expect(q("g1e-q-shown")?.textContent).toBe(`${ids.length} of ${ids.length} shown`)
  expect(q("g1e-q-pill")).toBeNull()
}
async function removeCohort(label: string) {
  const remove = q("g1e-q-ids-pill")?.querySelector<HTMLButtonElement>(`button[aria-label="Remove ${label}"]`)
  await act(async () => remove!.click())
  expect(q("g1e-q-ids-pill")).toBeNull()
}
async function openOtherChecks() {
  const details = q("g1e-answers")!.closest("details")!
  const summary = details.querySelector("summary")!
  expect(summary.textContent).toContain("Other checks")
  await act(async () => summary.click())
  expect(details.open).toBe(true)
}

describe("wi_m2_14 Run detail tabs (WI-M2-14, AC-01, AC-08)", () => {
  it("wi_m2_14 a finished run opens on Summary with the headline and suggested changes under it (AC-WI-M2-14.1, AC-WI-UX2-04.1)", async () => {
    await render()
    expect(tab("overview").getAttribute("aria-selected")).toBe("true")
    expect(visiblePanel()?.id).toBe("g1e-detail-panel-overview")
    expect(q("g1e-headline-pct")?.textContent).toBe("95%")
    expect(q("g1e-headline-count")?.textContent).toBe("40 of 42 right")
    const headline = q("g1e-headline")!
    const causes = q("g1e-causes")!
    expect(causes.textContent).toContain("Suggested changes for this run")
    expect(headline.compareDocumentPosition(causes) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
    // NIGHT-1: no "This run" card and no "Not measured" footer on the run's Summary.
    expect(q("g1e-not-measured")).toBeNull()
    expect(q("g1e-this-run")).toBeNull()
    // The headline, suggestions, then answer quality.
    const answers = q("g1e-answers")!
    expect(causes.compareDocumentPosition(answers) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
  })

  // Superseded by WI-UX2-07: the third tab reads Fixes (ux-spec Screen 10); its route stays `recommendations`.
  // Superseded by F-161: Path map (ux-spec Screen 9) sits between Questions and Fixes, as frame 09-pathmap has it.
  it("wi_m2_14 the tabs are Summary, Questions, Path map, Fixes and Report in a tablist, with aria-selected (AC-WI-M2-14.1)", async () => {
    await render()
    const list = host.querySelector("[role='tablist']")!
    const tabs = [...list.querySelectorAll("[role='tab']")]
    expect(tabs.map((t) => t.textContent)).toEqual(["Summary", "Questions", "Path map", "Fixes", "Report"])
    expect(tabs.map((t) => t.getAttribute("aria-selected"))).toEqual(["true", "false", "false", "false", "false"])
    expect(tabs.map((t) => t.getAttribute("aria-controls"))).toEqual(
      ["g1e-detail-panel-overview", "g1e-detail-panel-questions", "g1e-detail-panel-pathmap", "g1e-detail-panel-recommendations", "g1e-detail-panel-report"],
    )
    expect(visiblePanel()?.getAttribute("aria-labelledby")).toBe("g1e-detail-tab-overview")
  })

  it("wi_m2_14 choosing a tab selects it and reports it for the route (AC-08)", async () => {
    const onTabChange = await render()
    await click("g1e-detail-tab-report")
    expect(tab("report").getAttribute("aria-selected")).toBe("true")
    expect(tab("overview").getAttribute("aria-selected")).toBe("false")
    expect(onTabChange).toHaveBeenCalledWith("report")
    expect(visiblePanel()?.getAttribute("aria-labelledby")).toBe("g1e-detail-tab-report")
    await click("g1e-detail-tab-recommendations")
    expect(visiblePanel()?.getAttribute("aria-labelledby")).toBe("g1e-detail-tab-recommendations")
  })

  it("wi_m2_14 the route's tab opens that tab (AC-08)", async () => {
    await render("questions")
    expect(tab("questions").getAttribute("aria-selected")).toBe("true")
    expect(rowIds()).toHaveLength(M2_QUESTIONS.length)
  })

  it("wi_m2_14 arrow keys, Home and End move between tabs", async () => {
    const onTabChange = await render()
    const key = (k: string) => act(async () => {
      host.querySelector("[role='tab'][aria-selected='true']")!.dispatchEvent(new KeyboardEvent("keydown", { key: k, bubbles: true }))
    })
    await key("ArrowRight")
    expect(onTabChange).toHaveBeenLastCalledWith("questions")
    await key("End")
    expect(onTabChange).toHaveBeenLastCalledWith("report")
    await key("ArrowRight")
    expect(onTabChange).toHaveBeenLastCalledWith("overview")
    await key("ArrowLeft")
    expect(onTabChange).toHaveBeenLastCalledWith("report")
    await key("Home")
    expect(onTabChange).toHaveBeenLastCalledWith("overview")
    expect(document.activeElement).toBe(tab("overview"))
  })

  it("wi_m2_14 switching back to Overview doesn't refetch the scorecard, and Questions keeps its filters (AC-08)", async () => {
    await render()
    expect(api.getGenieOneEvalRunScorecard).toHaveBeenCalledTimes(1)
    await click("g1e-detail-tab-questions")
    await click("g1e-q-chip-wrong")
    await click("g1e-detail-tab-overview")
    await click("g1e-detail-tab-questions")
    expect(api.getGenieOneEvalRunScorecard).toHaveBeenCalledTimes(1)
    expect(q("g1e-q-chip-wrong")?.getAttribute("aria-pressed")).toBe("true")
  })
})

// Part I, R2: published counts open the exact IDs they count, independently of mutable filters.
describe("wi_m2_14 a measure or cause opens Questions filtered (WI-M2-14, AC-03)", () => {
  it("wi_m2_14 the headline's wrong count opens Questions on the wrong answers (AC-WI-M2-14.3)", async () => {
    // The headline counts rows_match only (ANSWER_CHECKS); HEADLINE's 40 of 42 needs q-19's rows to fail too,
    // which M2_QUESTIONS' facts-only miss doesn't give.
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({
      questions: M2_QUESTIONS.map((x) => x.question_id !== "q-19" ? x : {
        ...x, checks: x.checks.map((c) => c.check_id === "rows_match" ? { ...c, outcome: "fail" as const, reason: "rows_differ" } : c),
        answer_outcome: "fail" as const,  // api 1.144 (lane M24d): the server's verdict follows its rows
      }),
      asks_failed: 0,
    }, { status: "succeeded", headline: HEADLINE }))
    const onTabChange = await render()
    expect(q("g1e-causes-wrong")?.textContent).toBe("Review 2 incorrect answers")
    await click("g1e-causes-wrong")
    expect(tab("questions").getAttribute("aria-selected")).toBe("true")
    expect(onTabChange).toHaveBeenCalledWith("questions")
    expectCohort("Wrong in this run", ["q-07", "q-19"])
    expect(q("g1e-q-chip-wrong")?.getAttribute("aria-pressed")).toBe("false")
    expect(q("g1e-q-chip-wrong-count")?.textContent).toBe("2")
  })

  it("opens the published wrong answer even when personal reviews swap which answer is wrong", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({ questions: M2_QUESTIONS, asks_failed: 0 }, {
      status: "succeeded", headline: {
        ...HEADLINE, right: 3, evaluable: 4, total: 5, value: 0.75, not_evaluable: 1, not_evaluable_by_reason: { not_evaluable: 1 },
        consistent: null, consistency_evaluable: 0, wrong_question_ids: ["q-07"],
      },
    }))
    api.getGenieOneEvalRunScorecard.mockResolvedValue({ built: true, data: scorecard({ measures: [
      { id: "answer_accuracy", label: "Answer accuracy", unit: "questions", status: "computed", value: 0.75,
        evaluable: 4, total: 5, failed_question_ids: ["q-07"] },
    ] }) })
    api.listGenieOneEvalRunVerdicts.mockResolvedValue({ run_id: RUN_ID, verdicts: [
      { ref: `${RUN_ID}:q-07:1`, verdict: "right" }, { ref: `${RUN_ID}:q-19:1`, verdict: "wrong" },
    ] })
    await render()
    expect(q("g1e-causes-wrong")?.textContent).toBe("Review 1 incorrect answer")
    await click("g1e-causes-wrong")
    expectCohort("Wrong in this run", ["q-07"])
    expect(q("g1e-q-row")?.textContent).toContain("You marked Right · This run: Wrong")
    expect(q("g1e-q-chip-wrong")?.textContent).toContain("Wrong after your review")
    await removeCohort("Wrong in this run")
    await click("g1e-q-chip-wrong")
    expect(q("g1e-q-chip-wrong")?.getAttribute("aria-pressed")).toBe("true")
    expect(rowIds()).toEqual(["q-19"])
    expect(q("g1e-q-row")?.textContent).toContain("You marked Wrong · This run: Calculation matched")
  })

  it("wi_m2_14 a measure row opens Questions on its failed questions (AC-WI-M2-14.3)", async () => {
    await render()
    await openOtherChecks()
    await click("g1e-answers-source-quality-open")
    expectCohort("Source quality", ["q-net-revenue-last-q"])
  })

  it("wi_m2_14 a cause opens Questions on its questions (AC-WI-M2-14.3)", async () => {
    await render()
    const row = host.querySelector("[data-testid='g1e-causes-row']") as HTMLButtonElement
    expect(row.getAttribute("data-category")).toBe("conflicting_definitions")
    await act(async () => row.click())
    await settleLazyTabs()
    expectCohort("Conflicting definitions", ["q-net-revenue-last-q"])
    expect((q("g1e-q-filter-cause") as HTMLSelectElement).value).toBe("")
    expect(tab("overview").getAttribute("aria-selected")).toBe("false")
  })

  it("wi_m2_14 resetting within a measure keeps its questions; removing the measure shows every question again", async () => {
    await render()
    await openOtherChecks()
    await click("g1e-answers-fix-confidence-open")
    expectCohort("Fix confidence", ["q-churn-last-month"])
    await click("g1e-q-chip-wrong")
    expect(rowIds()).toEqual([])
    expect(q("g1e-q-shown")?.textContent).toBe("0 of 1 shown")
    expect(q("g1e-q-clear")?.textContent).toBe("Reset within selection")
    await click("g1e-q-clear")
    expectCohort("Fix confidence", ["q-churn-last-month"])
    await removeCohort("Fix confidence")
    expect(rowIds()).toHaveLength(M2_QUESTIONS.length)
    expect(q("g1e-q-pill")).toBeNull()
  })

  it("judge1 an older reply's uncalibrated count changes nothing and shows no line (api 1.195)", async () => {
    api.getGenieOneEvalRunScorecard.mockResolvedValue({ built: true, data: scorecard({ uncalibrated_questions: 3 }) })
    await render()
    expect(q("g1e-headline-pct")?.textContent).toBe("95%")
    expect(q("g1e-headline-count")?.textContent).toBe("40 of 42 right")
    expect(q("g1e-answers-uncalibrated")).toBeNull()
  })

  it("judge1 one or none: no uncalibrated line either way (api 1.195)", async () => {
    api.getGenieOneEvalRunScorecard.mockResolvedValueOnce({ built: true, data: scorecard({ uncalibrated_questions: 1 }) })
    await render()
    expect(q("g1e-answers-uncalibrated")).toBeNull()  // JUDGE-1 (api 1.195): never the uncalibrated line
    await act(async () => root.unmount())
    root = createRoot(host)
    api.getGenieOneEvalRunScorecard.mockResolvedValueOnce({ built: true, data: scorecard({ uncalibrated_questions: 0 }) })
    await render()
    expect(q("g1e-answers-uncalibrated")).toBeNull()
    expect(q("g1e-answers-ai-value")).toBeNull()  // Never a hardcoded "uncalibrated"
  })
})

describe("wi_m2_14 Run detail states (WI-M2-14, AC-06, AC-07, ux-spec Run detail)", () => {
  it("wi_m2_14 loading shows a header skeleton and the Summary's skeleton", async () => {
    api.getGenieOneEvalRun.mockReturnValue(new Promise(() => {}))
    await render()
    expect(q("g1e-detail")?.getAttribute("data-state")).toBe("loading")
    expect(q("g1e-summary-loading")).not.toBeNull()
    expect(q("g1e-headline-pct")).toBeNull()
  })

  it("wi_m2_14 while the scorecard loads, the headline shows and Answer quality shows a skeleton", async () => {
    api.getGenieOneEvalRunScorecard.mockReturnValue(new Promise(() => {}))
    await render()
    expect(q("g1e-headline-pct")?.textContent).toBe("95%")
    expect(visiblePanel()?.querySelector("[data-testid='g1e-answers-loading']")).not.toBeNull()
  })

  it("wi_m2_14 running: every tab is disabled with Results appear when grading finishes, and no scorecard is asked for (AC-WI-M2-14.5)", async () => {
    vi.useFakeTimers()
    api.getGenieOneEvalRun.mockResolvedValue(RUNNING)
    api.getGenieOneEvalRunProgress.mockResolvedValue(runProgress())
    await render()
    for (const id of ["overview", "questions", "recommendations", "report"] as const) {
      expect(tab(id).disabled, id).toBe(true)
      expect(tab(id).title, id).toBe("Results appear when grading finishes")
    }
    expect(visiblePanel()?.textContent).toBe("Results appear when grading finishes")
    expect(api.getGenieOneEvalRunScorecard).not.toHaveBeenCalled()
  })

  it("wi_m2_14 running, with the route on Questions: that panel says Results appear when grading finishes too (AC-WI-M2-14.5)", async () => {
    vi.useFakeTimers()
    api.getGenieOneEvalRun.mockResolvedValue(RUNNING)
    api.getGenieOneEvalRunProgress.mockResolvedValue(runProgress())
    await render("questions")
    expect(visiblePanel()?.id).toBe("g1e-detail-panel-questions")
    expect(visiblePanel()?.textContent).toBe("Results appear when grading finishes")
  })

  it("wi_m2_14 partial: the amber banner above the tabs, and the headline still renders, tagged partial (AC-WI-M2-14.5)", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({ questions: M2_QUESTIONS, asks_failed: 2 }, { status: "partial", headline: { ...HEADLINE, partial: true } }))
    api.getGenieOneEvalRunScorecard.mockResolvedValue({ built: true, data: scorecard({ status: "partial" }) })
    await render()
    const banner = q("g1e-detail-partial")!
    const tabs = host.querySelector("[role='tablist']")!
    expect(banner.compareDocumentPosition(tabs) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
    expect(q("g1e-headline-count")?.textContent).toBe("40 of 42 right")
    expect(q("g1e-partial-tag")?.textContent).toMatch(/^partial/)
  })

  it("wi_ux2_04 a retest names its limited scope, draws no arrow, and can't be made the baseline", async () => {
    const retest = runDetail({ questions: M2_QUESTIONS, asks_failed: 0 }, {
      status: "succeeded", headline: HEADLINE, retest_of: ["rec-1", "rec-2"],
      baseline: { run_id: "r-base", chosen_by: "person", set_by: null, set_at: null },
      vs_baseline: { with_run_id: "r-base", comparable: true, reason: null, versions_differ: false, shared_questions: 42, evaluable_in_both: 42, improved: 2, regressed: 0, unchanged: 40, delta_pts: 5 },
    })
    const baseline = { headline: { ...HEADLINE, right: 38, value: 38 / 42 } }
    expect(arrowPoints({ ...retest.run, retest_of: null }, baseline)).toBe(5)
    expect(arrowPoints(retest.run, baseline)).toBeNull()
    api.getGenieOneEvalRun.mockResolvedValue(retest)
    await render()
    expect(q("g1e-summary-retest")?.textContent).toBe("Retest of 2 fixes: this checks selected questions, not the full benchmark.")
    expect(q("g1e-headline")).toBeNull()
    expect(q("g1e-headline-arrow")).toBeNull()
    expect(host.textContent).not.toContain("Set as baseline")
  })

  it("wi_ux2_08 a full run that isn't the baseline offers Set as baseline", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({ questions: M2_QUESTIONS, asks_failed: 0 }, {
      status: "succeeded", headline: HEADLINE, baseline: { run_id: "r-base", chosen_by: "person", set_by: null, set_at: null },
    }))
    await render()
    expect(q("g1e-summary-retest")).toBeNull()
    expect(host.textContent).toContain("Set as baseline")
  })

  // api 1.21 headline() is null unless the run succeeded or is partial, so a failed run never shows one.
  it("wi_m2_14 failed: the error card heads the screen above the tabs, and no headline (AC-WI-M2-14.5)", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({ questions: M2_QUESTIONS, asks_failed: 0, error: "grade failed: timeout" }, { status: "failed", headline: null }))
    await render()
    const card = q("g1e-detail-failed")!
    expect(card.textContent).not.toContain("timeout")
    expect(q("g1e-stop-title")?.textContent).toBe("Stopped at 6 of 10 asks: an unexpected error.")
    expect(card.compareDocumentPosition(host.querySelector("[role='tablist']")!) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
    expect(q("g1e-headline")).toBeNull()
  })

  it("wi_m2_14 failed with nothing published: No results were published for this run.", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({ questions: [], asks_failed: 0, error: "prepare failed" }, { status: "failed" }))
    await render()
    expect(q("g1e-summary-none")?.textContent).toBe("No results were published for this run.")
    expect(q("g1e-headline")).toBeNull()
    expect(api.getGenieOneEvalRunScorecard).not.toHaveBeenCalled()
  })

  // prepare writes the run's questions before it clears history, so a run
  // that stopped clearing has question rows with nothing asked. It published nothing: never "under Questions".
  it("h1 failed before asking, with its questions snapshotted but none asked: No results were published, no Open Questions", async () => {
    const unasked = M2_QUESTIONS.map((question) => ({ ...question, outcome: "not_evaluable" as const, repeats: [], checks: [], repeats_errored: 0 }))
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({ questions: unasked, asks_failed: 0, error: "prepare: genie_one_history delete_failed" }, { status: "failed" }))
    await render()
    expect(q("g1e-summary-none")?.textContent).toBe("No results were published for this run.")
    expect(q("g1e-summary-open-questions")).toBeNull()
  })

  it("wi_m2_14 failed with question results but no headline: the error card, never No results were published (review r1 P2)", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({ questions: M2_QUESTIONS, asks_failed: 0, error: "publish failed" }, { status: "failed" }))
    await render()
    expect(q("g1e-detail-failed")?.textContent).not.toContain("publish failed")
    expect(q("g1e-stop-title")?.textContent).toBe("Stopped at 6 of 10 asks: an unexpected error.")
    expect(host.textContent).not.toContain("No results were published for this run.")
    await click("g1e-summary-open-questions")
    expect(rowIds()).toHaveLength(M2_QUESTIONS.length)
  })

  it("wi_m2_14 progress ends, then the results fetch fails: Summary shows the load error with Try again, and the retry shows the headline (review r1 P1)", async () => {
    vi.useFakeTimers()
    api.getGenieOneEvalRun
      .mockResolvedValueOnce(RUNNING)
      .mockRejectedValueOnce(new ApiError("Request timed out. Please try again.", 408))
      .mockResolvedValue(FINISHED)
    api.getGenieOneEvalRunProgress.mockResolvedValue(runProgress({ status: "succeeded", phase: "publish" }))
    await render()
    expect(api.getGenieOneEvalRun).toHaveBeenCalledTimes(2)
    expect(tab("overview").getAttribute("aria-selected")).toBe("true")
    expect(q("g1e-detail-load-error")?.textContent).toContain("Couldn't load this run.")
    await click("g1e-detail-retry")
    expect(api.getGenieOneEvalRun).toHaveBeenCalledTimes(3)
    expect(q("g1e-detail-load-error")).toBeNull()
    expect(q("g1e-headline-pct")?.textContent).toBe("95%")
  })

  it("wi_m2_14 a finished run whose scorecard isn't ready: Answer quality says Results appear when grading finishes", async () => {
    api.getGenieOneEvalRunScorecard.mockResolvedValue({ built: true, data: scorecard({ ready: false, measures: [], misses_by_layer: [] }) })
    await render()
    expect(q("g1e-answers-pending")?.textContent).toBe("Results appear when grading finishes")
    expect(q("g1e-answers-ai")).toBeNull()
    expect(q("g1e-not-measured")).toBeNull()
  })

  it("wi_m2_14 a scorecard route that answers 501 says not built, and the Questions tab still shows the table (AC-07)", async () => {
    api.getGenieOneEvalRunScorecard.mockResolvedValue({ built: false, detail: "Not built yet" })
    const onTabChange = await render()
    expect(q("g1e-answers-not-built")?.textContent).toBe("The scorecard isn't in this version yet.")
    expect(q("g1e-headline-pct")?.textContent).toBe("95%")
    await click("g1e-detail-tab-questions")
    expect(onTabChange).toHaveBeenCalledWith("questions")
    expect(rowIds()).toHaveLength(M2_QUESTIONS.length)
  })

  it("wi_m2_14 a failed scorecard fetch offers Try again, and the retry shows the measures (AC-07)", async () => {
    api.getGenieOneEvalRunScorecard
      .mockRejectedValueOnce(new ApiError("Not found", 404))
      .mockResolvedValue({ built: true, data: SCORECARD_EXAMPLE })
    await render()
    expect(q("g1e-answers-error")?.textContent).toContain("Couldn't load the scorecard.")
    await click("g1e-answers-retry")
    expect(api.getGenieOneEvalRunScorecard).toHaveBeenCalledTimes(2)
    expect(q("g1e-answers-source-quality")).not.toBeNull()
  })

  it("wi_m2_14 a 502 from the scorecard shows the shared Upstream state (AC-07)", async () => {
    api.getGenieOneEvalRunScorecard.mockRejectedValue(new ApiError("Databricks API error", 502))
    await render()
    expect(q("g1e-answers-upstream")).not.toBeNull()
    expect(q("g1e-answers-error")).toBeNull()
  })

  it("wi_m2_14 a failed run fetch shows the load error with Try again, and the retry opens the tabs", async () => {
    api.getGenieOneEvalRun.mockRejectedValueOnce(new ApiError("Request timed out", 504))
    await render("questions")
    expect(q("g1e-detail-load-error")?.textContent).toContain("Couldn't load this run.")
    await click("g1e-detail-retry")
    expect(rowIds()).toHaveLength(M2_QUESTIONS.length)
  })
})
