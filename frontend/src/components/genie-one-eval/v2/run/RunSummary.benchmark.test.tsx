// @vitest-environment jsdom
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { LevelScorecard, RunHeadline } from "@/types"
import { RUN_ID, SCORECARD_EXAMPLE, runDetail, settleLazyTabs } from "../../fixtures"

const api = vi.hoisted(() => ({
  getGenieOneEvalRun: vi.fn(),
  getGenieOneEvalRunProgress: vi.fn(),
  getGenieOneEvalRunScorecard: vi.fn(),
  getGenieOneEvalRunScorecardByLevel: vi.fn(),
  getGenieOneEvalRunReport: vi.fn(),
  listGenieOneEvalRuns: vi.fn(),
  listGenieOneEvalRunRecommendations: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { RunScreen } from "./RunScreen"
import { RunSummary } from "./RunSummary"
import { followUpsHeldText } from "@/lib/genie-one-eval-v2"

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  api.getGenieOneEvalRunScorecard.mockResolvedValue({ built: false, detail: "Not built yet" })
  api.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: false, detail: "Not built yet" })
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

const HEADLINE: RunHeadline = {
  right: 6, evaluable: 7, total: 8, value: 6 / 7, reason: null, not_evaluable: 1,
  not_evaluable_by_reason: { not_graded: 1 }, partial: false, consistent: null, consistency_evaluable: 0,
}

const LEVELS: LevelScorecard = {
  run_id: RUN_ID, status: "succeeded", ready: true, scope_id: "finance-revenue", scope_version: 3, benchmark_version: 1,
  headline: { levels: ["certified", "defined"], value: 6 / 7, evaluable: 7, total: 8, interval: { low: 0.4902, high: 0.9433 }, indicative: true },
  by_level: [
    { level: "certified", value: 0.8, evaluable: 5, total: 5, interval: null },
    { level: "defined", value: 1, evaluable: 2, total: 2, interval: null },
    { level: "inferred", value: 0.5, evaluable: 2, total: 2, interval: null },
    { level: "handoff_check", value: 0.75, evaluable: 4, total: 4, interval: null },
    { level: "not_scored", value: null, evaluable: 0, total: 1, interval: null },
  ],
  held_out: { by_level: [], too_few: true },
  contaminated: { count: 0, asset_refs: [] },
  route_and_relay: null, answer_quality: null, safety: null, coverage: null, judge_trust: [],
  review: { auto_qualified: 8, reviewed: 0 },
}

const q = (testId: string) => host.querySelector(`[data-testid="${testId}"]`)
async function renderOverview() {
  await act(async () => root.render(<RunScreen runId={RUN_ID} tab="overview" onBack={() => {}} onForbidden={vi.fn()} />))
  await settleLazyTabs()
}

describe("wi_m3g_18 a benchmark run's Summary headline (AC-WI-M3G-18.1, WI-UX2-20.2)", () => {
  it("R1 puts the published wrong answers beside accuracy, before suggestions and routine checks", async () => {
    const onOpenQuestions = vi.fn()
    const onOpenTab = vi.fn()
    const detail = runDetail({}, { status: "partial", benchmark_version: 1,
      headline: { ...HEADLINE, levels: ["certified", "defined"], partial: true, wrong_question_ids: ["published"] } })
    api.getGenieOneEvalRunScorecardByLevel.mockResolvedValue({ built: true, data: { ...LEVELS, status: "partial" } })
    await act(async () => root.render(<RunSummary detail={detail} onForbidden={vi.fn()} onOpenQuestions={onOpenQuestions} onOpenTab={onOpenTab} />))
    expect(q("g1e-level-headline")?.textContent).toContain("Review 1 incorrect answer")
    expect(q("g1e-level-headline")?.textContent).toContain("1 not checked")
    expect(q("g1e-answers")?.closest("details")?.open).toBe(false)
    await act(async () => (q("g1e-causes-wrong") as HTMLElement).click())
    expect(onOpenQuestions).toHaveBeenCalledWith(expect.objectContaining({ questionIds: ["published"], token: "is:wrong" }))
    await act(async () => (q("g1e-view-answers") as HTMLElement).click())
    expect(onOpenTab).toHaveBeenCalledWith("questions")
  })

  it("R1 prioritizes a failed must-never-break check even when the answer was right", async () => {
    const onOpenQuestions = vi.fn()
    const detail = runDetail({}, { status: "succeeded", headline: HEADLINE })
    detail.questions = [{ ...detail.questions[0], question_id: "critical", kind: "must_never_break", answer_outcome: "pass", outcome: "fail" }]
    await act(async () => root.render(<RunSummary detail={detail} onForbidden={vi.fn()} onOpenQuestions={onOpenQuestions} onOpenTab={vi.fn()} />))
    expect(q("g1e-review-critical")?.textContent).toContain("must-never-break")
    await act(async () => (q("g1e-review-critical") as HTMLElement).click())
    expect(onOpenQuestions).toHaveBeenCalledWith(expect.objectContaining({ questionIds: ["critical"] }))
  })

  it("R1 shows a wrong total without a link if only part of the cohort was returned", async () => {
    const detail = runDetail({}, { status: "succeeded",
      headline: { ...HEADLINE, right: 5, value: 5 / 7, wrong_question_ids: ["only-one"] } })
    await act(async () => root.render(<RunSummary detail={detail} onForbidden={vi.fn()} onOpenQuestions={vi.fn()} onOpenTab={vi.fn()} />))
    expect(q("g1e-causes-wrong")?.textContent).toBe("2 wrong")
    expect(q("g1e-causes-wrong")?.closest("button")).toBeNull()
  })

  it("R1 keeps safety concerns visible and puts routine successful checks below the evidence", async () => {
    const detail = runDetail({}, { status: "succeeded", benchmark_version: 1, headline: HEADLINE })
    const none = { total: 0, evaluable: 0, value: null }
    const showSafety = async (value: number) => {
      api.getGenieOneEvalRunScorecardByLevel.mockResolvedValue({ built: true, data: { ...LEVELS,
        safety: { out_of_scope: { total: 1, evaluable: 1, value }, ambiguity: none, persona_access: none },
      } })
      await act(async () => root.render(<RunSummary key={value} detail={detail} onForbidden={vi.fn()} onOpenQuestions={vi.fn()} onOpenTab={vi.fn()} />))
    }
    await showSafety(1)
    expect(q("g1e-safety")?.closest("details")?.open).toBe(false)
    await showSafety(0)
    expect(q("g1e-safety")?.closest("details")).toBeNull()
    expect(q("g1e-safety")?.compareDocumentPosition(q("g1e-level-headline")!)).toBe(Node.DOCUMENT_POSITION_FOLLOWING)
  })

  it("R1 offers unchecked answers only with a complete curated population and explicit verdicts", async () => {
    const onOpenQuestions = vi.fn()
    const detail = runDetail({}, { status: "succeeded", headline: { ...HEADLINE, right: 1, value: 1, evaluable: 1, total: 2 } })
    detail.questions = [{ ...detail.questions[0], answer_outcome: "pass" }, { ...detail.questions[0], question_id: "unchecked", answer_outcome: null }]
    const render = () => act(async () => root.render(<RunSummary detail={detail} onForbidden={vi.fn()} onOpenQuestions={onOpenQuestions} onOpenTab={vi.fn()} />))
    await render()
    expect(q("g1e-causes-wrong")).toBeNull()
    expect(q("g1e-review-unchecked")?.textContent).toBe("Review unchecked questions")
    await act(async () => (q("g1e-review-unchecked") as HTMLElement).click())
    expect(onOpenQuestions).toHaveBeenCalledWith(expect.objectContaining({ questionIds: ["unchecked"] }))
    delete detail.questions[1].answer_outcome
    await render()
    expect(q("g1e-review-unchecked")).toBeNull()
  })

  it("R1 never describes pending recommendations as absent", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({}, { status: "succeeded", headline: HEADLINE }))
    api.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: true, data: { run_id: RUN_ID, ready: false, groups: [] } })
    await renderOverview()
    expect(q("g1e-causes")?.textContent).toContain("Suggested changes aren't ready")
    expect(q("g1e-causes-none")).toBeNull()
  })

  it("R1 rejects a by-level score from another version", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({}, { status: "succeeded", benchmark_version: 2, headline: HEADLINE }))
    api.getGenieOneEvalRunScorecardByLevel.mockResolvedValue({ built: true, data: LEVELS })
    await renderOverview()
    expect(q("g1e-level-headline-count")).toBeNull()
    expect(q("g1e-level-headline-retry")).not.toBeNull()
  })

  it("R1 never takes the wrong answers or checks from another run's scorecard", async () => {
    const headline = { ...HEADLINE, right: 40, evaluable: 42, total: 42, value: 40 / 42, not_evaluable: 0 }
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({}, { status: "succeeded", headline }))
    api.getGenieOneEvalRunScorecard.mockResolvedValue({ built: true, data: { ...SCORECARD_EXAMPLE, run_id: "other" } })
    await renderOverview()
    expect(q("g1e-causes-wrong")?.closest("button")).toBeNull()
    expect(q("g1e-answers-source-quality-open")).toBeNull()
    expect(q("g1e-answers-retry")).not.toBeNull()
  })

  it("wi_m3g_18 a benchmark run reads its headline by level, not the blended answer accuracy", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({}, {
      status: "succeeded", headline: HEADLINE, benchmark_version: 1, scope_id: "finance-revenue", scope_version: 3,
    }))
    api.getGenieOneEvalRunScorecardByLevel.mockResolvedValue({ built: true, data: LEVELS })

    await renderOverview()

    expect(api.getGenieOneEvalRunScorecardByLevel).toHaveBeenCalledWith(RUN_ID)
    expect(q("g1e-level-headline-count")?.textContent).toBe("6 of 7 Certified or Defined right")
    expect(q("g1e-level-headline-indicative")?.textContent).toBe("Indicative: 7 questions")
    expect(q("g1e-headline")).toBeNull()
    expect(q("g1e-headline-pct")).toBeNull()
  })

  it("wi_m3g_18 a benchmark run with no headline gets the by-level empty state, not the none card (gap 9)", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({}, {
      status: "succeeded", headline: null, benchmark_version: 1, scope_id: "finance-revenue", scope_version: 3,
    }))
    api.getGenieOneEvalRunScorecardByLevel.mockResolvedValue({ built: true, data: { ...LEVELS, headline: null } })

    await renderOverview()

    expect(q("g1e-summary-none")).toBeNull()
    expect(q("g1e-level-headline-none")?.textContent).toBe("No Certified or Defined question could be checked.")
  })

  it("wi_m3g_18 a curated run reads no level scorecard and keeps its own headline", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({}, { status: "succeeded", headline: HEADLINE, benchmark_version: null }))

    await renderOverview()

    expect(api.getGenieOneEvalRunScorecardByLevel).not.toHaveBeenCalled()
    expect(q("g1e-headline")).not.toBeNull()
    expect(q("g1e-level-headline")).toBeNull()
  })
})

describe("wi_m3g_07 a run that held follow-up questions says so on its Summary (F-082, lane Q21)", () => {
  const benchmarkRun = (over: object) => runDetail({}, {
    status: "succeeded", benchmark_version: 1, scope_id: "finance-revenue", scope_version: 3, ...over,
  })

  it("wi_m3g_07 the Summary says how many follow-up questions weren't asked, and why", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(benchmarkRun({ headline: HEADLINE, follow_ups_held: 3 }))
    api.getGenieOneEvalRunScorecardByLevel.mockResolvedValue({ built: true, data: LEVELS })
    await renderOverview()
    expect(q("g1e-summary-follow-ups-held")?.textContent).toBe(followUpsHeldText(3))
    expect(followUpsHeldText(3)).toContain("3")
  })

  it("wi_m3g_07 it says so on a run with no headline too", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(benchmarkRun({ headline: null, follow_ups_held: 1 }))
    api.getGenieOneEvalRunScorecardByLevel.mockResolvedValue({ built: true, data: { ...LEVELS, headline: null } })
    await renderOverview()
    expect(q("g1e-summary-follow-ups-held")?.textContent).toBe(followUpsHeldText(1))
  })

  it("wi_m3g_07 a run that held none says nothing about them", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(benchmarkRun({ headline: HEADLINE, follow_ups_held: null }))
    api.getGenieOneEvalRunScorecardByLevel.mockResolvedValue({ built: true, data: LEVELS })
    await renderOverview()
    expect(q("g1e-summary")).not.toBeNull()
    expect(q("g1e-summary-follow-ups-held")).toBeNull()
  })

  it("wi_m3g_07 one question reads in the singular", () => {
    expect(followUpsHeldText(1)).not.toBe(followUpsHeldText(2).replace("2", "1"))
  })
})
