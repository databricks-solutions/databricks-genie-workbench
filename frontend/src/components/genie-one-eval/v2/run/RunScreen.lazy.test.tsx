// @vitest-environment jsdom
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { M2_QUESTIONS, RUN_ID, SCORECARD_EXAMPLE, runDetail, runProgress, settleLazyTabs } from "../../fixtures"

// Which tab-body modules have been imported. A vi.mock factory runs when its
// module is first imported, so it records the moment Run detail asks for it.
const loaded = vi.hoisted(() => ({ overview: false, questions: false }))
vi.mock("./RunSummary", async (importOriginal) => {
  loaded.overview = true
  return await importOriginal()
})
// The Questions tab's body is the v2 table.
vi.mock("../questions/QuestionsTable", async (importOriginal) => {
  loaded.questions = true
  return await importOriginal()
})

const api = vi.hoisted(() => ({
  getGenieOneEvalRun: vi.fn(),
  getGenieOneEvalRunProgress: vi.fn(),
  getGenieOneEvalRunScorecard: vi.fn(),
  listGenieOneEvalRunRecommendations: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { RunScreen } from "./RunScreen"

const HEADLINE = {
  right: 3, evaluable: 4, total: 4, value: 0.75, reason: null, not_evaluable: 0,
  not_evaluable_by_reason: {}, partial: false, consistent: null, consistency_evaluable: 0,
} as const

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
  vi.useRealTimers()
})

// The cases run in order: each asserts what has been loaded so far.
describe("wi_m2_14 tab bodies load lazily (ux-spec Tabs, review r1 P2)", () => {
  it("wi_m2_14 importing Run detail, and showing a running run, loads no tab body", async () => {
    expect(loaded).toEqual({ overview: false, questions: false })
    vi.useFakeTimers()
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({ questions: [], asks_failed: 0 }, { status: "running", phase: "ask", finished_at: null }))
    api.getGenieOneEvalRunProgress.mockResolvedValue(runProgress())
    await act(async () => root.render(<RunScreen runId={RUN_ID} onBack={() => {}} onForbidden={() => {}} />))
    expect(host.querySelector("[data-testid='g1e-detail-results-pending']")).not.toBeNull()
    expect(loaded).toEqual({ overview: false, questions: false })
  })

  // 15 s, not 5 s: this test is the first import of both tab bodies in this file (the `loaded` flags are set on that
  // import, so they can't be warmed in a hook). The cold transform and load of the two bodies is several seconds under load.
  it("wi_m2_14 a finished run loads Summary's body on open, and Questions' only when that tab opens", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({ questions: M2_QUESTIONS, asks_failed: 0 }, { status: "succeeded", headline: HEADLINE }))
    api.getGenieOneEvalRunScorecard.mockResolvedValue({ built: true, data: SCORECARD_EXAMPLE })
    api.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: false, detail: "Not built yet" })
    await act(async () => root.render(<RunScreen runId={RUN_ID} onBack={() => {}} onForbidden={() => {}} />))
    // Settle Summary only: settleLazyTabs would import QuestionsTable itself.
    for (let i = 0; i < 3; i++) await act(async () => { await import("./RunSummary") })
    expect(host.querySelector("[data-testid='g1e-headline-pct']")?.textContent).toBe("75%")
    expect(loaded).toEqual({ overview: true, questions: false })
    await act(async () => (host.querySelector("[data-testid='g1e-detail-tab-questions']") as HTMLButtonElement).click())
    await settleLazyTabs()
    expect(loaded.questions).toBe(true)
    expect(host.querySelectorAll("[data-testid='g1e-q-row']")).toHaveLength(M2_QUESTIONS.length)
  }, 15_000)
})
