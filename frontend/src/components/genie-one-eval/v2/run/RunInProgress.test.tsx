// @vitest-environment jsdom
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { ApiError } from "@/lib/api"
import type { PhaseStatus, RunProgress } from "@/types"
import { RUN_ID, runDetail, runProgress, settleLazyTabs } from "../../fixtures"
import { resetMeForTests } from "../shell/useMe"

const api = vi.hoisted(() => ({
  getGenieOneEvalRun: vi.fn(),
  getGenieOneEvalRunProgress: vi.fn(),
  cancelGenieOneEvalRun: vi.fn(),
  getCurrentUser: vi.fn(),
  getGenieOneEvalRunScorecard: vi.fn(),
  listGenieOneEvalRunRecommendations: vi.fn(),
  listGenieOneEvalRuns: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { RunScreen } from "./RunScreen"

const ME = "dana@example.com"
const STARTED = "2026-11-06T14:02:00Z"
const T0 = Date.parse(STARTED)
const at = (s: number) => new Date(T0 + s * 1000).toISOString()
const phase = (name: PhaseStatus["name"], status: PhaseStatus["status"], from: number | null = null): PhaseStatus =>
  ({ name, status, started_at: from == null ? null : at(from), finished_at: null })

const RUNNING = runDetail({ questions: [], asks_failed: 0, error: null }, { status: "running", phase: "ask", finished_at: null, started_at: STARTED, triggered_by: ME, repeats: 2 })
const asking = (over: Partial<RunProgress> = {}): RunProgress => runProgress({
  phases: [{ ...phase("prepare", "succeeded", 0), finished_at: at(40) }, phase("ask", "running", 40), phase("grade", "pending"), phase("publish", "pending")],
  questions_total: 60, asks_total: 120, asks_done: 38, asks_failed: 2, graded: 0,
  history: { status: "cleared", reason: null, deleted: 18 },
  recent: [
    { question_id: "q1", question: "What was net revenue by region last quarter?", repeat: 1, status: "completed", latency_ms: 14_000, asked_at: at(380), graded: false },
    { question_id: "q2", question: "How did margin change quarter over quarter?", repeat: 2, status: "failed", latency_ms: null, asked_at: at(370), graded: false },
  ],
  ...over,
})

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  resetMeForTests()
  vi.useFakeTimers({ shouldAdvanceTime: false })
  vi.setSystemTime(T0 + 400_000)
  api.getCurrentUser.mockResolvedValue({ email: ME })
  api.getGenieOneEvalRunScorecard.mockResolvedValue({ built: false, detail: "Not built yet" })
  api.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: false, detail: "Not built yet" })
  api.listGenieOneEvalRuns.mockResolvedValue({ runs: [], next_page_token: null })
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
  vi.useRealTimers()
})

const q = (id: string) => host.querySelector(`[data-testid="${id}"]`)
const qa = (id: string) => [...host.querySelectorAll(`[data-testid="${id}"]`)]
async function render(onRunAgain = vi.fn()) {
  await act(async () => root.render(<RunScreen runId={RUN_ID} tab="overview" onBack={() => {}} onForbidden={vi.fn()} onRunAgain={onRunAgain} />))
  await settleLazyTabs()
  return onRunAgain
}
async function advance(ms: number) {
  await act(async () => { await vi.advanceTimersByTimeAsync(ms) })
  await settleLazyTabs()
}

describe("wi_ux2_09 Run in progress (AC-WI-UX2-09.1, 09.2)", () => {
  it("wi_ux2_09 five stages with their notes, the asks in one unit, the time left, started by you", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(RUNNING)
    api.getGenieOneEvalRunProgress.mockResolvedValue(asking())
    await render()
    expect(qa("g1e-stage-prepare").length + qa("g1e-stage-clear_history").length + qa("g1e-stage-ask").length + qa("g1e-stage-grade").length + qa("g1e-stage-report").length).toBe(5)
    expect(q("g1e-stage-clear_history-note")?.textContent).toBe("deleted 18 old chats")
    expect(q("g1e-progress-heading")?.textContent).toBe("Asking Genie One")
    expect(q("g1e-progress-elapsed")?.textContent).toBe("6 min elapsed")
    expect(q("g1e-progress-asks")?.textContent).toBe("38 of 120 asks")
    expect(q("g1e-progress-left")?.textContent).toBe("about 13 min left")
    expect(q("g1e-progress-counts")?.textContent).toBe("✓ 36 answered · ✕ 2 failed")
    expect(q("g1e-detail-sub")?.textContent).toContain("started by you")
    expect(q("g1e-progress-leave")?.textContent).toBe("You can leave this page. The run keeps going, and the scope's Home card shows its progress.")
  })

  it("wi_ux2_09 the time left is hidden until 10 asks finish", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(RUNNING)
    api.getGenieOneEvalRunProgress.mockResolvedValue(asking({ asks_done: 9, asks_failed: 0 }))
    await render()
    expect(q("g1e-progress-asks")?.textContent).toBe("9 of 120 asks")
    expect(q("g1e-progress-left")).toBeNull()
  })

  it("wi_ux2_09 the live list: answered and failed with their repeat, graded ticks, never a verdict", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(RUNNING)
    const graded = asking().recent!.map((a) => ({ ...a, graded: true }))
    api.getGenieOneEvalRunProgress.mockResolvedValue(asking())
    await render()
    expect(qa("g1e-progress-ask").map((r) => r.textContent)).toEqual([
      "✓ What was net revenue by region last quarter?answered · 14 s · repeat 1",
      "✕ How did margin change quarter over quarter?failed · repeat 2",
    ])
    api.getGenieOneEvalRunProgress.mockResolvedValue(asking({ recent: graded }))
    await advance(5_000)
    expect(qa("g1e-progress-ask").map((r) => r.getAttribute("data-graded"))).toEqual(["true", "true"])
    expect(q("g1e-progress-recent")?.textContent).not.toMatch(/right|wrong|pass\b|correct/i)
  })
})

describe("wi_ux2_09 the run states (AC-WI-UX2-09.3)", () => {
  it("wi_ux2_09 waiting to start: no bar yet", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({ questions: [], asks_failed: 0 }, { status: "queued", phase: null, finished_at: null, started_at: STARTED }))
    api.getGenieOneEvalRunProgress.mockResolvedValue(runProgress({ status: "queued", phase: null, asks_done: 0, asks_failed: 0, phases: [phase("prepare", "pending"), phase("ask", "pending"), phase("grade", "pending"), phase("publish", "pending")] }))
    await render()
    expect(q("g1e-progress-waiting")?.textContent).toBe("Waiting for the job to start (usually under a minute)")
    expect(q("g1e-progress-asks")).toBeNull()
  })

  it("wi_ux2_09 grading: the stepper at Grade, questions checked, graded ticks", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(RUNNING)
    api.getGenieOneEvalRunProgress.mockResolvedValue(asking({
      phase: "grade",
      phases: [phase("prepare", "succeeded", 0), phase("ask", "succeeded", 40), phase("grade", "running", 280), phase("publish", "pending")],
      asks_done: 120, graded: 20,
    }))
    await render()
    expect(q("g1e-stage-grade")?.getAttribute("data-state")).toBe("current")
    // 20 graded in 120 s: 40 more is about 4 min.
    expect(q("g1e-progress-grading")?.textContent).toBe("Checking 60 questions · 20 graded · about 4 min left")
  })

  it("wi_ux2_09 coming back later: the page resumes at the current stage", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(RUNNING)
    api.getGenieOneEvalRunProgress.mockResolvedValue(asking({ phase: "publish", phases: [phase("prepare", "succeeded", 0), phase("ask", "succeeded", 40), phase("grade", "succeeded", 280), phase("publish", "running", 390)] }))
    await render()
    expect(["prepare", "clear_history", "ask", "grade", "report"].map((s) => q(`g1e-stage-${s}`)?.getAttribute("data-state")))
      .toEqual(["done", "done", "done", "done", "current"])
    expect(q("g1e-progress-heading")?.textContent).toBe("Writing the report")
  })

  it("wi_ux2_09 done: Run finished with the headline, then the page is the Run summary", async () => {
    const finished = runDetail({ asks_failed: 0 }, { status: "succeeded", finished_at: at(500), started_at: STARTED, headline: { right: 42, evaluable: 60, total: 60, value: 0.7, reason: null, not_evaluable: 0, not_evaluable_by_reason: {}, partial: false, consistent: null, consistency_evaluable: 0 } })
    api.getGenieOneEvalRun.mockResolvedValueOnce(RUNNING).mockResolvedValue(finished)
    api.getGenieOneEvalRunProgress.mockResolvedValueOnce(asking()).mockResolvedValue(asking({ status: "succeeded", phase: "publish" }))
    await render()
    await advance(5_000)
    expect(q("g1e-progress")).toBeNull()
    expect(q("g1e-run-done")?.textContent).toBe("Run finished · Answer accuracy 70%")
    expect(q("g1e-run-status")?.getAttribute("data-status")).toBe("succeeded")
  })

  it("wi_ux2_09 a run opened after it finished shows no Done line", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({ asks_failed: 0 }, { status: "succeeded" }))
    await render()
    expect(q("g1e-run-done")).toBeNull()
  })

  it("wi_ux2_09 clearing history failed: stopped before asking, the reason's text, Run again", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({ error: "prepare: genie_one_history preview_off", asks_failed: 0, questions: [] }, { status: "failed" }))
    api.getGenieOneEvalRunProgress.mockResolvedValue(asking({ status: "failed", asks_done: 0, history: { status: "not_cleared", reason: "preview_off", deleted: null } }))
    const runAgain = await render()
    expect(q("g1e-stop-title")?.textContent).toBe("Stopped before asking: couldn't delete the asking group's earlier chats. Nothing was asked, so nothing is wrong yet.")
    expect(q("g1e-detail-history-error")?.textContent).toContain("the Genie One API preview is off")
    await act(async () => (q("g1e-stop-run-again") as HTMLButtonElement).click())
    expect(runAgain).toHaveBeenCalledTimes(1)
  })
})

describe("wi_ux2_09 Cancel run (AC-WI-UX2-09.4)", () => {
  it("wi_ux2_09 cancels through the API, then reads Cancelled by you at n of total asks. Nothing was graded.", async () => {
    const cancelled = runDetail({ questions: [], asks_failed: 0, error: `cancel: ${ME}` }, { status: "cancelled", started_at: STARTED, triggered_by: ME })
    api.getGenieOneEvalRun.mockResolvedValueOnce(RUNNING).mockResolvedValue(cancelled)
    api.getGenieOneEvalRunProgress.mockResolvedValueOnce(asking()).mockResolvedValue(asking({ status: "cancelled" }))
    api.cancelGenieOneEvalRun.mockResolvedValue({ run_id: RUN_ID, status: "cancelled" })
    await render()
    await act(async () => (q("g1e-detail-cancel") as HTMLButtonElement).click())
    await settleLazyTabs()
    expect(api.cancelGenieOneEvalRun).toHaveBeenCalledWith(RUN_ID)
    const card = q("g1e-detail-cancelled")!
    expect(card.getAttribute("role")).toBe("status")
    expect(q("g1e-stop-title")?.textContent).toBe("Cancelled by you at 38 of 120 asks. Nothing was graded.")
    expect(q("g1e-stop-run-again")).toBeNull()
    expect(host.textContent).not.toContain("Results appear when grading finishes")
    expect(q("g1e-detail-cancel")).toBeNull()
  })

  it("wi_ux2_09 a refused cancel shows why and keeps the run going", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(RUNNING)
    api.getGenieOneEvalRunProgress.mockResolvedValue(asking())
    api.cancelGenieOneEvalRun.mockRejectedValue(new ApiError("This run's job hasn't started yet. Try again in a moment.", 409))
    await render()
    await act(async () => (q("g1e-detail-cancel") as HTMLButtonElement).click())
    expect(q("g1e-detail-cancel-error")?.textContent).toBe("This run's job hasn't started yet. Try again in a moment.")
    expect(q("g1e-progress")).not.toBeNull()
  })
})
