// @vitest-environment jsdom
// A run's question opened as a page (`?q=<id>&qpage=1`) is the question workspace, a route that can be linked
// to, with the run's questions beside it; the side panel stays the inset. Behaviour only. Synthetic data only.
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { ApiError } from "@/lib/api"
import type { EvalQuestionsRoute } from "@/lib/navigation"
import { questionDetail, runDetail, settleLazyTabs } from "../../fixtures"
import { FIXTURE_V2 as F } from "../fixtures-v2"

const api = vi.hoisted(() => ({
  getGenieOneEvalRun: vi.fn(),
  getGenieOneEvalRunProgress: vi.fn(),
  getGenieOneEvalRunScorecard: vi.fn(),
  getGenieOneEvalRunQuestion: vi.fn(),
  getGenieOneEvalRunReport: vi.fn(),
  listGenieOneEvalRunRecommendations: vi.fn(),
  listGenieOneEvalRuns: vi.fn(async () => []),
  listGenieOneEvalQuestionSets: vi.fn(async () => []),
  getGenieOneEvalRunChanges: vi.fn(),
  getGenieOneEvalVerdict: vi.fn(),
  listGenieOneEvalRunVerdicts: vi.fn(),
  recordGenieOneEvalVerdict: vi.fn(),
  getCurrentUser: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { RunScreen } from "./RunScreen"

const DETAIL = runDetail()
const [FIRST, SECOND] = DETAIL.questions.map((q) => q.question_id)
let host: HTMLDivElement
let root: Root

beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  vi.stubGlobal("localStorage", { getItem: () => null, setItem: () => {}, removeItem: () => {} })
  vi.stubGlobal("matchMedia", () => ({ matches: false, addEventListener: () => {}, removeEventListener: () => {} }))
  api.getGenieOneEvalRun.mockResolvedValue(DETAIL)
  api.getGenieOneEvalRunProgress.mockReturnValue(new Promise(() => {}))
  api.getGenieOneEvalRunScorecard.mockImplementation(async (id: string) => ({ built: true, data: F.scorecardOf(id) }))
  api.getGenieOneEvalRunQuestion.mockImplementation(async (run_id: string, question_id: string) => ({ built: true, data: questionDetail({ run_id, question_id }) }))
  api.getGenieOneEvalRunReport.mockImplementation(async (id: string) => ({ built: true, data: { run_id: id, status: "succeeded", report: "A report.", report_ref: null } }))
  api.listGenieOneEvalRunRecommendations.mockImplementation(async (id: string) => ({ built: true, data: F.recommendationsOf(id) }))
  api.getGenieOneEvalRunChanges.mockResolvedValue(F.changes)
  api.getGenieOneEvalVerdict.mockImplementation(async (ref: string) => ({ ref, verdict: null, assessment_id: null, trace_id: "t" }))
  api.listGenieOneEvalRunVerdicts.mockResolvedValue({ run_id: DETAIL.run.run_id, verdicts: [] })
  api.recordGenieOneEvalVerdict.mockImplementation(async (ref: string) => ({ ref, recorded: true, verdict: "wrong", trace_id: "t" }))
  api.getCurrentUser.mockResolvedValue({ email: "me@example.com" })
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})

afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
  vi.unstubAllGlobals()
})

const $ = (sel: string) => host.querySelector<HTMLElement>(sel)

async function open(route: EvalQuestionsRoute) {
  const onRoute = vi.fn()
  await act(async () => root.render(
    <RunScreen runId={DETAIL.run.run_id} tab="questions" onBack={() => {}} onForbidden={() => {}}
      questionsRoute={route} onQuestionsRouteChange={onRoute} />,
  ))
  await settleLazyTabs()
  for (let i = 0; i < 6; i++) await act(async () => { await import("../questions/RunQuestionWorkspace"); await new Promise((r) => setTimeout(r, 0)) })
  return onRoute
}

it("starts Fixes and retest reads during the lazy import, once for the selected run", async () => {
  const props = { runId: DETAIL.run.run_id, onBack: vi.fn(), onForbidden: vi.fn() }
  await act(async () => root.render(<RunScreen {...props} tab="questions" />))
  expect(api.listGenieOneEvalRunRecommendations).not.toHaveBeenCalled()
  act(() => root.render(<RunScreen {...props} tab="recommendations" />))
  const immediate = api.listGenieOneEvalRunRecommendations.mock.calls.slice()
  await settleLazyTabs()
  expect(immediate).toEqual([[props.runId, undefined, { includeReview: true }]])
  expect(api.listGenieOneEvalRunRecommendations).toHaveBeenCalledOnce()
  expect(api.listGenieOneEvalRuns).toHaveBeenCalledOnce()
  expect(api.listGenieOneEvalQuestionSets).toHaveBeenCalledOnce()
})

describe("question page dispatch", () => {
  const props = { runId: DETAIL.run.run_id, onBack: vi.fn(), onForbidden: vi.fn(), onQuestionsRouteChange: vi.fn() }
  const show = async (question?: string) => {
    await act(async () => root.render(<RunScreen {...props} tab="questions" questionsRoute={{ question, questionPage: !!question }} />))
    await settleLazyTabs()
  }

  it("starts the required GET on row activation before the lazy workspace mounts, once", async () => {
    await act(async () => root.render(<RunScreen runId={props.runId} tab="questions" onBack={props.onBack} onForbidden={props.onForbidden} />))
    await settleLazyTabs()
    expect(api.getGenieOneEvalRunQuestion).not.toHaveBeenCalled()
    act(() => $(`[data-question-id="${FIRST}"] [data-open]`)!.click())
    const callsBeforeImport = api.getGenieOneEvalRunQuestion.mock.calls.slice()
    const opening = [...host.querySelectorAll("[role='status']")].map((node) => node.textContent)
    await act(async () => { await import("../questions/RunQuestionWorkspace") })
    await settleLazyTabs()
    expect(callsBeforeImport).toEqual([[props.runId, FIRST]])
    expect(opening).toContain("Opening question…")
    expect($("[data-testid='g1e-ws-answers']")).not.toBeNull()
    expect(api.getGenieOneEvalRunQuestion).toHaveBeenCalledTimes(1)
  })

  it("never reuses the previous answer on A → B → A, ignores a stale denial and retries only the current question", async () => {
    await show(FIRST)
    let deny!: (error: Error) => void
    api.getGenieOneEvalRunQuestion.mockReturnValueOnce(new Promise((_, reject) => { deny = reject }))
    await show(SECOND)
    let fail!: (error: Error) => void
    api.getGenieOneEvalRunQuestion.mockReturnValueOnce(new Promise((_, reject) => { fail = reject }))
    await show(FIRST)
    expect($("[data-testid='g1e-ws-answers']")).toBeNull()
    await act(async () => deny(new ApiError("Denied", 403)))
    expect(props.onForbidden).not.toHaveBeenCalled()
    await act(async () => fail(new ApiError("Missing", 404)))
    api.getGenieOneEvalRunQuestion.mockRejectedValueOnce(new ApiError("Denied", 403))
    await act(async () => $("[data-testid='g1e-ws-error'] button")!.click())
    expect(props.onForbidden).toHaveBeenCalledTimes(1)
    expect(api.getGenieOneEvalRunQuestion.mock.calls.map(([, id]) => id)).toEqual([FIRST, SECOND, FIRST, FIRST])
    expect(api.listGenieOneEvalRunVerdicts).toHaveBeenCalledTimes(1)
  })

  it("rejects mismatched evidence and starts a fresh read after closing", async () => {
    api.getGenieOneEvalRunQuestion.mockResolvedValueOnce({ built: true, data: questionDetail({ run_id: props.runId, question_id: SECOND }) })
    await show(FIRST)
    expect($("[data-testid='g1e-ws-error']")).not.toBeNull()
    expect($("[data-testid='g1e-live-right']")).toBeNull()
    await show()
    await show(FIRST)
    expect($("[data-testid='g1e-ws-answers']")).not.toBeNull()
    expect(api.getGenieOneEvalRunQuestion).toHaveBeenCalledTimes(2)
  })

  it("shows a confirmed review before and after a late bulk read, without reading each of five attempts", async () => {
    const ref = `${props.runId}:${FIRST}:1`
    const repeats = Array.from({ length: 5 }, (_, i) => ({ ...questionDetail().repeats[0], repeat: i + 1 }))
    api.getGenieOneEvalRunQuestion.mockResolvedValue({ built: true, data: questionDetail({ run_id: props.runId, question_id: FIRST, repeats }) })
    let resolve!: (data: unknown) => void
    api.listGenieOneEvalRunVerdicts.mockReturnValue(new Promise((done) => { resolve = done }))
    await show(FIRST)
    await act(async () => $("[data-testid='g1e-live-wrong']")!.click())
    expect($("[data-testid='g1e-ws-answer']")?.dataset.decidedBy).toBe("you")
    expect($(`[data-testid='g1e-ws-list-row'][data-question-id="${SECOND}"]`)?.dataset.yourVerdict).toBeUndefined()
    await show()
    const row = () => $(`[data-question-id="${FIRST}"]`)?.textContent
    expect(row()).toContain("You marked Wrong")
    await act(async () => resolve({ run_id: props.runId, verdicts: repeats.map(({ repeat }) => ({
      ref: `${props.runId}:${FIRST}:${repeat}`, verdict: repeat === 1 ? "right" : null,
    })) }))
    expect(row()).toContain("You marked Wrong")
    await show(FIRST)
    expect($("[data-testid='g1e-ws-answer']")?.dataset.decidedBy).toBe("you")
    expect(api.recordGenieOneEvalVerdict.mock.calls[0][0]).toBe(ref)
    expect(api.listGenieOneEvalRunVerdicts).toHaveBeenCalledTimes(1)
    expect(api.getGenieOneEvalVerdict).not.toHaveBeenCalled()
    expect(api.getGenieOneEvalRun).toHaveBeenCalledTimes(1)
  })
})

describe("pre-walk review 2 M9 (lane Q26f)", () => {
  it("a filter that matches no question never opens the workspace on every question: it holds the one it opened", async () => {
    await open({ question: FIRST, questionPage: true, filters: ["is:unchanged"] })
    expect($("[data-testid='g1e-ws-position']")?.textContent).toBe(`Question 1 of 1`)
  })
})

describe("lane Q: the question workspace on the run's route", () => {
  it("shares the run's review read and keeps the workspace through Back and Forward to a fix", async () => {
    const props = { runId: DETAIL.run.run_id, onBack: vi.fn(), onForbidden: vi.fn(), onQuestionsRouteChange: vi.fn() }
    const show = async (tab: "questions" | "recommendations") => {
      const route = tab === "questions" ? { question: FIRST, questionPage: true } : {}
      await act(async () => root.render(<RunScreen {...props} tab={tab} questionsRoute={route} />))
      await settleLazyTabs()
    }
    await show("questions")
    const workspace = $("[data-testid='g1e-workspace']")!
    expect(api.listGenieOneEvalRunVerdicts).toHaveBeenCalledTimes(1)
    const link = $("[data-testid='g1e-ws-open-fix']")!
    link.focus()
    await act(async () => link.click())
    for (let i = 0; i < 2; i++) {
      await show("recommendations")
      expect(workspace.isConnected).toBe(true)
      expect(workspace.closest("[hidden]")).not.toBeNull()
      expect($("[data-testid='g1e-detail-tab-recommendations']")?.getAttribute("aria-selected")).toBe("true")
      await show("questions")
      expect(document.activeElement === link).toBe(true)
    }
    expect(api.getGenieOneEvalRunQuestion).toHaveBeenCalledTimes(1)
    expect(api.listGenieOneEvalRunVerdicts).toHaveBeenCalledTimes(1)
  })

  it.each([false, true])("doesn't widen a lost published selection (question page: %s)", async (questionPage) => {
    const route = await open({ filters: ["selection:lost"], question: questionPage ? FIRST : undefined, questionPage })
    expect($("[data-testid='g1e-q-row']")).toBeNull()
    expect($("[data-testid='g1e-workspace']")).toBeNull()
    expect(api.getGenieOneEvalRunQuestion).not.toHaveBeenCalled()
    await act(async () => $("[data-testid='g1e-show-all-answers']")!.click())
    expect(route).toHaveBeenCalledWith({}, false)
  })

  it("reopening a reviewed answer uses the saved decision in both the list and the workspace", async () => {
    const props = { runId: DETAIL.run.run_id, onBack: vi.fn(), onForbidden: vi.fn(), onQuestionsRouteChange: vi.fn() }
    const show = async (route: EvalQuestionsRoute) => {
      await act(async () => root.render(<RunScreen {...props} tab="questions" questionsRoute={route} />))
      await settleLazyTabs()
    }
    const answer = { question: FIRST, questionPage: true }
    await show(answer)
    await act(async () => $("[data-testid='g1e-live-wrong']")!.click())
    expect($("[data-testid='g1e-ws-answer']")?.dataset.decidedBy).toBe("you")
    await show({})
    expect($(`[data-question-id="${FIRST}"]`)?.textContent).toContain("You marked Wrong")
    await show(answer)
    expect($("[data-testid='g1e-ws-answer']")?.dataset.decidedBy).toBe("you")
    expect(api.listGenieOneEvalRunVerdicts).toHaveBeenCalledTimes(1)
  })

  it("opens the question as the workspace, not the side panel, when the route asks for its page", async () => {
    await open({ question: FIRST, questionPage: true })
    expect($("[data-testid='g1e-workspace']")).not.toBeNull()
    expect($("[data-testid='g1e-panel']")).toBeNull()
    expect(api.getGenieOneEvalRunQuestion).toHaveBeenCalledWith(DETAIL.run.run_id, FIRST)
  })

  it("keeps the side panel for a question opened without its page", async () => {
    await open({ question: FIRST })
    expect($("[data-testid='g1e-panel']")).not.toBeNull()
    expect($("[data-testid='g1e-workspace']")).toBeNull()
  })

  it("moves to another question on the same route, and Back to the run closes it", async () => {
    const onRoute = await open({ question: FIRST, questionPage: true })
    const row = [...host.querySelectorAll<HTMLElement>("[data-testid='g1e-ws-list-row']")].find((r) => r.dataset.questionId === SECOND)!
    await act(async () => row.click())
    expect(onRoute).toHaveBeenLastCalledWith(expect.objectContaining({ question: SECOND, questionPage: true }), expect.anything())
    await act(async () => $("[data-testid='g1e-ws-back']")!.click())
    expect(onRoute.mock.calls.at(-1)?.[0]).not.toMatchObject({ questionPage: true })
  })

  it("Task 4: opens a question directly from Fixes ReviewQueue and Back to Fixes restores the Fixes tab", async () => {
    api.listGenieOneEvalRunRecommendations.mockResolvedValue({
      built: true,
      data: {
        run_id: DETAIL.run.run_id,
        status: "succeeded",
        ready: true,
        groups: [],
        review: {
          state: "complete",
          clean_confirmed: false,
          question_count: 1,
          incomplete_count: 0,
          items: [
            {
              question_id: FIRST,
              primary: "investigate",
              reasons: [{ direction: "investigate", code: "check_definition", check_id: "correctness", repeat: 1 }],
            },
          ],
        },
      },
    })
    const onTabChange = vi.fn()
    await act(async () => root.render(
      <RunScreen runId={DETAIL.run.run_id} tab="recommendations" onTabChange={onTabChange} onBack={vi.fn()} onForbidden={vi.fn()} />,
    ))
    await settleLazyTabs()
    const openBtn = $("[data-testid='g1e-review-open']")!
    expect(openBtn).not.toBeNull()
    // Review can withhold a label even while the run detail has its text.
    const expectWithheldTitle = () => {
      const queue = $("[data-testid='g1e-review-queue']")!
      expect(queue.textContent).not.toContain(FIRST)
      expect(queue.textContent).not.toContain(DETAIL.questions[0].question)
      expect(queue.querySelector("[data-testid='g1e-review-question-id']")?.textContent).toBe("Review question 1")
    }
    expectWithheldTitle()
    openBtn.focus()
    await act(async () => openBtn.click())
    await settleLazyTabs()
    expect($("[data-testid='g1e-workspace']")).not.toBeNull()
    expect(api.getGenieOneEvalRunQuestion).toHaveBeenCalledWith(DETAIL.run.run_id, FIRST)
    expect($("[data-testid='g1e-ws-back']")?.textContent).toBe("Back to Fixes")
    await act(async () => $("[data-testid='g1e-ws-back']")!.click())
    await settleLazyTabs()
    expect(onTabChange).toHaveBeenLastCalledWith("recommendations")
    expect($("[data-testid='g1e-review-queue']")).not.toBeNull()
    expectWithheldTitle()
  })
})
