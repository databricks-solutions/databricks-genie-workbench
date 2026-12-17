// @vitest-environment jsdom
/**
 * the Path map tab's silent states say something. A question read that isn't
 * built says so; while the question's steps load, the step line says so; with no question to replay, the replay
 * isn't left loading. Synthetic data only.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { FIXTURE_V2 as F } from "../fixtures-v2"
import { HELD_OUT, Q7, RUN_MAP, pathMapDetail } from "./fixtures-pathmap"
import { NOT_BUILT, NO_OBSERVED_PATH, QUESTION_NO_DATA_BODY, STEPS_LOADING } from "./pathmap-copy"
import { QuestionPathMapView } from "./QuestionPathMap"

const api = vi.hoisted(() => ({ getGenieOneEvalRunMap: vi.fn(), getGenieOneEvalRunQuestion: vi.fn() }))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { PathMapTab } from "./PathMapTab"

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
  api.getGenieOneEvalRunMap.mockResolvedValue({ built: true, data: RUN_MAP })
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

const $ = (testId: string) => host.querySelector<HTMLElement>(`[data-testid="${testId}"]`)
async function settle() { for (let i = 0; i < 4; i++) await act(async () => { await Promise.resolve() }) }
async function renderTab(over: Partial<Parameters<typeof PathMapTab>[0]> = {}) {
  await act(async () => root.render(<PathMapTab runId={F.current.run_id} detail={pathMapDetail()} stopped={false} heldOut={HELD_OUT}
    questionId={Q7} onQuestionChange={() => {}} onOpenQuestion={() => {}} onOpenFix={() => {}} onOpenQuestions={() => {}}
    onForbidden={() => {}} {...over} />))
  await settle()
}

describe("pre-walk review 2 M7", () => {
  it("the question map with nothing to draw points to the strip and, where there is one, the run map", async () => {
    const empty = { ...RUN_MAP, graph: { ...RUN_MAP.graph, assets: { ...RUN_MAP.graph.assets, nodes: [], edges: [] } } }
    const onOpenRunMap = vi.fn()
    await act(async () => root.render(<QuestionPathMapView map={empty} questionId={Q7} onOpenRunMap={onOpenRunMap} />))
    expect($("g1e-question-map-nodata")?.textContent).toContain(QUESTION_NO_DATA_BODY)
    await act(async () => $("g1e-question-open-run-map")!.click())
    expect(onOpenRunMap).toHaveBeenCalledWith(Q7)
  })
})

describe("pre-walk review 2 M5", () => {
  it("a question read that isn't built says so, never nothing", async () => {
    api.getGenieOneEvalRunQuestion.mockResolvedValue({ built: false, detail: "not built" })
    await renderTab()
    expect($("g1e-step-not-built")?.textContent).toBe(NOT_BUILT)
  })

  it("while the question's steps load, the step line says so", async () => {
    api.getGenieOneEvalRunQuestion.mockReturnValue(new Promise(() => {}))
    await renderTab()
    expect($("g1e-replay-step")?.textContent).toBe(STEPS_LOADING)
  })

  it("with no question to replay, the replay isn't left loading", async () => {
    await renderTab({ questionId: undefined, detail: { ...pathMapDetail(), questions: [] } })
    expect(api.getGenieOneEvalRunQuestion).not.toHaveBeenCalled()
    expect($("g1e-replay-step")?.textContent).toBe(NO_OBSERVED_PATH)
  })
})
