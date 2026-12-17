// @vitest-environment jsdom
/**
 * Lane Q27e (a run with no map (GET /runs/{id}/map's 404: graded before path maps were kept, or
 * its map wasn't built) says so in the Path map tab, the question workspace's map and the panel's small map, with no
 * Try again that can never succeed. Any other failure keeps its Try again. Behaviour only, synthetic data.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { ApiError } from "@/lib/api"
import { FIXTURE_V2 as F } from "../fixtures-v2"
import { Q7, pathMapDetail, q7Detail } from "./fixtures-pathmap"
import { NO_RUN_MAP } from "./pathmap-copy"

const api = vi.hoisted(() => ({ getGenieOneEvalRunMap: vi.fn(), getGenieOneEvalRunQuestion: vi.fn() }))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { PathMapTab } from "./PathMapTab"
import { QuestionPathMap } from "./QuestionPathMap"
import { PathMiniMap } from "./PathMiniMap"

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  api.getGenieOneEvalRunMap.mockRejectedValue(new ApiError("Not Found", 404))
  api.getGenieOneEvalRunQuestion.mockResolvedValue({ built: true, data: q7Detail() })
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

const noop = () => {}
const q = (id: string) => host.querySelector<HTMLElement>(`[data-testid="${id}"]`)
const buttons = () => [...host.querySelectorAll("button")].map((b) => b.textContent)
async function settle() { for (let i = 0; i < 8; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) }) }

describe("M1 a run with no map says so, with no futile Try again", () => {
  it("M1 the Path map tab", async () => {
    await act(async () => root.render(<PathMapTab runId={F.current.run_id} detail={pathMapDetail()} stopped={false} questionId={Q7}
      onQuestionChange={noop} onOpenQuestion={noop} onOpenFix={noop} onOpenQuestions={noop} onForbidden={noop} />))
    await settle()
    expect(q("g1e-pathmap-none")?.textContent).toBe(NO_RUN_MAP)
    expect(q("g1e-pathmap-error")).toBeNull()
    expect(buttons()).not.toContain("Try again")
  })

  it("M1 the question workspace's map", async () => {
    await act(async () => root.render(<QuestionPathMap runId={F.current.run_id} questionId={Q7} />))
    await settle()
    expect(q("g1e-question-map-none")?.textContent).toBe(NO_RUN_MAP)
    expect(q("g1e-question-map-error")).toBeNull()
    expect(buttons()).not.toContain("Try again")
  })

  it("M1 the question panel's small map, which still offers the strip", async () => {
    const onShowStrip = vi.fn()
    await act(async () => root.render(<PathMiniMap runId={F.current.run_id} detail={q7Detail()} onForbidden={noop} onShowStrip={onShowStrip} />))
    await settle()
    expect(q("g1e-panel-minimap-none")?.textContent).toContain(NO_RUN_MAP)
    expect(q("g1e-panel-minimap-error")).toBeNull()
    expect(buttons()).not.toContain("Try again")
  })

  it("M1 any other failure keeps its Try again", async () => {
    api.getGenieOneEvalRunMap.mockRejectedValue(new ApiError("boom", 500))
    await act(async () => root.render(<QuestionPathMap runId={F.current.run_id} questionId={Q7} />))
    await settle()
    expect(q("g1e-question-map-error")).not.toBeNull()
    expect(buttons()).toContain("Try again")
  })
})
