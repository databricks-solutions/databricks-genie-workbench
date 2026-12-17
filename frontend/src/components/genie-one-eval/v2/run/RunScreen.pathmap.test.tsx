// @vitest-environment jsdom
/**
 * The Path map tab on the run screen. The map code is its own lazy chunk, requested only when
 * the tab opens; a failed map request shows its error and a retry while the other tabs keep working. The tab sits
 * between Questions and Fixes, as frame 09-pathmap has it. The bundle sizes are recorded in the lane's report.
 */
import { readFileSync } from "node:fs"
import { dirname, resolve } from "node:path"
import { fileURLToPath } from "node:url"
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { ApiError } from "@/lib/api"
import { EVAL_TABS, EVAL_TAB_LABEL, parseAppRoute } from "@/lib/navigation"
import { settleLazyTabs } from "../../fixtures"
import { FIXTURE_V2 as F } from "../fixtures-v2"
import { Q7, RUN_MAP, pathMapDetail, q7Detail } from "../pathmap/fixtures-pathmap"

const loaded = vi.hoisted(() => ({ pathmap: 0, estateMap: 0 }))
vi.mock("../pathmap/PathMapTab", async (importOriginal) => {
  loaded.pathmap += 1
  return await importOriginal()
})
// The map's renderer, in the same lazy chunk as the tab. the ladder (LadderMap), which the question card and
// the panel's map now draw too; the flat PathMapCanvas it replaced is gone.
vi.mock("../pathmap/LadderMap", async (importOriginal) => {
  loaded.estateMap += 1
  return await importOriginal()
})

const api = vi.hoisted(() => ({
  getGenieOneEvalRun: vi.fn(),
  getGenieOneEvalRunProgress: vi.fn(),
  getGenieOneEvalRunScorecard: vi.fn(),
  getGenieOneEvalRunQuestion: vi.fn(),
  getGenieOneEvalRunMap: vi.fn(),
  getGenieOneEvalRunReport: vi.fn(),
  listGenieOneEvalRunRecommendations: vi.fn(),
  getGenieOneEvalRunChanges: vi.fn(),
  getCurrentUser: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { RunScreen } from "./RunScreen"

const here = dirname(fileURLToPath(import.meta.url))
let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  api.getGenieOneEvalRun.mockResolvedValue(pathMapDetail())
  api.getGenieOneEvalRunProgress.mockReturnValue(new Promise(() => {}))
  api.getGenieOneEvalRunScorecard.mockImplementation(async (id: string) => ({ built: true, data: F.scorecardOf(id) }))
  api.getGenieOneEvalRunQuestion.mockImplementation(async (_run: string, id: string) => ({ built: true, data: q7Detail({ question_id: id }) }))
  api.getGenieOneEvalRunMap.mockResolvedValue({ built: true, data: RUN_MAP })
  api.getGenieOneEvalRunReport.mockImplementation(async (id: string) => ({ built: true, data: { run_id: id, status: "succeeded", report: "A report.", report_ref: null } }))
  api.listGenieOneEvalRunRecommendations.mockImplementation(async (id: string) => ({ built: true, data: F.recommendationsOf(id) }))
  api.getGenieOneEvalRunChanges.mockResolvedValue(F.changes)
  api.getCurrentUser.mockResolvedValue({ email: "me@example.com" })
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

const $ = <T extends Element = HTMLElement>(sel: string) => host.querySelector<T>(sel)
async function settle() {
  await settleLazyTabs()
  for (let i = 0; i < 6; i++) await act(async () => { await import("../pathmap/PathMapTab"); await new Promise((r) => setTimeout(r, 0)) })
}

describe("wi_m3b_07 the Path map tab and its lazy chunk (AC-WI-M3b-07.1)", () => {
  it("wi_m3b_07 the run has a Path map tab between Questions and Fixes, in the URL as pathmap", () => {
    expect(EVAL_TABS).toEqual(["overview", "questions", "pathmap", "recommendations", "report"])
    expect(EVAL_TAB_LABEL.pathmap).toBe("Path map")
    expect(parseAppRoute("?view=genie-one-eval&run=00000000-0000-4000-8000-000000000008&tab=pathmap").evalTab).toBe("pathmap")
  })

  // The cases run in order: the first asserts nothing of the map has been requested yet.
  // 15 s, not 5 s: this is the first import of the map's lazy chunk in this file (its `loaded` counter must start at
  // zero, so it can't be warmed in a hook). The cold transform and load of the map code is several seconds under load.
  it("wi_m3b_07 opening the run requests no map code and no map; opening Path map requests both", async () => {
    await act(async () => root.render(<RunScreen runId={F.current.run_id} onBack={() => {}} onForbidden={() => {}} />))
    for (let i = 0; i < 4; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
    expect(loaded).toEqual({ pathmap: 0, estateMap: 0 })
    expect(api.getGenieOneEvalRunMap).not.toHaveBeenCalled()
    await act(async () => $<HTMLButtonElement>("[data-testid='g1e-detail-tab-pathmap']")!.click())
    await settle()
    expect(loaded.pathmap).toBeGreaterThan(0)
    expect(loaded.estateMap).toBeGreaterThan(0)
    expect(api.getGenieOneEvalRunMap).toHaveBeenCalledWith(F.current.run_id)
    expect($("[data-testid='g1e-detail-panel-pathmap'] [data-testid='g1e-ladder']")).not.toBeNull()
    expect($("[data-testid='g1e-detail-title']")?.textContent).toBe("Path map")
  }, 15_000)

  it("wi_m3b_07 the run screen and the question panel import the map code only through import()", () => {
    for (const file of ["RunScreen.tsx", "../questions/QuestionPanel.tsx"]) {
      const source = readFileSync(resolve(here, file), "utf8")
      expect(source, file).not.toMatch(/^import[^\n]*(estate-map|\/pathmap\/(?!pathmap-copy))/m)
    }
    expect(readFileSync(resolve(here, "RunScreen.tsx"), "utf8")).toMatch(/lazy\(\(\) => import\("\.\.\/pathmap\/PathMapTab"\)/)
  })

  it("wi_m3b_07 a failed map request shows its error and a retry while the other tabs keep working", async () => {
    api.getGenieOneEvalRunMap.mockRejectedValueOnce(new ApiError("Reading the run's map failed", 500))
    await act(async () => root.render(<RunScreen runId={F.current.run_id} tab="pathmap" onBack={() => {}} onForbidden={() => {}} />))
    await settle()
    expect($("[data-testid='g1e-pathmap-error']")?.textContent).toContain("Couldn't load the Path map.")
    await act(async () => $<HTMLButtonElement>("[data-testid='g1e-detail-tab-report']")!.click())
    await settle()
    expect($("[data-testid='g1e-report-text']")).not.toBeNull()
    await act(async () => $<HTMLButtonElement>("[data-testid='g1e-detail-tab-questions']")!.click())
    await settle()
    expect(host.querySelectorAll("[data-testid='g1e-q-row']").length).toBeGreaterThan(0)
    await act(async () => $<HTMLButtonElement>("[data-testid='g1e-detail-tab-pathmap']")!.click())
    await act(async () => $<HTMLButtonElement>("[data-testid='g1e-pathmap-retry']")!.click())
    await settle()
    expect($("[data-testid='g1e-pathmap-error']")).toBeNull()
    expect($("[data-testid='g1e-ladder']")).not.toBeNull()
  })

  it("wi_m3b_07 a running run's Path map waits with the other tabs", async () => {
    const d = pathMapDetail()
    api.getGenieOneEvalRun.mockResolvedValue({ ...d, run: { ...d.run, status: "running", finished_at: null } })
    await act(async () => root.render(<RunScreen runId={F.current.run_id} tab="pathmap" onBack={() => {}} onForbidden={() => {}} />))
    await settle()
    expect($<HTMLButtonElement>("[data-testid='g1e-detail-tab-pathmap']")!.disabled).toBe(true)
    expect(api.getGenieOneEvalRunMap).not.toHaveBeenCalled()
  })

  it("M2 the panel's Open on the run map closes the panel, then opens the question on the Path map (pre-walk review 2)", async () => {
    const onQuestionsRouteChange = vi.fn()
    await act(async () => root.render(<RunScreen runId={F.current.run_id} tab="questions" questionsRoute={{ question: Q7, filters: ["is:wrong"] }}
      onQuestionsRouteChange={onQuestionsRouteChange} onBack={() => {}} onForbidden={() => {}} />))
    await settle()
    const mapToggle = [...host.querySelectorAll<HTMLButtonElement>("[data-testid='g1e-panel-path-view'] button")].find((b) => b.textContent === "Map")!
    await act(async () => mapToggle.click())
    for (let i = 0; i < 6; i++) await act(async () => { await import("../pathmap/PathMiniMap"); await new Promise((r) => setTimeout(r, 0)) })
    expect($("[data-testid='g1e-panel-open-map']")).not.toBeNull()
    await act(async () => $<HTMLButtonElement>("[data-testid='g1e-panel-open-map']")!.click())
    expect(onQuestionsRouteChange.mock.calls.at(-1)?.[0]).toEqual({ filters: ["is:wrong"], sort: undefined })
    expect($<HTMLButtonElement>("[data-testid='g1e-detail-tab-pathmap']")!.getAttribute("aria-selected")).toBe("true")
  })

  it("wi_m3b_07 the step panel's Open the question opens it in Questions' panel", async () => {
    await act(async () => root.render(<RunScreen runId={F.current.run_id} tab="pathmap" onBack={() => {}} onForbidden={() => {}} />))
    await settle()
    await act(async () => $<HTMLSelectElement>("[data-testid='g1e-replay-question']")!.dispatchEvent(new Event("change", { bubbles: true })))
    await act(async () => $<HTMLButtonElement>("[data-testid='g1e-step-open-question']")!.click())
    await settle()
    expect($<HTMLButtonElement>("[data-testid='g1e-detail-tab-questions']")!.getAttribute("aria-selected")).toBe("true")
    expect($("[data-testid='g1e-panel-title']")).not.toBeNull()
    expect(api.getGenieOneEvalRunQuestion).toHaveBeenCalled()
    expect(Q7).toBeTruthy()
  })
})
