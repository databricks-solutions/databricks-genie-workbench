// @vitest-environment jsdom
/**
 * The question panel's Path section has a Strip and Map toggle, Strip the default and the
 * accessible view, and Map a small map of that question's nodes. The small map is the map chunk's, requested only
 * when Map is chosen.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { ApiError } from "@/lib/api"
import { FIXTURE_V2 as F } from "../fixtures-v2"
import { AGENT_REVENUE, FCT_INVOICES, MV_REVENUE, PAGE_REVENUE, Q7, Q_NO_PATH, RUN_MAP, emptyDetail, q7Detail } from "../pathmap/fixtures-pathmap"
import { MAP, NO_DATA_TITLE, PATH_OBSERVED, STRIP } from "../pathmap/pathmap-copy"

const loaded = vi.hoisted(() => ({ mini: 0 }))
vi.mock("../pathmap/PathMiniMap", async (importOriginal) => {
  loaded.mini += 1
  return await importOriginal()
})
const api = vi.hoisted(() => ({ getGenieOneEvalRunQuestion: vi.fn(), getGenieOneEvalRunMap: vi.fn() }))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { QuestionPanel } from "./QuestionPanel"

let host: HTMLDivElement
let root: Root
const opened: string[] = []
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  opened.length = 0
  api.getGenieOneEvalRunQuestion.mockImplementation(async (_run: string, id: string) => ({ built: true, data: id === Q_NO_PATH ? emptyDetail() : q7Detail() }))
  api.getGenieOneEvalRunMap.mockResolvedValue({ built: true, data: RUN_MAP })
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

const $ = <T extends Element = HTMLElement>(sel: string) => host.querySelector<T>(sel)
async function settle(word: string) {
  // Import completion alone doesn't mean React has mounted the view and started its request.
  if (word === STRIP) return
  await vi.waitFor(async () => {
    await act(async () => { await vi.dynamicImportSettled() })
    expect(api.getGenieOneEvalRunMap).toHaveBeenCalledWith(F.current.run_id)
    // Only Map needs a settled reply. The Compare test deliberately holds it open.
    if (word === MAP) expect($("[data-testid='g1e-panel-minimap'] [aria-busy='true']")).toBeNull()
  })
}
async function toggleRoute(route: HTMLDetailsElement) {
  await act(async () => {
    const changed = new Promise<void>((resolve) => route.addEventListener("toggle", () => resolve(), { once: true }))
    route.querySelector("summary")!.click()
    await changed
  })
}
const noop = () => {}

async function renderPanel(questionId = Q7) {
  await act(async () => root.render(
    <QuestionPanel runId={F.current.run_id} questionId={questionId} position={null} stopped={false} change={null} baselineLabel={null}
      evalIdentity={null} page={false} onPrev={noop} onNext={noop} onClose={noop} onTogglePage={noop} onOpenFix={noop} onForbidden={noop}
      onOpenMap={(id) => opened.push(id)} />,
  ))
  for (let i = 0; i < 4; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
}
const toggle = () => [...host.querySelectorAll<HTMLButtonElement>("[data-testid='g1e-panel-path-view'] button")]
async function choose(word: string) {
  await act(async () => toggle().find((b) => b.textContent === word)!.click())
  await settle(word)
}

describe("wi_ux2_16 the question panel's Strip and Map toggle", () => {
  it("wi_ux2_16 the Path section has a Strip and Map toggle, Strip the default", async () => {
    await renderPanel()
    expect($("[data-testid='g1e-panel-path-view']")?.getAttribute("aria-label")).toBe("Path view")
    // CM-5 (a): Compare is the third view, beside Strip and Map.
    expect(toggle().map((b) => [b.textContent, b.getAttribute("aria-pressed")])).toEqual([[STRIP, "true"], [MAP, "false"], ["Compare", "false"]])
    expect($("[data-testid='g1e-panel-strip']")).not.toBeNull()
    expect($("[data-testid='g1e-panel-minimap']")).toBeNull()
  })
  it("wi_ux2_16 the Strip is the accessible view: an ordered list of the steps, each status in words", async () => {
    await renderPanel()
    const strip = $("[data-testid='g1e-panel-strip']")!
    expect(strip.tagName).toBe("OL")
    expect([...strip.querySelectorAll("[data-stage-word]")].map((e) => e.textContent)).toEqual(["observed", "observed", "missed", "observed", "observed", "missed"])
    expect($("#g1e-panel-route-title")?.textContent).toBe(PATH_OBSERVED)
  })
  it("wi_ux2_16 Map draws a small map of that question's nodes only", async () => {
    await renderPanel()
    expect(loaded.mini).toBe(0)
    expect(api.getGenieOneEvalRunMap).not.toHaveBeenCalled()
    await choose(MAP)
    expect(loaded.mini).toBeGreaterThan(0)
    expect(api.getGenieOneEvalRunMap).toHaveBeenCalledWith(F.current.run_id)
    expect(toggle().map((b) => b.getAttribute("aria-pressed"))).toEqual(["false", "true", "false"])
    expect($("[data-testid='g1e-panel-strip']")).toBeNull()
    // The panel's map is the run's ladder now, so the domains above the assets are drawn too (each on its own
    // rung, marked data-context) and a node can sit on both sides; the assets drawn are still only this question's.
    const ids = [...new Set([...host.querySelectorAll("[data-testid='g1e-panel-minimap'] [data-node-id]:not([data-context])")]
      .map((n) => n.getAttribute("data-node-id")))].sort()
    expect(ids).toEqual([AGENT_REVENUE, FCT_INVOICES, MV_REVENUE, PAGE_REVENUE].sort())
    expect($("[data-testid='g1e-panel-minimap'] [data-testid='g1e-ladder']")).not.toBeNull()
    expect($("[data-testid='g1e-panel-minimap'] [data-testid='g1e-map-minimap']")).toBeNull()
    expect($(`[data-node-id="${FCT_INVOICES}"]`)?.getAttribute("data-step")).toBe("3")
  })
  it("wi_ux2_16 Map's Open on the run map opens the question on the Path map", async () => {
    await renderPanel()
    await choose(MAP)
    await act(async () => $<HTMLButtonElement>("[data-testid='g1e-panel-open-map']")!.click())
    expect(opened).toEqual([Q7])
  })
  it("wi_ux2_16 Map for a question with nothing observable says so, and Show the strip goes back", async () => {
    await renderPanel(Q_NO_PATH)
    await choose(MAP)
    expect($("[data-testid='g1e-panel-minimap']")?.textContent).toContain(NO_DATA_TITLE)
    await act(async () => $<HTMLButtonElement>("[data-testid='g1e-pathmap-show-strip']")!.click())
    expect(toggle().map((b) => b.getAttribute("aria-pressed"))).toEqual(["true", "false", "false"])
  })
  it("wi_ux2_16 a failed map request shows its error and a retry, and the Strip still works", async () => {
    api.getGenieOneEvalRunMap.mockRejectedValueOnce(new ApiError("Reading the run's map failed", 500))
    await renderPanel()
    await choose(MAP)
    expect($("[data-testid='g1e-panel-minimap-error']")?.textContent).toContain("Couldn't load this question's map.")
    await act(async () => $<HTMLButtonElement>("[data-testid='g1e-panel-minimap-error'] button")!.click())
    await settle(MAP)
    expect($("[data-testid='g1e-panel-minimap'] [data-node-id]")).not.toBeNull()
    await choose(STRIP)
    expect($("[data-testid='g1e-panel-strip']")).not.toBeNull()
  })
  it("reveals the path on opening, never on a nested toggle or close, and keeps focus", async () => {
    await renderPanel()
    const route = $<HTMLDetailsElement>("[data-testid='g1e-panel-route']")!
    const summary = route.querySelector("summary")!
    const reveal = vi.fn()
    route.scrollIntoView = reveal
    summary.focus()
    await toggleRoute(route)
    expect(reveal).toHaveBeenCalledWith(expect.objectContaining({ block: "nearest" }))
    expect(document.activeElement).toBe(summary)
    await act(async () => { toggle()[0].dispatchEvent(new Event("toggle", { bubbles: true })) })
    await toggleRoute(route)
    expect(reveal).toHaveBeenCalledTimes(1)
    expect(api.getGenieOneEvalRunMap).not.toHaveBeenCalled()
  })
  it("makes room for Compare when selected, not on its reply or a repeat click", async () => {
    let finish!: () => void
    api.getGenieOneEvalRunMap.mockReturnValueOnce(new Promise((resolve) => {
      finish = () => resolve({ built: true, data: RUN_MAP })
    }))
    await renderPanel()
    const route = $<HTMLDetailsElement>("[data-testid='g1e-panel-route']")!
    await toggleRoute(route)
    const reveal = vi.fn()
    route.scrollIntoView = reveal
    const compare = toggle()[2]
    compare.focus()
    await choose("Compare")
    expect(api.getGenieOneEvalRunMap).toHaveBeenCalledExactlyOnceWith(F.current.run_id)
    expect(reveal).toHaveBeenCalledWith(expect.objectContaining({ block: "start" }))
    await act(async () => { finish() })
    await choose("Compare")
    expect(reveal).toHaveBeenCalledTimes(1)
    expect(api.getGenieOneEvalRunMap).toHaveBeenCalledTimes(1)
    expect(document.activeElement).toBe(compare)
  })
})
