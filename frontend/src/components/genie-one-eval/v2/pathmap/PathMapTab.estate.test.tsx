// @vitest-environment jsdom
/**
 * The Path map tab offers the scope's estate for a run with a scope, and the Estate map's chunk
 * and its map are requested only when it is chosen. Its own file, so nothing else imports the estate's chunk first.
 * Behaviour only. Synthetic data only.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { OntologyGraph, RunMap } from "@/types"
import { FIXTURE_V2 as F } from "../fixtures-v2"
import { HELD_OUT, Q7, RUN_MAP, pathMapDetail, q7Detail } from "./fixtures-pathmap"

const loaded = vi.hoisted(() => ({ estate: 0 }))
vi.mock("./EstateMapView", async (importOriginal) => {
  loaded.estate += 1
  return await importOriginal()
})
const api = vi.hoisted(() => ({ getGenieOneEvalRunMap: vi.fn(), getGenieOneEvalRunQuestion: vi.fn() }))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { PathMapTab } from "./PathMapTab"

const ESTATE: RunMap = {
  ...RUN_MAP, scope: "estate",
  graph: { ...RUN_MAP.graph, assets: { ...RUN_MAP.graph.assets, nodes: RUN_MAP.graph.assets.nodes.map((n, i) => (i === 0 ? { ...n, size: 0 } : n)) } } as OntologyGraph,
}

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
  api.getGenieOneEvalRunQuestion.mockImplementation(async (_r: string, id: string) => ({ built: true, data: q7Detail({ question_id: id }) }))
  api.getGenieOneEvalRunMap.mockImplementation(async (_r: string, scope?: string) => ({ built: true, data: scope === "estate" ? ESTATE : RUN_MAP }))
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

const $ = (sel: string) => host.querySelector<HTMLElement>(sel)

async function renderTab(scoped: boolean) {
  const base = pathMapDetail()
  const detail = { ...base, scope_id: scoped ? "syn-scope" : null, run: { ...base.run, scope_id: scoped ? "syn-scope" : null } }
  await act(async () => root.render(
    <PathMapTab runId={F.current.run_id} detail={detail} stopped={false} heldOut={HELD_OUT} questionId={Q7} onQuestionChange={() => {}}
      onOpenQuestion={() => {}} onOpenFix={() => {}} onOpenQuestions={() => {}} onForbidden={() => {}} />,
  ))
  for (let i = 0; i < 6; i++) await act(async () => { await Promise.resolve() })
}

describe("wi_m3b_07 the estate in the Path map tab", () => {
  // The cases run in order: the first asserts the estate chunk hasn't been requested yet.
  it("wi_m3b_07 requests no estate chunk and no estate map until the estate is chosen", async () => {
    await renderTab(true)
    expect(loaded.estate).toBe(0)
    expect(api.getGenieOneEvalRunMap.mock.calls.map((c) => c[1] ?? "run")).not.toContain("estate")
    expect($("[data-testid='g1e-pathmap']")).not.toBeNull()  // this run's map, as before
    await act(async () => $("[data-testid='g1e-map-scope'] [data-scope='estate']")!.click())
    for (let i = 0; i < 6; i++) await act(async () => { await import("./EstateMapView"); await new Promise((r) => setTimeout(r, 0)) })
    expect(loaded.estate).toBeGreaterThan(0)
    expect(api.getGenieOneEvalRunMap).toHaveBeenCalledWith(F.current.run_id, "estate")
    expect($("[data-testid='g1e-estate']")).not.toBeNull()
  })

  it("wi_m3b_07 offers no estate for a run with no scope", async () => {
    await renderTab(false)
    expect($("[data-testid='g1e-map-scope']")).toBeNull()
    expect($("[data-testid='g1e-pathmap']")).not.toBeNull()
  })
})
