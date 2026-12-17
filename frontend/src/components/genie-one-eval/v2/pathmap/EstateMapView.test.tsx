// @vitest-environment jsdom
/**
 * F-162 (slice 6's 6.2), drawn as the estate ladder (EstateLadder). AC-WI-M3b-07.5, restated 2026-12-11 (PC-1;
 * its lazy chunk: PathMapTab.estate.test.tsx; its scale cases: __tests__/wi_m3b_07.test.tsx): the ladder draws every
 * asset it is given, and a truncated map says it is capped at about 2,000 nodes, with the counts. And the estate's own
 * states: an asset no question touched is marked as a coverage gap, a non-owner is told so in place, a run with no
 * estate says so.
 * Behaviour only. Synthetic data only.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { ApiError } from "@/lib/api"
import type { OntologyGraph, OntologyGraphNode, RunMap } from "@/types"
import { FIXTURE_V2 as F } from "../fixtures-v2"
import { RUN_MAP, q7Detail } from "./fixtures-pathmap"

const api = vi.hoisted(() => ({ getGenieOneEvalRunMap: vi.fn(), getGenieOneEvalRunQuestion: vi.fn() }))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { EstateLadder } from "./EstateLadder"
import { EstateMapView } from "./EstateMapView"
import { ESTATE_NOT_TESTED } from "./ladder-copy"

const DOMAIN: OntologyGraphNode = { id: "domain:syn", label: "Synthetic", kind: "domain", domain_id: "domain:syn", parent_id: null,
  parent_name: null, x: 0, y: 0, size: 1 }
const asset = (i: number, size = 1): OntologyGraphNode => ({ id: `table:cat_syn.sch_syn.tbl_${String(i).padStart(4, "0")}`,
  label: `cat_syn.sch_syn.tbl_${String(i).padStart(4, "0")}`, kind: "table", domain_id: DOMAIN.id, parent_id: DOMAIN.id,
  parent_name: DOMAIN.label, x: 0, y: 0, size })
function graphOf(nodes: OntologyGraphNode[], over: Partial<OntologyGraph["assets"]> = {}): OntologyGraph {
  return { domains: { nodes: [DOMAIN], edges: [], truncated: false }, assets: { nodes, edges: [], truncated: false, ...over },
    layout: "tree", node_count: nodes.length + 1, edge_count: 0, state: "fresh", as_of: null, root: null }
}
const estateMap = (graph: OntologyGraph): RunMap => ({ ...RUN_MAP, scope: "estate", graph })

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
  api.getGenieOneEvalRunQuestion.mockImplementation(async (_r: string, id: string) => ({ built: true, data: q7Detail({ question_id: id }) }))
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

const $ = (sel: string) => host.querySelector<HTMLElement>(sel)
async function settle() { for (let i = 0; i < 6; i++) await act(async () => { await Promise.resolve() }) }

describe("wi_m3b_07 the Estate map on its ladder (AC-WI-M3b-07.5, restated 2026-12-11, PC-1)", () => {
  it("wi_m3b_07 the run's estate map draws every asset it holds, as the ladder", async () => {
    const nodes = Array.from({ length: 601 }, (_, i) => asset(i))
    api.getGenieOneEvalRunMap.mockResolvedValue({ built: true, data: estateMap(graphOf(nodes)) })
    await act(async () => root.render(<EstateMapView runId={F.current.run_id} />))
    await settle()
    expect($("[data-testid='g1e-estate-map']")?.dataset.layout).toBe("ladder")
    expect(host.querySelectorAll("li[data-kind='table'] [data-testid='g1e-estate-node']").length).toBe(601)
  }, 30_000)

  it("wi_m3b_07 a truncated estate says it is capped, with the assets it kept of the total", async () => {
    await act(async () => root.render(<EstateLadder graph={graphOf([asset(1)], { truncated: true, total: 2400 })} label="Estate map" />))
    const banner = $("[data-testid='g1e-map-capped']")
    expect(banner?.getAttribute("role")).toBe("status")
    expect(banner?.textContent).toContain("2,400")
  })

  it("wi_m3b_07 marks an asset no question touched as a coverage gap, worded Not tested", async () => {
    await act(async () => root.render(<EstateLadder graph={graphOf([asset(1, 0), asset(2, 3)])} label="Estate map" />))
    const untested = [...host.querySelectorAll<HTMLElement>("li[data-tested='false']")]
    expect(untested.map((n) => n.dataset.nodeId)).toEqual([asset(1).id])
    expect(untested[0].textContent).toContain(ESTATE_NOT_TESTED)
  })
})

describe("wi_m3b_07 the estate's own states", () => {
  it("wi_m3b_07 reads the run's estate map and counts its coverage gaps", async () => {
    api.getGenieOneEvalRunMap.mockResolvedValue({ built: true, data: estateMap(graphOf([asset(1, 0), asset(2, 0), asset(3, 2)])) })
    await act(async () => root.render(<EstateMapView runId={F.current.run_id} />))
    await settle()
    expect(api.getGenieOneEvalRunMap).toHaveBeenCalledWith(F.current.run_id, "estate")
    expect($("[data-testid='g1e-estate']")?.dataset.gaps).toBe("2")
    expect($("[data-testid='g1e-estate-map']")).not.toBeNull()  // lane M's renderer
  })

  it("wi_m3b_07 tells a non-owner in place, without leaving the run", async () => {
    api.getGenieOneEvalRunMap.mockRejectedValue(new ApiError("Forbidden", 403))
    await act(async () => root.render(<EstateMapView runId={F.current.run_id} />))
    await settle()
    expect($("[data-testid='g1e-estate-not-owner']")).not.toBeNull()
  })

  it("wi_m3b_07 says a run with no estate map has none", async () => {
    api.getGenieOneEvalRunMap.mockRejectedValue(new ApiError("Not Found", 404))
    await act(async () => root.render(<EstateMapView runId={F.current.run_id} />))
    await settle()
    expect($("[data-testid='g1e-estate-none']")).not.toBeNull()
  })
})
