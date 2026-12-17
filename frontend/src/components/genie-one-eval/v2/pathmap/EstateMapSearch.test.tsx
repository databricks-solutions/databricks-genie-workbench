// @vitest-environment jsdom
/**
 * Lane Q26d (F-162 polish; ux-spec screen 9's estate states): search on the estate map narrows it to the domains,
 * sub-domains and assets that match, each with what holds it; a capped map points at search to narrow it to a
 * sub-domain. Behaviour only. Synthetic data only.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { OntologyGraph, OntologyGraphNode, RunMap } from "@/types"
import { FIXTURE_V2 as F } from "../fixtures-v2"
import { RUN_MAP } from "./fixtures-pathmap"

const api = vi.hoisted(() => ({ getGenieOneEvalRunMap: vi.fn() }))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { EstateMapView } from "./EstateMapView"
import { ESTATE_CAPPED_HINT, estateSearchCount, estateSearchEmpty } from "./pathmap-copy"
import { searchEstate } from "./estate-search"

const domain = (id: string, label: string, parent: string | null = null): OntologyGraphNode => ({
  id: `domain:${id}`, label, kind: parent ? "sub_domain" : "domain", domain_id: `domain:${id}`, parent_id: parent ? `domain:${parent}` : null,
  parent_name: null, x: 0, y: 0, size: 1 })
const table = (name: string, domainId: string, size = 1): OntologyGraphNode => ({
  id: `table:cat_air.${name}`, label: `cat_air.${name}`, kind: "table", domain_id: `domain:${domainId}`, parent_id: `domain:${domainId}`,
  parent_name: null, x: 0, y: 0, size })
const COMMERCIAL = domain("commercial", "Example Airline Commercial")
const LOYALTY = domain("loyalty", "Loyalty", "commercial")
const CARGO = domain("cargo", "Example Airline Cargo")
const MEMBERS = table("loyalty.members", "loyalty")
const FARES = table("commercial.fares", "commercial", 0)
const FREIGHT = table("cargo.freight", "cargo")

function graphOf(domains: OntologyGraphNode[], assets: OntologyGraphNode[], over: Partial<OntologyGraph["assets"]> = {}): OntologyGraph {
  return { domains: { nodes: domains, edges: [], truncated: false }, assets: { nodes: assets, edges: [], truncated: false, ...over },
    layout: "tree", node_count: domains.length + assets.length, edge_count: 0, state: "fresh", as_of: null, root: null }
}
const AIRLINE = graphOf([COMMERCIAL, LOYALTY, CARGO], [MEMBERS, FARES, FREIGHT])

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

const $ = (testId: string) => host.querySelector<HTMLElement>(`[data-testid="${testId}"]`)
const drawnIds = () => [...host.querySelectorAll<HTMLElement>("[data-node-id]")].map((n) => n.dataset.nodeId).sort()
async function settle() { for (let i = 0; i < 6; i++) await act(async () => { await Promise.resolve() }) }
async function search(value: string) {
  const el = $("g1e-estate-search") as HTMLInputElement
  const setter = Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!
  await act(async () => { setter.call(el, value); el.dispatchEvent(new Event("input", { bubbles: true })) })
  await settle()
}
async function showEstate(graph: OntologyGraph = AIRLINE) {
  api.getGenieOneEvalRunMap.mockResolvedValue({ built: true, data: { ...RUN_MAP, scope: "estate", graph } satisfies RunMap })
  await act(async () => root.render(<EstateMapView runId={F.current.run_id} />))
  await settle()
}

describe("lane Q26d search on the estate map", () => {
  it("a sub-domain's name narrows the map to it, its assets and the domain that holds it", async () => {
    await showEstate()
    await search("loyalty")
    // The estate draws its domains and sub-domains as nodes in their layer bands, so the matched sub-domain and the
    // domain that holds it are drawn with its asset.
    expect(drawnIds()).toEqual([COMMERCIAL.id, LOYALTY.id, MEMBERS.id].sort())
    expect(drawnIds()).not.toContain(CARGO.id)
    expect($("g1e-estate-search-count")?.textContent).toBe(estateSearchCount(1, 3, "loyalty"))
  })

  it("an asset's name finds the asset under its domains; clearing the search shows the whole map again", async () => {
    await showEstate()
    await search("FREIGHT")
    expect(drawnIds()).toEqual([CARGO.id, FREIGHT.id].sort())
    await search("")
    expect(drawnIds()).toEqual([COMMERCIAL.id, LOYALTY.id, CARGO.id, FARES.id, FREIGHT.id, MEMBERS.id].sort())
    expect($("g1e-estate-search-count")).toBeNull()
  })

  it("a search nothing matches says so, and the gaps line still counts the whole estate", async () => {
    await showEstate()
    await search("no such thing")
    expect($("g1e-estate-search-empty")?.textContent).toBe(estateSearchEmpty("no such thing"))
    expect($("g1e-estate")?.dataset.gaps).toBe("1")
  })

  it("searchEstate keeps a matched domain's sub-domains and all their assets", () => {
    const { graph, matched } = searchEstate(AIRLINE, "commercial")
    expect(graph.assets.nodes.map((n) => n.id).sort()).toEqual([FARES.id, MEMBERS.id].sort())
    expect(graph.domains.nodes.map((n) => n.id).sort()).toEqual([COMMERCIAL.id, LOYALTY.id].sort())
    expect(matched).toBe(2)
  })

  it("a capped estate points at search to narrow it to a sub-domain", async () => {
    await showEstate(graphOf([COMMERCIAL], [FARES], { truncated: true, total: 2400 }))
    expect($("g1e-map-capped")?.textContent).toContain("2,400")
    expect($("g1e-estate-capped-hint")?.textContent).toBe(ESTATE_CAPPED_HINT)
  })
})
