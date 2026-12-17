// @vitest-environment jsdom
/**
 * WI-M3b-07, restated 2026-12-11 (PathMapCanvas deleted): the Estate map's
 * limits on the ladder it is drawn as (EstateLadder). Its chunk loads only when its tab opens (the lazy-chunk test
 * in v2/run/RunScreen.pathmap.test.tsx). The ladder culls nothing and pages nothing: every node of the
 * backend's graph is drawn, each in its layer's rung under its domain's cluster (an asset in no domain in the ungrouped
 * one), at 600, 601 and the cap of about 2,000; zoom scales the whole ladder and drops no node. The cap is the backend's
 * A truncated map shows a banner that it is capped, with the counts it shows. Synthetic data only.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it } from "vitest"
import type { OntologyGraph, OntologyGraphLevel, OntologyGraphNode } from "@/components/estate-map/types"
import { EstateLadder } from "@/components/genie-one-eval/v2/pathmap/EstateLadder"
import { RUN_MAP } from "@/components/genie-one-eval/v2/pathmap/fixtures-pathmap"
import { LADDER_NO_DOMAIN, LADDER_ZOOM_IN } from "@/components/genie-one-eval/v2/pathmap/ladder-copy"
import { ZOOM_STEPS } from "@/components/genie-one-eval/v2/pathmap/ladder-model"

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
})

const node = (p: Partial<OntologyGraphNode> & { id: string; kind: string }): OntologyGraphNode => ({
  label: p.id, domain_id: null, parent_id: null, parent_name: null, x: 0, y: 0, size: 1, ...p,
})
const DOMAIN = node({ id: "domain:syn_sales", label: "Synthetic sales", kind: "domain" })
const SUB = node({ id: "domain:syn_sales.orders", label: "Orders", kind: "sub_domain", parent_id: DOMAIN.id })
const KINDS = ["table", "metric_view", "dashboard", "genie_agent"] as const

/** `count` assets spread over the layers, under the sub-domain; every third one in no domain. */
function estate(count: number, over: Partial<OntologyGraphLevel> = {}): OntologyGraph {
  const assets = Array.from({ length: count }, (_, i) => node({
    id: `asset:syn_${String(i).padStart(4, "0")}`, label: `syn_asset_${String(i).padStart(4, "0")}`, kind: KINDS[i % KINDS.length],
    domain_id: i % 3 === 0 ? null : SUB.id, size: i % 2,
  }))
  return {
    root: null, domains: { nodes: [DOMAIN, SUB], edges: [], truncated: false }, assets: { nodes: assets, edges: [], truncated: false, ...over },
    layout: "tree", node_count: count + 2, edge_count: 0, state: "fresh", as_of: null,
  }
}

async function render(graph: OntologyGraph) {
  await act(async () => root.render(<EstateLadder graph={graph} label="Estate map" />))
}
const drawn = () => host.querySelectorAll("[data-testid='g1e-estate-node']").length
const drawnIds = () => new Set([...host.querySelectorAll<HTMLElement>("li[data-node-id]")].map((n) => n.dataset.nodeId))

describe("wi_m3b_07 the Estate map's limits on the ladder (AC-WI-M3b-07.5, restated 2026-12-11, PC-1)", () => {
  for (const count of [600, 601, 2000]) {
    it(`wi_m3b_07 draws every node at ${count} assets: none culled, none paged`, async () => {
      const graph = estate(count)
      await render(graph)
      expect(drawn()).toBe(count + 2)
      const ids = drawnIds()
      expect([...graph.domains.nodes, ...graph.assets.nodes].every((n) => ids.has(n.id))).toBe(true)
    }, 30_000)  // up to 2,000 nodes rendered in jsdom, slower under a full suite's load
  }

  it("wi_m3b_07 puts each asset in its layer's rung, under its domain's cluster or the ungrouped one", async () => {
    await render(estate(601))
    const rungOf = (label: string) => host.querySelector<HTMLElement>(`[data-testid='g1e-estate-rung'][data-column-label='${label}']`)!
    const chipsIn = (rung: HTMLElement) => rung.querySelectorAll("[data-testid='g1e-estate-node']").length
    // 601 assets round-robin over four kinds: 151 tables, 150 metric views, 300 Genie Agents and dashboards.
    expect(chipsIn(rungOf("Tables and views"))).toBe(151)
    expect(chipsIn(rungOf("Metric views"))).toBe(150)
    expect(chipsIn(rungOf("Genie Agents and dashboards"))).toBe(300)
    const tables = rungOf("Tables and views")
    const clusters = [...tables.querySelectorAll<HTMLElement>("[data-testid='g1e-estate-cluster']")]
    expect(clusters.map((c) => c.dataset.cluster)).toEqual([SUB.id, "none"])
    expect(clusters[1].textContent).toContain(LADDER_NO_DOMAIN)
  }, 30_000)

  it("wi_m3b_07 zoom scales the whole ladder and drops no node", async () => {
    await render(estate(601))
    for (let i = 0; i < ZOOM_STEPS.length; i++) {
      await act(async () => host.querySelector<HTMLButtonElement>(`[aria-label='${LADDER_ZOOM_IN}']`)!.click())
    }
    const map = host.querySelector<HTMLElement>("[data-testid='g1e-estate-map']")!
    expect(Number(map.dataset.zoom)).toBe(ZOOM_STEPS[ZOOM_STEPS.length - 1])
    expect(drawn()).toBe(603)
  }, 30_000)

  it("wi_m3b_07 shows no cap banner for a map that was not truncated", async () => {
    await render(RUN_MAP.graph)
    expect(host.querySelector("[data-testid='g1e-map-capped']")).toBeNull()
  })

  it("wi_m3b_07 a truncated map says it is capped, showing the assets it kept of the total (api 1.93)", async () => {
    const graph = estate(3, { truncated: true, total: 2400 })
    await render(graph)
    const banner = host.querySelector("[data-testid='g1e-map-capped']")
    expect(banner?.getAttribute("role")).toBe("status")
    expect(banner?.textContent).toBe("This map is capped at about 2,000 nodes. Showing 3 of 2,400 assets.")
    expect(drawn()).toBe(5)
  })

  it("wi_m3b_07 a truncated map read before api 1.93 says it is capped, with the domains and assets it shows", async () => {
    await render(estate(3, { truncated: true, total: null }))
    expect(host.querySelector("[data-testid='g1e-map-capped']")?.textContent).toBe(
      "This map is capped at about 2,000 nodes. It shows 2 domains and 3 assets.",
    )
  })

  it("wi_m3b_07 a graph level carries its candidate total, null before api 1.93 (the mirror's type)", () => {
    const withTotal: OntologyGraphLevel = { nodes: [], edges: [], truncated: true, total: 2400 }
    const unread: OntologyGraphLevel = { nodes: [], edges: [], truncated: false, total: null }
    const legacy: OntologyGraphLevel = { nodes: [], edges: [], truncated: false }
    expect([withTotal.total, unread.total, legacy.total]).toEqual([2400, null, undefined])
  })
})
