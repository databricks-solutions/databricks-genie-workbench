// @vitest-environment jsdom
/**
 * W77 (a Wave 3; AC-WI-M3b-02.4 as AC-2 restated it): given keyboard focus, each node of the
 * estate map's ladder is focusable and its tooltip shows on focus as on hover. W71 fixed the run map's ladder only; the
 * estate ladder drew its asset chips as spans with a title and no tabindex. Both ladders now use the one LadderTip.
 * Synthetic data only.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it } from "vitest"
import type { OntologyGraph, OntologyGraphNode } from "@/types"
import { EstateLadder } from "./EstateLadder"
import { ESTATE_NOT_TESTED } from "./ladder-copy"

const asset = (name: string, size: number): OntologyGraphNode => ({
  id: `table:cat.${name}`, label: `cat.${name}`, kind: "table", domain_id: "domain:finance", parent_id: "domain:finance",
  parent_name: null, x: 0, y: 0, size, meta: null,
})
const FINANCE: OntologyGraphNode = {
  id: "domain:finance", label: "Finance", kind: "domain", domain_id: "domain:finance", parent_id: null, parent_name: null,
  x: 0, y: 0, size: 1,
}
const GRAPH: OntologyGraph = {
  domains: { nodes: [FINANCE], edges: [], truncated: false },
  assets: { nodes: [asset("revenue_with_a_long_name", 2), asset("orders", 0)], edges: [], truncated: false },
  layout: "tree", node_count: 3, edge_count: 0, state: "fresh", as_of: null, root: null,
}

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(() => {
  act(() => root.unmount())
  host.remove()
})

const target = (id: string) => host.querySelector<HTMLElement>(`[data-node-id="${id}"] [data-testid="g1e-estate-node"]`)
const tooltip = () => host.querySelector('[role="tooltip"]')?.textContent ?? null

describe("wi_m3b_02 W77: the estate ladder is keyboard reachable, its tooltip on focus as on hover", () => {
  it("every asset node takes keyboard focus", () => {
    act(() => root.render(<EstateLadder graph={GRAPH} label="Estate map" />))
    for (const id of ["table:cat.revenue_with_a_long_name", "table:cat.orders"]) {
      expect(target(id)?.tabIndex).toBe(0)
    }
  })

  it("focus shows the node's full name and words, the same as hover", () => {
    act(() => root.render(<EstateLadder graph={GRAPH} label="Estate map" />))
    const node = target("table:cat.orders")!
    expect(tooltip()).toBeNull()
    act(() => node.focus())
    const onFocus = tooltip()
    expect(onFocus).toContain("orders")  // the chip's name as the ladder shows it (its hover title before W77 showed the same)
    expect(onFocus).toContain(ESTATE_NOT_TESTED)
    act(() => node.blur())
    expect(tooltip()).toBeNull()
    act(() => { node.parentElement!.dispatchEvent(new MouseEvent("mouseover", { bubbles: true })) })
    expect(tooltip()).toBe(onFocus)
  })
})
