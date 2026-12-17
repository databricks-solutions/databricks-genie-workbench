// @vitest-environment jsdom
/**
 * The read-only EstateMap on the run map. AC-WI-M3b-02.1: path nodes highlighted, expected but
 * uncited nodes dashed, missing definitions as ghosts, deprecated assets hatched, Genie Agents as route nodes, each
 * node shaded by the questions that touched it, and a legend naming each as frame 09-pathmap does. AC-WI-M3b-02.4:
 * each node focusable with its tooltip on focus as on hover, the minimap centring the main view on a chosen node, and
 * an empty graph saying "No assets on this map yet".
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it } from "vitest"
import { EstateMap } from "@/components/estate-map/EstateMap"
import { computeMiniGeom } from "@/components/estate-map/GraphMinimap"
import { displayProblems } from "@/lib/genie-one-eval-display"
import { AGENT_REVENUE, FCT_INVOICES, MAP_QUESTIONS, MV_REVENUE, PAGE_REVENUE, Q7, RUN_MAP } from "./fixtures-pathmap"
import { MapLegend } from "./MapLegend"
import { LEGEND, MAP_WORDS, NO_ASSETS } from "./pathmap-copy"
import { ghostsOf, nodeName, withGhosts } from "./pathmap-model"
import { ghostDetail } from "./fixtures-pathmap"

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

const q7 = MAP_QUESTIONS.find((q) => q.question_id === Q7)!
const node = (id: string) => host.querySelector<SVGGElement>(`[data-node-id="${id}"]`)

async function renderMap(over: Partial<Parameters<typeof EstateMap>[0]> = {}) {
  const graph = withGhosts(RUN_MAP.graph, ghostsOf(ghostDetail(), RUN_MAP.graph))
  await act(async () => root.render(
    <EstateMap graph={graph} label="Run map" words={MAP_WORDS} nameOf={nodeName}
      path={q7.path_ids} newest={[FCT_INVOICES]} expected={q7.missing_ids} {...over} />,
  ))
}

describe("wi_m3b_02 the run map's encodings (AC-WI-M3b-02.1)", () => {
  it("wi_m3b_02 highlights the path nodes in step order", async () => {
    await renderMap()
    expect([PAGE_REVENUE, AGENT_REVENUE, FCT_INVOICES].map((id) => node(id)?.getAttribute("data-step"))).toEqual(["1", "2", "3"])
    expect(node(PAGE_REVENUE)?.getAttribute("data-path")).toBe("true")
    expect(node(FCT_INVOICES)?.getAttribute("data-newest")).toBe("true")
    expect(host.querySelectorAll("[data-edge='observed']").length).toBe(2)
  })
  it("wi_m3b_02 dashes an expected but uncited node and captions it not cited", async () => {
    await renderMap()
    const mv = node(MV_REVENUE)!
    expect(mv.getAttribute("data-expected")).toBe("true")
    expect(mv.querySelector("rect")?.getAttribute("stroke-dasharray")).toBeTruthy()
    expect(mv.textContent).toContain("not cited")
    expect(host.querySelectorAll("[data-edge='golden']").length).toBe(1)
  })
  it("wi_m3b_02 draws a missing definition as a ghost", async () => {
    await renderMap()
    const ghost = node("ghost:gross margin")!
    expect(ghost.getAttribute("data-ghost")).toBe("true")
    expect(ghost.textContent).toContain("\"gross margin\"")
    expect(ghost.textContent).toContain("no definition")
  })
  it("wi_m3b_02 hatches a deprecated asset", async () => {
    await renderMap()
    const dep = node(FCT_INVOICES)!
    expect(dep.getAttribute("data-deprecated")).toBe("true")
    expect(dep.querySelector("[data-hatch]")?.getAttribute("fill")).toMatch(/^url\(#/)
  })
  it("wi_m3b_02 draws a Genie Agent as a route node", async () => {
    await renderMap()
    const agent = node(AGENT_REVENUE)!
    expect(agent.getAttribute("data-route")).toBe("true")
    expect(Number(agent.querySelector("rect")?.getAttribute("rx"))).toBe(14)
  })
  it("wi_m3b_02 shades each node and region by the questions that touched it", async () => {
    await renderMap()
    expect(node(FCT_INVOICES)?.getAttribute("data-shade")).toBe(String(RUN_MAP.graph.assets.nodes.find((n) => n.id === FCT_INVOICES)!.size))
    const revenue = host.querySelector("[data-region='domain:finance_revenue']")!
    expect(revenue.textContent).toContain("Revenue · ")
    expect(revenue.textContent).toMatch(/\d+ questions/)
  })
  it("wi_m3b_02 shows no raw ID anywhere on the map", async () => {
    await renderMap()
    const words = [...host.querySelectorAll("text")].map((t) => t.textContent ?? "")
    words.push(...[...host.querySelectorAll("[aria-label]")].map((e) => e.getAttribute("aria-label") ?? ""))
    for (const w of words) expect(displayProblems(w), w).toEqual([])
  })
  it("wi_m3b_02 the legend names each encoding as the frame does", async () => {
    await act(async () => root.render(<MapLegend />))
    const items = [...host.querySelectorAll("[data-legend]")].map((e) => e.querySelector(":scope > span")?.textContent?.trim())
    expect(items).toEqual([LEGEND.observed, LEGEND.golden, LEGEND.expected, LEGEND.ghost, LEGEND.deprecated, LEGEND.agent, LEGEND.step, LEGEND.shade])
  })
})

describe("wi_m3b_02 keyboard, minimap and the empty map (AC-WI-M3b-02.4)", () => {
  it("wi_m3b_02 makes each node focusable and shows its tooltip on focus as on hover", async () => {
    await renderMap()
    const nodes = [...host.querySelectorAll<SVGGElement>("[data-node-id]")]
    expect(nodes.length).toBeGreaterThan(0)
    for (const n of nodes) expect(n.getAttribute("tabindex")).toBe("0")
    // React's onFocus and onBlur listen for focusin and focusout.
    await act(async () => node(FCT_INVOICES)!.dispatchEvent(new FocusEvent("focusin", { bubbles: true })))
    const tip = () => document.querySelector<HTMLElement>("[role='tooltip']")
    expect(tip()?.textContent).toContain("fct_invoices_v1")
    await act(async () => node(FCT_INVOICES)!.dispatchEvent(new FocusEvent("focusout", { bubbles: true })))
    expect(tip()).toBeNull()
    await act(async () => node(AGENT_REVENUE)!.dispatchEvent(new MouseEvent("mouseover", { bubbles: true, clientX: 10, clientY: 10 })))
    expect(tip()?.textContent).toContain("Revenue agent")
  })
  it("wi_m3b_02 centres the main view on the node chosen on the minimap", async () => {
    await renderMap()
    const mini = host.querySelector<SVGSVGElement>("[data-testid='g1e-map-minimap'] svg")!
    type Geom = Parameters<typeof computeMiniGeom>
    const { points, rects, viewport } = JSON.parse(mini.closest("[data-testid='g1e-map-minimap']")!.getAttribute("data-geom")!) as {
      points: (Geom[0][number] & { id: string })[]; rects: Geom[1]; viewport: Geom[2]
    }
    const target = points.find((p) => p.id === MV_REVENUE)!
    const geom = computeMiniGeom(points, rects, viewport)
    // jsdom's boxes sit at 0,0: a client point is the minimap's own point.
    const px = 6 + (target.x - geom.minX) * geom.scale
    const py = 6 + (target.y - geom.minY) * geom.scale
    // jsdom has no PointerEvent: React reads a pointerdown's coordinates from any MouseEvent.
    await act(async () => mini.dispatchEvent(new MouseEvent("pointerdown", { bubbles: true, clientX: px, clientY: py })))
    const camera = host.querySelector("[data-camera]")!
    const [x, y, k] = camera.getAttribute("data-camera")!.split(",").map(Number)
    const { width, height } = JSON.parse(camera.getAttribute("data-size")!) as { width: number; height: number }
    expect(x + target.x * k).toBeCloseTo(width / 2, 0)
    expect(y + target.y * k).toBeCloseTo(height / 2, 0)
  })
  it("wi_m3b_02 says No assets on this map yet for an empty graph", async () => {
    const empty = { ...RUN_MAP.graph, assets: { nodes: [], edges: [], truncated: false }, domains: { nodes: [], edges: [], truncated: false }, node_count: 0 }
    await act(async () => root.render(<EstateMap graph={empty} label="Run map" words={MAP_WORDS} nameOf={nodeName} />))
    expect(host.textContent).toContain(NO_ASSETS)
    expect(host.querySelector("svg [data-node-id]")).toBeNull()
  })
  it("wi_m3b_02 draws an asset you can't read as an unlabelled grey dot", async () => {
    await renderMap({ hidden: new Set(["table:sales.mv_orders"]) })
    const dot = node("table:sales.mv_orders")!
    expect(dot.getAttribute("data-hidden")).toBe("true")
    expect(dot.querySelector("text")).toBeNull()
    expect(dot.getAttribute("aria-label")).toBe("An asset you can't read")
  })
})
