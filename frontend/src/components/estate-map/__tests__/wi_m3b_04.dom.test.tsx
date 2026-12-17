// @vitest-environment jsdom
/**
 * The ported renderer pieces that need a DOM, opting into
 * jsdom by the directive above (the suite's default environment is node).
 *
 * - A 2,000-node synthetic estate with no viewport yet (the first measure pass) is not culled
 *   and paints without crashing (AC-WI-M3b-04.5's edge).
 * - The map's theme hook follows the applied <html>.dark class live (the theme-hook patch).
 * - The inspector renders read-only: no Approve or Dismiss.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it } from "vitest"
import { buildEstateModel } from "../estateGraphModel"
import { GraphInspector } from "../GraphInspector"
import { GraphMinimap } from "../GraphMinimap"
import { GraphTooltip, assembleTooltip } from "../GraphTooltip"
import { domainTintFor, graphTokens } from "../graphTokens"
import { cullToViewport, layoutTree, viewportContentRect } from "../ontologyTreeLayout"
import { useAppliedTheme } from "../useAppliedTheme"
import { UNCAPPED_LAYOUT, expandAll, syntheticGraph } from "./fixtures/syntheticGraph"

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
  document.documentElement.classList.remove("dark")
})

describe("wi_m3b_04 first paint: 2,000 nodes with no viewport yet", () => {
  it("WI-M3b-04 wi_m3b_04 applies no culling on first paint and paints every node without crashing", async () => {
    const model = buildEstateModel(syntheticGraph(2000))
    const l = layoutTree(model, expandAll(model), new Map(), UNCAPPED_LAYOUT)
    expect(l.nodes.length).toBe(2000)

    // First measure pass: the camera has no size yet, so there is no viewport.
    const first = cullToViewport(l.nodes, l.spineLinks, l.crossLinks, null)
    expect(first.nodes).toBe(l.nodes)
    expect(first.spineLinks).toBe(l.spineLinks)
    expect(first.crossLinks).toBe(l.crossLinks)

    const tokens = graphTokens("light")
    const points = first.nodes.map((n) => ({
      x: n.x,
      y: n.y,
      color: domainTintFor(tokens, n.domainId) ?? tokens.typeFill[n.type],
    }))
    await act(async () => root.render(<GraphMinimap points={points} viewport={null} />))
    expect(host.querySelectorAll("circle").length).toBe(2000)

    // Once measured, the same scene culls to what the camera frames.
    const viewport = viewportContentRect({ x: 400, y: 300, k: 1 }, { width: 800, height: 600 })
    const measured = cullToViewport(l.nodes, l.spineLinks, l.crossLinks, viewport)
    expect(measured.nodes.length).toBeLessThan(2000)
  })

  it("WI-M3b-04 wi_m3b_04 shows a node's hover snippet over the painted scene", async () => {
    const model = buildEstateModel(syntheticGraph(2000))
    const node = model.nodes.find((n) => n.kind === "metric_view")!
    const data = assembleTooltip({
      typeLabel: "Metric View",
      name: node.label,
      description: node.description,
      meta: node.meta,
      fallbackDescription: "A curated set of business measures.",
    })
    await act(async () => root.render(<GraphTooltip data={data} x={20} y={20} tokens={graphTokens("dark")} />))
    const tip = host.querySelector<HTMLElement>('[role="tooltip"]')!
    expect(tip.textContent).toContain(node.label)
    expect(tip.textContent).toContain("A curated set of business measures.")
    expect(tip.style.pointerEvents).toBe("none")
  })
})

function ThemeProbe() {
  return <span data-theme={useAppliedTheme()} />
}

describe("wi_m3b_04 theme-hook patch: the map follows the applied theme", () => {
  it("WI-M3b-04 wi_m3b_04 re-renders when <html>.dark flips, from any toggle", async () => {
    await act(async () => root.render(<ThemeProbe />))
    const probe = () => host.querySelector("span")!.getAttribute("data-theme")
    expect(probe()).toBe("light")
    await act(async () => {
      document.documentElement.classList.add("dark")
    })
    expect(probe()).toBe("dark")
    await act(async () => {
      document.documentElement.classList.remove("dark")
    })
    expect(probe()).toBe("light")
  })
})

describe("wi_m3b_04 inspector: read-only", () => {
  it("WI-M3b-04 wi_m3b_04 shows the node and its relationships, with no Approve or Dismiss", async () => {
    await act(async () =>
      root.render(
        <GraphInspector
          data={{
            title: "Suggested Area 1",
            typeLabel: "Business area",
            description: "A grouping the estate suggests.",
            facts: ["3 assets"],
            meta: [["Owner", "synthetic"]],
            technical: [],
            relationships: [{ targetId: "a1", label: "asset_0001", verb: "contains", xdom: false }],
            isProposal: true,
            band: "High",
          }}
          onSelectRelationship={() => {}}
          onClose={() => {}}
        />,
      ),
    )
    const text = host.textContent ?? ""
    expect(text).toContain("Suggested Area 1")
    expect(text).toContain("High confidence")
    expect(text).toContain("asset_0001")
    const labels = [...host.querySelectorAll("button")].map((b) => b.textContent?.trim())
    expect(labels).not.toContain("Approve")
    expect(labels).not.toContain("Dismiss")
  })
})
