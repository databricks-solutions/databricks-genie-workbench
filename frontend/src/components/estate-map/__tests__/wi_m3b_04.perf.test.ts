/**
 * Performance of the ported layout and culler on synthetic
 * estates. Passthrough at 600 nodes and culled rendering at 2,000 nodes each finish within the
 * Proposed budget below.
 *
 * The budget is PROPOSED, not accepted. It was set on 2026-11-24 from the medians of 7 runs
 * on a developer laptop (Apple Silicon, Node 25): about 1.2 ms for the 600-node passthrough
 * and about 3 ms for the 2,000-node cull, each including model build and layout. The budget
 * leaves roughly 40 to 50 times headroom for shared CI runners. Tighten it once CI timings
 * are known.
 */
import { describe, expect, it } from "vitest"
import { buildEstateModel } from "../estateGraphModel"
import { cullToViewport, layoutTree, type ViewportRect } from "../ontologyTreeLayout"
import { UNCAPPED_LAYOUT, expandAll, syntheticGraph } from "./fixtures/syntheticGraph"

/** Proposed budget (ms), per run, for model build + layout + cull. */
const PROPOSED_BUDGET_MS = {
  passthrough600: 50,
  culled2000: 150,
} as const

const RUNS = 7

function median(xs: number[]): number {
  const s = [...xs].sort((a, b) => a - b)
  return s[Math.floor(s.length / 2)]
}

/** Build, lay out and cull one synthetic estate; return the elapsed ms and the culled counts. */
function renderPass(total: number, viewport: ViewportRect | null) {
  const graph = syntheticGraph(total)
  const t0 = performance.now()
  const model = buildEstateModel(graph)
  const l = layoutTree(model, expandAll(model), new Map(), UNCAPPED_LAYOUT)
  const out = cullToViewport(l.nodes, l.spineLinks, l.crossLinks, viewport)
  const ms = performance.now() - t0
  return { ms, laid: l.nodes, kept: out.nodes }
}

function timed(total: number, viewport: ViewportRect | null) {
  renderPass(total, viewport) // warm-up (JIT)
  const runs = Array.from({ length: RUNS }, () => renderPass(total, viewport))
  return { median: median(runs.map((r) => r.ms)), last: runs[runs.length - 1] }
}

describe("wi_m3b_04 performance: Proposed budget", () => {
  it("WI-M3b-04 wi_m3b_04 passes 600 nodes through within the Proposed budget", () => {
    const viewport: ViewportRect = { x1: -400, y1: -300, x2: 400, y2: 300 }
    const { median: ms, last } = timed(600, viewport)
    expect(last.laid.length).toBe(600)
    expect(last.kept).toBe(last.laid) // passthrough: the same array
    console.info(`wi_m3b_04 passthrough600 median ${ms.toFixed(2)} ms (budget ${PROPOSED_BUDGET_MS.passthrough600} ms)`)
    expect(ms).toBeLessThan(PROPOSED_BUDGET_MS.passthrough600)
  })

  it("WI-M3b-04 wi_m3b_04 culls 2,000 nodes within the Proposed budget", () => {
    // Frame the first sub-domain: its row of assets is what the camera would show.
    const probe = renderPass(2000, null)
    const sub = probe.laid.find((n) => n.type === "subdomain")!
    const viewport: ViewportRect = { x1: sub.x - 400, y1: sub.y - 300, x2: sub.x + 400, y2: sub.y + 300 }
    const { median: ms, last } = timed(2000, viewport)
    expect(last.laid.length).toBe(2000)
    expect(last.kept.length).toBeGreaterThan(0)
    expect(last.kept.length).toBeLessThan(2000)
    console.info(`wi_m3b_04 culled2000 median ${ms.toFixed(2)} ms (budget ${PROPOSED_BUDGET_MS.culled2000} ms)`)
    expect(ms).toBeLessThan(PROPOSED_BUDGET_MS.culled2000)
  })
})
