// @vitest-environment jsdom
/**
 * PathFlow lays out from its container's own width. At or above FLOW_NARROW_BELOW the layers run left to right (the
 * columns, with edges); below it they run top to bottom: one row per layer in CM-1's order, the two sides aligned, the
 * step and the word on each node, the first divergence marked on both sides, a quiet layer as one thin row, and no
 * horizontal scrolling. The switch follows a resize. Synthetic data only.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { InventoryLine, InventoryRow, ObservationView, PathEvent, QuestionDetail } from "@/types"
import { compareOf } from "./compare-model"
import { FLOW_NARROW_BELOW, flowOfCompare } from "./flow-model"
import { COMPARE_BAND_EMPTY, COMPARE_NOT_PLACED } from "./compare-copy"
import { PathFlow } from "./PathFlow"

const line = (over: Partial<InventoryLine>): InventoryLine => ({
  kind: "read", ref: null, asset_kind: "table", columns: [], row_count: null, sql: null, measure: null, group_by: [],
  time_grain: null, behaviour: null, ...over,
})
const row = (over: Partial<InventoryRow>): InventoryRow => ({
  group: "looked", kind: "read", expected: null, observed: null, grade: "matched", check_id: null, reason: null,
  uncalibrated: false, ...over,
})
const event = (seq: number, ref: string): PathEvent => ({ seq, kind: "sql_table", ref, label: ref, at: null })

const MV = "metric_view:finance.mv_revenue"
const FCT = "table:finance.fct_refunds"
const YIELD = "table:finance.commercial_yield"
const observation = {
  repeat: 1,
  inventory: [
    row({ kind: "read", expected: line({ ref: MV, asset_kind: "metric_view" }), observed: line({ ref: MV, asset_kind: "metric_view" }), grade: "matched" }),
    row({ kind: "read", expected: line({ ref: FCT }), grade: "missing", check_id: "citation_match", reason: "expected_source_not_cited" }),
    row({ kind: "read", expected: line({ ref: YIELD }), grade: "missing" }),
  ],
  path: [event(1, MV), event(2, YIELD)],
} as unknown as ObservationView
const detail = {
  held_out: false, diagnosis: null, recommendation_ids: [],
  sources: { outcome: "fail", answer_status: "checked", repeat: 1, expected: [], cited: [], extra: [], missing: [],
    per_repeat: [{ repeat: 1, outcome: "fail", expected: [], cited: [], extra: [],
      missing: [{ kind: "table_or_metric_view", ref: "finance.fct_refunds" }, { kind: "table_or_metric_view", ref: "finance.commercial_yield" }] }] },
} as unknown as QuestionDetail

/** The container's width, as the layout measures it (jsdom has no layout: the test sets clientWidth). */
let width = 0
const resizers: ((entries: unknown[]) => void)[] = []
let host: HTMLDivElement
let root: Root

beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  width = 0
  resizers.length = 0
  Object.defineProperty(HTMLElement.prototype, "clientWidth", { configurable: true, get: () => width })
  vi.stubGlobal("ResizeObserver", class {
    constructor(cb: (entries: unknown[]) => void) { resizers.push(cb) }
    observe() {}
    disconnect() {}
  })
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(() => {
  act(() => root.unmount())
  host.remove()
  vi.unstubAllGlobals()
  delete (HTMLElement.prototype as { clientWidth?: number }).clientWidth
})

async function draw(px: number) {
  width = px
  const model = flowOfCompare(compareOf(observation, detail, null))
  await act(async () => root.render(<PathFlow model={model} picked={null} onPick={() => {}} />))
}
const $ = (sel: string) => host.querySelector<HTMLElement>(sel)
const all = (sel: string) => [...host.querySelectorAll<HTMLElement>(sel)]

describe("W41: the layout follows the container's own width", () => {
  it("at the threshold and above, the layers run left to right, with every column and the edges", async () => {
    await draw(FLOW_NARROW_BELOW)
    expect($("[data-testid='g1e-flow']")?.dataset.layout).toBe("wide")
    expect(all("[data-testid='g1e-flow-column']")).toHaveLength(9)
    expect(all("[data-testid='g1e-flow-row']")).toHaveLength(0)
    expect($("[data-testid='g1e-flow']")?.className).toContain("overflow-x-auto")
  })

  it("just below the threshold, the layers run top to bottom, one row per band in CM-1's order, no columns", async () => {
    await draw(FLOW_NARROW_BELOW - 1)
    expect($("[data-testid='g1e-flow']")?.dataset.layout).toBe("narrow")
    expect(all("[data-testid='g1e-flow-column']")).toHaveLength(0)
    const rows = all("[data-testid='g1e-flow-row']").map((r) => r.dataset.columnLabel)
    expect(rows).toEqual(["Domains", "Sub-domains", "Pages", "Genie Agents and dashboards", "Metric views", "Tables and views", "Skills and MCP servers"])
  })

  it("a narrow flow never scrolls sideways: no overflow class on its root, and the two sides sit in one row", async () => {
    await draw(560)
    const root560 = $("[data-testid='g1e-flow']")!
    expect(root560.className).not.toContain("overflow-x")
    const metric = all("[data-testid='g1e-flow-row']").find((r) => r.dataset.columnLabel === "Metric views")!
    // Two sides, aligned in one grid: What happened on the left, What should have happened on the right.
    expect(metric.querySelectorAll(":scope > div > div")).toHaveLength(2)
    expect(all("[data-testid='g1e-flow-row'] button").length).toBeGreaterThanOrEqual(2)
  })

  it("the Answer column is never off-screen in the narrow layout, because it is not a column there", async () => {
    await draw(560)
    expect(all("[data-column-label='Answer']")).toHaveLength(0)
  })

  it("marks the first divergence on its row, and the nodes on both sides of that row carry the ring", async () => {
    await draw(560)
    const diverged = all("[data-testid='g1e-flow-row'][data-diverges='true']")
    expect(diverged.map((r) => r.dataset.columnLabel)).toEqual(["Tables and views"])
    expect(diverged[0].querySelector("[data-testid='g1e-flow-diverges']")).not.toBeNull()
    const sides = [...diverged[0].querySelectorAll<HTMLElement>("button, [role='img']")]
    expect(sides.length).toBeGreaterThanOrEqual(2)
    expect(sides.every((n) => n.className.includes("ring-1"))).toBe(true)
  })

  it("draws a quiet layer as one thin row with its name and one quiet line, and never as a tall empty band", async () => {
    await draw(560)
    const quiet = all("[data-testid='g1e-flow-row'][data-quiet='true']")
    expect(quiet).toHaveLength(5)
    expect(quiet.every((r) => r.querySelectorAll("button").length === 0)).toBe(true)
    // The Domains and Sub-domains rows say the domains can't be placed (no placement); the Metric views row says it's empty.
    expect(quiet[0].textContent).toContain(COMPARE_NOT_PLACED)
    expect(quiet.find((r) => r.dataset.columnLabel === "Metric views") ?? null).toBeNull()
    expect(all("[data-testid='g1e-flow-row'][data-column-label='Skills and MCP servers']")[0]?.textContent).toContain(COMPARE_BAND_EMPTY)
  })

  it("keeps each node's step and word, in the narrow layout too", async () => {
    await draw(560)
    const observedMetric = all("[data-testid='g1e-compare-observed']").find((n) => n.dataset.columnLabel === "Metric views")!
    // The read matches the inventory. This repeat lists no direct citations.
    expect(observedMetric.getAttribute("aria-label")).toBe("Metric views: mv_revenue. Matched, step 1.")
    const expectations = all("[data-testid='g1e-compare-expected']").map((n) => n.textContent).join(" ")
    expect(expectations).toContain("Read, not cited")
    expect(expectations).toContain("No read observed")
  })

  it("switches the layout when the container resizes, measured from its own width", async () => {
    await draw(900)
    expect($("[data-testid='g1e-flow']")?.dataset.layout).toBe("wide")
    width = 500
    await act(async () => resizers.forEach((cb) => cb([])))
    expect($("[data-testid='g1e-flow']")?.dataset.layout).toBe("narrow")
    width = 900
    await act(async () => resizers.forEach((cb) => cb([])))
    expect($("[data-testid='g1e-flow']")?.dataset.layout).toBe("wide")
  })
})
