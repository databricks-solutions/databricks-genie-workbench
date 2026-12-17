// @vitest-environment jsdom
/**
 * The path as a flow through the layers. Nine columns always (the question, the seven layer bands in CM-1's order,
 * the answer); the first divergence marked in both rows at one column; a column the path didn't touch quiet; the observed
 * path's edges numbered by step; every node's accessible name carries its word. Synthetic data only.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { InventoryLine, InventoryRow, ObservationView, PathEvent, QuestionDetail } from "@/types"
import { compareOf } from "./compare-model"
import { columnOf, divergenceOf, firstDivergence, flowOfCompare } from "./flow-model"
import { PathFlow } from "./PathFlow"
import { SOURCE_FACT_WORDS } from "../questions/source-words"

const line = (over: Partial<InventoryLine>): InventoryLine => ({
  kind: "read", ref: null, asset_kind: "table", columns: [], row_count: null, sql: null, measure: null, group_by: [],
  time_grain: null, behaviour: null, ...over,
})
const row = (over: Partial<InventoryRow>): InventoryRow => ({
  group: "looked", kind: "read", expected: null, observed: null, grade: "matched", check_id: null, reason: null,
  uncalibrated: false, ...over,
})
const event = (seq: number, ref: string, kind: PathEvent["kind"] = "sql_table"): PathEvent => ({ seq, kind, ref, label: ref, at: null })

const MV = "metric_view:finance.mv_revenue"
const FCT = "table:finance.fct_refunds"
const YIELD = "table:finance.commercial_yield"

// The answer used the metric view (step 1) and read commercial_yield (step 2) without citing it; it missed fct_refunds.
const observation = {
  repeat: 1,
  inventory: [
    row({ kind: "read", group: "looked", expected: line({ ref: MV, asset_kind: "metric_view" }), observed: line({ ref: MV, asset_kind: "metric_view" }), grade: "matched" }),
    row({ kind: "read", group: "looked", expected: line({ ref: FCT }), grade: "missing", check_id: "citation_match", reason: "expected_source_not_cited" }),
    row({ kind: "read", group: "looked", expected: line({ ref: YIELD }), grade: "missing" }),
  ],
  path: [event(1, MV), event(2, YIELD)],
} as unknown as ObservationView
const detail = {
  held_out: false, diagnosis: null, recommendation_ids: [],
  sources: { outcome: "fail", answer_status: "checked", repeat: 1, expected: [], cited: [], extra: [], missing: [],
    per_repeat: [{ repeat: 1, outcome: "fail", expected: [], cited: [], extra: [],
      missing: [{ kind: "table_or_metric_view", ref: "finance.fct_refunds" }, { kind: "table_or_metric_view", ref: "finance.commercial_yield" }] }] },
} as unknown as QuestionDetail

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(() => {
  act(() => root.unmount())
  host.remove()
  vi.restoreAllMocks()
})

async function draw(model = flowOfCompare(compareOf(observation, detail, null))) {
  await act(async () => root.render(<PathFlow model={model} picked={null} onPick={() => {}} />))
}
const all = (testId: string) => [...host.querySelectorAll<HTMLElement>(`[data-testid='${testId}']`)]

describe("HW-1: the path as a flow through the layers", () => {
  it("draws every column, the question first and the answer last, the layer bands between in CM-1's order", async () => {
    await draw()
    const columns = all("g1e-flow-column").map((c) => c.dataset.columnLabel)
    expect(columns).toEqual(["Question", "Domains", "Sub-domains", "Pages", "Genie Agents and dashboards", "Metric views", "Tables and views", "Skills and MCP servers", "Answer"])
  })

  it("puts each node in its layer's column, in both rows, and marks the first divergence in both at the same column", async () => {
    await draw()
    const observed = all("g1e-compare-observed")
    const expected = all("g1e-compare-expected")
    // Metric view (matched) in its column; the read-but-not-cited table in the Tables column on the observed row too.
    expect(observed.map((n) => [n.dataset.columnLabel, n.dataset.grade])).toEqual([["Metric views", "matched"], ["Tables and views", "missing"]])
    expect(expected.map((n) => [n.dataset.columnLabel, n.dataset.grade])).toEqual([["Metric views", "matched"], ["Tables and views", "missing"], ["Tables and views", "missing"]])
    // The first divergence is the table column, the same in both rows.
    const diverged = all("g1e-flow-diverges").map((d) => d.closest("[data-testid='g1e-flow-column']")?.getAttribute("data-column-label"))
    expect(diverged).toEqual(["Tables and views"])
  })

  it("names each node by its word: the source's fact, never colour alone", async () => {
    await draw()
    const [observedMetric, observedTable] = all("g1e-compare-observed")
    expect(observedMetric.getAttribute("aria-label")).toContain(SOURCE_FACT_WORDS.cited)
    expect(observedMetric.getAttribute("aria-label")).toContain("step 1")
    // The table the path read, not cited: its word says so, and its step is the path's.
    expect(observedTable.getAttribute("aria-label")).toContain(SOURCE_FACT_WORDS.read_not_cited)
    expect(observedTable.getAttribute("aria-label")).toContain("step 2")
  })

  it("numbers the observed path's edges by step, and draws the expected route dashed", async () => {
    await draw()
    const observedEdges = [...host.querySelectorAll("[data-edge='observed']")]
    expect(observedEdges).toHaveLength(1)
    expect(observedEdges[0].textContent).toBe("step 2")
    expect(host.querySelectorAll("[data-edge='golden']")).toHaveLength(2)
  })

  it("draws a column the path didn't touch as a quiet column with its name and one quiet line, never dropped", async () => {
    await draw()
    const quiet = all("g1e-compare-band-empty")
    // Domains, Sub-domains, Pages, Skills and MCP servers, and the Genie Agents band: nothing on either side.
    expect(quiet.length).toBe(5)
    expect(quiet[0].textContent).toBeTruthy()
  })

  it("says a domain is not placed when the run's map isn't built, and draws no domain node", async () => {
    await draw()
    expect(all("g1e-compare-not-placed").length).toBe(1)
    expect(all("g1e-compare-observed").some((n) => n.dataset.columnLabel === "Domains")).toBe(false)
  })
})

describe("HW-1: the divergence is the first column a miss or a failed check reached", () => {
  it("is the layer column of the earliest miss, in the layer order", () => {
    const model = compareOf(observation, detail, null)
    expect(firstDivergence(model.rows)).toBe(columnOf(model.rows.find((r) => r.grade === "missing")!))
    expect(firstDivergence([])).toBeNull()
    expect(divergenceOf([...flowOfCompare(model).expected])).toBe(firstDivergence(model.rows))
  })
})
