// @vitest-environment jsdom
/**
 * Lane Q27l (CM-5 (a)): Compare, the question panel's third view. Two graphs side by side in the layer order; a node
 * opens its note (what happened, grade and check, cause, fix, the step); a text view says the same in words; a snippet
 * is shown, not judged; MCP and skill use is "not observable yet". Behaviour only. Synthetic data only.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { InventoryLine, InventoryRow, ObservationView, OntologyGraph, OntologyGraphNode, PathEvent, QuestionDetail, RepeatSources, RunMap } from "@/types"

const api = vi.hoisted(() => ({ getGenieOneEvalRunMap: vi.fn() }))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { ApiError } from "@/lib/api"
import { PathCompare } from "./PathCompare"
import { COMPARE_BAND_EMPTY, COMPARE_SNIPPET_NO_TEXT, COMPARE_TOOLS_EXPECTED_NONE, COMPARE_TOOLS_OBSERVED_NONE } from "./compare-copy"
import { SOURCE_FACT_WORDS } from "../questions/source-words"

const MV = "metric_view:finance.mv_revenue"
const FCT = "table:finance.fct_refunds"
const NODE_MV = "table:finance.mv_revenue"

const line = (over: Partial<InventoryLine>): InventoryLine => ({
  kind: "read", ref: null, asset_kind: "table", columns: [], row_count: null, sql: null, measure: null, group_by: [],
  time_grain: null, behaviour: null, ...over,
})
const row = (over: Partial<InventoryRow>): InventoryRow => ({
  group: "looked", kind: "read", expected: null, observed: null, grade: "matched", check_id: null, reason: null,
  uncalibrated: false, ...over,
})
const event = (seq: number, ref: string): PathEvent => ({ seq, kind: "sql_table", ref, label: "mv_revenue", at: null })

const INVENTORY: InventoryRow[] = [
  row({ expected: line({ ref: MV, asset_kind: "metric_view" }), observed: line({ ref: MV, asset_kind: "metric_view" }), grade: "matched", check_id: "rows_match" }),
  row({ expected: line({ ref: FCT }), grade: "missing", check_id: "citation_match" }),
  row({ observed: line({ ref: "table:sales.mv_orders", scope: "out" }), grade: "extra" }),
  row({ kind: "snippet", group: "looked", observed: line({ kind: "snippet", ref: "source-1249baaa", asset_kind: null }), grade: "not_checked", reason: "shown_only" }),
]
const PATH: PathEvent[] = [event(1, MV), event(2, "table:sales.mv_orders")]
const OBSERVATION = { repeat: 1, inventory: INVENTORY, path: PATH } as unknown as ObservationView
const DETAIL = { run_id: "run-1", question_id: "q-1", held_out: false, diagnosis: null, recommendation_ids: [] } as unknown as QuestionDetail
const GRAPH: OntologyGraph = {
  domains: { nodes: [], edges: [], truncated: false },
  assets: { nodes: [{ id: NODE_MV, label: "mv_revenue", kind: "metric_view", x: 0, y: 0, size: 1 } as OntologyGraphNode], edges: [], truncated: false },
  layout: "tree", node_count: 1, edge_count: 0, state: "fresh",
}
const RUN_MAP_BODY: RunMap = { run_id: "r", scope: "run", status: "ready", graph: GRAPH, questions: [], reason: null }

let host: HTMLDivElement
let root: Root
const $ = (id: string) => host.querySelector<HTMLElement>(`[data-testid='${id}']`)
const all = (id: string) => [...host.querySelectorAll<HTMLElement>(`[data-testid='${id}']`)]
async function settle() {
  await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
  await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
}
/** The words of one layer column (HW-1's flow): its header and every cell under it. */
function bandText(label: string): string {
  return [...host.querySelectorAll<HTMLElement>(`[data-column-label='${label}']`)].map((el) => el.textContent ?? "").join("")
}
async function renderCompare(observation: ObservationView | null = OBSERVATION, detail: QuestionDetail = DETAIL) {
  api.getGenieOneEvalRunMap.mockResolvedValue({ built: true, data: RUN_MAP_BODY })
  await act(async () => root.render(<PathCompare runId="run-1" detail={detail} observation={observation} onForbidden={() => {}} onShowStrip={() => {}} />))
  await settle()
}

beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
  api.getGenieOneEvalRunMap.mockReset()
})
afterEach(() => {
  act(() => root.unmount())
  host.remove()
})

describe("CS-1: a source match and the observed agent route are separate", () => {
  const agent = { kind: "agent", ref: "finance", name: "Finance", label: null } as const
  const table = { kind: "table_or_metric_view", ref: "main.finance.sales", label: "Sales" } as const
  const other = { ...table, ref: "main.finance.net", label: null }
  const expected = line({ kind: "agent", asset_kind: "genie_agent", ref: agent.ref })
  const noHandoff = row({ group: "did", kind: "agent", expected, grade: "missing" })
  const pass: RepeatSources = { repeat: 1, outcome: "pass", expected: [agent], cited: [table], missing: [], extra: [] }

  async function draw(own: Partial<RepeatSources>, route: InventoryRow = noHandoff) {
    const sources = { ...pass, ...own }
    const inventory = [route, row({ observed: line({ ref: table.ref, observed_by: "citation" }), grade: "extra" })]
    await renderCompare({ ...OBSERVATION, inventory, path: [] }, {
      ...DETAIL,
      // A pass on a different attempt must never supply this attempt's evidence.
      sources: { ...pass, repeat: 2, answer_status: "checked", per_repeat: [{ ...pass, repeat: 2 }, sources] },
    })
    return all("g1e-compare-expected").find((e) => e.dataset.columnLabel === "Genie Agents and dashboards")!
  }

  it.each([
    { outcome: "not_evaluable", expected: [agent], missing: [] },
    { outcome: "fail", expected: [agent, other], missing: [other] },
  ] as const)("doesn't turn an absent agent receipt into a match or a cause ($outcome)", async ({ outcome, expected, missing }) => {
    const node = await draw({ outcome, expected: [...expected], missing: [...missing] })
    expect(node.dataset.grade).toBe("not_checked")
    expect(node.getAttribute("aria-label")).toBe("Genie Agents and dashboards: Finance. Source unconfirmed.")
    expect(all("g1e-flow-diverges").map((n) => n.closest("[data-column-label]")?.getAttribute("data-column-label")))
      .toEqual(missing.length ? ["Tables and views"] : [])
    await act(async () => node.click())
    expect($("g1e-compare-note")?.textContent).toContain("Source unconfirmed.")
    await act(async () => host.querySelector<HTMLButtonElement>("button[aria-pressed='false']")!.click())
    expect($("g1e-compare-text")?.textContent).toContain("Finance expected; no use recorded. Source unconfirmed.")
  })

  it("shows an accepted table match without fabricating an agent handoff or a failed check", async () => {
    const node = await draw({})
    expect(node.dataset.grade).toBe("matched")
    expect(node.getAttribute("aria-label")).toBe("Genie Agents and dashboards: Finance. Matched via table.")
    expect($("g1e-flow-diverges")).toBeNull()
    expect(all("g1e-compare-observed").map((n) => n.dataset.columnLabel)).toEqual(["Tables and views"])
    await act(async () => node.click())
    expect($("g1e-compare-note")?.textContent).toContain("doesn't prove Genie One used the agent")
  })

  it("doesn't erase a separate route check when the source is satisfied", async () => {
    const node = await draw({}, { ...noHandoff, check_id: "route_match" })
    expect(node.dataset.grade).toBe("missing")
    expect(node.getAttribute("aria-label")).toBe("Genie Agents and dashboards: Finance. Missing.")
    await act(async () => node.click())
    expect($("g1e-compare-note")?.textContent).toContain("Route")
  })

  it("keeps a direct citation on a partial failure and an explicit miss on its own attempt", async () => {
    const direct = { ...noHandoff, observed: { ...expected, observed_by: "citation" as const }, grade: "not_checked" as const }
    const node = await draw({ outcome: "fail", expected: [agent, other], cited: [agent], missing: [other] }, direct)
    expect(node.dataset.grade).toBe("matched")
    expect(node.getAttribute("aria-label")).toBe("Genie Agents and dashboards: Finance. Matched.")
    const miss = await draw({ outcome: "fail", missing: [agent], extra: [table] })
    expect(miss.dataset.grade).toBe("missing")
    expect(miss.getAttribute("aria-label")).toBe("Genie Agents and dashboards: Finance. No read observed.")
  })
})

describe("lane Q27l CM-5 (a): Compare in the question panel", () => {
  it("draws what happened beside what should have happened, each node with its grade in words", async () => {
    await renderCompare()
    const graph = $("g1e-compare-graph")!
    expect(graph.getAttribute("role")).toBe("group")
    const observed = all("g1e-compare-observed")
    const expected = all("g1e-compare-expected")
    expect(observed.map((b) => b.getAttribute("data-grade"))).toEqual(["matched", "extra_out"])
    expect(expected.map((b) => b.getAttribute("data-grade"))).toEqual(["matched", "missing"])
    // A match need not be a direct citation.
    expect(observed[0].getAttribute("aria-label")).toContain(SOURCE_FACT_WORDS.cited)
    expect(observed[0].getAttribute("aria-label")).toContain("step 1")
    // No read of the missed table is recorded on this path.
    expect(expected[1].textContent).toContain(SOURCE_FACT_WORDS.not_used)
  })

  it("opens a note on a node: what happened, its grade and check, the cause and the fix", async () => {
    await renderCompare()
    expect($("g1e-compare-note")).toBeNull()
    await act(async () => all("g1e-compare-observed")[0].click())
    const note = $("g1e-compare-note")!
    expect(note.textContent).toContain("Step 1")
    expect(note.textContent).toContain(SOURCE_FACT_WORDS.cited)
    expect(note.textContent).toContain("No cause is recorded")
    expect(note.textContent).toContain("No fix is recorded")
    expect(all("g1e-compare-observed")[0].getAttribute("aria-pressed")).toBe("true")
    await act(async () => all("g1e-compare-observed")[0].click())
    expect($("g1e-compare-note")).toBeNull()
  })

  it("keeps the chosen node in view and returns focus to it when the note closes", async () => {
    await renderCompare()
    const first = all("g1e-compare-observed")[0]
    const next = all("g1e-compare-expected")[1]
    for (const node of [first, next]) {
      node.scrollIntoView = vi.fn()
      node.focus()
      await act(async () => node.click())
      expect(document.activeElement).toBe(node)
      expect(node.scrollIntoView).toHaveBeenCalledWith(expect.objectContaining({ block: "nearest" }))
    }
    const close = $("g1e-compare-note")!.querySelector("button")!
    close.focus()
    await act(async () => close.click())
    expect($("g1e-compare-note")).toBeNull()
    expect(document.activeElement).toBe(next)
    expect(first.scrollIntoView).toHaveBeenCalledTimes(1)
  })

  it("links all suggestions for the question, never the first ID for an individual node", async () => {
    api.getGenieOneEvalRunMap.mockResolvedValue({ built: true, data: RUN_MAP_BODY })
    const onOpenFix = vi.fn()
    const onOpenFixes = vi.fn()
    const props = { runId: "run-1", detail: { ...DETAIL, recommendation_ids: ["a", "b"] },
      observation: OBSERVATION, onForbidden: vi.fn(), onShowStrip: vi.fn(), onOpenFix }
    await act(async () => root.render(<PathCompare {...props} />))
    await act(async () => all("g1e-compare-observed")[0].click())
    expect($("g1e-compare-note")?.textContent).toContain("2 related fixes")
    expect($("g1e-compare-open-fix")).toBeNull()
    await act(async () => root.render(<PathCompare {...props} onOpenFixes={onOpenFixes} />))
    expect($("g1e-compare-open-fix")?.textContent).toBe("Review 2 related fixes")
    await act(async () => $("g1e-compare-open-fix")!.click())
    expect(onOpenFixes).toHaveBeenCalledWith(["a", "b"])
    expect(onOpenFix).not.toHaveBeenCalled()
    await act(async () => root.render(<PathCompare {...props} runId="other" onOpenFixes={onOpenFixes} />))
    expect($("g1e-compare-open-fix")).toBeNull()
  })

  it("the text view says the same rows in words, in the same order", async () => {
    await renderCompare()
    await act(async () => host.querySelector<HTMLButtonElement>("button[aria-pressed]:not([aria-pressed='true'])")!.click())
    const items = [...(all("g1e-compare-text")[0]?.querySelectorAll("li") ?? [])]
    // Three rows in the layer order, then the snippet, shown and not judged.
    expect(items.map((li) => li.textContent ?? "")).toHaveLength(4)
    expect(items[0].textContent).toContain("step 1")
    expect(items[1].textContent).toContain(SOURCE_FACT_WORDS.not_used)
    expect(items[3].textContent).toContain("shown, not judged")
    expect($("g1e-compare-graph")).toBeNull()
  })

  it("shows a snippet as shown, not judged, and says once that no text was returned", async () => {
    await renderCompare()
    const snippets = $("g1e-compare-snippets")!
    expect(snippets.textContent).toContain("Knowledge snippets: shown, not judged")
    expect(snippets.textContent).toContain("Knowledge snippet")
    expect(snippets.textContent?.split(COMPARE_SNIPPET_NO_TEXT).length).toBe(2)
    expect(snippets.textContent).not.toContain("source-1249baaa")
    expect(all("g1e-compare-observed").some((b) => b.textContent?.includes("source-1249baaa"))).toBe(false)
  })

  it("shows a cited snippet's description and its cited text, two lines at most", async () => {
    const answer = "Revenue is up.\n\n<a id=\"source-snip-1\"></a>\n**Source 1: Knowledge snippet**\nA flight counts once per leg flown."
    const withText = { ...OBSERVATION, final_answer: answer,
      citations: [{ kind: "snippet", ref: "snip-1", label: "Flight-count notes", url: "" }],
      inventory: [...INVENTORY.filter((r) => r.kind !== "snippet"),
        row({ kind: "snippet", group: "looked", observed: line({ kind: "snippet", ref: "snip-1", asset_kind: null }), grade: "not_checked", reason: "shown_only" })],
      path: [...PATH, event(3, "snip-1", "citation")] } as unknown as ObservationView
    await renderCompare(withText)
    const items = all("g1e-compare-snippet")
    expect(items).toHaveLength(1)
    expect(items[0].textContent).toContain("Flight-count notes")
    expect(items[0].textContent).toContain("A flight counts once per leg flown.")
    expect($("g1e-compare-snippet-no-text")).toBeNull()
    expect(all("g1e-compare-snippet-text")[0].className).toContain("line-clamp-2")
  })

  it("draws every layer band in the layer order, an empty band as one quiet line, and a missed table even with no line for it", async () => {
    // No run map (a 404), an answer that used nothing, and the rule's missing list naming a table the inventory holds no
    // line for: the table is drawn in its band, and every other band is still drawn in the order.
    const detailWithMissing = { ...DETAIL, sources: { outcome: "fail", answer_status: "checked", repeat: 1, expected: [], cited: [], missing: [], extra: [],
      per_repeat: [{ repeat: 1, outcome: "fail", expected: [], cited: [], extra: [], missing: [{ kind: "table_or_metric_view", ref: "flight_operations", name: null, label: null }] }] } } as unknown as QuestionDetail
    api.getGenieOneEvalRunMap.mockRejectedValue(new ApiError("Not Found", 404))
    await act(async () => root.render(<PathCompare runId="run-1" detail={detailWithMissing} observation={{ repeat: 1, inventory: [], path: [] } as unknown as ObservationView}
      onForbidden={() => {}} onShowStrip={() => {}} />))
    await settle()
    // The flow's columns: the question, each layer band in CM-1's order, then the answer.
    const columns = [...host.querySelectorAll<HTMLElement>("[data-testid='g1e-flow-column']")].map((h) => h.dataset.columnLabel)
    expect(columns).toEqual(["Question", "Domains", "Sub-domains", "Pages", "Genie Agents and dashboards", "Metric views", "Tables and views", "Skills and MCP servers", "Answer"])
    expect(bandText("Tables and views")).toContain("flight_operations")
    expect(bandText("Tables and views")).toContain(SOURCE_FACT_WORDS.not_used)
    expect(bandText("Metric views")).toContain(COMPARE_BAND_EMPTY)
    expect(bandText("Genie Agents and dashboards")).toContain(COMPARE_BAND_EMPTY)
  })

  it("says MCP servers and skills are not observable yet, on each side", async () => {
    await renderCompare()
    expect($("g1e-compare-tools-observed")?.textContent).toBe(COMPARE_TOOLS_OBSERVED_NONE)
    expect($("g1e-compare-tools-expected")?.textContent).toBe(COMPARE_TOOLS_EXPECTED_NONE)
  })

  it("says so when the answer used nothing the inventory grades", async () => {
    await renderCompare({ repeat: 1, inventory: [], path: [] } as unknown as ObservationView)
    expect($("g1e-compare-empty")?.textContent).toContain("Nothing to compare")
  })
})
