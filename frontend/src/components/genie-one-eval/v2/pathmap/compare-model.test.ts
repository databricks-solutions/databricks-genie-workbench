/**
 * Lane Q27l (CM-5 (a)): Compare's model. Each row is an inventory row, graded by its own grade, placed in the
 * layer order; a snippet is listed, never judged; wrong order is judged by the layers only; domains and
 * sub-domains are rows only when the run's map places the assets. Synthetic data only.
 */
import { describe, expect, it } from "vitest"
import type { InventoryLine, InventoryRow, ObservationView, OntologyGraph, OntologyGraphNode, PathEvent, QuestionDetail } from "@/types"
import { compareOf, placementOf } from "./compare-model"
import { bandOf } from "./map-layers"

const line = (over: Partial<InventoryLine>): InventoryLine => ({
  kind: "read", ref: null, asset_kind: "table", columns: [], row_count: null, sql: null, measure: null, group_by: [],
  time_grain: null, behaviour: null, ...over,
})
const row = (over: Partial<InventoryRow>): InventoryRow => ({
  group: "looked", kind: "read", expected: null, observed: null, grade: "matched", check_id: null, reason: null,
  uncalibrated: false, ...over,
})
const event = (seq: number, ref: string, kind: PathEvent["kind"] = "sql_table"): PathEvent => ({ seq, kind, ref, label: ref, at: null })
const observation = (inventory: InventoryRow[], path: PathEvent[] = []) => ({ inventory, path } as unknown as ObservationView)
const detail = (held_out = false) => ({ held_out, diagnosis: null, recommendation_ids: [] } as unknown as QuestionDetail)
const node = (id: string, kind: string, over: Partial<OntologyGraphNode> = {}): OntologyGraphNode => ({
  id, label: id.split(":").pop() ?? id, kind, x: 0, y: 0, size: 1, ...over,
})
const graphOf = (domains: OntologyGraphNode[], assets: OntologyGraphNode[]): OntologyGraph => ({
  domains: { nodes: domains, edges: [], truncated: false }, assets: { nodes: assets, edges: [], truncated: false },
  layout: "tree", node_count: domains.length + assets.length, edge_count: 0, state: "fresh",
})

const MV = "metric_view:finance.mv_revenue"
const FCT = "table:finance.fct_refunds"

describe("lane Q27l CM-5 (a): Compare's rows and grades", () => {
  it("grades each row by its inventory grade and scope, in its layer's band", () => {
    const model = compareOf(observation([
      row({ expected: line({ ref: MV, asset_kind: "metric_view" }), observed: line({ ref: MV, asset_kind: "metric_view" }), grade: "matched" }),
      row({ expected: line({ ref: FCT }), grade: "missing" }),
      row({ observed: line({ ref: "table:sales.mv_orders", scope: "out" }), grade: "extra" }),
      row({ observed: line({ ref: "table:finance.fct_invoices_v1", scope: "in" }), grade: "extra" }),
    ], [event(1, MV), event(2, "table:sales.mv_orders")]), detail(), null)
    expect(model.rows.map((r) => r.grade)).toEqual(["matched", "missing", "extra_out", "extra_in"])
    expect(model.rows[0].band).toBe(bandOf("metric_view"))
    expect(model.rows[0].observed?.seq).toBe(1)
    expect(model.rows[2].expected).toBeNull()
    expect(model.rows[2].observed?.seq).toBe(2)
  })

  it("mx1b keys a bare inventory ref to its map node: the path's step, and the node's name, by the one key rule", () => {
    const BARE = "syn_cat.syn_sch.aircraft"
    const NODE = `table:${BARE}`
    const graph = graphOf([], [node(NODE, "table", { label: "Synthetic aircraft" })])
    const model = compareOf(observation([
      row({ observed: line({ ref: BARE, scope: "in" }), grade: "extra" }),
    ], [event(1, NODE)]), detail(), graph)
    expect(model.rows[0].observed?.seq).toBe(1)
    expect(model.rows[0].observed?.key).toBe(NODE)
    expect(model.rows[0].observed?.label).toBe("Synthetic aircraft")
  })

  it("is failed when both sides are used and a check behind the line failed", () => {
    const model = compareOf(observation([
      row({ expected: line({ ref: FCT }), observed: line({ ref: FCT }), grade: "missing", check_id: "citation_match", reason: "stale" }),
    ], [event(1, FCT, "citation")]), detail(), null)
    expect(model.rows[0].grade).toBe("failed")
    expect(model.rows[0].fact).toBeNull() // The graph and text must not call a failed check a match.
    expect(model.rows[0].checkId).toBe("citation_match")
  })

  it("does not borrow a source match from a different turn or repeat", () => {
    const finance = line({ kind: "agent", ref: "finance", asset_kind: "genie_agent" })
    const attempt = { ...observation([row({ group: "did", kind: "agent", expected: finance, grade: "missing" })]), repeat: 1, turn: 1 }
    const agent = { kind: "agent", ref: "finance", label: null } as const
    const source = { outcome: "pass" as const, expected: [agent], cited: [agent], missing: [], extra: [] }
    for (const { turn, repeat } of [{ turn: 2, repeat: 1 }, { turn: 1, repeat: 2 }]) {
      const sources = { ...source, turn, repeat, answer_status: "checked" as const, per_repeat: [{ ...source, repeat }] }
      const [entry] = compareOf(attempt, { ...detail(), sources }, null).rows
      expect(entry).toMatchObject({ grade: "not_checked", fact: "unconfirmed", observed: null })
    }
  })

  it("holds a missing line out for a held-out question, and counts nothing against it", () => {
    const model = compareOf(observation([row({ expected: line({ ref: FCT }), grade: "missing" })]), detail(true), null)
    expect(model.rows[0].grade).toBe("held_out")
    expect(model.rows[0].heldOut).toBe(true)
  })

  it("marks wrong order by the layers only: a matched row reached before a layer that comes earlier", () => {
    const page = "page:00000000-0000-4000-8000-0000000000a1"
    const agent = "genie_agent:0123456789abcdef0123456789abcdef"
    const model = compareOf(observation([
      row({ kind: "agent", group: "did", expected: line({ kind: "agent", ref: agent, asset_kind: "genie_agent" }), observed: line({ kind: "agent", ref: agent, asset_kind: "genie_agent" }) }),
      row({ kind: "page", group: "looked", expected: line({ kind: "page", ref: page, asset_kind: null }), observed: line({ kind: "page", ref: page, asset_kind: null }) }),
    ], [event(1, agent, "handoff"), event(2, page, "citation")]), detail(), null)
    const byLayer = Object.fromEntries(model.rows.map((r) => [r.layer, r.wrongOrder]))
    expect(byLayer).toEqual({ genie_agent: false, page: true })
    expect(model.rows.find((r) => r.layer === "page")?.observed?.seq).toBe(2)
  })

  it("lists a snippet as shown, never as a graded row", () => {
    const model = compareOf(observation([
      row({ kind: "snippet", group: "looked", observed: line({ kind: "snippet", ref: "source-1249baaa", asset_kind: null }), grade: "not_checked", reason: "shown_only" }),
    ], [event(3, "source-1249baaa", "citation")]), detail(), null)
    expect(model.rows).toHaveLength(0)
    // No description and no text recorded: neither is invented, and the anchor is never shown.
    expect(model.snippets).toEqual([{ key: "snippet:1", title: null, text: null, seq: 3 }])
  })

  it("shows a cited snippet by its description and its cited text, not its anchor", () => {
    const anchored = { repeat: 1, path: [event(3, "source-1249baaa")], final_answer: "Net.\n\n<a id=\"source-1249baaa\"></a>\n**Source 1: Knowledge snippet**\nOne flight counts once.",
      citations: [{ kind: "snippet", ref: "1249baaa", label: "Flight-count notes", url: "" }],
      inventory: [row({ kind: "snippet", group: "looked", observed: line({ kind: "snippet", ref: "1249baaa", asset_kind: null }), grade: "not_checked" })] } as unknown as ObservationView
    expect(compareOf(anchored, detail(), null).snippets).toEqual([{ key: "snippet:1", title: "Flight-count notes", text: "One flight counts once.", seq: null }])
  })

  it("grades a source the path reads but the answer doesn't cite as read, not cited (W17)", () => {
    const model = compareOf(observation([
      row({ expected: line({ ref: "table:finance.commercial_yield" }), grade: "matched" }),
    ], [event(2, "table:finance.commercial_yield")]), detail(), null)
    // The sources rule lists it missing for this repeat: the row is missing, whatever the inventory's own grade said.
    const repeated = { ...observation([row({ expected: line({ ref: "table:finance.commercial_yield" }), grade: "matched" })], [event(2, "table:finance.commercial_yield")]),
      repeat: 1 } as unknown as ObservationView
    const detailMissing = { held_out: false, diagnosis: null, recommendation_ids: [],
      sources: { outcome: "fail", answer_status: "checked", repeat: 1, expected: [], cited: [], extra: [], missing: [{ kind: "table_or_metric_view", ref: "finance.commercial_yield" }],
        per_repeat: [{ repeat: 1, outcome: "fail", expected: [], cited: [], extra: [], missing: [{ kind: "table_or_metric_view", ref: "finance.commercial_yield" }] }] } } as unknown as QuestionDetail
    const row0 = compareOf(repeated, detailMissing, null).rows[0]
    expect(row0.grade).toBe("missing")
    expect(row0.fact).toBe("read_not_cited")
    expect(row0.observed?.seq).toBe(2)
    expect(row0.expected?.label).toBe("commercial_yield")
    // Without the rule's lists, the line is graded by the answer's own use: no observed line means it wasn't cited.
    expect(model.rows[0].fact).toBe("read_not_cited")
  })

  it("keeps a source the rule lists as cited as cited, whatever the inventory's grade (W17: one fact on both sides)", () => {
    const repeated = { ...observation([row({ expected: line({ ref: FCT }), observed: line({ ref: FCT }), grade: "matched" })], [event(1, FCT, "citation")]),
      repeat: 2 } as unknown as ObservationView
    const detailCited = { held_out: false, diagnosis: null, recommendation_ids: [],
      sources: { outcome: "pass", answer_status: "checked", repeat: 2, expected: [], cited: [], extra: [], missing: [], per_repeat: [{ repeat: 2, outcome: "pass", expected: [], cited: [], extra: [], missing: [] }] } } as unknown as QuestionDetail
    const [first] = compareOf(repeated, detailCited, null).rows
    expect(first.grade).toBe("matched")
    expect(first.fact).toBe("cited")
  })

  it("draws an expected source the rule lists missing as a row, even with no inventory line for it (W16)", () => {
    const repeated = { ...observation([]), repeat: 1 } as unknown as ObservationView
    const detailMissing = { held_out: false, diagnosis: null, recommendation_ids: [],
      sources: { outcome: "fail", answer_status: "checked", repeat: 1, expected: [], cited: [], extra: [], missing: [], per_repeat: [{ repeat: 1, outcome: "fail", expected: [], cited: [], extra: [],
        missing: [{ kind: "table_or_metric_view", ref: "flight_operations" }] }] } } as unknown as QuestionDetail
    const model = compareOf(repeated, detailMissing, null)
    expect(model.rows).toHaveLength(1)
    expect(model.rows[0].layer).toBe("table")
    expect(model.rows[0].band).toBe(bandOf("table"))
    expect(model.rows[0].expected?.label).toBe("flight_operations")
    expect(model.rows[0].fact).toBe("not_used")
  })

  it("reports an MCP or skill layer as not observable: no expected tool is named, no tool call recorded", () => {
    const model = compareOf(observation([row({ kind: "read", expected: line({ ref: FCT }), grade: "matched", observed: line({ ref: FCT }) })], [event(1, FCT)]), detail(), null)
    expect(model.observedTools).toBe(false)
    expect(model.expectedTools).toBe(false)
  })

  it("reads an observed tool line as an MCP server row, and says so", () => {
    const model = compareOf(observation([
      row({ kind: "tool", group: "did", observed: line({ kind: "tool", ref: "genie:ask", asset_kind: null }), grade: "extra" }),
    ]), detail(), null)
    expect(model.rows[0].layer).toBe("mcp_server")
    expect(model.observedTools).toBe(true)
  })

  it("draws no domain or sub-domain row without the run's map, and places them with it", () => {
    const inventory = [row({ expected: line({ ref: MV, asset_kind: "metric_view" }), observed: line({ ref: MV, asset_kind: "metric_view" }) })]
    const path = [event(1, MV)]
    const unplaced = compareOf(observation(inventory, path), detail(), null)
    expect(unplaced.placed).toBe(false)
    expect(unplaced.rows.every((r) => r.layer !== "domain" && r.layer !== "sub_domain")).toBe(true)

    const graph = graphOf(
      [node("domain:finance", "domain", { label: "Finance" }), node("domain:finance_revenue", "sub_domain", { label: "Revenue", parent_id: "domain:finance" })],
      [node("table:finance.mv_revenue", "metric_view", { label: "mv_revenue", domain_id: "domain:finance", parent_id: "domain:finance_revenue" })],
    )
    const placed = compareOf(observation(inventory, path), detail(), graph)
    expect(placed.placed).toBe(true)
    const domains = placed.rows.filter((r) => r.layer === "domain")
    const subs = placed.rows.filter((r) => r.layer === "sub_domain")
    expect(domains.map((r) => [r.grade, r.expected?.label, r.observed?.label])).toEqual([["matched", "Finance", "Finance"]])
    expect(subs.map((r) => [r.grade, r.band])).toEqual([["matched", bandOf("sub_domain")]])
    expect(placed.rows.indexOf(domains[0])).toBeLessThan(placed.rows.indexOf(placed.rows.find((r) => r.layer === "metric_view")!))
  })

  it("places each asset under its domain and its sub-domain, and skips a graph with none", () => {
    const graph = graphOf(
      [node("domain:finance", "domain"), node("domain:finance_revenue", "sub_domain", { parent_id: "domain:finance" })],
      [node("table:finance.mv_revenue", "metric_view", { domain_id: "domain:finance", parent_id: "domain:finance_revenue" })],
    )
    const placed = placementOf(graph)!
    expect(placed.get("table:finance.mv_revenue")).toEqual({
      domain: { id: "domain:finance", label: "finance" },
      sub: { id: "domain:finance_revenue", label: "finance_revenue" },
    })
    expect(placementOf(null)).toBeNull()
  })
})
