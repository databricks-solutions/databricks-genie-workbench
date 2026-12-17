/**
 * on a run's Path map, a question whose sources all matched drew every table it
 * read as "Extra, scope not known", because its expected set was built from missing_ids only (the expected sources it
 * missed), so a question that missed nothing had none. The run map's question now carries expected_ids (api 1.207):
 * each expected source, reached or not. A reached expected source is matched; a reached source the question didn't
 * expect takes the grader's own in-or-out-of-scope word from its repeats' answer inventory; only with neither is it
 * "extra" (scope not known). A map an older grade stored has no expected_ids and reads as before (missing_ids).
 * Synthetic data only.
 */
import { describe, expect, it } from "vitest"
import type { InventoryLine, InventoryRow, MapQuestion, ObservationView, OntologyGraph, OntologyGraphNode, QuestionDetail, RouteStage } from "@/types"
import { divergenceOf, flowOfRun, inventoryGrades } from "./flow-model"
import type { RunFlowInput } from "./flow-model"
import { expectedIds, missedNodes, nodeIdOfLine, replayOf } from "./pathmap-model"

const ORDERS = "table:syn_cat.syn_sales.orders"
const REFUNDS = "table:syn_cat.syn_sales.refunds"
const LEDGER = "table:syn_cat.syn_fin.ledger"
const GHOST = "missing_definition:table:syn_cat.syn_sales.orders"

const asset = (id: string, kind = "table"): OntologyGraphNode => ({
  id, label: id.split(".").pop()!, kind, domain_id: null, parent_id: null, parent_name: null, x: 0, y: 0, size: 1,
})
const GRAPH: OntologyGraph = {
  domains: { nodes: [], edges: [], truncated: false },
  assets: { nodes: [asset(ORDERS), asset(REFUNDS), asset(LEDGER), asset(GHOST, "missing_definition")], edges: [], truncated: false },
  layout: "tree", node_count: 4, edge_count: 0, state: "fresh", as_of: null, root: null,
}

const line = (ref: string, over: Partial<InventoryLine> = {}): InventoryLine => ({
  kind: "read", ref, asset_kind: "table", columns: [], row_count: null, sql: null, measure: null, group_by: [], time_grain: null,
  behaviour: null, ...over,
})
const row = (over: Partial<InventoryRow>): InventoryRow => ({
  group: "looked", kind: "read", expected: null, observed: null, grade: "matched", check_id: null, reason: null, uncalibrated: false, ...over,
})
const repeat = (inventory: InventoryRow[]): ObservationView => ({ repeat: 1, inventory } as unknown as ObservationView)

function flow(mapQuestion: MapQuestion, reached: string[], repeats: ObservationView[] | null = null) {
  const input: RunFlowInput = {
    graph: GRAPH, mapQuestion, reached, newest: [], expected: expectedIds(mapQuestion, GRAPH), hidden: new Set(), focus: null,
    wholeRun: false, questions: [mapQuestion], repeats,
  }
  return flowOfRun(input)
}
const grades = (nodes: readonly { id?: string | null; grade: string }[]) => Object.fromEntries(nodes.map((n) => [n.id, n.grade]))

describe("mx1 the Path map's expected set is the question's expected sources, reached or not", () => {
  const matchedAll: MapQuestion = { question_id: "q-1", path_ids: [ORDERS, REFUNDS], missing_ids: [], expected_ids: [ORDERS, REFUNDS] }

  it("mx1 a question that reached every expected source grades each read matched, never extra, and doesn't diverge", () => {
    const model = flow(matchedAll, [ORDERS, REFUNDS])
    expect(grades(model.observed)).toEqual({ [ORDERS]: "matched", [REFUNDS]: "matched" })
    expect(model.observed.some((n) => n.grade === "extra")).toBe(false)
    // The golden route holds both, each reached.
    expect(grades(model.expected)).toEqual({ [ORDERS]: "matched", [REFUNDS]: "matched" })
    expect(divergenceOf([...model.observed, ...model.expected])).toBeNull()
  })

  it("mx1 a reached source the question didn't expect takes its inventory line's scope: in scope, out of scope", () => {
    const q: MapQuestion = { question_id: "q-1", path_ids: [ORDERS, LEDGER], missing_ids: [], expected_ids: [ORDERS] }
    const inScope = [repeat([row({ expected: line(ORDERS), observed: line(ORDERS) }), row({ observed: line(LEDGER, { scope: "in" }), grade: "extra" })])]
    expect(grades(flow(q, [ORDERS, LEDGER], inScope).observed)).toEqual({ [ORDERS]: "matched", [LEDGER]: "extra_in" })
    const outScope = [repeat([row({ observed: line(LEDGER, { scope: "out" }), grade: "extra" })])]
    const model = flow(q, [ORDERS, LEDGER], outScope)
    expect(grades(model.observed)).toEqual({ [ORDERS]: "matched", [LEDGER]: "extra_out" })
    expect(divergenceOf([...model.observed, ...model.expected])).not.toBeNull()
  })

  it("mx1 only a reached source with no expected entry and no known scope reads extra, scope not known", () => {
    const q: MapQuestion = { question_id: "q-1", path_ids: [ORDERS, LEDGER], missing_ids: [], expected_ids: [ORDERS] }
    expect(grades(flow(q, [ORDERS, LEDGER]).observed)).toEqual({ [ORDERS]: "matched", [LEDGER]: "extra" })
    const unknown = [repeat([row({ observed: line(LEDGER, { scope: "unknown" }), grade: "extra" })])]
    expect(grades(flow(q, [ORDERS, LEDGER], unknown).observed)[LEDGER]).toBe("extra")
  })

  it("mx1 an expected source not reached is missing on the golden route", () => {
    const q: MapQuestion = { question_id: "q-1", path_ids: [ORDERS], missing_ids: [REFUNDS], expected_ids: [ORDERS, REFUNDS] }
    expect(grades(flow(q, [ORDERS]).expected)).toEqual({ [ORDERS]: "matched", [REFUNDS]: "missing" })
  })

  it("mx1 expectedIds reads expected_ids, never a missing definition; a turn reads its own", () => {
    const q: MapQuestion = {
      question_id: "c-1", path_ids: [ORDERS, LEDGER], missing_ids: [GHOST], expected_ids: [ORDERS, LEDGER],
      turns: [{ turn: 1, path_ids: [ORDERS], expected_ids: [ORDERS] }, { turn: 2, path_ids: [LEDGER], expected_ids: [LEDGER] }],
    }
    expect(expectedIds(q, GRAPH)).toEqual([ORDERS, LEDGER])
    expect(expectedIds(q, GRAPH, q.turns![1])).toEqual([LEDGER])
    expect(expectedIds({ ...q, expected_ids: [ORDERS, GHOST] }, GRAPH)).toEqual([ORDERS])
  })

  it("mx1 a map an older grade stored (no expected_ids) falls back to missing_ids, as before; an empty list is not absent", () => {
    const older: MapQuestion = { question_id: "q-1", path_ids: [ORDERS], missing_ids: [REFUNDS, GHOST] }
    expect(expectedIds(older, GRAPH)).toEqual([REFUNDS])
    expect(expectedIds({ ...older, expected_ids: [] }, GRAPH)).toEqual([])
    // On the older map the grader's inventory still says what a read was: matched stays matched.
    const inv = [repeat([row({ expected: line(ORDERS), observed: line(ORDERS) })])]
    expect(grades(flow(older, [ORDERS], inv).observed)).toEqual({ [ORDERS]: "matched" })
  })

  it("mx1 the missed sources the words name are still missing_ids' (expected, not cited)", () => {
    const q: MapQuestion = { question_id: "q-1", path_ids: [ORDERS], missing_ids: [REFUNDS], expected_ids: [ORDERS, REFUNDS] }
    const byId = new Map(GRAPH.assets.nodes.map((n) => [n.id, n]))
    expect(missedNodes(q, byId).map((n) => n.id)).toEqual([REFUNDS])
  })

  it("mx1 inventoryGrades: matched wins over an extra line for the same asset, and an unknown scope gives none", () => {
    const g = inventoryGrades([
      repeat([row({ observed: line(LEDGER, { scope: "in" }), grade: "extra" }), row({ observed: line(REFUNDS, { scope: null }), grade: "extra" })]),
      repeat([row({ expected: line(LEDGER), observed: line(LEDGER), grade: "matched" })]),
    ])
    expect(g.get(LEDGER)).toBe("matched")
    expect(g.has(REFUNDS)).toBe(false)
  })
})

describe("mx1b an inventory line names its node by the one key rule, a bare ref by its line's kind", () => {
  // The walk's shapes (synthetic names): an older map (no expected_ids), both reads matched in scope, the inventory's
  // refs bare (no kind), the map's node IDs kind-prefixed.
  const CARRIER = "table:syn_cat.syn_sch.carrier"
  const AIRCRAFT = "table:syn_cat.syn_sch.aircraft"
  const graph: OntologyGraph = { ...GRAPH, assets: { nodes: [asset(CARRIER), asset(AIRCRAFT)], edges: [], truncated: false }, node_count: 2 }
  const older: MapQuestion = { question_id: "q-1", path_ids: [CARRIER, AIRCRAFT], missing_ids: [] }
  const bare = (name: string) => line(`syn_cat.syn_sch.${name}`, { scope: "in" })

  it("mx1b an older map's matched reads with bare inventory refs grade matched, not extra", () => {
    const repeats = [repeat([row({ expected: bare("carrier"), observed: bare("carrier") }), row({ expected: bare("aircraft"), observed: bare("aircraft") })])]
    const model = flowOfRun({ graph, mapQuestion: older, reached: [CARRIER, AIRCRAFT], newest: [], expected: expectedIds(older, graph),
      hidden: new Set(), focus: null, wholeRun: false, questions: [older], repeats })
    expect(grades(model.observed)).toEqual({ [CARRIER]: "matched", [AIRCRAFT]: "matched" })
  })

  it("mx1b a bare extra read in scope is extra_in", () => {
    const repeats = [repeat([row({ observed: bare("aircraft"), grade: "extra" })])]
    expect(inventoryGrades(repeats).get(AIRCRAFT)).toBe("extra_in")
  })

  it("mx1b nodeIdOfLine: a prefixed ref by node_of's rule, a bare one by its line's kind, a tool or fact none", () => {
    expect(nodeIdOfLine(line("syn_cat.syn_sch.Aircraft"))).toBe(AIRCRAFT)
    expect(nodeIdOfLine(line("`syn_cat`.`syn_sch`.aircraft", { asset_kind: "metric_view" }))).toBe(AIRCRAFT)
    expect(nodeIdOfLine(line("table_or_metric_view:syn_cat.syn_sch.aircraft"))).toBe(AIRCRAFT)
    expect(nodeIdOfLine(line("0123456789abcdef0123456789abcdef", { kind: "agent", asset_kind: "genie_agent" }))).toBe("genie_agent:0123456789abcdef0123456789abcdef")
    expect(nodeIdOfLine(line("00000000-0000-4000-8000-0000000000b1", { kind: "page", asset_kind: null }))).toBe("page:00000000-0000-4000-8000-0000000000b1")
    expect(nodeIdOfLine(line("syn_dash_1", { asset_kind: "dashboard" }))).toBe("dashboard:syn_dash_1")
    expect(nodeIdOfLine(line("get_table", { kind: "tool", asset_kind: null }))).toBeNull()
    expect(nodeIdOfLine(line("", { kind: "fact" }))).toBeNull()
  })
})

describe("mx1 the replay's divergence is the grader's, not the expected set's", () => {
  const stage = (s: RouteStage["stage"]): RouteStage => ({ stage: s, status: "ok", labels: [] })
  it("mx1 a matched path with no miss stage has no divergence", () => {
    const detail = {
      redaction: null, miss_stage: null, diagnosis: null,
      repeats: [{
        repeat: 1, status: "completed", query_results: [],
        route: [stage("question"), stage("understood"), stage("found_sources"), stage("routed"), stage("queried"), stage("answered")],
        path: [{ seq: 1, kind: "sql_table", ref: ORDERS, label: "orders", at: null }, { seq: 2, kind: "sql_table", ref: REFUNDS, label: "refunds", at: null }],
      }],
    } as unknown as QuestionDetail
    const q: MapQuestion = { question_id: "q-1", path_ids: [ORDERS, REFUNDS], missing_ids: [], expected_ids: [ORDERS, REFUNDS] }
    const replay = replayOf(detail, q, GRAPH)
    expect(replay.divergence).toBeNull()
    expect(replay.steps.every((s) => !s.words.includes("divergence"))).toBe(true)
  })
})
