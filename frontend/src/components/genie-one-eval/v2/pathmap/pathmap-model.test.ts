/**
 * F-161's pure reads: node IDs and names, the replay's steps and the Route flow's bands
 * On the frame-shaped fixture.
 */
import { describe, expect, it } from "vitest"
import { displayProblems } from "@/lib/genie-one-eval-display"
import { FIXTURE_V2 as F } from "../fixtures-v2"
import {
  AGENT_REVENUE, D_MARGIN, FCT_INVOICES, HELD_OUT, MAP_QUESTIONS, MV_REVENUE, PAGE_REVENUE, QUESTIONS_WITH_ROUTE, Q7, RUN_MAP,
  emptyDetail, erroredDetail, ghostDetail, q7Detail,
} from "./fixtures-pathmap"
import {
  allNodes, defaultReplayQuestion, ghostsOf, hiddenNodesOf, metaFlag, nodeIdOf, nodeName, questionGraph, replayOf, routeFlowOf, stepView,
  unnamedReasonOf, withGhosts,
} from "./pathmap-model"
import type { RunMap } from "@/types"

const q7Map = MAP_QUESTIONS.find((q) => q.question_id === Q7)!

describe("wi_m3b_03 node IDs follow the builder's node_of", () => {
  it("wi_m3b_03 folds every data kind, backticks and case into one table ID", () => {
    expect(nodeIdOf("table_or_metric_view:Finance.FCT_INVOICES_V1")).toBe(FCT_INVOICES)
    expect(nodeIdOf("table:`finance`.`fct_invoices_v1`")).toBe(FCT_INVOICES)
    expect(nodeIdOf("metric_view:finance.mv_revenue")).toBe(MV_REVENUE)
    expect(nodeIdOf("column:finance.mv_revenue.net_revenue")).toBe(MV_REVENUE)
  })
  it("wi_m3b_03 keeps an agent's and a Page's kind, and names nothing for other refs", () => {
    expect(nodeIdOf("agent:0123456789abcdef0123456789abcdef")).toBe(AGENT_REVENUE)
    expect(nodeIdOf(PAGE_REVENUE)).toBe(PAGE_REVENUE)
    expect(nodeIdOf("term:gross margin")).toBeNull()
    expect(nodeIdOf(null)).toBeNull()
  })
})

describe("wi_m3b_02 node names never show an ID", () => {
  it("wi_m3b_02 names each fixture node in words", () => {
    const names = allNodes(RUN_MAP.graph).map(nodeName)
    expect(names).toContain("Page: Revenue")
    expect(names).toContain("Revenue agent")
    expect(names).toContain("fct_invoices_v1")
    for (const n of names) expect(displayProblems(n), n).toEqual([])
  })
  it("wi_m3b_02 names a table by its last name part", () => {
    expect(nodeName({ id: "table:cat.sch.orders", kind: "table", label: "cat.sch.orders" })).toBe("orders")
  })
})

describe("lane M every node named, or unnamed with its reason", () => {
  const AGENT_ID = "0123456789abcdef0123456789abcdef"
  it("lane M a node labelled only by its ID never shows the ID, and says it has no name and why", () => {
    for (const node of [
      { id: PAGE_REVENUE, kind: "page", label: PAGE_REVENUE.slice(5) },
      { id: `genie_agent:${AGENT_ID}`, kind: "genie_agent", label: AGENT_ID },
      { id: "snippet:s-1", kind: "snippet", label: "s-1" },
      { id: "widget:w-9", kind: "widget", label: "w-9" },
    ]) {
      expect(nodeName(node)).not.toContain(node.label)
      expect(nodeName(node)).not.toMatch(/^an? asset$/i)
      expect(unnamedReasonOf(node), node.kind).not.toBeNull()
    }
  })
  it("lane M the builder's reason is the one given", () => {
    const node = { id: `genie_agent:${AGENT_ID}`, kind: "genie_agent", label: AGENT_ID, meta: { unnamed: "not_listed" } }
    expect(unnamedReasonOf(node)).toBe("not_listed")
  })
  it("lane M a titled agent, dashboard or snippet reads its title, and a data asset is never unnamed", () => {
    for (const kind of ["genie_agent", "dashboard", "snippet"]) {
      const node = { id: `${kind}:x-1`, kind, label: "Synthetic title" }
      expect(nodeName(node)).toBe("Synthetic title")
      expect(unnamedReasonOf(node)).toBeNull()
    }
    expect(unnamedReasonOf({ id: "table:cat.sch.orders", kind: "table", label: "cat.sch.orders" })).toBeNull()
  })
  it("lane M a builder's missing definition reads as the definition, as a drawn ghost does", () => {
    const built = { id: "missing_definition:table:cat.sch.orders", kind: "missing_definition", label: "returns treatment" }
    expect(nodeName(built)).toBe(nodeName({ ...built, kind: "ghost" }))
    expect(nodeName(built)).toContain("returns treatment")
  })
})

describe("wi_m3b_03 replay steps from the stored path", () => {
  it("wi_m3b_03 has the six stages, each with the nodes it reached, and opens on the divergence", () => {
    const r = replayOf(q7Detail(), q7Map, RUN_MAP.graph)
    expect(r.steps.map((s) => s.stage)).toEqual(["question", "understood", "found_sources", "routed", "queried", "answered"])
    expect(r.steps[2].nodeIds).toEqual([PAGE_REVENUE, FCT_INVOICES])
    expect(r.steps[3].nodeIds).toEqual([AGENT_REVENUE])
    expect(r.divergence).toBe(3)
    expect(r.start).toBe(3)
  })
  it("wi_m3b_03 reads each step in words, the divergence marked", () => {
    const words = replayOf(q7Detail(), q7Map, RUN_MAP.graph).steps.map((s) => s.words)
    expect(words).toEqual([
      "Question",
      "Understanding the question",
      "Finding the sources: Page: Revenue, fct_invoices_v1 (deprecated), expected mv_revenue (certified) — first divergence from the golden route",
      "Routing: Revenue agent",
      "Querying: 2 rows",
      "Answering: wrong",
    ])
  })
  it("wi_m3b_03 shows the nodes up to a step and the newest", () => {
    const r = replayOf(q7Detail(), q7Map, RUN_MAP.graph)
    expect(stepView(r, q7Map, 2)).toEqual({ reached: [], newest: [] })
    expect(stepView(r, q7Map, 3)).toEqual({ reached: [PAGE_REVENUE, FCT_INVOICES], newest: [PAGE_REVENUE, FCT_INVOICES] })
    expect(stepView(r, q7Map, 4)).toEqual({ reached: [PAGE_REVENUE, AGENT_REVENUE, FCT_INVOICES], newest: [AGENT_REVENUE] })
  })
  it("wi_m3b_03 stops an errored repeat's replay at its error", () => {
    const r = replayOf(erroredDetail(), q7Map, RUN_MAP.graph)
    expect(r.errored).toBe(true)
    expect(r.steps.map((s) => s.stage)).toEqual(["question", "understood", "found_sources", "routed"])
  })
  it("wi_m3b_03 has no steps for a path with no events", () => {
    expect(replayOf(emptyDetail(), null, RUN_MAP.graph).steps).toEqual([])
  })
  it("wi_m3b_03 reads every step Hidden for a redacted question", () => {
    const r = replayOf(q7Detail({ redaction: { reason: "cites_unreadable_asset", owner_check_incomplete: false } }), q7Map, RUN_MAP.graph)
    expect(r.hidden).toBe(true)
    expect(r.steps.every((s) => s.words.endsWith(": Hidden"))).toBe(true)
  })
  it("wi_m3b_03 never says reasoning or thought process", () => {
    const words = replayOf(q7Detail(), q7Map, RUN_MAP.graph).steps.map((s) => s.words).join("\n")
    expect(words).not.toMatch(/reasoning|thought process/i)
  })
})

describe("wi_m3b_02 ghosts, a question's own graph and hidden nodes", () => {
  it("wi_m3b_02 draws a missing definition as a ghost in its domain", () => {
    const ghosts = ghostsOf(ghostDetail(), RUN_MAP.graph)
    expect(ghosts).toEqual([{ id: "ghost:gross margin", label: "gross margin", domainId: D_MARGIN }])
    const g = withGhosts(RUN_MAP.graph, ghosts)
    expect(g.assets.nodes.find((n) => n.id === "ghost:gross margin")?.kind).toBe("ghost")
  })
  it("wi_m3b_02 keeps only a question's nodes and the domains above them", () => {
    const g = questionGraph(RUN_MAP.graph, [...q7Map.path_ids, ...q7Map.missing_ids])
    expect(g.assets.nodes.map((n) => n.id).sort()).toEqual([AGENT_REVENUE, PAGE_REVENUE, FCT_INVOICES, MV_REVENUE].sort())
    expect(g.domains.nodes.map((n) => n.label)).toEqual(["Finance", "Revenue"])
  })
  it("wi_m3b_02 hides the nodes only redacted questions touched", () => {
    const qs = QUESTIONS_WITH_ROUTE.map((q) => (q.question_id === Q7 ? q : { ...q, redaction: { reason: "cites_unreadable_asset" as const, owner_check_incomplete: false } }))
    const hidden = hiddenNodesOf(qs, RUN_MAP)
    expect(hidden.has(FCT_INVOICES)).toBe(false)
    expect(hidden.has("table:sales.mv_orders")).toBe(true)
  })
})

describe("wi_ux2_15 the Route flow", () => {
  const flow = routeFlowOf(QUESTIONS_WITH_ROUTE, RUN_MAP, { stopped: false, heldOut: HELD_OUT })
  const counts = (bands: { key: string; questionIds: string[] }[]) => Object.fromEntries(bands.map((b) => [b.key, b.questionIds.length]))
  const sum = (bands: { questionIds: string[] }[]) => bands.reduce((n, b) => n + b.questionIds.length, 0)

  it("wi_ux2_15 each column sums to the run's questions", () => {
    expect(flow.total).toBe(60)
    expect([sum(flow.domain), sum(flow.route), sum(flow.outcome)]).toEqual([60, 60, 60])
  })
  it("wi_ux2_15 the domain column matches the frame: Finance 30, Sales 16, Not evaluable 4, Held out 10", () => {
    expect(flow.domain.map((b) => [b.label, b.questionIds.length])).toEqual([["Finance", F.flow.dom.Finance], ["Sales", F.flow.dom.Sales], ["Not evaluable", 4], ["Held out", 10]])
  })
  it("wi_ux2_15 the route and outcome columns match the frame", () => {
    expect(counts(flow.route)).toEqual(F.flow.route)
    expect(counts(flow.outcome)).toEqual(F.flow.out)
    expect(flow.evaluable).toBe(46)
  })
  it("wi_ux2_15 the bands between the columns match the frame's", () => {
    const pairs = (ps: { from: string; to: string; count: number }[]) => ps.reduce((n, p) => n + p.count, 0)
    expect(pairs(flow.domainToRoute)).toBe(60)
    expect(pairs(flow.routeToOutcome)).toBe(60)
    expect(flow.routeToOutcome.find((p) => p.from === "Off-route" && p.to === "✕ Wrong")?.count).toBe(F.flow.r2o["off|wrong"])
  })
  it("wi_ux2_15 names where most wrong answers pass, computed", () => {
    expect(flow.hotspot).toEqual({ name: "fct_invoices_v1", wrong: 5, touched: 5 })
    expect(flow.off).toEqual({ wrong: 9, total: 12 })
    expect(flow.on).toEqual({ wrong: 4, total: 34 })
  })
  it("wi_ux2_15 replays a wrong question with a path first", () => {
    expect(defaultReplayQuestion(QUESTIONS_WITH_ROUTE, RUN_MAP, false)).toBe(F.facts.find((f) => f.outcome === "wrong")!.question_id)
  })
})

/** api 1.78 as the builder writes it: each held-out question's held_out, and one missing_definition node for Q7. */
const GHOST_ID = "missing_definition:question:q7"
const RUN_MAP_178: RunMap = {
  ...RUN_MAP,
  graph: {
    ...RUN_MAP.graph,
    assets: {
      ...RUN_MAP.graph.assets,
      nodes: [...RUN_MAP.graph.assets.nodes, {
        id: GHOST_ID, label: "gross margin", kind: "missing_definition", domain_id: D_MARGIN, parent_id: D_MARGIN,
        parent_name: "Margin", x: 0, y: 0, size: 1,
      }],
    },
  },
  questions: RUN_MAP.questions.map((q) => ({
    ...q,
    ...(HELD_OUT.has(q.question_id) ? { held_out: true } : {}),
    ...(q.question_id === Q7 ? { missing_ids: [...q.missing_ids, GHOST_ID] } : {}),
  })),
}

describe("wi_ux2_15 api 1.78: the run map's held_out, marks and missing definitions", () => {
  it("wi_ux2_15 the Route flow's Held out band reads each question's held_out", () => {
    const fromMap = routeFlowOf(QUESTIONS_WITH_ROUTE, RUN_MAP_178, { stopped: false })
    const fromProp = routeFlowOf(QUESTIONS_WITH_ROUTE, RUN_MAP, { stopped: false, heldOut: HELD_OUT })
    expect(fromMap.domain.find((b) => b.key === "held")?.questionIds.length).toBe(HELD_OUT.size)
    expect(fromMap.domain).toEqual(fromProp.domain)
    expect(fromMap.route).toEqual(fromProp.route)
    expect(fromMap.outcome).toEqual(fromProp.outcome)
  })
  it("wi_ux2_15 a question the map doesn't mark held out isn't in the band", () => {
    const flow = routeFlowOf(QUESTIONS_WITH_ROUTE, RUN_MAP, { stopped: false })
    expect(flow.domain.find((b) => b.key === "held")).toBeUndefined()
  })
  it("wi_ux2_15 a missing_definition node is drawn as a ghost, named in words, never twice", () => {
    const g = withGhosts(RUN_MAP_178.graph, ghostsOf(ghostDetail(), RUN_MAP_178.graph))
    const ghosts = g.assets.nodes.filter((n) => n.kind === "ghost")
    expect(ghosts.map((n) => n.id)).toEqual([GHOST_ID])  // the detail's "gross margin" is the builder's node
    expect(nodeName(ghosts[0])).toBe("\"gross margin\"")
    expect(g.assets.nodes.some((n) => n.kind === "missing_definition")).toBe(false)
  })
  it("wi_ux2_15 a missing definition is never named as an expected source", () => {
    const q7 = RUN_MAP_178.questions.find((q) => q.question_id === Q7)!
    const graph = withGhosts(RUN_MAP_178.graph, [])
    const words = replayOf(q7Detail(), q7, graph).steps.map((s) => s.words)
    expect(words[2]).toBe("Finding the sources: Page: Revenue, fct_invoices_v1 (deprecated), expected mv_revenue (certified) — first divergence from the golden route")
  })
  it("wi_ux2_15 the builder's certified and deprecated marks read as the flags the map draws", () => {
    expect(metaFlag({ certified: "true" }, "certified")).toBe(true)
    expect(metaFlag({ deprecated: "true" }, "deprecated")).toBe(true)
    expect(metaFlag(undefined, "certified")).toBe(false)
  })
})
