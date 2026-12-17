// @vitest-environment jsdom
/**
 * "This question's path" is the run's Path map ladder focused on one question, top to
 * bottom in MAP_BANDS' order (domain, sub-domain, page, Genie Agents and dashboards, metric views, tables and views,
 * skills and MCP servers, the answer), with the question's observed path and its golden route in the same bands. It
 * used to be a flat, left-to-right chain of boxes inside one "Not in a domain" frame (PathMapCanvas). Route flow and Text
 * view say the same path in the same band order. Synthetic data only.
 */
import { readFileSync } from "node:fs"
import { resolve } from "node:path"
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { MapQuestion, OntologyGraphNode, RunMap } from "@/types"
import { AGENT_REVENUE, D_FINANCE, D_REVENUE, FCT_INVOICES, MAP_QUESTIONS, MV_REVENUE, PAGE_REVENUE, Q7, RUN_MAP, q7Detail } from "./fixtures-pathmap"
import { LADDER_DOMAIN_UNPLACED, LADDER_NO_DOMAIN } from "./ladder-copy"
import { MAP_BANDS } from "./map-layers"
import { QuestionPathMap, QuestionPathMapView } from "./QuestionPathMap"

const api = vi.hoisted(() => ({ getGenieOneEvalRunMap: vi.fn() }))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

const $ = (sel: string) => host.querySelector<HTMLElement>(sel)
const $$ = (sel: string) => Array.from(host.querySelectorAll<HTMLElement>(sel))
const observed = () => $$("[data-testid='g1e-question-flow-observed']")
const expectedSide = () => $$("[data-testid='g1e-question-flow-expected']")
const rungOf = (el: Element | null | undefined) => el?.closest("[data-testid='g1e-ladder-rung']")?.getAttribute("data-column-label") ?? null
const observedNode = (id: string) => observed().find((n) => n.getAttribute("data-node-id") === id)
const BAND = Object.fromEntries(MAP_BANDS.flatMap((b) => b.layers.map((l) => [l, b.label]))) as Record<string, string>

const node = (p: Partial<OntologyGraphNode> & Pick<OntologyGraphNode, "id" | "label" | "kind">): OntologyGraphNode => ({
  domain_id: null, parent_id: null, parent_name: null, x: 0, y: 0, size: 1, ...p,
})

/** A synthetic map: one question with the given nodes and path. */
function mapOf(domains: OntologyGraphNode[], assets: OntologyGraphNode[], question: MapQuestion): RunMap {
  return {
    run_id: "run-syn-1", scope: "run", status: "ready", reason: null, questions: [question],
    graph: {
      layout: "tree", state: "fresh", as_of: null, root: null, node_count: domains.length + assets.length, edge_count: 0,
      domains: { nodes: domains, edges: [], truncated: false }, assets: { nodes: assets, edges: [], truncated: false },
    },
  }
}

describe("qp1 the question's path is the run's ladder, top to bottom", () => {
  it("qp1 draws the question's nodes in band order, vertically, through the run map's ladder (not the flat canvas)", async () => {
    await act(async () => root.render(<QuestionPathMapView map={RUN_MAP} questionId={Q7} detail={q7Detail()} />))
    const ladder = $("[data-testid='g1e-question-map-map'] [data-testid='g1e-ladder']")
    expect(ladder?.getAttribute("data-layout")).toBe("ladder")
    // No flat canvas: no SVG frame of boxes.
    expect($("[data-testid='g1e-question-map-map'] svg [data-node-id]")).toBeNull()
    expect($$("[data-testid='g1e-ladder-rung']").map((r) => r.getAttribute("data-column-label"))).toEqual(MAP_BANDS.map((b) => b.label))
    // The observed side, in document order: Finance, its sub-domain Revenue, the page, the agent, the table.
    expect(observed().map((n) => n.getAttribute("data-node-id"))).toEqual([D_FINANCE, D_REVENUE, PAGE_REVENUE, AGENT_REVENUE, FCT_INVOICES])
    const columns = observed().map((n) => Number(n.getAttribute("data-column")))
    expect(columns).toEqual([...columns].sort((a, b) => a - b))
    expect(rungOf(observedNode(D_FINANCE))).toBe("Domains")
    expect(rungOf(observedNode(D_REVENUE))).toBe("Sub-domains")
    expect(rungOf(observedNode(FCT_INVOICES))).toBe(BAND.table)
    // Each step keeps its number, in path order.
    expect([PAGE_REVENUE, AGENT_REVENUE, FCT_INVOICES].map((id) => observedNode(id)?.getAttribute("data-step"))).toEqual(["1", "2", "3"])
    // The answer closes the ladder.
    expect($("[data-testid='g1e-ladder-answer']")).not.toBeNull()
  })

  it("qp1 a table sits under its metric view, under its dashboard, under its sub-domain and domain, as the graph says", async () => {
    const D = "domain:syn_retail"
    const S = "domain:syn_retail_stores"
    const DASH = "dashboard:01ef0000000000000000000000000001"
    const MV = "metric_view:syn_cat.syn_retail.store_sales_mv"
    const T = "table:syn_cat.syn_retail.store_sales"
    const map = mapOf(
      [node({ id: D, label: "Retail", kind: "domain", domain_id: D }),
        node({ id: S, label: "Stores", kind: "sub_domain", domain_id: D, parent_id: D, parent_name: "Retail" })],
      [node({ id: DASH, label: "Store dashboard", kind: "dashboard", domain_id: S, parent_id: S }),
        node({ id: MV, label: "store_sales_mv", kind: "metric_view", domain_id: S, parent_id: DASH }),
        node({ id: T, label: "store_sales", kind: "table", domain_id: S, parent_id: MV })],
      { question_id: "q-syn-1", path_ids: [T, DASH, MV], missing_ids: [], expected_ids: [DASH, MV, T] },
    )
    await act(async () => root.render(<QuestionPathMapView map={map} questionId="q-syn-1" />))
    // Top down: the domain, its sub-domain, the dashboard, the metric view, the table (whatever order the path read them in).
    expect(observed().map((n) => n.getAttribute("data-node-id"))).toEqual([D, S, DASH, MV, T])
    expect([D, S, DASH, MV, T].map((id) => rungOf(observedNode(id))))
      .toEqual(["Domains", "Sub-domains", BAND.dashboard, BAND.metric_view, BAND.table])
    // The step numbers stay the path's: the table was read first.
    expect(observedNode(T)?.getAttribute("data-step")).toBe("1")
    // Each asset says what it sits in, top down.
    expect(observedNode(T)?.textContent).toContain("Retail › Stores › Store dashboard › store_sales_mv")
    expect(observedNode(DASH)?.textContent).toContain("Retail › Stores")
  })

  it("qp1 the golden route's expected source the answer didn't cite is drawn in its band, missing", async () => {
    const map: RunMap = {
      ...RUN_MAP,
      questions: RUN_MAP.questions.map((q) => (q.question_id === Q7 ? { ...q, expected_ids: [PAGE_REVENUE, AGENT_REVENUE, MV_REVENUE] } : q)),
    }
    await act(async () => root.render(<QuestionPathMapView map={map} questionId={Q7} detail={q7Detail()} />))
    const mv = expectedSide().find((n) => n.getAttribute("data-node-id") === MV_REVENUE)
    expect(mv?.getAttribute("data-grade")).toBe("missing")
    expect(rungOf(mv)).toBe(BAND.metric_view)
    expect($("[data-testid='g1e-ladder-rail-golden']")).not.toBeNull()
    // The expected sources it did cite are matched on the golden route.
    expect(expectedSide().find((n) => n.getAttribute("data-node-id") === AGENT_REVENUE)?.getAttribute("data-grade")).toBe("matched")
  })

  it("qp1 keeps MX1's words: a source it didn't expect takes its answer inventory's scope (bare ref, MX1b), matched ones read matched", async () => {
    const map: RunMap = {
      ...RUN_MAP,
      questions: RUN_MAP.questions.map((q) => (q.question_id === Q7 ? { ...q, expected_ids: [PAGE_REVENUE, AGENT_REVENUE, MV_REVENUE] } : q)),
    }
    const base = q7Detail()
    const observedLine = { kind: "read", ref: "finance.fct_invoices_v1", asset_kind: "table", columns: [], row_count: null, sql: null,
      measure: null, group_by: [], time_grain: null, behaviour: null, scope: "out" } as const
    const detail = { ...base, repeats: base.repeats.map((r) => ({ ...r, inventory: [{ group: "looked" as const, kind: "read" as const, expected: null,
      observed: { ...observedLine, columns: [], group_by: [] }, grade: "extra" as const, check_id: null, reason: null, uncalibrated: false }] })) }
    await act(async () => root.render(<QuestionPathMapView map={map} questionId={Q7} detail={detail} />))
    expect(observedNode(FCT_INVOICES)?.getAttribute("data-grade")).toBe("extra_out")
    expect(observedNode(FCT_INVOICES)?.textContent).toContain("Extra, out of scope")
    expect(observedNode(AGENT_REVENUE)?.textContent).toContain("Matched")
  })

  it("qp1 an older map (no expected_ids) still draws its missed expected source in its band", async () => {
    await act(async () => root.render(<QuestionPathMapView map={RUN_MAP} questionId={Q7} detail={q7Detail()} />))
    const mv = expectedSide().find((n) => n.getAttribute("data-node-id") === MV_REVENUE)
    expect(mv?.getAttribute("data-grade")).toBe("missing")
    expect(rungOf(mv)).toBe(BAND.metric_view)
  })

  it("qp1 a path in no domain keeps the band layout, the domains rung naming 'Not in a domain'", async () => {
    const tables = ["a", "b", "c"].map((x) => `table:syn_cat.syn_s.t_${x}`)
    const map = mapOf([], tables.map((id) => node({ id, label: id.split(".").pop()!, kind: "table" })),
      { question_id: "q-syn-2", path_ids: tables, missing_ids: [], expected_ids: tables })
    await act(async () => root.render(<QuestionPathMapView map={map} questionId="q-syn-2" />))
    expect($("[data-testid='g1e-question-map-map'] [data-testid='g1e-ladder']")).not.toBeNull()
    const none = observed().find((n) => n.getAttribute("data-no-domain") === "true")
    expect(none?.textContent).toContain(LADDER_NO_DOMAIN)
    expect(rungOf(none)).toBe("Domains")
    // The three tables are in the tables rung, one under another, with their steps.
    expect(tables.map((id) => rungOf(observedNode(id)))).toEqual([BAND.table, BAND.table, BAND.table])
    expect(tables.map((id) => observedNode(id)?.getAttribute("data-step"))).toEqual(["1", "2", "3"])
    // A run whose domains were read is never told they couldn't be.
    expect(host.textContent).not.toContain(LADDER_DOMAIN_UNPLACED)
  })

  it("qp1 Route flow lists the same bands in the same order, each step under its band", async () => {
    await act(async () => root.render(<QuestionPathMapView map={RUN_MAP} questionId={Q7} detail={q7Detail()} initialView="route" />))
    const bands = $$("[data-testid='g1e-question-route-band']")
    expect(bands.map((b) => b.getAttribute("data-column-label"))).toEqual(MAP_BANDS.map((b) => b.label))
    const band = (label: string) => bands.find((b) => b.getAttribute("data-column-label") === label)!
    expect(band("Domains").textContent).toContain("Finance")
    expect(band(BAND.page).textContent).toContain("Step 1")
    expect(band(BAND.genie_agent).textContent).toContain("Step 2")
    expect(band(BAND.table).textContent).toContain("Step 3")
    expect(band(BAND.metric_view).textContent).toContain("Expected, not cited")
  })

  it("qp1 Text view reads the path band by band, top to bottom", async () => {
    await act(async () => root.render(<QuestionPathMapView map={RUN_MAP} questionId={Q7} detail={q7Detail()} initialView="text" />))
    const lines = $$("[data-testid='g1e-question-text-band']")
    const labels = lines.map((l) => l.getAttribute("data-column-label"))
    expect(labels).toEqual(MAP_BANDS.map((b) => b.label).filter((l) => labels.includes(l)))
    expect(labels.slice(0, 2)).toEqual(["Domains", "Sub-domains"])
    expect(lines.find((l) => l.getAttribute("data-column-label") === BAND.metric_view)?.textContent).toContain("mv_revenue")
  })

  it("qp1 the run's Path map, the question card and the panel's map draw through the one LadderMap, never the flat canvas", () => {
    const src = (f: string) => readFileSync(resolve(__dirname, f), "utf8")
    for (const f of ["QuestionPathMap.tsx", "PathMapTab.tsx", "PathMiniMap.tsx"]) {
      expect(src(f)).toContain('import { LadderMap } from "./LadderMap"')
      expect(src(f)).not.toContain("PathMapCanvas")
    }
  })
})

/**
 * Lane M's QuestionPathMap tests, moved here from PathMapCanvas.test.tsx by lane QP1: the card is drawn by the ladder now,
 * so each reads the ladder's nodes (an asset's, not the domains drawn for context) and the bands' words where it read
 * the canvas's boxes and a flat step list.
 */
describe("lane M a question's own path map (QuestionPathMap, for the question workspace)", () => {
  const q7 = MAP_QUESTIONS.find((q) => q.question_id === Q7)!
  const drawn = () => [...new Set($$("[data-testid^='g1e-question-flow-'][data-node-id]:not([data-context])").map((n) => n.getAttribute("data-node-id")))].sort()
  it("lane M draws only that question's nodes, its path in step order", async () => {
    await act(async () => root.render(<QuestionPathMapView map={RUN_MAP} questionId={Q7} />))
    expect(drawn()).toEqual([...q7.path_ids, ...q7.missing_ids].sort())
    expect([PAGE_REVENUE, AGENT_REVENUE, FCT_INVOICES].map((id) => observedNode(id)?.getAttribute("data-step"))).toEqual(["1", "2", "3"])
    expect(expectedSide().find((n) => n.getAttribute("data-node-id") === MV_REVENUE)?.getAttribute("data-expected")).toBe("true")
  })
  it("lane M Route flow says the same path, step by step, and what it expected and didn't cite", async () => {
    await act(async () => root.render(<QuestionPathMapView map={RUN_MAP} questionId={Q7} initialView="route" />))
    const text = $("[data-testid='g1e-question-route-steps']")?.textContent ?? ""
    for (const name of ["Revenue", "Revenue agent", "fct_invoices_v1", "mv_revenue"]) expect(text).toContain(name)
    expect($("[data-testid='g1e-estate-map']")).toBeNull()
  })
  it("lane M Text view reads the path in words, with the detail or without it", async () => {
    await act(async () => root.render(<QuestionPathMapView map={RUN_MAP} questionId={Q7} detail={q7Detail()} initialView="text" />))
    expect($$("[data-testid='g1e-question-text-steps'] > li").length).toBeGreaterThan(0)
    await act(async () => root.render(<QuestionPathMapView map={RUN_MAP} questionId={Q7} initialView="text" key="no-detail" />))
    const words = $("[data-testid='g1e-question-text-steps']")?.textContent ?? ""
    for (const name of ["Revenue agent", "fct_invoices_v1", "mv_revenue"]) expect(words).toContain(name)
  })
  it("lane M the switch between Map, Route flow and Text view is a tab list", async () => {
    await act(async () => root.render(<QuestionPathMapView map={RUN_MAP} questionId={Q7} />))
    const tabs = $$("[role='tab']")
    expect(tabs).toHaveLength(3)
    expect(tabs.map((t) => t.getAttribute("aria-selected"))).toEqual(["true", "false", "false"])
    await act(async () => tabs[1].click())
    expect($("[role='tabpanel']")?.getAttribute("aria-labelledby")).toBe(tabs[1].id)
  })
  it("lane M QuestionPathMap reads the run's map itself", async () => {
    api.getGenieOneEvalRunMap.mockResolvedValue({ built: true, data: RUN_MAP })
    await act(async () => root.render(<QuestionPathMap runId={RUN_MAP.run_id} questionId={Q7} />))
    for (let i = 0; i < 4; i++) await act(async () => { await Promise.resolve() })
    expect(api.getGenieOneEvalRunMap).toHaveBeenCalledWith(RUN_MAP.run_id)
    expect(drawn()).toEqual([...q7.path_ids, ...q7.missing_ids].sort())
  })
  it("lane M7 a failed map read is in plain words and never shows a URL or an API path", async () => {
    api.getGenieOneEvalRunMap.mockRejectedValue(new Error("GET /api/genie-one-eval/runs/r-1/map?scope=run failed: 500"))
    await act(async () => root.render(<QuestionPathMap runId="r-m7" questionId={Q7} />))
    for (let i = 0; i < 4; i++) await act(async () => { await Promise.resolve() })
    const shown = $("[data-testid='g1e-question-map-error']")?.textContent ?? ""
    expect(shown.trim()).not.toBe("")
    expect(shown).not.toMatch(/https?:\/\/|\/api\//)
  })
})
