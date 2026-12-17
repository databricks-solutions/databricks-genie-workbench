/**
 * The Path map's fixture (frame 09-pathmap): FIXTURE_V2's 60 questions on a run map shaped like the frame.
 * Finance holds Revenue, Margin and Refunds; Sales sits beside it. Revenue's off-route answers cite the deprecated
 * fct_invoices_v1 where the certified mv_revenue was expected. Question 7 ("How did net revenue change quarter over
 * quarter in EMEA?") is the one replayed. Every ID is made up and none may reach the screen.
 */
import type { MapQuestion, OntologyGraphNode, PathEvent, QuestionDetail, QuestionResult, RouteStage, RunDetail, RunMap } from "@/types"
import { FIXTURE_V2 as F, questionIdOf, recommendationIdOf } from "../fixtures-v2"

export const PAGE_REVENUE = "page:00000000-0000-4000-8000-0000000000a1"
export const AGENT_REVENUE = "genie_agent:0123456789abcdef0123456789abcdef"
export const AGENT_SALES = "genie_agent:fedcba9876543210fedcba9876543210"
export const FCT_INVOICES = "table:finance.fct_invoices_v1"
export const MV_REVENUE = "table:finance.mv_revenue"
export const MV_MARGIN = "table:finance.mv_margin"
export const FCT_REFUNDS = "table:finance.fct_refunds"
export const MV_ORDERS = "table:sales.mv_orders"
export const FCT_ORDERS_RAW = "table:sales.fct_orders_raw"

export const D_FINANCE = "domain:finance"
export const D_REVENUE = "domain:finance_revenue"
export const D_MARGIN = "domain:finance_margin"
export const D_REFUNDS = "domain:finance_refunds"
export const D_SALES = "domain:sales"

const SUB_OF: Record<string, string> = { "Finance › Revenue": D_REVENUE, "Finance › Margin": D_MARGIN, "Finance › Refunds": D_REFUNDS, "Sales › Pipeline": D_SALES }

/** The replayed question, the frame's "How did net revenue change QoQ in EMEA?". */
export const Q7 = questionIdOf(7)
/** A question whose path has no events: its replay is disabled. */
export const Q_NO_PATH = questionIdOf(4)

function pathOf(n: number): MapQuestion {
  const f = F.facts[n - 1]
  const sub = SUB_OF[f.domain]
  const why = f.held_out ? "" : f.why
  const deprecated = /deprecated/i.test(why)
  const id = f.question_id
  if (f.outcome === "na") return { question_id: id, path_ids: [], missing_ids: [] }
  if (sub === D_SALES) {
    return f.on_route || f.outcome === "held"
      ? { question_id: id, path_ids: [AGENT_SALES, MV_ORDERS], missing_ids: [] }
      : { question_id: id, path_ids: [AGENT_SALES, FCT_ORDERS_RAW], missing_ids: [MV_ORDERS] }
  }
  if (sub === D_REVENUE) {
    if (deprecated) return { question_id: id, path_ids: [PAGE_REVENUE, AGENT_REVENUE, FCT_INVOICES], missing_ids: [MV_REVENUE] }
    return { question_id: id, path_ids: [PAGE_REVENUE, AGENT_REVENUE, MV_REVENUE], missing_ids: [] }
  }
  if (sub === D_MARGIN) {
    if (deprecated) return { question_id: id, path_ids: [FCT_INVOICES], missing_ids: [MV_MARGIN] }
    return { question_id: id, path_ids: [MV_MARGIN], missing_ids: [] }
  }
  if (deprecated) return { question_id: id, path_ids: [FCT_INVOICES], missing_ids: [FCT_REFUNDS] }
  return { question_id: id, path_ids: [FCT_REFUNDS], missing_ids: [] }
}

const asset = (p: Partial<OntologyGraphNode> & Pick<OntologyGraphNode, "id" | "label" | "kind">): OntologyGraphNode => ({
  domain_id: null, parent_id: null, parent_name: null, x: 0, y: 0, size: 1, ...p,
})

export const MAP_QUESTIONS: MapQuestion[] = F.facts.map((f) => pathOf(f.n))

function touched(id: string): number {
  return MAP_QUESTIONS.filter((q) => q.path_ids.includes(id) || q.missing_ids.includes(id)).length
}

function domainSize(ids: readonly string[]): number {
  return MAP_QUESTIONS.filter((q) => [...q.path_ids, ...q.missing_ids].some((x) => ids.includes(x))).length
}

const IN_REVENUE = [PAGE_REVENUE, AGENT_REVENUE, FCT_INVOICES, MV_REVENUE]
const placed = (id: string, label: string, kind: string, domain: string, parentName: string, meta?: Record<string, string>) =>
  asset({ id, label, kind, domain_id: domain, parent_id: domain, parent_name: parentName, size: touched(id), ...(meta ? { meta } : {}) })

export const RUN_MAP: RunMap = {
  run_id: F.current.run_id,
  scope: "run",
  status: "ready",
  reason: null,
  questions: MAP_QUESTIONS,
  graph: {
    layout: "tree",
    state: "fresh",
    as_of: "2026-11-06T14:40:00+00:00",
    root: null,
    node_count: 14,
    edge_count: 0,
    domains: {
      truncated: false,
      edges: [],
      nodes: [
        asset({ id: D_FINANCE, label: "Finance", kind: "domain", domain_id: D_FINANCE, member_count: 6, size: domainSize([...IN_REVENUE, MV_MARGIN, FCT_REFUNDS]) }),
        asset({ id: D_REVENUE, label: "Revenue", kind: "sub_domain", domain_id: D_FINANCE, parent_id: D_FINANCE, parent_name: "Finance", member_count: 4, size: domainSize(IN_REVENUE) }),
        asset({ id: D_MARGIN, label: "Margin", kind: "sub_domain", domain_id: D_FINANCE, parent_id: D_FINANCE, parent_name: "Finance", member_count: 1, size: domainSize([MV_MARGIN]) }),
        asset({ id: D_REFUNDS, label: "Refunds", kind: "sub_domain", domain_id: D_FINANCE, parent_id: D_FINANCE, parent_name: "Finance", member_count: 1, size: domainSize([FCT_REFUNDS]) }),
        asset({ id: D_SALES, label: "Sales", kind: "domain", domain_id: D_SALES, member_count: 3, size: domainSize([AGENT_SALES, MV_ORDERS, FCT_ORDERS_RAW]) }),
      ],
    },
    assets: {
      truncated: false,
      edges: [],
      nodes: [
        placed(PAGE_REVENUE, "Revenue", "page", D_REVENUE, "Revenue"),
        placed(AGENT_REVENUE, "Revenue agent", "genie_agent", D_REVENUE, "Revenue"),
        placed(FCT_INVOICES, "fct_invoices_v1", "table", D_REVENUE, "Revenue", { deprecated: "true" }),
        placed(MV_REVENUE, "mv_revenue", "metric_view", D_REVENUE, "Revenue", { certified: "true" }),
        placed(MV_MARGIN, "mv_margin", "metric_view", D_MARGIN, "Margin", { certified: "true" }),
        placed(FCT_REFUNDS, "fct_refunds", "table", D_REFUNDS, "Refunds"),
        placed(AGENT_SALES, "Sales agent", "genie_agent", D_SALES, "Sales"),
        placed(MV_ORDERS, "mv_orders", "metric_view", D_SALES, "Sales"),
        placed(FCT_ORDERS_RAW, "fct_orders_raw", "table", D_SALES, "Sales"),
      ],
    },
  },
}

/** The run's questions with their route check: on-route passes, off-route fails (api 1.61's route_match). */
export const QUESTIONS_WITH_ROUTE: QuestionResult[] = F.questions.map((q, i) => {
  const f = F.facts[i]
  const evaluable = q.outcome !== "not_evaluable"
  if (!evaluable) return q
  return { ...q, checks: [...q.checks, { check_id: "route_match", outcome: f.on_route || f.held_out ? "pass" : "fail", reason: f.on_route || f.held_out ? null : "off_route" }] }
})

export const HELD_OUT: ReadonlySet<string> = new Set(F.facts.filter((f) => f.held_out).map((f) => f.question_id))

export function pathMapDetail(overrides: Partial<RunDetail> = {}): RunDetail {
  return { ...F.detailOf(F.current.run_id), questions: QUESTIONS_WITH_ROUTE, ...overrides }
}

const ROUTE_Q7: RouteStage[] = [
  { stage: "question", status: "ok", labels: [] },
  { stage: "understood", status: "ok", labels: [] },
  { stage: "found_sources", status: "miss", labels: ["Revenue", "fct_invoices_v1"] },
  { stage: "routed", status: "ok", labels: ["Revenue agent"] },
  { stage: "queried", status: "ok", labels: ["fct_invoices_v1"] },
  { stage: "answered", status: "miss", labels: [] },
]

const PATH_Q7: PathEvent[] = [
  { seq: 1, kind: "step", ref: null, label: "Reading the question", at: null },
  { seq: 2, kind: "citation", ref: PAGE_REVENUE, label: "Revenue", at: "2026-11-06T14:05:01Z" },
  { seq: 3, kind: "handoff", ref: "agent:0123456789abcdef0123456789abcdef", label: "Revenue agent", at: "2026-11-06T14:05:02Z" },
  { seq: 4, kind: "citation", ref: "table_or_metric_view:finance.fct_invoices_v1", label: "fct_invoices_v1", at: "2026-11-06T14:05:03Z" },
  { seq: 5, kind: "sql_table", ref: "table:`finance`.`fct_invoices_v1`", label: "finance.fct_invoices_v1", at: "2026-11-06T14:05:04Z" },
  { seq: 6, kind: "answer", ref: null, label: "Answer", at: "2026-11-06T14:05:05Z" },
]

/** Question 7's detail: off-route at Found sources, the certified mv_revenue expected and not cited. */
export function q7Detail(overrides: Partial<QuestionDetail> = {}): QuestionDetail {
  const q = QUESTIONS_WITH_ROUTE[6]
  return {
    run_id: F.current.run_id,
    question_id: Q7,
    question: q.question,
    kind: "target",
    persona: null,
    outcome: q.outcome,
    inconsistent: false,
    not_evaluable_reason: null,
    checks: q.checks,
    diagnosis: null,
    recommendation_ids: [recommendationIdOf(1)],
    miss_stage: "found_sources",
    repeats: [1, 2].map((repeat) => ({
      repeat,
      status: "completed" as const,
      error: null,
      asked_at: "2026-11-06T14:05:00Z",
      latency_ms: 5200,
      final_answer: "EMEA net revenue rose 3.9% QoQ.",
      deep_link: null,
      citations: [],
      query_items: [{ item_id: "item-1", sql: "SELECT 1", source: "handoff" as const }],
      handoff: null,
      observed: true,
      path: PATH_Q7,
      missing: [
        { ref: "metric_view:finance.mv_revenue", label: "mv_revenue", reason: "uncited" as const, domain_ref: D_REVENUE },
      ],
      path_reasons: [],
      trace_id: null,
      trace_status: null,
      scores: [],
      route: ROUTE_Q7,
      query_results: [{ item_id: "item-1", columns: ["quarter", "net_revenue"], row_count: 2, rows: [], rows_cut: false }],
    })),
    ...overrides,
  }
}

/** Question 2's detail: a missing definition ("gross margin"), drawn as a ghost in Margin. */
export function ghostDetail(): QuestionDetail {
  const base = q7Detail()
  return {
    ...base,
    question_id: questionIdOf(2),
    question: QUESTIONS_WITH_ROUTE[1].question,
    miss_stage: "found_sources",
    repeats: base.repeats.map((r) => ({
      ...r,
      path: [{ seq: 1, kind: "citation" as const, ref: "table_or_metric_view:finance.fct_invoices_v1", label: "fct_invoices_v1", at: null }],
      missing: [{ ref: "term:gross margin", label: "gross margin", reason: "missing_definition" as const, domain_ref: D_MARGIN }],
    })),
  }
}

/** An errored repeat: its path stops at Routed. */
export function erroredDetail(): QuestionDetail {
  const base = q7Detail()
  return {
    ...base,
    repeats: base.repeats.map((r) => ({
      ...r,
      status: "error" as const,
      error: { code: "genie_timeout", message: "Timed out", retryable: true },
      path: [...PATH_Q7.slice(0, 4), { seq: 5, kind: "error" as const, ref: null, label: "Timed out", at: null }],
      route: ROUTE_Q7.map((s) => (s.stage === "queried" || s.stage === "answered" ? { ...s, status: "unknown" as const, labels: [] } : s)),
    })),
  }
}

/** A question with no observed events. */
export function emptyDetail(): QuestionDetail {
  const base = q7Detail()
  return { ...base, question_id: Q_NO_PATH, miss_stage: null, repeats: base.repeats.map((r) => ({ ...r, path: [], route: [], missing: [] })) }
}
