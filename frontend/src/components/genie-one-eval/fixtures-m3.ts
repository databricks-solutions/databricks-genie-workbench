/**
 * Typed fixtures for F-092's scope and plan screens, from api 1.16's examples
 * (`contracts/api/openapi.yaml`). Where the examples disagree with each
 * other, one scope's story is kept: version 2 resolved, plan version 1 saved on
 * it, and its estimate (the contract's estimate example is for plan version 2
 * on scope version 3; its numbers are kept).
 */
import type {
  CostEstimate,
  GenerateStarted,
  PatternCard,
  PatternDecision,
  PatternList,
  Plan,
  PlanCell,
  Readiness,
  Resolution,
  Scope,
  ScopeAssetOption,
  ScopeResolveResponse,
  ScopeSummary,
} from "@/types"

export const SCOPE_ID = "finance-revenue"
const USER = "<user>"

export const SCOPE_ASSET_OPTIONS: ScopeAssetOption[] = [
  { kind: "domain", ref: "finance", name: "Finance" },
  { kind: "genie_agent", ref: "0123456789abcdef0123456789abcdef", name: "Finance agent" },
  { kind: "metric_view", ref: "main.demo.mv_revenue", name: "mv_revenue", use_30d: 140 },
  { kind: "table", ref: "main.demo.orders", name: "orders", use_30d: 1 },
  { kind: "schema", ref: "main.demo", name: "demo", child_count: 12 },
]

export const SCOPE_SUMMARY_EXAMPLE: ScopeSummary = {
  scope_id: SCOPE_ID, version: 2, created_by: USER, created_at: "2026-11-05T09:10:00Z", resolved: true, plan_version: 1, benchmark_version: null,
}

export const RESOLUTION_EXAMPLE: Resolution = {
  schema_version: 1,
  scope_id: SCOPE_ID,
  scope_version: 2,
  resolved_at: "2026-11-05T09:10:00Z",
  assets: [
    {
      ref: "main.demo.mv_revenue", kind: "metric_view",
      included_because: [{ via: "explicit", ref: "main.demo.mv_revenue" }, { via: "domain", ref: "finance" }],
      certification: { status: "certified", source: "certified_tag" }, has_comment: true, use_30d: 140, status: "ok", read_as: "app_sp",
    },
    {
      ref: "main.demo.orders", kind: "table",
      included_because: [{ via: "genie_agent", ref: "0123456789abcdef0123456789abcdef" }],
      certification: { status: "unknown", source: null }, has_comment: null, use_30d: null, status: "no_metadata_access", read_as: "app_sp",
    },
  ],
  excluded: [],
  error: null,
}

export const READINESS_EXAMPLE: Readiness = {
  schema_version: 1, scope_id: SCOPE_ID, scope_version: 2, assets: 2, no_metadata_access: 1, certified_metric_views: 1,
  tables_with_comments: 0, pages: null, agents: 1, curated_sql: 4, forecast_governed_or_trusted_share: { value: 0.6, label: "Proposed" },
}

export const RESOLVE_EXAMPLE: ScopeResolveResponse = {
  scope_id: SCOPE_ID, version: 2, resolution: RESOLUTION_EXAMPLE, readiness: READINESS_EXAMPLE,
}

export const PLAN_CELLS: PlanCell[] = [
  {
    cell_id: "c-0123456789abcdef", asset_ref: "main.demo.mv_revenue", shape: "comparison", route_type: "metric_view", measure: "net_revenue",
    group_by: ["region"], filters: [{ dimension: "fiscal_quarter", op: "in", values: ["2026-Q2", "2026-Q3"] }], time_grain: "quarter",
    target_count: 4, forecast_strength: "governed", weight: { use: 0.42, centrality: 0.18, centrality_source: "pagerank" },
    seeds: [{ question: "How did net revenue by region change from Q2 to Q3?", provenance: "history", source_ref: null }],
  },
  {
    cell_id: "c-89abcdef01234567", asset_ref: "0123456789abcdef0123456789abcdef", shape: "aggregation", route_type: "agent_handoff", measure: "bookings",
    group_by: [], filters: [], time_grain: "month", target_count: 3, forecast_strength: "routing",
    weight: { use: 0.2, centrality: 0.05, centrality_source: "degree" }, seeds: [],
  },
]

export const PLAN_EXAMPLE: Plan = {
  schema_version: 1, scope_id: SCOPE_ID, scope_version: 2, plan_version: 1, source: "edited", brief: null,
  cells: PLAN_CELLS, rubric_items: [], created_by: USER, created_at: "2026-11-05T09:15:00Z",
}

export function plan(overrides: Partial<Plan> = {}): Plan {
  return { ...PLAN_EXAMPLE, ...overrides }
}

export const COST_ESTIMATE_EXAMPLE: CostEstimate = {
  scope_id: SCOPE_ID, scope_version: 2, plan_version: 1, questions: 30, repeats: 2, personas: 1, asks: 60,
  model_calls: { planning: 0, phrasing: 30, corroboration: 4, round_trip: 30, quality: 30, repair: 90, rubric: 60 },
  estimated_cost: { amount: null, unit: null, label: "Proposed" },
  over_cap: false,
}

export function costEstimate(overrides: Partial<CostEstimate> = {}): CostEstimate {
  return { ...COST_ESTIMATE_EXAMPLE, ...overrides }
}

export const SCOPE_EXAMPLE: Scope = {
  scope_id: SCOPE_ID,
  version: 2,
  definition: {
    schema_version: 1, scope_id: SCOPE_ID, version: 2, name: "Finance revenue",
    domains: [{ domain_id: null, tag_key: "finance", name: "Finance" }],
    assets: [{ kind: "genie_agent", ref: "0123456789abcdef0123456789abcdef" }, { kind: "metric_view", ref: "main.demo.mv_revenue" }],
    excludes: [], personas: [], owners: [], rubric_items: [], user_timezone: "Europe/London", asset_cap: 500,
    cost_cap: { asks: 2000, model_calls: 5000 }, created_by: USER, created_at: "2026-11-05T09:10:00Z",
  },
  resolution: RESOLUTION_EXAMPLE,
  readiness: READINESS_EXAMPLE,
  plan: PLAN_EXAMPLE,
  created_by: USER,
  created_at: "2026-11-05T09:10:00Z",
}

export function scope(overrides: Partial<Scope> = {}): Scope {
  return { ...SCOPE_EXAMPLE, ...overrides }
}

export const GENERATE_STARTED_EXAMPLE: GenerateStarted = {
  generate_run_id: "5d1c2b3a-4e5f-4a6b-8c7d-9e0f1a2b3c4d", job_run_id: 987654322,
  job_run_url: "https://workspace.example.com/jobs/555000111/runs/987654322",
}

/** Api 1.16's listScopePatterns card, and a corroborated one beside it. */
export const PATTERN_CARD_EXAMPLE: PatternCard = {
  pattern_id: "revenue.net_revenue:comparison",
  question: "How did net revenue by region compare between Q3 and Q2 this fiscal year?",
  restatement: "Net revenue, mv_revenue.net_revenue, fiscal Q3 2026 vs Q2, by region",
  key_preview: {
    columns: [{ name: "region", type_text: "STRING" }, { name: "fiscal_quarter", type_text: "STRING" }, { name: "net_revenue", type_text: "DOUBLE" }],
    row_count: 8,
    rows_hash: "0000000000000000000000000000000000000000000000000000000000000000",
    rows_sample: [["EMEA", "2026-Q2", "1.20"], ["EMEA", "2026-Q3", "1.31"]],
    executed_at: "2026-10-15T14:02:11Z",
  },
  expected_path: [{ kind: "metric_view", ref: "main.demo.mv_revenue" }],
  item_count: 3,
  key_strength: "governed",
  decision: null,
  // api 1.63: the card's section, reasons, checks (two of the seven shown), domains and flag, as the contract's example.
  section: "ready",
  approval_reasons: [],
  checks: [
    { check: "round_trip", outcome: "pass", reason: null },
    { check: "quality", outcome: "pass", reason: null },
  ],
  domains: ["finance"],
  cross_asset: false,
  // api 1.56: what a right answer uses, the expected side of the answer inventory.
  expected_inventory: [
    { kind: "fact", ref: null, asset_kind: null, columns: ["region", "fiscal_quarter", "net_revenue"], row_count: 8, sql: null, measure: null, group_by: [], time_grain: null, behaviour: null },
    { kind: "read", ref: "main.demo.mv_revenue", asset_kind: "metric_view", columns: [], row_count: null, sql: null, measure: null, group_by: [], time_grain: null, behaviour: null },
    { kind: "query", ref: null, asset_kind: null, columns: [], row_count: null, sql: "SELECT region, fiscal_quarter, MEASURE(net_revenue) AS net_revenue FROM main.demo.mv_revenue GROUP BY ALL", measure: "net_revenue", group_by: ["region"], time_grain: "quarter", behaviour: null },
    { kind: "behaviour", ref: null, asset_kind: null, columns: [], row_count: null, sql: null, measure: null, group_by: [], time_grain: null, behaviour: "answer" },
  ],
}

export const CORROBORATED_CARD: PatternCard = {
  pattern_id: "orders.order_count:aggregation",
  question: "How many orders did each region place last month?",
  restatement: "Order count, orders, last calendar month, by region",
  key_preview: null,
  expected_path: [{ kind: "table", ref: "main.demo.orders" }],
  item_count: 6,
  key_strength: "corroborated",
  decision: null,
}

export function patternList(patterns: unknown[] = [PATTERN_CARD_EXAMPLE, CORROBORATED_CARD], benchmarkVersion = 1): PatternList {
  return { scope_id: SCOPE_ID, benchmark_version: benchmarkVersion, patterns: patterns as PatternCard[] }
}

export function patternDecision(overrides: Partial<PatternDecision> = {}): PatternDecision {
  return {
    scope_id: SCOPE_ID, pattern_id: PATTERN_CARD_EXAMPLE.pattern_id, decision: "reject",
    reason: "Fiscal quarters aren't how this team reads revenue", decided_by: USER, decided_at: "2026-11-05T10:15:00Z",
    ...overrides,
  }
}
