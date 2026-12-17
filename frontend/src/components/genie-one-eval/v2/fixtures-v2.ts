/**
 * The canonical UX v2 fixture: the prototype's fictional "Finance +
 * Sales" dataset, typed against the API mirrors. `RAW_V2` holds the rows as the
 * prototype writes them; `buildFixtureV2` derives every count from the 60
 * question rows, so one changed row moves every screen and the invariants in
 * `consistency.ts` catch it. Fictional throughout: no host, ID, person or
 * company is real.
 */
import { accuracyText, arrowText, fixCounts, pctOf, retestAllLabel } from "@/lib/genie-one-eval-v2"
import type {
  ChangeSummary,
  EvalRunStatus,
  FixState,
  GenieOneEvalConfig,
  GrantStatus,
  Measure,
  OwnerGroup,
  QuestionOutcome,
  QuestionResult,
  QuestionSetInfo,
  Recommendation,
  RecommendationLever,
  RunBaseline,
  RunChanges,
  RunDetail,
  RunHeadline,
  RunRecommendations,
  RunSummary,
  Scorecard,
  Verification,
} from "@/types"

// ----- IDs: built, never written out -----

const hex = (n: number, width: number) => n.toString(16).padStart(width, "0")
/** A fictional run ID: the nil UUID's shape with `n` in its last group. */
export const runIdOf = (n: number) => [hex(0, 8), hex(0, 4), "4000", "8000", hex(n, 12)].join("-")
/** A fictional application ID for the evaluation identity. */
export const principalOf = (n: number) => [hex(0, 8), hex(0, 4), "4000", "9000", hex(n, 12)].join("-")
/** A fictional recommendation ID: 64 hex digits, as the API's SHA-256. */
export const recommendationIdOf = (n: number) => hex(n, 64)
export const questionIdOf = (n: number) => `q-${String(n).padStart(3, "0")}`

// ----- Raw rows -----

export type RawStrength = "certified" | "defined" | "inferred"
export type RawOutcome = "right" | "wrong" | "na" | "held"

export interface RawRun {
  n: number
  /** The runs table's When column. */
  when: string
  startedAt: string
  version: string
  /** Which evaluation identity asked: 1 is the scope's, 2 an older one. */
  principal: number
  status: EvalRunStatus
  right?: number
  evaluable?: number
  baseline?: boolean
  current?: boolean
  /** Fix numbers this run retests. */
  retestOf?: number[]
  plot?: boolean
}

export interface RawFix {
  n: number
  /** The owner as the screens name it: an asset owner by name, the curator, or an agent's author. */
  owner: string
  /** package/recommendation.yaml owner_role. */
  ownerRole: string
  ownerRef: string
  /** package/diagnosis.yaml category, and its step. */
  category: string
  step: number
  title: string
  state: FixState
  confidence: "Likely" | "Possible"
  /** Index into `causes`; the wrong rows that match it are its evidence. Null: the improved rows. */
  cause: number | null
  lever: RecommendationLever
  /** package/recommendation.yaml action. */
  action: string
  /** "<kind>:<ref>". */
  target: string
  content: string
  /** Run number that proposed it. */
  proposedBy: number
  applied?: { by: string; at: string }
}

export interface RawScopeCard {
  id: string
  name: string
  acc: number | null
  right: number | null
  denom: number | null
  notEval: number
  delta: number | null
}

export interface RawV2 {
  setName: string
  setRef: string
  repeats: number
  questions: string[]
  heldIds: number[]
  heldWrongIds: number[]
  wrongIds: number[]
  notEvaluable: Record<number, string>
  corroboratedIds: number[]
  definedIds: number[]
  regressedIds: number[]
  improvedIds: number[]
  offRouteIds: number[]
  variedIds: number[]
  salesIds: number[]
  wrongWhy: Record<number, string>
  rightWhy: string[]
  routes: string[]
  routeOverrides: Record<number, string>
  financeDomains: string[]
  causes: { step: string; cause: string; match: RegExp; owner: string }[]
  runs: RawRun[]
  baselineSetBy: string
  baselineSetAt: string
  fixes: RawFix[]
  /** Fix 3's own questions that regressed on its retest. */
  verifiedRegressed: number
  scopes: RawScopeCard[]
  forecastGt: string
  homeFixesLine: string
  termUses: Record<"persona" | "owner_role" | "benchmark" | "fiscal_calendar", { route: string; text: string }>
  step5Actions: { label: string; primary: boolean }[]
  grants: { id: string; required: boolean; status: GrantStatus["status"]; object: string; privilege: string }[]
}

export const RAW_V2: RawV2 = {
  setName: "Finance + Sales",
  setRef: "dataset_finance_sales",
  repeats: 2,
  questions: [
    "What was net revenue by region last quarter?", "What was gross margin for enterprise customers last fiscal year?", "Which customers ordered most in October?", "What was the refund rate in Q3?", "Top 5 products by revenue this year?", "How many open invoices were older than 60 days in Benelux?", "How did net revenue change quarter over quarter in EMEA?", "What was pipeline value by stage in Q3 2026?", "What was gross margin for SMB customers in Q3 2025?", "How many enterprise accounts churned in Q3?",
    "What was net revenue for DACH over the last four quarters?", "Which region grew fastest in Q2 2026?", "What was operating margin in APAC last fiscal year?", "How many active customers did we have in Nordics in October?", "What was net revenue per order by channel in Q1 2026?", "What were total bookings by quarter in 2025?", "What was average order value by segment in Q3 2026?", "What was ARR for the public sector in 2025?", "Which product line had the highest refund rate in Q3?", "How many renewals closed in UK&I last month?",
    "How did pipeline change in EMEA over the last two quarters?", "What was net revenue for Iberia last quarter?", "List the ten largest invoices by value in Q2 2026.", "What is the DSO for Benelux this quarter?", "How many orders were placed in August?", "Show revenue by month for UK&I this year.", "Which sales reps closed the most deals in Q1?", "Revenue by segment for Q3 compared with Q3 last year?", "What share of revenue came from enterprise customers in Q1 2026?", "What is the churn rate for the mid-market segment?",
    "How many credit notes were issued in Q2 2026?", "What was net revenue in ANZ for Q4 2025?", "Which channel brought the most new accounts in 2026?", "What is the gross margin trend for LATAM over four quarters?", "How many invoices are still unpaid after 90 days?", "What was the average deal size in Q3 2026 for APAC?", "Top three regions by refund value this year?", "What was net revenue for the Americas in fiscal Q3 2026?", "How many trial accounts converted to paid in Q2?", "What is revenue per employee for the Nordics?",
    "Which product had the most returns in September?", "How did enterprise renewals change year over year?", "What was total order count by month in 2026?", "What share of orders shipped late in Q1?", "How many customers bought two or more products in 2025?", "What was net revenue by product family in Q2 2026?", "Which cost centre had the biggest margin drop in Q3?", "What is the net-to-gross ratio for the UK in 2026?", "How many accounts are flagged as at risk this quarter?", "What was the gross margin target for 2027?",
    "Top sales reps by pipeline in EMEA this quarter?", "How did invoice volume compare with last year?", "What was the average payment delay in days for DACH?", "Which segment has the highest churn in Q1?", "What was revenue in LATAM for the first half of 2026?", "How many new logos did APAC win in Q4?", "What was the refund count in Q2 by region?", "What was net revenue by quarter for the public sector?", "Which accounts have had no order in the last 180 days?", "How many open opportunities are over €1M in value?",
  ],
  heldIds: [10, 16, 20, 27, 35, 41, 46, 52, 55, 58],
  heldWrongIds: [16, 46, 58],
  wrongIds: [2, 3, 6, 7, 9, 12, 13, 15, 19, 22, 24, 28, 31],
  notEvaluable: { 4: "fct_refunds", 18: "fct_contracts", 30: "fct_accounts", 44: "fct_orders_late" },
  corroboratedIds: [16, 35, 55, 58, 11, 12, 18, 21, 24, 29, 33, 38, 40, 47],
  definedIds: [20, 41, 3, 5, 8, 14, 15, 17, 25, 26, 31, 44],
  regressedIds: [2, 3, 6, 7, 9, 15, 22],
  improvedIds: [1, 23, 32, 34, 36],
  offRouteIds: [2, 6, 7, 9, 12, 13, 22, 24, 28, 5, 11, 37],
  variedIds: [9, 12, 24, 40, 47],
  salesIds: [3, 8, 14, 15, 17, 21, 25, 26, 29, 31, 33, 40, 5, 9, 11, 24],
  wrongWhy: {
    2: "No definition for \"gross margin\"", 3: "Wrong query in the Sales agent", 6: "Cited deprecated fct_invoices_v1", 7: "Cited deprecated fct_invoices_v1",
    9: "Fiscal vs calendar quarter", 12: "No definition for \"net revenue\"", 13: "Cited deprecated fct_invoices_v1", 15: "Wrong query in the Revenue agent",
    19: "Fiscal vs calendar quarter", 22: "Cited deprecated fct_invoices_v1", 24: "No definition for \"DSO\"", 28: "Cited deprecated fct_invoices_v1", 31: "Wrong query in the Sales agent",
  },
  rightWhy: ["Matched the Certified key (2 rows)", "Matched the reference (6 rows)", "Matched the Certified key (12 rows)", "Matched the Defined key (4 rows)"],
  routes: ["Sales agent", "Metric view", "Revenue agent", "—"],
  routeOverrides: { 7: "Revenue agent" },
  financeDomains: ["Finance › Revenue", "Finance › Margin", "Finance › Refunds"],
  causes: [
    { step: "Finding the sources", cause: "Cited a deprecated table", match: /deprecated/i, owner: "Dana Lee" },
    { step: "Finding the sources", cause: "No definition for a business term", match: /No definition/, owner: "Curator" },
    { step: "Querying", cause: "Wrong query inside an agent", match: /Wrong query/, owner: "Agent author" },
    { step: "Understanding the question", cause: "Fiscal vs calendar quarter", match: /Fiscal/, owner: "Curator" },
  ],
  runs: [
    { n: 8, when: "6 Nov 14:02", startedAt: "2026-11-06T14:02:00", version: "v3", principal: 1, status: "succeeded", right: 26, evaluable: 37, current: true, plot: true },
    { n: 7, when: "4 Nov 09:10", startedAt: "2026-11-04T09:10:00", version: "v3", principal: 1, status: "succeeded", retestOf: [3] },
    { n: 6, when: "28 Oct ★", startedAt: "2026-10-28T10:00:00", version: "v3", principal: 1, status: "succeeded", right: 28, evaluable: 37, baseline: true, plot: true },
    { n: 5, when: "21 Oct", startedAt: "2026-10-21T10:00:00", version: "v3", principal: 1, status: "succeeded", right: 27, evaluable: 37, plot: true },
    { n: 4, when: "15 Oct", startedAt: "2026-10-15T10:00:00", version: "v3", principal: 1, status: "failed" },
    { n: 3, when: "14 Oct", startedAt: "2026-10-14T10:00:00", version: "v3", principal: 1, status: "succeeded", right: 28, evaluable: 37, plot: true },
    { n: 2, when: "7 Oct", startedAt: "2026-10-07T10:00:00", version: "v3", principal: 1, status: "succeeded", right: 27, evaluable: 37, plot: true },
    { n: 1, when: "30 Sep", startedAt: "2026-09-30T10:00:00", version: "v2", principal: 2, status: "succeeded", right: 30, evaluable: 42 },
  ],
  baselineSetBy: "Dana Lee",
  baselineSetAt: "2026-10-28T16:00:00",
  fixes: [
    {
      n: 1, owner: "Dana Lee", ownerRole: "source_owner", ownerRef: "Dana Lee", category: "stale_context", step: 2,
      title: "Stop Genie One using the deprecated fct_invoices_v1", state: "applied", confidence: "Likely",
      cause: 0, lever: "comment", action: "extend_comment", target: "table:finance.fct_invoices_v1", proposedBy: 8, applied: { by: "Dana Lee", at: "2026-11-06T16:30:00" },
      content: "COMMENT ON TABLE finance.fct_invoices_v1 IS\n'Deprecated: superseded by finance.mv_revenue. Use mv_revenue for net revenue.';",
    },
    {
      n: 2, owner: "Curator", ownerRole: "curator", ownerRef: "finance-curators", category: "missing_context", step: 2,
      title: "Define \"gross margin\" on a Page", state: "proposed", confidence: "Likely",
      cause: 1, lever: "page", action: "create_page", target: "domain:finance_margin", proposedBy: 8,
      content: "Gross margin = (net revenue − cost of goods sold) / net revenue, by fiscal period.\nSource: mv_margin.gross_margin_pct (certified).",
    },
    {
      n: 3, owner: "Curator", ownerRole: "curator", ownerRef: "finance-curators", category: "conflicting_definitions", step: 2,
      title: "Consolidate the net revenue Page", state: "verified", confidence: "Likely",
      cause: null, lever: "page", action: "consolidate_pages", target: "domain:finance_revenue", proposedBy: 6, applied: { by: "Dana Lee", at: "2026-11-02T11:00:00" },
      content: "Net revenue = gross revenue − refunds − credit notes, by fiscal period.\nSource: mv_revenue.net_revenue (certified).",
    },
    {
      n: 4, owner: "Agent author", ownerRole: "agent_author", ownerRef: "Revenue agent", category: "wrong_query_in_agent", step: 4,
      title: "Wrong query inside the Revenue agent", state: "proposed", confidence: "Possible",
      cause: 2, lever: "auto_optimize_seeds", action: "seed_benchmark", target: "agent:revenue_agent", proposedBy: 8,
      content: "Run Auto-Optimize on the Revenue agent with these 3 questions as benchmarks.",
    },
  ],
  verifiedRegressed: 0,
  scopes: [
    { id: "finance", name: "Finance + Sales", acc: 70, right: 26, denom: 37, notEval: 4, delta: -6 },
    { id: "ops", name: "Operations", acc: 84, right: 36, denom: 43, notEval: 2, delta: 3 },
    { id: "care", name: "Customer Care", acc: 91, right: 21, denom: 23, notEval: 0, delta: 0 },
    { id: "board", name: "Q4 board pack", acc: null, right: null, denom: null, notEval: 0, delta: null },
  ],
  forecastGt: "About 75% Certified or Defined keys (forecast)",
  homeFixesLine: "Curator 1 · Dana Lee 1 · Agent author 1",
  termUses: {
    persona: { route: "#/new-scope/2", text: "Personas (optional)" },
    owner_role: { route: "#/home", text: "Fixes waiting, by owner role: Curator 1 · Dana Lee 1 · Agent author 1" },
    benchmark: { route: "#/scope/benchmark", text: "Benchmark v3 (current) · generated 4 Nov from scope version 4 · 60 questions" },
    fiscal_calendar: { route: "#/scope/settings", text: "Fiscal calendar · Year starts 1 Feb (pins \"last fiscal quarter\")" },
  },
  step5Actions: [
    { label: "Finish without running", primary: false },
    { label: "Run benchmark", primary: true },
  ],
  grants: [
    { id: "app_sp.catalog.use_catalog", required: true, status: "ok", object: "demo_catalog", privilege: "USE CATALOG" },
    { id: "app_sp.engine_schema.read_write", required: true, status: "ok", object: "demo_catalog.genie_one_eval", privilege: "USE SCHEMA, CREATE TABLE, SELECT, MODIFY" },
    { id: "app_sp.sql_warehouse.can_use", required: true, status: "ok", object: "SQL warehouse", privilege: "CAN_USE" },
    { id: "app_sp.job.can_manage", required: true, status: "ok", object: "job genie-one-eval-runner", privilege: "CAN_MANAGE" },
    { id: "app_sp.system_catalog.use_catalog", required: false, status: "ok", object: "system", privilege: "USE CATALOG" },
    { id: "app_sp.system_ai_gateway_usage.select", required: false, status: "missing", object: "system.ai_gateway.usage", privilege: "USE SCHEMA, SELECT" },
  ],
}

// ----- The built fixture -----

/** What a question row says beyond `QuestionResult`: its key, whether it's held out, and where it went. */
export interface QuestionFacts {
  n: number
  question_id: string
  key_strength: RawStrength
  held_out: boolean
  /** The headline-side outcome; a held-out row is `held`, its own result in `held_result`. */
  outcome: RawOutcome
  held_result: "right" | "wrong" | "na" | null
  why: string
  domain: string
  route: string
  on_route: boolean
  varied: boolean
  change: "improved" | "regressed" | null
}

export interface RunsRow {
  run_id: string
  when: string
  version: string
  /** "70% (26 of 37)", or null for a run with no accuracy of its own (a retest, a failure). */
  accuracy: string | null
  pct: number | null
  /** Points against the baseline's displayed percentage: "▼ 6", "–". */
  vs: string | null
  plot: boolean
}

export interface TrendPoint {
  label: string
  value: number
  baseline: boolean
}

export interface FlowData {
  dom: Record<string, number>
  route: Record<string, number>
  out: Record<string, number>
  d2r: Record<string, number>
  r2o: Record<string, number>
}

export const FIX_STATE_VARIANTS = ["default", "applied", "retesting", "verified", "no_effect", "regressed", "not_enough_evidence"] as const
export type FixStateVariant = (typeof FIX_STATE_VARIANTS)[number]

export interface FixtureV2 {
  raw: RawV2
  facts: QuestionFacts[]
  questions: QuestionResult[]
  /**
   * Each `headline` holds the prototype's population: Certified or Defined, held
   * out apart. api 1.21's `headline()` counts every question the run asked, so
   * it can't return these numbers for these rows.
   */
  runs: RunSummary[]
  current: RunSummary
  baselineRun: RunSummary
  baseline: RunBaseline
  changes: RunChanges
  recommendations: Recommendation[]
  config: GenieOneEvalConfig
  counts: ReturnType<typeof countsOf>
  text: Record<"headline" | "gov" | "tru" | "cor" | "wrong" | "changed" | "changedBase" | "repeats" | "keys" | "gtShare", string>
  causes: { step: string; cause: string; owner: string; n: number }[]
  flow: FlowData
  chips: { all: number; wrong: number; regressed: number; improved: number; na: number; held: number }
  runsRows: RunsRow[]
  trend: TrendPoint[]
  /** Fix states per variant: fix 1 moves through its verdicts, the rest as proposed. */
  fixStates: Record<FixStateVariant, FixState[]>
  /** The Fixes screen's batch retest label per variant. */
  retestLabels: Record<FixStateVariant, string | null>
  /** Screen text by route, for the term audits until the screens land. */
  screens: Record<string, string[]>
  /** `GET /question-sets`: the set's current version. */
  questionSets: QuestionSetInfo[]
  /** `GET /runs/{run_id}` for any of `runs`. */
  detailOf: (runId: string) => RunDetail
  /** `GET /runs/{run_id}/scorecard` for a finished run. */
  scorecardOf: (runId: string) => Scorecard
  /** `GET /runs/{run_id}/recommendations`: the run's own fixes, by owner and lever. */
  recommendationsOf: (runId: string) => RunRecommendations
}

function factsOf(raw: RawV2): QuestionFacts[] {
  return raw.questions.map((_, i) => {
    const n = i + 1
    const held = raw.heldIds.includes(n)
    const na = n in raw.notEvaluable
    const outcome: RawOutcome = held ? "held" : raw.wrongIds.includes(n) ? "wrong" : na ? "na" : "right"
    const evaluable = outcome === "right" || outcome === "wrong"
    const why = outcome === "wrong" ? raw.wrongWhy[n] ?? ""
      : outcome === "na" ? `Can't read ${raw.notEvaluable[n]} · Request access`
        : outcome === "held" ? "Not used to choose fixes"
          : raw.rightWhy[n % raw.rightWhy.length]
    return {
      n,
      question_id: questionIdOf(n),
      key_strength: raw.corroboratedIds.includes(n) ? "inferred" : raw.definedIds.includes(n) ? "defined" : "certified",
      held_out: held,
      outcome,
      held_result: held ? (na ? "na" : raw.heldWrongIds.includes(n) ? "wrong" : "right") : null,
      why,
      domain: raw.routeOverrides[n] != null ? raw.financeDomains[0]
        : raw.salesIds.includes(n) ? "Sales › Pipeline" : raw.financeDomains[n % raw.financeDomains.length],
      route: raw.routeOverrides[n] ?? raw.routes[n % raw.routes.length],
      on_route: evaluable && !raw.offRouteIds.includes(n),
      varied: raw.variedIds.includes(n),
      change: raw.improvedIds.includes(n) ? "improved" : raw.regressedIds.includes(n) ? "regressed" : null,
    }
  })
}

function countsOf(raw: RawV2, facts: QuestionFacts[]) {
  const cnt = (rows: QuestionFacts[], keep: (r: QuestionFacts) => boolean) => rows.filter(keep).length
  const scored = facts.filter((r) => !r.held_out)
  const held = facts.filter((r) => r.held_out)
  const evaluable = scored.filter((r) => r.outcome !== "na")
  const gt = evaluable.filter((r) => r.key_strength !== "inferred")
  const cr = evaluable.filter((r) => r.key_strength === "inferred")
  const byKey = (rows: QuestionFacts[]) => ({
    certified: cnt(rows, (r) => r.key_strength === "certified"),
    defined: cnt(rows, (r) => r.key_strength === "defined"),
    inferred: cnt(rows, (r) => r.key_strength === "inferred"),
  })
  const regressed = cnt(gt, (r) => r.change === "regressed")
  const improved = cnt(gt, (r) => r.change === "improved")
  const gtRight = cnt(gt, (r) => r.outcome === "right")
  // Right on the baseline: regressed ones were, improved ones weren't, the rest as now.
  const baseRight = cnt(gt, (r) => r.change === "regressed" || (r.change == null && r.outcome === "right"))
  const keyTotals = byKey(facts)
  const headline = pctOf(gtRight, gt.length)
  const basePct = pctOf(baseRight, gt.length)
  return {
    total: facts.length,
    scored: scored.length,
    held: held.length,
    evaluable: evaluable.length,
    notEval: cnt(scored, (r) => r.outcome === "na"),
    right: cnt(evaluable, (r) => r.outcome === "right"),
    wrong: cnt(evaluable, (r) => r.outcome === "wrong"),
    gtEval: gt.length,
    gtRight,
    gtWrong: cnt(gt, (r) => r.outcome === "wrong"),
    crEval: cr.length,
    crRight: cnt(cr, (r) => r.outcome === "right"),
    crWrong: cnt(cr, (r) => r.outcome === "wrong"),
    certifiedEval: cnt(gt, (r) => r.key_strength === "certified"),
    certifiedRight: cnt(gt, (r) => r.key_strength === "certified" && r.outcome === "right"),
    definedEval: cnt(gt, (r) => r.key_strength === "defined"),
    definedRight: cnt(gt, (r) => r.key_strength === "defined" && r.outcome === "right"),
    regressed,
    improved,
    unchanged: gt.length - regressed - improved,
    baseRight,
    consistent: cnt(evaluable, (r) => !r.varied),
    onRoute: cnt(evaluable, (r) => r.on_route),
    offRoute: cnt(evaluable, (r) => !r.on_route),
    heldEval: cnt(held, (r) => r.held_result !== "na"),
    heldRight: cnt(held, (r) => r.held_result === "right"),
    keyTotals,
    scoredKeys: byKey(scored),
    heldKeys: byKey(held),
    notEvalKeys: byKey(scored.filter((r) => r.outcome === "na")),
    gtKeys: keyTotals.certified + keyTotals.defined,
    asks: facts.length * raw.repeats,
    headline,
    basePct,
    delta: headline - basePct,
  }
}

const OUTCOME: Record<"right" | "wrong" | "na", QuestionOutcome> = { right: "pass", wrong: "fail", na: "not_evaluable" }

function questionOf(raw: RawV2, f: QuestionFacts): QuestionResult {
  const outcome = OUTCOME[f.outcome === "held" ? f.held_result ?? "right" : f.outcome]
  return {
    question_id: f.question_id,
    question: raw.questions[f.n - 1],
    kind: "target",
    outcome,
    inconsistent: f.varied,
    repeats_errored: 0,
    checks: [{
      check_id: "rows_match",
      outcome,
      reason: outcome === "not_evaluable" ? "reference_no_access" : null,
      ...(outcome === "not_evaluable" ? { object: raw.notEvaluable[f.n] } : {}),
    }],
    answer_outcome: outcome === "not_evaluable" ? null : outcome,  // api 1.144 (lane M24d): rows_match's
    repeats: Array.from({ length: raw.repeats }, (_, i) => ({
      repeat: i + 1, status: "completed" as const, error_code: null, deep_link: null, citations: [],
    })),
  }
}

const notComparable = (reason: ChangeSummary["reason"], withRunId: string | null, versionsDiffer = false): ChangeSummary => ({
  with_run_id: withRunId, comparable: false, reason, versions_differ: versionsDiffer,
  shared_questions: null, evaluable_in_both: null, improved: null, regressed: null, unchanged: null, delta_pts: null,
})

const round1 = (x: number) => Math.round(x * 10) / 10

/** A run's fixes still proposed, by owner role. */
function fixesWaitingOf(recommendations: readonly Recommendation[], runId: string): Record<string, number> {
  return recommendations
    .filter((r) => r.run_id === runId && (r.fix_state ?? "proposed") === "proposed")
    .reduce<Record<string, number>>((m, r) => ({ ...m, [r.owner_role]: (m[r.owner_role] ?? 0) + 1 }), {})
}

function runsOf(raw: RawV2, counts: ReturnType<typeof countsOf>, baseline: RunBaseline, recommendations: readonly Recommendation[]): RunSummary[] {
  const base = raw.runs.find((r) => r.baseline)
  return raw.runs.map((r) => {
    const finished = r.status === "succeeded" || r.status === "partial"
    const scored = r.right != null && r.evaluable != null
    const headline: RunHeadline | null = !finished ? null : r.retestOf != null
      ? { right: counts.improved, evaluable: counts.improved, total: counts.improved, value: 1, reason: null, not_evaluable: 0, not_evaluable_by_reason: {}, partial: false, consistent: null, consistency_evaluable: 0 }
      : scored ? {
        right: r.right!, evaluable: r.evaluable!, total: r.evaluable! + counts.notEval, value: r.right! / r.evaluable!, reason: null,
        not_evaluable: counts.notEval, not_evaluable_by_reason: { reference_no_access: counts.notEval }, partial: false,
        consistent: r.current ? counts.consistent : null, consistency_evaluable: r.current ? counts.evaluable : 0,
      } : null
    let vs: ChangeSummary | null = null
    if (r.baseline) vs = notComparable("is_baseline", null)
    else if (r.principal !== base?.principal || r.version !== base?.version) vs = notComparable("other_identity", baseline.run_id, r.version !== base?.version)
    else if (scored && base?.right != null) {
      const improved = r.current ? counts.improved : Math.max(0, r.right! - base.right)
      const regressed = r.current ? counts.regressed : Math.max(0, base.right - r.right!)
      vs = {
        with_run_id: baseline.run_id, comparable: true, reason: null, versions_differ: false,
        shared_questions: counts.total, evaluable_in_both: r.evaluable!, improved, regressed, unchanged: r.evaluable! - improved - regressed,
        delta_pts: round1((100 * (r.right! - base.right)) / r.evaluable!),
      }
    }
    return {
      run_id: runIdOf(r.n),
      status: r.status,
      phase: r.status === "failed" ? "prepare" : null,
      question_set_ref: raw.setRef,
      question_set_name: raw.setName,
      question_set_version: r.version,
      triggered_by: raw.baselineSetBy,
      eval_identity: "group",
      repeats: raw.repeats,
      started_at: r.startedAt,
      finished_at: r.startedAt,
      questions_total: r.retestOf != null ? counts.improved : counts.total,
      questions_passed: headline?.right ?? null,
      questions_evaluable: headline?.evaluable ?? null,
      set_kind: "target",
      answer_accuracy: headline ? { value: headline.value, evaluable: headline.evaluable, total: headline.total } : null,
      mlflow: { status: "recorded", reason: null, step: null },
      scope_id: null,
      scope_version: null,
      benchmark_version: null,
      headline,
      baseline,
      vs_baseline: vs,
      eval_principal: principalOf(r.principal),
      fixes_waiting: finished ? fixesWaitingOf(recommendations, runIdOf(r.n)) : null,
      retest_of: r.retestOf?.map(recommendationIdOf) ?? null,
    }
  })
}

function recommendationsOf(raw: RawV2, facts: QuestionFacts[], counts: ReturnType<typeof countsOf>): Recommendation[] {
  const retest = raw.runs.find((r) => r.retestOf != null)
  return raw.fixes.map((x) => {
    const evidence = x.cause == null
      ? facts.filter((r) => r.change === "improved")
      : facts.filter((r) => r.outcome === "wrong" && raw.causes[x.cause!].match.test(r.why))
    const verification: Verification | null = x.state === "verified" && retest ? {
      before_run_id: runIdOf(x.proposedBy),
      retest_run_id: runIdOf(retest.n),
      improved: counts.improved,
      regressed: raw.verifiedRegressed,
      changed: counts.improved + raw.verifiedRegressed,
      p_value: 0.031,
      must_never_break_breaks: [],
      must_never_break: "checked",
      result: "verified",
      verified_at: retest.startedAt,
    } : null
    return {
      recommendation_id: recommendationIdOf(x.n),
      run_id: runIdOf(x.proposedBy),
      theme_id: null,
      category: x.category,
      lever: x.lever,
      action: x.action,
      target_ref: x.target,
      owner_role: x.ownerRole,
      owner_ref: x.ownerRef,
      proposed_content: x.content,
      evidence: {
        schema_version: 1,
        category: x.category,
        step: x.step,
        question_ids: evidence.map((r) => r.question_id),
        items: [],
      },
      expected_effect: { schema_version: 1, question_ids: evidence.map((r) => r.question_id) },
      reach: x.lever === "comment" ? "asset" : "domain",
      prerequisites: { schema_version: 1, items: [] },
      confidence: x.confidence,
      verification_status: "pending",
      rank_score: null,
      artifact: { media_type: x.lever === "comment" ? "application/sql" : "text/markdown", filename: `fix-${x.n}.${x.lever === "comment" ? "sql" : "md"}` },
      open_asset_url: null,
      fix_state: x.state,
      applied: x.applied ? { applied_by: x.applied.by, applied_at: x.applied.at, before_run_id: runIdOf(x.proposedBy) } : null,
      verification,
    }
  })
}

function flowOf(facts: QuestionFacts[]): FlowData {
  const dom = (r: QuestionFacts) => r.held_out ? "held" : r.outcome === "na" ? "na" : r.domain.startsWith("Sales") ? "Sales" : "Finance"
  const rc = (r: QuestionFacts) => r.held_out ? "held" : r.outcome === "na" ? "na" : r.on_route ? "on" : "off"
  const oc = (r: QuestionFacts) => r.held_out ? "held" : r.outcome
  const tally = (key: (r: QuestionFacts) => string) =>
    facts.reduce<Record<string, number>>((m, r) => ({ ...m, [key(r)]: (m[key(r)] ?? 0) + 1 }), {})
  const pair = (a: (r: QuestionFacts) => string, b: (r: QuestionFacts) => string) => tally((r) => `${a(r)}|${b(r)}`)
  return { dom: tally(dom), route: tally(rc), out: tally(oc), d2r: pair(dom, rc), r2o: pair(rc, oc) }
}

function runsRowsOf(raw: RawV2): RunsRow[] {
  const base = raw.runs.find((r) => r.baseline)
  const basePct = base?.right != null && base.evaluable != null ? pctOf(base.right, base.evaluable) : null
  return raw.runs.map((r) => {
    const scored = r.right != null && r.evaluable != null
    const pct = scored ? pctOf(r.right!, r.evaluable!) : null
    const comparable = base != null && r.version === base.version && r.principal === base.principal
    return {
      run_id: runIdOf(r.n),
      when: r.when,
      version: r.version,
      accuracy: scored ? accuracyText(r.right!, r.evaluable!) : null,
      pct,
      vs: pct == null || basePct == null ? null : r.baseline || !comparable ? "–" : arrowText(pct - basePct),
      plot: r.plot === true,
    }
  })
}

export function buildFixtureV2(raw: RawV2 = RAW_V2): FixtureV2 {
  const facts = factsOf(raw)
  const counts = countsOf(raw, facts)
  const baseRaw = raw.runs.find((r) => r.baseline)!
  const baseline: RunBaseline = { run_id: runIdOf(baseRaw.n), chosen_by: "person", set_by: raw.baselineSetBy, set_at: raw.baselineSetAt }
  const recommendations = recommendationsOf(raw, facts, counts)
  const runs = runsOf(raw, counts, baseline, recommendations)
  const current = runs.find((r) => r.run_id === runIdOf(raw.runs.find((x) => x.current)!.n))!
  const baselineRun = runs.find((r) => r.run_id === baseline.run_id)!
  const gt = facts.filter((r) => !r.held_out && r.outcome !== "na" && r.key_strength !== "inferred")
  const changes: RunChanges = {
    run_id: current.run_id,
    baseline,
    summary: current.vs_baseline!,
    improved_ids: gt.filter((r) => r.change === "improved").map((r) => r.question_id),
    regressed_ids: gt.filter((r) => r.change === "regressed").map((r) => r.question_id),
    unchanged_ids: gt.filter((r) => r.change == null).map((r) => r.question_id),
    new_ids: [],
    retired_ids: [],
  }
  const config: GenieOneEvalConfig = {
    enabled: true,
    configured: true,
    catalog: "demo_catalog",
    schema: "genie_one_eval",
    job_id: 4242,
    can_start: true,
    group_configured: true,
    grants: raw.grants.map((g) => ({
      id: g.id, identity: "app_sp", object: g.object, privilege: g.privilege, status: g.status, required: g.required,
      grant_sql: `GRANT ${g.privilege} ON ${g.object} TO \`genie-workbench\`;`, needed_for: [],
    })),
    caller_is_admin: true,
  }
  const text = {
    headline: `${counts.gtRight} of ${counts.gtEval} Certified or Defined questions right`,
    gov: accuracyText(counts.certifiedRight, counts.certifiedEval),
    tru: accuracyText(counts.definedRight, counts.definedEval),
    cor: accuracyText(counts.crRight, counts.crEval),
    wrong: `${counts.wrong} wrong (${counts.gtWrong} Certified or Defined, ${counts.crWrong} Inferred)`,
    changed: `${counts.regressed} regressed, ${counts.improved} improved, ${counts.unchanged} unchanged`,
    changedBase: `Of the ${counts.gtEval} Certified or Defined in both`,
    repeats: `${pctOf(counts.consistent, counts.evaluable)}% (${counts.consistent} of ${counts.evaluable} evaluable)`,
    keys: `Certified ${counts.keyTotals.certified} · Defined ${counts.keyTotals.defined} · Inferred ${counts.keyTotals.inferred}`,
    gtShare: `${counts.gtKeys} of ${counts.total} (${pctOf(counts.gtKeys, counts.total)}%) Certified or Defined`,
  }
  const causes = raw.causes.map((c) => ({
    step: c.step, cause: c.cause, owner: c.owner,
    n: facts.filter((r) => r.outcome === "wrong" && c.match.test(r.why)).length,
  }))
  const chips = {
    all: facts.length,
    wrong: facts.filter((r) => r.outcome === "wrong").length,
    regressed: facts.filter((r) => r.change === "regressed").length,
    improved: facts.filter((r) => r.change === "improved").length,
    na: facts.filter((r) => r.outcome === "na").length,
    held: facts.filter((r) => r.held_out).length,
  }
  const runsRows = runsRowsOf(raw)
  const trend = runsRows.filter((r) => r.plot && r.pct != null).reverse()
    .map((r) => ({ label: r.when.replace(" ★", ""), value: r.pct!, baseline: raw.runs.find((x) => runIdOf(x.n) === r.run_id)?.baseline === true }))
  const defaults = raw.fixes.map((x) => x.state)
  const fixStates = Object.fromEntries(FIX_STATE_VARIANTS.map((v) => [v, v === "default" ? defaults : [v, ...defaults.slice(1)]])) as Record<FixStateVariant, FixState[]>
  const retestLabels = Object.fromEntries(FIX_STATE_VARIANTS.map((v) => [v, retestAllLabel(fixCounts(fixStates[v]))])) as Record<FixStateVariant, string | null>
  const screens: Record<string, string[]> = {
    "#/home": [raw.setName, `Answer accuracy ${counts.headline}% (${text.headline})`, raw.termUses.owner_role.text],
    "#/new-scope/2": ["Who answers", "The evaluation identity answers every question.", raw.termUses.persona.text],
    "#/scope/benchmark": [raw.termUses.benchmark.text, text.keys, text.gtShare, `${counts.held} of the ${counts.total} are held out to check fixes fairly.`],
    "#/scope/settings": [raw.termUses.fiscal_calendar.text, "Clear history before each run", `Repeats: ${raw.repeats}`],
    "#/run/summary": [
      `Answer accuracy ${counts.headline}% (${text.headline})`,
      `Certified ${text.gov} · Defined ${text.tru}`, `Inferred, shown apart: ${text.cor}`,
      text.wrong, `${text.changedBase}: ${text.changed}`, `Consistent across repeats ${text.repeats}`,
      `${counts.notEval} not evaluable · ${counts.held} held out`,
    ],
  }
  const questions = facts.map((f) => questionOf(raw, f))
  const questionSets: QuestionSetInfo[] = [{
    ref: raw.setRef, name: raw.setName, scope: raw.setName, kind: "target", question_count: counts.total,
    version: hex(3, 64), error: null, source: "dataset",
  }]
  const runOf = (runId: string) => {
    const run = runs.find((r) => r.run_id === runId)
    if (run == null) throw new Error(`no fixture run ${runId}`)
    return run
  }
  const detailOf = (runId: string): RunDetail => {
    const run = runOf(runId)
    const failed = run.status === "failed"
    return {
      run, error: failed ? "prepare: genie_one_history delete_failed" : null, job_run_url: null, asks_failed: 0,
      questions: failed || run.retest_of != null ? [] : questions, deep_links: "live",
    }
  }
  const scorecardOf = (runId: string): Scorecard => {
    const run = runOf(runId)
    const h = run.headline
    const measure = (id: Measure["id"], label: string, status: Measure["status"], passed: number, evaluable: number, failed: string[] = []): Measure => ({
      id, label, unit: id === "fix_confidence" ? "misses" : "questions", status,
      value: status === "computed" && evaluable > 0 ? passed / evaluable : null, evaluable, total: counts.total, failed_question_ids: failed,
    })
    const wrongIds = facts.filter((r) => r.outcome === "wrong").map((r) => r.question_id)
    const likely = new Set(recommendations.filter((r) => r.run_id === runId && r.confidence === "Likely").flatMap((r) => r.expected_effect.question_ids as string[]))
    return {
      run_id: runId, status: run.status, ready: h != null, provisional: true,
      measures: h == null ? [] : [
        measure("answer_accuracy", "Answer accuracy", "computed", h.right ?? 0, h.evaluable, wrongIds),
        measure("source_quality", "Source quality", "computed", counts.onRoute, counts.evaluable),
        measure("consistency", "Consistency", "computed", counts.consistent, counts.evaluable),
        measure("conversation_quality", "Conversation quality", "not_run", 0, 0),
        measure("fix_confidence", "Fix confidence", "computed", wrongIds.filter((id) => likely.has(id)).length, wrongIds.length),
        measure("context_readiness", "Context readiness", "not_run", 0, 0),
      ],
      misses_total: wrongIds.length, misses_by_layer: [], uncalibrated_questions: 0,
      cost: { genie_calls: counts.asks, warehouse_statements: counts.total * 2, grader_calls: {}, actual_status: "pending", actual_reason: null, dbus: null, list_cost_usd: null },
    }
  }
  const recommendationsOfRun = (runId: string): RunRecommendations => {
    const run = runOf(runId)
    const groups: OwnerGroup[] = []
    for (const rec of recommendations.filter((r) => r.run_id === runId)) {
      let owner = groups.find((g) => g.owner_role === rec.owner_role && g.owner_ref === rec.owner_ref)
      if (owner == null) groups.push(owner = { owner_role: rec.owner_role, owner_ref: rec.owner_ref, levers: [] })
      let lever = owner.levers.find((l) => l.lever === rec.lever)
      if (lever == null) owner.levers.push(lever = { lever: rec.lever, recommendations: [] })
      lever.recommendations.push(rec)
    }
    return { run_id: runId, status: run.status, ready: run.headline != null, groups }
  }
  return {
    raw, facts, questions, runs, current, baselineRun, baseline, changes, recommendations, config,
    counts, text, causes, flow: flowOf(facts), chips, runsRows, trend, fixStates, retestLabels, screens,
    questionSets, detailOf, scorecardOf, recommendationsOf: recommendationsOfRun,
  }
}

export const FIXTURE_V2: FixtureV2 = buildFixtureV2()
