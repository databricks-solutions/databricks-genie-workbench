/**
 * Test fixtures: the response examples of api/openapi.yaml v1, copied
 * verbatim, plus builders for the states the examples don't cover.
 */
import { act } from "react"
import type {
  CheckOutcomeValue,
  GenieOneEvalConfig,
  GrantStatus,
  QuestionDetail,
  QuestionResult,
  QuestionSetInfo,
  Recommendation,
  RunDetail,
  RunProgress,
  RunRecommendations,
  RunSummary,
  Scorecard,
} from "@/types"

export const RUN_ID = "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b"

/**
 * A run's tab bodies, and the Genie One Eval page's screens past Home, are React.lazy, so their first render suspends on the
 * chunk. Lets them resolve inside act, so a test sees the body, not the
 * Suspense fallback. Works under fake timers too (no timer involved).
 */
export async function settleLazyTabs() {
  // Settle until the page stops changing (two quiet rounds in a row), not a fixed count: under a full suite's load a
  // lazy tab can take more rounds to render than it does alone (check.sh on 110a4b3a8). Bounded, so a page that keeps
  // changing still returns and its test fails on what it reads.
  let last = "", quiet = 0
  for (let i = 0; i < 30 && quiet < 2; i++) {
    await act(async () => {
      await Promise.all([
        import("./v2/run/RunSummary"), import("./QuestionTable"), import("./RecommendationsTab"), import("./ReportTab"), import("./QuestionDrawer"),
        import("./v2/questions/QuestionsTable"), import("./v2/questions/QuestionPanel"), import("./v2/fixes/FixesForRun"),
        import("./v2/pathmap/PathMapTab"), import("./v2/pathmap/PathMiniMap"),
        // The page's screens past Home are lazy too.
        import("./v2/run/RunScreen"), import("./v2/set/SetPage"), import("./v2/benchmark/BenchmarkScreen"),
        import("./v2/benchmarks/BenchmarksScreen"), import("./v2/scope-page/ScopeResults"), import("./v2/new-scope/NewScopeWizard"),
        import("./v2/new-scope/AccessStep"),
        import("./plan/PlanGrid"), import("./SetupChecklist"), import("./personas/PersonasSection"), import("./owners/OwnersSection"),
        // BH-1 phase 1: a benchmark's page is its one home.
        import("./v2/benchmark-home/BenchmarkPage"),
      ])
    })
    const now = typeof document === "undefined" ? "" : document.body.innerHTML
    quiet = i >= 2 && now === last ? quiet + 1 : 0
    last = now
  }
}

export const CONFIG_EXAMPLE: GenieOneEvalConfig = {
  enabled: true,
  configured: true,
  catalog: "main",
  schema: "genie_one_eval",
  job_id: 123456789,
  can_start: true,
  group_configured: true,
  grants: [
    { id: "app_sp.catalog.use_catalog", identity: "app_sp", object: "main", privilege: "USE CATALOG", status: "ok", required: true, grant_sql: "GRANT USE CATALOG ON CATALOG `main` TO `<app-sp-application-id>`;", needed_for: ["every run"] },
    { id: "app_sp.system_catalog.use_catalog", identity: "app_sp", object: "system", privilege: "USE CATALOG", status: "missing", required: false, grant_sql: "GRANT USE CATALOG ON CATALOG system TO `<app-sp-application-id>`;", needed_for: ["system table joins"] },
    { id: "eval_identity.genie_one_mcp.access", identity: "app_sp", object: "Genie One MCP service", privilege: "workspace access", status: "unknown", required: true, grant_sql: "No grant needed beyond workspace access; the first ask tests it.", needed_for: ["asking Genie One"], source: "run", recorded_run_id: null, recorded_at: null },
  ],
}

export const MISSING_REQUIRED_GRANT: GrantStatus = {
  id: "app_sp.engine_schema.read_write",
  identity: "app_sp",
  object: "main.genie_one_eval",
  privilege: "USE SCHEMA, CREATE TABLE, SELECT, MODIFY",
  status: "missing",
  required: true,
  grant_sql: "GRANT USE SCHEMA, CREATE TABLE, SELECT, MODIFY ON SCHEMA `main`.`genie_one_eval` TO `<app-sp-application-id>`;",
  needed_for: ["every run"],
}

// The ux-spec's missing-grant example: `no_access:app_sp.system_ai_gateway_usage.select`.
export const AI_GATEWAY_GRANT: GrantStatus = {
  id: "app_sp.system_ai_gateway_usage.select",
  identity: "app_sp",
  object: "system.ai_gateway.usage",
  privilege: "SELECT",
  status: "ok",
  required: false,
  grant_sql: "GRANT SELECT ON TABLE system.ai_gateway.usage TO `<app-sp-application-id>`;",
  needed_for: ["AI Gateway cost joins"],
}
export const AI_GATEWAY_REASON = `no_access:${AI_GATEWAY_GRANT.id}`

// getConfig's 1.9 example row for the Genie One API preview, verbatim.
export const GENIE_ONE_API_PREVIEW_ROW: GrantStatus = {
  id: "eval_identity.genie_one_api.preview", identity: "app_sp", object: "Workspace preview Genie One API (Beta)", privilege: "preview on", status: "ok", required: true,
  grant_sql: "No grant: a workspace admin turns on the preview \"Genie One API\" under Previews.", needed_for: ["clearing history before each run"],
  source: "run", recorded_run_id: "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b", recorded_at: "2026-10-29T10:00:00Z",
}

export function config(overrides: Partial<GenieOneEvalConfig> = {}): GenieOneEvalConfig {
  return { ...CONFIG_EXAMPLE, grants: [...CONFIG_EXAMPLE.grants], ...overrides }
}

export const QUESTION_SETS_EXAMPLE: QuestionSetInfo[] = [
  { ref: "/Volumes/main/genie_one_eval/question_sets/finance.yaml", name: "finance", scope: "finance-revenue", kind: "target", question_count: 5, version: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", error: null },
  { ref: "/Volumes/main/genie_one_eval/question_sets/broken.yaml", name: "broken", scope: null, kind: null, question_count: null, version: null, error: "questions[0].id: required" },
]

export const RUN_SUMMARY_EXAMPLE: RunSummary = {
  run_id: RUN_ID,
  status: "succeeded",
  phase: "publish",
  question_set_ref: "/Volumes/main/genie_one_eval/question_sets/finance.yaml",
  question_set_name: "finance",
  question_set_version: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
  triggered_by: "admin@example.com",
  eval_identity: "app",
  repeats: 2,
  started_at: "2026-10-29T10:00:00Z",
  finished_at: "2026-10-29T10:09:30Z",
  questions_total: 5,
  questions_passed: 3,
  questions_evaluable: 4,
  set_kind: "target",
  // Filled from WI-M1-19 (api/openapi.yaml 1.3): the Accuracy figure.
  answer_accuracy: { value: 0.75, evaluable: 4, total: 5 },
}

export function runSummary(overrides: Partial<RunSummary> = {}): RunSummary {
  return { ...RUN_SUMMARY_EXAMPLE, ...overrides }
}

export const RUN_DETAIL_EXAMPLE: RunDetail = {
  run: { ...RUN_SUMMARY_EXAMPLE, status: "partial" },
  error: null,
  job_run_url: "https://workspace.example.com/jobs/123456789/runs/987654321",
  asks_failed: 1,
  questions: [
    {
      question_id: "q13",
      question: "Which route has the highest load factor?",
      kind: "target",
      outcome: "pass",
      inconsistent: false,
      repeats_errored: 0,
      checks: [
        { check_id: "rows_match", outcome: "pass", reason: null },
        { check_id: "citation_match", outcome: "pass", reason: null },
      ],
      answer_outcome: "pass",
      repeats: [
        {
          repeat: 1,
          status: "completed",
          error_code: null,
          deep_link: "https://workspace.example.com/one/chat/threads/00000000000000000000000000000025?o=1234567890123456&utm_source=genie_chat_mcp",
          citations: [
            { kind: "query_result", ref: "918374", label: "Query Result", url: "https://workspace.example.com/one/chat/threads/00000000000000000000000000000025?o=1234567890123456#embed-query_918374" },
          ],
        },
      ],
    },
    {
      question_id: "q05",
      question: "How many departures did SEA have in 2025?",
      kind: "target",
      outcome: "not_evaluable",
      inconsistent: false,
      repeats_errored: 1,
      checks: [
        { check_id: "rows_match", outcome: "not_evaluable", reason: "repeat_error" },
        { check_id: "citation_match", outcome: "not_evaluable", reason: "repeat_error" },
      ],
      answer_outcome: null,
      repeats: [
        { repeat: 1, status: "error", error_code: "timeout", deep_link: null, citations: [] },
      ],
    },
  ],
}

export function runDetail(overrides: Partial<RunDetail> = {}, run: Partial<RunSummary> = {}): RunDetail {
  return { ...RUN_DETAIL_EXAMPLE, ...overrides, run: { ...RUN_DETAIL_EXAMPLE.run, ...run } }
}

export const RUN_PROGRESS_EXAMPLE: RunProgress = {
  status: "running",
  phase: "ask",
  phases: [
    { name: "prepare", status: "succeeded", started_at: "2026-10-29T10:00:05Z", finished_at: "2026-10-29T10:00:40Z" },
    { name: "ask", status: "running", started_at: "2026-10-29T10:00:41Z", finished_at: null },
    { name: "grade", status: "pending", started_at: null, finished_at: null },
    { name: "publish", status: "pending", started_at: null, finished_at: null },
  ],
  questions_total: 5,
  asks_total: 10,
  asks_done: 6,
  asks_failed: 1,
  graded: 0,
  job_run_url: "https://workspace.example.com/jobs/123456789/runs/987654321",
}

export function runProgress(overrides: Partial<RunProgress> = {}): RunProgress {
  return { ...RUN_PROGRESS_EXAMPLE, ...overrides }
}

// GET /runs/{run_id}/scorecard, the api 1.6 example verbatim, plus RunCost's
// required dbus and list_cost_usd, which the example leaves out (null: not joined).
export const SCORECARD_EXAMPLE: Scorecard = {
  run_id: "7c9e6679-7425-40de-944b-e07fc1f90ae7",
  status: "succeeded",
  ready: true,
  provisional: true,
  measures: [
    { id: "answer_accuracy", label: "Answer accuracy", unit: "questions", status: "computed", value: 0.952, evaluable: 42, total: 42, failed_question_ids: ["q-07", "q-19"] },
    { id: "source_quality", label: "Source quality", unit: "questions", status: "computed", value: 0.571, evaluable: 35, total: 42, failed_question_ids: ["q-net-revenue-last-q"] },
    { id: "consistency", label: "Consistency", unit: "questions", status: "computed", value: 0.6, evaluable: 42, total: 42, failed_question_ids: ["q-net-revenue-last-q"] },
    { id: "conversation_quality", label: "Conversation quality", unit: "questions", status: "not_run", value: null, evaluable: 0, total: 42, failed_question_ids: [] },
    { id: "fix_confidence", label: "Fix confidence", unit: "misses", status: "computed", value: 0.667, evaluable: 12, total: 12, failed_question_ids: ["q-churn-last-month"] },
    { id: "context_readiness", label: "Context readiness", unit: "questions", status: "not_run", value: null, evaluable: 0, total: 42, failed_question_ids: [] },
  ],
  misses_total: 12,
  misses_by_layer: [
    { layer: "context", sublayer: "pages", count: 5, question_ids: ["q-net-revenue-last-q"] },
    { layer: "context", sublayer: "comments", count: 2, question_ids: ["q-07"] },
    { layer: "routing", sublayer: null, count: 2, question_ids: ["q-19"] },
    { layer: "agent", sublayer: null, count: 1, question_ids: ["q-23"] },
    { layer: "access", sublayer: null, count: 2, question_ids: ["q-churn-last-month"] },
  ],
  uncalibrated_questions: 0,  // api 1.195 (JUDGE-1): always 0
  cost: {
    genie_calls: 84,
    warehouse_statements: 51,
    grader_calls: { ai: 17 },
    actual_status: "pending",
    actual_reason: "system.billing.usage rows haven't landed yet",
    dbus: null,
    list_cost_usd: null,
  },
}

export function scorecard(overrides: Partial<Scorecard> = {}): Scorecard {
  return { ...SCORECARD_EXAMPLE, ...overrides }
}

/** An question: every check the Questions tab has a column for. */
export function m2Question(
  question_id: string,
  outcome: QuestionResult["outcome"],
  checks: Partial<Record<"rows_match" | "facts_match" | "citation_match" | "consistency", CheckOutcomeValue>> = {},
  question = `Question ${question_id}?`,
): QuestionResult {
  return {
    question_id,
    question,
    kind: "target",
    outcome,
    inconsistent: false,
    repeats_errored: 0,
    checks: Object.entries(checks).map(([check_id, value]) => ({ check_id, outcome: value, reason: null })),
    repeats: [{ repeat: 1, status: "completed", error_code: null, deep_link: null, citations: [] }],
    // api 1.144: the server's one answer verdict; these questions have reference SQL, so rows_match's.
    answer_outcome: answerOutcomeOf(checks.rows_match),
  }
}

/** The server's answer_outcome for a question graded by rows_match: its pass or fail, else none (api 1.144). */
export const answerOutcomeOf = (value: CheckOutcomeValue | undefined): "pass" | "fail" | null =>
  value === "pass" || value === "fail" ? value : null

// The questions behind SCORECARD_EXAMPLE's tiles and layers. The facts check
// never passes and is never uncalibrated (ADR-030 option A): fail or not evaluable.
export const M2_QUESTIONS: QuestionResult[] = [
  m2Question("q-07", "fail", { rows_match: "fail", facts_match: "not_evaluable", citation_match: "pass", consistency: "pass" }, "What was net revenue in Q3?"),
  m2Question("q-19", "fail", { rows_match: "pass", facts_match: "fail", citation_match: "pass", consistency: "pass" }, "Top 5 regions by bookings?"),
  m2Question("q-net-revenue-last-q", "fail", { rows_match: "pass", facts_match: "not_evaluable", citation_match: "fail", consistency: "fail" }, "Net revenue last quarter?"),
  m2Question("q-23", "not_evaluable", { rows_match: "not_evaluable", facts_match: "not_evaluable", citation_match: "pass", consistency: "pass" }, "Churn rate by segment?"),
  m2Question("q-churn-last-month", "pass", { rows_match: "pass", facts_match: "not_evaluable", citation_match: "pass", consistency: "pass" }, "Churn rate last month?"),
]

// getRunQuestion's 200 example (api 1.7), verbatim.
export const QUESTION_DETAIL_EXAMPLE: QuestionDetail = {
  run_id: "7c9e6679-7425-40de-944b-e07fc1f90ae7",
  question_id: "q-net-revenue-last-q",
  question: "What was net revenue last quarter?",
  kind: "target",
  persona: "default",
  outcome: "fail",
  inconsistent: true,
  not_evaluable_reason: null,
  checks: [
    { check_id: "rows_match", outcome: "pass", reason: null },
    { check_id: "citation_match", outcome: "fail", reason: null },
    { check_id: "correctness", outcome: "pass", reason: null },  // api 1.195 (JUDGE-1): the verdict
  ],
  answer_outcome: "pass",  // api 1.144 (lane M24d): rows_match's, the question has reference SQL
  repeats: [
    {
      repeat: 1,
      status: "completed",
      error: null,
      asked_at: "2026-11-05T10:00:00Z",
      latency_ms: 38000,
      final_answer: "Net revenue last quarter was **$3.9M**.",
      deep_link: "https://workspace.example.com/one/chat/threads/00000000000000000000000000000041?o=1234567890123456&utm_source=genie_chat_mcp",
      citations: [
        { kind: "page", ref: "00000000-0000-4000-8000-000000000101", label: "Revenue", url: "https://workspace.example.com/one/discover/pages/00000000-0000-4000-8000-000000000101" },
      ],
      query_items: [
        { item_id: "handoff-1", sql: "SELECT sum(net_amount) FROM main.finance.orders WHERE quarter = '2026-Q3'", source: "handoff" },
      ],
      handoff: { status: "matched", agent_id: "0123456789abcdef0123456789abcdef", question_as_handed_off: "Net revenue for 2026-Q3", sql: "SELECT sum(net_amount) FROM main.finance.orders WHERE quarter = '2026-Q3'", statement_id: "01ef0000-0000-0000-0000-000000000001" },
      observed: true,
      path: [
        { seq: 1, kind: "step", ref: null, label: "Understanding the question", at: "2026-11-05T10:00:06Z" },
        { seq: 2, kind: "handoff", ref: "agent:0123456789abcdef0123456789abcdef", label: "Sales agent", at: "2026-11-05T10:00:20Z" },
        { seq: 3, kind: "sql_table", ref: "table:main.finance.orders", label: "main.finance.orders", at: "2026-11-05T10:00:25Z" },
        { seq: 4, kind: "citation", ref: "page:00000000-0000-4000-8000-000000000101", label: "Revenue", at: "2026-11-05T10:00:38Z" },
        { seq: 5, kind: "answer", ref: null, label: "Net revenue last quarter was $3.9M", at: "2026-11-05T10:00:38Z" },
      ],
      missing: [
        { ref: "metric_view:main.finance.mv_revenue", label: "mv_revenue", reason: "uncited", domain_ref: "domain:Finance" },
      ],
      path_reasons: [],
      trace_id: "tr-0123456789abcdef0123456789abcdef",
      trace_status: "ok",
      scores: [
        { check_id: "rows_match", repeat: 1, outcome: "pass", reason: null, grader_kind: "exact", grader_ref: "exact.rows_match@1", probability: null, evidence: null, trace_id: "tr-0123456789abcdef0123456789abcdef" },
        { check_id: "citation_match", repeat: 1, outcome: "fail", reason: null, grader_kind: "exact", grader_ref: "exact.citation_match@2", probability: null, evidence: { schema_version: 1, cited: ["page:00000000-0000-4000-8000-000000000101"], expected: ["metric_view:main.finance.mv_revenue"] }, trace_id: "tr-0123456789abcdef0123456789abcdef" },
      ],
    },
  ],
  diagnosis: {
    run_id: "7c9e6679-7425-40de-944b-e07fc1f90ae7",
    question_id: "q-net-revenue-last-q",
    step: 2,
    category: "conflicting_definitions",
    category_label: "Conflicting definitions",
    layer: "context",
    sublayer: "pages",
    owner_role: "curator",
    asset_ref: "page:00000000-0000-4000-8000-000000000101",
    reason: "Genie One cited the 2023 Revenue Page, which defines revenue before refunds; the expected definition is net of refunds.",
    confidence: "exact",
    provisional: true,
    inconsistent: true,
    secondary: [{ step: 4, category: "wrong_query_in_agent", check_id: "rows_match", repeat: 2 }],
  },
  recommendation_ids: ["92908a6ba721796fd136b6630da4062ee50493923e27f11f2adc191cbad6a570"],
}

export function questionDetail(overrides: Partial<QuestionDetail> = {}): QuestionDetail {
  return { ...QUESTION_DETAIL_EXAMPLE, ...overrides }
}

// listRunRecommendations' 200 example (api 1.7), verbatim.
export const RECOMMENDATION_EXAMPLE: Recommendation = {
  recommendation_id: "92908a6ba721796fd136b6630da4062ee50493923e27f11f2adc191cbad6a570",
  run_id: "7c9e6679-7425-40de-944b-e07fc1f90ae7",
  theme_id: null,
  category: "conflicting_definitions",
  lever: "page",
  action: "consolidate_pages",
  target_ref: "page:00000000-0000-4000-8000-000000000101",
  owner_role: "curator",
  owner_ref: "finance-curators",
  proposed_content: "# Net revenue\n\n**Definition:** revenue after refunds and discounts.\n",
  evidence: { schema_version: 1, category: "conflicting_definitions", step: 2, question_ids: ["q-net-revenue-last-q"], items: [{ kind: "citation", ref: "page:00000000-0000-4000-8000-000000000101", detail: "Cited on both repeats." }] },
  expected_effect: { schema_version: 1, question_ids: ["q-net-revenue-last-q"] },
  reach: "asset",
  prerequisites: { schema_version: 1, items: [] },
  confidence: "Likely",
  verification_status: "pending",
  rank_score: null,
  artifact: { media_type: "text/markdown", filename: "page-92908a6ba721.md" },
  open_asset_url: "https://workspace.example.com/one/discover/pages/00000000-0000-4000-8000-000000000101",
}

export const RECOMMENDATIONS_EXAMPLE: RunRecommendations = {
  run_id: "7c9e6679-7425-40de-944b-e07fc1f90ae7",
  status: "succeeded",
  ready: true,
  groups: [{ owner_role: "curator", owner_ref: "finance-curators", levers: [{ lever: "page", recommendations: [RECOMMENDATION_EXAMPLE] }] }],
}

// package/recommendation.yaml's second example: Hidden from this identity, on the access lever.
export const HIDDEN_RECOMMENDATION: Recommendation = {
  recommendation_id: "a72580aa4b5e2b5dd1907a1159da5e5f095d9045578d127e21e61518c33e78e5",
  run_id: "7c9e6679-7425-40de-944b-e07fc1f90ae7",
  theme_id: null,
  category: "hidden_from_identity",
  lever: "access",
  action: "grant_access",
  target_ref: "metric_view:main.finance.mv_churn",
  owner_role: "platform_admin",
  owner_ref: "platform_admin:no_owner_visible",
  proposed_content: "-- Grant access, or confirm it's intentional.\nGRANT SELECT ON TABLE main.finance.mv_churn TO `<eval-sp-application-id>`;\n",
  evidence: { schema_version: 1, category: "hidden_from_identity", step: 2, question_ids: ["q-churn-last-month"], items: [{ kind: "missing_privilege", ref: "metric_view:main.finance.mv_churn", detail: "SELECT" }] },
  expected_effect: { schema_version: 1, question_ids: ["q-churn-last-month"] },
  reach: "asset",
  prerequisites: { schema_version: 1, items: [{ kind: "access", text: "Confirm the evaluation identity should see this metric view." }] },
  confidence: "Likely",
  verification_status: "pending",
  rank_score: null,
  artifact: { media_type: "application/sql", filename: "access-a72580aa4b5e.sql" },
  open_asset_url: null,
}

export function recommendation(overrides: Partial<Recommendation> = {}): Recommendation {
  return { ...RECOMMENDATION_EXAMPLE, ...overrides }
}
