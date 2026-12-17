/**
 * The scope path's render harness (see vitest.config.ts beside it). Each case renders one step, or one of its
 * loading, empty and error states, with synthetic data, and writes its markup in the light theme to
 * Out/<nn>-<case>.html for screenshots. Not a behaviour test: each screen's own tests hold those.
 */
import { mkdirSync, writeFileSync } from "node:fs"
import path from "node:path"
import { act, type ReactElement } from "react"
import { createRoot } from "react-dom/client"
import { it, vi } from "vitest"
import type { GenieOneEvalAccess } from "@/hooks/useGenieOneEvalAccess"
import { ApiError } from "@/lib/api"
import type { BenchmarkItem, BenchmarkVersionInfo, Draft, GenerateRun, GenerateSummary, KeyStrength, ScopeAccess } from "@/types"
import { QUESTION_DETAIL_EXAMPLE, runProgress, settleLazyTabs } from "@/components/genie-one-eval/fixtures"
import {
  COST_ESTIMATE_EXAMPLE, CORROBORATED_CARD, PATTERN_CARD_EXAMPLE, PLAN_EXAMPLE, READINESS_EXAMPLE, RESOLUTION_EXAMPLE, SCOPE_ASSET_OPTIONS,
  SCOPE_EXAMPLE, SCOPE_ID, SCOPE_SUMMARY_EXAMPLE, patternList,
} from "@/components/genie-one-eval/fixtures-m3"
import { FIXTURE_V2 as F } from "@/components/genie-one-eval/v2/fixtures-v2"
import { ReadinessSummary } from "@/components/genie-one-eval/scope/ReadinessSummary"
import { Shell } from "@/components/genie-one-eval/v2/shell/Shell"

const api = vi.hoisted(() => ({
  listGenieOneEvalQuestionSets: vi.fn(), listGenieOneEvalRuns: vi.fn(), getGenieOneEvalRun: vi.fn(), getGenieOneEvalRunProgress: vi.fn(),
  getGenieOneEvalRunScorecard: vi.fn(), getGenieOneEvalRunQuestion: vi.fn(), getGenieOneEvalRunReport: vi.fn(),
  listGenieOneEvalRunRecommendations: vi.fn(), getGenieOneEvalRunChanges: vi.fn(), getCurrentUser: vi.fn(),
  listGenieOneEvalScopeAssets: vi.fn(), listGenieOneEvalScopes: vi.fn(), getGenieOneEvalScope: vi.fn(), getGenieOneEvalScopeAccess: vi.fn(),
  listGenieOneEvalScopeBenchmarks: vi.fn(), listGenieOneEvalBenchmarkItems: vi.fn(), listGenieOneEvalScopePatterns: vi.fn(),
  getGenieOneEvalScopeEstimate: vi.fn(), getGenieOneEvalRunScorecardByLevel: vi.fn(), getGenieOneEvalScopePlan: vi.fn(),
  getGenieOneEvalLatestGenerateRun: vi.fn(), listGenieOneEvalImportedQuestions: vi.fn(), listGenieOneEvalRunVerdicts: vi.fn(),
  getGenieOneEvalVerdict: vi.fn(), recordGenieOneEvalVerdict: vi.fn(), getGenieOneEvalRunMap: vi.fn(),
  // The review, the Benchmarks screen and its CSV upload.
  decideGenieOneEvalPattern: vi.fn(), listBenchmarks: vi.fn(), createQuestionSetDraft: vi.fn(), importQuestionSetDraftCsv: vi.fn(),
  saveQuestionSetDraft: vi.fn(),
  // An authored benchmark's view, with a conversation.
  listBenchmarkVersions: vi.fn(), listBenchmarkVersionItems: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { Home } from "@/components/genie-one-eval/v2/home/Home"
import { NewScopeWizard } from "@/components/genie-one-eval/v2/new-scope/NewScopeWizard"
import type { WizardStep } from "@/components/genie-one-eval/v2/new-scope/wizard-steps"
import { PlanGrid } from "@/components/genie-one-eval/plan/PlanGrid"
import { GenerateStep } from "@/components/genie-one-eval/v2/new-scope/GenerateStep"
import { BenchmarkScreen } from "@/components/genie-one-eval/v2/benchmark/BenchmarkScreen"
import { RunScreen } from "@/components/genie-one-eval/v2/run/RunScreen"
import { RunQuestionWorkspace } from "@/components/genie-one-eval/v2/questions/RunQuestionWorkspace"
import type { GroundTruthClient } from "@/components/genie-one-eval/v2/questions/ground-truth"
import { ReviewByPattern } from "@/components/genie-one-eval/review/ReviewByPattern"
import { BenchmarksScreen } from "@/components/genie-one-eval/v2/benchmarks/BenchmarksScreen"
import { BenchmarkView } from "@/components/genie-one-eval/v2/benchmarks/BenchmarkView"
import type { ConversationTurn, QuestionResult } from "@/types"

const OUT = path.resolve(__dirname, ".out")
const CSS = path.relative(OUT, path.resolve(__dirname, "../mockups/.dist-css/mockups.css"))
const ACCESS: GenieOneEvalAccess = { state: "ready", config: F.config, error: null, checking: false, recheck: async () => {} }
const noop = () => {}
const never = () => new Promise<never>(() => {})

const SCOPE_ACCESS: ScopeAccess = {
  scope_id: SCOPE_ID, scope_version: 2, identity: "observed", checked_at: "2026-11-14T09:00:00Z", assets: [
    { kind: "metric_view", ref: "main.demo.mv_revenue", owner: "dana.okafor@corp.example", owner_kind: "user", status: "readable", missing: [], grant_sql: [], app_read: null },
    { kind: "table", ref: "main.demo.orders", owner: "dana.okafor@corp.example", owner_kind: "user", status: "missing", missing: ["SELECT"],
      grant_sql: ["GRANT SELECT ON TABLE `main`.`demo`.`orders` TO `eval-identity`;"], app_read: null },
  ],
}
const benchmark = (n: number): BenchmarkVersionInfo => ({ scope_id: SCOPE_ID, benchmark_version: n, scope_version: n + 1, plan_version: n,
  generate_run_id: null, dataset_ref: `main.demo.benchmark_finance_revenue__b${n}`, item_count: 4, created_at: `2026-11-0${n}T10:00:00Z`, summary: null })
const ITEMS: BenchmarkItem[] = (["governed", "corroborated", "routing", "draft"] as KeyStrength[]).map((strength, i) => ({
  item_id: `item${i + 1}`, scope_id: SCOPE_ID, scope_version: 3, benchmark_version: 2,
  question: ["What was net revenue last quarter?", "Which region grew fastest this year?", "Ask the sales agent for open pipeline",
    "What will revenue be next year?"][i], restatement: `Revenue, quarter ${i + 1}`,
  item_kind: strength === "draft" ? "out_of_scope" : "keyed", expect: "answer", turns: [], personas: {},
  golden_route: strength === "routing" || strength === "draft" ? null : ({ asset_refs: [{ kind: "metric_view", ref: "main.finance.mv_revenue" }] } as BenchmarkItem["golden_route"]),
  key_strength: strength, provenance: { schema_version: 1, origin: "generated", source: null }, pattern_id: `revenue.net:aggregation${i}`,
  qualification: {} as BenchmarkItem["qualification"], holdout: false, review: "auto_qualified", retired_reason: null,
}))
const SUMMARY = { schema_version: 1, status: "succeeded", qualified: 12, holdout_count: 2, carried: null,
  strength_split: { governed: 7, corroborated: 5 }, excluded_by_reason: { "duplicate:duplicate_of": 2,
    "route_error:PhraseError:completer_error:Exhausted:NoText": 3, "round_trip:key_not_reproduced": 1 } } as unknown as GenerateSummary
function generateRun(status: GenerateRun["status"], over: Partial<GenerateRun> = {}): GenerateRun {
  return { generate_run_id: "gr", scope_id: SCOPE_ID, scope_version: 2, plan_version: 1, benchmark_version: 2, status, phase: "qualify",
    triggered_by: "dana.okafor@corp.example", job_run_id: null, started_at: "2026-11-15T10:00:00Z", finished_at: null, error: null, summary: null,
    progress: { schema_version: 1, planned: 18, generated: 9, ready: 6, set_aside: 3, seconds_left: 130, stop_reason: null, updated_at: "2026-11-15T10:01:00Z" },
    job_run_url: "https://workspace.example.com/jobs/run-page", ...over } as GenerateRun
}

const RUN_ID = F.current.run_id
const Q = QUESTION_DETAIL_EXAMPLE.question_id
const DRAFT: Draft = { draft_id: "d1", name: "Finance revenue", owner: "me", revision: 3, created_at: "2026-11-15T10:00:00Z",
  updated_at: "2026-11-15T10:00:00Z", benchmark_id: "finance_checks", base_version: 2, questions: [{ id: Q, question: QUESTION_DETAIL_EXAMPLE.question,
    expected_answer: "Net revenue last quarter was $3.9M.", expected_facts: ["Net revenue is 3.9 million"],
    expected_sources: [{ kind: "table_or_metric_view", ref: "main.finance.mv_revenue" }] }] }
const GT_CLIENT: GroundTruthClient = {
  benchmarks: async () => [{ benchmark_id: "finance_checks", name: "Finance checks", owner: "me", source: "authored", scope_id: null, latest_version: 2,
    created_at: "2026-11-01T10:00:00Z" } as never],
  versions: async () => [{ benchmark_id: "finance_checks", version: 2, dataset_ref: "main.demo.benchmark_finance_checks__b2", item_count: null, created_at: null }],
  drafts: async () => [{ draft_id: "d1", name: "Finance revenue", revision: 3, question_count: 1, updated_at: "2026-11-15T10:00:00Z", benchmark_id: "finance_checks", base_version: 2 }],
  read: async () => DRAFT, create: async () => DRAFT, edit: async () => DRAFT,
  save: async () => ({ benchmark_id: "finance_checks", version: 3, question_set_ref: "main.demo.benchmark_finance_checks__b3", skipped: 0 }),
  startRun: async () => ({ run_id: RUN_ID }) as never,
}
const VERDICTS = { verdict: async (ref: string, b: { verdict: "right" | "wrong" }) => ({ ref, verdict: b.verdict, recorded: true, trace_id: "t", assessment_id: "a" }),
  current: async (ref: string) => ({ ref, verdict: null, assessment_id: null, trace_id: "t" }) }

function arrange() {
  vi.stubGlobal("localStorage", { getItem: () => null, setItem: () => {}, removeItem: () => {} })
  vi.stubGlobal("matchMedia", () => ({ matches: false, addEventListener: () => {}, removeEventListener: () => {} }))
  api.listGenieOneEvalQuestionSets.mockResolvedValue(F.questionSets)
  api.listGenieOneEvalRuns.mockResolvedValue(F.runs)
  api.getGenieOneEvalRun.mockImplementation(async (id: string) => F.detailOf(id))
  api.getGenieOneEvalRunProgress.mockReturnValue(never())
  api.getGenieOneEvalRunScorecard.mockImplementation(async (id: string) => ({ built: true, data: F.scorecardOf(id) }))
  api.getGenieOneEvalRunQuestion.mockImplementation(async (_r: string, qid: string) => ({ built: true, data: { ...QUESTION_DETAIL_EXAMPLE, question_id: qid,
    ground_truth: { expected_answer: "Net revenue last quarter was $3.9M.", expected_facts: ["Net revenue is 3.9 million"] } } }))
  api.getGenieOneEvalRunReport.mockImplementation(async (id: string) => ({ built: true, data: { run_id: id, status: "succeeded", report: "# Finance\n\nAnswer accuracy **70%**.", report_ref: null } }))
  api.listGenieOneEvalRunRecommendations.mockImplementation(async (id: string) => ({ built: true, data: F.recommendationsOf(id) }))
  api.getGenieOneEvalRunChanges.mockResolvedValue(F.changes)
  api.getCurrentUser.mockResolvedValue({ email: "me@example.com" })
  api.listGenieOneEvalScopeAssets.mockResolvedValue({ built: true, data: SCOPE_ASSET_OPTIONS })
  api.listGenieOneEvalScopes.mockResolvedValue({ built: true, data: [SCOPE_SUMMARY_EXAMPLE] })
  api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: SCOPE_EXAMPLE })
  api.getGenieOneEvalScopeAccess.mockResolvedValue({ built: true, data: SCOPE_ACCESS })
  api.listGenieOneEvalScopeBenchmarks.mockResolvedValue({ built: true, data: [benchmark(1), benchmark(2)] })
  api.listGenieOneEvalBenchmarkItems.mockResolvedValue({ built: true, data: ITEMS })
  api.listGenieOneEvalImportedQuestions.mockResolvedValue({ built: true, data: [] })
  api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: patternList([PATTERN_CARD_EXAMPLE, CORROBORATED_CARD]) })
  api.getGenieOneEvalScopeEstimate.mockResolvedValue({ built: true, data: COST_ESTIMATE_EXAMPLE })
  api.getGenieOneEvalScopePlan.mockResolvedValue({ built: true, data: PLAN_EXAMPLE })
  api.getGenieOneEvalRunScorecardByLevel.mockResolvedValue({ built: false })
  api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: generateRun("succeeded", { summary: SUMMARY, finished_at: "2026-11-15T10:20:00Z" }) })
  api.listGenieOneEvalRunVerdicts.mockResolvedValue({ run_id: RUN_ID, verdicts: [] })
  api.getGenieOneEvalVerdict.mockImplementation(async (ref: string) => ({ ref, verdict: null, assessment_id: null, trace_id: "t" }))
}

function page(title: string, markup: string): string {
  return `<!doctype html><html lang="en"><head><meta charset="utf-8" /><title>${title}</title><link rel="stylesheet" href="${CSS}" /></head>
<body class="bg-pattern"><div style="max-width: 76rem; margin: 0 auto; padding: 1.5rem;">${markup}</div></body></html>`
}

let n = 0
async function shoot(name: string, element: ReactElement, then?: (host: HTMLElement) => Promise<void> | void) {
  const host = document.createElement("div")
  document.body.appendChild(host)
  const root = createRoot(host)
  const settle = async () => {
    for (let round = 0; round < 3; round++) {
      await settleLazyTabs()  // the run's lazy tabs and the workspace's chunk, as the quality gate waits for them
      await act(async () => { await import("@/components/genie-one-eval/v2/questions/RunQuestionWorkspace") })
      for (let i = 0; i < 6; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
    }
  }
  await act(async () => root.render(<Shell crumbs={[{ label: "Genie One Eval" }, { label: name }]} routeKey={name}>{element}</Shell>))
  await settle()
  if (then) { await act(async () => { await then(host) }); await settle() }
  mkdirSync(OUT, { recursive: true })
  n += 1
  writeFileSync(path.join(OUT, `${String(n).padStart(2, "0")}-${name}.html`), page(name, host.innerHTML))
  await act(async () => root.unmount())
  host.remove()
}
const click = (sel: string) => (host: HTMLElement) => { host.querySelector<HTMLElement>(sel)?.click() }

/** Home with its Benchmarks link (UI-2 removed the scopes list it once held). */
const home = () => (
  <Home access={ACCESS} onOpenSet={noop} onRunSet={noop} onOpenRun={noop} onOpenSetup={noop} onForbidden={noop} />
)
const wizard = (step: WizardStep) => (
  <NewScopeWizard access={ACCESS} step={step} scopeId={SCOPE_ID} onForbidden={noop} onOpenStep={noop} onOpenScope={noop} onCreated={noop}
    onCancel={noop} onOpenSetup={noop} onOpenRun={noop} renderPlan={() => planGrid()} />
)
const planGrid = () => (
  <PlanGrid scopeId={SCOPE_ID} scopeVersion={2} savedPlanVersion={1} lastPlanVersion={1} readiness={READINESS_EXAMPLE} resolution={RESOLUTION_EXAMPLE}
    costCap={SCOPE_EXAMPLE.definition.cost_cap} onForbidden={noop} onBackToScope={noop} onLoadLatest={noop} onGenerateStarted={noop} onOpenGenerate={noop} />
)
const generate = () => <GenerateStep scopeId={SCOPE_ID} onForbidden={noop} onBack={noop} onContinue={noop} onOpenBenchmark={noop} />
const benchmarkScreen = () => (
  <BenchmarkScreen access={ACCESS} scopeId={SCOPE_ID} onForbidden={noop} onOpenRun={noop} onOpenSetup={noop} onOpenPlan={noop} onStartReview={noop}
    onBackToBenchmarks={noop} onOpenFix={noop} />
)
const runScreen = (tab: "overview" | "questions") => <RunScreen runId={RUN_ID} tab={tab} onBack={noop} onForbidden={noop} onRunAgain={noop} />
const workspace = () => (
  <RunQuestionWorkspace run={{ question_set_ref: "main.demo.benchmark_finance_checks__b2", scope_id: null, benchmark_version: null,
    benchmark_id: "finance_checks", dataset_ref: "main.demo.benchmark_finance_checks__b2" }} groundTruthClient={GT_CLIENT} client={VERDICTS}
    runId={RUN_ID} questionId={Q} questions={F.detailOf(RUN_ID).questions} stopped={false} evalIdentity={F.config.eval_identity ?? null}
    onOpenQuestion={noop} onBack={noop} onOpenFix={noop} onForbidden={noop} />
)

// A generated benchmark's ground truth, edited into its curated version (the demo walk's B8).
const CURATED_CLIENT: GroundTruthClient = {
  ...GT_CLIENT,
  benchmarks: async () => [{ benchmark_id: "finance_revenue", name: "finance-revenue", owner: "me", source: "generated", scope_id: SCOPE_ID,
    latest_version: 2, created_at: "2026-11-01T10:00:00Z" } as never],
  versions: async () => [1, 2].map((v) => ({ benchmark_id: "finance_revenue", version: v, dataset_ref: `main.demo.benchmark_finance_revenue__b${v}`,
    item_count: 4, created_at: null })),
  drafts: async () => [],
  create: async () => ({ ...DRAFT, draft_id: "d-gen", benchmark_id: "finance_revenue", base_version: 2,
    questions: ITEMS.map((i) => ({ id: i.item_id, question: i.question, expected_answer: null, expected_facts: [], expected_sources: [], origin: "generated" as const })) }),
  read: async () => ({ ...DRAFT, draft_id: "d-gen", benchmark_id: "finance_revenue", base_version: 2,
    questions: ITEMS.map((i) => ({ id: i.item_id, question: i.question, expected_answer: null, expected_facts: [], expected_sources: [], origin: "generated" as const })) }),
  save: async () => ({ benchmark_id: "finance_revenue", version: 3, question_set_ref: "main.demo.benchmark_finance_revenue__b3", skipped: 0 }),
}
const curatedBenchmark = () => (
  <BenchmarkScreen access={ACCESS} scopeId={SCOPE_ID} onForbidden={noop} onOpenRun={noop} onOpenSetup={noop} onOpenPlan={noop} onStartReview={noop}
    onBackToBenchmarks={noop} onOpenFix={noop} groundTruthClient={CURATED_CLIENT} />
)
const BENCHMARK_LIST = [
  { benchmark_id: "finance_checks", name: "Finance checks", owner: "maria.lopez@example.com", source: "authored", scope_id: null, latest_version: 3,
    created_at: "2026-11-01T10:00:00Z", saved_at: "2026-12-04T10:00:00Z", origin_counts: { chat: 9, csv: 14, generated: 0 } },
  { benchmark_id: "finance_revenue", name: "finance-revenue", owner: "dana.okafor@corp.example", source: "generated", scope_id: SCOPE_ID,
    latest_version: 2, created_at: "2026-11-02T10:00:00Z", saved_at: "2026-11-15T10:20:00Z", origin_counts: { chat: 0, csv: 0, generated: 12 } },
]
const benchmarksScreen = () => <BenchmarksScreen onForbidden={noop} onOpenBenchmark={noop} onOpenChat={noop} onNewScope={noop} />

it("writes the scope path's steps and states", async () => {
  arrange()
  await shoot("home", home())
  api.listGenieOneEvalQuestionSets.mockRejectedValueOnce(new ApiError("The warehouse didn't answer.", 500))
  await shoot("home-error", home())

  await shoot("new-scope-choose", wizard("scope"))
  await shoot("new-scope-access", wizard("access"))
  api.getGenieOneEvalScopeAccess.mockRejectedValueOnce(new ApiError("Checking access failed: RuntimeError", 502))
  await shoot("new-scope-access-error", wizard("access"))

  // 27 dashboards the app can't read, named where a read has them,
  // grouped with one grant action; the Access step's card and its footer guidance; the step pills.
  const DASHES = Array.from({ length: 27 }, (_, i) => `01f0d4e2b7c9a1f3d5e6b8a0c2d4${(0x3a1f + i * 2671).toString(16).padStart(4, "0")}`)
  const unreadable = { ...RESOLUTION_EXAMPLE, excluded: DASHES.map((ref) => ({ kind: "dashboard" as const, ref, reason: "no_metadata_access" as const })) }
  const named = [{ kind: "dashboard" as const, ref: DASHES[0], name: "Revenue overview" }, { kind: "dashboard" as const, ref: DASHES[1], name: "Pipeline by region" }]
  api.listGenieOneEvalScopeAssets.mockImplementation(async (q?: { kind?: string }) => ({ built: true, data: q?.kind === "dashboard" ? named : SCOPE_ASSET_OPTIONS }))
  const check = { ...READINESS_EXAMPLE.scope_check!, verdict: "thin" as const, reasons: [{ code: "assets_unread", number: 27,
    actions: DASHES.map((ref) => ({ action: "request_access", owner_role: "source_owner", asset_ref: ref, grant: null, questions: null, raises_to: null })) }] }
  await shoot("scope-check-27-dashboards", <ReadinessSummary resolution={unreadable} readiness={{ ...READINESS_EXAMPLE, scope_check: check }} />,
    async (host) => { host.querySelectorAll("details").forEach((d) => { d.open = true }) })
  api.getGenieOneEvalScope.mockResolvedValueOnce({ built: true, data: { ...SCOPE_EXAMPLE, resolution: unreadable } })
  await shoot("new-scope-access-27-dashboards", wizard("access"), async (host) => { host.querySelectorAll("details").forEach((d) => { d.open = true }) })
  api.listGenieOneEvalScopeAssets.mockResolvedValue({ built: true, data: SCOPE_ASSET_OPTIONS })

  await shoot("plan", wizard("plan"))
  api.getGenieOneEvalScopePlan.mockReturnValueOnce(never())
  await shoot("plan-loading", wizard("plan"))

  api.getGenieOneEvalLatestGenerateRun.mockResolvedValueOnce({ built: true, data: generateRun("running") })
  await shoot("generate-running", generate())
  api.getGenieOneEvalLatestGenerateRun.mockResolvedValueOnce({ built: true, data: generateRun("failed", {
    error: "phrase: phase_error PhraseError:completer_error:Exhausted:NoText", finished_at: "2026-11-15T10:05:00Z" }) })
  await shoot("generate-failed-model", generate())
  api.getGenieOneEvalLatestGenerateRun.mockResolvedValueOnce({ built: true, data: generateRun("failed", {
    error: "store: phase_error StoreError listed_twice", finished_at: "2026-11-15T10:05:00Z" }) })
  await shoot("generate-failed-store", generate())
  await shoot("generate-done-review", generate(), click("[data-testid='g1e-generate-band-why-toggle']"))

  await shoot("benchmark", benchmarkScreen())
  api.listGenieOneEvalScopeBenchmarks.mockResolvedValueOnce({ built: true, data: [] })
  await shoot("benchmark-empty", benchmarkScreen())
  api.listGenieOneEvalScopeBenchmarks.mockRejectedValueOnce(new ApiError("Listing the versions failed: RuntimeError", 502))
  await shoot("benchmark-error", benchmarkScreen())

  await shoot("run-step", wizard("run"))
  const d = F.detailOf(RUN_ID)
  api.getGenieOneEvalRun.mockResolvedValueOnce({ ...d, run: { ...d.run, status: "running", phase: "ask", finished_at: null, headline: null } })
  api.getGenieOneEvalRunProgress.mockResolvedValueOnce(runProgress({ status: "running", phase: "ask" }))
  await shoot("run-in-progress", runScreen("overview"))
  await shoot("run-results", runScreen("overview"))
  await shoot("run-questions", runScreen("questions"))

  // The review step, a Benchmark question open, its curated save, and the Benchmarks screen's CSV upload.
  await shoot("review", <ReviewByPattern scopeId={SCOPE_ID} benchmarkVersion={1} onSkip={noop} onContinue={noop} onBack={noop} onForbidden={noop} />)
  await shoot("benchmark-question-open", benchmarkScreen(), click("[data-testid='g1e-bench-question-open']"))
  await shoot("benchmark-curated-edit", curatedBenchmark(), async (host) => {
    host.querySelector<HTMLElement>("[data-testid='g1e-bench-question-open']")?.click()
    for (let i = 0; i < 8; i++) await new Promise((r) => setTimeout(r, 0))
    host.querySelector<HTMLElement>("[data-testid='g1e-bench-edit']")?.click()
  })
  await shoot("benchmark-curated-saved", curatedBenchmark(), async (host) => {
    const wait = async () => { for (let i = 0; i < 8; i++) await new Promise((r) => setTimeout(r, 0)) }
    host.querySelector<HTMLElement>("[data-testid='g1e-bench-question-open']")?.click()
    await wait()
    host.querySelector<HTMLElement>("[data-testid='g1e-bench-edit']")?.click()
    await wait()
    host.querySelector<HTMLElement>("[data-testid='g1e-ws-gt-save']")?.click()
  })
  api.listBenchmarks.mockResolvedValue(BENCHMARK_LIST)
  await shoot("benchmarks", benchmarksScreen())
  await shoot("benchmarks-csv-open", benchmarksScreen(), click("[data-testid='g1e-benchmarks-upload-csv']"))
  api.createQuestionSetDraft.mockResolvedValue({ ...DRAFT, draft_id: "d-csv", revision: 1 })
  api.importQuestionSetDraftCsv.mockResolvedValue({ ...DRAFT, draft_id: "d-csv", revision: 2, rows: [
    { row: 1, status: "added", question_id: "csv-1", reason: null }, { row: 2, status: "added", question_id: "csv-2", reason: null },
    { row: 3, status: "refused", question_id: null, reason: "question: the same question is already in the draft or earlier in the file" }] })
  await shoot("benchmarks-csv-added", benchmarksScreen(), async (host) => {
    host.querySelector<HTMLElement>("[data-testid='g1e-benchmarks-upload-csv']")?.click()
    for (let i = 0; i < 4; i++) await new Promise((r) => setTimeout(r, 0))
    const input = host.querySelector<HTMLInputElement>("[data-testid='g1e-benchmarks-csv-input']")!
    const file = new File(["question\nWhat was revenue?\n"], "finance-questions.csv", { type: "text/csv" })
    Object.defineProperty(input, "files", { value: [file], configurable: true })
    input.dispatchEvent(new Event("change", { bubbles: true }))
  })

  await shoot("workspace", workspace())
  await shoot("workspace-verdict", workspace(), click("[data-testid='g1e-ws-repeat'] [data-testid='g1e-live-wrong']"))
  await shoot("workspace-ground-truth-edit", workspace(), click("[data-testid='g1e-ws-edit-ground-truth']"))
  const answering = api.getGenieOneEvalRunQuestion.getMockImplementation()
  api.getGenieOneEvalRunQuestion.mockImplementation(async () => { throw new ApiError("Reading the question failed: RuntimeError", 502) })
  await shoot("workspace-error", workspace())
  api.getGenieOneEvalRunQuestion.mockImplementation(answering!)

  // A run's conversation in the Questions table and the workspace, and an authored
  // benchmark's conversation with its numbered turns.
  const convo: QuestionResult = { ...d.questions[0], question_id: "conv-1", question: "Which route carried the most passengers last month?",
    checks: [{ check_id: "conversation", outcome: "fail", reason: "wrong_turn" }], outcome: "fail", repeats: [],
    conversation: { turns: 3, outcome: "fail", reason: "wrong_turn", wrong_turns: [2] } }
  api.getGenieOneEvalRun.mockResolvedValueOnce({ ...d, questions: [convo, ...d.questions] })
  await shoot("run-questions-conversation", runScreen("questions"))
  const cite = { kind: "table_or_metric_view" as const, ref: "main.air.routes", label: "routes", url: "https://workspace.example.com/explore/data/main/air/routes" }
  const TURNS: ConversationTurn[] = [
    { turn: 1, question: convo.question, outcome: "pass", checks: [{ check_id: "rows_match", outcome: "pass", reason: null }],
      repeats: [{ repeat: 1, status: "completed", final_answer: "JFK to LAX carried the most passengers: 412,300.", citations: [cite] }],
      ground_truth: { expected_answer: "JFK to LAX, 412,300 passengers.", expected_facts: [] }, expected_sources: [{ kind: "table_or_metric_view", ref: "main.air.routes" }],
      saved_grade: null },
    { turn: 2, question: "And what was its load factor?", outcome: "fail", checks: [{ check_id: "facts_match", outcome: "fail", reason: null }],
      repeats: [{ repeat: 1, status: "completed", final_answer: "About 88% for the month.", citations: [cite] }],
      ground_truth: { expected_answer: null, expected_facts: ["\"91.4%\""] }, expected_sources: [], saved_grade: null },
    { turn: 3, question: "How does that compare with the year before?", outcome: "pass", checks: [{ check_id: "rows_match", outcome: "pass", reason: null }],
      repeats: [{ repeat: 1, status: "completed", final_answer: "Up 2.1 points on last year.", citations: [] }],
      ground_truth: { expected_answer: "Up 2.1 points.", expected_facts: [] }, expected_sources: [], saved_grade: null },
  ]
  api.getGenieOneEvalRunQuestion.mockResolvedValueOnce({ built: true, data: { ...QUESTION_DETAIL_EXAMPLE, question_id: "conv-1", question: convo.question,
    outcome: "fail", checks: convo.checks, repeats: [], conversation: convo.conversation, turns: TURNS } })
  await shoot("workspace-conversation", workspace())
  api.listBenchmarkVersions.mockResolvedValue([{ benchmark_id: "finance_checks", version: 3, dataset_ref: "main.demo.benchmark_finance_checks__b3",
    item_count: 2, created_at: "2026-12-05T10:00:00Z" }])
  api.listGenieOneEvalRuns.mockResolvedValue([])
  api.listBenchmarkVersionItems.mockResolvedValue([
    { question_id: "conv-1", question: convo.question, expected_answer: null, expected_facts: [], expected_sources: [], origin: "chat",
      graded_by: "42", verdict_trace_id: null, verdict_assessment_id: null, graded_by_you: true, saved_grade: { verdict: "right", graded_by_you: true },
      goal: "Find the busiest route's load factor and its change on last year",
      turns: TURNS.map((t) => ({ turn: t.turn, question: t.question, expected_answer: t.ground_truth?.expected_answer ?? null,
        expected_facts: t.ground_truth?.expected_facts ?? [], expected_sources: t.expected_sources })) },
    { question_id: "q-1", question: "What was net revenue last quarter?", expected_answer: "Net revenue last quarter was $3.9M.", expected_facts: [],
      expected_sources: [], origin: "csv", graded_by: null, verdict_trace_id: null, verdict_assessment_id: null },
  ])
  await shoot("benchmark-view-conversation", <BenchmarkView access={ACCESS} benchmarkId="finance_checks" onForbidden={noop} onOpenRun={noop} onOpenSetup={noop} />)
})
