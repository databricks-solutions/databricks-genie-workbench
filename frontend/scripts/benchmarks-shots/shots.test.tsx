/**
 * The Benchmarks screen's render harness (see vitest.config.ts beside it). Each case renders one state of the
 * screen with synthetic data and writes its markup, in both themes, to .out/<case>-<theme>.html for screenshots. Not a
 * behaviour test: BenchmarksScreen.test.tsx holds those.
 */
import { mkdirSync, writeFileSync } from "node:fs"
import path from "node:path"
import { act, type ReactElement } from "react"
import { createRoot } from "react-dom/client"
import { it, vi } from "vitest"
import type { GenieOneEvalAccess } from "@/hooks/useGenieOneEvalAccess"
import { ApiError } from "@/lib/api"
import type { Benchmark, BenchmarkItem, BenchmarkRecordItem, BenchmarkVersionEntry, BenchmarkVersionInfo } from "@/types"
import { CONFIG_EXAMPLE, runProgress, runSummary } from "@/components/genie-one-eval/fixtures"
import { Shell } from "@/components/genie-one-eval/v2/shell/Shell"

const api = vi.hoisted(() => ({
  listBenchmarks: vi.fn(),
  listBenchmarkVersions: vi.fn(),
  listBenchmarkVersionItems: vi.fn(),
  listGenieOneEvalRuns: vi.fn(),
  startGenieOneEvalRun: vi.fn(),
  getGenieOneEvalRunProgress: vi.fn(),
  getGenieOneEvalRunScorecardByLevel: vi.fn(),
  // A generated benchmark's view is the scope page's Benchmark view, over the scope's routes.
  getGenieOneEvalScope: vi.fn(),
  listGenieOneEvalScopeBenchmarks: vi.fn(),
  listGenieOneEvalBenchmarkItems: vi.fn(),
  listGenieOneEvalScopePatterns: vi.fn(),
  listGenieOneEvalImportedQuestions: vi.fn(),
  getGenieOneEvalLatestGenerateRun: vi.fn(),
  getGenieOneEvalScopeAccess: vi.fn(),
  getGenieOneEvalScopeEstimate: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { BenchmarksScreen } from "@/components/genie-one-eval/v2/benchmarks/BenchmarksScreen"
import { AuthoredBenchmarkScreen, BenchmarkView } from "@/components/genie-one-eval/v2/benchmarks/BenchmarkView"
import type { GroundTruthClient } from "@/components/genie-one-eval/v2/questions/ground-truth"

const OUT = path.resolve(__dirname, ".out")
const CSS = path.relative(OUT, path.resolve(__dirname, "../mockups/.dist-css/mockups.css"))
const ACCESS: GenieOneEvalAccess = { state: "ready", config: CONFIG_EXAMPLE, error: null, checking: false, recheck: async () => {} }
const HOUR = 3_600_000
const ago = (hours: number) => new Date(Date.now() - hours * HOUR).toISOString()

const BENCHMARKS: Benchmark[] = [
  { benchmark_id: "finance_checks", name: "Finance checks", owner: "maria.lopez@example.com", source: "authored", scope_id: null,
    latest_version: 3, created_at: ago(72), saved_at: ago(2), origin_counts: { chat: 9, csv: 14, generated: 0 } },
  { benchmark_id: "sales_pipeline", name: "sales-pipeline", owner: "sam.okafor@example.com", source: "generated",
    scope_id: "sales-pipeline", latest_version: 4, created_at: ago(400), saved_at: ago(30), origin_counts: { chat: 0, csv: 0, generated: 38 } },
  { benchmark_id: "ops_spot_checks", name: "Ops spot checks", owner: "maria.lopez@example.com", source: "authored", scope_id: null,
    latest_version: null, created_at: ago(1), saved_at: null, origin_counts: null },
]
const ref = (n: number) => `main.demo.benchmark_finance_checks__b${n}`
const VERSIONS: BenchmarkVersionEntry[] = [3, 2, 1].map((n) => ({ benchmark_id: "finance_checks", version: n, dataset_ref: ref(n), item_count: null, created_at: null }))
const item = (id: string, question: string, over: Partial<BenchmarkRecordItem>): BenchmarkRecordItem => ({
  question_id: id, question, expected_answer: null, expected_facts: [], expected_sources: [], origin: "chat",
  graded_by: null, verdict_trace_id: null, verdict_assessment_id: null, graded_by_you: false, ...over,
})
const ITEMS: BenchmarkRecordItem[] = [
  item("q-net-revenue", "What was net revenue last quarter?", {
    expected_answer: "Net revenue last quarter was $3.9M, up 4% on the quarter before.",
    expected_sources: [{ kind: "table_or_metric_view", ref: "main.finance.mv_revenue" }], graded_by: "42", graded_by_you: true }),
  item("q-emea-growth", "Which region grew fastest this year?", {
    expected_answer: "EMEA grew fastest, at 11%.", expected_facts: ["EMEA grew 11 percent"],
    expected_sources: [{ kind: "table_or_metric_view", ref: "main.finance.mv_revenue" }, { kind: "page", ref: "0f6a2c1e-revenue-glossary" }],
    graded_by: "57" }),
  item("csv-0a1b2c3d4e5f", "How many orders shipped in October?", { origin: "csv", expected_facts: ["12,408 orders shipped"] }),
]
const RUNS = [
  runSummary({ run_id: "00000000-0000-4000-8000-000000000301", question_set_ref: ref(3), status: "running", started_at: ago(0.1) }),
  runSummary({ run_id: "00000000-0000-4000-8000-000000000302", question_set_ref: ref(3), status: "succeeded", started_at: ago(20) }),
]

function page(title: string, markup: string, theme: "light" | "dark"): string {
  return `<!doctype html><html lang="en" class="${theme === "dark" ? "dark" : ""}"><head><meta charset="utf-8" />
<title>${title}</title><link rel="stylesheet" href="${CSS}" /></head>
<body class="bg-pattern"><div style="max-width: 72rem; margin: 0 auto; padding: 1.5rem;">${markup}</div></body></html>`
}

type Step = (host: HTMLElement) => Promise<void> | void

/** Renders the case, then each step in its own act, settled before the next: a click on what an earlier
 *  step opened finds it rendered. */
async function shoot(name: string, element: ReactElement, then?: Step | readonly Step[]) {
  const host = document.createElement("div")
  document.body.appendChild(host)
  const root = createRoot(host)
  await act(async () => root.render(<Shell crumbs={[{ label: "Genie One Eval" }, { label: "Benchmarks" }]} routeKey={name}>{element}</Shell>))
  for (let i = 0; i < 8; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
  for (const step of then == null ? [] : Array.isArray(then) ? then : [then as Step]) {
    await act(async () => { await step(host) })
    for (let i = 0; i < 8; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
  }
  mkdirSync(OUT, { recursive: true })
  for (const theme of ["light", "dark"] as const) writeFileSync(path.join(OUT, `${name}-${theme}.html`), page(name, host.innerHTML, theme))
  await act(async () => root.unmount())
  host.remove()
}

const list = () => <BenchmarksScreen onForbidden={() => {}} onOpenBenchmark={() => {}} onOpenChat={() => {}} onNewScope={() => {}} />
const authored = () => <AuthoredBenchmarkScreen access={ACCESS} benchmarkId="finance_checks" onForbidden={() => {}} onOpenRun={() => {}} onOpenSetup={() => {}} />

it("writes the Benchmarks screen's states", async () => {
  api.getGenieOneEvalRunProgress.mockResolvedValue(runProgress({ asks_done: 14, asks_total: 46 }))
  api.getGenieOneEvalRunScorecardByLevel.mockRejectedValue(new ApiError("Not a benchmark run", 409))
  api.listBenchmarks.mockResolvedValue(BENCHMARKS)
  await shoot("list", list())
  api.listBenchmarks.mockResolvedValue([])
  await shoot("list-empty", list())
  api.listBenchmarks.mockReturnValue(new Promise(() => {}))
  await shoot("list-loading", list())
  api.listBenchmarks.mockRejectedValue(new ApiError("Listing the benchmarks failed: RuntimeError", 502))
  await shoot("list-error", list())
  api.listBenchmarks.mockResolvedValue(BENCHMARKS)
  api.listBenchmarkVersions.mockResolvedValue(VERSIONS)
  api.listBenchmarkVersionItems.mockResolvedValue(ITEMS)
  api.listGenieOneEvalRuns.mockResolvedValue(RUNS)
  await shoot("authored-running", authored())
  api.listGenieOneEvalRuns.mockResolvedValue([])
  await shoot("authored-no-runs", authored())
  api.listBenchmarkVersions.mockResolvedValue([])
  await shoot("authored-empty", authored())

  // A generated benchmark is the scope page's Benchmark view without its scope context:
  // its questions (one corrected), a question open with Edit, the editor open, and anyone else's refusal.
  const genRef = (n: number) => `main.demo.benchmark_sales_pipeline__b${n}`
  const genVersions = [5, 4].map((n) => ({ benchmark_id: "sales_pipeline", version: n, dataset_ref: genRef(n), item_count: 2, created_at: ago(2) }))
  const scopeVersion = (n: number): BenchmarkVersionInfo => ({ scope_id: "sales-pipeline", benchmark_version: n, scope_version: 2, plan_version: 1,
    generate_run_id: null, dataset_ref: genRef(n), item_count: 2, created_at: ago(n === 5 ? 2 : 50), summary: null })
  const genItem = (id: string, question: string, over: Partial<BenchmarkItem> = {}): BenchmarkItem => ({
    item_id: id, scope_id: "sales-pipeline", scope_version: 2, benchmark_version: 5, question, restatement: question,
    item_kind: "keyed", expect: "answer", turns: [], personas: {},
    golden_route: { asset_refs: [{ kind: "metric_view", ref: "main.sales.mv_pipeline" }] } as BenchmarkItem["golden_route"],
    key_strength: "certified", provenance: { schema_version: 1, origin: "generated", source: null }, pattern_id: "pipeline.value:lookup",
    qualification: {} as BenchmarkItem["qualification"], holdout: false, review: "auto_qualified", retired_reason: null, ...over,
  }) as BenchmarkItem
  const genItems: BenchmarkItem[] = [
    genItem("g-00000000000000a1", "What was the pipeline value by stage last month?", {
      correction: { expected_answer: "Pipeline value was $12.4M, most of it in Negotiation.", expected_facts: [], expected_sources: null,
        corrected_by: "sam.okafor@example.com", corrected_at: ago(3) } }),
    genItem("g-00000000000000a2", "How many deals closed in October?"),
  ]
  const genDraft = {
    draft_id: "d-gen", name: "sales-pipeline", owner: "sam.okafor@example.com", revision: 1, created_at: ago(1), updated_at: ago(1),
    benchmark_id: "sales_pipeline", base_version: 5,
    questions: genItems.map((i) => ({ id: i.item_id, question: i.question, expected_answer: null, expected_facts: [],
      expected_sources: [{ kind: "table_or_metric_view" as const, ref: "main.sales.mv_pipeline" }], origin: "generated" as const })),
  }
  const groundTruth = (refuse = false) => ({
    benchmarks: async () => BENCHMARKS, versions: async () => genVersions, drafts: async () => [], read: async () => genDraft,
    create: async () => {
      if (refuse) throw new ApiError("Only an owner of this benchmark's scope can edit it", 403)
      return genDraft
    },
    edit: async () => genDraft, save: async () => ({ benchmark_id: "sales_pipeline", version: 6, question_set_ref: genRef(6), skipped: 0 }),
    startRun: async () => ({ run_id: "r", job_run_id: 1 }),
  }) as unknown as GroundTruthClient
  const generated = (refuse = false) => <BenchmarkView access={ACCESS} benchmarkId="sales_pipeline" onForbidden={() => {}} onOpenRun={() => {}}
    onOpenSetup={() => {}} onOpenScopeBenchmark={() => {}} groundTruthClient={groundTruth(refuse)} />
  api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: { scope_id: "sales-pipeline", version: 2, readiness: null } })
  api.listGenieOneEvalScopeBenchmarks.mockResolvedValue({ built: true, data: [scopeVersion(5), scopeVersion(4)] })
  api.listGenieOneEvalBenchmarkItems.mockResolvedValue({ built: true, data: genItems })
  api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: { scope_id: "sales-pipeline", benchmark_version: 5, patterns: [] } })
  api.listGenieOneEvalImportedQuestions.mockResolvedValue({ built: false })
  api.getGenieOneEvalLatestGenerateRun.mockRejectedValue(new ApiError("No generate run", 404))
  api.getGenieOneEvalScopeAccess.mockResolvedValue({ built: false })
  api.getGenieOneEvalScopeEstimate.mockResolvedValue({ built: true, data: { repeats: 3 } })
  api.listGenieOneEvalRuns.mockResolvedValue([])
  const open = (id: string) => (host: HTMLElement) => {
    host.querySelector<HTMLElement>(`[data-testid="g1e-bench-question-open"][data-item-id="${id}"]`)?.click()
  }
  const settle = async () => { for (let i = 0; i < 8; i++) await new Promise((r) => setTimeout(r, 0)) }
  await shoot("generated-owner", generated())
  await shoot("generated-open", generated(), open("g-00000000000000a1"))
  await shoot("generated-editing", generated(), async (host) => {
    open("g-00000000000000a2")(host)
    await settle()
    host.querySelector<HTMLElement>('[data-testid="g1e-bench-edit"]')?.click()
  })
  // The curated save's confirmation ("Saved as version 6, curated, of …"), after Edit, then Save.
  // Every answer-key word in the mix, so its wrap shows ("Scored N: ✓ Certified … · Not scored n").
  api.listGenieOneEvalBenchmarkItems.mockResolvedValue({ built: true, data: [...genItems,
    genItem("g-00000000000000a3", "Which deals moved stage this week?", { key_strength: "inferred" }),
    genItem("g-00000000000000a4", "Who owns the Acme renewal?", { key_strength: "routing" }),
    genItem("g-00000000000000a5", "What's our forecast accuracy?", { key_strength: "draft" })] })
  await shoot("generated-key-mix", generated())
  api.listGenieOneEvalBenchmarkItems.mockResolvedValue({ built: true, data: genItems })
  const click = (testId: string) => (host: HTMLElement) => { host.querySelector<HTMLElement>(`[data-testid="${testId}"]`)?.click() }
  await shoot("generated-saved", generated(), [open("g-00000000000000a2"), click("g1e-bench-edit"), click("g1e-ws-gt-save")])
  await shoot("generated-not-owner", generated(true), async (host) => {
    open("g-00000000000000a2")(host)
    await settle()
    host.querySelector<HTMLElement>('[data-testid="g1e-bench-edit"]')?.click()
  })
})
