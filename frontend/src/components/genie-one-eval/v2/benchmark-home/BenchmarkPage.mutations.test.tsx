// @vitest-environment jsdom
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeAll, beforeEach, expect, it, vi } from "vitest"
import { ApiError } from "@/lib/api"
import { CONFIG_EXAMPLE, runSummary } from "../../fixtures"
import { BenchmarkPage, type BenchmarkPageProps } from "./BenchmarkPage"

const api = vi.hoisted(() => ({
  listBenchmarks: vi.fn(), listBenchmarkVersions: vi.fn(), listBenchmarkVersionItems: vi.fn(),
  listGenieOneEvalQuestionSets: vi.fn(), listGenieOneEvalRuns: vi.fn(), setGenieOneEvalRunAsBaseline: vi.fn(),
  getGenieOneEvalRunScorecard: vi.fn(), listGenieOneEvalRunRecommendations: vi.fn(),
  createQuestionSetDraft: vi.fn(), importQuestionSetDraftCsv: vi.fn(), saveQuestionSetDraft: vi.fn(),
  getAskingGroupChoice: vi.fn(), listQuestionSetDrafts: vi.fn(), getGenieOneEvalScope: vi.fn(),
  listGenieOneEvalScopeBenchmarks: vi.fn(), listGenieOneEvalBenchmarkItems: vi.fn(),
  listGenieOneEvalScopePatterns: vi.fn(), listGenieOneEvalImportedQuestions: vi.fn(),
  getGenieOneEvalLatestGenerateRun: vi.fn(), getGenieOneEvalScopeAccess: vi.fn(), getGenieOneEvalScopeEstimate: vi.fn(),
}))
vi.mock("@/lib/api", async (original) => ({ ...await original<typeof import("@/lib/api")>(), ...api }))

const authored = { benchmark_id: "checks", source: "authored", name: "Checks", scope_id: null, latest_version: 2, question_set_ref: "demo.checks.v2" }
const file = { ...authored, source: "imported", question_set_ref: "/Volumes/demo/checks.yaml" }
const saved = { ...authored, latest_version: 3, question_set_ref: "demo.checks.v3" }
const version = (b: Pick<typeof authored, "benchmark_id" | "latest_version" | "question_set_ref">) =>
  ({ benchmark_id: b.benchmark_id, version: b.latest_version, dataset_ref: b.question_set_ref })
const props: BenchmarkPageProps = {
  access: { state: "ready", config: CONFIG_EXAMPLE, error: null, checking: false, recheck: vi.fn(async () => {}) },
  benchmarkId: authored.benchmark_id, tab: "overview", onOpenBenchmark: vi.fn(), onOpenScopeStep: vi.fn(), onOpenRun: vi.fn(),
  onTabChange: vi.fn(), onForbidden: vi.fn(), onOpenSetup: vi.fn(), onBackToBenchmarks: vi.fn(), onShownRun: vi.fn(),
}
let root: Root
let host: HTMLDivElement
const q = (id: string) => host.querySelector<HTMLElement>(`[data-testid="${id}"]`)
const click = (id: string) => act(async () => q(id)!.click())
const show = (tab: BenchmarkPageProps["tab"]) => act(async () => root.render(<BenchmarkPage {...props} tab={tab} />))

beforeAll(async () => { await import("../benchmarks/CsvImport") })
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.resetAllMocks()
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
  api.listBenchmarks.mockResolvedValue([authored])
  api.listBenchmarkVersions.mockResolvedValue([version(authored)])
  api.listBenchmarkVersionItems.mockResolvedValue([])
  api.listGenieOneEvalQuestionSets.mockResolvedValue([])
  api.listGenieOneEvalRuns.mockResolvedValue([])
  api.getAskingGroupChoice.mockResolvedValue(null)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

it.each([authored, file])("reloads $source comparisons when the baseline write finishes on Overview", async (b) => {
  const question_set_ref = b.question_set_ref
  const before = { run_id: "before", chosen_by: "first_run" as const, set_by: null, set_at: null }
  const headline = { right: 3, evaluable: 4, total: 5, value: 0.75, reason: null, not_evaluable: 1,
    not_evaluable_by_reason: {}, partial: false, consistent: null, consistency_evaluable: 0 }
  const newest = runSummary({ run_id: "new", question_set_ref, headline, baseline: before })
  const older = runSummary({ run_id: "before", question_set_ref, headline: null, started_at: "2025-01-01T00:00:00Z", baseline: before })
  api.getGenieOneEvalRunScorecard.mockResolvedValue({ built: false })
  api.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: false })
  api.listBenchmarks.mockResolvedValue([b])
  api.listGenieOneEvalQuestionSets.mockResolvedValue([{ ref: question_set_ref, name: b.name, version: null, scope: null, kind: "target" }])
  let reload!: () => void
  api.listGenieOneEvalRuns.mockResolvedValueOnce([newest, older]).mockImplementationOnce(() => new Promise((resolve) => {
    reload = () => resolve([newest, older].map((r) => ({ ...r, baseline: { ...before, run_id: newest.run_id } })))
  }))
  let confirm!: () => void
  api.setGenieOneEvalRunAsBaseline.mockReturnValueOnce(new Promise<void>((resolve) => { confirm = resolve }))
  await show("runs")
  await click("g1e-runs-set-baseline")
  expect(api.setGenieOneEvalRunAsBaseline).toHaveBeenCalledExactlyOnceWith("new")
  await show("overview")
  expect(q("g1e-set-latest")?.textContent).toContain("vs baseline")
  expect(host.textContent).toContain("Setting the baseline")
  expect(api.listGenieOneEvalRuns).toHaveBeenCalledOnce()
  await act(async () => confirm())
  expect(api.listGenieOneEvalRuns).toHaveBeenCalledTimes(2)
  expect(q("g1e-set-overview")).toBeNull()
  expect(props.onShownRun).toHaveBeenLastCalledWith(null)
  await act(async () => reload())
  expect(q("g1e-set-latest")!.textContent).not.toContain("vs baseline")
  expect(props.onShownRun).toHaveBeenLastCalledWith(expect.objectContaining({ baseline: expect.objectContaining({ run_id: "new" }) }))
  await show("runs")
  expect(q("g1e-runs-baseline-star")?.closest("tr")?.dataset.runId).toBe("new")
})

it("a CSV saved into this benchmark clears its old identity and launch panel until the new version is confirmed", async () => {
  const old = runSummary({ question_set_ref: authored.question_set_ref, headline: null })
  api.listGenieOneEvalRuns.mockResolvedValue([old])
  const draft = { draft_id: "d", benchmark_id: authored.benchmark_id, revision: 1, questions: [] }
  api.createQuestionSetDraft.mockResolvedValue(draft)
  api.importQuestionSetDraftCsv.mockResolvedValue({ ...draft, revision: 2, rows: [{ row: 1, status: "added", question_id: "csv-1" }],
    questions: [{ id: "csv-1", question: "Sales?", expected_sources: [], expected_facts: [] }] })
  api.saveQuestionSetDraft.mockResolvedValue({ benchmark_id: saved.benchmark_id, version: 3, question_set_ref: saved.question_set_ref, skipped: 0 })
  await show("overview")
  expect(props.onShownRun).toHaveBeenLastCalledWith(old)
  await click("g1e-set-run")
  expect(q("g1e-launch")).not.toBeNull()
  await click("g1e-benchmark-page-add-csv")
  const target = q("g1e-benchmarks-csv-target") as HTMLSelectElement
  await act(async () => {
    target.value = authored.benchmark_id
    target.dispatchEvent(new Event("change", { bubbles: true }))
  })
  const input = q("g1e-benchmarks-csv-input")!
  Object.defineProperty(input, "files", { value: [new File(["question\nSales?"], "sales.csv", { type: "text/csv" })] })
  await act(async () => { input.dispatchEvent(new Event("change", { bubbles: true })) })
  let refresh!: () => void
  api.listBenchmarks.mockImplementationOnce(() => new Promise((resolve) => { refresh = () => resolve([authored]) }))
  await click("g1e-benchmarks-csv-save")
  expect(props.onOpenBenchmark).toHaveBeenCalledExactlyOnceWith(authored.benchmark_id)
  expect(api.listBenchmarks.mock.calls).toEqual([["first_paint"], ["first_paint"]])
  expect(props.onShownRun).toHaveBeenLastCalledWith(null)
  expect(q("g1e-launch")).toBeNull()
  expect(q("g1e-set-run")).toBeNull()
  await act(async () => refresh())
  expect(q("g1e-set-run")).toBeNull()
  api.listBenchmarks.mockResolvedValue([saved])
  api.listBenchmarkVersions.mockResolvedValue([version(saved), version(authored)])
  await act(async () => host.querySelector<HTMLButtonElement>('[data-testid="g1e-version-refresh"] button')!.click())
  expect(q("g1e-set")?.textContent).toContain("Version 3")
  expect(q("g1e-set-run")).not.toBeNull()
  expect(q("g1e-launch")).toBeNull()
  expect(props.onShownRun).toHaveBeenLastCalledWith(null)
})

it.each([true, false])("generated Edit requires the version to belong to the scope's actual benchmark key (match: %s)", async (match) => {
  const generated = { ...authored, source: "generated", scope_id: "scope-name" }
  const scope = { scope_id: generated.scope_id, scope_version: 1, benchmark_version: 2 }
  api.listBenchmarks.mockResolvedValue([generated])
  api.listBenchmarkVersions.mockResolvedValue([{ ...version(generated), benchmark_id: match ? generated.benchmark_id : "different" }])
  api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: { scope_id: generated.scope_id, version: 1 } })
  api.listGenieOneEvalScopeBenchmarks.mockResolvedValue({ built: true, data: [{ ...scope, plan_version: 1,
    dataset_ref: generated.question_set_ref, item_count: 1, created_at: "2026-11-01T10:00:00Z" }] })
  api.listGenieOneEvalBenchmarkItems.mockResolvedValue({ built: true, data: [{
    ...scope, item_id: "g-" + "a".repeat(16), item_kind: "keyed", question: "Sales?", restatement: "Sales", expect: "answer",
    turns: [], personas: {}, golden_route: null, key_strength: "governed", provenance: { origin: "generated" },
    pattern_id: "sales:lookup", qualification: { state: "qualified", reasons: [] }, holdout: false, review: "auto_qualified", retired_reason: null,
  }] })
  api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: { ...scope, patterns: [] } })
  api.listGenieOneEvalImportedQuestions.mockResolvedValue({ built: false })
  api.getGenieOneEvalLatestGenerateRun.mockRejectedValue(new ApiError("No generate run", 404))
  api.getGenieOneEvalScopeAccess.mockResolvedValue({ built: false })
  api.getGenieOneEvalScopeEstimate.mockResolvedValue({ built: true, data: { repeats: 1 } })
  api.listQuestionSetDrafts.mockResolvedValue([])
  api.createQuestionSetDraft.mockReturnValue(new Promise(() => {}))
  await show("questions")
  await click("g1e-bench-question-open")
  expect(api.listBenchmarkVersions).toHaveBeenCalledWith(generated.benchmark_id)
  if (match) {
    await click("g1e-bench-edit")
    expect(api.createQuestionSetDraft).toHaveBeenCalledWith({ name: generated.name, benchmark_id: generated.benchmark_id })
  } else {
    expect(q("g1e-bench-edit")).toBeNull()
    expect(api.createQuestionSetDraft).not.toHaveBeenCalled()
  }
})
