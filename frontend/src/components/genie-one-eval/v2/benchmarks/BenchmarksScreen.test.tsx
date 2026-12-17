// @vitest-environment jsdom
/**
 * The Benchmarks screen (the demo's home for the core asset), a client of the existing routes:
 * - the list: each benchmark's source, its questions by origin, its latest version and when it was saved; the empty
 *   state's ways in; the error states;
 * - an authored benchmark's view: a version's questions with their ground truth, origin and grader; the version's runs
 *   (the scope page's runs table, over listRuns' question_set_ref filter); Run benchmark on the version, with progress.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest"
import type { GenieOneEvalAccess } from "@/hooks/useGenieOneEvalAccess"
import { ApiError } from "@/lib/api"
import { stopTextOf } from "@/lib/genie-one-eval-progress"
import { buildAppRouteUrl, parseAppRoute } from "@/lib/navigation"
import type { Benchmark, BenchmarkItem, BenchmarkRecordItem, BenchmarkVersionEntry, BenchmarkVersionInfo, Draft, DraftQuestion } from "@/types"
import { CONFIG_EXAMPLE, runProgress, runSummary } from "../../fixtures"

const api = vi.hoisted(() => ({
  listBenchmarks: vi.fn(),
  listBenchmarkVersions: vi.fn(),
  listBenchmarkVersionItems: vi.fn(),
  listGenieOneEvalRuns: vi.fn(),
  getAskingGroupChoice: vi.fn(),
  startGenieOneEvalRun: vi.fn(),
  getGenieOneEvalRunProgress: vi.fn(),
  getGenieOneEvalRunScorecardByLevel: vi.fn(),
  // A CSV into a benchmark from this screen, through B2's draft route.
  createQuestionSetDraft: vi.fn(),
  importQuestionSetDraftCsv: vi.fn(),
  readQuestionSetDraft: vi.fn(),
  saveQuestionSetDraft: vi.fn(),
  // A generated benchmark's view is the scope page's Benchmark view, over the scope's routes.
  getGenieOneEvalScope: vi.fn(),
  listGenieOneEvalScopeBenchmarks: vi.fn(),
  listGenieOneEvalBenchmarkItems: vi.fn(),
  listGenieOneEvalScopePatterns: vi.fn(),
  listGenieOneEvalImportedQuestions: vi.fn(),
  getGenieOneEvalLatestGenerateRun: vi.fn(),
  getGenieOneEvalScopeAccess: vi.fn(),
  getGenieOneEvalScopeEstimate: vi.fn(),
  // The list reads the scopes beside the benchmarks (what each covers, and the ones not generated yet).
  listGenieOneEvalScopes: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { BenchmarksScreen } from "./BenchmarksScreen"
import { BenchmarkView } from "./BenchmarkView"
import { CURATED_NOTHING_CHANGED_TEXT, CURATED_SAVE_REFUSED_TEXT, NOT_OWNER_TEXT, type GroundTruthClient } from "../questions/ground-truth"
import { GRADED_BY_ANOTHER_TEXT, GRADED_BY_YOU_TEXT, NO_BENCHMARKS_TEXT, NOT_GRADED_TEXT, WRONG_GRADED_BY_YOU_TEXT } from "./benchmarks-view"
import { EDITING_OFF_TEXT, NOT_RECORDED_TEXT, NO_QUESTIONS_TEXT, runsCappedText } from "./benchmarks-view"
import { RUNS_LIMIT } from "../home/useSets"
import { BENCHMARK_NAME_MAX_CHARS } from "@/lib/genie-one-eval-bounds"

const AUTHORED: Benchmark = {
  benchmark_id: "finance_checks", name: "finance checks", owner: "member@example.com", source: "authored", scope_id: null,
  latest_version: 2, created_at: "2026-12-04T10:00:00Z", saved_at: "2026-12-04T11:00:00Z",
  origin_counts: { chat: 2, csv: 1, generated: 0 },
}
const GENERATED: Benchmark = {
  benchmark_id: "finance_revenue", name: "finance-revenue", owner: "owner@example.com", source: "generated",
  scope_id: "finance-revenue", latest_version: 3, created_at: "2026-11-05T09:52:00Z", saved_at: "2026-11-05T09:52:00Z",
  origin_counts: { chat: 0, csv: 0, generated: 24 },
}
const ref = (n: number) => `main.demo.benchmark_finance_checks__b${n}`
const version = (n: number): BenchmarkVersionEntry => ({ benchmark_id: "finance_checks", version: n, dataset_ref: ref(n), item_count: null, created_at: null })
const item = (id: string, over: Partial<BenchmarkRecordItem> = {}): BenchmarkRecordItem => ({
  question_id: id, question: `Question ${id}?`, expected_answer: "3.9 million dollars", expected_facts: ["net revenue was 3.9 million"],
  expected_sources: [{ kind: "table_or_metric_view", ref: "main.finance.revenue" }], origin: "chat", graded_by: null,
  verdict_trace_id: null, verdict_assessment_id: null, graded_by_you: false, ...over,
})
const ACCESS: GenieOneEvalAccess = { state: "ready", config: CONFIG_EXAMPLE, error: null, checking: false, recheck: vi.fn(async () => {}) }
const STARTED_RUN = "00000000-0000-4000-8000-000000000112"
const RUN = "00000000-0000-4000-8000-000000000201"

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  api.listBenchmarks.mockResolvedValue([AUTHORED, GENERATED])
  api.listBenchmarkVersions.mockResolvedValue([version(2), version(1)])
  api.listBenchmarkVersionItems.mockImplementation(async (_id: string, n: number) => (n === 2
    ? [item("q-1", { graded_by: "42", graded_by_you: true }), item("q-2", { graded_by: "43", origin: "csv" }), item("q-3")]
    : [item("q-1")]))
  api.listGenieOneEvalRuns.mockResolvedValue([])
  api.getAskingGroupChoice.mockResolvedValue({ name: "Finance readers", source: "default", group_id: null })
  api.startGenieOneEvalRun.mockResolvedValue({ run_id: STARTED_RUN, job_run_id: 1 })
  api.getGenieOneEvalRunProgress.mockResolvedValue(runProgress())
  api.getGenieOneEvalRunScorecardByLevel.mockRejectedValue(new ApiError("Not a benchmark run", 409))
  api.listGenieOneEvalScopes.mockResolvedValue({ built: true, data: [] })
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

// The CSV panel is its own chunk, loaded when it opens; loaded once here, its Suspense settles in a flush.
beforeAll(async () => { await import("./CsvImport") })

const flush = async () => { for (let i = 0; i < 6; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) }) }
const qa = (id: string) => [...host.querySelectorAll<HTMLElement>(`[data-testid="${id}"]`)]
const q = (id: string) => host.querySelector<HTMLElement>(`[data-testid="${id}"]`)
const click = async (el: HTMLElement | null | undefined) => { await act(async () => el?.click()); await flush() }

const listProps = () => ({ onForbidden: vi.fn(), onOpenBenchmark: vi.fn(), onOpenChat: vi.fn(), onNewScope: vi.fn() })

/** Reopen an existing draft. Apply and the subsequent read both return the full edited revision. */
function editReplies(before: Draft, updated: DraftQuestion) {
  const { draft_id, name, revision, updated_at, benchmark_id, base_version, questions } = before
  const after = { ...before, revision: revision + 1, questions: questions.map((q) => q.id === updated.id ? updated : q) }
  return {
    drafts: vi.fn(async () => [{ draft_id, name, revision, updated_at, benchmark_id, base_version, question_count: questions.length }]),
    read: vi.fn(async () => after).mockResolvedValueOnce(before),
    edit: vi.fn(async () => after),
  }
}

// SU-1 (home): the Home shows one list at once. While the scopes not generated yet are read,
// one placeholder holds their place; the draft cards replace it when the read answers, and it's gone when nothing waits.
describe("SU-1 Home: the scopes not generated yet hold their place while they're read", () => {
  const DRAFT = {
    scope_id: "ops-costs", name: "Ops costs", version: 1, created_by: "owner@example.com", created_at: "2026-12-05T10:00:00Z",
    resolved: true, plan_version: null, benchmark_version: null, domains: [], contains: { catalogs: [], schemas: [] },
    asset_counts: null, scope_check: null, latest_run: null, last_result: null, active: null,
  }
  const PENDING_TEXT = "Loading the scopes not generated yet"

  it("one placeholder shows with the benchmarks while the scopes are read, then the draft cards replace it", async () => {
    api.listBenchmarks.mockResolvedValue([AUTHORED])
    let answer: (value: unknown) => void = () => {}
    api.listGenieOneEvalScopes.mockReturnValue(new Promise((resolve) => { answer = resolve }))
    await act(async () => root.render(<BenchmarksScreen {...listProps()} />))
    await flush()
    expect(qa("g1e-benchmark-card")).toHaveLength(1)
    expect(q("g1e-benchmarks-drafts-pending")?.textContent).toBe(PENDING_TEXT)
    expect(qa("g1e-benchmarks-draft")).toHaveLength(0)
    await act(async () => answer({ built: true, data: [DRAFT] }))
    await flush()
    expect(q("g1e-benchmarks-drafts-pending")).toBeNull()
    expect(qa("g1e-benchmarks-draft")).toHaveLength(1)
  })

  it("no placeholder once the scopes answer with nothing waiting", async () => {
    api.listBenchmarks.mockResolvedValue([AUTHORED])
    api.listGenieOneEvalScopes.mockResolvedValue({ built: true, data: [] })
    await act(async () => root.render(<BenchmarksScreen {...listProps()} />))
    await flush()
    expect(q("g1e-benchmarks-drafts-pending")).toBeNull()
  })
})

describe("L3-50 the list shows each benchmark's latest result and runs it where it runs (walk 3, api 1.147)", () => {
  const LATEST = { run_id: RUN, status: "succeeded" as const, started_at: "2026-12-04T12:00:00Z", finished_at: "2026-12-04T12:30:00Z",
    triggered_by: "member@example.com", headline: { value: 0.85, evaluable: 20, total: 23 },
    certified: { value: 0.875, evaluable: 16, total: 16 }, defined: { value: 0.75, evaluable: 4, total: 4 }, change_pts: 3, fixes_waiting: null }
  const NEVER: Benchmark = { ...AUTHORED, benchmark_id: "ops_checks", name: "ops checks", latest_version: 1, latest_run: null }
  const EMPTY: Benchmark = { ...AUTHORED, benchmark_id: "empty_checks", name: "empty checks", latest_version: null, latest_run: null }
  const rowOf = (id: string) => qa("g1e-benchmarks-row").find((r) => r.dataset.benchmarkId === id)!
  const cell = (id: string, testId: string) => rowOf(id).querySelector<HTMLElement>(`[data-testid="${testId}"]`)

  beforeEach(() => {
    api.listBenchmarks.mockResolvedValue([
      { ...AUTHORED, latest_run: LATEST },
      { ...GENERATED, latest_run: { ...LATEST, run_id: STARTED_RUN, status: "failed", headline: null, certified: null, defined: null, change_pts: null,
        error: "ask: timed_out" } },
      NEVER, EMPTY,
    ])
  })

  it("TIDY a stopped latest run says why on its card, in the run page's words (stopTextOf), never the stored error", async () => {
    const stopped = (id: string, status: "failed" | "cancelled" | "running", error?: string | null): Benchmark => ({
      ...AUTHORED, benchmark_id: id, name: id,
      latest_run: { ...LATEST, run_id: `r-${id}`, status, headline: null, certified: null, defined: null, change_pts: null, error },
    })
    const listed = [
      stopped("timed_out", "failed", "ask: timed_out"), stopped("cancelled_in_jobs", "cancelled", "grade: cancelled"),
      stopped("history", "failed", "prepare: genie_one_mcp missing"), stopped("no_error", "failed", null),
      stopped("older_backend", "failed"), stopped("going", "running", null),
    ]
    api.listBenchmarks.mockResolvedValue(listed)
    await act(async () => root.render(<BenchmarksScreen {...listProps()} />))
    await flush()
    const words = (id: string) => cell(id, "g1e-benchmarks-result")?.textContent
    expect(words("timed_out")).toBe("Stopped while asking: it ran past the job's time limit.")
    expect(words("cancelled_in_jobs")).toBe("Cancelled in Databricks.")
    expect(words("history")).toBe("Stopped before asking: the asking group can't use Genie One's MCP server. Nothing was asked.")
    expect(words("no_error")).toBe("Stopped: an unexpected error.")
    expect(words("older_backend")).toBe("Stopped: an unexpected error.")
    expect(words("going")).toBe("No result yet")
    // The same function as the run page, never a second copy of its words.
    for (const { benchmark_id: id, latest_run: run } of listed.filter((b) => b.latest_run!.status !== "running")) {
      expect(words(id)).toBe(stopTextOf({ status: run!.status, error: run!.error ?? null, asks_done: null, asks_total: null, graded: null }, null)!.title)
    }
  })

  it("L3-50 the Result column reads the latest run's headline as the Scopes list does, else says why there's none", async () => {
    await act(async () => root.render(<BenchmarksScreen {...listProps()} />))
    await flush()
    expect(cell("finance_checks", "g1e-benchmarks-result")?.textContent).toContain("85%")
    expect(cell("finance_checks", "g1e-benchmarks-result")?.textContent).toContain("17 of 20")
    expect(cell("finance_checks", "g1e-benchmarks-result")?.textContent).toContain("▲ 3 pts vs baseline")
    expect(cell("finance_revenue", "g1e-benchmarks-result")?.textContent).toBe("Stopped while asking: it ran past the job's time limit.")
    expect(cell("ops_checks", "g1e-benchmarks-result")?.textContent).toBe("No run yet")
  })

  it("L3-56 where only the latest version hasn't run, it says so and when an earlier one last ran", async () => {
    const NEWER: Benchmark = { ...AUTHORED, benchmark_id: "ops_v3", name: "ops v3", latest_version: 3, latest_run: null,
      earlier_run: { version: 2, run_id: RUN, started_at: "2026-12-01T09:00:00Z" } }
    api.listBenchmarks.mockResolvedValue([NEWER, NEVER])
    await act(async () => root.render(<BenchmarksScreen {...listProps()} />))
    await flush()
    const text = cell("ops_v3", "g1e-benchmarks-result")?.textContent ?? ""
    expect(text).toMatch(/^This version hasn't run; v2 last ran \S/)
    expect(text).not.toContain("No run yet")
    expect(cell("ops_checks", "g1e-benchmarks-result")?.textContent).toBe("No run yet")
  })

  it("L3-50 Run opens where the benchmark runs: its own page at its latest version (BH-1: a generated one's too)", async () => {
    const props = listProps()
    await act(async () => root.render(<BenchmarksScreen {...props} />))
    await flush()
    await click(cell("finance_checks", "g1e-benchmarks-run"))
    expect(props.onOpenBenchmark).toHaveBeenCalledWith("finance_checks", 2)
    await click(cell("finance_revenue", "g1e-benchmarks-run"))
    expect(props.onOpenBenchmark).toHaveBeenCalledWith("finance_revenue", 3)
    // No second way to start a run: the list never starts one itself.
    expect(api.startGenieOneEvalRun).not.toHaveBeenCalled()
    // A benchmark with no version has nothing to run.
    expect((cell("empty_checks", "g1e-benchmarks-run") as HTMLButtonElement).disabled).toBe(true)
  })
})

describe("BH-1 Home lists benchmarks only, each labelled by where its questions came from (the lead's BH-1 brief)", () => {
  const LATEST = { run_id: RUN, status: "succeeded" as const, started_at: "2026-12-04T12:00:00Z", finished_at: "2026-12-04T12:30:00Z",
    triggered_by: "member@example.com", headline: { value: 0.85, evaluable: 20, total: 23 }, certified: null, defined: null,
    change_pts: -4, fixes_waiting: 2 }
  const IMPORTED: Benchmark = { benchmark_id: "set_0123456789ab", name: "finance_target", owner: "", source: "imported", origin: "imported",
    question_set_ref: "/Volumes/main/demo/question_sets/finance_target.yaml", kind: "target", scope_id: null, latest_version: 1,
    created_at: "1970-01-01T00:00:00Z" }
  const rowOf = (id: string) => qa("g1e-benchmarks-row").find((r) => r.dataset.benchmarkId === id)!
  const cell = (id: string, testId: string) => rowOf(id).querySelector<HTMLElement>(`[data-testid="${testId}"]`)

  beforeEach(() => {
    api.listBenchmarks.mockResolvedValue([
      { ...AUTHORED, origin: "chat" }, { ...GENERATED, origin: "generated", latest_run: LATEST },
      { ...AUTHORED, benchmark_id: "uploaded", name: "uploaded", origin: "upload" }, IMPORTED,
    ])
  })

  it("BH-1 each row names its origin, its result with its trend, and its fixes waiting", async () => {
    await act(async () => root.render(<BenchmarksScreen {...listProps()} />))
    await flush()
    const origin = (id: string) => cell(id, "g1e-benchmarks-origin")?.textContent?.replace(/^\S+\s/, "")  // the pill's icon, then its word
    expect(origin("finance_revenue")).toBe("Generated from finance-revenue")
    expect(origin("finance_checks")).toBe("Written in Chat")
    expect(origin("uploaded")).toBe("Uploaded")
    expect(origin("set_0123456789ab")).toBe("Imported (target)")
    expect(cell("finance_revenue", "g1e-benchmarks-result")?.textContent).toContain("▼ 4 pts vs baseline")
    expect(cell("finance_revenue", "g1e-benchmarks-fixes")?.textContent).toBe("2 fixes waiting")
    // A card says fixes only when some wait; the List's Fixes column keeps its dash.
    expect(cell("finance_checks", "g1e-benchmarks-fixes")).toBeNull()
    await click(q("g1e-benchmarks-view-list"))
    expect(cell("finance_revenue", "g1e-benchmarks-fixes")?.textContent).toBe("2 fixes waiting")
    expect(cell("finance_checks", "g1e-benchmarks-fixes")?.textContent).toBe(NOT_RECORDED_TEXT)
  })

  it("BH-1 each result says what was left out, and its trend is the Overview's series (the human's honesty signals)", async () => {
    const trend = [0.5, 0.75, 0.85].map((value, i) => ({ run_id: `r-${i}`, started_at: `2026-12-0${i + 1}T09:00:00Z`, value }))
    api.listBenchmarks.mockResolvedValue([{ ...GENERATED, origin: "generated", latest_run: LATEST, trend }, { ...AUTHORED, origin: "chat", trend: [trend[0]] }])
    await act(async () => root.render(<BenchmarksScreen {...listProps()} />))
    await flush()
    // 20 evaluable of 23: 3 left out, said beside the figure.
    expect(cell("finance_revenue", "g1e-benchmarks-not-evaluable")?.textContent).toBe("3 not evaluable")
    const line = cell("finance_revenue", "g1e-sparkline")!
    expect(line.getAttribute("aria-label")).toBe("Answer accuracy over the last 3 comparable runs: 50%, 75%, 85%")
    expect(cell("finance_checks", "g1e-sparkline")).toBeNull()  // one point is no trend
  })

  it("q27k a result from an earlier version shows with the line that its latest version hasn't run", async () => {
    // Dev's recheck: an authored benchmark's latest run is over every version; walk 3's L3-56 line still says the latest hasn't run.
    api.listBenchmarks.mockResolvedValue([{ ...AUTHORED, origin: "chat", latest_run: LATEST,
      earlier_run: { version: 1, run_id: RUN, started_at: "2026-12-01T09:00:00Z" } }])
    await act(async () => root.render(<BenchmarksScreen {...listProps()} />))
    await flush()
    const result = cell("finance_checks", "g1e-benchmarks-result")!
    expect(result.textContent).toContain("85%")
    expect(cell("finance_checks", "g1e-benchmarks-latest-not-run")?.textContent).toMatch(/^This version hasn't run; v1 last ran \S/)
  })

  it("q27k the table fits its card: its frame never grows past it, and the Source text wraps (dev at 1440 px)", async () => {
    await act(async () => root.render(<BenchmarksScreen {...listProps()} />))
    await flush()
    await click(q("g1e-benchmarks-view-list"))  // The table is the List view
    expect(q("g1e-table-frame")!.className.split(" ")).toEqual(expect.arrayContaining(["min-w-0", "max-w-full"]))
    const pill = cell("finance_revenue", "g1e-benchmarks-origin")!.querySelector("span")!
    expect(pill.className.split(" ")).toContain("whitespace-normal")
    expect(pill.className.split(" ")).not.toContain("whitespace-nowrap")
  })

  it("UI-2 New benchmark offers three ways, and no Scopes link: a scope is only the input of one way", async () => {
    const p = listProps()
    await act(async () => root.render(<BenchmarksScreen {...p} />))
    await flush()
    expect(q("g1e-benchmarks-new")?.getAttribute("aria-label")).toBe("New benchmark")
    await click(q("g1e-benchmarks-new-generate"))
    expect(p.onNewScope).toHaveBeenCalledOnce()
    await click(q("g1e-benchmarks-new-chat"))
    expect(p.onOpenChat).toHaveBeenCalledOnce()
    expect(q("g1e-benchmarks-upload-csv")).not.toBeNull()
    expect(q("g1e-benchmarks-open-scopes")).toBeNull()
    expect(host.textContent).not.toMatch(/\bScopes\b/)
  })

  it("UI-2 the header's one primary add action is Generate from a scope, as the empty state's is; the others are secondary", async () => {
    await act(async () => root.render(<BenchmarksScreen {...listProps()} />))
    await flush()
    expect(q("g1e-benchmarks-new-generate")!.classList.contains("gradient-accent")).toBe(true)
    expect(q("g1e-benchmarks-new-chat")!.classList.contains("gradient-accent")).toBe(false)
    expect(q("g1e-benchmarks-upload-csv")!.classList.contains("gradient-accent")).toBe(false)
  })

  it("BH-1 a generated benchmark's Run opens its own page, where Run benchmark is", async () => {
    const p = listProps()
    await act(async () => root.render(<BenchmarksScreen {...p} />))
    await flush()
    await click(cell("finance_revenue", "g1e-benchmarks-run"))
    expect(p.onOpenBenchmark).toHaveBeenCalledWith("finance_revenue", 3)
  })
})

describe("lane B5 the benchmarks list", () => {
  it("shows each benchmark's source, its questions by origin, its latest version and when it was saved", async () => {
    await act(async () => root.render(<BenchmarksScreen {...listProps()} />))
    await flush()
    const [authored, generated] = qa("g1e-benchmarks-row")
    expect(authored.dataset.source).toBe("authored")
    expect(authored.querySelector('[data-testid="g1e-benchmarks-origins"]')?.textContent).toBe("2 from Chat · 1 from CSV")
    expect(authored.querySelector('[data-testid="g1e-benchmarks-version"]')?.textContent).toContain("2")
    expect(authored.querySelector('[data-testid="g1e-benchmarks-saved"]')?.textContent).not.toBe("")
    expect(generated.dataset.source).toBe("generated")
    expect(generated.querySelector('[data-testid="g1e-benchmarks-origins"]')?.textContent).toMatch(/24 generated/i)
  })

  it("opens every benchmark's view on this screen, a generated one's included (lane B6)", async () => {
    const props = listProps()
    await act(async () => root.render(<BenchmarksScreen {...props} />))
    await flush()
    const opens = qa("g1e-benchmarks-open")
    await click(opens[0])
    await click(opens[1])
    expect(props.onOpenBenchmark.mock.calls).toEqual([["finance_checks"], ["finance_revenue"]])
  })

  it("names the ways in when there is no benchmark yet", async () => {
    api.listBenchmarks.mockResolvedValue([])
    const props = listProps()
    await act(async () => root.render(<BenchmarksScreen {...props} />))
    await flush()
    expect(q("g1e-benchmarks-empty")?.textContent).toContain(NO_BENCHMARKS_TEXT)
    await click(q("g1e-benchmarks-empty-chat"))
    await click(q("g1e-benchmarks-empty-scope"))
    expect(props.onOpenChat).toHaveBeenCalledTimes(1)
    expect(props.onNewScope).toHaveBeenCalledTimes(1)
    await click(q("g1e-benchmarks-empty-csv"))  // The CSV goes in here, not through Chat
    expect(props.onOpenChat).toHaveBeenCalledTimes(1)
    expect(q("g1e-benchmarks-csv")).not.toBeNull()
  })

  describe("lane B12 a CSV into a benchmark from this screen (ADR-112 BM3)", () => {
    const DRAFT = { draft_id: "d".repeat(32), name: "q4 checks", owner: "member@example.com", revision: 1,
      created_at: "2026-12-05T09:00:00Z", updated_at: "2026-12-05T09:00:00Z", benchmark_id: null, base_version: null,
      questions: [] }
    const ROWS = [{ row: 1, status: "added" as const, question_id: "csv-1", reason: null },
      { row: 2, status: "refused" as const, question_id: null, reason: "question: the cell is empty" }]

    async function upload(file = new File(["question\nWhat was revenue?\n"], "q4.csv", { type: "text/csv" })) {
      const input = q("g1e-benchmarks-csv-input") as HTMLInputElement
      Object.defineProperty(input, "files", { value: [file], configurable: true })
      await act(async () => { input.dispatchEvent(new Event("change", { bubbles: true })) })
      await flush()
    }

    beforeEach(() => {
      api.createQuestionSetDraft.mockResolvedValue(DRAFT)
      api.importQuestionSetDraftCsv.mockResolvedValue({ ...DRAFT, revision: 2, rows: ROWS, questions: [
        { id: "csv-1", question: "What was revenue?", expected_answer: null, expected_sources: [], expected_facts: [] },
      ] })
      api.saveQuestionSetDraft.mockResolvedValue({ benchmark_id: "q4_checks", version: 1,
        question_set_ref: "main.demo.benchmark_q4_checks__b1", skipped: 0 })
    })

    it("distinguishes importing, verifying a lost reply, and saving the reviewed version", async () => {
      let lose!: () => void
      let verify!: () => void
      let finish!: () => void
      api.importQuestionSetDraftCsv.mockImplementationOnce(() => new Promise((_, reject) => { lose = () => reject(new ApiError("Lost", 502)) }))
      api.readQuestionSetDraft.mockImplementationOnce(() => new Promise((resolve) => {
        verify = () => resolve({ ...DRAFT, revision: 2, questions: [{ id: "csv-1", question: "Sales?" }] })
      }))
      api.saveQuestionSetDraft.mockImplementationOnce(() => new Promise((resolve) => {
        finish = () => resolve({ benchmark_id: "sales", version: 1, skipped: 0, question_set_ref: "first" })
      }))
      const props = listProps()
      await act(async () => root.render(<BenchmarksScreen {...props} />))
      await flush()
      await click(q("g1e-benchmarks-upload-csv"))
      await upload()
      const panel = q("g1e-benchmarks-csv")!
      const pending = (text: string, id: string) => {
        const lines = [...panel.querySelectorAll('[role="status"]')].filter((s) => s.textContent?.includes(text))
        expect(lines).toHaveLength(1)
        expect(lines[0].closest(".sr-only,[hidden],[aria-busy=true]")).toBeNull()
        expect(q(`g1e-benchmarks-csv-${id}`)?.getAttribute("aria-busy")).toBe("true")
      }
      pending("Adding questions…", "pick")
      expect(panel.textContent).not.toContain("Saving benchmark…")
      await act(async () => lose())
      await click(q("g1e-benchmarks-csv-check"))
      pending("Checking draft…", "check")
      await act(async () => verify())
      const save = q("g1e-benchmarks-csv-save")!
      await act(async () => { save.click(); save.click() })
      pending("Saving benchmark…", "save")
      expect(panel.textContent).not.toContain("Adding questions…")
      expect(api.saveQuestionSetDraft).toHaveBeenCalledOnce()
      expect(props.onOpenBenchmark).not.toHaveBeenCalled()
      await act(async () => finish())
      expect(props.onOpenBenchmark).toHaveBeenCalledExactlyOnceWith("sales")
    })

    it("adds a file's rows to a draft of a new benchmark, reports each row as Chat does, and saves it", async () => {
      api.listBenchmarks.mockResolvedValue([])
      const props = listProps()
      await act(async () => root.render(<BenchmarksScreen {...props} />))
      await flush()
      await click(q("g1e-benchmarks-empty-csv"))
      expect(q("g1e-benchmarks-csv")?.textContent).toMatch(/selecting a file imports questions into a draft/i)
      const name = q("g1e-benchmarks-csv-name") as HTMLInputElement
      await act(async () => {
        Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!.call(name, "q4 checks")
        name.dispatchEvent(new Event("input", { bubbles: true }))
      })
      await upload()
      expect(api.createQuestionSetDraft).toHaveBeenCalledWith({ name: "q4 checks", benchmark_id: null })
      expect(api.importQuestionSetDraftCsv).toHaveBeenCalledWith(DRAFT.draft_id, 1, expect.any(File))
      const report = q("g1e-chat-csv-report")
      expect([report?.dataset.added, report?.dataset.refused]).toEqual(["1", "1"])
      expect(report?.textContent).toMatch(/Row 2: question: the cell is empty/)
      expect(report?.textContent).toContain("Row 1: What was revenue?")
      expect(report?.textContent).toContain("q4 checks")
      expect(api.saveQuestionSetDraft).not.toHaveBeenCalled()
      expect((q("g1e-benchmarks-csv-target") as HTMLSelectElement).disabled).toBe(true)
      expect((q("g1e-benchmarks-csv-pick") as HTMLButtonElement).disabled).toBe(true)
      await click(q("g1e-benchmarks-csv-save"))
      // The typed name goes with the save, which names the new benchmark.
      expect(api.saveQuestionSetDraft).toHaveBeenCalledWith(DRAFT.draft_id, { revision: 2, name: "q4 checks" })
      expect(props.onOpenBenchmark).toHaveBeenCalledWith("q4_checks")
    })

    it("adds into a chosen authored benchmark, never a generated one", async () => {
      await act(async () => root.render(<BenchmarksScreen {...listProps()} />))
      await flush()
      await click(q("g1e-benchmarks-upload-csv"))
      const target = q("g1e-benchmarks-csv-target") as HTMLSelectElement
      expect([...target.options].map((o) => o.value)).toEqual(["", "finance_checks"])
      await act(async () => {
        target.value = "finance_checks"
        target.dispatchEvent(new Event("change", { bubbles: true }))
      })
      await upload()
      expect(api.createQuestionSetDraft).toHaveBeenCalledWith({ name: "finance checks", benchmark_id: "finance_checks" })
      await click(q("g1e-benchmarks-csv-save"))
      expect(api.saveQuestionSetDraft).toHaveBeenCalledWith(DRAFT.draft_id, { revision: 2 })  // its name is its own
    })

    it("8G never turns a stale selected destination into a new benchmark", async () => {
      const { CsvImport } = await import("./CsvImport")
      const props = { onSaved: vi.fn(), onClose: vi.fn() }
      await act(async () => root.render(<CsvImport {...props} benchmarks={[AUTHORED]} />))
      const target = q("g1e-benchmarks-csv-target") as HTMLSelectElement
      await act(async () => {
        target.value = AUTHORED.benchmark_id
        target.dispatchEvent(new Event("change", { bubbles: true }))
      })
      await act(async () => root.render(<CsvImport {...props} benchmarks={[GENERATED]} />))
      expect(host.querySelector("[role=alert]")?.textContent).toMatch(/no longer available/i)
      await upload()
      expect(api.createQuestionSetDraft).not.toHaveBeenCalled()
      expect(api.importQuestionSetDraftCsv).not.toHaveBeenCalled()
    })

    it("8G checks the opened draft after a lost reply without repeating or assuming the import", async () => {
      api.importQuestionSetDraftCsv.mockRejectedValueOnce(new ApiError("Lost reply", 502))
      api.readQuestionSetDraft.mockResolvedValueOnce({ ...DRAFT, revision: 2, questions: [
        { id: "csv-1", question: "What was revenue?" },
      ] })
      await act(async () => root.render(<BenchmarksScreen {...listProps()} />))
      await flush()
      await click(q("g1e-benchmarks-upload-csv"))
      await upload()
      expect(q("g1e-chat-csv-report")?.textContent).toMatch(/couldn't confirm/i)
      expect((q("g1e-benchmarks-csv-pick") as HTMLButtonElement).disabled).toBe(true)
      await click(q("g1e-benchmarks-csv-check"))
      expect(api.readQuestionSetDraft).toHaveBeenCalledWith(DRAFT.draft_id)
      expect(q("g1e-benchmarks-csv")?.textContent).toContain("What was revenue?")
      expect(q("g1e-chat-csv-report")?.dataset.added).toBeUndefined()
      expect(api.importQuestionSetDraftCsv).toHaveBeenCalledOnce()
      expect(api.saveQuestionSetDraft).not.toHaveBeenCalled()
    })

    it("8G keeps the import and its review available if saving the version fails", async () => {
      api.saveQuestionSetDraft.mockRejectedValueOnce(new ApiError("Stale version", 409))
      await act(async () => root.render(<BenchmarksScreen {...listProps()} />))
      await flush()
      await click(q("g1e-benchmarks-upload-csv"))
      await upload()
      await click(q("g1e-benchmarks-csv-save"))
      expect(q("g1e-chat-csv-report")?.textContent).toContain("Row 1: What was revenue?")
      expect(q("g1e-benchmarks-csv")?.querySelector("[role=alert]")?.textContent).toMatch(/changed/i)
      expect(api.importQuestionSetDraftCsv).toHaveBeenCalledOnce()
      expect(api.saveQuestionSetDraft).toHaveBeenCalledOnce()
    })

    it("says the route's own words for a file it refuses and reuses the opened draft for a corrected file", async () => {
      api.listBenchmarks.mockResolvedValue([])
      api.importQuestionSetDraftCsv.mockRejectedValueOnce(new ApiError("The file has no question column.", 422))
      await act(async () => root.render(<BenchmarksScreen {...listProps()} />))
      await flush()
      await click(q("g1e-benchmarks-empty-csv"))
      await upload()
      expect(q("g1e-chat-csv-report")?.textContent).toBe("The file has no question column.")
      expect(q("g1e-benchmarks-csv-save")).toBeNull()
      await upload(new File(["question\nWhat was revenue?"], "corrected.csv"))
      expect(api.createQuestionSetDraft).toHaveBeenCalledOnce()
      expect(api.importQuestionSetDraftCsv).toHaveBeenCalledTimes(2)
      expect(api.saveQuestionSetDraft).not.toHaveBeenCalled()
    })

    it("lane Q21: caps the new benchmark's name at the drafts' name bound", async () => {
      api.listBenchmarks.mockResolvedValue([])
      await act(async () => root.render(<BenchmarksScreen {...listProps()} />))
      await flush()
      await click(q("g1e-benchmarks-empty-csv"))
      expect((q("g1e-benchmarks-csv-name") as HTMLInputElement).maxLength).toBe(BENCHMARK_NAME_MAX_CHARS)
    })
  })

  it("shows an upstream failure with the shared component, and any other failure with a retry", async () => {
    api.listBenchmarks.mockRejectedValueOnce(new ApiError("Listing the benchmarks failed: RuntimeError", 502))
    await act(async () => root.render(<BenchmarksScreen {...listProps()} />))
    await flush()
    expect(q("g1e-benchmarks-upstream")).not.toBeNull()
    await act(async () => root.unmount())
    root = createRoot(host)
    api.listBenchmarks.mockRejectedValueOnce(new ApiError("Nope", 500))
    await act(async () => root.render(<BenchmarksScreen {...listProps()} />))
    await flush()
    expect(q("g1e-benchmarks-error")).not.toBeNull()
    await click(q("g1e-benchmarks-error")?.querySelector("button"))
    expect(qa("g1e-benchmarks-row")).toHaveLength(2)
  })

  it("has its own route, and an authored benchmark's view has one", () => {
    const here = "https://app.example.com/"
    // BH-1 phase 1: the list is Home, so its old link opens Home; a benchmark's page has a tab.
    expect(parseAppRoute("?view=genie-one-eval&benchmarks=1")).toEqual({ view: "genie-one-eval" })
    expect(parseAppRoute(new URL(buildAppRouteUrl({ view: "genie-one-eval", benchmarkId: "finance_checks" }, here), here).search))
      .toEqual({ view: "genie-one-eval", benchmarkId: "finance_checks", benchmarkTab: "overview" })
    // and a version of it, as Chat opens it.
    const at = { view: "genie-one-eval" as const, benchmarkId: "finance_checks", benchmarkTab: "questions" as const, benchmarkVersion: 2 }
    expect(parseAppRoute(new URL(buildAppRouteUrl(at, here), here).search)).toEqual(at)
  })

  it("lane B15 opens an authored benchmark's view at the version it was asked for", async () => {
    await act(async () => root.render(<BenchmarkView access={ACCESS} benchmarkId="finance_checks" version={1}
      onForbidden={vi.fn()} onOpenRun={vi.fn()} onOpenSetup={vi.fn()} />))
    await flush()
    expect(api.listBenchmarkVersionItems).toHaveBeenLastCalledWith("finance_checks", 1)
  })
})

describe("lane B7 a generated benchmark's view is the scope page's Benchmark view, without its scope context", () => {
  const GEN_REF = (n: number) => `main.demo.benchmark_finance_revenue__b${n}`
  const genVersion = (n: number): BenchmarkVersionEntry => ({ benchmark_id: "finance_revenue", version: n, dataset_ref: GEN_REF(n), item_count: 24, created_at: null })
  const scopeVersion = (n: number): BenchmarkVersionInfo => ({ scope_id: "finance-revenue", benchmark_version: n, scope_version: 1, plan_version: 1,
    generate_run_id: null, dataset_ref: GEN_REF(n), item_count: 2, created_at: "2026-11-05T09:52:00Z", summary: null })
  const CORRECTION = { expected_answer: "1,204 orders shipped.", expected_facts: [], expected_sources: null, corrected_by: "owner@example.com", corrected_at: "2026-12-04T09:00:00Z" }
  const genItem = (id: string, over: Partial<BenchmarkItem> = {}): BenchmarkItem => ({
    item_id: id, scope_id: "finance-revenue", scope_version: 1, benchmark_version: 3, question: `Question ${id}?`, restatement: `Means ${id}`,
    item_kind: "keyed", expect: "answer", turns: [], personas: {}, golden_route: null, key_strength: "governed",
    provenance: { schema_version: 1, origin: "generated", source: null }, pattern_id: "revenue.net:lookup",
    qualification: { state: "qualified", reasons: [] } as unknown as BenchmarkItem["qualification"], holdout: false, review: "auto_qualified", retired_reason: null, ...over,
  }) as BenchmarkItem
  let groundTruth: Record<string, ReturnType<typeof vi.fn>>
  let gtDraft: Draft

  beforeEach(() => {
    api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: { scope_id: "finance-revenue", version: 1, readiness: null } })
    api.listGenieOneEvalScopeBenchmarks.mockResolvedValue({ built: true, data: [scopeVersion(3)] })
    api.listGenieOneEvalBenchmarkItems.mockResolvedValue({ built: true, data: [
      genItem("g-0000000000000001", { correction: CORRECTION }), genItem("g-0000000000000002")] })
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: { scope_id: "finance-revenue", benchmark_version: 3, patterns: [] } })
    api.listGenieOneEvalImportedQuestions.mockResolvedValue({ built: false })
    api.getGenieOneEvalLatestGenerateRun.mockRejectedValue(new ApiError("No generate run", 404))
    api.getGenieOneEvalScopeAccess.mockResolvedValue({ built: false })
    api.getGenieOneEvalScopeEstimate.mockResolvedValue({ built: true, data: { repeats: 3 } })
    const draft = {
      draft_id: "d-gen", name: "finance-revenue", owner: "owner@example.com", revision: 1, created_at: "2026-12-04T09:00:00Z",
      updated_at: "2026-12-04T09:00:00Z", benchmark_id: "finance_revenue", base_version: 3,
      questions: [{ id: "g-0000000000000002", question: "Question g-0000000000000002?", expected_answer: null, expected_facts: [], expected_sources: [], origin: "generated" as const }],
    }
    gtDraft = draft
    groundTruth = {
      benchmarks: vi.fn(async () => [AUTHORED, GENERATED]),
      versions: vi.fn(async () => [genVersion(3)]),
      drafts: vi.fn(async () => []),
      // Pre-walk 4.5: a draft with an edit (revision 2), so Save is on; revision 1 is the untouched draft.
      read: vi.fn(async () => ({ ...draft, revision: 2 })),
      create: vi.fn(async () => draft),
      edit: vi.fn(async () => ({ ...draft, revision: 2 })),
      save: vi.fn(async () => ({ benchmark_id: "finance_revenue", version: 4, question_set_ref: GEN_REF(4), skipped: 0 })),
      startRun: vi.fn(),
    }
  })

  async function showGenerated(onOpenScopeBenchmark = vi.fn()) {
    await act(async () => root.render(<BenchmarkView access={ACCESS} benchmarkId="finance_revenue" onForbidden={vi.fn()}
      onOpenRun={vi.fn()} onOpenSetup={vi.fn()} onOpenScopeBenchmark={onOpenScopeBenchmark}
      groundTruthClient={groundTruth as unknown as GroundTruthClient} />))
    await flush()
    return onOpenScopeBenchmark
  }
  const openQuestion = (id: string) => click(host.querySelector<HTMLElement>(`[data-testid="g1e-bench-question-open"][data-item-id="${id}"]`))

  describe("G9: the effect of a correction before saving a generated benchmark", () => {
    beforeEach(() => {
      // The real calculation panel reads the user's theme.
      vi.stubGlobal("localStorage", { getItem: () => null, setItem: () => {}, removeItem: () => {} })
      vi.stubGlobal("matchMedia", () => ({ matches: false, addEventListener: () => {}, removeEventListener: () => {} }))
    })
    afterEach(() => { vi.unstubAllGlobals() })

    const id = `g-${String(2).padStart(16, "0")}`
    const route = { kind: "metric_view", sql: "SELECT 4500000 AS sales", asset_refs: [{ kind: "metric_view", ref: "main.demo.sales" }],
      accepted_sources: [{ kind: "metric_view", ref: "main.demo.sales" }, { kind: "table", ref: "main.demo.orders" }] } as NonNullable<BenchmarkItem["golden_route"]>
    const followUp: Partial<BenchmarkItem> = { item_kind: "follow_up", golden_route: route,
      turns: [{ turn: 2, question: "What about last year?", restatement: "Prior year", golden_route: route }] }
    const effect = () => q("g1e-ws-gt-effect")?.textContent
    async function edit(over: Partial<BenchmarkItem>) {
      api.listGenieOneEvalBenchmarkItems.mockResolvedValue({ built: true, data: [genItem(id, over)] })
      await showGenerated()
      await openQuestion(id)
      expect(q("g1e-ws-gt-effect")).toBeNull()
      await click(q("g1e-bench-edit"))
      expect(api.listGenieOneEvalBenchmarkItems).toHaveBeenCalledTimes(1)
      expect(groundTruth.save).not.toHaveBeenCalled()
      expect(groundTruth.startRun).not.toHaveBeenCalled()
    }

    const net = { item_id: "g-abcd0000abcd0003", label: "Gross sales USD → Net sales USD · Sales · quarter eq 2026-Q1 · UTC" }
    const offered: DraftQuestion = { id, question: `Question ${id}?`, origin: "generated",
      expected_answer: null, expected_facts: [], expected_sources: [], calculation_options: [net] }
    const picker = () => q("g1e-ws-gt-calculation") as HTMLSelectElement | null
    const save = () => q("g1e-ws-gt-save") as HTMLButtonElement
    async function choose(value: string) {
      expect(picker()).not.toBeNull()
      await act(async () => {
        picker()!.value = value
        picker()!.dispatchEvent(new Event("change", { bubbles: true }))
      })
    }

    it("confirms one recurring calculation on an untouched draft with the existing Save, never an edit or run", async () => {
      groundTruth.read.mockResolvedValue({ ...gtDraft, questions: [offered] })
      await edit({ golden_route: route })
      expect(picker()).not.toBeNull()
      expect([...picker()!.options].map((o) => o.value)).toEqual(["", net.item_id])
      expect(picker()!.value).toBe("")
      expect(save().disabled).toBe(true)
      expect(effect()).toContain("The calculation still decides the score.")
      await choose(net.item_id)
      expect(effect()).toMatch(/current check.*version 3/i)
      expect(effect()).toContain(net.label)
      expect(effect()).toContain(offered.question)
      expect(effect()).toMatch(/version 4.*each run/i)
      expect(effect()).not.toMatch(/calculation still decides|SELECT/)
      expect(save().getAttribute("aria-describedby")).toBe(q("g1e-ws-gt-effect")!.id)
      expect(save().textContent).toMatch(/confirm.*version 4/i)
      expect(save().disabled).toBe(false)
      await choose("")
      expect(save().disabled).toBe(true)
      expect(groundTruth.save).not.toHaveBeenCalled()
      await choose(net.item_id)
      api.listGenieOneEvalScopeBenchmarks.mockResolvedValue({ built: true, data: [scopeVersion(4), scopeVersion(3)] })
      groundTruth.versions.mockResolvedValue([genVersion(4), genVersion(3)])
      await act(async () => { save().click(); save().click() })
      await flush()
      expect(groundTruth.save).toHaveBeenCalledExactlyOnceWith("d-gen", 1, undefined, { [id]: net.item_id })
      expect(groundTruth.edit).not.toHaveBeenCalled()
      expect(groundTruth.startRun).not.toHaveBeenCalled()
      expect(q("g1e-ws-gt-saved")?.textContent).toContain("version 4, curated")
      expect(picker()).toBeNull()
    })

    it.each([
      ["a hand-off", { key_strength: "routing" }],
      ["a held-out item", { holdout: true }],
      ["an unscored item", { key_strength: "draft" }],
      ["a follow-up", followUp],
      ["a persona", { item_kind: "persona" }],
      ["a different version", { benchmark_version: 2 }],
      ["a different scope", { scope_id: "other" }],
    ] as const)("never offers a calculation for %s, even with a stray option", async (_, over) => {
      groundTruth.read.mockResolvedValue({ ...gtDraft, questions: [offered] })
      await edit({ golden_route: route, ...over })
      expect(picker()).toBeNull()
      expect(q("g1e-ws-gt-editor")?.textContent).not.toContain(net.label)
      expect(save().disabled).toBe(true)
    })

    it("explains that saved facts won't replace the calculation, before saving", async () => {
      await edit({ golden_route: route, key_strength: "corroborated" })
      expect(picker()).toBeNull()
      await act(async () => {
        const facts = q("g1e-ws-gt-facts")!
        Object.getOwnPropertyDescriptor(HTMLTextAreaElement.prototype, "value")!.set!.call(facts, "Net sales: 4200000")
        facts.dispatchEvent(new Event("input", { bubbles: true }))
      })
      expect(effect()).toContain("The new version will save your expected facts. The calculation still decides the score.")
      expect(q("g1e-ws-gt-save")?.getAttribute("aria-describedby")).toBe(q("g1e-ws-gt-effect")!.id)
      expect(q("g1e-ws-gt-draft")?.textContent).toContain("Only changes you apply to the draft are saved.")
      expect(q("g1e-ws-gt-draft")?.textContent).toContain("Saving doesn't start a run or change earlier results.")
      expect(effect()).not.toMatch(/two AI|SELECT|AI compares/)
      expect(groundTruth.edit).not.toHaveBeenCalled()
    })

    it("keeps the source check separate and explains clearing all sources, without guessing from the first asset", async () => {
      const question: DraftQuestion = { ...gtDraft.questions[0], expected_sources: [
        { kind: "table_or_metric_view", ref: "main.demo.sales" }, { kind: "table_or_metric_view", ref: "main.demo.orders" },
      ] }
      const before = { ...gtDraft, revision: 2, questions: [question] }
      groundTruth = { ...groundTruth, ...editReplies(before, { ...question, expected_sources: [] }) }
      await edit({ golden_route: route, correction: { ...CORRECTION, expected_sources: null } })
      expect(qa("g1e-ws-gt-source-remove")).toHaveLength(2)
      expect(effect()).toContain("Each source we can check needs a match.")
      expect(effect()).toContain("Changing expected sources doesn't change the expected route.")
      await click(q("g1e-ws-gt-source-remove"))
      expect(effect()).toContain("The new version will save your expected sources.")
      expect(effect()).toContain("The sources you save are checked separately from the answer.")
      expect(effect()).not.toContain("Each source we can check needs a match.")
      expect(effect()).not.toContain("not just one")
      expect(effect()).not.toContain("An empty list")
      await click(q("g1e-ws-gt-source-remove"))
      expect(effect()).toContain("An empty list clears the expected sources.")
      expect(effect()).toContain("Changing expected sources doesn't change the expected route.")
      expect(effect()).toContain("The calculation still decides the score.")
      expect((q("g1e-ws-gt-save") as HTMLButtonElement).disabled).toBe(true)
      await click(q("g1e-ws-gt-apply"))
      expect(groundTruth.edit).toHaveBeenCalledExactlyOnceWith("d-gen", 2, [{ op: "edit", question_id: id,
        expected_answer: null, expected_facts: [], expected_sources: [] }])
      expect(groundTruth.read.mock.calls).toEqual([["d-gen"], ["d-gen"]])
      expect(groundTruth.read.mock.invocationCallOrder[1]).toBeGreaterThan(groundTruth.edit.mock.invocationCallOrder[0])
      expect(q("g1e-ws-gt-editor")?.textContent).toContain("revision 3.")
      expect(qa("g1e-ws-gt-source-remove")).toHaveLength(0)
      expect(effect()).toContain("An empty list clears the expected sources.")
      expect(groundTruth.save).not.toHaveBeenCalled()
      api.listGenieOneEvalScopeBenchmarks.mockResolvedValue({ built: true, data: [scopeVersion(4), scopeVersion(3)] })
      groundTruth.versions.mockResolvedValue([genVersion(4), genVersion(3)])
      await click(q("g1e-ws-gt-save"))
      expect(groundTruth.save).toHaveBeenCalledExactlyOnceWith("d-gen", 3, undefined)
      expect(q("g1e-ws-gt-saved")?.textContent).toContain("version 4, curated")
      expect(groundTruth.startRun).not.toHaveBeenCalled()
    })

    it("keeps Not scored ahead of both turns and a visible calculation", async () => {
      await edit({ ...followUp, key_strength: "draft" })
      expect(effect()).toContain("This question stays Not scored.")
      expect(effect()).not.toMatch(/calculation still decides|conversation counts once/i)
    })

    it("describes one conversation, even when the first question has a calculation", async () => {
      await edit(followUp)
      expect(effect()).toContain("The conversation counts once.")
      expect(effect()).toContain("Each turn keeps its own checks and expected sources.")
      expect(effect()).not.toContain("The calculation still decides")
    })

    it("preserves a hand-off check without promising headline accuracy", async () => {
      groundTruth.read.mockResolvedValue({ ...gtDraft, revision: 2, questions: [{ id, question: "Sales?", origin: "generated",
        expected_answer: "Sales were 4.2 million.", expected_facts: [], expected_sources: [{ kind: "agent", ref: "sales" }] }] })
      await edit({ key_strength: "routing", golden_route: { ...route, kind: "agent", sql: null } })
      expect(effect()).toContain("This stays a Hand-off check. It doesn't count toward headline accuracy.")
      expect(effect()).toContain("An AI judge compares the answer with your expected answer.")
      expect(effect()).toContain("The sources you save are checked separately from the answer.")
      expect(effect()).not.toContain("The calculation still decides")
    })

    it.each([
      ["no visible route", { golden_route: null }],
      ["a different scope", { golden_route: route, scope_id: "another-scope" }],
      ["a different version", { golden_route: route, benchmark_version: 2 }],
      ["an unknown level", { golden_route: route, key_strength: "future" as BenchmarkItem["key_strength"] }],
    ] as const)("uses conditional language for %s", async (_, over) => {
      await edit(over)
      expect(effect()).toContain("If a calculation decides the score")
      expect(effect()).not.toContain("The calculation still decides")
    })
  })

  it("shows its name, its questions with who corrected them and the version's runs, and none of the scope's actions", async () => {
    await showGenerated()
    expect(q("g1e-bench")?.textContent).toContain("finance-revenue")
    expect(api.listGenieOneEvalBenchmarkItems).toHaveBeenCalledWith("finance-revenue", 3)
    expect(qa("g1e-bench-question-corrected").map((c) => c.textContent)).toEqual([expect.stringContaining("owner@example.com")])
    expect(api.listGenieOneEvalRuns).toHaveBeenCalledWith(expect.any(Number), GEN_REF(3))
    expect(q("g1e-bench-version-runs")).not.toBeNull()
    expect(q("g1e-bench-generate")).toBeNull()
    expect(q("g1e-bench-regenerate")).toBeNull()
    expect(api.getGenieOneEvalLatestGenerateRun).not.toHaveBeenCalled()
  })

  it("edits an owner's item through the draft flow and says the save is curated", async () => {
    await showGenerated()
    await openQuestion("g-0000000000000002")
    await click(q("g1e-bench-edit"))
    expect(groundTruth.create).toHaveBeenCalledWith("finance-revenue", "finance_revenue")
    expect(q("g1e-ws-gt-editor")).not.toBeNull()
    api.listGenieOneEvalScopeBenchmarks.mockResolvedValue({ built: true, data: [scopeVersion(4), scopeVersion(3)] })
    groundTruth.versions.mockResolvedValue([genVersion(4), genVersion(3)])
    await click(q("g1e-ws-gt-save"))
    expect(groundTruth.save).toHaveBeenCalled()
    expect(q("g1e-ws-gt-saved")?.textContent).toMatch(/version 4, curated/)
    expect(api.listGenieOneEvalBenchmarkItems).toHaveBeenLastCalledWith("finance-revenue", 4)
  })

  it("pre-walk 4.12: the edit finds the scope's generated benchmark by its scope, never a rebuilt benchmark_id", async () => {
    const renamed = { ...GENERATED, benchmark_id: "syn_benchmark_key" }
    api.listBenchmarks.mockResolvedValue([AUTHORED, renamed])
    groundTruth.benchmarks.mockResolvedValue([AUTHORED, renamed])
    groundTruth.versions.mockResolvedValue([{ ...genVersion(3), benchmark_id: renamed.benchmark_id }])
    const renamedDraft = { ...gtDraft, benchmark_id: renamed.benchmark_id }
    groundTruth.create.mockResolvedValue(renamedDraft)
    groundTruth.read.mockResolvedValue(renamedDraft)
    await act(async () => root.render(<BenchmarkView access={ACCESS} benchmarkId="syn_benchmark_key" onForbidden={vi.fn()}
      onOpenRun={vi.fn()} onOpenSetup={vi.fn()} onOpenScopeBenchmark={vi.fn()}
      groundTruthClient={groundTruth as unknown as GroundTruthClient} />))
    await flush()
    await openQuestion("g-0000000000000002")
    expect(q("g1e-bench-edit")).not.toBeNull()
    await click(q("g1e-bench-edit"))
    expect(groundTruth.create).toHaveBeenCalledWith("finance-revenue", "syn_benchmark_key")
    expect(q("g1e-ws-gt-editor")?.dataset.draftId).toBe("d-gen")
  })

  it("pre-walk 4.5: Save is off while the draft holds no edit", async () => {
    groundTruth.read.mockResolvedValue({ ...gtDraft, revision: 1 })
    await showGenerated()
    await openQuestion("g-0000000000000002")
    await click(q("g1e-bench-edit"))
    expect((q("g1e-ws-gt-save") as HTMLButtonElement).disabled).toBe(true)
    await click(q("g1e-ws-gt-save"))
    expect(groundTruth.save).not.toHaveBeenCalled()
  })

  it("pre-walk 4.4: a refused curated save is said in the Benchmark's words, never 'Ask the chat'", async () => {
    const refusals: [ApiError, string][] = [
      [new ApiError("questions: no question's expected answer, facts or sources changed; nothing to save", 422), CURATED_NOTHING_CHANGED_TEXT],
      [new ApiError("questions[0].expected_facts: too many", 422), CURATED_SAVE_REFUSED_TEXT],
    ]
    for (const [refusal, words] of refusals) {
      groundTruth.save.mockRejectedValueOnce(refusal)
      await showGenerated()
      await openQuestion("g-0000000000000002")
      await click(q("g1e-bench-edit"))
      await click(q("g1e-ws-gt-save"))
      const shown = q("g1e-ws-gt-draft")?.textContent ?? ""
      expect(shown).toContain(words)
      expect(shown).not.toMatch(/chat/i)
      expect(shown).not.toContain("too many")
      await act(async () => root.render(<></>))
    }
  })

  it("B1 an older version is read only: no Edit, and it says editing starts from the newest version (pre-walk review 2)", async () => {
    api.listGenieOneEvalScopeBenchmarks.mockResolvedValue({ built: true, data: [scopeVersion(4), scopeVersion(3)] })
    groundTruth.versions.mockResolvedValue([genVersion(4), genVersion(3)])
    await showGenerated()
    const picker = q("g1e-bench-version") as HTMLSelectElement
    await act(async () => {
      Object.getOwnPropertyDescriptor(HTMLSelectElement.prototype, "value")!.set!.call(picker, "3")
      picker.dispatchEvent(new Event("change", { bubbles: true }))
    })
    await flush()
    await openQuestion("g-0000000000000002")
    expect(q("g1e-bench-edit")).toBeNull()
    expect(q("g1e-bench-edit-newest")?.textContent).toBe("v3 is read only. Edit the ground truth on the newest version, v4.")
    expect(q("g1e-ws-gt-effect")).toBeNull()
    expect(groundTruth.create).not.toHaveBeenCalled()
  })

  it("pre-walk review 2 B9: someone who isn't an owner is told before any press, with the way to the scope's Benchmark", async () => {
    api.listGenieOneEvalBenchmarkItems.mockResolvedValue({ built: true, keysHidden: true, data: [genItem("g-0000000000000002")] })
    const onOpenScopeBenchmark = await showGenerated()
    await openQuestion("g-0000000000000002")
    expect(q("g1e-bench-edit")).toBeNull()
    expect(q("g1e-ws-gt-effect")).toBeNull()
    expect(q("g1e-bench-not-owner")?.textContent).toBe(NOT_OWNER_TEXT)
    expect(groundTruth.create).not.toHaveBeenCalled()
    await click(q("g1e-bench-open-scope"))
    expect(onOpenScopeBenchmark).toHaveBeenCalledWith("finance-revenue")
  })

  it("tells anyone else why they can't edit, with the way to the scope's Benchmark", async () => {
    groundTruth.create.mockRejectedValue(new ApiError("Only an owner of this benchmark's scope can edit it", 403))
    const onOpenScopeBenchmark = await showGenerated()
    await openQuestion("g-0000000000000002")
    await click(q("g1e-bench-edit"))
    expect(q("g1e-bench-ground-truth")?.textContent).toContain(NOT_OWNER_TEXT)
    await click(q("g1e-bench-open-scope"))
    expect(onOpenScopeBenchmark).toHaveBeenCalledWith("finance-revenue")
  })
})

describe("lane B5 an authored benchmark's view", () => {
  async function show(onOpenRun = vi.fn()) {
    await act(async () => root.render(<BenchmarkView access={ACCESS} benchmarkId="finance_checks" onForbidden={vi.fn()} onOpenRun={onOpenRun} onOpenSetup={vi.fn()} />))
    await flush()
    return onOpenRun
  }

  it("B1 Edit shows on the newest version only; an older one says editing starts from the newest (pre-walk review 2)", async () => {
    const draft = { draft_id: "d-a", name: "Finance checks", owner: "me@example.com", revision: 1, created_at: "2026-12-04T09:00:00Z",
      updated_at: "2026-12-04T09:00:00Z", benchmark_id: "finance_checks", base_version: 2, questions: [] }
    const client = {
      benchmarks: vi.fn(async () => [AUTHORED, GENERATED]), versions: vi.fn(async () => [version(2), version(1)]), drafts: vi.fn(async () => []),
      read: vi.fn(async () => draft), create: vi.fn(async () => draft), edit: vi.fn(async () => draft), save: vi.fn(), startRun: vi.fn(),
    }
    await act(async () => root.render(<BenchmarkView access={ACCESS} benchmarkId="finance_checks" onForbidden={vi.fn()} onOpenRun={vi.fn()}
      onOpenSetup={vi.fn()} groundTruthClient={client as unknown as GroundTruthClient} />))
    await flush()
    expect(qa("g1e-authored-edit").length).toBeGreaterThan(0)
    expect(q("g1e-authored-edit-newest")).toBeNull()
    await click(qa("g1e-authored-version").find((b) => b.textContent === "Version 1"))
    expect(qa("g1e-authored-edit")).toHaveLength(0)
    expect(q("g1e-authored-edit-newest")?.textContent).toBe("Version 1 is read only. Edit the ground truth on the newest version, Version 2.")
  })

  it("shows each question's ground truth, origin and grader", async () => {
    await show()
    const [first, second, third] = qa("g1e-authored-item")
    expect(first.querySelector('[data-testid="g1e-authored-answer"]')?.textContent).toContain("3.9 million dollars")
    expect(first.querySelector('[data-testid="g1e-authored-facts"]')?.textContent).toContain("net revenue was 3.9 million")
    expect(first.querySelector('[data-testid="g1e-authored-sources"]')?.textContent).toContain("main.finance.revenue")
    // Lane Q26i (the one origin map's words, the Benchmark screen's too.
    expect(second.querySelector('[data-testid="g1e-authored-origin"]')?.textContent).toBe("CSV import")
    expect(qa("g1e-authored-graded").map((c) => c.textContent)).toEqual([GRADED_BY_YOU_TEXT, GRADED_BY_ANOTHER_TEXT, NOT_GRADED_TEXT])
    expect(third).toBeDefined()
  })

  it("keeps the question prominent and opens only a current single Chat question, even beside a long answer", async () => {
    const onOpenChat = vi.fn()
    const long = "The year includes all completed trips. ".repeat(40)
    api.listBenchmarkVersionItems.mockResolvedValue([
      item("q1", { expected_answer: long }), item("q2", { expected_answer: null, expected_facts: [] }),
      item("upload", { origin: "csv" }), item("thread", { turns: [
        { turn: 1, question: "Where?", expected_answer: "Here", expected_facts: [], expected_sources: [] },
      ] }),
    ])
    const drafts = vi.fn(async () => [
      { draft_id: "old", benchmark_id: "finance_checks", base_version: 1, revision: 7, revision_saved: false },
      { draft_id: "same", benchmark_id: "finance_checks", base_version: 2, revision: 5, revision_saved: false },
    ])
    const client = { benchmarks: api.listBenchmarks, versions: api.listBenchmarkVersions, drafts } as unknown as GroundTruthClient
    await act(async () => root.render(<BenchmarkView access={ACCESS} benchmarkId="finance_checks" onForbidden={vi.fn()} onOpenRun={vi.fn()}
      onOpenSetup={vi.fn()} groundTruthClient={client} onOpenChat={onOpenChat} />))
    await flush()
    expect(q("g1e-authored-question")?.textContent).toContain("Question q1?")
    expect(q("g1e-authored-answer-full")?.textContent).toContain("all completed trips")
    expect(q("g1e-authored-pending")?.textContent).toContain("not in version 2")
    expect(qa("g1e-authored-chat")).toHaveLength(2)
    expect(qa("g1e-authored-item")[1].textContent).toContain("No expected answer")
    expect(qa("g1e-authored-chat")[1].getAttribute("aria-label")).toBe("Ask again in Chat: Question q2?")
    await click(qa("g1e-authored-chat")[1])
    expect(onOpenChat).toHaveBeenCalledWith(expect.objectContaining({
      benchmarkId: "finance_checks", version: 2, question: { id: "q2", text: "Question q2?" },
    }))
    await click(qa("g1e-authored-version")[1])
    expect(q("g1e-authored-chat")).toBeNull()
    expect(q("g1e-authored-pending")).toBeNull()
  })

  it("W10 an expected answer in Markdown reads as plain words in the table, and rendered in full when opened", async () => {
    const md = "## Revenue\n\n**3.9 million** dollars. Query Result\n\n| Region | Total |\n| --- | --- |\n| North | 2.1 |"
    api.listBenchmarkVersionItems.mockResolvedValue([item("q-1", { expected_answer: md }), item("c-1", {
      expected_answer: null, expected_facts: [], expected_sources: [],
      turns: [{ turn: 1, question: "Busiest route?", expected_answer: "## Route\n\n**JFK** to LAX.", expected_facts: [], expected_sources: [] }],
    })])
    await show()
    const [single, conversation] = qa("g1e-authored-item")
    const preview = single.querySelector('[data-testid="g1e-authored-answer-preview"]')!
    expect(preview.textContent).toBe("Revenue · 3.9 million dollars. · Region, Total · North, 2.1")
    expect(single.querySelector('[data-testid="g1e-authored-answer"]')!.textContent).not.toMatch(/##|\*\*|\| ---|Query Result/)
    const full = single.querySelector('[data-testid="g1e-authored-answer-full"]')!
    expect(full.querySelector("strong")?.textContent).toBe("3.9 million")
    expect(full.querySelector("table")).not.toBeNull()
    // A turn's expected answer follows the same rule.
    const turn = conversation.querySelector('[data-testid="g1e-authored-turn"]')!
    expect(turn.querySelector('[data-testid="g1e-authored-answer-preview"]')?.textContent).toBe("Route · JFK to LAX.")
    expect(turn.querySelector('[data-testid="g1e-authored-answer-full"] strong')?.textContent).toBe("JFK")
  })

  it("W10 a plain expected answer shows as it is, with nothing to open", async () => {
    api.listBenchmarkVersionItems.mockResolvedValue([item("q-1")])
    await show()
    const first = qa("g1e-authored-item")[0]
    expect(first.querySelector('[data-testid="g1e-authored-answer-preview"]')?.textContent).toBe("3.9 million dollars")
    expect(first.querySelector('[data-testid="g1e-authored-answer-full"]')).toBeNull()
  })

  it("lane Q17 a question graded Wrong and saved with facts reads Wrong, graded by you, as Chat says it", async () => {
    api.listBenchmarkVersionItems.mockImplementation(async () => [
      item("q-1", { saved_grade: { verdict: "wrong", graded_by_you: true } }),
      item("q-2", { saved_grade: { verdict: "wrong", graded_by_you: false } }),
      item("q-3", { graded_by: "42", graded_by_you: true, saved_grade: { verdict: "right", graded_by_you: true } }),
    ])
    await show()
    const graded = qa("g1e-authored-graded").map((c) => c.textContent)
    expect(graded[0]).toBe(WRONG_GRADED_BY_YOU_TEXT)
    expect(graded[1]).toMatch(/^Wrong/)
    expect(graded[1]).not.toBe(WRONG_GRADED_BY_YOU_TEXT)
    expect(graded[2]).toBe(GRADED_BY_YOU_TEXT)
  })

  it("adr113_screen a conversation reads as one question with its numbered turns and their ground truth", async () => {
    api.listBenchmarkVersionItems.mockResolvedValue([item("c-1", {
      question: "Busiest route?", expected_answer: null, expected_facts: [], expected_sources: [], goal: "Find the busiest route's load",
      turns: [
        { turn: 1, question: "Busiest route?", expected_answer: "JFK to LAX.", expected_facts: [], expected_sources: [] },
        { turn: 2, question: "And its load?", expected_answer: null, expected_facts: ["\"91%\""],
          expected_sources: [{ kind: "table_or_metric_view", ref: "main.air.routes" }] },
      ] }), item("q-2")])
    await show()
    const [conversation, single] = qa("g1e-authored-item")
    const turns = [...conversation.querySelectorAll('[data-testid="g1e-authored-turn"]')]
    expect(turns.map((t) => t.getAttribute("data-turn"))).toEqual(["1", "2"])
    expect(turns[0].textContent).toContain("Busiest route?")
    expect(turns[0].querySelector('[data-testid="g1e-authored-answer"]')?.textContent).toContain("JFK to LAX.")
    expect(turns[1].textContent).toContain("And its load?")
    expect(turns[1].querySelector('[data-testid="g1e-authored-facts"]')?.textContent).toContain("91%")
    expect(turns[1].querySelector('[data-testid="g1e-authored-sources"]')?.textContent).toContain("main.air.routes")
    expect(conversation.querySelector('[data-testid="g1e-authored-goal"]')?.textContent).toContain("Find the busiest route's load")
    expect(single.querySelector('[data-testid="g1e-authored-turn"]')).toBeNull()
  })

  it("names each expected source by its name, falling back to its ref (lane B7a)", async () => {
    const AGENT = "00000000000040008000000000000a01"
    api.listBenchmarkVersionItems.mockResolvedValue([item("q-1", { expected_sources: [
      { kind: "agent", ref: AGENT, name: "Finance agent" }, { kind: "table_or_metric_view", ref: "main.finance.revenue" }] })])
    await show()
    const cell = q("g1e-authored-sources")?.textContent ?? ""
    expect(cell).toContain("Finance agent")
    expect(cell).not.toContain(AGENT)
    expect(cell).toContain("main.finance.revenue")
  })

  it("lists the chosen version's runs with the runs table, each opening its run", async () => {
    api.listGenieOneEvalRuns.mockResolvedValue([runSummary({ run_id: RUN, question_set_ref: ref(2), status: "succeeded" })])
    const onOpenRun = await show()
    expect(api.listGenieOneEvalRuns).toHaveBeenCalledWith(expect.any(Number), ref(2))
    expect(qa("g1e-runs-row").map((r) => r.dataset.runId)).toEqual([RUN])
    await click(qa("g1e-runs-row")[0].querySelector("button"))
    expect(onOpenRun).toHaveBeenCalledWith(RUN)
    await click(qa("g1e-authored-version").find((b) => b.getAttribute("aria-pressed") === "false"))
    expect(api.listGenieOneEvalRuns).toHaveBeenLastCalledWith(expect.any(Number), ref(1))
  })

  it("keeps an authored run disabled when its group cannot be confirmed", async () => {
    api.getAskingGroupChoice.mockRejectedValueOnce(new Error("group unavailable"))
    await show()
    expect(q("g1e-asking-group-line-words")?.textContent).toContain("couldn’t confirm")
    const start = q("g1e-authored-run") as HTMLButtonElement
    expect(start.disabled).toBe(true)
    await click(start)
    expect(api.startGenieOneEvalRun).not.toHaveBeenCalled()
  })

  it("runs the chosen version's dataset, and shows a going run's progress", async () => {
    const onOpenRun = await show()
    expect(api.getAskingGroupChoice).toHaveBeenCalledWith(ref(2))
    expect(q("g1e-asking-group-line-words")?.textContent).toContain("Finance readers")
    await click(q("g1e-authored-run"))
    expect(api.startGenieOneEvalRun).toHaveBeenCalledExactlyOnceWith({
      question_set_ref: ref(2), clear_history: true, asking_group: "Finance readers",
    })
    expect(onOpenRun).toHaveBeenCalledWith(STARTED_RUN)
    await act(async () => root.unmount())
    root = createRoot(host)
    api.listGenieOneEvalRuns.mockResolvedValue([runSummary({ run_id: RUN, question_set_ref: ref(2), status: "running" })])
    await show()
    expect(q("g1e-authored-running")).not.toBeNull()
  })
})

describe("pre-walk review 2 (lane Q26f): an authored benchmark's view", () => {
  const draft = { draft_id: "d-a", name: "Finance checks", owner: "me@example.com", revision: 2, created_at: "2026-12-04T09:00:00Z",
    updated_at: "2026-12-04T09:00:00Z", benchmark_id: "finance_checks", base_version: 2,
    questions: [{ id: "q-1", question: "Question q-1?", expected_answer: null, expected_facts: [], expected_sources: [], origin: "chat" as const }] }
  const client = (over: Record<string, unknown> = {}) => ({
    benchmarks: vi.fn(async () => [AUTHORED, GENERATED]), versions: vi.fn(async () => [version(2), version(1)]), drafts: vi.fn(async () => []),
    read: vi.fn(async () => draft), create: vi.fn(async () => draft), edit: vi.fn(async () => draft),
    save: vi.fn(async () => ({ benchmark_id: "finance_checks", version: 3, question_set_ref: ref(3), skipped: 0 })), startRun: vi.fn(), ...over,
  })
  async function show(c = client(), onOpenChat?: () => void) {
    await act(async () => root.render(<BenchmarkView access={ACCESS} benchmarkId="finance_checks" onForbidden={vi.fn()} onOpenRun={vi.fn()}
      onOpenSetup={vi.fn()} groundTruthClient={c as unknown as GroundTruthClient} onOpenChat={onOpenChat} />))
    await flush()
  }

  it("offers Ask again in Chat on the latest version after an editor save, never during an edit", async () => {
    const onOpenChat = vi.fn()
    const c = client(editReplies(draft, { ...draft.questions[0], expected_answer: "42" }))
    await show(c, onOpenChat)
    expect(q("g1e-authored-chat")).not.toBeNull()
    await click(q("g1e-authored-edit"))
    expect(q("g1e-authored-chat")).toBeNull()
    const input = q("g1e-ws-gt-answer") as HTMLTextAreaElement
    await act(async () => {
      Object.getOwnPropertyDescriptor(HTMLTextAreaElement.prototype, "value")!.set!.call(input, "42")
      input.dispatchEvent(new Event("input", { bubbles: true }))
    })
    await click(q("g1e-ws-gt-apply"))
    const latest = [version(3), version(2), version(1)]
    api.listBenchmarkVersions.mockResolvedValue(latest)
    c.versions.mockResolvedValue(latest)
    await click(q("g1e-ws-gt-save"))
    expect(c.save).toHaveBeenCalledOnce()
    await click(qa("g1e-authored-version").find((b) => b.textContent === "Version 3"))
    await click(q("g1e-authored-chat"))
    expect(onOpenChat).toHaveBeenCalledWith(expect.objectContaining({ version: 3 }))
  })

  it("CV1 G: a conversation's turns are edited on the Questions tab through the same editor, and the edit names its turn", async () => {
    const turns = [
      { turn: 1, question: "Busiest route?", expected_answer: "JFK to LAX.", expected_facts: [], expected_sources: [] },
      { turn: 2, question: "And its load?", expected_answer: "91%.", expected_facts: [], expected_sources: [] },
    ]
    api.listBenchmarkVersionItems.mockResolvedValue([item("c-1", { question: "Busiest route?", expected_answer: null, expected_facts: [],
      expected_sources: [], turns })])
    const question = { ...draft.questions[0], id: "c-1", question: turns[0].question, turns }
    const c = client(editReplies({ ...draft, questions: [question] },
      { ...question, turns: [turns[0], { ...turns[1], expected_answer: "92%." }] }))
    await show(c)
    expect(qa("g1e-authored-edit")).toHaveLength(1)
    await click(qa("g1e-authored-edit")[0])
    expect(q("g1e-ws-gt-turns")).not.toBeNull()
    await click(q("g1e-ws-gt-turn-2"))
    const answer = q("g1e-ws-gt-answer") as HTMLTextAreaElement
    expect(answer.value).toBe("91%.")
    await act(async () => {
      Object.getOwnPropertyDescriptor(HTMLTextAreaElement.prototype, "value")!.set!.call(answer, "92%.")
      answer.dispatchEvent(new Event("input", { bubbles: true }))
    })
    await click(q("g1e-ws-gt-apply"))
    expect(c.edit).toHaveBeenCalledExactlyOnceWith("d-a", 2, [{ op: "edit", question_id: "c-1", turn: 2,
      expected_answer: "92%.", expected_facts: [], expected_sources: [] }])
    expect(c.read.mock.calls).toEqual([["d-a"], ["d-a"]])
    expect(c.read.mock.invocationCallOrder[1]).toBeGreaterThan(c.edit.mock.invocationCallOrder[0])
    expect(q("g1e-ws-gt-editor")?.textContent).toContain("revision 3.")
    expect((q("g1e-ws-gt-answer") as HTMLTextAreaElement).value).toBe("92%.")
    await click(q("g1e-ws-gt-turn-1"))
    expect((q("g1e-ws-gt-answer") as HTMLTextAreaElement).value).toBe("JFK to LAX.")
    expect(c.save).not.toHaveBeenCalled()
    await click(q("g1e-ws-gt-save"))
    expect(c.save).toHaveBeenCalledExactlyOnceWith("d-a", 3, undefined)
  })

  it("B19 the CSV help names every column the import reads, and the sources' and tools' formats", async () => {
    await act(async () => root.render(<BenchmarksScreen {...listProps()} />))
    await flush()
    await click(q("g1e-benchmarks-upload-csv"))
    const help = q("g1e-benchmarks-csv")?.textContent ?? ""
    for (const words of ["question", "expected_answer", "expected_sources", "expected_tools", "kind:ref", "kind:name"]) expect(help).toContain(words)
  })

  it("B10 when editing is off, the view says why instead of dropping the Edit column silently", async () => {
    await show(client({ benchmarks: vi.fn(async () => { throw new Error("down") }) }))
    expect(qa("g1e-authored-edit")).toHaveLength(0)
    expect(q("g1e-authored-editing-off")?.textContent).toBe(EDITING_OFF_TEXT.unreadable)
  })

  it("B13 a version with no questions says so, and Run is off", async () => {
    api.listBenchmarkVersionItems.mockResolvedValue([])
    await show()
    expect(q("g1e-authored-no-questions")?.textContent).toBe(NO_QUESTIONS_TEXT)
    expect((q("g1e-authored-run") as HTMLButtonElement | null)?.disabled ?? true).toBe(true)
  })

  it("B14 a version's runs cut at the read's limit say so", async () => {
    api.listGenieOneEvalRuns.mockResolvedValue(Array.from({ length: RUNS_LIMIT }, (_, i) =>
      runSummary({ run_id: `00000000-0000-4000-8000-${String(i).padStart(12, "0")}`, question_set_ref: ref(2) })))
    await show()
    expect(q("g1e-authored-runs-capped")?.textContent).toBe(runsCappedText(RUNS_LIMIT))
  })

  it("B15 a save re-reads the versions quietly: the view stays, never a skeleton", async () => {
    await show()
    await click(qa("g1e-authored-edit")[0])
    api.listBenchmarkVersions.mockReturnValue(new Promise(() => {}))  // the re-read after the save never answers
    await click(q("g1e-ws-gt-save"))
    expect(q("g1e-authored")?.dataset.state).toBe("ready")
    expect(qa("g1e-authored-item").length).toBeGreaterThan(0)
  })
})
