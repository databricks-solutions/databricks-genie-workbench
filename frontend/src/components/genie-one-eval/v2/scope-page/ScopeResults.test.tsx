// @vitest-environment jsdom
/**
 * The scope page's Overview and Runs tabs over the scope's runs (GET /runs?scope_id, api 1.73),
 * with the question set page's components, and Run benchmark in the header. Parity with the prototype's frames
 * `03-overview` and `12-runs`: one test per element the frame shows that these components can show.
 * Hand-written, synthetic data.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { GenieOneEvalAccess } from "@/hooks/useGenieOneEvalAccess"
import { ApiError } from "@/lib/api"
import type { BenchmarkVersionInfo, ChangeSummary, LevelScorecard, RunHeadline, RunSummary } from "@/types"
import { CONFIG_EXAMPLE, RECOMMENDATIONS_EXAMPLE, SCORECARD_EXAMPLE, runSummary } from "../../fixtures"
import { RESOLUTION_EXAMPLE, SCOPE_EXAMPLE } from "../../fixtures-m3"
import { findings, primaries, screenText } from "../quality-rules"
import { displayProblems } from "@/lib/genie-one-eval-display"

const api = vi.hoisted(() => ({
  getAskingGroupChoice: vi.fn(),
  checkGenieOneEvalGroup: vi.fn(),
  listBenchmarks: vi.fn(),
  listGenieOneEvalScopes: vi.fn(),
  listGenieOneEvalRuns: vi.fn(),
  listGenieOneEvalScopeBenchmarks: vi.fn(),
  getGenieOneEvalScopeEstimate: vi.fn(),
  getGenieOneEvalRun: vi.fn(),
  getGenieOneEvalRunProgress: vi.fn(),
  getGenieOneEvalRunScorecard: vi.fn(),
  getGenieOneEvalRunScorecardByLevel: vi.fn(),
  listGenieOneEvalRunRecommendations: vi.fn(),
  getGenieOneEvalRunChanges: vi.fn(),
  setGenieOneEvalRunAsBaseline: vi.fn(),
  startGenieOneEvalRun: vi.fn(),
  getGenieOneEvalScope: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { noRunStartedText } from "@/lib/genie-one-eval-scope"
import { BenchmarkPage } from "../benchmark-home/BenchmarkPage"
import { NO_RUN_FINISHED_TEXT, ScopeResults } from "./ScopeResults"

const SCOPE = "synthetic-scope"
const NAME = "Synthetic scope"
const R_BASE = "00000000-0000-4000-8000-000000000001"
const R_MID = "00000000-0000-4000-8000-000000000002"
const R_NEW = "00000000-0000-4000-8000-000000000003"
const R_GOING = "00000000-0000-4000-8000-000000000004"
const STARTED = "00000000-0000-4000-8000-000000000027"

const version = (n: number): BenchmarkVersionInfo => ({
  scope_id: SCOPE, benchmark_version: n, scope_version: n, plan_version: n, generate_run_id: null,
  dataset_ref: `main.g1e.benchmark_synthetic_v${n}`, item_count: 60, created_at: `2026-11-0${n}T10:00:00Z`, summary: null,
})
const headline = (right: number, evaluable: number): RunHeadline => ({
  right, evaluable, total: 60, value: right / evaluable, reason: null,
  not_evaluable: 60 - evaluable, not_evaluable_by_reason: {}, partial: false, consistent: null, consistency_evaluable: 0,
})
const VS: ChangeSummary = {
  with_run_id: R_BASE, comparable: true, reason: null, versions_differ: false, shared_questions: 60,
  evaluable_in_both: 37, improved: 5, regressed: 7, unchanged: 25, delta_pts: -6,
}
const BASELINE = { run_id: R_BASE, chosen_by: "first_run" as const, set_by: null, set_at: null }
function run(id: string, startedAt: string, over: Partial<RunSummary> = {}): RunSummary {
  return runSummary({
    run_id: id, question_set_ref: "main.g1e.benchmark_synthetic_v3", question_set_name: "benchmark_synthetic_v3",
    started_at: startedAt, finished_at: startedAt, eval_identity: "group", eval_principal: "asking-group-synthetic",
    scope_id: SCOPE, scope_version: 3, benchmark_version: 3, headline: headline(26, 37), baseline: BASELINE,
    vs_baseline: VS, retest_of: null, ...over,
  })
}
const BASE = run(R_BASE, "2026-10-28T10:00:00Z", { headline: headline(28, 37), vs_baseline: { ...VS, comparable: false, reason: "is_baseline" } })
const MID = run(R_MID, "2026-11-04T09:10:00Z", { benchmark_version: 2 })
const NEW = run(R_NEW, "2026-11-06T14:02:00Z")
const GOING = run(R_GOING, "2026-11-07T10:00:00Z", { status: "running", phase: "ask", finished_at: null, headline: null, vs_baseline: null })
const RUNS = [NEW, MID, BASE]

/** 26 of 37 Certified or Defined right; Inferred apart. */
const levelCard = (runId: string, right = 26): LevelScorecard => ({
  run_id: runId, status: "succeeded", ready: true, scope_id: SCOPE, scope_version: 3, benchmark_version: 3,
  headline: { levels: ["certified", "defined"], value: right / 37, evaluable: 37, total: 40, interval: null, indicative: false },
  by_level: [
    { level: "certified", value: 20 / 28, evaluable: 28, total: 28, interval: null },
    { level: "defined", value: 6 / 9, evaluable: 9, total: 9, interval: null },
    { level: "inferred", value: 7 / 9, evaluable: 9, total: 9, interval: null },
  ],
  held_out: { by_level: [], too_few: true }, contaminated: { count: 0, asset_refs: [] },
  route_and_relay: null, answer_quality: null, safety: null, coverage: null, judge_trust: [], review: { auto_qualified: 40, reviewed: 0 },
})

/** The scope as benchmark v3 was generated from it: two domains, 41 assets (frame 03-overview's subtitle). */
const SCOPE_ROW = {
  ...SCOPE_EXAMPLE,
  scope_id: SCOPE,
  version: 3,
  definition: {
    ...SCOPE_EXAMPLE.definition, scope_id: SCOPE, version: 3, name: NAME,
    domains: [{ domain_id: null, tag_key: "finance", name: "Finance" }, { domain_id: null, tag_key: "sales", name: "Sales" }],
  },
  resolution: {
    ...RESOLUTION_EXAMPLE, scope_id: SCOPE, scope_version: 3,
    assets: Array.from({ length: 41 }, (_, i) => ({ ...RESOLUTION_EXAMPLE.assets[0], ref: `main.synthetic.table_${i}` })),
  },
}

const ACCESS: GenieOneEvalAccess ={ state: "ready", config: CONFIG_EXAMPLE, error: null, checking: false, recheck: vi.fn(async () => {}) }

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  api.getAskingGroupChoice.mockResolvedValue({ name: "Group A", group_id: null, source: "chosen" })
  api.listGenieOneEvalRuns.mockResolvedValue(RUNS)
  api.listGenieOneEvalScopeBenchmarks.mockResolvedValue({ built: true, data: [version(2), version(3)] })
  api.getGenieOneEvalScopeEstimate.mockResolvedValue({ built: true, data: { scope_id: SCOPE, scope_version: 3, plan_version: 3, repeats: 3 } })
  api.getGenieOneEvalRun.mockReturnValue(new Promise(() => {}))
  api.getGenieOneEvalRunProgress.mockReturnValue(new Promise(() => {}))
  api.getGenieOneEvalRunScorecard.mockImplementation(async (run_id: string) => ({ built: true, data: { ...SCORECARD_EXAMPLE, run_id } }))
  api.getGenieOneEvalRunScorecardByLevel.mockImplementation(async (id: string) => ({ built: true, data: levelCard(id, id === R_BASE ? 28 : 26) }))
  api.listGenieOneEvalRunRecommendations.mockImplementation(async (run_id: string) => ({
    built: true, data: { ...RECOMMENDATIONS_EXAMPLE, run_id, groups: [] },
  }))
  api.startGenieOneEvalRun.mockResolvedValue({ run_id: STARTED, job_run_id: 1 })
  api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: SCOPE_ROW })
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

const handlers = { onOpenRun: vi.fn(), onForbidden: vi.fn(), onOpenSetup: vi.fn() }
async function show(tab: "overview" | "runs") {
  await act(async () => root.render(<ScopeResults access={ACCESS} scopeId={SCOPE} scopeName={NAME} tab={tab} {...handlers} />))
  for (let i = 0; i < 6; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
}
const q = (id: string, within: ParentNode = host) => within.querySelector<HTMLElement>(`[data-testid="${id}"]`)
const qa = (id: string) => [...host.querySelectorAll<HTMLElement>(`[data-testid="${id}"]`)]
const row = (id: string) => host.querySelector<HTMLElement>(`[data-testid="g1e-runs-row"][data-run-id="${id}"]`)!
const click = async (el: Element | null) => act(async () => { (el as HTMLElement).click(); await new Promise((r) => setTimeout(r, 0)) })

describe("generated benchmark score ownership", () => {
  const five = [NEW, run("four", "2026-11-05T10:00:00Z"), { ...MID, benchmark_version: 3 }, run("two", "2026-11-01T10:00:00Z"), BASE]
  const reads = () => api.getGenieOneEvalRunScorecardByLevel.mock.calls.map(([id]) => id)
  const page = async (tab: "overview" | "runs", benchmarkId = "generated", onOpenScopeStep = vi.fn()) => {
    await act(async () => root.render(<BenchmarkPage access={ACCESS} benchmarkId={benchmarkId} tab={tab} {...handlers}
      onTabChange={vi.fn()} onBackToBenchmarks={vi.fn()} onOpenScopeStep={onOpenScopeStep} onOpenBenchmark={vi.fn()} />))
  }
  beforeEach(() => {
    const generated = { benchmark_id: "generated", name: NAME, scope_id: SCOPE, latest_version: 3, source: "generated" }
    api.listBenchmarks.mockResolvedValue([generated, { ...generated, benchmark_id: "another", scope_id: "another-scope" }])
    api.listGenieOneEvalScopes.mockResolvedValue({ built: true, data: [] })
    api.listGenieOneEvalRuns.mockResolvedValue(five)
  })

  it("opens approval for the version whose coverage is shown, not a different version on the listing", async () => {
    const open = vi.fn()
    api.listBenchmarks.mockResolvedValue([{ benchmark_id: "generated", name: NAME, scope_id: SCOPE, latest_version: 2, source: "generated" }])
    api.getGenieOneEvalRunScorecardByLevel.mockImplementation(async (id: string) => ({ built: true, data: {
      ...levelCard(id), coverage: { items_planned: 60, items_run: 58, items_excluded: 0, excluded_by_reason: {},
        cells_planned: 1, cells_run: 1, items_retired: 0, items_awaiting_approval: 2, items_rejected: 0 },
    } }))
    await page("overview", "generated", open)
    await click(q("g1e-level-coverage-review"))
    expect(open).toHaveBeenCalledExactlyOnceWith(SCOPE, "review", 3)
  })

  it("holds both launch actions until the saved repeats have arrived", async () => {
    let finish!: () => void
    api.listGenieOneEvalRuns.mockResolvedValue([])
    api.getGenieOneEvalScopeEstimate.mockImplementationOnce(() => new Promise((resolve) => {
      finish = () => resolve({ built: true, data: { scope_id: SCOPE, scope_version: 3, plan_version: 3, repeats: 4 } })
    }))
    await show("overview")
    const buttons = [...host.querySelectorAll("button")].filter((el) => el.textContent === "Run benchmark")
    expect(buttons).toHaveLength(2)
    for (const button of buttons) {
      expect(button.disabled).toBe(true)
      await click(button)
    }
    expect(api.startGenieOneEvalRun).not.toHaveBeenCalled()
    await act(async () => finish())
    await click(q("g1e-scope-run"))
    expect(api.startGenieOneEvalRun).toHaveBeenCalledExactlyOnceWith({
      question_set_ref: version(3).dataset_ref, clear_history: true, asking_group: "Group A", repeats: 4,
    })
  })

  it("does not send another plan's repeats or duration", async () => {
    api.listGenieOneEvalRuns.mockResolvedValue([])
    api.getGenieOneEvalScopeEstimate.mockResolvedValue({ built: true, data: {
      scope_id: SCOPE, scope_version: 3, plan_version: 1, repeats: 7, estimated_minutes: { generate: 4, run: 17 },
    } })
    await show("overview")
    expect(host.textContent).not.toContain("17 min")
    await click(q("g1e-scope-run"))
    expect(api.startGenieOneEvalRun).toHaveBeenCalledExactlyOnceWith({ question_set_ref: version(3).dataset_ref, clear_history: true, asking_group: "Group A" })
  })

  it("Overview → Runs → Overview → Runs issues one validated read per missing run, including in-flight points", async () => {
    let finish!: (reply: unknown) => void
    api.getGenieOneEvalRunScorecardByLevel.mockImplementation((id: string) => id === R_BASE
      ? new Promise((resolve) => { finish = resolve }) : Promise.resolve({ built: true, data: levelCard(id) }))
    api.listGenieOneEvalRunRecommendations.mockReturnValue(new Promise(() => {}))
    await page("overview")
    expect(q("g1e-level-headline-count")?.textContent).toContain("26 of 37")
    expect(q("g1e-causes-none")).toBeNull()
    expect(q("g1e-causes")?.textContent).toContain("Loading suggested changes")
    expect(qa("g1e-trend-point")).toHaveLength(4)
    expect(q("g1e-scope-trend")?.textContent).toContain("Loading run scores")
    await page("runs")
    expect(q("g1e-runs-accuracy", row(R_NEW))?.textContent).toBe("70% (26 of 37)")
    await click(q("g1e-runs-pick", row(R_NEW)))
    await page("overview")
    await page("runs")
    expect((q("g1e-runs-pick", row(R_NEW)) as HTMLInputElement).checked).toBe(false)
    expect(reads()).toHaveLength(5)
    expect(reads().sort()).toEqual(five.map((r) => r.run_id).sort())
    expect(api.listBenchmarks).toHaveBeenCalledExactlyOnceWith("first_paint")
    expect(api.listGenieOneEvalRuns).toHaveBeenCalledExactlyOnceWith(100, undefined, SCOPE)
    expect(api.listGenieOneEvalScopeBenchmarks).toHaveBeenCalledExactlyOnceWith(SCOPE)
    expect(api.listGenieOneEvalScopes).toHaveBeenCalledOnce()
    expect(api.getGenieOneEvalRunScorecard).toHaveBeenCalledExactlyOnceWith(R_NEW)
    expect(api.listGenieOneEvalRunRecommendations).toHaveBeenCalledExactlyOnceWith(R_NEW, undefined, { includeReview: true })
    await act(async () => finish({ built: true, data: levelCard(R_BASE, 28) }))
    expect(q("g1e-trend-baseline")).not.toBeNull()
    expect(host.textContent).not.toContain("Loading run scores")
  })

  it("keeps direct Runs points while Overview waits for version resolution", async () => {
    let finish!: (reply: unknown) => void
    api.listGenieOneEvalScopeBenchmarks.mockReturnValueOnce(new Promise((resolve) => { finish = resolve }))
    await page("runs")
    expect(qa("g1e-runs-row")).toHaveLength(5)
    expect(reads()).toHaveLength(5)
    await page("overview")
    expect(q("g1e-level-headline")).toBeNull()
    expect(api.getGenieOneEvalRunScorecard).not.toHaveBeenCalled()
    await act(async () => finish({ built: true, data: [version(3)] }))
    expect(q("g1e-level-headline-count")?.textContent).toContain("26 of 37")
    expect(reads()).toHaveLength(5)
  })

  it("a forbidden primary card still takes the page to no access", async () => {
    api.getGenieOneEvalRunScorecardByLevel.mockRejectedValueOnce(new ApiError("Forbidden", 403))
    await page("overview")
    expect(handlers.onForbidden).toHaveBeenCalledOnce()
    expect(q("g1e-level-headline-count")).toBeNull()
  })

  it.each([true, false])("does not send a previous tab's asking group after the picker remounts (late check: %s)", async (late) => {
    let finish!: () => void
    api.checkGenieOneEvalGroup.mockImplementationOnce(() => new Promise((resolve) => {
      finish = () => resolve({ name: "checked", status: "ready", member: true, you_can_act: "ok", app_can_act: "ok" })
    }))
    await page("runs")
    await click(q("g1e-asking-group-change"))
    const input = q("g1e-asking-group-name")!
    await act(async () => {
      Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!.call(input, "checked")
      input.dispatchEvent(new Event("input", { bubbles: true }))
    })
    await click(q("g1e-asking-group-check"))
    expect(api.checkGenieOneEvalGroup).toHaveBeenCalledWith("checked")
    if (!late) {
      await act(async () => finish())
      expect(q("g1e-asking-group-line-words")!.textContent).toContain("as checked")
    }
    await page("overview")
    await page("runs")
    if (late) await act(async () => finish())
    await click(q("g1e-scope-run"))
    expect(api.startGenieOneEvalRun).toHaveBeenCalledExactlyOnceWith({ question_set_ref: version(3).dataset_ref, repeats: 3, clear_history: true, asking_group: "Group A" })
  })

  it("refreshes an active run on completion on Runs without an extra by-level read for the unfinished run", async () => {
    let finish!: (reply: unknown) => void
    api.getGenieOneEvalRunProgress.mockReturnValue(new Promise((resolve) => { finish = resolve }))
    api.listGenieOneEvalRuns.mockResolvedValueOnce([GOING]).mockResolvedValue([{ ...NEW, run_id: R_GOING }])
    await page("runs")
    expect(reads()).toEqual([])
    expect(api.getGenieOneEvalRunProgress).toHaveBeenCalledExactlyOnceWith(R_GOING)
    await act(async () => finish({ status: "succeeded" }))
    expect(api.listGenieOneEvalRuns).toHaveBeenCalledTimes(2)
    await page("overview")
    expect(reads()).toEqual([R_GOING])
    expect(q("g1e-level-headline-count")?.textContent).toContain("26 of 37")
  })

  it("dispatches the current card before optional history, keeps it in flight across tabs and rejects a version mismatch", async () => {
    let finish!: (reply: unknown) => void
    api.getGenieOneEvalRunScorecardByLevel.mockImplementationOnce(() => new Promise((resolve) => { finish = resolve }))
    await page("overview")
    expect(reads()[0]).toBe(R_NEW)
    const [primary, firstFallback] = api.getGenieOneEvalRunScorecardByLevel.mock.invocationCallOrder
    expect(primary).toBeLessThan(api.getGenieOneEvalRunScorecard.mock.invocationCallOrder[0])
    expect(firstFallback).toBeGreaterThan(api.listGenieOneEvalRunRecommendations.mock.invocationCallOrder[0])
    expect(q("g1e-level-headline")?.textContent).toContain("Loading answer accuracy")
    await page("runs")
    await page("overview")
    expect(reads().filter((id) => id === R_NEW)).toHaveLength(1)
    await act(async () => finish({ built: true, data: { ...levelCard(R_NEW), benchmark_version: 2 } }))
    expect(q("g1e-level-headline-error")).not.toBeNull()
    expect(q("g1e-level-headline-count")).toBeNull()
    await page("runs")
    expect(q("g1e-runs-accuracy", row(R_NEW))?.textContent).toBe("–")
    await page("overview")
    await click(q("g1e-level-headline-retry"))
    expect(q("g1e-level-headline-count")?.textContent).toContain("26 of 37")
    expect(reads()).toHaveLength(6)
  })

  it("retries only the missing history point without replacing the active score or the confirmed points", async () => {
    api.getGenieOneEvalRunScorecardByLevel.mockImplementationOnce(async () => ({ built: true, data: levelCard(R_NEW) }))
      .mockRejectedValueOnce(new Error("Unavailable"))
    await page("overview")
    expect(q("g1e-scope-trend")?.textContent).toContain("Some run scores are unavailable")
    expect(qa("g1e-trend-point")).toHaveLength(4)
    await click(q("g1e-trend-retry"))
    expect(reads()).toHaveLength(6)
    expect(reads().at(-1)).toBe(R_BASE)
    expect(q("g1e-trend-baseline")).not.toBeNull()
    expect(q("g1e-trend-retry")).toBeNull()
  })

  it.each([1, 10, 50])("uses %i supplied level headlines, with only the Overview fetching its full card", async (count) => {
    api.listGenieOneEvalRuns.mockResolvedValue(Array.from({ length: count }, (_, index) => ({
      ...NEW, run_id: index ? `older-${index}` : R_NEW, headline: { ...NEW.headline, levels: ["certified", "defined"] },
    })))
    await page("runs")
    expect(reads()).toEqual([])
    expect(api.getGenieOneEvalRunScorecard).not.toHaveBeenCalled()
    await page("overview")
    await page("runs")
    await page("overview")
    expect(reads()).toEqual([R_NEW])
  })

  it("expands on Runs only for finished rows, validates scope and version, and keeps the Overview trend comparable", async () => {
    api.listGenieOneEvalRuns.mockResolvedValue([GOING, NEW, MID, { ...BASE, eval_principal: "another" }, { ...NEW, run_id: "retest", retest_of: ["fix"] }])
    await page("overview")
    expect(reads()).toEqual([R_NEW])
    await page("runs")
    expect(reads().sort()).toEqual([R_NEW, R_MID, R_BASE].sort())
    expect(q("g1e-runs-accuracy", row(R_MID))?.textContent).toBe("–")
    expect(q("g1e-runs-accuracy", row(R_BASE))?.textContent).toBe("76% (28 of 37)")
    await page("overview")
    expect(q("g1e-trend-one")).not.toBeNull()
    expect(q("g1e-trend-baseline")).toBeNull()
  })

  it("refreshes on baseline confirmation across tabs and drops late reads on a scope change", async () => {
    let save!: () => void
    api.setGenieOneEvalRunAsBaseline.mockReturnValue(new Promise<void>((resolve) => { save = resolve }))
    await page("runs")
    await click(q("g1e-runs-set-baseline", row(R_NEW)))
    expect(q("g1e-runs-set-baseline", row(R_NEW))?.getAttribute("aria-busy")).toBe("true")
    await page("overview")
    expect(api.listGenieOneEvalRuns).toHaveBeenCalledOnce()
    let finish!: (reply: unknown) => void
    api.getGenieOneEvalRunScorecardByLevel.mockImplementationOnce(() => new Promise((resolve) => { finish = resolve }))
    api.listGenieOneEvalRuns.mockResolvedValue([{ ...NEW, baseline: { ...BASELINE, run_id: R_NEW } }])
    await act(async () => save())
    expect(api.listGenieOneEvalRuns).toHaveBeenCalledTimes(2)
    expect(q("g1e-level-headline-count")).toBeNull()
    api.listGenieOneEvalRuns.mockResolvedValue([])
    api.listGenieOneEvalScopeBenchmarks.mockResolvedValue({ built: true, data: [{ ...version(4), scope_id: "another-scope" }] })
    await page("overview", "another")
    await act(async () => finish({ built: true, data: levelCard(R_NEW) }))
    expect(api.listGenieOneEvalRuns).toHaveBeenLastCalledWith(100, undefined, "another-scope")
    expect(q("g1e-scope-line")?.textContent).toContain("benchmark v4")
    expect(q("g1e-level-headline-count")).toBeNull()
  })
})

describe("wi_ux2_27 the scope's runs (AC-WI-UX2-27.2, 27.3, 27.4)", () => {
  it("wi_ux2_27 the tabs read the scope's runs by scope_id, every version", async () => {
    await show("runs")
    expect(api.listGenieOneEvalRuns).toHaveBeenCalledWith(100, undefined, SCOPE)
    expect(qa("g1e-runs-row").map((r) => r.dataset.runId)).toEqual([R_NEW, R_MID, R_BASE])
  })

  it("wi_ux2_27 a failed read says so and tries again", async () => {
    api.listGenieOneEvalRuns.mockRejectedValueOnce(new ApiError("The warehouse didn't answer.", 400))
    await show("runs")
    expect(q("g1e-scope-runs-error")?.textContent).toContain("Couldn't load this scope's runs.")
    await click(q("g1e-scope-runs-error")!.querySelector("button"))
    for (let i = 0; i < 4; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
    expect(qa("g1e-runs-row")).toHaveLength(3)
  })
})

describe("wi_ux2_27 the Runs tab, with frame 12-runs (AC-WI-UX2-27.3)", () => {
  it("wi_ux2_27 12-runs: the page reads Runs, with Run benchmark the one primary", async () => {
    await show("runs")
    expect(q("g1e-scope-title")?.textContent).toBe("Runs")
    expect(primaries(host)).toEqual(["Run benchmark"])
  })

  it("wi_ux2_27 12-runs: Answer accuracy over time, each point the run's Certified-or-Defined figure, the baseline starred", async () => {
    await show("runs")
    expect(q("g1e-trend")).not.toBeNull()
    expect(host.querySelector('[data-testid="g1e-trend"] svg')?.textContent).toContain("★")
  })

  it("wi_ux2_27 12-runs: Compare, with two runs picked", async () => {
    await show("runs")
    expect(q("g1e-compare-bar")?.textContent).toContain("Compare: pick two runs below")
    expect(q("g1e-compare-go")?.textContent).toBe("Compare these two")
  })

  it("wi_ux2_27 12-runs: each row's started time, and it opens the run", async () => {
    await show("runs")
    const open = row(R_NEW).querySelector("button")!
    expect(open.textContent).toMatch(/^6 Nov, \d\d:\d\d$/)
    await click(open)
    expect(handlers.onOpenRun).toHaveBeenCalledWith(R_NEW)
  })

  it("wi_ux2_27 12-runs: each row's benchmark version", async () => {
    await show("runs")
    expect(q("g1e-runs-version", row(R_NEW))?.textContent).toBe("v3")
    expect(q("g1e-runs-version", row(R_MID))?.textContent).toBe("v2")
  })

  it("wi_ux2_27 12-runs: each row's headline score is its Certified-or-Defined figure, with its count", async () => {
    await show("runs")
    expect(q("g1e-runs-accuracy", row(R_NEW))?.textContent).toBe("70% (26 of 37)")
    expect(q("g1e-runs-accuracy", row(R_BASE))?.textContent).toBe("76% (28 of 37)")
  })

  it("wi_ux2_27 12-runs: each row's status, the baseline's starred", async () => {
    await show("runs")
    expect(q("g1e-runs-status", row(R_NEW))?.textContent).toContain("Finished")
    expect(q("g1e-runs-baseline-star", row(R_BASE))).not.toBeNull()
    expect(q("g1e-runs-baseline-star", row(R_NEW))).toBeNull()
  })

  it("wi_ux2_27 12-runs: each row's change from the baseline", async () => {
    await show("runs")
    expect(q("g1e-runs-vs", row(R_NEW))?.textContent).toBe("▼ 6")
    expect(q("g1e-runs-vs", row(R_BASE))?.textContent).toBe("–")
  })

  it("wi_ux2_27 with no run, the tab says no run has been started and offers Run benchmark", async () => {
    api.listGenieOneEvalRuns.mockResolvedValue([])
    await show("runs")
    expect(q("g1e-runs-tab")).toBeNull()
    expect(q("g1e-scope-no-results")?.textContent).toContain(noRunStartedText(NAME))
    await click(q("g1e-scope-no-results-run"))
    expect(api.startGenieOneEvalRun).toHaveBeenCalledWith({ question_set_ref: "main.g1e.benchmark_synthetic_v3", repeats: 3, clear_history: true, asking_group: "Group A" })
    expect(handlers.onOpenRun).toHaveBeenCalledWith(STARTED)
  })
})

describe("wi_ux2_27 the Overview tab, with frame 03-overview (AC-WI-UX2-27.4)", () => {
  it.each(["succeeded", "partial"] as const)("R1 keeps an earlier %s run out of the new version's results", async (status) => {
    api.listGenieOneEvalScopeBenchmarks.mockResolvedValue({ built: true, data: [version(4), version(5)] })
    api.listGenieOneEvalRuns.mockResolvedValue([{ ...NEW, status, benchmark_version: 4, eval_principal_name: "Previous group" }])
    await show("overview")
    expect(host.textContent).toContain("We haven't checked version 5 yet")
    expect(q("g1e-scope-line")?.textContent).not.toContain("Previous group")
    expect(q("g1e-level-headline")).toBeNull()
    expect(api.getGenieOneEvalRunScorecardByLevel).not.toHaveBeenCalled()
    expect(q("g1e-earlier-run")?.textContent).toContain("version 4")
    await click(q("g1e-earlier-run"))
    expect(handlers.onOpenRun).toHaveBeenCalledWith(R_NEW)
  })

  it("R1 doesn't borrow a more recent run of another version or its asking group", async () => {
    api.listGenieOneEvalRuns.mockResolvedValue([{ ...NEW, benchmark_version: 2, eval_principal_name: "Other group" },
      { ...BASE, status: "partial", eval_principal_name: "Current group" }])
    await show("overview")
    expect(q("g1e-scope-line")?.textContent).toContain("Current group")
    expect(q("g1e-set-latest")?.textContent).toContain("Partial")
    expect(q("g1e-level-headline-count")?.textContent).toContain("28 of 37")
    await click(q("g1e-view-answers"))
    expect(handlers.onOpenRun).toHaveBeenCalledWith(R_BASE, { tab: "questions" })
  })

  it("R1 doesn't show a score when the current version couldn't be determined", async () => {
    api.listGenieOneEvalScopeBenchmarks.mockRejectedValueOnce(new Error("Unavailable"))
    await show("overview")
    expect(q("g1e-level-headline")).toBeNull()
    expect(q("g1e-versions-unavailable")?.textContent).toContain("Try again")
  })

  it("wi_ux2_27 03-overview: the scope's name, its benchmark version and questions under it, and Run benchmark", async () => {
    await show("overview")
    expect(q("g1e-scope-title")?.textContent).toBe(NAME)
    expect(q("g1e-scope-line")?.textContent).toContain("benchmark v3 (60 questions)")
    expect(primaries(host)).toEqual(["View answers from this run"])
  })

  it("wi_ux2_27 03-overview: Latest run, against the baseline, opens the run", async () => {
    await show("overview")
    const latest = q("g1e-set-latest")!
    expect(latest.textContent).toMatch(/^Latest run .+ vs baseline: run of 28 Oct, \d\d:\d\d$/)
    await click(latest.querySelector("button"))
    expect(handlers.onOpenRun).toHaveBeenCalledWith(R_NEW)
  })

  it("wi_ux2_27 03-overview: the latest finished run's headline by answer-key level, Inferred apart", async () => {
    await show("overview")
    expect(api.getGenieOneEvalRunScorecardByLevel).toHaveBeenCalledWith(R_NEW)
    expect(q("g1e-level-headline-count")?.textContent).toBe("26 of 37 Certified or Defined right")
    expect(q("g1e-level-headline")?.textContent).toContain("Inferred")
  })

  it("wi_ux2_27 03-overview: Changes from the baseline (the pre-walk review 3.11: one title)", async () => {
    await show("overview")
    expect(host.textContent).toContain("Changes from the baseline")
  })

  it("wi_ux2_27 03-overview: suggestions belong to this run", async () => {
    await show("overview")
    expect(host.textContent).toContain("Suggested changes for this run")
  })

  it("wi_ux2_27 03-overview: How answers were made", async () => {
    await show("overview")
    expect(host.textContent).toContain("How answers were made")
  })

  it("wi_ux2_27 the Overview shows the trend over the scope's comparable runs", async () => {
    await show("overview")
    const trend = q("g1e-scope-trend")!
    expect(trend.textContent).toContain("Answer accuracy over time")
    expect(q("g1e-trend", trend)).not.toBeNull()
  })

  it("wi_ux2_27 03-overview norun: no run started says so and offers Run benchmark", async () => {
    api.listGenieOneEvalRuns.mockResolvedValue([])
    await show("overview")
    expect(q("g1e-scope-no-results")?.textContent).toContain(noRunStartedText(NAME))
    expect(q("g1e-scope-no-results-run")?.textContent).toBe("Run benchmark")
    expect(q("g1e-scope-trend")).toBeNull()
  })

  it("wi_ux2_27 03-overview running: none finished says so, and Run benchmark reads as running", async () => {
    api.listGenieOneEvalRuns.mockResolvedValue([GOING])
    await show("overview")
    expect(q("g1e-set-running")?.textContent).toContain("Run in progress")
    expect(q("g1e-scope-no-results")?.textContent).toContain(NO_RUN_FINISHED_TEXT)
    for (const id of ["g1e-scope-run", "g1e-scope-no-results-run"]) {
      const button = q(id) as HTMLButtonElement
      expect(button.textContent).toBe("Running…")
      expect(button.disabled).toBe(true)
    }
  })

  it("L3-13 once a new run is starting, the last run's failure alert clears (walk 3)", async () => {
    api.listGenieOneEvalRuns.mockResolvedValue([run(R_GOING, "2026-11-07T10:00:00Z", { status: "failed", headline: null, vs_baseline: null }), NEW])
    api.startGenieOneEvalRun.mockReturnValue(new Promise(() => {}))
    await show("overview")
    expect(q("g1e-set-failed")).not.toBeNull()
    await click(q("g1e-scope-run"))
    expect(q("g1e-scope-run")?.textContent).toBe("Starting run…")
    expect(q("g1e-set-failed")).toBeNull()
  })

  it("wi_ux2_27 03-overview failed: the last run failed, none finished says so", async () => {
    api.listGenieOneEvalRuns.mockResolvedValue([run(R_GOING, "2026-11-07T10:00:00Z", { status: "failed", headline: null, vs_baseline: null })])
    await show("overview")
    expect(q("g1e-set-failed")?.textContent).toContain("The last run failed")
    expect(q("g1e-scope-no-results")?.textContent).toContain(NO_RUN_FINISHED_TEXT)
  })
})

describe("wi_ux2_27 Run benchmark on the scope page (AC-WI-UX2-27.1)", () => {
  it("wi_ux2_27 starts the run on the latest version with the plan's repeats, then opens it", async () => {
    await show("overview")
    await click(q("g1e-scope-run"))
    expect(api.startGenieOneEvalRun).toHaveBeenCalledWith({ question_set_ref: "main.g1e.benchmark_synthetic_v3", repeats: 3, clear_history: true, asking_group: "Group A" })
    expect(handlers.onOpenRun).toHaveBeenCalledWith(STARTED)
  })

  it("wi_ux2_27 a refusal shows its reason in words", async () => {
    api.startGenieOneEvalRun.mockRejectedValue(new ApiError("Clearing refused", 409, null, { detail: "This job can't clear history yet.", code: "clear_history_not_declared", missing_grants: [] }))
    await show("runs")
    await click(q("g1e-scope-run"))
    expect(q("g1e-scope-run-error")?.textContent).toBe("This job can't clear history yet.")
    expect(handlers.onOpenRun).not.toHaveBeenCalled()
  })

  it("wi_ux2_27 a 502 says starting again is safe, and the runs are read again", async () => {
    api.startGenieOneEvalRun.mockRejectedValue(new ApiError("The Jobs API didn't answer.", 502))
    await show("runs")
    const reads = api.listGenieOneEvalRuns.mock.calls.length
    await click(q("g1e-scope-run"))
    for (let i = 0; i < 3; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
    expect(q("g1e-scope-run-error")?.textContent).toBe("The Jobs API didn't answer. The run was marked failed and no job started. Starting it again is safe.")
    expect(api.listGenieOneEvalRuns.mock.calls.length).toBeGreaterThan(reads)
  })

  it("wi_ux2_27 with nothing generated, there is nothing to run", async () => {
    api.listGenieOneEvalScopeBenchmarks.mockResolvedValue({ built: true, data: [] })
    await show("overview")
    expect((q("g1e-scope-run") as HTMLButtonElement).disabled).toBe(true)
  })
})

/** A benchmark run with only its by-level headline: no blended headline (gap 9), its fixes waiting. */
const LEVEL_ONLY = run(R_NEW, "2026-11-06T14:02:00Z", { headline: null, fixes_waiting: { curator: 1 } })

describe("wi_ux2_27 parity with frame 03-overview (the human, 2026-11-24)", () => {
  it("wi_ux2_27 03-overview: the subtitle gives the scope's domains", async () => {
    await show("overview")
    expect(q("g1e-scope-line")?.textContent).toContain("2 domains")
  })

  it("wi_ux2_27 03-overview: the subtitle gives the scope's assets", async () => {
    await show("overview")
    expect(q("g1e-scope-line")?.textContent).toContain("41 assets")
  })

  it("wi_ux2_27 03-overview: the subtitle reads domains, assets, then the benchmark", async () => {
    await show("overview")
    expect(q("g1e-scope-line")?.textContent?.startsWith("2 domains · 41 assets · benchmark v3 (60 questions)")).toBe(true)
  })

  // the pre-walk review 3.7: the arrow is against the baseline, as the scope list's and the changes card's are
  it("wi_ux2_27 03-overview: the by-level headline's change against the baseline, ▼ 6 pts", async () => {
    api.listGenieOneEvalRuns.mockResolvedValue([NEW, BASE].map((r) => ({
      ...r, headline: { ...r.headline, levels: ["certified", "defined"] },
    })))
    await show("overview")
    expect(q("g1e-level-headline-arrow")?.textContent).toBe("▼ 6 pts")
    expect(q("g1e-level-headline-arrow-label")?.textContent).toBe("▼ 6 pts vs baseline")
  })

  it("R1 doesn't show a blended change next to the by-level score on older runs", async () => {
    await show("overview")
    expect(q("g1e-level-headline-arrow")).toBeNull()
    expect(q("g1e-changes")).not.toBeNull()
  })

  it("wi_ux2_27 03-overview: with no comparable baseline, the headline has no arrow", async () => {
    api.listGenieOneEvalRuns.mockResolvedValue([NEW, MID])
    await show("overview")
    expect(q("g1e-level-headline-arrow")).toBeNull()
  })

  it("wi_ux2_27 03-overview norun: the empty state gives the run's time from the Run step's estimate", async () => {
    api.listGenieOneEvalRuns.mockResolvedValue([])
    api.getGenieOneEvalScopeEstimate.mockResolvedValue({ built: true, data: {
      scope_id: SCOPE, scope_version: 3, plan_version: 3, repeats: 3, estimated_minutes: { generate: 4, run: 17 },
    } })
    await show("overview")
    expect(q("g1e-scope-no-results")?.textContent).toContain("About 17 min.")
  })

  it("wi_ux2_27 03-overview: a run with only a by-level headline shows suggestions", async () => {
    api.listGenieOneEvalRuns.mockResolvedValue([LEVEL_ONLY, BASE])
    await show("overview")
    expect(q("g1e-causes")?.textContent).toContain("Suggested changes for this run")
  })

  it("wi_ux2_27 03-overview: a run with only a by-level headline shows Fixes waiting, by owner role", async () => {
    api.listGenieOneEvalRuns.mockResolvedValue([LEVEL_ONLY, BASE])
    await show("overview")
    expect(q("g1e-fixes-waiting")?.textContent).toContain("Fixes waiting, by owner role")
  })

  it("wi_ux2_27 03-overview: a run with only a by-level headline shows How answers were made, consistency from its scorecard", async () => {
    api.listGenieOneEvalRuns.mockResolvedValue([LEVEL_ONLY, BASE])
    await show("overview")
    expect(q("g1e-answers-consistent", q("g1e-answers")!)?.textContent).toBe("Consistent across repeats60% (25 of 42 evaluable)")
  })
})

describe("wi_ux2_27 parity with frame 12-runs (the human, 2026-11-24)", () => {
  it("wi_ux2_27 12-runs: the version column reads Benchmark", async () => {
    await show("runs")
    expect([...host.querySelectorAll('[data-testid="g1e-runs-table"] th')].map((th) => th.textContent)).toContain("Benchmark")
  })

  it("wi_ux2_27 12-runs: the chart's title reads (Certified + Defined keys)", async () => {
    await show("runs")
    expect(q("g1e-trend-title")?.textContent).toBe("Answer accuracy over time (Certified + Defined questions)")
  })

  it("wi_ux2_27 12-runs: the chart says Comparable runs only", async () => {
    await show("runs")
    expect(q("g1e-trend-comparable")?.textContent).toBe("Comparable runs only")
  })
})

/** The asking group's display name a group run recorded (frames 03 and 12: g1e-finance-eval). */
const EVAL_NAME = "g1e-finance-eval"
const NAMED = RUNS.map((r) => ({ ...r, eval_principal_name: EVAL_NAME }))

/** The by-level card with the figures How answers were made reads (api 1.61 answer_quality, route_and_relay, judge_trust). */
const answeredCard = (runId: string): LevelScorecard => ({
  ...levelCard(runId, runId === R_BASE ? 28 : 26),
  route_and_relay: {
    route_match: { value: 0.8, evaluable: 40, total: 40 }, relay: { value: null, evaluable: 0, total: 0 }, off_route: 3, off_route_ids: ["q-1", "q-2", "q-3"],
  },
  answer_quality: {
    certified_source_share: { value: 34 / 46, evaluable: 46, total: 50 },
    groundedness: { value: 0.5, evaluable: 30, total: 50 },
    consistency: { value: 41 / 46, evaluable: 46, total: 50 },
  },
  judge_trust: [{ judge: "groundedness", status: "uncalibrated", kappa: null, pairs: 12, reason: "fewer_than_30_pairs" }],
})

describe("wi_ux2_27 the frame differences lane R2 left (the human, 2026-11-24)", () => {
  it("wi_ux2_27 03-overview: the subtitle reads who answered, as the asking group's name", async () => {
    api.listGenieOneEvalRuns.mockResolvedValue(NAMED)
    await show("overview")
    // Walk 3: the one helper's words, as the run header and the retest dialog say it; no code type.
    expect(q("g1e-scope-line")?.textContent).toBe(`2 domains · 41 assets · benchmark v3 (60 questions) · Asked as the asking group (${EVAL_NAME})`)
    expect(q("g1e-scope-line")?.querySelector("code")).toBeNull()
  })

  it("wi_ux2_27 03-overview: with no name recorded, the subtitle keeps the category words", async () => {
    await show("overview")
    expect(q("g1e-scope-line")?.textContent).toContain("Asked as the asking group")
  })

  it("wi_ux2_27 03-overview: the subtitle never shows the application ID", async () => {
    api.listGenieOneEvalRuns.mockResolvedValue(NAMED)
    await show("overview")
    expect(q("g1e-scope-line")?.textContent).not.toContain("eval-sp-synthetic")
  })

  it("wi_ux2_27 12-runs: Answered as shows the asking group's name", async () => {
    api.listGenieOneEvalRuns.mockResolvedValue(NAMED)
    await show("runs")
    expect(q("g1e-runs-answered-as", row(R_NEW))?.textContent).toBe(EVAL_NAME)
  })

  it("wi_ux2_27 12-runs: with no name recorded, Answered as keeps the category words", async () => {
    await show("runs")
    expect(q("g1e-runs-answered-as", row(R_NEW))?.textContent).toBe("the asking group")
  })

  it("wi_ux2_27 12-runs: Answered as never shows the application ID", async () => {
    api.listGenieOneEvalRuns.mockResolvedValue(NAMED)
    await show("runs")
    expect(q("g1e-runs-table")?.textContent).not.toContain("eval-sp-synthetic")
  })

  it("wi_ux2_27 12-runs: the change column reads vs baseline", async () => {
    await show("runs")
    expect([...host.querySelectorAll('[data-testid="g1e-runs-table"] th')].map((th) => th.textContent)).toContain("vs baseline")
  })

  it("wi_ux2_27 03-overview: the headline is the percentage, 70%", async () => {
    await show("overview")
    expect(q("g1e-level-headline-pct")?.textContent).toBe("70%")
  })

  it("wi_ux2_27 03-overview: the headline is the figure the trend and the Runs row read (one number source)", async () => {
    await show("overview")
    const headlineFigure = q("g1e-level-headline-pct")?.textContent
    await show("runs")
    expect(q("g1e-runs-accuracy", row(R_NEW))?.textContent?.split(" ")[0]).toBe(headlineFigure)
  })

  it("wi_ux2_27 03-overview: the count is a line under the percentage", async () => {
    await show("overview")
    const pct = q("g1e-level-headline-pct")!
    const count = q("g1e-level-headline-count")!
    expect(pct.compareDocumentPosition(count) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
  })

  it("wi_ux2_27 03-overview norun: the empty state reads No results yet", async () => {
    api.listGenieOneEvalRuns.mockResolvedValue([])
    await show("overview")
    expect(q("g1e-scope-no-results-title")?.textContent).toBe("No results yet")
  })

  it("wi_ux2_27 03-overview norun: the empty state uses the frame's sentence", async () => {
    api.listGenieOneEvalRuns.mockResolvedValue([])
    await show("overview")
    expect(q("g1e-scope-no-results")?.textContent).toContain(`Run the benchmark to see how Genie One answers in ${NAME}.`)
  })

  it("wi_ux2_27 03-overview norun: the empty state's Run benchmark stays secondary", async () => {
    api.listGenieOneEvalRuns.mockResolvedValue([])
    await show("overview")
    expect(primaries(host)).toEqual(["Run benchmark"])
  })

  it("wi_ux2_27 03-overview: How answers were made, Reached a Certified or Defined source", async () => {
    api.getGenieOneEvalRunScorecardByLevel.mockImplementation(async (id: string) => ({ built: true, data: answeredCard(id) }))
    await show("overview")
    expect(q("g1e-answers-certified-source")?.textContent).toBe("Reached a Certified or Defined source74% (34 of 46 evaluable)")
  })

  it("wi_ux2_27 03-overview: How answers were made, Off-route but right", async () => {
    api.getGenieOneEvalRunScorecardByLevel.mockImplementation(async (id: string) => ({ built: true, data: answeredCard(id) }))
    await show("overview")
    expect(q("g1e-answers-off-route")?.textContent).toBe("Off-route but right3 questions")
  })

  it("wi_ux2_27 03-overview: How answers were made, Grounded in its sources, its figure alone (JUDGE-1)", async () => {
    api.getGenieOneEvalRunScorecardByLevel.mockImplementation(async (id: string) => ({ built: true, data: answeredCard(id) }))
    await show("overview")
    // JUDGE-1 (api 1.195): the figure shows with no calibration state beside it.
    expect(q("g1e-answers-grounded")?.textContent).toBe("Grounded in its sources50% (15 of 30 evaluable)")
  })

  it("wi_ux2_27 03-overview: a figure the scorecard doesn't return leaves its row out", async () => {
    await show("overview")
    expect([q("g1e-answers-certified-source"), q("g1e-answers-off-route"), q("g1e-answers-grounded")]).toEqual([null, null, null])
  })
})

describe("wi_ux2_27 the display guard over the scope's tabs", () => {
  it.each([
    ["overview", "finished runs", RUNS], ["runs", "finished runs", RUNS], ["overview", "no run", []], ["runs", "no run", []],
    ["overview", "a run going", [GOING]], ["overview", "a by-level headline only", [LEVEL_ONLY, BASE]],
    ["overview", "the identity's name recorded", NAMED], ["runs", "the identity's name recorded", NAMED],
  ] as const)("wi_ux2_27 %s, %s: no raw ID, code or display problem", async (tab, _state, runs) => {
    api.listGenieOneEvalRuns.mockResolvedValue(runs)
    await show(tab)
    const text = screenText(host)
    expect(findings(text)).toEqual([])
    expect(displayProblems(text)).toEqual([])
    for (const id of [R_BASE, R_MID, R_NEW, R_GOING, SCOPE]) expect(text).not.toContain(id)
  })
})
