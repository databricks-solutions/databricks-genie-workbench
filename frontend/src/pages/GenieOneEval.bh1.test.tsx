// @vitest-environment jsdom
/**
 * BH-1 phase 1 (a BH-1 brief, approved by a), the page: Home lists benchmarks
 * only, from the one reader; a benchmark's page is its one home; a run's breadcrumb is Genie One Eval › benchmark ›
 * Run of <date>; old links keep working (lib/navigation pins the URL redirects; this pins where each lands). UI-2: no
 * Scopes screen; a scope is the input of a benchmark, and the wizard sits under Benchmarks. Synthetic data only.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { GenieOneEvalAccess } from "@/hooks/useGenieOneEvalAccess"
import { runLabel } from "@/lib/genie-one-eval-v2"
import { namesScreensRoute, parseAppRoute } from "@/lib/navigation"
import type { Benchmark } from "@/types"
import { CONFIG_EXAMPLE, QUESTION_SETS_EXAMPLE, runDetail, runSummary, settleLazyTabs } from "@/components/genie-one-eval/fixtures"

const api = vi.hoisted(() => ({
  listGenieOneEvalRuns: vi.fn(),
  listGenieOneEvalQuestionSets: vi.fn(),
  listBenchmarks: vi.fn(),
  listGenieOneEvalScopes: vi.fn(),
  getGenieOneEvalRun: vi.fn(),
  getGenieOneEvalRunProgress: vi.fn(),
  getGenieOneEvalRunScorecard: vi.fn(),
  listGenieOneEvalRunRecommendations: vi.fn(),
  getGenieOneEvalScope: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))
// The hosted screens are stood in: their own tests pin them; this pins which one the page shows.
const stubs = vi.hoisted(() => ({
  results: (p: { scopeId: string; tab: string }) => <div data-testid="stub-scope-results" data-scope={p.scopeId} data-tab={p.tab} />,
  settings: (p: { scopeId: string }) => <div data-testid="stub-scope-settings" data-scope={p.scopeId} />,
}))
vi.mock("@/components/genie-one-eval/v2/scope-page/ScopeResults", () => ({ ScopeResults: stubs.results }))
vi.mock("@/components/genie-one-eval/v2/scope-page/ScopeSettings", () => ({ ScopeSettings: stubs.settings }))

import { GenieOneEval } from "./GenieOneEval"

const GENERATED: Benchmark = {
  benchmark_id: "finance_revenue", name: "Finance revenue", owner: "owner@example.com", source: "generated", origin: "generated",
  question_set_ref: "main.demo.benchmark_finance_revenue__b1", kind: null, scope_id: "finance-revenue", latest_version: 1,
  created_at: "2026-11-05T09:52:00Z",
}
const IMPORTED: Benchmark = {
  benchmark_id: "set_0123456789ab", name: "finance_revenue_target", owner: "", source: "imported", origin: "imported",
  question_set_ref: QUESTION_SETS_EXAMPLE[0].ref, kind: "target", scope_id: null, latest_version: 1, created_at: "1970-01-01T00:00:00Z",
}
const ACCESS: GenieOneEvalAccess = { state: "ready", config: CONFIG_EXAMPLE, error: null, checking: false, recheck: vi.fn(async () => {}) }

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  api.listGenieOneEvalRuns.mockResolvedValue([runSummary()])
  api.listGenieOneEvalQuestionSets.mockResolvedValue(QUESTION_SETS_EXAMPLE)
  api.listBenchmarks.mockResolvedValue([GENERATED, IMPORTED])
  api.listGenieOneEvalScopes.mockResolvedValue({ built: true, data: [] })
  api.getGenieOneEvalRun.mockResolvedValue(runDetail({ asks_failed: 0 }, { status: "succeeded" }))
  api.getGenieOneEvalRunProgress.mockReturnValue(new Promise(() => {}))
  api.getGenieOneEvalRunScorecard.mockResolvedValue({ built: false, detail: "Not built yet" })
  api.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: false, detail: "Not built yet" })
  api.getGenieOneEvalScope.mockReturnValue(new Promise(() => {}))
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

const q = (id: string) => host.querySelector<HTMLElement>(`[data-testid="${id}"]`)
const crumbs = () => [...host.querySelectorAll('[data-testid="g1e-breadcrumb"] li:not([aria-hidden])')].map((li) => li.textContent)
type Extra = Partial<Parameters<typeof GenieOneEval>[0]>
async function show(extra: Extra = {}) {
  const handlers = { onOpenRun: vi.fn(), onBackToRuns: vi.fn(), onOpenSet: vi.fn(), onOpenSetup: vi.fn(),
    onOpenBenchmarkTab: vi.fn(), onOpenScopeStep: vi.fn(), onOpenScope: vi.fn(), onNewScope: vi.fn(), onScopeCreated: vi.fn(),
    onOpenScopePlan: vi.fn() }
  await act(async () => root.render(<GenieOneEval access={ACCESS} {...handlers} {...extra} />))
  await settleLazyTabs()
  return handlers
}

describe("BH-1 the page: one home per benchmark, over the one reader", () => {
  it("BH-1 Home lists benchmarks only: no question set cards, no Scopes list and (UI-2) no Scopes link", async () => {
    await show()
    expect(q("g1e-benchmarks")?.dataset.state).toBe("ready")
    expect(host.textContent).not.toContain("Your question sets")
    expect(q("g1e-home")).toBeNull()
    expect(q("g1e-scope-list")).toBeNull()
    expect(q("g1e-benchmarks-open-scopes")).toBeNull()
  })

  it("BH-1 a benchmark's page: its name in the breadcrumb, its tab after it", async () => {
    await show({ benchmarkId: "finance_revenue", benchmarkTab: "runs" })
    expect(crumbs()).toEqual(["Genie One Eval", "Finance revenue", "Runs"])
    expect(q("stub-scope-results")?.dataset.tab).toBe("runs")
  })

  it("BH-1 a scope tab that moved, reached as page state, is its benchmark's tab", async () => {
    await show({ scopeId: "finance-revenue", scopeStep: "map" })
    expect(crumbs()).toEqual(["Genie One Eval", "Finance revenue", "Coverage"])
    expect(q("stub-scope-results")).toMatchObject({ dataset: { scope: "finance-revenue", tab: "map" } })
  })

  it("BH-1 an old ?set= link: an imported set opens its benchmark page; a set the reader doesn't name, the set itself", async () => {
    await show({ questionSet: IMPORTED.question_set_ref!, scopeTab: "overview" })
    expect(q("g1e-benchmark-page")?.dataset.state).toBe("ready")
    expect(q("g1e-benchmark-page-origin")?.textContent).toBe("Imported (target)")
    await act(async () => root.unmount())
    root = createRoot(host)
    api.listBenchmarks.mockResolvedValue([])
    await show({ questionSet: IMPORTED.question_set_ref!, scopeTab: "overview" })
    expect(q("g1e-benchmark-page")?.dataset.state).toBe("set")
    expect(q("g1e-set")).not.toBeNull()
  })

  it("BH-1 a run's breadcrumb: Genie One Eval › its benchmark › Run of <date>", async () => {
    const run = runSummary({ question_set_ref: GENERATED.question_set_ref!, benchmark_id: "finance_revenue" })
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({ asks_failed: 0 }, run))
    const h = await show({ runId: run.run_id, evalTab: "questions" })
    expect(crumbs()).toEqual(["Genie One Eval", "Finance revenue", runLabel(run.started_at)])
    await act(async () => [...host.querySelectorAll<HTMLElement>('[data-testid="g1e-breadcrumb"] a, [data-testid="g1e-breadcrumb"] button')]
      .find((el) => el.textContent === "Finance revenue")!.click())
    expect(h.onOpenBenchmarkTab).toHaveBeenCalledWith("finance_revenue", "runs", undefined)
  })

  it("BH-1 a scope's Settings keep its definition, access check and benchmark (UI-2: under Benchmarks, no Scopes screen)", async () => {
    const h = await show({ scopeId: "finance-revenue", scopeStep: "settings" })
    expect(crumbs()).toEqual(["Genie One Eval", "Benchmarks", "Generate from a scope", "Settings"])
    expect(q("stub-scope-settings")?.dataset.scope).toBe("finance-revenue")
    expect(q("g1e-scope-tabs")).toBeNull()
    await act(async () => q("g1e-scope-open-access")!.click())
    expect(h.onOpenScopeStep).toHaveBeenCalledWith("finance-revenue", "access")
    await act(async () => q("g1e-scope-open-benchmark")!.click())
    expect(h.onOpenBenchmarkTab).toHaveBeenCalledWith("finance_revenue", "questions", undefined)
  })
})

describe("UI-2 (the human, 2026-12-08): Benchmarks is the one place; a scope is only the input of one way to make one", () => {
  const SCOPE_ROW = {
    scope_id: "finance-revenue", version: 4, created_by: "owner@example.com", created_at: "2026-11-05T09:10:00Z", resolved: true,
    plan_version: 2, benchmark_version: 1, name: "Finance revenue",
    asset_counts: { scope_version: 4, table: 6, view: 1, metric_view: 2, genie_agent: 0, dashboard: 0 },
    scope_check: { verdict: "thin" as const, refusal: null, questions: 14, held_out: 3 },
  }
  const DRAFT_ROW = { ...SCOPE_ROW, scope_id: "ops-costs", name: "Ops costs", benchmark_version: null, plan_version: null }
  const link = (label: string) => [...host.querySelectorAll<HTMLAnchorElement>('[data-testid="g1e-breadcrumb"] a')].find((a) => a.textContent === label)

  it("ui2 the wizard's every step reads Genie One Eval › Benchmarks › Generate from a scope, and Benchmarks goes back", async () => {
    const h = await show({ newScope: true })
    expect(crumbs()).toEqual(["Genie One Eval", "Benchmarks", "Generate from a scope"])
    await act(async () => link("Benchmarks")!.click())
    expect(h.onBackToRuns).toHaveBeenCalledOnce()
    await act(async () => root.unmount())
    root = createRoot(host)
    const again = await show({ scopeId: "finance-revenue", scopeStep: "plan" })
    expect(crumbs()).toEqual(["Genie One Eval", "Benchmarks", "Generate from a scope", "Plan questions"])
    expect(crumbs()).not.toContain("Finance revenue")  // no Benchmarks › <scope> crumb
    await act(async () => link("Benchmarks")!.click())
    expect(again.onBackToRuns).toHaveBeenCalledOnce()
  })

  it("ui2 the old Scopes link (?scopes=1) opens Benchmarks, never a Scopes screen", async () => {
    const route = parseAppRoute("?view=genie-one-eval&scopes=1")
    expect(route).toEqual({ view: "genie-one-eval", benchmarks: true })
    expect(namesScreensRoute(route)).toBe(true)  // It opens Screens, where Benchmarks is
    await show({ benchmarks: route.benchmarks === true })
    expect(q("g1e-benchmarks")?.dataset.state).toBe("ready")
    expect(q("g1e-scope-list")).toBeNull()
    expect(q("g1e-screen-loading")).toBeNull()
  })

  it("ui2 a scope's old overview link with no benchmark yet goes to the wizard on it, in the history entry's place", async () => {
    api.listGenieOneEvalScopes.mockResolvedValue({ built: true, data: [SCOPE_ROW, DRAFT_ROW] })
    const h = await show({ benchmarkId: "ops_costs", benchmarkTab: "overview" })
    // The replace-history opener (pre-walk A25's), at resumeStepOf's step: resolved, no plan, so Access.
    expect(h.onScopeCreated).toHaveBeenCalledWith("ops-costs", "access")
    expect(q("g1e-benchmark-page-not-found")).toBeNull()
  })

  it("ui2b an old overview link to a draft with a saved plan opens Plan, in the history entry's place", async () => {
    api.listGenieOneEvalScopes.mockResolvedValue({ built: true, data: [SCOPE_ROW, { ...DRAFT_ROW, plan_version: 3 }] })
    const h = await show({ benchmarkId: "ops_costs", benchmarkTab: "overview" })
    expect(h.onScopeCreated.mock.calls).toEqual([["ops-costs", "plan"]])
    expect(h.onOpenScopePlan).not.toHaveBeenCalled()  // never a pushed entry: the replace opener only
    expect(q("g1e-benchmark-page-not-found")).toBeNull()
  })

  it("ui2 a key that names nothing says so, with the way back to Benchmarks", async () => {
    const h = await show({ benchmarkId: "nothing_here", benchmarkTab: "overview" })
    expect(q("g1e-benchmark-page-not-found")).not.toBeNull()
    await act(async () => q("g1e-benchmark-page-not-found-back")!.click())
    expect(h.onBackToRuns).toHaveBeenCalledOnce()
    expect(h.onScopeCreated).not.toHaveBeenCalled()
  })

  it("ui2 a generated benchmark's Overview says what it covers, with Generate a new version", async () => {
    api.listGenieOneEvalScopes.mockResolvedValue({ built: true, data: [SCOPE_ROW] })
    const onOpenScopePlan = vi.fn()
    const onOpenScope = vi.fn()
    await show({ benchmarkId: "finance_revenue", benchmarkTab: "overview", onOpenScopePlan, onOpenScope })
    const covers = q("g1e-benchmark-covers")!
    expect(covers.textContent).toContain("What it covers")
    expect(q("g1e-benchmark-covers-scope-status")?.textContent).toContain("Thin")
    expect(q("g1e-benchmark-covers-scope-detail")?.textContent).toBe("14 questions, 3 held out")
    expect(q("g1e-benchmark-covers-scope-holds")?.textContent).toContain("6 tables")
    expect(q("g1e-benchmark-covers-versions")?.textContent).toBe("Picked assets, version 4 · benchmark version 1")
    await act(async () => q("g1e-benchmark-covers-generate")!.click())
    expect(onOpenScopePlan).toHaveBeenCalledWith("finance-revenue")
    await act(async () => q("g1e-benchmark-covers-edit")!.click())
    expect(onOpenScope).toHaveBeenCalledWith("finance-revenue")
  })
})
