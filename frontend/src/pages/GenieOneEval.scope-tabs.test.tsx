// @vitest-environment jsdom
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { CONFIG_EXAMPLE, settleLazyTabs } from "@/components/genie-one-eval/fixtures"
import { SCOPE_EXAMPLE, SCOPE_ID, SCOPE_SUMMARY_EXAMPLE } from "@/components/genie-one-eval/fixtures-m3"
import type { GenieOneEvalAccess } from "@/hooks/useGenieOneEvalAccess"
import { scopeBenchmarkId, type ScopeStep } from "@/lib/navigation"
import { WIZARD_STEPS } from "@/components/genie-one-eval/v2/new-scope/wizard-steps"

const api = vi.hoisted(() => ({
  listGenieOneEvalRuns: vi.fn(),
  listGenieOneEvalQuestionSets: vi.fn(),
  listGenieOneEvalScopes: vi.fn(),
  listGenieOneEvalScopeAssets: vi.fn(),
  getGenieOneEvalScope: vi.fn(),
  listBenchmarks: vi.fn(),  // BH-1 phase 1: the benchmark page's one reader
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))
// The Benchmark's own content is the scope lead's (v2/benchmark); this file checks the page around it.
const stubs = vi.hoisted(() => ({ benchmark: vi.fn(), results: vi.fn(), settings: vi.fn(), plan: vi.fn() }))
// The Plan grid's own content is PlanGrid's (plan/); this file checks where its Resolve sends the person.
vi.mock("@/components/genie-one-eval/plan/PlanGrid", () => ({
  PlanGrid: (props: Record<string, unknown>) => { stubs.plan(props); return <div data-testid="g1e-plan-stub" /> },
}))
// The Settings tab's own content is ScopeSettings' (v2/scope-page); this file checks the page around it.
vi.mock("@/components/genie-one-eval/v2/scope-page/ScopeSettings", () => ({
  ScopeSettings: (props: Record<string, unknown>) => { stubs.settings(props); return <h2 data-testid="g1e-scope-settings-stub">Settings</h2> },
}))
vi.mock("@/components/genie-one-eval/v2/benchmark/BenchmarkScreen", () => ({
  BenchmarkScreen: (props: Record<string, unknown>) => { stubs.benchmark(props); return <h2 data-testid="g1e-benchmark-stub">Benchmark</h2> },
}))
// The tabs' own content is ScopeResults' (v2/scope-page); this file checks the page around it.
vi.mock("@/components/genie-one-eval/v2/scope-page/ScopeResults", () => ({
  ScopeResults: (props: Record<string, unknown>) => { stubs.results(props); return <h2 data-testid="g1e-scope-results-stub">{String(props.tab)}</h2> },
}))

import { GenieOneEval } from "./GenieOneEval"

const built = <T,>(data: T) => ({ built: true as const, data })

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  api.listGenieOneEvalRuns.mockResolvedValue([])
  api.listGenieOneEvalQuestionSets.mockResolvedValue([])
  api.listGenieOneEvalScopes.mockResolvedValue(built([SCOPE_SUMMARY_EXAMPLE]))
  api.listGenieOneEvalScopeAssets.mockResolvedValue(built([]))
  api.getGenieOneEvalScope.mockResolvedValue(built(SCOPE_EXAMPLE))
  api.listBenchmarks.mockResolvedValue([{ benchmark_id: scopeBenchmarkId(SCOPE_ID), name: SCOPE_EXAMPLE.definition.name, owner: "owner@example.com",
    source: "generated", origin: "generated", question_set_ref: null, kind: null, scope_id: SCOPE_ID, latest_version: 1, created_at: "2026-11-05T09:52:00Z" }])
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

const access: GenieOneEvalAccess = { state: "ready", config: CONFIG_EXAMPLE, error: null, checking: false, recheck: vi.fn(async () => {}) }
const q = (id: string) => host.querySelector(`[data-testid="${id}"]`)
const crumbs = () => [...host.querySelectorAll('[data-testid="g1e-breadcrumb"] li:not([aria-hidden])')].map((li) => li.textContent)

const onOpenRun = vi.fn()
const onOpenSetup = vi.fn()
// BH-1 phase 1 (a BH-1 brief): the scope page's Overview, Runs, Benchmark, Fixes and Map are its
// generated benchmark's tabs now (Questions is the Benchmark, Coverage the Map); a scope keeps its Settings and wizard.
const KEY = scopeBenchmarkId(SCOPE_ID)
const NAME = SCOPE_EXAMPLE.definition.name
async function render(scopeStep: ScopeStep, onOpenBenchmarkTab = vi.fn(), onOpenScopeStep = vi.fn()) {
  await act(async () => root.render(
    <GenieOneEval access={access} onOpenRun={onOpenRun} onBackToRuns={vi.fn()} onOpenSetup={onOpenSetup} scopeId={SCOPE_ID} scopeStep={scopeStep}
      onOpenScopeStep={onOpenScopeStep} onOpenBenchmarkTab={onOpenBenchmarkTab} />,
  ))
  await settleLazyTabs()
  return onOpenBenchmarkTab
}
const lastProps = (stub: ReturnType<typeof vi.fn>) => stub.mock.calls.at(-1)![0] as Record<string, (...args: unknown[]) => void> & { tab?: string; scopeName?: string | null; access?: unknown }

describe("wi_ux2_27 (BH-1) the Overview and Runs are the scope's benchmark's (AC-WI-UX2-27.3, 27.4, restated)", () => {
  it.each([["overview", "Overview"], ["runs", "Runs"]] as const)("wi_ux2_27 %s sits under the benchmark's tab row, its tab current, its crumb %s", async (step, label) => {
    await render(step)
    expect(crumbs()).toEqual(["Genie One Eval", NAME, label])
    expect(q(`g1e-benchmark-tab-${step}`)?.getAttribute("aria-selected")).toBe("true")
    const panel = host.querySelector('[role="tabpanel"]')
    expect(panel?.getAttribute("aria-labelledby")).toBe(`g1e-benchmark-tab-${step}`)
    expect(panel?.contains(q("g1e-scope-results-stub"))).toBe(true)
    const props = lastProps(stubs.results)
    expect([props.tab, props.scopeName, props.access]).toEqual([step, NAME, access])
  })

  it("wi_ux2_27 each tab opens its benchmark tab; a run the tab starts or picks opens the run", async () => {
    const open = await render("overview")
    for (const t of ["runs", "questions", "overview"] as const) await act(async () => (q(`g1e-benchmark-tab-${t}`) as HTMLButtonElement).click())
    expect(open.mock.calls).toEqual([[KEY, "runs", undefined], [KEY, "questions", undefined], [KEY, "overview", undefined]])
    await act(async () => lastProps(stubs.results).onOpenRun("00000000-0000-4000-8000-000000000027"))
    expect(onOpenRun).toHaveBeenCalledWith("00000000-0000-4000-8000-000000000027")
    await act(async () => lastProps(stubs.results).onOpenSetup())
    expect(onOpenSetup).toHaveBeenCalledOnce()
  })

  it("wi_ux2_27 the Questions (the scope's Benchmark) get Run benchmark's wiring: access, the run it opens and setup", async () => {
    await render("benchmark")
    const props = lastProps(stubs.benchmark)
    expect(props.access).toBe(access)
    await act(async () => props.onOpenRun("00000000-0000-4000-8000-000000000027"))
    expect(onOpenRun).toHaveBeenCalledWith("00000000-0000-4000-8000-000000000027")
  })
})

describe("W2-1 (BH-1) Fixes and the Map are the benchmark's Fixes and Coverage; Settings stays the scope's", () => {
  it.each([["fixes", "fixes", "Fixes"], ["map", "coverage", "Coverage"]] as const)("W2-1 %s is the benchmark's %s tab, its crumb %s, on the scope's runs", async (step, tab, label) => {
    await render(step)
    expect(crumbs()).toEqual(["Genie One Eval", NAME, label])
    expect(q(`g1e-benchmark-tab-${tab}`)?.getAttribute("aria-selected")).toBe("true")
    const panel = host.querySelector('[role="tabpanel"]')
    expect(panel?.contains(q("g1e-scope-results-stub"))).toBe(true)
    expect(lastProps(stubs.results).tab).toBe(step)
  })

  it("W2-1 Settings is the scope's own screen, its crumb Settings under Benchmarks (UI-2), no tab row; Edit scope opens the wizard", async () => {
    const onOpenScope = vi.fn()
    await act(async () => root.render(
      <GenieOneEval access={access} onOpenRun={onOpenRun} onBackToRuns={vi.fn()} scopeId={SCOPE_ID} scopeStep="settings" onOpenScope={onOpenScope} onOpenScopeStep={vi.fn()} />,
    ))
    await settleLazyTabs()
    expect(crumbs()).toEqual(["Genie One Eval", "Benchmarks", "Generate from a scope", "Settings"])
    expect(q("g1e-scope-tabs")).toBeNull()
    expect(q("g1e-scope-settings-stub")).not.toBeNull()
    const props = lastProps(stubs.settings) as Record<string, unknown> & { onEditScope: () => void }
    expect([props.scopeId, props.access]).toEqual([SCOPE_ID, access])
    await act(async () => props.onEditScope())
    expect(onOpenScope).toHaveBeenCalledWith(SCOPE_ID)
  })

  it("W2-1 Fixes, Coverage and Settings open from the benchmark's row", async () => {
    const open = await render("overview")
    for (const t of ["fixes", "coverage", "settings"] as const) await act(async () => (q(`g1e-benchmark-tab-${t}`) as HTMLButtonElement).click())
    expect(open.mock.calls).toEqual([[KEY, "fixes", undefined], [KEY, "coverage", undefined], [KEY, "settings", undefined]])
  })
})

describe("A2 the Plan step's Resolve opens Choose, where the scope is saved and resolved (pre-walk review 2)", () => {
  it("A2 Resolve (and the scope check's way back) opens the scope's Choose step, never Access", async () => {
    const onOpenScope = vi.fn()
    const onOpenScopeStep = vi.fn()
    await act(async () => root.render(
      <GenieOneEval access={access} onOpenRun={vi.fn()} onBackToRuns={vi.fn()} scopeId={SCOPE_ID} scopeStep="plan"
        onOpenScope={onOpenScope} onOpenScopeStep={onOpenScopeStep} />,
    ))
    // The wizard and the Plan grid are lazy chunks: wait for both as the page would.
    for (let round = 0; round < 3; round++) {
      await act(async () => {
        await import("@/components/genie-one-eval/v2/new-scope/NewScopeWizard")
        await import("@/components/genie-one-eval/plan/PlanGrid")
      })
      for (let i = 0; i < 6; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
    }
    expect(q("g1e-plan-stub")).not.toBeNull()
    await act(async () => (stubs.plan.mock.calls.at(-1)![0] as { onBackToScope: () => void }).onBackToScope())
    expect(onOpenScope).toHaveBeenCalledWith(SCOPE_ID)
    expect(onOpenScopeStep).not.toHaveBeenCalledWith(SCOPE_ID, "access")
  })
})

describe("wi_ux2_27 (UI-2) from Benchmarks, a scope opens where its results are (the human, 2026-11-24 and 2026-12-08)", () => {
  async function openHome() {
    const onOpenScope = vi.fn()
    const onOpenBenchmarkTab = vi.fn()
    await act(async () => root.render(
      <GenieOneEval access={access} onOpenRun={vi.fn()} onBackToRuns={vi.fn()} onOpenScope={onOpenScope} onOpenBenchmarkTab={onOpenBenchmarkTab} />,
    ))
    await settleLazyTabs()
    return { onOpenScope, onOpenBenchmarkTab }
  }

  it("wi_ux2_27 a scope with a benchmark is that benchmark's card, and opens on its Overview", async () => {
    api.listGenieOneEvalScopes.mockResolvedValue(built([{ ...SCOPE_SUMMARY_EXAMPLE, benchmark_version: 1 }]))
    const { onOpenBenchmarkTab } = await openHome()
    expect(q("g1e-benchmarks-draft")).toBeNull()
    await act(async () => (q("g1e-benchmarks-open") as HTMLButtonElement).click())
    expect(onOpenBenchmarkTab.mock.calls).toEqual([[KEY, "overview", undefined]])
  })

  it("wi_ux2_27 a scope without a benchmark is a card Not generated yet, and Continue opens it in the wizard", async () => {
    api.listBenchmarks.mockResolvedValue([])
    api.listGenieOneEvalScopes.mockResolvedValue(built([{ ...SCOPE_SUMMARY_EXAMPLE, resolved: false, plan_version: null }]))
    const { onOpenScope } = await openHome()
    await act(async () => (q("g1e-benchmarks-continue") as HTMLButtonElement).click())
    expect(onOpenScope.mock.calls).toEqual([[SCOPE_SUMMARY_EXAMPLE.scope_id]])  // nothing done: step 1, Choose
  })

  // Continue resumes at the step the person left off, from what the scope holds.
  it.each([
    ["access", { resolved: true, plan_version: null }],
    ["plan", { resolved: true, plan_version: 1 }],
    ["review", { resolved: true, plan_version: 1, active: { kind: "generate" as const, run_id: "g-1", started_at: "2026-12-08T09:00:00Z" } }],
  ] as const)("ui2b Continue resumes at %s, the step the scope's own data says is next", async (step, over) => {
    api.listBenchmarks.mockResolvedValue([])
    api.listGenieOneEvalScopes.mockResolvedValue(built([{ ...SCOPE_SUMMARY_EXAMPLE, ...over }]))
    const onOpenScope = vi.fn()
    const onOpenScopeStep = vi.fn()
    const onOpenScopePlan = vi.fn()
    const onOpenScopeReview = vi.fn()
    await act(async () => root.render(
      <GenieOneEval access={access} onOpenRun={vi.fn()} onBackToRuns={vi.fn()} onOpenScope={onOpenScope} onOpenScopeStep={onOpenScopeStep}
        onOpenScopePlan={onOpenScopePlan} onOpenScopeReview={onOpenScopeReview} />,
    ))
    await settleLazyTabs()
    await act(async () => (q("g1e-benchmarks-continue") as HTMLButtonElement).click())
    const id = SCOPE_SUMMARY_EXAMPLE.scope_id
    if (step === "access") expect(onOpenScopeStep).toHaveBeenCalledWith(id, "access")
    if (step === "plan") expect(onOpenScopePlan).toHaveBeenCalledWith(id)
    if (step === "review") expect(onOpenScopeReview).toHaveBeenCalledWith(id)
    expect(onOpenScope).not.toHaveBeenCalled()
  })

  it("ui2b a resumed step keeps the earlier steps reachable: Back and the crumb to Benchmarks", async () => {
    const onBackToRuns = vi.fn()
    const onOpenScope = vi.fn()
    await act(async () => root.render(
      <GenieOneEval access={access} onOpenRun={vi.fn()} onBackToRuns={onBackToRuns} scopeId={SCOPE_ID} scopeStep="access"
        onOpenScope={onOpenScope} onOpenScopeStep={vi.fn()} />,
    ))
    await settleLazyTabs()
    expect(crumbs()).toEqual(["Genie One Eval", "Benchmarks", "Generate from a scope", "Check access"])
    await act(async () => (q("g1e-wizard-back") as HTMLButtonElement).click())
    expect(onOpenScope).toHaveBeenCalledWith(SCOPE_ID)  // Back from Access is Choose
    await act(async () => [...host.querySelectorAll<HTMLAnchorElement>('[data-testid="g1e-breadcrumb"] a')].find((a) => a.textContent === "Benchmarks")!.click())
    expect(onBackToRuns).toHaveBeenCalledOnce()
  })
})

describe("wi_ux2_13 (BH-1) a scope's Benchmark is its benchmark's Questions (AC-WI-UX2-13.1, restated)", () => {
  it("wi_ux2_13 the breadcrumb reads Genie One Eval › {Benchmark} › Questions", async () => {
    await render("benchmark")
    expect(crumbs()).toEqual(["Genie One Eval", NAME, "Questions"])
  })

  it("wi_ux2_13 the Questions sit under the benchmark's tab row, its tab current", async () => {
    await render("benchmark")
    expect(q("g1e-benchmark-tabs")).not.toBeNull()
    expect(q("g1e-benchmark-tab-questions")?.getAttribute("aria-selected")).toBe("true")
    const panel = host.querySelector('[role="tabpanel"]')
    expect(panel?.getAttribute("aria-labelledby")).toBe("g1e-benchmark-tab-questions")
    expect(panel?.contains(q("g1e-benchmark-stub"))).toBe(true)
  })

  it("wi_ux2_13 the first Plan has no empty shortcut to a benchmark before one is generated", async () => {
    api.listGenieOneEvalScopes.mockResolvedValue(built([{ ...SCOPE_SUMMARY_EXAMPLE, benchmark_version: null }]))
    await render("plan")
    expect(q("g1e-scope-open-settings")).not.toBeNull()
    expect(q("g1e-scope-open-benchmark")).toBeNull()
    expect(api.listGenieOneEvalScopes).toHaveBeenCalledOnce()
  })

  it("wi_ux2_13 the scope's other steps keep their step crumb, under Benchmarks (UI-2), and no tab row; Its benchmark opens its Questions", async () => {
    api.listGenieOneEvalScopes.mockResolvedValue(built([{ ...SCOPE_SUMMARY_EXAMPLE, benchmark_version: 1 }]))
    const open = await render("plan")
    expect(crumbs()).toEqual(["Genie One Eval", "Benchmarks", "Generate from a scope", "Plan questions"])
    expect(q("g1e-scope-tabs")).toBeNull()
    await act(async () => (q("g1e-scope-open-benchmark") as HTMLButtonElement).click())
    expect(open).toHaveBeenCalledWith(KEY, "questions", undefined)
  })

  it.each(WIZARD_STEPS.map((s) => [s.step, s.name] as const))("lane Q26i (review 2 A9) the wizard's %s step's crumb is its pill's name, %s", async (step, name) => {
    await render(step)
    // No Benchmarks › <scope> crumb; the step's pill name under Generate from a scope.
    expect(crumbs()).toEqual(["Genie One Eval", "Benchmarks", "Generate from a scope", name])
  })

  it.each([[null, false], [SCOPE_EXAMPLE.plan, true]] as const)("lane Q26i (review 2 A16) the wizard's Run pill opens only with a plan (plan %#)", async (plan, opens) => {
    api.getGenieOneEvalScope.mockResolvedValue(built({ ...SCOPE_EXAMPLE, plan }))
    await render("access")
    const run = [...host.querySelectorAll<HTMLElement>('[data-testid="g1e-wizard-step"]')].at(-1)!
    expect(run.querySelector("button") != null).toBe(opens)
  })

  it("wi_ux2_13 until its benchmark is read, the crumb names none, never a guess", async () => {
    api.listBenchmarks.mockReturnValue(new Promise(() => {}))
    await render("benchmark")
    expect(crumbs()).toEqual(["Genie One Eval", "Benchmarks"])
  })

  it("wi_ux2_13 a new scope has no scope crumb", async () => {
    await act(async () => root.render(<GenieOneEval access={access} onOpenRun={vi.fn()} onBackToRuns={vi.fn()} newScope />))
    expect(crumbs()).toEqual(["Genie One Eval", "Benchmarks", "Generate from a scope"])
    expect(api.getGenieOneEvalScope).not.toHaveBeenCalled()
  })
})
