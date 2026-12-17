// @vitest-environment jsdom
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { ApiError } from "@/lib/api"
import { CONFIG_EXAMPLE, settleLazyTabs } from "@/components/genie-one-eval/fixtures"
import { PLAN_CELLS, PLAN_EXAMPLE, SCOPE_EXAMPLE, SCOPE_ID, SCOPE_SUMMARY_EXAMPLE, costEstimate, scope } from "@/components/genie-one-eval/fixtures-m3"
import type { GenieOneEvalAccess } from "@/hooks/useGenieOneEvalAccess"
import { STALE_TEXT } from "@/lib/genie-one-eval-scope"
import { RECHECKING_TEXT } from "@/components/genie-one-eval/scope/scope-copy"
import { deferred } from "@/components/genie-one-eval/scope/test-dom"
import type { ScopeStep } from "@/lib/navigation"
import type { Plan, SavePlanRequest, ScopeCheck } from "@/types"

const api = vi.hoisted(() => ({
  listBenchmarks: vi.fn(),
  listGenieOneEvalRuns: vi.fn(),
  listGenieOneEvalQuestionSets: vi.fn(),
  listGenieOneEvalScopes: vi.fn(),
  listGenieOneEvalScopeAssets: vi.fn(),
  getGenieOneEvalScope: vi.fn(),
  getGenieOneEvalScopeAccess: vi.fn(),
  listGenieOneEvalScopePersonas: vi.fn(),
  listGenieOneEvalScopeBenchmarks: vi.fn(),
  getGenieOneEvalLatestGenerateRun: vi.fn(),
  getGenieOneEvalScopePlan: vi.fn(),
  getGenieOneEvalScopeEstimate: vi.fn(),
  saveGenieOneEvalScopePlan: vi.fn(),
  proposeGenieOneEvalScopePlanFromBrief: vi.fn(),
  startGenieOneEvalGenerate: vi.fn(),
  resolveGenieOneEvalScope: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { GenieOneEval } from "./GenieOneEval"

const built = <T,>(data: T) => ({ built: true as const, data })
const NOT_BUILT = { built: false as const, detail: "Not built yet" }

// The saved plan has a seeded metric view and an agent handoff. Only the metric needs checks and repairs.
function savedEstimate({ version = 2, planVersion = 1, cells = PLAN_CELLS } = {}) {
  const questions = cells.reduce((sum, cell) => sum + cell.target_count, 0)
  const repeats = 2
  const personas = 1
  const metric = cells.find((cell) => cell.route_type === "metric_view")!
  const handoff = cells.find((cell) => cell.route_type === "agent_handoff")!
  const keyed = metric.target_count
  const phrasing = Math.max(0, keyed - metric.seeds.length) + Number(handoff.target_count > 0)
  return costEstimate({
    scope_version: version, plan_version: planVersion, questions, repeats, personas, asks: questions * repeats * (1 + personas),
    model_calls: { planning: 0, phrasing, corroboration: 0, round_trip: keyed, quality: keyed, repair: 3 * keyed, rubric: 0 },
  })
}

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  // The Benchmarks list reads GET /scopes once its first paint answers.
  api.listBenchmarks.mockResolvedValue([])
  api.listGenieOneEvalRuns.mockResolvedValue([])
  api.listGenieOneEvalQuestionSets.mockResolvedValue([])
  // The scope's row agrees with SCOPE_EXAMPLE: version 2, plan v1.
  api.listGenieOneEvalScopes.mockResolvedValue(built([SCOPE_SUMMARY_EXAMPLE]))
  api.listGenieOneEvalScopeAssets.mockResolvedValue(built([]))
  api.getGenieOneEvalScope.mockResolvedValue(built(SCOPE_EXAMPLE))
  api.getGenieOneEvalScopeAccess.mockResolvedValue(built({ scope_id: SCOPE_ID, scope_version: 2, identity: "observed", assets: [] }))
  api.listGenieOneEvalScopePersonas.mockResolvedValue(built({ scope_id: SCOPE_ID, personas: [] }))
  api.listGenieOneEvalScopeBenchmarks.mockResolvedValue(built([]))
  api.getGenieOneEvalLatestGenerateRun.mockResolvedValue(NOT_BUILT)
  api.getGenieOneEvalScopePlan.mockResolvedValue(built(PLAN_EXAMPLE))
  api.getGenieOneEvalScopeEstimate.mockResolvedValue(NOT_BUILT)
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

const access: GenieOneEvalAccess = { state: "ready", config: CONFIG_EXAMPLE, error: null, checking: false, recheck: vi.fn(async () => {}) }

async function render(scopeId?: string, scopeStep?: ScopeStep, handlers: { onOpenScope?: () => void; onBackToRuns?: () => void; newScope?: boolean } = {}) {
  await act(async () => root.render(
    <GenieOneEval
      access={access}
      onOpenRun={vi.fn()}
      onBackToRuns={handlers.onBackToRuns ?? vi.fn()}
      scopeId={scopeId}
      scopeStep={scopeStep}
      newScope={handlers.newScope}
      onOpenScope={handlers.onOpenScope ?? vi.fn()}
      onOpenScopePlan={vi.fn()}
    />,
  ))
  await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
  await settleLazyTabs()
}
const q = (testId: string) => host.querySelector(`[data-testid="${testId}"]`)

describe("one current scope per validation cycle", () => {
  const run = () => [...host.querySelectorAll('[data-testid="g1e-wizard-step"]')].at(-1)?.querySelector("button")
  it.each(["scope", "access", "plan"] as const)("%s hands a current 403 to the page without another read", async (step) => {
    api.getGenieOneEvalScope.mockRejectedValueOnce(new ApiError("denied", 403))
    await render(SCOPE_ID, step)
    expect(q("g1e-no-access")).not.toBeNull()
    expect(api.getGenieOneEvalScope).toHaveBeenCalledTimes(1)
    expect(api.getGenieOneEvalScopeAccess).not.toHaveBeenCalled()
    expect(api.getGenieOneEvalScopePlan).not.toHaveBeenCalled()
  })

  it.each(["access", "plan"] as const)("%s shares its pending read with the step pills and the whole step", async (step) => {
    const held = deferred<unknown>()
    api.getGenieOneEvalScope.mockReturnValue(held.promise)
    await render(SCOPE_ID, step)
    expect(q(`g1e-${step === "plan" ? "scope-plan" : "access"}-loading`)).not.toBeNull()
    expect(api.getGenieOneEvalScope).toHaveBeenCalledTimes(1)
    expect(api.listGenieOneEvalScopes).toHaveBeenCalledTimes(step === "plan" ? 1 : 0)
    expect(api.getGenieOneEvalScopeAccess).not.toHaveBeenCalled()
    expect(api.getGenieOneEvalScopePlan).not.toHaveBeenCalled()
    await act(async () => held.resolve(built(step === "plan" ? SCOPE_EXAMPLE : scope({ plan: null }))))
    await settleLazyTabs()
    if (step === "access") {
      expect(q("g1e-persona-setup-scope")?.textContent).toContain(SCOPE_EXAMPLE.definition.name)
      expect(api.getGenieOneEvalScopeAccess).toHaveBeenCalledTimes(1)
      expect(api.listGenieOneEvalScopePersonas).toHaveBeenCalledTimes(1)
      expect(run()).toBeNull()
    } else {
      expect(q("g1e-plan-grid")).not.toBeNull()
      expect(api.getGenieOneEvalScopeEstimate).toHaveBeenCalledTimes(1)
      expect(run()).not.toBeNull()
    }
    expect(api.getGenieOneEvalScope).toHaveBeenCalledTimes(1)
  })

  it("ignores a late Plan reply after changing scope and step", async () => {
    const old = deferred<unknown>()
    api.getGenieOneEvalScope.mockReturnValueOnce(old.promise).mockResolvedValue(built(scope({ plan: null })))
    await render("older", "plan")
    await render(SCOPE_ID, "access")
    await act(async () => old.reject(new ApiError("late", 403)))
    expect(q("g1e-access")).not.toBeNull()
    expect(run()).toBeNull()
    expect(api.getGenieOneEvalScopePlan).not.toHaveBeenCalled()
    expect(api.getGenieOneEvalScope).toHaveBeenCalledTimes(2)
  })

  it("retries only the failed read for ordinary scope and access errors", async () => {
    api.getGenieOneEvalScope.mockRejectedValueOnce(new ApiError("error", 500))
    api.getGenieOneEvalScopeAccess.mockRejectedValueOnce(new ApiError("error", 500))
    await render(SCOPE_ID, "access")
    expect(q("g1e-access-error")).not.toBeNull()
    await act(async () => q("g1e-access-error")!.querySelector("button")!.click())
    expect(api.getGenieOneEvalScope).toHaveBeenCalledTimes(2)
    expect(q("g1e-access-count")).toBeNull()
    await act(async () => (q("g1e-access-retry") as HTMLButtonElement).click())
    expect(api.getGenieOneEvalScopeAccess).toHaveBeenCalledTimes(2)
    expect(api.getGenieOneEvalScope).toHaveBeenCalledTimes(2)
  })

  it("revalidates scope before Access when another save lands between the reads", async () => {
    api.getGenieOneEvalScopeAccess.mockResolvedValue(built({ scope_id: SCOPE_ID, scope_version: 3, identity: "observed", assets: [] }))
    await render(SCOPE_ID, "access")
    expect(q("g1e-access-count")).toBeNull()
    expect(api.getGenieOneEvalScope).toHaveBeenCalledTimes(1)
    expect(api.getGenieOneEvalScopeAccess).toHaveBeenCalledTimes(1)

    const current = deferred<unknown>()
    api.getGenieOneEvalScope.mockReturnValue(current.promise)
    await act(async () => (q("g1e-access-retry") as HTMLButtonElement).click())
    expect(api.getGenieOneEvalScope).toHaveBeenCalledTimes(2)
    expect(api.getGenieOneEvalScopeAccess).toHaveBeenCalledTimes(1)
    expect(q("g1e-access-loading")).not.toBeNull()
    await act(async () => current.resolve(built(scope({
      version: 3,
      definition: { ...SCOPE_EXAMPLE.definition, version: 3, name: "Updated scope" },
      resolution: { ...SCOPE_EXAMPLE.resolution!, scope_version: 3 },
      readiness: { ...SCOPE_EXAMPLE.readiness!, scope_version: 3 },
      plan: null,
    }))))
    expect(q("g1e-access-error")).toBeNull()
    expect(q("g1e-access-count")).not.toBeNull()
    expect(q("g1e-persona-setup-scope")?.textContent).toContain("Updated scope")
    expect(run()).toBeNull()
    expect(api.getGenieOneEvalScope).toHaveBeenCalledTimes(2)
    expect(api.getGenieOneEvalScopeAccess).toHaveBeenCalledTimes(2)
  })
})

describe("wi_m3g_16 the page's scope screens (A-06, AC-12, AC-13)", () => {
  it("wi_m3g_16 (BH-1) Scopes, a library of its own, lists the scopes and shows no scope screen", async () => {
    // The lead's BH-1 brief: no Scopes list on Home; the scopes are a library behind a quiet link.
    await act(async () => root.render(<GenieOneEval access={access} onOpenRun={vi.fn()} onBackToRuns={vi.fn()} scopes />))
    await settleLazyTabs()
    expect(api.listGenieOneEvalScopes).toHaveBeenCalledTimes(1)
    expect(q("g1e-scope-screen")).toBeNull()
  })

  it("wi_m3g_16 creating a scope is its own route state: the picker for a new scope, reading no scope (review r1 P1-4)", async () => {
    await render(undefined, undefined, { newScope: true })
    expect(q("g1e-scope-screen")).not.toBeNull()
    expect(q("g1e-scope-name")).not.toBeNull()
    expect(api.getGenieOneEvalScope).not.toHaveBeenCalled()
    expect(api.getGenieOneEvalScopePlan).not.toHaveBeenCalled()
  })

  it("wi_ux2_11 (UI-2) New scope sits under the breadcrumb Genie One Eval › Benchmarks › Generate from a scope (AC-WI-UX2-11.1)", async () => {
    await render(undefined, undefined, { newScope: true })
    const crumbs = [...host.querySelectorAll('[data-testid="g1e-breadcrumb"] li:not([aria-hidden])')].map((li) => li.textContent)
    expect(crumbs).toEqual(["Genie One Eval", "Benchmarks", "Generate from a scope"])
    expect(host.querySelector('[data-testid="g1e-breadcrumb"] [aria-current="page"]')?.textContent).toBe("Generate from a scope")
  })

  // Regression: `new` is a valid scope ID, so a scope named `new` reopens and plans.
  const NAMED_NEW = scope({
    scope_id: "new",
    definition: { ...SCOPE_EXAMPLE.definition, scope_id: "new" },
    resolution: { ...SCOPE_EXAMPLE.resolution!, scope_id: "new" },
    readiness: { ...SCOPE_EXAMPLE.readiness!, scope_id: "new" },
    plan: { ...PLAN_EXAMPLE, scope_id: "new" },
  })
  it("wi_m3g_16 a scope named new reopens in the picker as that scope", async () => {
    api.getGenieOneEvalScope.mockResolvedValue(built(NAMED_NEW))
    api.listGenieOneEvalScopes.mockResolvedValue(built([{ ...SCOPE_SUMMARY_EXAMPLE, scope_id: "new" }]))
    await render("new", "scope")
    expect(api.getGenieOneEvalScope).toHaveBeenCalledWith("new")
    expect(q("g1e-scope-header-id")?.textContent).toBe("new")
    expect(q("g1e-scope-name")).toBeNull()
  })
  it("wi_m3g_16 a scope named new plans", async () => {
    api.getGenieOneEvalScope.mockResolvedValue(built(NAMED_NEW))
    api.listGenieOneEvalScopes.mockResolvedValue(built([{ ...SCOPE_SUMMARY_EXAMPLE, scope_id: "new" }]))
    api.getGenieOneEvalScopePlan.mockResolvedValue(built({ ...PLAN_EXAMPLE, scope_id: "new" }))
    await render("new", "plan")
    expect(api.getGenieOneEvalScopePlan).toHaveBeenCalledWith("new")
    expect(q("g1e-plan-grid")).not.toBeNull()
  })

  it("wi_m3g_16 the plan step reads the scope, then mounts the grid on its version", async () => {
    await render(SCOPE_ID, "plan")
    expect(api.getGenieOneEvalScope).toHaveBeenCalledWith(SCOPE_ID)
    expect(api.getGenieOneEvalScopePlan).toHaveBeenCalledWith(SCOPE_ID)
    expect(q("g1e-plan-grid")).not.toBeNull()
  })

  // The plan step needs the scope's row to expect the next plan_version exactly; any row that doesn't agree fails closed.
  it.each<[string, unknown[]]>([
    ["no row", []],
    ["two rows", [SCOPE_SUMMARY_EXAMPLE, SCOPE_SUMMARY_EXAMPLE]],
    ["another version", [{ ...SCOPE_SUMMARY_EXAMPLE, version: 3 }]],
    ["another plan_version than the version's plan", [{ ...SCOPE_SUMMARY_EXAMPLE, plan_version: 2 }]],
    ["a malformed row", [{ ...SCOPE_SUMMARY_EXAMPLE, version: "2" }]],
  ])("wi_m3g_16 the plan step with %s in GET /scopes is the failure state, and no grid", async (_label, rows) => {
    api.listGenieOneEvalScopes.mockResolvedValue(built(rows))
    await render(SCOPE_ID, "plan")
    expect(q("g1e-scope-plan-error")?.textContent).toContain("Couldn't load the scope.")
    expect(api.getGenieOneEvalScopePlan).not.toHaveBeenCalled()
  })

  it("wi_m3g_16 a scope reply for another scope fails closed and never mounts the grid", async () => {
    api.getGenieOneEvalScope.mockResolvedValue(built(scope({ scope_id: "other-scope" })))
    await render(SCOPE_ID, "plan")
    expect(q("g1e-scope-plan-error")?.textContent).toContain("Couldn't load the scope.")
    expect(api.getGenieOneEvalScopePlan).not.toHaveBeenCalled()
  })

  it.each<[string, () => void, string, string]>([
    ["501", () => api.getGenieOneEvalScope.mockResolvedValue(NOT_BUILT), "g1e-scope-plan-not-built", "The app can't show scopes yet."], // review 2, S10
    ["404", () => api.getGenieOneEvalScope.mockRejectedValue(new ApiError("Not Found", 404)), "g1e-scope-plan-not-found", "This scope wasn't found."],
    ["500", () => api.getGenieOneEvalScope.mockRejectedValue(new ApiError("<b>boom</b>", 500)), "g1e-scope-plan-error", "Couldn't load the scope."],
  ])("wi_m3g_16 the plan step's scope read shows its state for a %s, and no grid", async (_code, arrange, testId, copy) => {
    arrange()
    await render(SCOPE_ID, "plan")
    expect(q(testId)?.textContent).toContain(copy)
    expect(host.textContent).not.toContain("boom")
    expect(api.getGenieOneEvalScopePlan).not.toHaveBeenCalled()
  })

  it("wi_m3g_16 Try again reads the scope once more", async () => {
    api.getGenieOneEvalScope.mockRejectedValueOnce(new ApiError("boom", 500))
    await render(SCOPE_ID, "plan")
    const before = api.getGenieOneEvalScope.mock.calls.length
    await act(async () => { (q("g1e-scope-plan-retry") as HTMLButtonElement).click() })
    await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
    expect(api.getGenieOneEvalScope).toHaveBeenCalledTimes(before + 1)
    expect(api.getGenieOneEvalScopePlan).toHaveBeenCalledTimes(1)
  })

  it("wi_m3g_16 L3-9 the breadcrumb's Genie One Eval is the one way back from a scope screen: no second back button", async () => {
    const onBackToRuns = vi.fn()
    await render(SCOPE_ID, "scope", { onBackToRuns })
    expect(q("g1e-scope-back")).toBeNull()
    const crumb = [...document.querySelectorAll<HTMLAnchorElement>('[data-testid="g1e-breadcrumb"] a')].find((a) => a.textContent === "Genie One Eval")!
    await act(async () => { crumb.dispatchEvent(new MouseEvent("click", { bubbles: true, cancelable: true, button: 0 })) })
    expect(onBackToRuns).toHaveBeenCalledTimes(1)
  })
})

describe("leaving the plan", () => {
  const click = (element: Element | null) => act(async () => { (element as HTMLElement).click() })
  const fill = async (id: string, value: string) => {
    const input = q(id)!
    Object.getOwnPropertyDescriptor(Object.getPrototypeOf(input), "value")!.set!.call(input, value)
    await act(async () => { input.dispatchEvent(new Event("input", { bubbles: true })) })
    return input as HTMLInputElement
  }
  const unloading = () => !window.dispatchEvent(new Event("beforeunload", { cancelable: true }))
  afterEach(() => { vi.unstubAllGlobals() })

  it("protects changed counts on Back, the breadcrumbs and Chat; Escape stays without a read or write", async () => {
    const leave = vi.fn()
    await render(SCOPE_ID, "plan", { onBackToRuns: leave })
    expect(unloading()).toBe(false)
    const cell = PLAN_CELLS[0]
    const count = await fill(`g1e-plan-count-${cell.asset_ref}-${cell.shape}`, "7")
    const back = q("g1e-wizard-back") as HTMLButtonElement
    back.focus()
    await click(back)
    expect(q("g1e-wizard-unsaved")?.textContent).toContain("plan")
    expect(document.activeElement).toBe(q("g1e-wizard-unsaved-stay"))
    await act(async () => { document.activeElement!.dispatchEvent(new KeyboardEvent("keydown", { key: "Escape", bubbles: true })) })
    expect(document.activeElement).toBe(back)
    await click(q("g1e-face-chat"))
    expect(q("g1e-wizard-unsaved")).not.toBeNull()
    await click(q("g1e-wizard-unsaved-stay"))
    const crumb = [...q("g1e-breadcrumb")!.querySelectorAll("a")].find((a) => a.textContent === "Benchmarks")!
    await click(crumb)
    expect(leave).not.toHaveBeenCalled()
    expect(count.isConnected && count.value).toBe("7")
    expect(api.getGenieOneEvalScopePlan).toHaveBeenCalledTimes(1)
    expect(unloading()).toBe(true)
    await click(q("g1e-wizard-unsaved-leave"))
    expect(leave).toHaveBeenCalledOnce()
    expect(api.saveGenieOneEvalScopePlan).not.toHaveBeenCalled()
    expect(api.startGenieOneEvalGenerate).not.toHaveBeenCalled()
  })

  it.each(["brief", "rubric"])("protects an unfinished %s and identifies what Generate will omit", async (field) => {
    await render(SCOPE_ID, "plan")
    const id = `g1e-plan-${field}-input`
    const original = (q(id) as HTMLInputElement).value
    await fill(id, "Always include the quarter")
    expect(unloading()).toBe(true)
    expect(q("g1e-plan-unapplied")?.textContent).toContain(field === "brief" ? "Apply" : "Add")
    await click(q("g1e-scope-open-settings"))
    expect(q("g1e-wizard-unsaved")).not.toBeNull()
    await click(q("g1e-wizard-unsaved-stay"))
    await fill(id, original)
    expect(unloading()).toBe(false)
    expect(q("g1e-plan-unapplied")).toBeNull()
  })

  it("confirms only cancellable same-document history traversal while dirty; clears the listener on exit", async () => {
    const navigation = new EventTarget()
    const confirm = vi.fn().mockReturnValue(false)
    vi.stubGlobal("navigation", navigation)
    vi.stubGlobal("confirm", confirm)
    const prevented = (navigationType = "traverse", sameDocument = true, cancelable = true) => !navigation.dispatchEvent(
      Object.assign(new Event("navigate", { cancelable }), { navigationType, destination: { sameDocument } }))
    await render(SCOPE_ID, "plan")
    expect(prevented()).toBe(false)
    await fill("g1e-plan-rubric-input", "Always include the quarter")
    await click(q("g1e-plan-rubric-add"))
    expect(prevented("push")).toBe(false)
    expect(prevented("traverse", false)).toBe(false)
    expect(prevented("traverse", true, false)).toBe(false)
    expect(confirm).not.toHaveBeenCalled()
    expect(prevented()).toBe(true)
    expect(confirm).toHaveBeenCalledOnce()
    confirm.mockReturnValueOnce(true)
    expect(prevented()).toBe(false)
    await render(SCOPE_ID, "access")
    expect(prevented()).toBe(false)
    expect(unloading()).toBe(false)
    expect(confirm).toHaveBeenCalledTimes(2)
  })
})

// F-092-6, the plan step:er's concurrent plan probe
// (scratch/reviewer/f092-r2-concurrent-recovery-*-e08168bf.log) and one regression per plan boundary.
// The server is one another writer advances: a plan save stores the next scope and plan versions.
describe("wi_m3g_16 P1-6 the plan step recovers from a refusal only by a validated full reload", () => {
  const MV_CELL = PLAN_CELLS[0].cell_id
  /** The server's state: the latest scope version and its plan's version, and the plan's cells. */
  function server(start: { version: number; planVersion: number }) {
    const state = { ...start, cells: PLAN_CELLS as Plan["cells"] }
    const planNow = (): Plan => ({ ...PLAN_EXAMPLE, scope_version: state.version, plan_version: state.planVersion, cells: state.cells })
    api.getGenieOneEvalScope.mockImplementation(async () => built(scope({
      version: state.version,
      definition: { ...SCOPE_EXAMPLE.definition, version: state.version },
      resolution: { ...SCOPE_EXAMPLE.resolution!, scope_version: state.version },
      readiness: { ...SCOPE_EXAMPLE.readiness!, scope_version: state.version },
      plan: planNow(),
    })))
    api.listGenieOneEvalScopes.mockImplementation(async () => built([{ ...SCOPE_SUMMARY_EXAMPLE, version: state.version, plan_version: state.planVersion }]))
    api.getGenieOneEvalScopePlan.mockImplementation(async () => built(planNow()))
    api.getGenieOneEvalScopeEstimate.mockImplementation(async () => built(savedEstimate(state)))
    api.saveGenieOneEvalScopePlan.mockImplementation(async (_id: string, request: SavePlanRequest) => {
      state.version += 1
      state.planVersion += 1
      state.cells = request.cells
      return built({ ...planNow(), source: request.source, brief: request.brief ?? null, rubric_items: request.rubric_items ?? [] })
    })
    api.proposeGenieOneEvalScopePlanFromBrief.mockImplementation(async (_id: string, brief: string) =>
      built({ ...planNow(), plan_version: null, source: "brief", brief }))
    api.startGenieOneEvalGenerate.mockResolvedValue(built({ generate_run_id: "g-1", job_run_id: 1 }))
    return state
  }
  /** PUT /plan, POST /plan/brief and POST /generate sent so far. */
  const writes = () => api.saveGenieOneEvalScopePlan.mock.calls.length + api.proposeGenieOneEvalScopePlanFromBrief.mock.calls.length + api.startGenieOneEvalGenerate.mock.calls.length
  const button = (testId: string) => q(testId) as HTMLButtonElement | null
  async function press(testId: string) {
    const el = button(testId)
    expect(el, testId).not.toBeNull()
    await act(async () => { el!.click() })
    await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
  }
  async function type(testId: string, value: string) {
    const el = q(testId) as HTMLInputElement | HTMLTextAreaElement
    const proto = el instanceof HTMLTextAreaElement ? HTMLTextAreaElement.prototype : HTMLInputElement.prototype
    Object.getOwnPropertyDescriptor(proto, "value")!.set!.call(el, value)
    await act(async () => { el.dispatchEvent(new Event("input", { bubbles: true })) })
  }
  /** Stale: the copy, and every write closed; pressing them sends nothing. */
  async function expectStaleAndClosed() {
    expect(q("g1e-plan-stale-text")?.textContent).toBe(STALE_TEXT)
    const before = writes()
    for (const id of ["g1e-plan-brief-submit", "g1e-plan-generate"]) {
      if (button(id)) {
        expect(button(id)!.disabled, id).toBe(true)
        await press(id)
      }
    }
    expect(writes()).toBe(before)
    return before
  }
  /** After Load the latest: the latest opens, validated, with no write in between and the actions open. */
  async function loadLatestAndExpectOpen(writesAtRefusal: number, label: string, hasDraft = false) {
    await press("g1e-plan-load-latest")
    if (hasDraft) {
      expect(q("g1e-wizard-unsaved")?.textContent).toContain("description")
      expect(api.getGenieOneEvalScopePlan).toHaveBeenCalledTimes(1)
      await press("g1e-wizard-unsaved-leave")
    }
    expect(writes()).toBe(writesAtRefusal)
    expect(q("g1e-plan-stale")).toBeNull()
    expect(q("g1e-plan-grid")).not.toBeNull()
    expect(q("g1e-plan-label")?.textContent).toBe(label)
    expect(button("g1e-plan-generate")!.disabled).toBe(false)
  }

  it("wi_m3g_16 regression (the reviewer's concurrent plan probe): a save refused after another writer, Load the latest opens the latest plan, no write between, and the edit kept", async () => {
    const state = server({ version: 2, planVersion: 1 })
    await render(SCOPE_ID, "plan")
    expect(q("g1e-plan-label")?.textContent).toBe("Plan v1")
    // Another writer saves first: the server is at scope 3, plan 2.
    state.version = 3
    state.planVersion = 2
    await type(`g1e-plan-count-${PLAN_CELLS[0].asset_ref}-${PLAN_CELLS[0].shape}`, "7")
    await press("g1e-plan-generate")  /* Generate saves first */
    expect(api.saveGenieOneEvalScopePlan).toHaveBeenCalledTimes(1)
    const atRefusal = await expectStaleAndClosed()
    // The probe's Try again reread against the old versions and failed for good: no Try again now.
    expect(q("g1e-plan-rejected-retry")).toBeNull()
    expect(q("g1e-plan-retry")).toBeNull()
    await loadLatestAndExpectOpen(atRefusal, "Plan v3")
    expect(api.getGenieOneEvalScopeEstimate).toHaveBeenLastCalledWith(SCOPE_ID, 3)
    expect(q("g1e-plan-estimate-line")?.textContent).toContain("10 questions")
    expect(q("g1e-plan-limits")?.textContent).toContain("40 of 2000 asks")
    // The edit is kept, listed, and not applied or sent.
    expect(q("g1e-plan-carried-list-item")?.getAttribute("data-cell-id")).toBe(MV_CELL)
    expect(api.saveGenieOneEvalScopePlan).toHaveBeenCalledTimes(1)
  })

  it("wi_m3g_16 boundary plan read: a plan of another version than the scope is stale, and Load the latest opens the latest", async () => {
    const state = server({ version: 2, planVersion: 1 })
    // Another writer between the scope read and the plan read.
    api.getGenieOneEvalScopePlan.mockImplementationOnce(async () => built({ ...PLAN_EXAMPLE, scope_version: 3, plan_version: 2 }))
    await render(SCOPE_ID, "plan")
    expect(q("g1e-plan-grid")).toBeNull()
    const atRefusal = await expectStaleAndClosed()
    state.version = 3
    state.planVersion = 2
    await loadLatestAndExpectOpen(atRefusal, "Plan v2")
  })

  it("wi_m3g_16 boundary brief plan: a brief plan of another version is stale, never re-sent, and Load the latest opens the latest", async () => {
    server({ version: 2, planVersion: 1 })
    api.proposeGenieOneEvalScopePlanFromBrief.mockImplementationOnce(async (_id: string, brief: string) =>
      built({ ...PLAN_EXAMPLE, scope_version: 999, plan_version: null, source: "brief", brief }))
    await render(SCOPE_ID, "plan")
    await type("g1e-plan-brief-input", "Revenue by region")
    await press("g1e-plan-brief-submit")
    expect(api.proposeGenieOneEvalScopePlanFromBrief).toHaveBeenCalledTimes(1)
    const atRefusal = await expectStaleAndClosed()
    await loadLatestAndExpectOpen(atRefusal, "Plan v1", true)
    expect(api.proposeGenieOneEvalScopePlanFromBrief).toHaveBeenCalledTimes(1)
  })

  it("wi_m3g_16 boundary estimate: an estimate of another version is stale, and Load the latest opens the latest with its own estimate", async () => {
    server({ version: 2, planVersion: 1 })
    api.getGenieOneEvalScopeEstimate.mockResolvedValueOnce(built(savedEstimate({ version: 999 })))
    await render(SCOPE_ID, "plan")
    expect(q("g1e-plan-estimate")).toBeNull()
    const atRefusal = await expectStaleAndClosed()
    await loadLatestAndExpectOpen(atRefusal, "Plan v1")
    expect(q("g1e-plan-estimate")).not.toBeNull()
  })

  it("wi_m3g_16 a reload that doesn't validate stays stale, closed, with Load the latest the only way out", async () => {
    const state = server({ version: 2, planVersion: 1 })
    api.getGenieOneEvalScopeEstimate.mockResolvedValueOnce(built(savedEstimate({ version: 999 })))
    await render(SCOPE_ID, "plan")
    const atRefusal = await expectStaleAndClosed()
    // The reload's scopes row disagrees with the scope: refused, so still stale and closed.
    api.listGenieOneEvalScopes.mockImplementationOnce(async () => built([{ ...SCOPE_SUMMARY_EXAMPLE, version: state.version + 1 }]))
    await press("g1e-plan-load-latest")
    expect(q("g1e-plan-stale-text")?.textContent).toBe(STALE_TEXT)
    expect(q("g1e-plan-grid")).toBeNull()
    expect(q("g1e-scope-plan-error")).toBeNull()
    expect(writes()).toBe(atRefusal)
    // A reload that validates leaves.
    await loadLatestAndExpectOpen(atRefusal, "Plan v1")
  })
})

// Walk W22 (a dev): Re-check keeps the check and the plan on screen, the
// check marked as being re-checked, until the new check is read; nothing of the step unmounts while the scope resolves.
describe("wi_ux2_25 W22 Re-check keeps the Plan step on screen until the new check is read", () => {
  const check = (questions: number): ScopeCheck => ({
    verdict: "thin",
    refusal: null,
    forecast: { questions, held_out: Math.floor(questions * 0.2), certified: 0, defined: 0, inferred: 1, strong: 0 },
    reasons: [{ code: "few_questions", number: questions, actions: [{ action: "widen_scope", owner_role: "question_set_author", asset_ref: null, grant: null }] }],
    thresholds: { questions: 25, held_out: 5, strong_share: 0.6, label: "Proposed" },
  })
  const withCheck = (questions: number) => scope({ readiness: { ...SCOPE_EXAMPLE.readiness!, scope_check: check(questions) } })
  const resolved = (questions: number) => built({ scope_id: SCOPE_ID, version: 2, resolution: SCOPE_EXAMPLE.resolution!, readiness: withCheck(questions).readiness! })
  function deferred<T>() {
    let resolve!: (value: T) => void
    const promise = new Promise<T>((r) => { resolve = r })
    return { promise, resolve }
  }
  const settle = async () => { await act(async () => { await new Promise((r) => setTimeout(r, 0)) }) }
  const figures = () => q("g1e-scope-check-figures")?.textContent ?? ""
  /** The step as it must read the whole time: the check, the plan grid, and no loading placeholder in their place. */
  function expectStepOnScreen() {
    expect(q("g1e-scope-check")).not.toBeNull()
    expect(q("g1e-plan-grid")).not.toBeNull()
    expect(q("g1e-scope-plan-loading")).toBeNull()
    expect(q("g1e-plan-loading")).toBeNull()
  }
  function expectRechecking(on: boolean) {
    expect((q("g1e-scope-check-recheck") as HTMLButtonElement).disabled).toBe(on)
    expect(q("g1e-scope-check-progress")?.textContent ?? null).toBe(on ? RECHECKING_TEXT : null)
    expect(q("g1e-scope-check")?.getAttribute("aria-busy")).toBe(on ? "true" : "false")
  }

  it("a re-check cannot silently reset an added rule; keep editing sends nothing", async () => {
    api.getGenieOneEvalScope.mockResolvedValue(built(withCheck(28)))
    await render(SCOPE_ID, "plan")
    const input = q("g1e-plan-rubric-input") as HTMLInputElement
    Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!.call(input, "Specify the quarter.")
    await act(async () => { input.dispatchEvent(new Event("input", { bubbles: true })) })
    const click = (id: string) => act(async () => { (q(id) as HTMLElement).click() })
    await click("g1e-plan-rubric-add")
    await click("g1e-scope-check-recheck")
    expect(api.resolveGenieOneEvalScope).not.toHaveBeenCalled()
    expect(q("g1e-wizard-unsaved")?.textContent).toContain("rules")
    await click("g1e-wizard-unsaved-stay")
    expect([...host.querySelectorAll('[data-testid="g1e-plan-rubric-item"]')].some((rule) => rule.textContent.includes("Specify the quarter."))).toBe(true)
    api.resolveGenieOneEvalScope.mockResolvedValue(resolved(8))
    await click("g1e-scope-check-recheck")
    await click("g1e-wizard-unsaved-leave")
    await settle()
    expect(api.resolveGenieOneEvalScope).toHaveBeenCalledOnce()
    expect(host.textContent).not.toContain("Specify the quarter.")
    expect(api.saveGenieOneEvalScopePlan).not.toHaveBeenCalled()
  })

  it("stops reading back an uncertain resolve after leaving Plan", async () => {
    api.getGenieOneEvalScope.mockResolvedValue(built(withCheck(28)))
    const pending = deferred<unknown>()
    api.resolveGenieOneEvalScope.mockReturnValue(pending.promise)
    await render(SCOPE_ID, "plan")
    await act(async () => { (q("g1e-scope-check-recheck") as HTMLButtonElement).click() })
    const request = api.resolveGenieOneEvalScope.mock.calls[0][1]
    expect(request.isCurrent?.()).toBe(true)
    await render(SCOPE_ID, "access")
    expect(request.isCurrent()).toBe(false)
    await act(async () => pending.resolve(resolved(8)))
    expect(api.getGenieOneEvalScope).toHaveBeenCalledTimes(2)
  })

  it("wi_ux2_25 W22 the check and the plan stay put through the resolve and the scope's re-read, marked Re-checking…, then the new check shows", async () => {
    api.getGenieOneEvalScope.mockResolvedValue(built(withCheck(28)))
    api.getGenieOneEvalScopeEstimate.mockResolvedValue(built(savedEstimate()))
    await render(SCOPE_ID, "plan")
    const generate = q("g1e-plan-generate") as HTMLButtonElement
    expect(generate.disabled).toBe(false)
    expectStepOnScreen()
    expect(figures()).toContain("Questions 28")
    expectRechecking(false)

    const resolve = deferred<unknown>()
    api.resolveGenieOneEvalScope.mockReturnValue(resolve.promise)
    const reread = deferred<unknown>()
    api.getGenieOneEvalScope.mockReturnValue(reread.promise)
    await act(async () => { (q("g1e-scope-check-recheck") as HTMLButtonElement).click() })
    expect(api.resolveGenieOneEvalScope).toHaveBeenCalledWith(SCOPE_ID, { resolvedAt: SCOPE_EXAMPLE.resolution!.resolved_at, isCurrent: expect.any(Function) })
    // While the resolve runs: the current check and the plan, the check marked, Re-check closed.
    expectStepOnScreen()
    expect(figures()).toContain("Questions 28")
    expectRechecking(true)
    expect(generate.disabled).toBe(true)

    // The resolve answered; the scope is read again: the old check stays, still marked, until that read answers.
    await act(async () => { resolve.resolve(resolved(8)) })
    await settle()
    expectStepOnScreen()
    expect(figures()).toContain("Questions 28")
    expectRechecking(true)

    const plan = deferred<unknown>()
    api.getGenieOneEvalScopePlan.mockReturnValue(plan.promise)
    await act(async () => { reread.resolve(built(withCheck(8))) })
    expect(api.getGenieOneEvalScope).toHaveBeenCalledTimes(2)
    expect(api.listGenieOneEvalScopes).toHaveBeenCalledTimes(2)
    expect(generate.disabled).toBe(true)
    await act(async () => plan.resolve(built(PLAN_EXAMPLE)))
    await settle()
    expectStepOnScreen()
    expect(figures()).toContain("Questions 8")
    expectRechecking(false)
    expect(generate.disabled).toBe(false)
  })

  it("wi_ux2_25 W22 an unsaved edit survives Re-check: offered back, never dropped or sent", async () => {
    api.getGenieOneEvalScope.mockResolvedValue(built(withCheck(28)))
    await render(SCOPE_ID, "plan")
    const input = q(`g1e-plan-count-${PLAN_CELLS[0].asset_ref}-${PLAN_CELLS[0].shape}`) as HTMLInputElement
    Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!.call(input, "7")
    await act(async () => { input.dispatchEvent(new Event("input", { bubbles: true })) })
    api.resolveGenieOneEvalScope.mockResolvedValue(resolved(8))
    api.getGenieOneEvalScope.mockResolvedValue(built(withCheck(8)))
    await act(async () => { (q("g1e-scope-check-recheck") as HTMLButtonElement).click() })
    await settle()
    await settle()
    expectStepOnScreen()
    expect(figures()).toContain("Questions 8")
    expect(q("g1e-plan-carried-list-item")?.getAttribute("data-cell-id")).toBe(PLAN_CELLS[0].cell_id)
    await act(async () => { (q("g1e-wizard-back") as HTMLButtonElement).click() })
    expect(q("g1e-wizard-unsaved")).not.toBeNull()
    await act(async () => { (q("g1e-wizard-unsaved-stay") as HTMLButtonElement).click() })
    await act(async () => { (q("g1e-plan-discard") as HTMLButtonElement).click() })
    expect(window.dispatchEvent(new Event("beforeunload", { cancelable: true }))).toBe(true)
    expect(api.saveGenieOneEvalScopePlan).not.toHaveBeenCalled()
  })
})

// Walk W26 (a dev re-): Re-check ran past 30 s, so the resolve's reply was lost (the client and
// the Apps proxy give up on a request at 30 s) while the server finished and stored the new check. The screen kept the old
// check and its "from an earlier plan" note. The resolve here is the client's own (lib/api), on a stubbed fetch whose
// POST .../resolve answers as the proxy does at 30 s; the scope, read again, holds the new check.
describe("wi_ux2_25 W26 a re-check whose resolve reply is lost shows the new check once the scope holds it", () => {
  const OLD_AT = "2026-12-12T06:59:00Z"
  const NEW_AT = "2026-12-12T07:00:09Z"
  const check = (questions: number, plannerVersion: number): ScopeCheck => ({
    verdict: "thin",
    refusal: null,
    forecast: { questions, held_out: Math.floor(questions * 0.2), certified: 0, defined: 0, inferred: 1, strong: 0 },
    reasons: [{ code: "few_questions", number: questions, actions: [{ action: "widen_scope", owner_role: "question_set_author", asset_ref: null, grant: null }] }],
    thresholds: { questions: 25, held_out: 5, strong_share: 0.6, label: "Proposed" },
    planner_version: plannerVersion,
  })
  const at = (resolvedAt: string, questions: number, plannerVersion: number) => scope({
    resolution: { ...SCOPE_EXAMPLE.resolution!, resolved_at: resolvedAt },
    readiness: { ...SCOPE_EXAMPLE.readiness!, scope_check: check(questions, plannerVersion) },
  })
  const settle = async () => { await act(async () => { await new Promise((r) => setTimeout(r, 0)) }) }
  const figures = () => q("g1e-scope-check-figures")?.textContent ?? ""
  afterEach(() => { vi.unstubAllGlobals() })

  it("wi_ux2_25 W26 after a lost resolve reply the card shows the re-read check's numbers and no outdated note", async () => {
    const actual = await vi.importActual<typeof import("@/lib/api")>("@/lib/api")
    api.resolveGenieOneEvalScope.mockImplementation(actual.resolveGenieOneEvalScope)
    api.getGenieOneEvalScope.mockResolvedValue(built(at(OLD_AT, 28, 8)))
    api.getGenieOneEvalScopePlan.mockResolvedValue(built({ ...PLAN_EXAMPLE, planner_version: 9 }))
    await render(SCOPE_ID, "plan")
    expect(figures()).toContain("Questions 28")
    expect(q("g1e-scope-check-outdated")).not.toBeNull()

    const fresh = at(NEW_AT, 8, 9)
    const reply = (status: number, body: unknown) => ({
      ok: status >= 200 && status < 300, status, statusText: String(status),
      headers: new Headers({ "Content-Type": "application/json" }), json: async () => body, text: async () => JSON.stringify(body),
    })
    const fetched: string[] = []
    vi.stubGlobal("fetch", vi.fn(async (url: string, init?: RequestInit) => {
      fetched.push(`${init?.method ?? "GET"} ${url}`)
      return init?.method === "POST" ? reply(502, { detail: "Bad Gateway" }) : reply(200, fresh)
    }))
    api.getGenieOneEvalScope.mockResolvedValue(built(fresh))
    await act(async () => { (q("g1e-scope-check-recheck") as HTMLButtonElement).click() })
    for (let i = 0; i < 4; i += 1) await settle()

    expect(fetched).toEqual([`POST /api/genie-one-eval/scopes/${SCOPE_ID}/resolve`, `GET /api/genie-one-eval/scopes/${SCOPE_ID}`])
    expect(figures()).toContain("Questions 8")
    expect(figures()).not.toContain("Questions 28")
    expect(q("g1e-scope-check-outdated")).toBeNull()
    expect(q("g1e-scope-recheck-error")).toBeNull()
    expect(q("g1e-scope-check")?.getAttribute("aria-busy")).toBe("false")
  })
})
