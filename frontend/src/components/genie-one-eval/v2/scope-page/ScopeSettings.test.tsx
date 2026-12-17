// @vitest-environment jsdom
/**
 * W2-1 (a2): a scope's Settings tab, its own settings on the screens built since
 * Its name and definition with Edit scope (the New scope wizard on this scope), its owners (F-104's
 * Owners in scope mode) and its personas (the one persona setup, PersonaSetup, fixed to this scope: no scope picker).
 * Behaviour only. Hand-written, synthetic data.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { GenieOneEvalAccess } from "@/hooks/useGenieOneEvalAccess"
import { ApiError } from "@/lib/api"
import type { Scope } from "@/types"
import { CONFIG_EXAMPLE } from "../../fixtures"
import { RESOLVE_EXAMPLE, SCOPE_EXAMPLE, SCOPE_ID } from "../../fixtures-m3"

/** POST /resolve's reply, stored as `version`. */
const resolved = (version: number) => ({
  ...RESOLVE_EXAMPLE, version,
  resolution: { ...RESOLVE_EXAMPLE.resolution, scope_version: version },
  readiness: { ...RESOLVE_EXAMPLE.readiness, scope_version: version },
})

const api = vi.hoisted(() => ({
  getGenieOneEvalScope: vi.fn(), saveGenieOneEvalScope: vi.fn(), resolveGenieOneEvalScope: vi.fn(),
  listGenieOneEvalScopeBenchmarks: vi.fn(), getGenieOneEvalScopeEstimate: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))
// The two sections' own content is theirs (owners/, personas/); this file checks what the tab hands each.
const stubs = vi.hoisted(() => ({ owners: vi.fn(), personas: vi.fn() }))
vi.mock("@/components/genie-one-eval/owners/OwnersSection", () => ({
  OwnersSection: (props: Record<string, unknown>) => { stubs.owners(props); return <div data-testid="g1e-owners-stub" /> },
}))
vi.mock("@/components/genie-one-eval/personas/PersonaSetup", () => ({
  PersonaSetup: (props: Record<string, unknown>) => { stubs.personas(props); return <div data-testid="g1e-persona-setup-stub" /> },
}))

import { ScopeSettings } from "./ScopeSettings"
import { BenchmarkSettings } from "../benchmark-home/BenchmarkSettings"

const SCOPE: Scope = {
  ...SCOPE_EXAMPLE,
  definition: {
    ...SCOPE_EXAMPLE.definition,
    domains: [{ domain_id: null, tag_key: "finance", name: "Finance" }, { domain_id: "d2", tag_key: "sales", name: "Sales" }],
    excludes: [{ kind: "table", ref: "main.demo.fct_invoices_v1" }],
    owners: ["finance-curators"], rubric_items: ["must state the fiscal period"],
  },
}

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: SCOPE })
  api.listGenieOneEvalScopeBenchmarks.mockResolvedValue({ built: true, data: [{ scope_id: SCOPE_ID, benchmark_version: 1, scope_version: 2,
    plan_version: 1, generate_run_id: null, dataset_ref: "main.demo.benchmark_finance_revenue__b1", item_count: 40, created_at: "2026-11-05T10:00:00Z", summary: null }] })
  api.getGenieOneEvalScopeEstimate.mockResolvedValue({ built: true, data: { repeats: 3 } })
  api.saveGenieOneEvalScope.mockResolvedValue({ built: true, data: { scope_id: SCOPE_ID, version: 3, notices: [] } })
  // Lane M24j (api 1.153): resolving stores the resolution on the version it resolves, so the
  // resolve after the version-3 save answers version 3, never 4.
  api.resolveGenieOneEvalScope.mockResolvedValue({ built: true, data: resolved(3) })
  host =document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

const accessAs = (admin: boolean): GenieOneEvalAccess => ({
  state: "ready", config: { ...CONFIG_EXAMPLE, caller_is_admin: admin, owner_sources: [{ source: "owners_list", state: "ok", reason: null }] },
  error: null, checking: false, recheck: vi.fn(async () => {}),
})
const onEditScope = vi.fn()
async function show(admin = true) {
  await act(async () => root.render(<ScopeSettings access={accessAs(admin)} scopeId={SCOPE_ID} onEditScope={onEditScope} onForbidden={vi.fn()} />))
  for (let i = 0; i < 6; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
}
/** BH-1 phase 1 (a BH-1 brief): repeats, history and the personas are the scope's benchmark's Settings now. */
async function showBenchmark(admin = true) {
  await act(async () => root.render(<BenchmarkSettings access={accessAs(admin)} scopeId={SCOPE_ID} onForbidden={vi.fn()} />))
  for (let i = 0; i < 6; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
}
const q = (id: string) => host.querySelector<HTMLElement>(`[data-testid="${id}"]`)
const last = (stub: ReturnType<typeof vi.fn>) => stub.mock.calls.at(-1)![0] as Record<string, unknown>

describe("W2-1 the scope's Settings tab (the human's walk 2)", () => {
  it("W2-1 headed Settings, it reads this scope's latest version", async () => {
    await show()
    expect(q("g1e-scope-title")?.textContent).toBe("Settings")
    expect(api.getGenieOneEvalScope).toHaveBeenCalledWith(SCOPE_ID)
    expect(q("g1e-scope-settings-version")?.textContent).toBe("Scope version 2")
  })

  it("lane M24j follow-up: a saved plan a re-resolve changed under says to check it again; a checked one says nothing", async () => {
    await show()
    expect(q("g1e-scope-settings-plan-recheck")).toBeNull()
    await act(async () => root.unmount())
    root = createRoot(host)
    api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: { ...SCOPE, plan: { ...SCOPE.plan!, needs_recheck: true } } })
    await show()
    expect(q("g1e-scope-settings-plan-recheck")?.textContent).toBe("The scope changed since this plan was saved: check the plan again.")
  })

  it("W2-1 Definition: the scope's name, its domains, assets and exclusions, its timezone and rubric", async () => {
    await show()
    expect(q("g1e-scope-settings-name")?.textContent).toBe("Finance revenue")
    expect(q("g1e-scope-settings-definition")?.textContent).toBe("2 domains (Finance, Sales) · 2 assets · 1 exclusion")
    expect(q("g1e-scope-settings-timezone")?.textContent).toBe("Europe/London")
    expect(q("g1e-scope-settings-rubric")?.textContent).toBe("must state the fiscal period")
  })

  it("W2-1 Edit scope opens the scope in the New scope wizard", async () => {
    await show()
    await act(async () => q("g1e-scope-settings-edit")!.click())
    expect(onEditScope).toHaveBeenCalledOnce()
  })

  it("Owners (the coordinator's change, 2026-12-11): the scope's owners list and creator, with no domain read or source chips", async () => {
    await show(true)
    expect(q("g1e-owners-stub")).not.toBeNull()
    expect(last(stubs.owners)).toEqual({
      scope: { owners: ["finance-curators"], createdBy: SCOPE.created_by },
    })
  })

  it("W2-1 (BH-1) Personas: on its benchmark's Settings, the one persona setup, fixed to this scope, with no scope picker", async () => {
    await show(true)
    expect(q("g1e-persona-setup-stub")).toBeNull()  // the scope's own Settings says where they are now
    expect(q("g1e-scope-settings-personas-moved")).not.toBeNull()
    await showBenchmark(true)
    expect(q("g1e-persona-setup-stub")).not.toBeNull()
    expect(last(stubs.personas)).toMatchObject({ scopeId: SCOPE_ID, canEdit: true, scopeLocked: true })
    expect(q("g1e-personas-scope")).toBeNull()
  })

  it("W2-1 (BH-1) a member who isn't an admin reads the personas on the benchmark's Settings, and is told who can change them", async () => {
    await showBenchmark(false)
    expect(last(stubs.personas)).toMatchObject({ canEdit: false })
    expect(q("g1e-personas-non-admin")).not.toBeNull()
  })

  it("W2-1 a failed read says so and tries again; a scope not built says so", async () => {
    api.getGenieOneEvalScope.mockRejectedValueOnce(new ApiError("The warehouse didn't answer.", 400))
    await show()
    expect(q("g1e-scope-settings-error")?.textContent).toContain("Couldn't load this scope's settings.")
    await act(async () => q("g1e-scope-settings-error")!.querySelector("button")!.click())
    for (let i = 0; i < 4; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
    expect(q("g1e-scope-settings-name")?.textContent).toBe("Finance revenue")
  })
})

function setValue(el: HTMLInputElement, value: string) {
  Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!.call(el, value)
  el.dispatchEvent(new Event("input", { bubbles: true }))
}
const settle = async () => { for (let i = 0; i < 8; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) }) }
const click = async (id: string) => { await act(async () => q(id)!.click()); await settle() }

describe("W2-1b the scope's run settings that the backend has (the lead's Q27b)", () => {
  // BH-1 phase 1: Repeats and History are the benchmark's Settings (its runs'); the scope's shows its generation's limit.
  it("W2-1b (BH-1) Repeats: what each run of its benchmark asks, from its plan's estimate, read only", async () => {
    await showBenchmark()
    expect(api.getGenieOneEvalScopeEstimate).toHaveBeenCalledWith(SCOPE_ID, 1)
    expect(q("g1e-scope-settings-repeats")?.textContent).toBe("Each question is asked 3 times in a run.")
    expect(q("g1e-scope-settings-repeats")?.closest("tr")?.querySelector("input, button")).toBeNull()
  })

  it("W2-1b (BH-1) Repeats with no benchmark yet says the plan sets them, never a guessed number", async () => {
    api.listGenieOneEvalScopeBenchmarks.mockResolvedValue({ built: true, data: [] })
    await showBenchmark()
    expect(q("g1e-scope-settings-repeats")?.textContent).toBe("Set by the scope's plan once a benchmark is generated.")
  })

  // Lane H1b (3 L3-32): a curated version has no plan of its own, so its runs ask the default; never "Not read yet."
  it("h1b (BH-1) Repeats for a version with no plan are the default its runs use", async () => {
    api.listGenieOneEvalScopeBenchmarks.mockResolvedValue({ built: true, data: [{ scope_id: SCOPE_ID, benchmark_version: 2, scope_version: 2,
      plan_version: null, generate_run_id: null, dataset_ref: "main.demo.benchmark_finance_revenue__b2", item_count: 7, created_at: "2026-11-05T10:00:00Z", summary: null }] })
    await showBenchmark()
    expect(api.getGenieOneEvalScopeEstimate).not.toHaveBeenCalled()
    expect(q("g1e-scope-settings-repeats")?.textContent).toBe("Each question is asked 2 times in a run (the default: this version has no plan of its own).")
  })

  // follow-up 2 (api 1.153): the estimate reads the plan the benchmark's run recorded; a 404 is a run from
  // before uc 1.59 whose plan a later save replaced. Said so, never "Not read yet." and never a guessed number.
  it("m24j Repeats for a benchmark whose plan wasn't recorded say so", async () => {
    api.getGenieOneEvalScopeEstimate.mockRejectedValue(new ApiError("Not Found", 404))
    await showBenchmark()
    expect(q("g1e-scope-settings-repeats")?.textContent).toBe("This benchmark's plan wasn't recorded.")
  })

  it("m24j Repeats whose estimate fails otherwise still read as not read yet", async () => {
    api.getGenieOneEvalScopeEstimate.mockRejectedValue(new ApiError("The warehouse didn't answer.", 502))
    await showBenchmark()
    expect(q("g1e-scope-settings-repeats")?.textContent).toBe("Not read yet.")
  })

  it("h1b (BH-1) Repeats with a plan whose estimate names none are the default too", async () => {
    api.getGenieOneEvalScopeEstimate.mockResolvedValue({ built: true, data: { repeats: null } })
    await showBenchmark()
    expect(q("g1e-scope-settings-repeats")?.textContent).toBe("Each question is asked 2 times in a run (the default: the plan doesn't set them).")
  })

  it("W2-1b (BH-1) History: its benchmark's runs clear the role's earlier chats first, read only; the scope's Settings has neither row", async () => {
    await show()
    expect(q("g1e-scope-settings-history")).toBeNull()
    expect(q("g1e-scope-settings-repeats")).toBeNull()
    await showBenchmark()
    expect(q("g1e-scope-settings-history")?.textContent).toBe("Cleared before each run: the asking group's earlier Genie One chats are deleted, so they can't shape new answers.")
  })

  it("W2-1b Cost limit: the scope's cost_cap in words", async () => {
    await show()
    expect(q("g1e-scope-settings-cost")?.textContent).toBe("A plan over 2,000 asks or 5,000 model calls isn't generated.")
  })

  it("W2-1b an admin edits the cost limit: the whole definition saved with the new cap, then resolved again, as Edit scope does", async () => {
    await show(true)
    await click("g1e-scope-settings-cost-edit")
    const asks = q("g1e-scope-settings-cost-asks") as HTMLInputElement
    const calls = q("g1e-scope-settings-cost-calls") as HTMLInputElement
    expect([asks.value, calls.value]).toEqual(["2000", "5000"])
    await act(async () => { setValue(asks, "3000"); setValue(calls, "") })
    await click("g1e-scope-settings-cost-save")
    const [id, body] = api.saveGenieOneEvalScope.mock.calls[0]
    expect(id).toBe(SCOPE_ID)
    const { cost_cap, ...rest } = body.definition
    expect(cost_cap).toEqual({ asks: 3000, model_calls: null })
    expect(rest).toEqual({
      name: SCOPE.definition.name, domains: SCOPE.definition.domains, assets: SCOPE.definition.assets, excludes: SCOPE.definition.excludes,
      personas: [], owners: ["finance-curators"], rubric_items: ["must state the fiscal period"], user_timezone: "Europe/London", asset_cap: 500,
    })
    expect(api.resolveGenieOneEvalScope).toHaveBeenCalledWith(SCOPE_ID)
    expect(q("g1e-scope-settings-cost-saved")?.textContent).toBe("Saved as scope version 3.")
    expect(api.getGenieOneEvalScope).toHaveBeenCalledTimes(2)
  })

  it("W2-1b a limit that isn't a whole number of 1 or more can't be saved, and says why", async () => {
    await show(true)
    await click("g1e-scope-settings-cost-edit")
    await act(async () => setValue(q("g1e-scope-settings-cost-asks") as HTMLInputElement, "0"))
    expect((q("g1e-scope-settings-cost-save") as HTMLButtonElement).disabled).toBe(true)
    expect(q("g1e-scope-settings-cost-invalid")?.textContent).toBe("Each limit is a whole number of 1 or more, or blank for no limit.")
  })

  it("W2-1b someone who isn't an admin sees the limit, no Edit, and who can change it", async () => {
    await show(false)
    expect(q("g1e-scope-settings-cost-edit")).toBeNull()
    expect(q("g1e-scope-settings-cost-admin")?.textContent).toBe("Only a workspace admin can change the cost limit.")
  })

  it("W2-1b the save's 403 says only an admin can change it, in place, and resolves nothing", async () => {
    api.saveGenieOneEvalScope.mockRejectedValue(new ApiError("Only an admin can change a scope's caps", 403))
    const forbidden = vi.fn()
    await act(async () => root.render(<ScopeSettings access={accessAs(true)} scopeId={SCOPE_ID} onEditScope={vi.fn()} onForbidden={forbidden} />))
    await settle()
    await click("g1e-scope-settings-cost-edit")
    await click("g1e-scope-settings-cost-save")
    expect(q("g1e-scope-settings-cost-error")?.textContent).toBe("Only a workspace admin can change the cost limit.")
    expect(forbidden).not.toHaveBeenCalled()
    expect(api.resolveGenieOneEvalScope).not.toHaveBeenCalled()
  })

  it("W2-1b a save stored as another version says the scope changed, and resolves nothing", async () => {
    api.saveGenieOneEvalScope.mockResolvedValue({ built: true, data: { scope_id: SCOPE_ID, version: 7, notices: [] } })
    await show(true)
    await click("g1e-scope-settings-cost-edit")
    await click("g1e-scope-settings-cost-save")
    expect(q("g1e-scope-settings-cost-error")?.textContent).toBe("This scope changed since it was read. Load it again before changing the limit.")
    expect(api.resolveGenieOneEvalScope).not.toHaveBeenCalled()
  })

  it("W2-1b a resolve that fails after the save says the limit is saved and how to resolve it", async () => {
    api.resolveGenieOneEvalScope.mockRejectedValue(new ApiError("The warehouse didn't answer.", 400))
    await show(true)
    await click("g1e-scope-settings-cost-edit")
    await click("g1e-scope-settings-cost-save")
    expect(q("g1e-scope-settings-cost-error")?.textContent).toBe("Saved as scope version 3, but it couldn't be resolved again. Open Edit scope and save it to resolve it.")
  })

  it("W2-1b Schedule, fiscal calendar and archive have no row: nothing in the backend holds them", async () => {
    await show(true)
    expect(host.textContent).not.toMatch(/schedule|fiscal calendar|archive/i)
  })
})

describe("lane Q26i (pre-walk review 2 A21): a scope with no time zone can be given one in Settings", () => {
  const noZone: Scope = { ...SCOPE, definition: { ...SCOPE.definition, user_timezone: null } }
  const change = async (el: HTMLSelectElement, value: string) => act(async () => {
    Object.getOwnPropertyDescriptor(HTMLSelectElement.prototype, "value")!.set!.call(el, value)
    el.dispatchEvent(new Event("change", { bubbles: true }))
  })

  it("Not set offers the time zones, the browser's first, and saving one saves a new version and resolves it", async () => {
    api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: noZone })
    await show(true)
    expect(q("g1e-scope-settings-timezone")?.textContent).toContain("Not set")
    const pick = q("g1e-scope-settings-timezone-pick") as HTMLSelectElement
    expect(pick).not.toBeNull()
    expect(pick.value).toBe(Intl.DateTimeFormat().resolvedOptions().timeZone)
    const other = [...pick.options].map((o) => o.value).find((z) => z !== pick.value)!
    expect(other).toBeTruthy()
    await change(pick, other)
    await act(async () => q("g1e-scope-settings-timezone-save")!.click())
    const body = (api.saveGenieOneEvalScope.mock.calls[0] as [string, { definition: Record<string, unknown> }])[1].definition
    expect(body.user_timezone).toBe(other)
    expect(body.domains).toEqual(noZone.definition.domains)
    expect(api.resolveGenieOneEvalScope).toHaveBeenCalledWith(SCOPE_ID)
    expect(q("g1e-scope-settings-timezone-message")?.textContent).toBe("Saved as scope version 3.")
  })

  it("a scope that has a time zone shows it, with no picker", async () => {
    await show(true)
    expect(q("g1e-scope-settings-timezone")?.textContent).toBe("Europe/London")
    expect(q("g1e-scope-settings-timezone-pick")).toBeNull()
  })
})
