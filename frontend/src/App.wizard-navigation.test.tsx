// @vitest-environment jsdom
import { act } from "react"
import type React from "react"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { CONFIG_EXAMPLE, settleLazyTabs } from "@/components/genie-one-eval/fixtures"
import { PLAN_CELLS, PLAN_EXAMPLE, SCOPE_EXAMPLE, SCOPE_ID, SCOPE_SUMMARY_EXAMPLE } from "@/components/genie-one-eval/fixtures-m3"
import { click, get, q, render, setUp, tearDown, type } from "@/components/genie-one-eval/scope/test-dom"
import App from "./App"

// Keep the router, page, wizard and draft fields real. No live reads or writes.
vi.mock("@/lib/api", async (original) => ({
  ...(await original<typeof import("@/lib/api")>()),
  getCurrentUser: async () => null,
  getGenieOneEvalAvailability: async () => ({ enabled: true, configured: true }),
  getGenieOneEvalConfig: async () => CONFIG_EXAMPLE,
  listGenieOneEvalScopeAssets: async () => ({ built: true, data: [] }),
  listGenieOneEvalScopes: async () => ({ built: true, data: [SCOPE_SUMMARY_EXAMPLE] }),
  getGenieOneEvalScope: async () => ({ built: true, data: SCOPE_EXAMPLE }),
  getGenieOneEvalScopePlan: async () => ({ built: true, data: PLAN_EXAMPLE }),
  getGenieOneEvalScopeEstimate: async () => ({ built: false }),
  getGenieOneEvalLatestGenerateRun: async () => ({ built: false }),
  listGenieOneEvalScopeBenchmarks: async () => ({ built: true, data: [] }),
  listGenieOneEvalQuestionSets: async () => [],
  listGenieOneEvalScopePersonas: async () => ({ built: false }),
  listGenieOneEvalRuns: async () => [],
  getGenieOneEvalTraceTable: async () => null,
  getGenieOneEvalDefaultAskingGroup: async () => null,
}))
vi.mock("@/hooks/useTheme", () => ({ useTheme: () => undefined }))
// The daily release check reads /api/admin/version; this suite checks that navigation itself sends no request.
vi.mock("@/components/update-check/UpdateStatusProvider", () => ({
  UpdateStatusProvider: ({ children }: { children: React.ReactNode }) => children,
}))
vi.mock("@/components/ThemeToggle", () => ({ ThemeToggle: () => null }))
vi.mock("@/pages/SpaceList", () => ({ SpaceList: () => null }))
vi.mock("@/pages/AdminDashboard", () => ({ AdminDashboard: () => null }))
vi.mock("@/pages/HowItWorks", () => ({ HowItWorks: () => null }))
vi.mock("@/components/genie-one-eval/v2/benchmarks/BenchmarksScreen", () => ({ BenchmarksScreen: () => null }))
vi.mock("@/components/genie-one-eval/chat/index", () => ({ default: () => null }))

const choose = "?view=genie-one-eval&new_scope=1"
const plan = `?view=genie-one-eval&scope=${SCOPE_ID}&step=plan`
const header = (label: string) => label === "Setup" ? get("g1e-setup-indicator")
  : document.querySelector<HTMLButtonElement>(`nav[aria-label="Main"] button[aria-label="${label}"]`)!
const press = (button: HTMLElement) => act(async () => button.click())

beforeEach(() => {
  vi.stubGlobal("fetch", vi.fn().mockRejectedValue(new Error("Unexpected request")))
  setUp()
})
afterEach(async () => {
  await tearDown()
  window.history.replaceState(null, "", "/")
  const requests = globalThis.fetch
  vi.unstubAllGlobals()
  expect(requests).not.toHaveBeenCalled()
})

async function mount(search: string) {
  window.history.replaceState(null, "", `/${search}`)
  await render(<App />)
  await act(async () => { await import("./pages/GenieOneEval") })
  await settleLazyTabs()
}

describe("wi_ux2_11 leaving a wizard through Workbench navigation", () => {
  it.each([
    ["Agents", ""],
    ["Genie One Eval", "?view=genie-one-eval"],
    ["Admin", "?view=admin"],
    ["How It Works", "?view=how-it-works&tab=agents"],
    ["Setup", "?view=genie-one-eval&setup=1"],
  ])("%s waits for a choice; Stay keeps the draft and Leave navigates once", async (label, target) => {
    await mount(choose)
    await type("g1e-scope-name", "Quarterly sales")
    const before = window.history.length
    const button = header(label)
    button.focus()
    await press(button)
    expect(window.location.search).toBe(choose)
    expect(document.activeElement).toBe(get("g1e-wizard-unsaved-stay"))
    await click("g1e-wizard-unsaved-stay")
    expect(document.activeElement).toBe(button)
    expect((get("g1e-scope-name") as HTMLInputElement).value).toBe("Quarterly sales")
    expect(window.history.length).toBe(before)
    await press(button)
    await click("g1e-wizard-unsaved-leave")
    expect(window.location.search).toBe(target)
    expect(window.history.length).toBe(before + 1)
    expect(q("g1e-wizard-unsaved")).toBeNull()
    if (label === "Setup") {
      await click("g1e-setup-back")
      expect(window.location.search).toBe(choose)
    }
  })

  it("keeps a changed plan count on Stay and uses the next destination on Leave", async () => {
    await mount(plan)
    const cell = PLAN_CELLS[0]
    const id = `g1e-plan-count-${cell.asset_ref}-${cell.shape}`
    await type(id, "7")
    await press(header("Agents"))
    expect(window.location.search).toBe(plan)
    expect(get("g1e-wizard-unsaved").textContent).toContain("plan")
    await click("g1e-wizard-unsaved-stay")
    expect((get(id) as HTMLInputElement).value).toBe("7")
    await press(header("How It Works"))
    await click("g1e-wizard-unsaved-leave")
    expect(window.location.search).toBe("?view=how-it-works&tab=agents")
    await press(header("Agents"))
    expect(window.location.search).toBe("")
  })

  it("leaves immediately when the scope no longer has edits", async () => {
    await mount(choose)
    await type("g1e-scope-name", "Quarterly sales")
    await type("g1e-scope-name", "")
    await press(header("Agents"))
    expect(window.location.search).toBe("")
  })

  it.each([
    ["g1e-how-link", "?view=how-it-works&tab=genie-one-eval"],
    ["g1e-face-chat", "?view=genie-one-eval"],
    ["g1e-wizard-cancel", "?view=genie-one-eval"],
  ])("%s already asks inside the wizard and needs only one confirmation", async (id, target) => {
    await mount(choose)
    await type("g1e-scope-name", "Quarterly sales")
    await press(get(id))
    expect(window.location.search).toBe(choose)
    await click("g1e-wizard-unsaved-leave")
    expect(window.location.search).toBe(target)
    expect(q("g1e-wizard-unsaved")).toBeNull()
  })
})
