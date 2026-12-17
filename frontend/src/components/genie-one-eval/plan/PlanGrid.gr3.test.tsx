// @vitest-environment jsdom
/**
 * Lane GR3, item 5 (a screenshot of dev, 2026-12-12: "What does the notice mean? Most users won't know what
 * keys are here in this context or what inferred means or not scored."). When the app can read none of the scope's
 * assets, the Plan step leads with that cause in plain words and the way out (the Access step's grant block), and
 * Generate says why it's off; the old keys notice doesn't show then. Wherever the notice does show, it's in plain words.
 * Synthetic data only.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { Readiness } from "@/types"
import { NO_READABLE_ASSETS_GENERATE_TEXT, WEAK_KEYS_BANNER_TEXT, noReadableAssetsText } from "@/lib/genie-one-eval-scope"
import { OPEN_ACCESS_LABEL } from "../scope/scope-copy"
import { READINESS_EXAMPLE, RESOLUTION_EXAMPLE, SCOPE_EXAMPLE, SCOPE_ID, costEstimate, plan } from "../fixtures-m3"

const api = vi.hoisted(() => ({
  getGenieOneEvalScopePlan: vi.fn(),
  getGenieOneEvalScopeEstimate: vi.fn(),
  listGenieOneEvalScopeBenchmarks: vi.fn(),
  listGenieOneEvalQuestionSets: vi.fn(),
  getGenieOneEvalLatestGenerateRun: vi.fn(),
  listGenieOneEvalScopeAssets: vi.fn(),
  getSettings: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { PlanGrid } from "./PlanGrid"

const built = <T,>(data: T) => ({ built: true as const, data })
const NONE_READABLE: Readiness = { ...READINESS_EXAMPLE, assets: 20, no_metadata_access: 20, certified_metric_views: 0, curated_sql: 0 }
const WEAK: Readiness = { ...READINESS_EXAMPLE, certified_metric_views: 0, curated_sql: 0 }

let host: HTMLDivElement
let root: Root
const onOpenAccess = vi.fn()
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.resetAllMocks()
  api.getGenieOneEvalScopePlan.mockResolvedValue(built(plan({ plan_version: null, source: "default", cells: [] })))
  api.getGenieOneEvalScopeEstimate.mockResolvedValue(built(costEstimate()))
  api.listGenieOneEvalScopeBenchmarks.mockResolvedValue(built([]))
  api.listGenieOneEvalQuestionSets.mockResolvedValue([])
  api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: false, detail: "" })
  api.listGenieOneEvalScopeAssets.mockResolvedValue(built([]))
  api.getSettings.mockResolvedValue({ databricks_host: "" })
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

async function render(readiness: Readiness) {
  await act(async () => root.render(
    <PlanGrid scopeId={SCOPE_ID} scopeVersion={2} savedPlanVersion={null} lastPlanVersion={null} readiness={readiness}
      resolution={RESOLUTION_EXAMPLE} costCap={SCOPE_EXAMPLE.definition.cost_cap} onForbidden={vi.fn()} onBackToScope={vi.fn()}
      onLoadLatest={vi.fn()} onGenerateStarted={vi.fn()} onOpenGenerate={vi.fn()} onOpenAccess={onOpenAccess} />,
  ))
  for (let i = 0; i < 5; i++) await act(async () => { await Promise.resolve() })
}
const q = (id: string) => host.querySelector<HTMLElement>(`[data-testid="${id}"]`)

describe("GR3 item 5: a scope the app can't read leads with the cause and the way out", () => {
  it("GR3 says the app can't read the scope's 20 assets, first, with a button to the Access step's grants", async () => {
    await render(NONE_READABLE)
    const notice = q("g1e-plan-unreadable")!
    expect(notice.textContent).toContain(noReadableAssetsText(20))
    expect(noReadableAssetsText(20)).toBe(
      "The app can't read this scope's 20 assets, so there are no questions to plan. Grant read access on the Access step, then come back.")
    // it leads: before the grid's card and the scope check
    expect(notice.compareDocumentPosition(q("g1e-plan")!) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
    const button = q("g1e-plan-open-access")!
    expect(button.textContent).toBe(OPEN_ACCESS_LABEL)
    await act(async () => button.click())
    expect(onOpenAccess).toHaveBeenCalledTimes(1)
  })

  it("GR3 Generate is off and says why, in words beside it", async () => {
    await render(NONE_READABLE)
    expect((q("g1e-plan-generate") as HTMLButtonElement).disabled).toBe(true)
    expect(q("g1e-plan-generate-why")?.textContent).toBe(NO_READABLE_ASSETS_GENERATE_TEXT)
  })

  it("GR3 the keys notice doesn't show when the real problem is that nothing is readable", async () => {
    await render(NONE_READABLE)
    expect(q("g1e-plan-banner")).toBeNull()
  })

  it("GR3 a readable scope shows no unreadable notice", async () => {
    await render(WEAK)
    expect(q("g1e-plan-unreadable")).toBeNull()
  })
})

describe("GR3 item 5: the keys notice in plain words", () => {
  it("GR3 names no unexplained term (keys, Inferred, Not scored) and says what makes it firmer", async () => {
    await render(WEAK)
    const banner = q("g1e-plan-banner")!
    expect(banner.textContent).toBe(WEAK_KEYS_BANNER_TEXT)
    expect(WEAK_KEYS_BANNER_TEXT).not.toMatch(/\bkeys?\b|Inferred|Not scored/i)
    expect(WEAK_KEYS_BANNER_TEXT).toContain("metric view")
  })
})
