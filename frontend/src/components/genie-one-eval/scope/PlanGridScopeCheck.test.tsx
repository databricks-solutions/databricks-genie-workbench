// @vitest-environment jsdom
import { act } from "react"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { ApiError } from "@/lib/api"
import type { Readiness, ScopeCheck } from "@/types"
import {
  GENERATE_STARTED_EXAMPLE,
  READINESS_EXAMPLE,
  RESOLUTION_EXAMPLE,
  SCOPE_EXAMPLE,
  SCOPE_ID,
  costEstimate,
  plan,
} from "../fixtures-m3"
import { click, q, render, setUp, tearDown, text, type as typeInto } from "./test-dom"

const api = vi.hoisted(() => ({
  getGenieOneEvalScopePlan: vi.fn(),
  saveGenieOneEvalScopePlan: vi.fn(),
  proposeGenieOneEvalScopePlanFromBrief: vi.fn(),
  getGenieOneEvalScopeEstimate: vi.fn(),
  startGenieOneEvalGenerate: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { PlanGrid } from "../plan/PlanGrid"

const built = <T,>(data: T) => ({ built: true as const, data })

const THIN: ScopeCheck = {
  verdict: "thin",
  refusal: null,
  forecast: { questions: 5, held_out: 1, certified: 0, defined: 0, inferred: 1, strong: 0 },
  reasons: [{ code: "few_questions", number: 5, actions: [{ action: "widen_scope", owner_role: "question_set_author", asset_ref: null, grant: null }] }],
  thresholds: { questions: 25, held_out: 5, strong_share: 0.6, label: "Proposed" },
}

beforeEach(() => {
  vi.resetAllMocks()
  api.getGenieOneEvalScopePlan.mockResolvedValue(built(plan()))
  api.getGenieOneEvalScopeEstimate.mockResolvedValue(built(costEstimate({
    questions: 7, repeats: 2, personas: 1, asks: 28,
    model_calls: { planning: 0, phrasing: 4, corroboration: 0, round_trip: 4, quality: 4, repair: 12, rubric: 0 },
  })))
  api.startGenieOneEvalGenerate.mockResolvedValue(built(GENERATE_STARTED_EXAMPLE))
  setUp()
})
afterEach(async () => {
  await tearDown()
})

const grid = (readiness: Readiness | null, resolution = RESOLUTION_EXAMPLE) => (
  <PlanGrid
    scopeId={SCOPE_ID}
    scopeVersion={2}
    savedPlanVersion={1}
    lastPlanVersion={1}
    readiness={readiness}
    resolution={resolution}
    costCap={SCOPE_EXAMPLE.definition.cost_cap ?? null}
    onForbidden={vi.fn()}
    onBackToScope={vi.fn()}
    onLoadLatest={vi.fn()}
  />
)

describe("PlanGrid's scope check (AC-WI-M3G-25.5)", () => {
  it.each(["adequate", "thin", "not_plannable"] as const)(
    "wi_m3g_25 a %s verdict sits above the plan grid (W5, choice 2), and Generate stays open", async (verdict) => {
      await render(grid({ ...READINESS_EXAMPLE, scope_check: { ...THIN, verdict } }))
      const generate = q("g1e-plan-generate") as HTMLButtonElement
      const panel = q("g1e-scope-check")
      const planGrid = q("g1e-plan-grid")
      expect(panel).not.toBeNull()
      expect(planGrid).not.toBeNull()
      expect(panel!.compareDocumentPosition(planGrid!) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
      expect(panel!.contains(generate)).toBe(false)
      expect(api.getGenieOneEvalScopeEstimate).toHaveBeenCalledWith(SCOPE_ID, 1)
      expect(text("g1e-plan-limits")).toContain("28 of 2000 asks")
      expect(generate.disabled).toBe(false)
    },
  )

  it("AC-WI-UX2-25.21: the Scope check is its own card at page level, not inside the plan's card", async () => {
    await render(grid({ ...READINESS_EXAMPLE, scope_check: THIN }))
    const panel = q("g1e-scope-check")
    const plan = q("g1e-plan")
    expect(panel).not.toBeNull()
    expect(plan).not.toBeNull()
    expect(plan!.contains(panel!)).toBe(false)
    expect(panel!.parentElement?.contains(plan!)).toBe(true)
  })

  it("AC-WI-UX2-25.22: the Plan step has exactly one Generate control, the grid's", async () => {
    for (const verdict of ["thin", "adequate", "not_plannable"] as const) {
      await render(grid({ ...READINESS_EXAMPLE, scope_check: { ...THIN, verdict, refusal: verdict === "not_plannable" ? "scope_empty" : null } }))
      const generates = [...document.querySelectorAll("button")].filter((b) => /^Generate/.test(b.textContent ?? ""))
      expect(generates.map((b) => b.dataset.testid)).toEqual(["g1e-plan-generate"])
    }
  })

  it("wi_m3g_25 thin shows its reasons above the grid", async () => {
    await render(grid({ ...READINESS_EXAMPLE, scope_check: THIN }))
    expect(text("g1e-scope-check-verdict")).toBe("Thin")
    expect(text("g1e-scope-check-figures")).toContain("Questions 5, recommended 25")  // The figures against the minimums
  })

  it("editing a count doesn't rebuild the resolved asset list; a new resolution refreshes the reasons", async () => {
    const readiness = { ...READINESS_EXAMPLE, scope_check: THIN }
    const [revenue, orders] = RESOLUTION_EXAMPLE.assets
    const included = vi.fn(() => revenue.included_because)
    const resolution = { ...RESOLUTION_EXAMPLE, assets: [{ ...revenue, get included_because() { return included() } }, orders] }
    await render(grid(readiness, resolution))
    expect(included).toHaveBeenCalled()
    expect(text("g1e-scope-resolved-asset-reasons")).toContain("Selected directly")
    included.mockClear()
    await click("g1e-plan-coverage-summary")
    await typeInto("g1e-plan-count-main.demo.mv_revenue-comparison", "7")
    expect(text("g1e-plan-total")).toBe("10")
    expect(included).not.toHaveBeenCalled()

    const refreshed = { ...revenue, included_because: [{ via: "schema" as const, ref: "main.demo" }] }
    await render(grid(readiness, { ...resolution, assets: [refreshed, orders] }))
    expect(text("g1e-scope-resolved-asset-reasons")).toBe("Schema: main.demo")
  })

  it("wi_m3g_25 Can't plan on a plan the planner refuses keeps Generate closed as today (AC-WI-M3G-25.3)", async () => {
    api.getGenieOneEvalScopePlan.mockRejectedValue(
      new ApiError("refused", 409, null, { detail: "refused", code: "semantics_missing", asset: "main.demo.orders" }))
    await render(grid({ ...READINESS_EXAMPLE, scope_check: { ...THIN, verdict: "not_plannable", refusal: "semantics_missing", reasons: [] } }))
    expect(q("g1e-plan-semantics-missing-text")).not.toBeNull()
    expect(q("g1e-plan-generate")).toBeNull()
    expect(api.startGenieOneEvalGenerate).not.toHaveBeenCalled()
  })

  it("D4 decision 6 (AC-WI-UX2-25.9): Re-check hands the full resolve to the screen with the unsaved edits, and shows progress", async () => {
    const onRecheck = vi.fn()
    await render(
      <PlanGrid
        scopeId={SCOPE_ID}
        scopeVersion={2}
        savedPlanVersion={1}
        lastPlanVersion={1}
        readiness={{ ...READINESS_EXAMPLE, scope_check: THIN }}
        resolution={RESOLUTION_EXAMPLE}
        costCap={SCOPE_EXAMPLE.definition.cost_cap ?? null}
        onForbidden={vi.fn()}
        onBackToScope={vi.fn()}
        onLoadLatest={vi.fn()}
        onRecheck={onRecheck}
        rechecking={false}
      />,
    )
    await click("g1e-scope-check-recheck")
    expect(onRecheck).toHaveBeenCalledWith([])  // nothing edited, so nothing to carry
    await render(
      <PlanGrid
        scopeId={SCOPE_ID}
        scopeVersion={2}
        savedPlanVersion={1}
        lastPlanVersion={1}
        readiness={{ ...READINESS_EXAMPLE, scope_check: THIN }}
        resolution={RESOLUTION_EXAMPLE}
        costCap={SCOPE_EXAMPLE.definition.cost_cap ?? null}
        onForbidden={vi.fn()}
        onBackToScope={vi.fn()}
        onLoadLatest={vi.fn()}
        onRecheck={onRecheck}
        rechecking
      />,
    )
    expect(text("g1e-scope-check-progress")).toContain("Re-checking the scope")
  })

  it("wi_m3g_25 walk W23: above a plan from a newer planner, the stored check says it is from an earlier plan", async () => {
    // The walk: a check stored before scope 1.58 above a plan planner 9 built.
    api.getGenieOneEvalScopePlan.mockResolvedValue(built(plan({ planner_version: 9 })))
    await render(grid({ ...READINESS_EXAMPLE, scope_check: THIN }))
    expect(text("g1e-scope-check-outdated")).toBe("This check is from an earlier plan. Re-check to update it.")
    await render(grid({ ...READINESS_EXAMPLE, scope_check: { ...THIN, planner_version: 9 } }))
    expect(q("g1e-scope-check-outdated")).toBeNull()
  })

  it("AC-WI-UX2-25.16 (walk W21): on the Plan step, Show the 3 tables under an action opens its list and stays open", async () => {
    const table = (n: number) => ({ action: "add_measure_definition" as const, owner_role: "metric_view_author" as const,
      asset_ref: `main.demo.example_table_0${n}`, grant: null, questions: 1, raises_to: "defined" as const, strong_share_after: 0.5 })
    await render(grid({ ...READINESS_EXAMPLE, scope_check: { ...THIN, reasons: [
      { code: "no_strong_keys", number: 0, actions: [table(1), table(2), table(3)] },
    ] } }))
    const group = [...document.querySelectorAll<HTMLElement>('[data-testid="g1e-scope-check-group"]')].find((g) => g.dataset.action === "add_measure_definition")!
    const details = group.querySelector("details") as HTMLDetailsElement
    const summary = details.querySelector("summary") as HTMLElement
    expect(summary.textContent).toBe("Show the 3 tables")
    await act(async () => { summary.dispatchEvent(new MouseEvent("click", { bubbles: true })) })
    // The toggle event is a task queued after the click; the label turns once it runs, and the grid's own reads settle.
    await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
    expect(details.open).toBe(true)
    expect(summary.textContent).toBe("Hide the 3 tables")
    expect(details.querySelectorAll('[data-testid="g1e-scope-check-action"]')).toHaveLength(3)
    expect(details.querySelector('[data-testid="g1e-scope-check-table-total"]')?.textContent).toContain("Total 3 questions across 3 tables")
  })

  it("wi_m3g_25 no check (a row resolved before it, or no readiness) shows nothing and leaves Generate as it was", async () => {
    await render(grid({ ...READINESS_EXAMPLE, scope_check: null }))
    expect(q("g1e-scope-check")).toBeNull()
    expect((q("g1e-plan-generate") as HTMLButtonElement).disabled).toBe(false)
    await render(grid(null))
    expect(q("g1e-scope-check")).toBeNull()
  })
})
