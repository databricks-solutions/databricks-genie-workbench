// @vitest-environment jsdom
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { CONFIG_EXAMPLE, settleLazyTabs } from "@/components/genie-one-eval/fixtures"
import { GENERATE_STARTED_EXAMPLE, PATTERN_CARD_EXAMPLE, PLAN_EXAMPLE, SCOPE_EXAMPLE, SCOPE_ID, SCOPE_SUMMARY_EXAMPLE, costEstimate, patternList } from "@/components/genie-one-eval/fixtures-m3"
import type { GenieOneEvalAccess } from "@/hooks/useGenieOneEvalAccess"
import type { ScopeStep } from "@/lib/navigation"
import type { BenchmarkVersionInfo, GenerateRun, PatternCard } from "@/types"

const api = vi.hoisted(() => ({
  listGenieOneEvalRuns: vi.fn(),
  listGenieOneEvalQuestionSets: vi.fn(),
  listGenieOneEvalScopes: vi.fn(),
  getGenieOneEvalScope: vi.fn(),
  getGenieOneEvalScopePlan: vi.fn(),
  getGenieOneEvalScopeEstimate: vi.fn(),
  getGenieOneEvalLatestGenerateRun: vi.fn(),
  startGenieOneEvalGenerate: vi.fn(),
  listGenieOneEvalScopeBenchmarks: vi.fn(),
  listGenieOneEvalScopePatterns: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { GenieOneEval } from "./GenieOneEval"

const built = <T,>(data: T) => ({ built: true as const, data })
const NOT_BUILT = { built: false as const, detail: "Not built yet" }

// Version 1 kept one question per cell; the other five targets never became review items.
const completed = {
  scope_id: SCOPE_ID, scope_version: 2, plan_version: 1, benchmark_version: 1, generate_run_id: "synthetic",
  status: "succeeded", phase: "store", error: null, triggered_by: PLAN_EXAMPLE.created_by, job_run_id: null,
  started_at: "2026-11-05T09:16:00Z", finished_at: "2026-11-05T09:18:00Z",
  summary: {
    schema_version: 1, status: "succeeded", planned: 7, qualified: 2, excluded_by_reason: { "phrase:one_per_cell": 5 },
    strength_split: { governed: 1, routing: 1 }, carried: { count: 0, strength_split: {} },
    holdout_count: 0, retired_count: 0, holdout_seed: 20261105, holdout_share: 0.2,
  },
} satisfies GenerateRun
const agent = PLAN_EXAMPLE.cells[1].asset_ref
const cards: PatternCard[] = [
  { ...PATTERN_CARD_EXAMPLE, item_count: 1 },
  {
    pattern_id: `agent.${agent}.bookings:aggregation`, question: "What were bookings last month?",
    restatement: "Bookings for the previous month", expected_path: [{ kind: "genie_agent", ref: agent }],
    item_count: 1, key_strength: "routing", key_preview: null, decision: null, section: "ready", approval_reasons: [],
  },
]

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  api.listGenieOneEvalRuns.mockResolvedValue([])
  api.listGenieOneEvalQuestionSets.mockResolvedValue([])
  const { scope_id, scope_version, plan_version, benchmark_version, generate_run_id, summary } = completed
  api.listGenieOneEvalScopes.mockResolvedValue(built([{ ...SCOPE_SUMMARY_EXAMPLE, benchmark_version }]))
  api.getGenieOneEvalScope.mockResolvedValue(built(SCOPE_EXAMPLE))
  api.getGenieOneEvalScopePlan.mockResolvedValue(built(PLAN_EXAMPLE))
  api.getGenieOneEvalScopeEstimate.mockResolvedValue(NOT_BUILT)
  api.listGenieOneEvalScopeBenchmarks.mockResolvedValue(built([{
    scope_id, scope_version, plan_version, benchmark_version, generate_run_id, summary,
    item_count: summary.qualified + summary.carried.count, dataset_ref: "main.demo.benchmark_v1", created_at: completed.finished_at,
  } satisfies BenchmarkVersionInfo]))
  api.getGenieOneEvalLatestGenerateRun.mockResolvedValue(built(completed))
  api.listGenieOneEvalScopePatterns.mockResolvedValue(built({ ...patternList(cards, benchmark_version), set_aside: [], viewer_is_owner: true }))
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

const access: GenieOneEvalAccess = { state: "ready", config: CONFIG_EXAMPLE, error: null, checking: false, recheck: vi.fn(async () => {}) }

async function render(scopeStep: ScopeStep, handlers: { onOpenScopePlan?: () => void; onOpenScopeReview?: () => void; onOpenScopeStep?: () => void } = {}) {
  await act(async () => root.render(
    <GenieOneEval
      access={access}
      onOpenRun={vi.fn()}
      onBackToRuns={vi.fn()}
      scopeId={SCOPE_ID}
      scopeStep={scopeStep}
      onOpenScope={vi.fn()}
      onOpenScopePlan={handlers.onOpenScopePlan ?? vi.fn()}
      onOpenScopeReview={handlers.onOpenScopeReview ?? vi.fn()}
      onOpenScopeStep={handlers.onOpenScopeStep ?? vi.fn()}
    />,
  ))
  await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
  await settleLazyTabs()
}
const q = (testId: string) => host.querySelector(`[data-testid="${testId}"]`)
const click = async (testId: string) => {
  await act(async () => (q(testId) as HTMLElement).click())
}

describe("wi_m3g_17 the review is placed after the Plan (the M3-G assessment review's P2-2)", () => {
  it("sends one accepted attempt to Review; a completed prior attempt cannot fill its place", async () => {
    const onOpenScopeReview = vi.fn()
    api.getGenieOneEvalScopeEstimate.mockResolvedValue(built(costEstimate({
      questions: 7, repeats: 2, personas: 1, asks: 28,
      model_calls: { planning: 0, phrasing: 4, corroboration: 0, round_trip: 4, quality: 4, repair: 12, rubric: 0 },
    })))
    api.startGenieOneEvalGenerate.mockResolvedValue(built(GENERATE_STARTED_EXAMPLE))
    await render("plan", { onOpenScopeReview })
    const headings = [...host.querySelectorAll("h1,h2")].filter((h) => h.textContent?.includes("What will this benchmark test?"))
    expect(headings).toHaveLength(1)
    expect(q("g1e-plan-summary")?.textContent).toContain(SCOPE_EXAMPLE.definition.name)
    expect(q("g1e-plan-limits")?.textContent).toContain("28 of 2000 asks")
    await click("g1e-plan-generate")
    expect(api.startGenieOneEvalGenerate).toHaveBeenCalledTimes(1)
    expect(onOpenScopeReview).toHaveBeenCalledWith(SCOPE_ID)
    await render("review", { onOpenScopeReview })
    expect(q("g1e-generate-band-error")?.textContent).toContain("another generation")
    expect(api.listGenieOneEvalScopePatterns).not.toHaveBeenCalled()
    // One check on plan entry, one on review. No speculative GET between the POST and navigation.
    expect(api.getGenieOneEvalLatestGenerateRun).toHaveBeenCalledTimes(2)
  })
  // the Plan step has no way tobefore generating. Review is
  // step 4's, reached when Generate starts.
  it("wi_m3g_17 the Plan step has no review shortcut; the review is step 4's (AC-WI-UX2-11.32)", async () => {
    await render("plan")
    expect(q("g1e-plan")).not.toBeNull()
    expect(q("g1e-review-start")).toBeNull()
    expect(q("g1e-wizard-to-review")).toBeNull()
    expect(api.listGenieOneEvalScopePatterns).not.toHaveBeenCalled()
    const shortcuts = [...host.querySelectorAll("button")].filter((b) => !b.closest("nav") && /\breview\b/i.test(b.textContent ?? ""))
    expect(shortcuts).toEqual([])
  })

  it("wi_m3g_17 Back returns to Plan and one Continue leads to Run without writing a decision (UX-v2-11)", async () => {
    const onOpenScopePlan = vi.fn()
    const onOpenScopeStep = vi.fn()
    await render("review", { onOpenScopePlan, onOpenScopeStep })
    expect(q("g1e-review-screen")).not.toBeNull()
    expect(q("g1e-plan")).toBeNull()
    expect(host.textContent).toContain("Review")
    expect(api.listGenieOneEvalScopePatterns).toHaveBeenCalledTimes(1)
    expect(api.listGenieOneEvalScopePatterns).toHaveBeenCalledWith(SCOPE_ID, 1)
    // The five unfilled targets (phrase:one_per_cell) aren't generated questions set aside in Review.
    expect(q("g1e-generate-band-text")?.textContent).toBe("2 ready · 0 need approval · 0 set aside")
    expect(q("g1e-review-skip")).toBeNull()
    for (const button of ["g1e-review-back", "g1e-review-continue"]) await click(button)
    expect(onOpenScopePlan.mock.calls).toEqual([[SCOPE_ID]])
    expect(onOpenScopeStep.mock.calls).toEqual([[SCOPE_ID, "run"]])
  })
})
