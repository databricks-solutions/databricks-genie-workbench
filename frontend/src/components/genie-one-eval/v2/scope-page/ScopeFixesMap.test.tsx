// @vitest-environment jsdom
/**
 * W2-1 (a2): the scope page's Fixes and Map tabs, open on the screens built since
 * 2026-11-24. Fixes: every finished run's fixes of the scope (GET /runs?scope_id, then each run's recommendations),
 * in the run Fixes screen's scope mode. Map: the scope's estate map from its newest run that has one, said
 * plainly when none has. Behaviour only. Hand-written, synthetic data.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { GenieOneEvalAccess } from "@/hooks/useGenieOneEvalAccess"
import { ApiError } from "@/lib/api"
import { runLabel } from "@/lib/genie-one-eval-v2"
import type { BenchmarkVersionInfo, Recommendation, RunMap, RunRecommendations, RunSummary } from "@/types"
import { CONFIG_EXAMPLE, recommendation, runSummary } from "../../fixtures"
import { SCOPE_EXAMPLE } from "../../fixtures-m3"
import { RUN_MAP } from "../pathmap/fixtures-pathmap"
import { resetMeForTests } from "../shell/useMe"

const api = vi.hoisted(() => ({
  listGenieOneEvalRuns: vi.fn(),
  listGenieOneEvalQuestionSets: vi.fn(),
  listGenieOneEvalScopeBenchmarks: vi.fn(),
  getGenieOneEvalScopeEstimate: vi.fn(),
  getGenieOneEvalScope: vi.fn(),
  listGenieOneEvalRunRecommendations: vi.fn(),
  getGenieOneEvalRunProgress: vi.fn(),
  getGenieOneEvalRunMap: vi.fn(),
  getCurrentUser: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { ScopeResults } from "./ScopeResults"
import type { ScopeResultsTab } from "./ScopeResults"

const SCOPE = "synthetic-scope"
const NAME = "Synthetic scope"
const R_OLD = "00000000-0000-4000-8000-000000000001"
const R_NEW = "00000000-0000-4000-8000-000000000002"
const R_RETEST = "00000000-0000-4000-8000-000000000003"
const R_GOING = "00000000-0000-4000-8000-000000000004"

const version: BenchmarkVersionInfo = {
  scope_id: SCOPE, benchmark_version: 3, scope_version: 3, plan_version: 3, generate_run_id: null,
  dataset_ref: "main.g1e.benchmark_synthetic_v3", item_count: 60, created_at: "2026-11-03T10:00:00Z", summary: null,
}
const run = (id: string, startedAt: string, over: Partial<RunSummary> = {}): RunSummary => runSummary({
  run_id: id, question_set_ref: "main.g1e.benchmark_synthetic_v3", question_set_name: "benchmark_synthetic_v3",
  started_at: startedAt, finished_at: startedAt, scope_id: SCOPE, scope_version: 3, benchmark_version: 3, retest_of: null, ...over,
})
const OLD = run(R_OLD, "2026-11-04T09:10:00Z")
const NEW = run(R_NEW, "2026-11-06T14:02:00Z")
const RETEST = run(R_RETEST, "2026-11-06T16:00:00Z", { retest_of: ["x"] })
const GOING = run(R_GOING, "2026-11-07T10:00:00Z", { status: "running", phase: "ask", finished_at: null })
const RUNS = [GOING, RETEST, NEW, OLD]
/** "run of 6 Nov, 14:02" in the viewer's timezone, as the run's label reads it. */
const label = (r: RunSummary) => runLabel(r.started_at).replace(/^Run of/, "run of")

const hex = (n: number) => n.toString(16).padStart(64, "0")
const rec = (n: number, runId: string, over: Partial<Recommendation> = {}) => recommendation({
  recommendation_id: hex(n), run_id: runId, target_ref: `page:00000000-0000-4000-8000-00000000010${n}`,
  proposed_content: `# Fix ${n}\n`, expected_effect: { schema_version: 1, question_ids: [`q-${n}`] }, ...over,
})
const recsOf = (runId: string, recs: Recommendation[], over: Partial<RunRecommendations> = {}): RunRecommendations => ({
  run_id: runId, status: "succeeded", ready: true,
  groups: [{ owner_role: "curator", owner_ref: "finance-curators", levers: [{ lever: "page", recommendations: recs }] }], ...over,
})
// The same fix proposed again by the newer run (same owner, cause, target and text): one card, from the newest.
const AGAIN_OLD = rec(1, R_OLD)
const AGAIN_NEW = rec(9, R_NEW, { target_ref: AGAIN_OLD.target_ref, proposed_content: AGAIN_OLD.proposed_content })
const RECS: Record<string, RunRecommendations> = {
  [R_NEW]: recsOf(R_NEW, [rec(2, R_NEW), AGAIN_NEW]),
  [R_OLD]: recsOf(R_OLD, [rec(3, R_OLD), AGAIN_OLD]),
}
const estate = (runId: string): RunMap => ({ ...RUN_MAP, run_id: runId, scope: "estate" })

const ACCESS: GenieOneEvalAccess = { state: "ready", config: CONFIG_EXAMPLE, error: null, checking: false, recheck: vi.fn(async () => {}) }
let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  resetMeForTests()
  api.listGenieOneEvalRuns.mockResolvedValue(RUNS)
  api.listGenieOneEvalQuestionSets.mockResolvedValue([])
  api.listGenieOneEvalScopeBenchmarks.mockResolvedValue({ built: true, data: [version] })
  api.getGenieOneEvalScopeEstimate.mockResolvedValue({ built: true, data: { repeats: 2 } })
  api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: { ...SCOPE_EXAMPLE, scope_id: SCOPE } })
  api.listGenieOneEvalRunRecommendations.mockImplementation(async (id: string) => ({ built: true, data: RECS[id] ?? recsOf(id, []) }))
  api.getGenieOneEvalRunProgress.mockReturnValue(new Promise(() => {}))
  api.getGenieOneEvalRunMap.mockImplementation(async (id: string) => ({ built: true, data: estate(id) }))
  api.getCurrentUser.mockResolvedValue({ email: "someone@example.com", is_admin: false, groups: [], auth_source: "obo" })
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

const onOpenRun = vi.fn()
async function show(tab: ScopeResultsTab) {
  await act(async () => root.render(
    <ScopeResults access={ACCESS} scopeId={SCOPE} scopeName={NAME} tab={tab} onOpenRun={onOpenRun} onForbidden={vi.fn()} onOpenSetup={vi.fn()} />,
  ))
  // The Map tab's estate chunk is lazy: wait for it as the page would.
  for (let round = 0; round < 2; round++) {
    await act(async () => { await import("../pathmap/EstateMapView") })
    for (let i = 0; i < 12; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
  }
}
const q = (id: string, within: ParentNode = host) => within.querySelector<HTMLElement>(`[data-testid="${id}"]`)
const qa = (id: string) => [...host.querySelectorAll<HTMLElement>(`[data-testid="${id}"]`)]
const cardOf = (n: number) => host.querySelector<HTMLElement>(`[data-testid="g1e-fix-card"][data-recommendation-id="${hex(n)}"]`)

describe("W2-1 the scope's Fixes tab (the human's walk 2)", () => {
  it("W2-1 headed Fixes, it reads every finished run's recommendations, never a retest's or a running one's", async () => {
    await show("fixes")
    expect(q("g1e-scope-title")?.textContent).toBe("Fixes")
    expect(api.listGenieOneEvalRuns).toHaveBeenCalledWith(100, undefined, SCOPE)
    expect(api.listGenieOneEvalRunRecommendations.mock.calls.map(([id]) => id).sort()).toEqual([R_OLD, R_NEW])
  })

  it("W2-1 shows the fixes of every finished run, each card saying the run it came from", async () => {
    await show("fixes")
    expect(qa("g1e-fix-card").map((c) => c.dataset.recommendationId).sort()).toEqual([hex(2), hex(3), hex(9)])
    expect(q("g1e-fix-from-run", cardOf(2)!)?.textContent).toBe(`From the ${label(NEW)}`)
    expect(q("g1e-fix-from-run", cardOf(3)!)?.textContent).toBe(`From the ${label(OLD)}`)
    expect(q("g1e-fixes-from")?.textContent).toBe("From this scope's 2 finished runs. A fix more than one run proposed shows once, from the newest.")
  })

  it("W2-1 a fix proposed again by a newer run shows once, from the newest", async () => {
    await show("fixes")
    expect(cardOf(1)).toBeNull()
    expect(q("g1e-fix-from-run", cardOf(9)!)?.textContent).toBe(`From the ${label(NEW)}`)
  })

  it("W2-1 a question the fix came from links to its panel in the run the fix came from (HW-2)", async () => {
    await show("fixes")
    const link = cardOf(3)!.querySelector<HTMLAnchorElement>("[data-testid='g1e-fix-question-link']")!
    const url = new URL(link.href)
    expect(url.searchParams.get("run")).toBe(R_OLD)
    expect(url.searchParams.get("q")).toBe("q-3")
  })

  it("W2-1 a run still grading is left out and the rest show; with none graded, the tab says fixes are pending", async () => {
    api.listGenieOneEvalRunRecommendations.mockImplementation(async (id: string) => ({ built: true, data: id === R_NEW ? recsOf(id, [], { ready: false }) : RECS[id] }))
    await show("fixes")
    expect(qa("g1e-fix-card").map((c) => c.dataset.recommendationId).sort()).toEqual([hex(1), hex(3)])
    await act(async () => root.unmount())
    root = createRoot(host)
    api.listGenieOneEvalRunRecommendations.mockImplementation(async (id: string) => ({ built: true, data: recsOf(id, [], { ready: false }) }))
    await show("fixes")
    expect(q("g1e-fixes-pending")).not.toBeNull()
  })

  it("W2-1 with no finished run, the tab says no run has finished and offers Run benchmark", async () => {
    api.listGenieOneEvalRuns.mockResolvedValue([GOING])
    await show("fixes")
    expect(q("g1e-scope-no-results")?.textContent).toContain("No run of this scope has finished yet.")
    expect(api.listGenieOneEvalRunRecommendations).not.toHaveBeenCalled()
  })
})

describe("W2-1 the scope's Map tab: its estate map (F-162; the human's walk 2)", () => {
  it("W2-1 headed Map, it shows the estate map of the scope's newest finished run, and says which run", async () => {
    await show("map")
    expect(q("g1e-scope-title")?.textContent).toBe("Map")
    expect(api.getGenieOneEvalRunMap.mock.calls[0]).toEqual([R_NEW, "estate"])
    expect(q("g1e-estate")).not.toBeNull()
    expect(q("g1e-estate-from")?.textContent).toBe(`From the ${label(NEW)}, the newest with an estate map.`)
  })

  it("W2-1 a run without an estate map (404) is passed over for the next newest that has one", async () => {
    api.getGenieOneEvalRunMap.mockImplementation(async (id: string) => {
      if (id === R_NEW) throw new ApiError("Not found", 404)
      return { built: true, data: estate(id) }
    })
    await show("map")
    expect(api.getGenieOneEvalRunMap.mock.calls).toEqual([[R_NEW, "estate"], [R_OLD, "estate"]])
    expect(q("g1e-estate-from")?.textContent).toBe(`From the ${label(OLD)}, the newest with an estate map.`)
  })

  it("P12 the runs' estate maps are read together, a few at a time, not one after another (pre-walk review 2)", async () => {
    api.getGenieOneEvalRunMap.mockReturnValue(new Promise(() => {}))
    await show("map")
    expect(api.getGenieOneEvalRunMap.mock.calls.map(([id]) => id)).toEqual([R_NEW, R_OLD])
    expect(q("g1e-estate-loading")).not.toBeNull()
  })

  it("P12 the newest run with a map wins, even when an older one answers first", async () => {
    let answerNew: (v: unknown) => void = () => {}
    api.getGenieOneEvalRunMap.mockImplementation((id: string) => id === R_NEW
      ? new Promise((r) => { answerNew = r })
      : Promise.resolve({ built: true, data: estate(id) }))
    await show("map")
    expect(q("g1e-estate")).toBeNull()
    await act(async () => answerNew({ built: true, data: estate(R_NEW) }))
    for (let i = 0; i < 4; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
    expect(q("g1e-estate-from")?.textContent).toBe(`From the ${label(NEW)}, the newest with an estate map.`)
  })

  it("W2-1 when no run has built one yet, the tab says so plainly", async () => {
    api.getGenieOneEvalRunMap.mockRejectedValue(new ApiError("Not found", 404))
    await show("map")
    expect(q("g1e-estate")).toBeNull()
    expect(q("g1e-estate-none")?.textContent).toBe("No run of this scope has built an estate map yet. A run builds one once its answers are graded.")
  })

  it("W2-1 a viewer who neither owns the scope nor administers is told so in place", async () => {
    api.getGenieOneEvalRunMap.mockRejectedValue(new ApiError("Only an owner", 403))
    await show("map")
    expect(q("g1e-estate-not-owner")?.textContent).toBe("Only an owner of this scope, or an admin, can see its estate map.")
  })

  it("W2-1 with no finished run, no map is read and the tab says no run has finished", async () => {
    api.listGenieOneEvalRuns.mockResolvedValue([GOING])
    await show("map")
    expect(api.getGenieOneEvalRunMap).not.toHaveBeenCalled()
    expect(q("g1e-scope-no-results")?.textContent).toContain("No run of this scope has finished yet.")
  })
})
