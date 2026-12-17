// @vitest-environment jsdom
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { GenieOneEvalAccess } from "@/hooks/useGenieOneEvalAccess"
import { ApiError } from "@/lib/api"
import { groupSets } from "@/lib/genie-one-eval-v2"
import type { ScopeTab } from "@/lib/navigation"
import type { ChangeSummary, LevelScorecard, QuestionSetInfo, RunChanges, RunHeadline, RunSummary } from "@/types"
import { CONFIG_EXAMPLE, RECOMMENDATIONS_EXAMPLE, SCORECARD_EXAMPLE, runDetail, runProgress, runSummary } from "../../fixtures"
import type { SetsState } from "../home/useSets"

const api = vi.hoisted(() => ({
  getGenieOneEvalRun: vi.fn(),
  getGenieOneEvalRunProgress: vi.fn(),
  getGenieOneEvalRunScorecard: vi.fn(),
  getGenieOneEvalRunScorecardByLevel: vi.fn(),
  listGenieOneEvalRunRecommendations: vi.fn(),
  getGenieOneEvalRunChanges: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { SetPage } from "./SetPage"

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  api.getGenieOneEvalRunProgress.mockReturnValue(new Promise(() => {}))
  api.getGenieOneEvalRun.mockReturnValue(new Promise(() => {}))
  api.getGenieOneEvalRunScorecard.mockImplementation(async (run_id: string) => ({ built: true, data: { ...SCORECARD_EXAMPLE, run_id } }))
  api.listGenieOneEvalRunRecommendations.mockImplementation(async (run_id: string) => ({
    built: true,
    data: { ...RECOMMENDATIONS_EXAMPLE, run_id, groups: RECOMMENDATIONS_EXAMPLE.groups.map((group) => ({
      ...group, levers: group.levers.map((lever) => ({
        ...lever, recommendations: lever.recommendations.map((rec) => ({ ...rec, run_id })),
      })),
    })) },
  }))
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

const ACCESS: GenieOneEvalAccess = { state: "ready", config: CONFIG_EXAMPLE, error: null, checking: false, recheck: vi.fn(async () => {}) }
const SET: QuestionSetInfo = {
  ref: "/Volumes/main/genie_one_eval/question_sets/finance.yaml", name: "finance", scope: "finance-revenue", kind: "target",
  question_count: 40, version: null, error: null,
}
const headline = (right: number | null, evaluable: number): RunHeadline => ({
  right, evaluable, total: 40, value: right == null ? null : right / evaluable, reason: right == null ? "nothing_evaluable" : null,
  not_evaluable: 40 - evaluable, not_evaluable_by_reason: {}, partial: false, consistent: null, consistency_evaluable: 0,
})
/** A benchmark run's by-level scorecard: 6 of 7 Certified or Defined right, 2 Inferred right of 2 apart. */
const LEVEL_CARD: LevelScorecard = {
  run_id: "r-bench", status: "succeeded", ready: true, scope_id: "finance-revenue", scope_version: 3, benchmark_version: 1,
  headline: { levels: ["certified", "defined"], value: 6 / 7, evaluable: 7, total: 8, interval: null, indicative: false },
  by_level: [{ level: "certified", value: 0.8, evaluable: 5, total: 5, interval: null }, { level: "defined", value: 1, evaluable: 2, total: 2, interval: null }],
  held_out: { by_level: [], too_few: true }, contaminated: { count: 0, asset_refs: [] },
  route_and_relay: null, answer_quality: null, safety: null, coverage: null, judge_trust: [], review: { auto_qualified: 8, reviewed: 0 },
}
const VS: ChangeSummary = {
  with_run_id: "r-base", comparable: true, reason: null, versions_differ: false, shared_questions: 40,
  evaluable_in_both: 37, improved: 3, regressed: 1, unchanged: 33, delta_pts: 16,
}
function run(id: string, startedAt: string, overrides: Partial<RunSummary> = {}): RunSummary {
  return runSummary({
    run_id: id, question_set_ref: SET.ref, question_set_name: "finance", started_at: startedAt, finished_at: startedAt,
    headline: headline(26, 37), baseline: { run_id: "r-base", chosen_by: "person", set_by: "first@example.com", set_at: startedAt },
    vs_baseline: VS, fixes_waiting: { curator: 2 }, eval_principal: null, retest_of: null, ...overrides,
  })
}
const BASE = run("r-base", "2026-11-01T10:00:00Z", { headline: headline(20, 37), vs_baseline: { ...VS, comparable: false, reason: "is_baseline" } })
const LATEST = run("r-new", "2026-11-05T10:00:00Z")
const CHANGES: RunChanges = {
  run_id: LATEST.run_id, baseline: LATEST.baseline!, summary: VS,
  improved_ids: ["q-1", "q-2", "q-3"], regressed_ids: ["q-9"],
  unchanged_ids: Array.from({ length: VS.unchanged! }, (_, i) => `unchanged-${i}`), new_ids: [], retired_ids: [],
}

function data(runs: RunSummary[], overrides: Partial<SetsState> = {}): SetsState {
  return { loading: false, error: null, sets: [SET], runs, groups: groupSets([SET], runs), reload: vi.fn(), refresh: vi.fn(), ...overrides }
}
async function render(d: SetsState, opts: { tab?: ScopeTab; onOpenRun?: ReturnType<typeof vi.fn>; onTabChange?: ReturnType<typeof vi.fn>; hosted?: boolean } = {}) {
  const onOpenRun = opts.onOpenRun ?? vi.fn()
  await act(async () => root.render(
    <SetPage access={ACCESS} data={d} setRef={SET.ref} tab={opts.tab ?? "overview"} onTabChange={opts.onTabChange ?? vi.fn()} onOpenRun={onOpenRun} onForbidden={vi.fn()} onOpenSetup={vi.fn()} hosted={opts.hosted} />,
  ))
  for (let i = 0; i < 3; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
  return onOpenRun
}
const q = (testId: string) => host.querySelector(`[data-testid="${testId}"]`)
const text = (testId: string) => q(testId)?.textContent ?? null
const click = async (testId: string) => act(async () => (q(testId) as HTMLButtonElement).click())

describe("wi_ux2_04 the set's header (AC-WI-UX2-04.1, ux-spec Screen 3)", () => {
  it("wi_ux2_04 the name, Run benchmark, and what defines the set", async () => {
    await render(data([LATEST, BASE]))
    expect(text("g1e-set-title")).toBe("finance-revenue")
    expect(text("g1e-set-scope-line")).toBe("Defined by the question set · 40 questions")
    expect(q("g1e-launch")).toBeNull()
    await click("g1e-set-run")
    expect(q("g1e-launch")).not.toBeNull()
  })

  it("wi_ux2_04 a set only its runs know can't be run, and says why", async () => {
    const d = data([LATEST], { sets: [], groups: groupSets([], [LATEST]) })
    await render(d)
    expect((q("g1e-set-run") as HTMLButtonElement).disabled).toBe(true)
    expect(q("g1e-set")?.textContent).toContain("This question set is no longer listed, so it can't be run.")
  })

  it("wi_ux2_09 a run going for the identity disables Run benchmark, keeps the launch shut, and links to it (AC-WI-UX2-09.4)", async () => {
    const going = runSummary({ ...run("r-other", "2026-11-06T10:00:00Z"), question_set_ref: "/Volumes/main/genie_one_eval/question_sets/sales.yaml", status: "running", phase: "ask", finished_at: null, headline: null })
    const onOpenRun = vi.fn()
    await act(async () => root.render(
      <SetPage access={ACCESS} data={data([going, LATEST, BASE])} setRef={SET.ref} tab="overview" onTabChange={vi.fn()} onOpenRun={onOpenRun} onForbidden={vi.fn()} onOpenSetup={vi.fn()} launch />,
    ))
    expect((q("g1e-set-run") as HTMLButtonElement).disabled).toBe(true)
    expect(q("g1e-launch")).toBeNull()
    expect(text("g1e-set-run-going")).toBe("A run is already going for this identity. View it")
    await act(async () => (q("g1e-set-run-going")!.querySelector("button") as HTMLButtonElement).click())
    expect(onOpenRun).toHaveBeenCalledExactlyOnceWith("r-other")
  })

  it("wi_ux2_04 loading, a failed load with Try again, a 502, and a ref no set or run has", async () => {
    await render(data([], { loading: true }))
    expect(q("g1e-set")?.getAttribute("data-state")).toBe("loading")
    const reload = vi.fn()
    await render(data([], { error: new ApiError("boom", 500), reload }))
    expect(text("g1e-set-error")).toContain("Couldn't load this question set.")
    await act(async () => (q("g1e-set-error")!.querySelector("button") as HTMLButtonElement).click())
    expect(reload).toHaveBeenCalledOnce()
    await render(data([], { error: new ApiError("Databricks API error", 502) }))
    expect(q("g1e-set-upstream")).not.toBeNull()
    await render(data([], { sets: [], groups: [] }))
    expect(text("g1e-set-not-found")).toBe("This question set isn't listed, and no run used it.")
  })

  it("CH-2: a saved benchmark no run has used yet is its own group: its Overview has Run benchmark, never 'isn't listed'", async () => {
    const own = { key: "bench", name: "Revenue checks", current: SET, versions: [SET], runs: [] }
    await render(data([], { sets: [], groups: [own] }))

    expect(q("g1e-set-not-found")).toBeNull()
    expect(q("g1e-set-no-runs-run")).not.toBeNull()
    expect(text("g1e-set-title")).toBe("Revenue checks")
  })

  // Superseded by WI-UX2-07: Fixes joined the set page's tabs; before it, its route showed Overview.
  it("wi_ux2_07 the tabs are Overview, Runs and Fixes; Fixes' route shows the shown run's fixes, selected", async () => {
    const onTabChange = vi.fn()
    await render(data([LATEST, BASE]), { tab: "fixes", onTabChange })
    const tabs = [...host.querySelectorAll("[role='tab']")]
    expect(tabs.map((t) => t.textContent)).toEqual(["Overview", "Runs", "Fixes"])
    expect(tabs.map((t) => t.getAttribute("aria-selected"))).toEqual(["false", "false", "true"])
    expect(q("g1e-set-overview")).toBeNull()
    expect(api.listGenieOneEvalRunRecommendations).toHaveBeenCalledWith("r-new", undefined, { includeReview: true })
    expect(text("g1e-fixes-from")).toMatch(/^From the run of 5 Nov, \d\d:\d\d, the newest finished run\.$/)
    await click("g1e-set-tab-runs")
    expect(onTabChange).toHaveBeenCalledExactlyOnceWith("runs")
  })

  it("wi_ux2_10 the Fixes tab names agents from the recommendations alone, never reading the run's detail (AC-WI-UX2-10.4)", async () => {
    await render(data([LATEST, BASE]), { tab: "fixes" })
    expect(api.listGenieOneEvalRunRecommendations).toHaveBeenCalledWith("r-new", undefined, { includeReview: true })
    expect(api.getGenieOneEvalRun).not.toHaveBeenCalled()
  })

  it("wi_ux2_07 a set with no finished run has no fixes yet, and says so", async () => {
    await render(data([run("r-going", "2026-11-05T10:00:00Z", { status: "running", headline: null })]), { tab: "fixes" })
    expect(text("g1e-set-fixes-none")).toBe("Fixes appear once a run of this set finishes.")
  })

  it("wi_ux2_04 only the selected tab is in the tab order; arrow keys, Home and End move between tabs", async () => {
    const onTabChange = vi.fn()
    await render(data([LATEST, BASE]), { onTabChange })
    expect([...host.querySelectorAll("[role='tab']")].map((t) => t.getAttribute("tabindex"))).toEqual(["0", "-1", "-1"])
    const key = (k: string) => act(async () => {
      host.querySelector("[role='tab'][aria-selected='true']")!.dispatchEvent(new KeyboardEvent("keydown", { key: k, bubbles: true }))
    })
    await key("ArrowRight")
    expect(onTabChange).toHaveBeenLastCalledWith("runs")
    expect(document.activeElement).toBe(q("g1e-set-tab-runs"))
    // Superseded by WI-UX2-07: with Fixes the third tab, ArrowLeft from Overview wraps to it, and End is it.
    await key("ArrowLeft")
    expect(onTabChange).toHaveBeenLastCalledWith("fixes")
    await key("End")
    expect(onTabChange).toHaveBeenLastCalledWith("fixes")
    await key("Home")
    expect(onTabChange).toHaveBeenLastCalledWith("overview")
  })
})

describe("wi_ux2_04 the set's Overview (AC-WI-UX2-04.1 to 04.5)", () => {
  it("R1 separates the authored dataset of an unrun version from an older result", async () => {
    const versions = [5, 4].map((version) => ({
      benchmark_id: "checks", dataset_ref: `main.demo.benchmark_checks__b${version}`, version, created_at: null, item_count: 1,
    }))
    const sets = versions.map((v) => ({ ...SET, ref: v.dataset_ref }))
    const older = { ...LATEST, question_set_ref: sets[1].ref }
    const onOpenRun = vi.fn()
    const d = data([older], { sets, groups: groupSets(sets, [older]) })
    await act(async () => root.render(<SetPage access={ACCESS} data={d} setRef={sets[0].ref} currentVersion={5}
      versions={versions} hosted tab="overview" onTabChange={vi.fn()} onOpenRun={onOpenRun} onForbidden={vi.fn()} onOpenSetup={vi.fn()} />))
    expect(text("g1e-set-overview")).toContain("We haven't checked version 5 yet")
    expect(text("g1e-earlier-run")).toContain("version 4")
    expect(q("g1e-headline")).toBeNull()
    await click("g1e-earlier-run")
    expect(onOpenRun).toHaveBeenCalledWith("r-new")
  })

  it("R1 never displays suggestions from a different source run", async () => {
    api.listGenieOneEvalRunRecommendations.mockResolvedValueOnce({ built: true, data: RECOMMENDATIONS_EXAMPLE })
    await render(data([LATEST, BASE]))
    expect(q("g1e-causes-row")).toBeNull()
    expect(text("g1e-causes-error")).toContain("Couldn't load suggested changes")
  })

  it("R1 keeps a previous file digest separate even at the same path", async () => {
    const old = { ...LATEST, question_set_version: "v4", eval_identity: "group" as const, eval_principal_name: "Earlier" }
    const current = { ...SET, version: "v5" }
    const open = await render(data([old], { groups: groupSets([current], [old]) }))
    expect(q("g1e-headline")).toBeNull()
    expect(text("g1e-set-overview")).toContain("We haven't checked version 5 yet")
    expect(text("g1e-set-overview")).not.toContain("No results yet")
    expect(api.getGenieOneEvalRunScorecard).not.toHaveBeenCalled()
    expect(text("g1e-earlier-run")).toContain("v4")
    await click("g1e-earlier-run")
    expect(open).toHaveBeenCalledWith("r-new")
  })

  it("R1 separates questions from the run, its exact wrong answers and its own fixes", async () => {
    const run = { ...LATEST, headline: { ...headline(36, 37), wrong_question_ids: ["q-only"] } }
    const open = await render(data([run, BASE]))
    expect(q("g1e-headline")?.textContent).toContain("Review 1 incorrect answer")
    await click("g1e-causes-wrong")
    expect(open).toHaveBeenLastCalledWith("r-new", { filter: expect.objectContaining({ questionIds: ["q-only"], token: "is:wrong" }) })
    await click("g1e-view-answers")
    expect(open).toHaveBeenLastCalledWith("r-new", { tab: "questions" })
    await click("g1e-run-fixes")
    expect(open).toHaveBeenLastCalledWith("r-new", { tab: "recommendations" })
  })

  it("R1 keeps older curated answer-accuracy links pinned to their measure IDs", async () => {
    const open = await render(data([{ ...LATEST, headline: { ...headline(40, 42), total: 42, not_evaluable: 0 } }]))
    expect(text("g1e-causes-wrong")).toBe("Review 2 incorrect answers")
    await click("g1e-causes-wrong")
    expect(open).toHaveBeenCalledWith("r-new", { filter: expect.objectContaining({ questionIds: ["q-07", "q-19"], token: "is:wrong" }) })
  })

  it("R1 refuses an incomplete change cohort even for the right pair", async () => {
    api.getGenieOneEvalRunChanges.mockResolvedValue({ run_id: "r-new", summary: VS, improved_ids: ["a", "b", "a"] })
    const open = await render(data([LATEST, BASE]))
    await click("g1e-changes-improved")
    expect(open).not.toHaveBeenCalled()
    expect(q("g1e-changes-error")).not.toBeNull()
  })

  it("wi_ux2_04 the newest full run against the baseline: the headline and arrow, changes, causes, fixes waiting, how answers were made", async () => {
    await render(data([LATEST, BASE]))
    expect(text("g1e-set-latest")).toMatch(/^Latest run .* vs baseline: run of 1 Nov, \d\d:\d\d$/)
    expect(text("g1e-headline-pct")).toBe("70%")
    expect(text("g1e-headline-arrow")).toBe("▲ 16 pts")
    // the pre-walk review 3.11: the changes card's one title, as the Summary's
    expect(q("g1e-changes")?.querySelector("h2")?.textContent).toBe("Changes from the baseline")
    expect(q("g1e-causes")?.querySelector("h2")?.textContent).toBe("Suggested changes for this run")
    expect(q("g1e-answers")?.querySelector("h2")?.textContent).toBe("How answers were made")
    // The set's Overview leaves fix confidence to the run's Summary.
    expect(q("g1e-answers-fix-confidence")).toBeNull()
    expect(q("g1e-fixes-waiting-row")?.textContent).toBe("Curator2")
    expect(text("g1e-not-measured")).toBe("Not measured in this run: conversation quality, context readiness, from certified sources, judge agreement, safety.")
  })

  it("wi_ux2_04 the unchanged count opens its questions too", async () => {
    const summary = { ...VS, evaluable_in_both: 6, unchanged: 2 }
    const changes: RunChanges = { run_id: "r-new", baseline: LATEST.baseline!, summary, improved_ids: ["q-1", "q-2", "q-3"], regressed_ids: ["q-9"], unchanged_ids: ["q-4", "q-5"], new_ids: [], retired_ids: [] }
    api.getGenieOneEvalRunChanges.mockResolvedValue(changes)
    const onOpenRun = await render(data([{ ...LATEST, vs_baseline: summary }, BASE]))
    await click("g1e-changes-unchanged")
    expect(onOpenRun).toHaveBeenCalledExactlyOnceWith("r-new", { filter: { label: "Unchanged since the baseline", questionIds: ["q-4", "q-5"], token: "is:unchanged" } })
  })

  it("wi_ux2_04 changes against a baseline that has since moved never filter this run's questions", async () => {
    api.getGenieOneEvalRunChanges.mockResolvedValue({ run_id: "r-new", baseline: null, summary: { ...VS, with_run_id: "r-later-base" }, improved_ids: ["q-1"], regressed_ids: ["q-9"], unchanged_ids: [], new_ids: [], retired_ids: [] })
    const onOpenRun = await render(data([LATEST, BASE]))
    await click("g1e-changes-regressed")
    expect(onOpenRun).not.toHaveBeenCalled()
    expect(text("g1e-changes-error")).toBe("These runs can't be compared any more. Reload to see why.")
  })

  it("wi_ux2_04 nothing evaluable in both runs is said, never read as 0 regressed and 0 improved", async () => {
    const vs = { ...VS, evaluable_in_both: 0, improved: 0, regressed: 0, unchanged: 0, delta_pts: null }
    await render(data([run("r-new", "2026-11-05T10:00:00Z", { vs_baseline: vs }), BASE]))
    expect(text("g1e-changes-none")).toBe("No question was evaluable in both runs, so nothing can be compared.")
    expect(q("g1e-headline-arrow")).toBeNull()
  })

  it("wi_ux2_04 a changes count opens the run's Questions on those questions", async () => {
    api.getGenieOneEvalRunChanges.mockResolvedValue(CHANGES)
    const onOpenRun = await render(data([LATEST, BASE]))
    await click("g1e-changes-regressed")
    expect(api.getGenieOneEvalRunChanges).toHaveBeenCalledExactlyOnceWith("r-new")
    expect(onOpenRun).toHaveBeenCalledExactlyOnceWith("r-new", { filter: { label: "Regressed since the baseline", questionIds: ["q-9"], token: "is:regressed" } })
  })

  it.each([
    ["another run", { run_id: "r-other" }],
    ["a moved baseline", { summary: { ...VS, with_run_id: "r-later-base" } }],
  ])("rejects complete question lists from %s even when every count agrees", async (_, differentPair) => {
    api.getGenieOneEvalRunChanges.mockResolvedValue({ ...CHANGES, baseline: null, ...differentPair })
    const onOpenRun = await render(data([LATEST, BASE]))
    await click("g1e-changes-regressed")
    expect(onOpenRun).not.toHaveBeenCalled()
    expect(text("g1e-changes-error")).toBe("These runs can't be compared any more. Reload to see why.")
  })

  it("wi_ux2_04 changes for another run never filter this one's questions", async () => {
    api.getGenieOneEvalRunChanges.mockResolvedValue({ run_id: "r-other", baseline: null, summary: VS, improved_ids: ["q-1"], regressed_ids: ["q-9"], unchanged_ids: [], new_ids: [], retired_ids: [] })
    const onOpenRun = await render(data([LATEST, BASE]))
    await click("g1e-changes-regressed")
    expect(onOpenRun).not.toHaveBeenCalled()
    expect(text("g1e-changes-error")).toBe("These runs can't be compared any more. Reload to see why.")
  })

  it("wi_ux2_04 Open fixes opens the run's recommendations", async () => {
    const onOpenRun = await render(data([LATEST, BASE]))
    await click("g1e-fixes-waiting-open")
    expect(onOpenRun).toHaveBeenCalledExactlyOnceWith("r-new", { tab: "recommendations" })
  })

  it("wi_ux2_04 a retest is never the Overview's run: the last full run is", async () => {
    const retest = run("r-retest", "2026-11-06T10:00:00Z", { headline: headline(2, 2), retest_of: ["rec-1"] })
    await render(data([retest, LATEST, BASE]))
    expect(text("g1e-headline-pct")).toBe("70%")
  })

  it("wi_ux2_04 a run in progress shows its band above the last finished run, and opens it", async () => {
    api.getGenieOneEvalRunProgress.mockResolvedValue(runProgress({ asks_done: 8, asks_total: 80 }))
    const running = run("r-run", "2026-11-06T10:00:00Z", { status: "running", phase: "ask", finished_at: null, headline: null })
    const onOpenRun = await render(data([running, LATEST, BASE]))
    expect(text("g1e-set-running")).toMatch(/^◐ Run in progress · asking 8 of 80 · started .* · View runShowing the last finished run until this one is graded\.$/)
    expect(text("g1e-headline-pct")).toBe("70%")
    await act(async () => (q("g1e-set-running")!.querySelector("button") as HTMLButtonElement).click())
    expect(onOpenRun).toHaveBeenCalledExactlyOnceWith("r-run")
  })

  it("wi_ux2_04 when the running run ends, the page reloads its runs behind what is shown", async () => {
    api.getGenieOneEvalRunProgress.mockResolvedValue(runProgress({ status: "succeeded", phase: "publish" }))
    const running = run("r-run", "2026-11-06T10:00:00Z", { status: "running", phase: "ask", finished_at: null, headline: null })
    const d = data([running, LATEST, BASE])
    await render(d)
    expect(d.refresh).toHaveBeenCalledOnce()
    expect(d.reload).not.toHaveBeenCalled()
  })

  it("wi_ux2_04 a retest's own running or failed state isn't the set's: no band for it", async () => {
    const running = run("r-rt", "2026-11-06T10:00:00Z", { status: "running", phase: "ask", finished_at: null, headline: null, retest_of: ["rec-1"] })
    await render(data([running, LATEST, BASE]))
    expect(q("g1e-set-running")).toBeNull()
    const failed = run("r-rt", "2026-11-06T10:00:00Z", { status: "failed", headline: null, retest_of: ["rec-1"] })
    await render(data([failed, LATEST, BASE]))
    expect(q("g1e-set-failed")).toBeNull()
    expect(text("g1e-headline-pct")).toBe("70%")
  })

  it("wi_ux2_04 a failed last run's raw error stays on the run's page; the band opens the run, and Run again opens the launch", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({ error: "ask failed: quota" }, { status: "failed" }))
    const failed = run("r-fail", "2026-11-06T10:00:00Z", { status: "failed", headline: null })
    const onOpenRun = await render(data([failed, LATEST, BASE]))
    expect(text("g1e-set-failed")).toBe("The last run failed.See what happenedRun again")
    const [see, again] = [...q("g1e-set-failed")!.querySelectorAll("button")]
    await act(async () => (see as HTMLButtonElement).click())
    expect(onOpenRun).toHaveBeenCalledExactlyOnceWith("r-fail")
    await act(async () => (again as HTMLButtonElement).click())
    expect(q("g1e-launch")).not.toBeNull()
  })

  it("wi_ux2_04 a set that never ran: No results yet, and Run benchmark opens the launch", async () => {
    await render(data([]))
    expect(text("g1e-set-no-runs")).toBe("No results yet. Run the benchmark to see how Genie One answers finance-revenue.Run benchmark")
    await click("g1e-set-no-runs-run")
    expect(q("g1e-launch")).not.toBeNull()
  })

  it("wi_m3g_18 a benchmark run's Overview reads its headline by level, never the blended one (gap 10)", async () => {
    api.getGenieOneEvalRunScorecardByLevel.mockResolvedValue({ built: true, data: LEVEL_CARD })
    await render(data([run("r-bench", "2026-11-15T10:00:00Z", { benchmark_version: 1 })]))
    expect(text("g1e-level-headline-count")).toBe("6 of 7 Certified or Defined right")
    expect(q("g1e-headline")).toBeNull()
  })

  it("wi_m3g_18 a benchmark run with no headline gets the by-level empty state, not the no-headline card (gap 9)", async () => {
    api.getGenieOneEvalRunScorecardByLevel.mockResolvedValue({ built: true, data: { ...LEVEL_CARD, headline: null, ready: true } })
    await render(data([run("r-bench", "2026-11-15T10:00:00Z", { benchmark_version: 1, headline: null })]))
    expect(text("g1e-level-headline-none")).toBe("No Certified or Defined question could be checked.")
    expect(q("g1e-set-no-headline")).toBeNull()
  })

  it("wi_ux2_04 a backend before 1.21 sends no headline: the Overview says so and asks for no results", async () => {
    const old = runSummary({ question_set_ref: SET.ref })
    await render(data([old]))
    expect(text("g1e-set-no-headline")).toBe("Answer accuracy isn't available for this run. Open the run") // review 2, S11
    expect(api.getGenieOneEvalRunScorecard).not.toHaveBeenCalled()
    expect(api.listGenieOneEvalRunRecommendations).not.toHaveBeenCalled()
  })
})

describe("CV1 E: hosted in a benchmark's page, the set page has one navigation and one heading", () => {
  it("hosted: no tab row, no page heading, no tab panel of its own; the page's tab drives the content and Run benchmark stays", async () => {
    await render(data([LATEST, BASE]), { tab: "fixes", hosted: true })
    expect(host.querySelector("[role='tablist']")).toBeNull()
    expect([...host.querySelectorAll("[role='tab']")]).toEqual([])
    expect(q("g1e-page-head")).toBeNull()
    expect(q("g1e-set-title")).toBeNull()
    expect(host.querySelector("[role='tabpanel']")).toBeNull()
    expect(q("g1e-set-run")).not.toBeNull()
    expect(text("g1e-fixes-from")).toMatch(/^From the run of 5 Nov/)
  })

  it("hosted: the Runs tab's content shows with no heading of its own (the page's Runs tab is the heading)", async () => {
    await render(data([LATEST, BASE]), { tab: "runs", hosted: true })
    expect(q("g1e-page-head")).toBeNull()
    expect(host.querySelectorAll("h1").length).toBe(0)
  })

  it("standalone, the set page keeps its own tabs and heading", async () => {
    await render(data([LATEST, BASE]), { tab: "overview" })
    expect(host.querySelectorAll("[role='tab']").length).toBe(3)
    expect(text("g1e-set-title")).toBe("finance-revenue")
  })
})

describe("wi_ux2_10 each set tab has its own header (AC-WI-UX2-10.5, the frames)", () => {
  it("wi_ux2_10 Overview is the set's name and scope line; Runs and Fixes are titled by the tab, Run benchmark beside each", async () => {
    await render(data([LATEST, BASE]), { tab: "overview" })
    expect(text("g1e-set-title")).toBe("finance-revenue")
    expect(q("g1e-set-scope-line")).not.toBeNull()
    for (const [tab, title] of [["runs", "Runs"], ["fixes", "Fixes"]] as const) {
      await render(data([LATEST, BASE]), { tab })
      expect(text("g1e-set-title")).toBe(title)
      expect(q("g1e-set-scope-line")).toBeNull()
      expect(q("g1e-set-run")).not.toBeNull()
    }
  })
})
