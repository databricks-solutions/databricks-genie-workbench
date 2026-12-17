// @vitest-environment jsdom
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { ApiError } from "@/lib/api"
import { groupSets } from "@/lib/genie-one-eval-v2"
import type { ChangeSummary, QuestionSetInfo, RunChanges, RunHeadline, RunRecommendations, RunSummary } from "@/types"
import { HIDDEN_RECOMMENDATION, RECOMMENDATION_EXAMPLE, RECOMMENDATIONS_EXAMPLE, SCORECARD_EXAMPLE, runSummary } from "../../fixtures"

const api = vi.hoisted(() => ({
  getGenieOneEvalRunScorecard: vi.fn(),
  listGenieOneEvalRunRecommendations: vi.fn(),
  getGenieOneEvalRunChanges: vi.fn(),
  setGenieOneEvalRunAsBaseline: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { RunsTab } from "./RunsTab"

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  api.getGenieOneEvalRunScorecard.mockResolvedValue({ built: true, data: SCORECARD_EXAMPLE })
  api.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: true, data: RECOMMENDATIONS_EXAMPLE })
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

const SET: QuestionSetInfo = {
  ref: "/Volumes/main/genie_one_eval/question_sets/finance.yaml", name: "finance", scope: "finance-revenue", kind: "target",
  question_count: 40, version: null, error: null,
}
const headline = (right: number | null, evaluable: number): RunHeadline => ({
  right, evaluable, total: 40, value: right == null ? null : right / evaluable, reason: right == null ? "nothing_evaluable" : null,
  not_evaluable: 40 - evaluable, not_evaluable_by_reason: {}, partial: false, consistent: null, consistency_evaluable: 0,
})
const VS: ChangeSummary = {
  with_run_id: "r-base", comparable: true, reason: null, versions_differ: false, shared_questions: 40,
  evaluable_in_both: 37, improved: 3, regressed: 1, unchanged: 33, delta_pts: 16,
}
function run(id: string, startedAt: string, overrides: Partial<RunSummary> = {}): RunSummary {
  return runSummary({
    run_id: id, question_set_ref: SET.ref, question_set_name: "finance", started_at: startedAt, finished_at: startedAt,
    headline: headline(26, 37), baseline: { run_id: "r-base", chosen_by: "first_run", set_by: null, set_at: null },
    vs_baseline: VS, eval_identity: "eval_sp", eval_principal: "eval-sp-fixture", retest_of: null, ...overrides,
  })
}
// 1.21 keeps a pair with nothing evaluable in both comparable, with zero counts.
const NOTHING_IN_BOTH: ChangeSummary = { ...VS, evaluable_in_both: 0, improved: 0, regressed: 0, unchanged: 0, delta_pts: null }
const BASE = run("r-base", "2026-11-01T10:00:00Z", { headline: headline(20, 37), vs_baseline: { ...VS, comparable: false, reason: "is_baseline" } })
const MID = run("r-mid", "2026-11-03T10:00:00Z", { headline: headline(null, 0), vs_baseline: NOTHING_IN_BOTH })
const NEW = run("r-new", "2026-11-05T10:00:00Z")
const RETEST = run("r-retest", "2026-11-06T10:00:00Z", { retest_of: ["rec-1", "rec-2"] })
const OTHER = run("r-other", "2026-11-04T10:00:00Z", { eval_identity: "app", vs_baseline: { ...VS, comparable: false, reason: "other_identity" } })
const RUNNING = run("r-run", "2026-11-07T10:00:00Z", { status: "running", phase: "ask", finished_at: null, headline: null, vs_baseline: null })
const RUNS = [RUNNING, RETEST, NEW, OTHER, MID, BASE]

const CHANGES: RunChanges = {
  run_id: "r-new", baseline: BASE.baseline!, summary: VS,
  improved_ids: ["q-1", "q-2", "q-3"], regressed_ids: ["q-9"],
  unchanged_ids: Array.from({ length: 33 }, (_, i) => `same-${i}`), new_ids: [], retired_ids: ["q-old"],
}

async function render(runs: RunSummary[] = RUNS) {
  const h = { onOpenRun: vi.fn(), onForbidden: vi.fn(), onBaselineSet: vi.fn() }
  const [group] = groupSets([SET], runs)
  await act(async () => root.render(<RunsTab group={group} {...h} />))
  return h
}
const settle = async () => { for (let i = 0; i < 3; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) }) }
const q = (testId: string, within: ParentNode = host) => within.querySelector(`[data-testid="${testId}"]`)
const row = (id: string) => host.querySelector(`[data-testid="g1e-runs-row"][data-run-id="${id}"]`)!
const cell = (id: string, testId: string) => q(testId, row(id))?.textContent ?? null
const click = async (el: Element | null) => act(async () => (el as HTMLElement).click())
async function compare(a: string, b: string) {
  await click(q("g1e-runs-pick", row(a)))
  await click(q("g1e-runs-pick", row(b)))
  await click(q("g1e-compare-go"))
  await settle()
}

describe("wi_ux2_08 the Runs table (AC-WI-UX2-08.1, 08.2)", () => {
  it("wi_ux2_08 every run is listed, newest first, with accuracy, vs base and status", async () => {
    await render()
    expect([...host.querySelectorAll("[data-testid='g1e-runs-row']")].map((r) => r.getAttribute("data-run-id")))
      .toEqual(["r-run", "r-retest", "r-new", "r-other", "r-mid", "r-base"])
    expect(cell("r-new", "g1e-runs-accuracy")).toBe("70% (26 of 37)")
    expect(cell("r-new", "g1e-runs-vs")).toBe("▲ 16")
    expect(cell("r-mid", "g1e-runs-accuracy")).toBe("Nothing evaluable")
    expect(cell("r-run", "g1e-runs-accuracy")).toBe("–")
    expect(cell("r-base", "g1e-runs-status")).toBe("★ Baseline")
    expect(q("g1e-runs-baseline-star", row("r-base"))).not.toBeNull()
    expect(q("g1e-runs-baseline-star", row("r-new"))).toBeNull()
  })

  it("wi_ux2_08 a run that can't be compared names why, never an arrow", async () => {
    await render()
    expect(cell("r-other", "g1e-runs-vs")).toBe("Not comparable (another identity)")
    expect(cell("r-other", "g1e-runs-vs")).not.toMatch(/[▲▼]/)
  })

  it("wi_ux2_08 nothing evaluable in both runs is said, never read as unchanged", async () => {
    await render()
    expect(cell("r-mid", "g1e-runs-vs")).toBe("Nothing evaluable in both")
  })

  it("wi_ux2_08 another version names the shared questions and draws no arrow: the percentages cover different questions", async () => {
    await render([run("r-new", "2026-11-05T10:00:00Z", { vs_baseline: { ...VS, versions_differ: true, shared_questions: 39 } }), BASE])
    expect(cell("r-new", "g1e-runs-vs")).toBe("Another version · 39 shared")
  })

  it("keeps unread totals distinct from explicit zero in the Runs table", async () => {
    await render([{ ...NEW, vs_baseline: { ...VS, versions_differ: true, shared_questions: null } },
      { ...MID, vs_baseline: { ...VS, evaluable_in_both: null } }, BASE])
    expect(cell("r-new", "g1e-runs-vs")).toBe("–")
    expect(cell("r-mid", "g1e-runs-vs")).toBe("–")
  })

  it("wi_ux2_08 a partial figure is tagged and draws no arrow", async () => {
    await render([run("r-new", "2026-11-05T10:00:00Z", { status: "partial", headline: { ...headline(26, 37), partial: true } }), BASE])
    expect(cell("r-new", "g1e-runs-accuracy")).toMatch(/^70% \(26 of 37\)partial/)
    expect(q("g1e-runs-partial", row("r-new"))?.getAttribute("title")).toBe("Some repeats errored. The figure covers what was answered.")
    expect(cell("r-new", "g1e-runs-vs")).toBe("Partial, no arrow")
    expect(q("g1e-runs-status", row("r-new"))?.getAttribute("title")).toBe("Some repeats errored. The figure covers what was answered.")
  })

  it("wi_ux2_08 the baseline star is announced as an image named baseline", async () => {
    await render()
    const star = q("g1e-runs-baseline-star", row("r-base"))!
    expect(star.getAttribute("role")).toBe("img")
    expect(star.getAttribute("aria-label")).toBe("baseline")
  })

  it("wi_ux2_08 a retest row says which fixes it retested and shows no accuracy, pick or Set as baseline", async () => {
    await render()
    expect(cell("r-retest", "g1e-runs-retest")).toBe("Retest of 2 fixes")
    expect(q("g1e-runs-accuracy", row("r-retest"))).toBeNull()
    expect(q("g1e-runs-pick", row("r-retest"))).toBeNull()
    expect(q("g1e-runs-set-baseline", row("r-retest"))).toBeNull()
  })

  it("wi_ux2_08 an unfinished run can't be picked or made the baseline; the baseline can't be set again", async () => {
    await render()
    expect(q("g1e-runs-pick", row("r-run"))).toBeNull()
    expect(q("g1e-runs-set-baseline", row("r-run"))).toBeNull()
    expect(q("g1e-runs-set-baseline", row("r-base"))).toBeNull()
  })

  it("wi_ux2_08 the trend plots only the comparable full runs, with the baseline starred", async () => {
    await render()
    // Not the other identity's run, the nothing-evaluable run, the retest or the running one.
    expect(host.querySelectorAll("[data-testid='g1e-trend-point']")).toHaveLength(1)
    expect(host.querySelectorAll("[data-testid='g1e-trend-baseline']")).toHaveLength(1)
    expect(host.querySelector("#g1e-trend-caption")?.textContent).toMatch(/^Answer accuracy over 2 comparable runs, .* ★ marks the baseline\. The table below lists every run\.$/)
  })

  it("wi_ux2_08 the trend keys the evaluation identity by its principal, like the backend: another principal isn't plotted", async () => {
    await render([NEW, run("r-sp2", "2026-11-04T10:00:00Z", { eval_principal: "another-sp-fixture" }), run("r-case", "2026-11-03T10:00:00Z", { eval_principal: " EVAL-SP-FIXTURE " }), BASE])
    expect(host.querySelector("#g1e-trend-caption")?.textContent).toMatch(/^Answer accuracy over 3 comparable runs/)
  })

  it("wi_ux2_08 an evaluation identity with no principal is unknown, so nothing is plotted", async () => {
    await render([run("r-new", "2026-11-05T10:00:00Z", { eval_principal: null }), run("r-base", "2026-11-01T10:00:00Z", { eval_principal: null })])
    expect(q("g1e-trend-none")).not.toBeNull()
  })

  it("wi_ux2_08 no runs: the tab says so", async () => {
    await render([])
    expect(q("g1e-runs-tab-empty")?.textContent).toBe("No runs yet.")
  })

  it("wi_ux2_08 a run's name opens it", async () => {
    const h = await render()
    await click(row("r-mid").querySelectorAll("td")[1].querySelector("button"))
    expect(h.onOpenRun).toHaveBeenCalledExactlyOnceWith("r-mid")
  })
})

describe("wi_ux2_08 Set as baseline (AC-WI-UX2-08.4)", () => {
  it("wi_ux2_08 sets the run as baseline, then the page reloads its runs", async () => {
    let resolve!: () => void
    api.setGenieOneEvalRunAsBaseline.mockReturnValue(new Promise<void>((r) => { resolve = r }))
    const h = await render()
    await click(q("g1e-runs-set-baseline", row("r-new")))
    expect(api.setGenieOneEvalRunAsBaseline).toHaveBeenCalledExactlyOnceWith("r-new")
    expect(cell("r-new", "g1e-runs-set-baseline")).toBe("Setting…")
    expect((q("g1e-runs-set-baseline", row("r-mid")) as HTMLButtonElement).disabled).toBe(true)
    await act(async () => { resolve(); await Promise.resolve() })
    expect(h.onBaselineSet).toHaveBeenCalledOnce()
  })

  it("wi_ux2_08 a refused change says why and leaves the baseline as it was", async () => {
    api.setGenieOneEvalRunAsBaseline.mockRejectedValue(new ApiError("This run hasn't finished.", 409))
    const h = await render()
    await click(q("g1e-runs-set-baseline", row("r-new")))
    await settle()
    expect(q("g1e-runs-baseline-error")?.textContent).toBe("This run hasn't finished.")
    expect(h.onBaselineSet).not.toHaveBeenCalled()
    expect(cell("r-base", "g1e-runs-status")).toBe("★ Baseline")
  })

  it("wi_ux2_08 a 403 hands off to the access check", async () => {
    api.setGenieOneEvalRunAsBaseline.mockRejectedValue(new ApiError("Forbidden", 403))
    const h = await render()
    await click(q("g1e-runs-set-baseline", row("r-new")))
    await settle()
    expect(h.onForbidden).toHaveBeenCalledOnce()
    expect(q("g1e-runs-baseline-error")).toBeNull()
  })
})

describe("wi_ux2_08 two runs compared (AC-WI-UX2-08.3)", () => {
  beforeEach(() => {
    // The positive and negative comparison cases must both have usable suggestions.
    // A mismatched run ID would suppress them before the comparison guard can be tested.
    const suggestions = (run_id: string): RunRecommendations => ({
      ...RECOMMENDATIONS_EXAMPLE, run_id, groups: [{ ...RECOMMENDATIONS_EXAMPLE.groups[0], levers: [{
        lever: "page", recommendations: [RECOMMENDATION_EXAMPLE, ...(run_id === "r-new" ? [HIDDEN_RECOMMENDATION] : [])]
          .map((rec) => ({ ...rec, run_id })),
      }] }],
    })
    api.listGenieOneEvalRunRecommendations.mockImplementation(async (id: string) => ({ built: true, data: suggestions(id) }))
  })

  it("wi_ux2_08 Compare waits for two picks, and a third pick drops the first", async () => {
    await render()
    expect((q("g1e-compare-go") as HTMLButtonElement).disabled).toBe(true)
    await click(q("g1e-runs-pick", row("r-new")))
    expect((q("g1e-compare-go") as HTMLButtonElement).disabled).toBe(true)
    await click(q("g1e-runs-pick", row("r-mid")))
    await click(q("g1e-runs-pick", row("r-base")))
    const checked = [...host.querySelectorAll<HTMLInputElement>("[data-testid='g1e-runs-pick']")].filter((c) => c.checked)
    expect(checked.map((c) => c.closest("[data-run-id]")?.getAttribute("data-run-id"))).toEqual(["r-mid", "r-base"])
  })

  it("wi_ux2_08 the newer run is compared with the older, whatever the pick order, and each count opens its questions", async () => {
    api.getGenieOneEvalRunChanges.mockResolvedValue({ ...CHANGES, new_ids: ["q-new"] })
    const h = await render()
    await compare("r-base", "r-new")
    expect(api.getGenieOneEvalRunChanges).toHaveBeenCalledExactlyOnceWith("r-new", "r-base")
    expect([...host.querySelectorAll("[data-testid='g1e-compare-side']")].map((s) => s.querySelector("p:nth-child(2)")?.textContent)).toEqual(["70%", "54%"])
    expect(q("g1e-compare-counts")?.textContent).toBe("Regressed 1Improved 3New 1Retired 1")
    await click(q("g1e-compare-regressed"))
    expect(h.onOpenRun).toHaveBeenLastCalledWith("r-new", { filter: { label: expect.stringMatching(/^Regressed since run of 1 Nov/), questionIds: ["q-9"] } })
    await click(q("g1e-compare-new"))
    expect(h.onOpenRun).toHaveBeenLastCalledWith("r-new", { filter: { label: expect.stringMatching(/^Not asked in run of 1 Nov/), questionIds: ["q-new"] } })
    // A retired question was only asked in the older run, so it opens there.
    await click(q("g1e-compare-retired"))
    expect(h.onOpenRun).toHaveBeenLastCalledWith("r-base", { filter: { label: expect.stringMatching(/^Not asked in run of 5 Nov/), questionIds: ["q-old"] } })
  })

  it("wi_ux2_08 a count of zero is text, not a button", async () => {
    api.getGenieOneEvalRunChanges.mockResolvedValue(CHANGES)
    await render()
    await compare("r-new", "r-base")
    expect(q("g1e-compare-new")?.tagName).toBe("SPAN")
    expect(q("g1e-compare-new")?.textContent).toBe("New 0")
  })

  it.each([
    ["missing improvements", { improved_ids: null }],
    ["short list of unchanged IDs", { unchanged_ids: [] }],
    ["missing new IDs", { new_ids: null }],
    ["missing retired IDs", { retired_ids: null }],
    ["blank ID", { regressed_ids: [" "] }],
    ["duplicate IDs", { improved_ids: ["a", "b", "a"] }],
    ["overlapping outcomes", { regressed_ids: ["q-1"] }],
    ["retired and new", { new_ids: ["q-old"] }],
    ["retired and shared", { retired_ids: ["q-9"] }],
  ] as const)("rejects incomplete comparison membership: %s", async (_, invalid) => {
    api.getGenieOneEvalRunChanges.mockResolvedValue({ ...CHANGES, ...invalid })
    await render()
    await compare("r-new", "r-base")
    expect(q("g1e-compare-error")?.textContent).toContain("unavailable")
    expect(q("g1e-compare-counts")?.textContent).toContain("Improved 3")
    expect(q("g1e-compare-counts")?.textContent).not.toContain(" 0")
    expect(q("g1e-compare-counts")?.querySelector("button")).toBeNull()
    expect(q("g1e-compare-causes")).toBeNull()
  })

  it.each([
    { evaluable_in_both: null }, { shared_questions: null, versions_differ: true },
    { regressed: null }, { shared_questions: 36 }, { evaluable_in_both: 38 },
  ])("never substitutes zero for missing or inconsistent comparison totals: %o", async (invalid) => {
    api.getGenieOneEvalRunChanges.mockResolvedValue({ ...CHANGES, summary: { ...VS, ...invalid } })
    await render()
    await compare("r-new", "r-base")
    expect(q("g1e-compare-error")).not.toBeNull()
    expect(q("g1e-compare-evaluable")).toBeNull()
    expect(q("g1e-compare-counts")).toBeNull()
    expect(q("g1e-compare-causes")).toBeNull()
  })

  it("checks an explicitly selected pair independently of the set's baseline", async () => {
    api.getGenieOneEvalRunChanges.mockResolvedValue({ ...CHANGES, summary: { ...VS, with_run_id: "r-mid" } })
    const h = await render()
    await compare("r-new", "r-mid")
    await click(q("g1e-compare-retired"))
    expect(h.onOpenRun).toHaveBeenCalledWith("r-mid", { filter: expect.objectContaining({ questionIds: ["q-old"] }) })
  })

  it("wi_ux2_08 versions differing says how many questions both share", async () => {
    api.getGenieOneEvalRunChanges.mockResolvedValue({ ...CHANGES, summary: { ...VS, versions_differ: true, shared_questions: 39 } })
    await render()
    await compare("r-new", "r-base")
    expect(q("g1e-compare-versions-differ")?.textContent).toBe("These runs asked different versions of the question set. Comparing the 39 questions both share.")
  })

  it("wi_ux2_08 runs that can't be compared say why, and show no counts or causes", async () => {
    api.getGenieOneEvalRunChanges.mockResolvedValue({ ...CHANGES, run_id: "r-new", summary: { ...VS, with_run_id: "r-other", comparable: false, reason: "other_identity" } })
    await render()
    await compare("r-new", "r-other")
    expect(q("g1e-compare-not-comparable")?.textContent).toBe("These runs can't be compared: another identity.")
    expect(q("g1e-compare-counts")).toBeNull()
    expect(q("g1e-compare-causes")).toBeNull()
  })

  it("wi_ux2_08 a comparison of another pair never opens questions, or sets causes side by side", async () => {
    api.getGenieOneEvalRunChanges.mockResolvedValue({ ...CHANGES, summary: { ...VS, with_run_id: "r-mid" } })
    await render()
    await compare("r-new", "r-base")
    expect(q("g1e-compare-error")?.textContent).toBe("Couldn't compare these runs.")
    expect(q("g1e-compare-counts")).toBeNull()
    expect(q("g1e-compare-causes")).toBeNull()
  })

  it("wi_ux2_08 nothing evaluable in both says so, with no regressed, improved or cause counts", async () => {
    api.getGenieOneEvalRunChanges.mockResolvedValue({ ...CHANGES, summary: NOTHING_IN_BOTH, improved_ids: [], regressed_ids: [], unchanged_ids: [] })
    await render()
    await compare("r-new", "r-base")
    expect(q("g1e-compare-evaluable")?.textContent).toBe("No question was evaluable in both runs, so nothing can be compared.")
    expect(q("g1e-compare-regressed")).toBeNull()
    expect(q("g1e-compare-improved")).toBeNull()
    expect(q("g1e-compare-new")).not.toBeNull()
    expect(q("g1e-compare-retired")).not.toBeNull()
    expect(q("g1e-compare-causes")).toBeNull()
  })

  it("wi_ux2_08 a partial side is tagged", async () => {
    api.getGenieOneEvalRunChanges.mockResolvedValue(CHANGES)
    await render([run("r-new", "2026-11-05T10:00:00Z", { status: "partial", headline: { ...headline(26, 37), partial: true } }), BASE])
    await compare("r-new", "r-base")
    expect(host.querySelectorAll("[data-testid='g1e-compare-partial']")).toHaveLength(1)
  })

  it("wi_ux2_08 comparing fetches each run's recommendations, never its scorecard", async () => {
    api.getGenieOneEvalRunChanges.mockResolvedValue(CHANGES)
    await render()
    await compare("r-new", "r-base")
    expect(api.getGenieOneEvalRunScorecard).not.toHaveBeenCalled()
    expect(api.listGenieOneEvalRunRecommendations.mock.calls.map((c) => c[0]).sort()).toEqual(["r-base", "r-new"])
  })

  it("wi_ux2_08 a failed comparison says so", async () => {
    api.getGenieOneEvalRunChanges.mockRejectedValue(new ApiError("Run not found.", 404))
    await render()
    await compare("r-new", "r-base")
    expect(q("g1e-compare-error")?.textContent).toBe("Run not found.")
  })

  it("wi_ux2_08 the causes as changes, newer against older", async () => {
    api.getGenieOneEvalRunChanges.mockResolvedValue(CHANGES)
    // The newer run adds a hidden-object cause on a second question; the older had only the conflicting definitions.
    await render()
    await compare("r-new", "r-base")
    expect(q("g1e-compare-causes")?.textContent).toContain("Suggested changes")
    const counts = [...host.querySelectorAll("[data-testid='g1e-compare-cause']")].map((c) => c.lastElementChild?.textContent)
    expect(counts.sort()).toEqual(["1 question (was 0)", "1 question (was 1)"])
  })

  it("wi_ux2_08 Close hides the comparison", async () => {
    api.getGenieOneEvalRunChanges.mockResolvedValue(CHANGES)
    await render()
    await compare("r-new", "r-base")
    await click(q("g1e-compare-close"))
    expect(q("g1e-compare")).toBeNull()
  })
})

describe("wi_ux2_10 the Runs table's status is a pill (AC-WI-UX2-10.5, Visual rules: Status)", () => {
  it("wi_ux2_10 each run's status is a toned pill, the baseline the accent star", async () => {
    await render()
    const pill = (id: string) => q("g1e-runs-status", row(id))!
    expect(pill("r-new").getAttribute("data-tone")).toBe("right")
    expect(pill("r-new").classList).toContain("rounded-full")
    expect(pill("r-run").getAttribute("data-tone")).toBe("info")
    expect(pill("r-base").getAttribute("data-tone")).toBe("accent")
    expect(pill("r-base").textContent).toBe("★ Baseline")
  })
})
