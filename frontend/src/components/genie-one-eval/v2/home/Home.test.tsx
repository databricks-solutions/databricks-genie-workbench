// @vitest-environment jsdom
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { GenieOneEvalAccess } from "@/hooks/useGenieOneEvalAccess"
import type { ChangeSummary, QuestionSetInfo, RunHeadline, RunSummary } from "@/types"
import { CONFIG_EXAMPLE, runDetail, runProgress, runSummary } from "../../fixtures"

const api = vi.hoisted(() => ({
  listGenieOneEvalQuestionSets: vi.fn(),
  listGenieOneEvalRuns: vi.fn(),
  getGenieOneEvalRun: vi.fn(),
  getGenieOneEvalRunProgress: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { CARDS_LIST_THRESHOLD, Home } from "./Home"

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  api.getGenieOneEvalRunProgress.mockReturnValue(new Promise(() => {}))
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

const ACCESS: GenieOneEvalAccess = { state: "ready", config: CONFIG_EXAMPLE, error: null, checking: false, recheck: vi.fn(async () => {}) }

function set(scope: string, overrides: Partial<QuestionSetInfo> = {}): QuestionSetInfo {
  return { ref: `/Volumes/main/genie_one_eval/question_sets/${scope}.yaml`, name: scope, scope, kind: "target", question_count: 40, version: null, error: null, ...overrides }
}
function headline(right: number | null, evaluable: number, extra: Partial<RunHeadline> = {}): RunHeadline {
  return {
    right, evaluable, total: 40, value: right == null || evaluable === 0 ? null : right / evaluable,
    reason: right == null ? "nothing_evaluable" : null, not_evaluable: 40 - evaluable, not_evaluable_by_reason: {},
    partial: false, consistent: null, consistency_evaluable: 0, ...extra,
  }
}
const COMPARABLE: ChangeSummary = {
  with_run_id: "r-base", comparable: true, reason: null, versions_differ: false, shared_questions: 40,
  evaluable_in_both: 37, improved: 3, regressed: 1, unchanged: 33, delta_pts: 16,
}
/** A run of `scope`, finished, with a headline. */
function run(scope: string, id: string, startedAt: string, overrides: Partial<RunSummary> = {}): RunSummary {
  return runSummary({
    run_id: id, question_set_ref: set(scope).ref, question_set_name: scope, started_at: startedAt, finished_at: startedAt,
    headline: headline(26, 37), baseline: { run_id: "r-base", chosen_by: "first_run", set_by: null, set_at: null },
    vs_baseline: COMPARABLE, fixes_waiting: { curator: 2, agent_author: 1 }, eval_principal: null, retest_of: null, ...overrides,
  })
}
const BASE = run("finance", "r-base", "2026-11-01T10:00:00Z", { headline: headline(20, 37), vs_baseline: { ...COMPARABLE, comparable: false, reason: "is_baseline" } })
const LATEST = run("finance", "r-new", "2026-11-05T10:00:00Z")

async function render(sets: QuestionSetInfo[], runs: RunSummary[], handlers: Partial<Record<"onOpenSet" | "onRunSet" | "onOpenRun" | "onOpenSetup", ReturnType<typeof vi.fn>>> = {}) {
  api.listGenieOneEvalQuestionSets.mockResolvedValue(sets)
  api.listGenieOneEvalRuns.mockResolvedValue(runs)
  const h = { onOpenSet: vi.fn(), onRunSet: vi.fn(), onOpenRun: vi.fn(), onOpenSetup: vi.fn(), ...handlers }
  await act(async () => root.render(<Home access={ACCESS} {...h} onForbidden={vi.fn()} />))
  await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
  return h
}
const q = (testId: string, within: ParentNode = host) => within.querySelector(`[data-testid="${testId}"]`)
const qa = (testId: string) => [...host.querySelectorAll(`[data-testid="${testId}"]`)]
const text = (testId: string, within: ParentNode = host) => q(testId, within)?.textContent ?? null
const cardNames = () => qa("g1e-home-card").map((c) => q("g1e-home-card-open", c)?.textContent)

describe("L3-8 a run's time is when it finished, on Home as on the scopes list (walk 3)", () => {
  it("L3-8 the card's Last run is the newest run's finish time, its start only while it hasn't finished", async () => {
    await render([set("finance")], [{ ...LATEST, finished_at: "2026-11-05T10:12:00Z" }, BASE])
    expect(q("g1e-home-card-last-run")?.querySelector("time")?.getAttribute("datetime")).toBe("2026-11-05T10:12:00Z")
    await render([set("finance")], [{ ...LATEST, status: "running", finished_at: null }, BASE])
    expect(q("g1e-home-card-last-run")?.querySelector("time")?.getAttribute("datetime")).toBe("2026-11-05T10:00:00Z")
  })
})

describe("wi_ux2_03 a question set's card (AC-WI-UX2-03.1, 03.2)", () => {
  it("wi_ux2_03 one headline, its arrow against the baseline, the counts, the sparkline, fixes waiting and the last run", async () => {
    await render([set("finance")], [LATEST, BASE])
    const card = q("g1e-home-card")!
    expect(card.getAttribute("data-state")).toBe("regressed")
    expect(text("g1e-home-card-pct", card)).toBe("70%")
    expect(text("g1e-home-card-arrow", card)).toBe("▲ 16 pts")
    expect(text("g1e-home-card-count", card)).toBe("26 of 37 right")
    expect(text("g1e-home-card-not-evaluable", card)).toBe("3 not evaluable")
    expect(text("g1e-home-card-change", card)).toBe("✕ 1 regressed✓ 3 improved")
    expect(text("g1e-home-card-fixes", card)).toBe("2 fixes waiting for the curator · 1 fix waiting for the agent author")  // walk W12
    expect(text("g1e-home-card-last-run", card)).toMatch(/^Last run /)
    expect(q("g1e-sparkline", card)?.getAttribute("aria-label")).toBe("Answer accuracy over the last 2 comparable runs: 54%, 70%")
    // One figure per card: accuracy on the set's own ground truth, never a blend of sets.
    expect(card.textContent?.match(/\d+%/g)).toEqual(["70%"])
    expect(document.body.textContent).toContain("Accuracy uses each question set's own ground truth. Question sets aren't added together.")
  })

  it("wi_ux2_03 the arrow is the difference of the two shown percentages, never a stored delta", async () => {
    await render([set("finance")], [run("finance", "r-new", "2026-11-05T10:00:00Z", { vs_baseline: { ...COMPARABLE, delta_pts: 99 } }), BASE])
    expect(text("g1e-home-card-arrow")).toBe("▲ 16 pts")
  })

  it("wi_ux2_03 not comparable: no arrow, and the change line says why", async () => {
    const other = run("finance", "r-new", "2026-11-05T10:00:00Z", { vs_baseline: { ...COMPARABLE, comparable: false, reason: "other_identity", improved: null, regressed: null } })
    await render([set("finance")], [other, BASE])
    expect(q("g1e-home-card-arrow")).toBeNull()
    expect(text("g1e-home-card-change")).toBe("Changes: not comparable (another identity)")
    expect(q("g1e-home-card")?.getAttribute("data-state")).toBe("not_comparable")
  })

  it("wi_ux2_03 the baseline's own card says so, with no arrow", async () => {
    await render([set("finance")], [BASE])
    expect(text("g1e-home-card-change")).toBe("This run is the baseline.")
    expect(q("g1e-home-card-arrow")).toBeNull()
  })

  it("wi_ux2_03 nothing evaluable says so, never 0%, and no count", async () => {
    await render([set("finance")], [run("finance", "r-new", "2026-11-05T10:00:00Z", { headline: headline(null, 0), vs_baseline: null })])
    expect(text("g1e-home-card-none")).toBe("No questions could be checked")
    expect(q("g1e-home-card-pct")).toBeNull()
    expect(q("g1e-home-card-count")).toBeNull()
    expect(q("g1e-home-card")?.textContent).not.toContain("%")
  })

  it("wi_ux2_03 a retest is never the card's figure: the last full run is", async () => {
    const retest = run("finance", "r-retest", "2026-11-06T10:00:00Z", { headline: headline(2, 2), retest_of: ["rec-1", "rec-2"] })
    await render([set("finance")], [retest, LATEST, BASE])
    expect(text("g1e-home-card-pct")).toBe("70%")
  })

  it("wi_ux2_03 a backend before 1.21 sends no headline: the card says so, never No results yet", async () => {
    await render([set("finance")], [runSummary({ question_set_ref: set("finance").ref, question_set_name: "finance" })])
    // the user's words, never the backend's
    expect(text("g1e-home-card-no-headline")).toBe("Answer accuracy isn't available for this run.")
    expect(q("g1e-home-card-no-results")).toBeNull()
    expect(q("g1e-home-card")?.textContent).not.toMatch(/\d+%/)
  })

  it("wi_ux2_03 a running last run replaces the change line, and opens the run", async () => {
    api.getGenieOneEvalRunProgress.mockResolvedValue(runProgress({ asks_done: 8, asks_total: 80 }))
    const running = run("finance", "r-run", "2026-11-06T10:00:00Z", { status: "running", phase: "ask", finished_at: null, headline: null })
    const h = await render([set("finance")], [running, LATEST, BASE])
    expect(q("g1e-home-card")?.getAttribute("data-state")).toBe("running")
    expect(text("g1e-home-card-running")).toBe("◐ Run in progress · asking 8 of 80 · View run")
    expect(text("g1e-home-card-pct")).toBe("70%")
    await act(async () => (q("g1e-home-card-running")!.querySelector("button") as HTMLButtonElement).click())
    expect(h.onOpenRun).toHaveBeenCalledExactlyOnceWith("r-run")
  })

  it("wi_ux2_03 when the running run ends, Home reloads behind the cards, never back to skeletons", async () => {
    let finish!: () => void
    api.getGenieOneEvalRunProgress.mockReturnValue(new Promise((r) => { finish = () => r(runProgress({ status: "succeeded", phase: "publish" })) }))
    const running = run("finance", "r-run", "2026-11-06T10:00:00Z", { status: "running", phase: "ask", finished_at: null, headline: null })
    await render([set("finance")], [running, LATEST, BASE])
    expect(api.listGenieOneEvalRuns).toHaveBeenCalledOnce()
    const finished = run("finance", "r-run", "2026-11-06T10:00:00Z")
    api.listGenieOneEvalRuns.mockResolvedValue([finished, LATEST, BASE])
    let resolveList!: () => void
    api.listGenieOneEvalQuestionSets.mockReturnValue(new Promise((r) => { resolveList = () => r([set("finance")]) }))
    await act(async () => { finish(); await new Promise((r) => setTimeout(r, 0)) })
    expect(api.listGenieOneEvalRuns).toHaveBeenCalledTimes(2)
    // Mid-refresh: the cards stay, no skeleton.
    expect(q("g1e-home-loading")).toBeNull()
    expect(q("g1e-home-card")).not.toBeNull()
    await act(async () => { resolveList(); await new Promise((r) => setTimeout(r, 0)) })
    expect(q("g1e-home-card-running")).toBeNull()
  })

  it("wi_ux2_03 a retest's own running or failed state isn't the set's: the card keeps the full run's state", async () => {
    const running = run("finance", "r-rt", "2026-11-06T10:00:00Z", { status: "running", phase: "ask", finished_at: null, headline: null, retest_of: ["rec-1"] })
    await render([set("finance")], [running, LATEST, BASE])
    expect(q("g1e-home-card")?.getAttribute("data-state")).toBe("regressed")
    expect(q("g1e-home-card-running")).toBeNull()
    expect(text("g1e-home-card-change")).toBe("✕ 1 regressed✓ 3 improved")
  })

  it("wi_ux2_03 nothing evaluable in both runs is said in the change line, never 0 regressed and 0 improved", async () => {
    const vs = { ...COMPARABLE, evaluable_in_both: 0, improved: 0, regressed: 0, unchanged: 0, delta_pts: null }
    await render([set("finance")], [run("finance", "r-new", "2026-11-05T10:00:00Z", { vs_baseline: vs }), BASE])
    expect(text("g1e-home-card-change")).toBe("No question was evaluable in both runs, so nothing can be compared.")
    expect(q("g1e-home-card-arrow")).toBeNull()
    expect(q("g1e-home-card")?.getAttribute("data-state")).toBe("not_comparable")
  })

  it("wi_ux2_03 another version of the set draws no arrow: the two percentages cover different questions", async () => {
    await render([set("finance")], [run("finance", "r-new", "2026-11-05T10:00:00Z", { vs_baseline: { ...COMPARABLE, versions_differ: true, shared_questions: 31 } }), BASE])
    expect(text("g1e-home-card-pct")).toBe("70%")
    expect(q("g1e-home-card-arrow")).toBeNull()
  })

  it("wi_ux2_03 a partial figure is tagged and draws no arrow", async () => {
    await render([set("finance")], [run("finance", "r-new", "2026-11-05T10:00:00Z", { status: "partial", headline: headline(26, 37, { partial: true }) }), BASE])
    expect(text("g1e-home-card-pct")).toMatch(/^70%partial/)
    expect(q("g1e-home-card-arrow")).toBeNull()
  })

  it("wi_ux2_03 a failed last run names its reason in place of the change line, and opens the run", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({ error: "prepare: genie_one_history preview_off" }, { status: "failed" }))
    const failed = run("finance", "r-fail", "2026-11-06T10:00:00Z", { status: "failed", headline: null })
    const h = await render([set("finance")], [failed, LATEST, BASE])
    expect(q("g1e-home-card")?.getAttribute("data-state")).toBe("failed")
    expect(text("g1e-home-card-failed")).toMatch(/^✕ Last run failed: The run stopped before asking anything: the Genie One API preview is off.* See run$/)
    await act(async () => (q("g1e-home-card-failed")!.querySelector("button") as HTMLButtonElement).click())
    expect(h.onOpenRun).toHaveBeenCalledExactlyOnceWith("r-fail")
  })

  it("wi_ux2_03 a raw error stays on the run's page: the card says only that the run failed", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({ error: "prepare failed: warehouse stopped" }, { status: "failed" }))
    const failed = run("finance", "r-fail", "2026-11-06T10:00:00Z", { status: "failed", headline: null })
    await render([set("finance")], [failed, LATEST, BASE])
    expect(text("g1e-home-card-failed")).toBe("✕ Last run failed See run")
  })

  it("wi_ux2_03 the card's name opens the set's page; Run benchmark on a never-run set opens its launch", async () => {
    const h = await render([set("finance"), set("sales")], [LATEST, BASE])
    const sales = qa("g1e-home-card").find((c) => q("g1e-home-card-open", c)?.textContent === "sales")!
    expect(text("g1e-home-card-no-results", sales)).toBe("No results yet")
    await act(async () => (q("g1e-home-card-run", sales)!.querySelector("button") as HTMLButtonElement).click())
    expect(h.onRunSet).toHaveBeenCalledExactlyOnceWith(set("sales").ref)
    await act(async () => (q("g1e-home-card-open", sales) as HTMLButtonElement).click())
    expect(h.onOpenSet).toHaveBeenCalledExactlyOnceWith(set("sales").ref)
  })

  it("wi_ux2_09 a run going for the identity, on any set, disables Run benchmark and links to it (AC-WI-UX2-09.4)", async () => {
    const queued = run("finance", "r-q", "2026-11-06T10:00:00Z", { status: "queued", phase: null, finished_at: null, headline: null })
    const h = await render([set("finance"), set("sales")], [queued, LATEST, BASE])
    const sales = qa("g1e-home-card").find((c) => q("g1e-home-card-open", c)?.textContent === "sales")!
    expect((q("g1e-home-card-run", sales)!.querySelector("button") as HTMLButtonElement).disabled).toBe(true)
    expect(text("g1e-home-card-run-blocked", sales)).toBe("A run is already going for this identity. View it")
    await act(async () => (q("g1e-run-going-view", sales) as HTMLButtonElement).click())
    expect(h.onOpenRun).toHaveBeenCalledExactlyOnceWith("r-q")
    expect(h.onRunSet).not.toHaveBeenCalled()
  })
})

describe("wi_ux2_03 Home's order, search and list (AC-WI-UX2-03.1, ux-spec Screen 1)", () => {
  const SETS = ["alpha", "bravo", "charlie", "delta", "echo"].map((s) => set(s))
  const RUNS = [
    run("echo", "r-e", "2026-11-05T10:00:00Z"),
    run("delta", "r-d", "2026-11-05T10:00:00Z", { status: "running", phase: "ask", finished_at: null, headline: null }),
    run("charlie", "r-c", "2026-11-05T10:00:00Z", { vs_baseline: { ...COMPARABLE, regressed: 0, improved: 2 } }),
    run("bravo", "r-b", "2026-11-05T10:00:00Z", { status: "failed", headline: null }),
  ]

  it("wi_ux2_03 Needs attention: regressed, running, failed, not run, then the rest by name", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({}, { status: "failed" }))
    await render(SETS, RUNS)
    expect(cardNames()).toEqual(["echo", "delta", "bravo", "alpha", "charlie"])
    await act(async () => {
      const select = q("g1e-home-sort") as HTMLSelectElement
      select.value = "name"
      select.dispatchEvent(new Event("change", { bubbles: true }))
    })
    expect(cardNames()).toEqual(["alpha", "bravo", "charlie", "delta", "echo"])
  })

  it("wi_ux2_03 search narrows the cards, and no match says so", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({}, { status: "failed" }))
    await render(SETS, RUNS)
    const input = q("g1e-home-search") as HTMLInputElement
    const type = async (value: string) => act(async () => {
      Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!.call(input, value)
      input.dispatchEvent(new Event("input", { bubbles: true }))
    })
    await type("ar")
    expect(cardNames()).toEqual(["charlie"])
    await type("zulu")
    expect(text("g1e-home-no-match")).toBe("No question set matches “zulu”.")
  })

  it(`wi_ux2_03 up to ${CARDS_LIST_THRESHOLD} sets show as cards with no list toggle; above it, a list is offered`, async () => {
    const many = Array.from({ length: CARDS_LIST_THRESHOLD }, (_, i) => set(`set-${String(i).padStart(2, "0")}`))
    await render(many, [])
    expect(qa("g1e-home-card")).toHaveLength(CARDS_LIST_THRESHOLD)
    expect(q("g1e-home-view")).toBeNull()
    await act(async () => root.unmount())
    root = createRoot(host)
    await render([...many, set("set-99")], [])
    expect(q("g1e-home-view")).not.toBeNull()
    await act(async () => ([...q("g1e-home-view")!.querySelectorAll("button")].find((b) => b.textContent === "List") as HTMLButtonElement).click())
    expect(qa("g1e-home-list-row")).toHaveLength(CARDS_LIST_THRESHOLD + 1)
    expect(q("g1e-home-cards")).toBeNull()
  })

  it("wi_ux2_03 the list's accuracy cell reads Nothing evaluable, never 0%", async () => {
    const many = Array.from({ length: CARDS_LIST_THRESHOLD + 1 }, (_, i) => set(`set-${String(i).padStart(2, "0")}`))
    await render(many, [run("set-00", "r-0", "2026-11-05T10:00:00Z", { headline: headline(null, 0), vs_baseline: null })])
    await act(async () => ([...q("g1e-home-view")!.querySelectorAll("button")].find((b) => b.textContent === "List") as HTMLButtonElement).click())
    const row = qa("g1e-home-list-row").find((r) => r.textContent?.startsWith("set-00"))!
    expect(row.querySelectorAll("td")[2].textContent).toBe("Nothing evaluable")
  })

  it("wi_ux2_03 a set that fails validation forms no card and is listed with its error, never hidden", async () => {
    await render([set("finance"), set("broken", { error: "questions[0].id: required", scope: null, kind: null })], [])
    expect(cardNames()).toEqual(["finance"])
    expect(qa("g1e-home-invalid-row").map((r) => r.textContent)).toEqual(["broken: questions[0].id: required"])
  })
})

describe("wi_ux2_03 F-158 a card's title and status chip stay inside its card (AC-WI-UX2-03.1)", () => {
  const LONG = "finance_revenue_quarterly_board_review_with_a_name_long_enough_to_run_out_of_a_card"
  it("wi_ux2_03 F-158 a long title wraps inside its card with the full name as its tooltip, in every card state", async () => {
    api.getGenieOneEvalRun.mockReturnValue(new Promise(() => {}))
    const failed = run("failed_set", "r-failed", "2026-11-06T10:00:00Z", { status: "failed", phase: null, finished_at: "2026-11-06T10:05:00Z", headline: null, vs_baseline: null })
    await render(
      [set(LONG), set("no_results_yet"), set("results_set"), set("failed_set")],
      [failed, run("results_set", "r-results", "2026-11-05T10:00:00Z"), run(LONG, "r-run", "2026-11-06T10:00:00Z", { status: "running", phase: "ask", finished_at: null, headline: null })],
    )
    const states = qa("g1e-home-card").map((c) => c.getAttribute("data-state"))
    expect(states).toEqual(expect.arrayContaining(["running", "failed", "not_run", "regressed"]))
    for (const card of qa("g1e-home-card")) {
      const name = q("g1e-home-card-open", card)!
      // The full name is the tooltip, and the title's column can shrink and wrap.
      expect(name.getAttribute("title")).toBe(name.textContent)
      expect(name.className).toContain("break-words")
      expect(name.parentElement!.className).toContain("min-w-0")
      // The status chip stays in the card's header.
      expect(q("g1e-status", card)!.className).toContain("shrink-0")
    }
  })

  it("wi_ux2_03 F-158 a card's title is the set's name, never its ref", async () => {
    await render([set("finance", { ref: "/Volumes/main/genie_one_eval/question_sets/finance.yaml" })], [LATEST, BASE])
    const name = q("g1e-home-card-open")!
    expect(name.textContent).toBe("finance")
    expect(name.getAttribute("title")).toBe("finance")
  })
})

describe("AC-WI-UX2-23.5 the sets show before the runs answer, and each card fills in when they do", () => {
  const settle = () => act(async () => { await new Promise((r) => setTimeout(r, 0)) })
  /** The runs read, answered by the test when it chooses. */
  function heldRuns() {
    let answer!: { ok: (runs: RunSummary[]) => void; fail: (err: unknown) => void }
    api.listGenieOneEvalRuns.mockReturnValue(new Promise<RunSummary[]>((ok, fail) => { answer = { ok, fail } }))
    return {
      ok: (runs: RunSummary[]) => act(async () => { answer.ok(runs); await new Promise((r) => setTimeout(r, 0)) }),
    }
  }
  const mount = (onForbidden = vi.fn()) => act(async () => root.render(
    <Home access={ACCESS} onOpenSet={vi.fn()} onRunSet={vi.fn()} onOpenRun={vi.fn()} onOpenSetup={vi.fn()} onForbidden={onForbidden} />,
  ))

  it("wi_ux2_23 the cards show once the sets answer; each has its own loading line, and no run action until its runs come", async () => {
    api.listGenieOneEvalQuestionSets.mockResolvedValue([set("finance"), set("sales")])
    const runs = heldRuns()
    await mount()
    await settle()
    expect(q("g1e-home-loading")).toBeNull()
    expect(qa("g1e-home-card")).toHaveLength(2)
    for (const card of qa("g1e-home-card")) {
      expect(q("g1e-home-card-runs-loading", card)).not.toBeNull()
      expect(q("g1e-home-card-run", card)).toBeNull()
      expect(q("g1e-home-card-no-results", card)).toBeNull()
    }
    await runs.ok([LATEST, BASE])
    expect(qa("g1e-home-card-runs-loading")).toHaveLength(0)
    expect(text("g1e-home-card-pct")).toBe("70%")
  })

  it("wi_ux2_23 a card shows exactly what it shows when its runs came with the sets", async () => {
    const rows = [LATEST, BASE, run("sales", "r-sales", "2026-11-03T10:00:00Z", { status: "failed", phase: null, finished_at: "2026-11-03T10:05:00Z", headline: null, vs_baseline: null })]
    await render([set("finance"), set("sales")], rows)
    const together = qa("g1e-home-card").map((c) => c.outerHTML)
    await act(async () => root.unmount())
    root = createRoot(host)
    const runs = heldRuns()
    await mount()
    await settle()
    await runs.ok(rows)
    expect(qa("g1e-home-card").map((c) => c.outerHTML)).toEqual(together)
  })

  it("wi_ux2_23 a failed runs read leaves the sets as they are, with its own retry, and the retry fills the cards in", async () => {
    api.listGenieOneEvalQuestionSets.mockResolvedValue([set("finance")])
    api.listGenieOneEvalRuns.mockRejectedValueOnce(new Error("boom")).mockResolvedValueOnce([LATEST, BASE])
    await mount()
    await settle()
    expect(q("g1e-home-runs-error")).not.toBeNull()
    expect(qa("g1e-home-card")).toHaveLength(1)
    expect(text("g1e-home-card-runs-failed")).toBe("This set's runs couldn't be loaded.")
    expect(q("g1e-home-card-run")).toBeNull()
    await act(async () => { (q("g1e-home-runs-error")!.querySelector("button") as HTMLButtonElement).click(); await new Promise((r) => setTimeout(r, 0)) })
    expect(api.listGenieOneEvalRuns).toHaveBeenCalledTimes(2)
    expect(q("g1e-home-runs-error")).toBeNull()
    expect(text("g1e-home-card-pct")).toBe("70%")
  })

  it("wi_ux2_23 a set list that fails still shows its error, as before, and the runs don't blank it", async () => {
    api.listGenieOneEvalQuestionSets.mockRejectedValue(new Error("boom"))
    api.listGenieOneEvalRuns.mockResolvedValue([LATEST])
    await mount()
    await settle()
    expect(q("g1e-home-error")).not.toBeNull()
    expect(q("g1e-home-card")).toBeNull()
  })
})
