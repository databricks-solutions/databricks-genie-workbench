// @vitest-environment jsdom
import { act, useState } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { ApiError } from "@/lib/api"
import {
  AI_GATEWAY_GRANT,
  AI_GATEWAY_REASON,
  CONFIG_EXAMPLE,
  GENIE_ONE_API_PREVIEW_ROW,
  MISSING_REQUIRED_GRANT,
  QUESTION_SETS_EXAMPLE,
  RUN_ID,
  config,
  m2Question,
  runDetail,
  runSummary,
  settleLazyTabs,
} from "@/components/genie-one-eval/fixtures"
import type { GenieOneEvalAccess } from "@/hooks/useGenieOneEvalAccess"
import type { Benchmark, GenieOneEvalConfig, QuestionResult, RunHeadline } from "@/types"

const api = vi.hoisted(() => ({
  listGenieOneEvalRuns: vi.fn(),
  listGenieOneEvalQuestionSets: vi.fn(),
  startGenieOneEvalRun: vi.fn(),
  getGenieOneEvalRun: vi.fn(),
  getGenieOneEvalRunProgress: vi.fn(),
  getGenieOneEvalRunScorecard: vi.fn(),
  listGenieOneEvalRunRecommendations: vi.fn(),
  // BH-1 phase 1: the one reader; it names no benchmark for these sets, so an old ?set= link shows the set itself.
  listBenchmarks: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { GenieOneEval } from "./GenieOneEval"

const SET_REF = QUESTION_SETS_EXAMPLE[0].ref
// BH-1 phase 1: the reader's imported set for the finance set's ref, and one that doesn't validate.
const IMPORTED_SET: Benchmark = { benchmark_id: "set_0123456789ab", name: "finance_revenue_target", owner: "", source: "imported",
  origin: "imported", question_set_ref: SET_REF, kind: "target", scope_id: null, latest_version: 1, created_at: "1970-01-01T00:00:00Z" }
const IMPORTED_BROKEN: Benchmark = { ...IMPORTED_SET, benchmark_id: "set_00000000000b", name: "broken", latest_version: null, kind: null }

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  api.listGenieOneEvalRuns.mockResolvedValue([runSummary()])
  api.listGenieOneEvalQuestionSets.mockResolvedValue(QUESTION_SETS_EXAMPLE)
  api.getGenieOneEvalRun.mockResolvedValue(runDetail({ asks_failed: 0 }, { status: "succeeded" }))
  api.getGenieOneEvalRunProgress.mockReturnValue(new Promise(() => {}))
  api.getGenieOneEvalRunScorecard.mockResolvedValue({ built: false, detail: "Not built yet" })
  api.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: false, detail: "Not built yet" })
  api.listBenchmarks.mockResolvedValue([])
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

function access(cfg: GenieOneEvalConfig | null = CONFIG_EXAMPLE, overrides: Partial<GenieOneEvalAccess> = {}): GenieOneEvalAccess {
  return { state: "ready", config: cfg, error: null, checking: false, recheck: vi.fn(async () => {}), ...overrides }
}

/** Home. */
async function render(a: GenieOneEvalAccess = access(), onOpenRun = vi.fn()) {
  await act(async () => root.render(<GenieOneEval access={a} onOpenRun={onOpenRun} onBackToRuns={() => {}} onOpenSet={() => {}} onOpenSetup={() => {}} />))
  return onOpenRun
}

/** The finance set's page with its launch panel open, as Run benchmark leaves it. */
async function renderSet(a: GenieOneEvalAccess = access(), onOpenRun = vi.fn(), opts: { tab?: "overview" | "runs"; onOpenSetup?: () => void } = {}) {
  await act(async () => root.render(
    <GenieOneEval
      access={a}
      onOpenRun={onOpenRun}
      onBackToRuns={() => {}}
      questionSet={SET_REF}
      scopeTab={opts.tab ?? "overview"}
      onOpenSet={() => {}}
      onOpenSetup={opts.onOpenSetup ?? (() => {})}
    />,
  ))
  await settleLazyTabs()
  if (opts.tab !== "runs" && q("g1e-launch") == null) await act(async () => (q("g1e-set-run") as HTMLButtonElement).click())
  return onOpenRun
}

/** Setup and access. */
async function renderSetup(a: GenieOneEvalAccess = access(), onOpenRun = vi.fn()) {
  await act(async () => root.render(<GenieOneEval access={a} onOpenRun={onOpenRun} onBackToRuns={() => {}} setup />))
  await settleLazyTabs()
  return onOpenRun
}

const q = (testId: string) => host.querySelector(`[data-testid="${testId}"]`)
const qa = (testId: string) => [...host.querySelectorAll(`[data-testid="${testId}"]`)]
const startButton = () => q("g1e-runs-start") as HTMLButtonElement

function headline(right: number | null, evaluable: number, extra: Partial<RunHeadline> = {}): RunHeadline {
  return {
    right, evaluable, total: evaluable, value: right == null || evaluable === 0 ? null : right / evaluable,
    reason: right == null ? "nothing_evaluable" : null, not_evaluable: 0, not_evaluable_by_reason: {},
    partial: false, consistent: null, consistency_evaluable: 0, ...extra,
  }
}

describe("wi_m1_18 launch panel (WI-M1-18), on the question set's page (WI-UX2-04)", () => {
  it("wi_ux2_04 Back to a set does not implicitly reopen its launch panel", async () => {
    await renderSet()
    expect(q("g1e-launch")).not.toBeNull()
    await render()
    await act(async () => root.render(<GenieOneEval access={access()} questionSet={SET_REF}
      onOpenRun={vi.fn()} onBackToRuns={vi.fn()} onOpenSet={vi.fn()} />))
    await settleLazyTabs()
    expect(q("g1e-set-run")).not.toBeNull()
    expect(q("g1e-launch")).toBeNull()
    expect(api.startGenieOneEvalRun).not.toHaveBeenCalled()
  })

  it("wi_m1_18 lists the set's versions, defaults repeats to 2, and labels the estimate Proposed", async () => {
    await renderSet()
    const options = [...(q("g1e-launch-set") as HTMLSelectElement).options]
    expect(options.map((o) => o.value)).toEqual([SET_REF])
    expect((q("g1e-launch-repeats") as HTMLInputElement).value).toBe("2")
    expect(q("g1e-launch-estimate")?.textContent).toBe("Estimate (Proposed): 10 calls, about 1 min before grading")
    expect(startButton().disabled).toBe(false)
  })

  it("wi_m1_18 (BH-1) an imported set that doesn't validate is listed on Home with no version, and can't be run", async () => {
    // The lead's BH-1 brief: Home lists benchmarks only, through the one reader, which lists a .yaml set
    // that doesn't validate with no version (its error stays on GET /question-sets).
    api.listBenchmarks.mockResolvedValue([IMPORTED_BROKEN])
    await render()
    const row = qa("g1e-benchmarks-row")[0]
    expect(row.querySelector('[data-testid="g1e-benchmarks-version"]')?.textContent).toBe("None yet")
    expect((row.querySelector('[data-testid="g1e-benchmarks-run"]') as HTMLButtonElement).disabled).toBe(true)
  })

  it("wi_m1_18 the estimate follows the repeats", async () => {
    await renderSet()
    await typeRepeats("8")
    expect(q("g1e-launch-estimate")?.textContent).toBe("Estimate (Proposed): 40 calls, about 5 min before grading")
  })

  it("wi_m1_18 can_start false disables Start and its link opens Setup and access", async () => {
    const onOpenSetup = vi.fn()
    await renderSet(access(config({ can_start: false })), vi.fn(), { onOpenSetup })
    expect(startButton().disabled).toBe(true)
    expect(q("g1e-set-run-blocked")?.textContent).toBe("A required grant is missing.")
    await act(async () => (q("g1e-launch-setup-link") as HTMLButtonElement).click())
    expect(onOpenSetup).toHaveBeenCalledTimes(1)
  })

  it("wi_ux2_03 (BH-1) no benchmark yet: Home names the three ways in, one of them primary (AC-WI-UX2-03.4, restated)", async () => {
    api.listBenchmarks.mockResolvedValue([])
    await render()
    const panel = q("g1e-benchmarks-empty")!
    const buttons = [...panel.querySelectorAll("button")]
    // Generate from a scope first, the primary, as the header's; then Write in Chat and Upload a CSV.
    expect(buttons.map((b) => b.dataset.testid)).toEqual(["g1e-benchmarks-empty-scope", "g1e-benchmarks-empty-chat", "g1e-benchmarks-empty-csv"])
    expect(buttons.map((b) => b.classList.contains("gradient-accent"))).toEqual([true, false, false])
    expect(host.textContent).not.toContain("No scopes")
  })

  it("wi_m1_18 a set only its runs know can't be run, and says why", async () => {
    api.listGenieOneEvalQuestionSets.mockResolvedValue([])
    await renderSet()
    expect((q("g1e-set-run") as HTMLButtonElement).disabled).toBe(true)
    expect(q("g1e-launch")).toBeNull()
    expect(host.textContent).toContain("This question set is no longer listed, so it can't be run.")
  })

  it("wi_m1_18 Start run posts the set and repeats, then opens the new run", async () => {
    api.startGenieOneEvalRun.mockResolvedValue({ run_id: RUN_ID, job_run_id: 987654321 })
    const onOpenRun = await renderSet()
    await act(async () => startButton().click())
    expect(api.startGenieOneEvalRun).toHaveBeenCalledWith({ question_set_ref: SET_REF, repeats: 2, clear_history: true })
    expect(onOpenRun).toHaveBeenCalledWith(RUN_ID)
  })

  it("wi_ux2_03 (BH-1) Home's Run opens the benchmark's page at its latest version, where Run benchmark is", async () => {
    api.listBenchmarks.mockResolvedValue([IMPORTED_SET])
    const onOpenBenchmarkTab = vi.fn()
    await act(async () => root.render(<GenieOneEval access={access()} onOpenRun={vi.fn()} onBackToRuns={() => {}} onOpenBenchmarkTab={onOpenBenchmarkTab} />))
    await settleLazyTabs()
    await act(async () => (q("g1e-benchmarks-run") as HTMLButtonElement).click())
    expect(onOpenBenchmarkTab).toHaveBeenCalledWith(IMPORTED_SET.benchmark_id, "overview", 1)
    expect(api.startGenieOneEvalRun).not.toHaveBeenCalled()
  })

  it("wi_m1_18 a 409 names the missing grants and rechecks setup", async () => {
    const body = { detail: "Required grants are missing", missing_grants: ["app_sp.engine_schema.read_write"] }
    api.startGenieOneEvalRun.mockRejectedValue(new ApiError(body.detail, 409, null, body))
    const a = access()
    const onOpenRun = await renderSet(a)
    await act(async () => startButton().click())
    expect(q("g1e-launch-start-error")?.textContent).toContain("app_sp.engine_schema.read_write")
    expect(a.recheck).toHaveBeenCalledWith(true)
    expect(onOpenRun).not.toHaveBeenCalled()
  })

  it("wi_m2_35 the scope 409 names the scope row and rechecks setup (AC-WI-M2-35.4)", async () => {
    const body = { detail: "Required grants are missing", missing_grants: ["app_sp.catalog.use_catalog"] }
    api.startGenieOneEvalRun.mockRejectedValue(new ApiError(body.detail, 409, null, body))
    const a = access()
    const onOpenRun = await renderSet(a)
    await act(async () => startButton().click())
    expect(q("g1e-launch-start-error")?.textContent).toContain("app_sp.catalog.use_catalog")
    expect(a.recheck).toHaveBeenCalledWith(true)
    expect(onOpenRun).not.toHaveBeenCalled()
  })

  it("wi_ux2_03 (BH-1) not configured: Home still lists the benchmarks, and the page's Run says why (AC-WI-UX2-03.5, restated)", async () => {
    const a = access(config({ configured: false, can_start: false, job_id: null }))
    api.listBenchmarks.mockResolvedValue([IMPORTED_SET])
    await render(a)
    expect(qa("g1e-benchmarks-row")).toHaveLength(1)
    await act(async () => root.unmount())
    root = createRoot(host)
    await renderSet(a)
    expect(q("g1e-set-run-blocked")?.textContent).toContain("The app isn't set up for runs yet.")
  })
})

describe("wi_ux2_08 the set's runs (WI-UX2-08, replacing the M1 runs list)", () => {
  it("wi_ux2_03 (BH-1) a benchmark that never ran: No run yet on Home, with Run; its Runs say none yet", async () => {
    api.listGenieOneEvalRuns.mockResolvedValue([])
    api.listBenchmarks.mockResolvedValue([IMPORTED_SET])
    await render()
    expect(q("g1e-benchmarks-result")?.textContent).toBe("No run yet")
    expect(q("g1e-benchmarks-run")?.textContent).toContain("Run")
    await act(async () => root.unmount())
    root = createRoot(host)
    await renderSet(access(), vi.fn(), { tab: "runs" })
    expect(q("g1e-runs-tab-empty")?.textContent).toBe("No runs yet.")
  })

  it("wi_ux2_03 (BH-1) loading shows its loading state, never a blank page or No scopes (AC-WI-UX2-03.3, restated)", async () => {
    api.listBenchmarks.mockReturnValue(new Promise(() => {}))
    await render()
    expect(q("g1e-benchmarks")?.dataset.state).toBe("loading")
    expect(host.textContent).not.toContain("No scopes")
  })

  it("wi_ux2_08 rows show the run, its version, who answered, and its status, newest first; a row opens its run", async () => {
    api.listGenieOneEvalRuns.mockResolvedValue([
      runSummary({ run_id: "old", status: "failed", started_at: "2026-10-26T10:00:00Z", triggered_by: "first@example.com" }),
      runSummary({ run_id: "new", status: "partial", started_at: "2026-10-29T10:00:00Z" }),
      runSummary({ run_id: "mid", status: "running", started_at: "2026-10-28T10:00:00Z", finished_at: null }),
    ])
    const onOpenRun = await renderSet(access(), vi.fn(), { tab: "runs" })
    const rows = qa("g1e-runs-row")
    expect(rows.map((r) => r.getAttribute("data-run-id"))).toEqual(["new", "mid", "old"])
    expect(rows.map((r) => r.querySelector("[data-testid='g1e-runs-status']")?.textContent)).toEqual(["⚠ Partial", "◐ Running", "✕ Failed"])
    expect(rows[0].textContent).toContain("v e3b0c442")
    expect(rows[0].textContent).toContain("Asked as the app, before asking groups ⚠")
    await act(async () => (rows[1].querySelector("button") as HTMLButtonElement).click())
    expect(onOpenRun).toHaveBeenCalledWith("mid")
  })

  it("wi_ux2_03 (BH-1) a failed load says so, and Try again loads again", async () => {
    api.listBenchmarks.mockRejectedValueOnce(new ApiError("Boom", 500)).mockResolvedValue([IMPORTED_SET])
    await render()
    expect(q("g1e-benchmarks-error")?.textContent).toContain("Couldn't load the benchmarks.")
    await act(async () => (q("g1e-benchmarks-error")!.querySelector("button") as HTMLButtonElement).click())
    await settleLazyTabs()
    // The first paint, read again, then the list's runs to fill the cards in.
    expect(api.listBenchmarks.mock.calls.map(([read]) => read)).toEqual(["first_paint", "first_paint", "runs"])
    expect(qa("g1e-benchmarks-row")).toHaveLength(1)
  })
})

async function typeRepeats(value: string) {
  const input = q("g1e-launch-repeats") as HTMLInputElement
  await act(async () => {
    Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!.call(input, value)
    input.dispatchEvent(new Event("input", { bubbles: true }))
  })
}

describe("wi_m1_18 review round 1 (WI-M1-18)", () => {
  it.each(["1.5", "1e1", ""])("wi_m1_18 repeats %j disables Start and the estimate", async (value) => {
    await renderSet()
    await typeRepeats(value)
    expect(startButton().disabled).toBe(true)
    expect(q("g1e-launch-estimate")?.textContent).not.toMatch(/\d+ calls/)
  })

  it("wi_m1_18 a whole repeats value re-enables Start", async () => {
    await renderSet()
    await typeRepeats("1.5")
    await typeRepeats("3")
    expect(startButton().disabled).toBe(false)
    expect(q("g1e-launch-estimate")?.textContent).toContain("15 calls")
  })

  it("wi_m1_19 a run with nothing evaluable says so in the runs table, with no score", async () => {
    api.listGenieOneEvalRuns.mockResolvedValue([runSummary({ headline: headline(null, 0, { total: 5 }) })])
    await renderSet(access(), vi.fn(), { tab: "runs" })
    const cell = q("g1e-runs-accuracy")!
    expect(cell.textContent).toBe("Nothing evaluable")
    expect(cell.textContent).not.toContain("%")
  })
})

describe("wi_m1_18 upstream 502 (WI-M1-18, openapi 1.1)", () => {
  const upstream = (detail: string) => new ApiError(detail, 502)

  it("wi_m1_18 (BH-1) a 502 on Home's one read, GET /benchmarks, shows the Upstream state with Try again", async () => {
    api.listBenchmarks.mockRejectedValueOnce(upstream("Couldn't list the question_sets volume.")).mockResolvedValue([IMPORTED_SET])
    await render()
    expect(q("g1e-benchmarks-upstream")?.textContent).toContain("A Databricks call failed.")
    expect(host.textContent).not.toContain("Couldn't list the question_sets volume.")  // the reader's own words never show
    await act(async () => (q("g1e-benchmarks-upstream-retry") as HTMLButtonElement).click())
    await settleLazyTabs()
    expect(q("g1e-benchmarks-upstream")).toBeNull()
    expect(qa("g1e-benchmarks-row")).toHaveLength(1)
  })

  it("wi_m1_18 (BH-1) a 502 on GET /runs shows the set's Upstream state with Try again", async () => {
    api.listGenieOneEvalRuns.mockRejectedValueOnce(upstream("The SQL warehouse statement failed."))
    await act(async () => root.render(<GenieOneEval access={access()} onOpenRun={vi.fn()} onBackToRuns={() => {}} questionSet={SET_REF} scopeTab="overview" onOpenSet={() => {}} />))
    await settleLazyTabs()
    expect(host.textContent).toContain("The SQL warehouse statement failed.")
  })

  it("wi_m1_18 a 502 on POST /runs shows the run failed with its error, says a retry is safe, reloads the runs, and starts again", async () => {
    const detail = "Couldn't start the run: the Jobs API call failed. Try again; the run is marked failed."
    api.startGenieOneEvalRun
      .mockRejectedValueOnce(upstream(detail))
      .mockResolvedValueOnce({ run_id: RUN_ID, job_run_id: 987654321 })
    const failedRow = runSummary({ run_id: "f1", status: "failed", started_at: "2026-10-30T10:00:00Z", questions_evaluable: null, questions_passed: null })
    api.listGenieOneEvalRuns.mockResolvedValueOnce([runSummary()]).mockResolvedValue([failedRow, runSummary()])
    const onOpenRun = await renderSet()
    await act(async () => startButton().click())

    expect(q("g1e-launch-start-upstream-detail")?.textContent).toBe(detail)
    expect(q("g1e-launch-start-upstream")?.textContent).toContain("The run was marked failed and no job started. Starting it again is safe.")
    expect(q("g1e-launch-start-error")).toBeNull()
    expect(onOpenRun).not.toHaveBeenCalled()
    expect(api.listGenieOneEvalRuns).toHaveBeenCalledTimes(2)
    expect(q("g1e-set-failed")).not.toBeNull()

    await act(async () => (q("g1e-launch-start-upstream-retry") as HTMLButtonElement).click())
    expect(api.startGenieOneEvalRun).toHaveBeenCalledTimes(2)
    expect(api.startGenieOneEvalRun).toHaveBeenLastCalledWith({ question_set_ref: SET_REF, repeats: 2, clear_history: true })
    expect(onOpenRun).toHaveBeenCalledWith(RUN_ID)
  })
})

describe("wi_m1_18 review round 2 (WI-M1-18)", () => {
  it("wi_m1_18 after a 502 on POST /runs, a recheck that sets can_start false blocks Start again", async () => {
    api.startGenieOneEvalRun.mockRejectedValueOnce(new ApiError("Couldn't start the run: the Jobs API call failed.", 502))
    const ready = access()
    const onOpenRun = await renderSet(ready)
    await act(async () => startButton().click())
    expect(q("g1e-launch-start-upstream")).not.toBeNull()

    // The recheck finds a missing required grant: the page re-renders with can_start false.
    const blocked = access(config({ can_start: false, grants: [...CONFIG_EXAMPLE.grants, MISSING_REQUIRED_GRANT] }))
    await renderSet(blocked, onOpenRun)
    const retry = q("g1e-launch-start-upstream-retry") as HTMLButtonElement
    expect(retry.disabled).toBe(true)
    expect(startButton().disabled).toBe(true)
    await act(async () => retry.click())
    await act(async () => startButton().click())
    expect(api.startGenieOneEvalRun).toHaveBeenCalledTimes(1)
    expect(onOpenRun).not.toHaveBeenCalled()
    expect(q("g1e-launch-setup-link")).not.toBeNull()
  })

  it("wi_m1_18 Start again is enabled while setup still allows a run", async () => {
    api.startGenieOneEvalRun.mockRejectedValueOnce(new ApiError("Couldn't start the run: the Jobs API call failed.", 502))
    await renderSet()
    await act(async () => startButton().click())
    expect((q("g1e-launch-start-upstream-retry") as HTMLButtonElement).disabled).toBe(false)
  })

  it("wi_ux2_08 the Accuracy cell reads the headline, not questions_passed or answer_accuracy", async () => {
    api.listGenieOneEvalRuns.mockResolvedValue([
      runSummary({ run_id: "a", questions_passed: 5, questions_evaluable: 5, answer_accuracy: { value: 0.9, evaluable: 5, total: 5 }, headline: headline(1, 2) }),
      runSummary({ run_id: "b", started_at: "2026-10-28T10:00:00Z", questions_passed: 0, questions_evaluable: 0, answer_accuracy: undefined, headline: null }),
    ])
    await renderSet(access(), vi.fn(), { tab: "runs" })
    expect(qa("g1e-runs-accuracy").map((cell) => cell.textContent)).toEqual(["50% (1 of 2)", "–"])
  })

  it("wi_m1_24 before any run, only the Genie One probe unknown: Ready with 1 check pending, and Start enabled", async () => {
    const cfg = config({
      grants: CONFIG_EXAMPLE.grants.map((g) => ({ ...g, status: g.id === "eval_identity.genie_one_mcp.access" ? "unknown" as const : "ok" as const })),
    })
    await renderSetup(access(cfg))
    expect(q("g1e-setup-summary")?.textContent).toBe("Ready to run")
    expect(q("g1e-setup-pending")?.textContent).toBe("1 check runs with the first run")
    expect(host.textContent).not.toContain("Setup needed")
    await renderSet(access(cfg))
    expect(startButton().disabled).toBe(false)
  })

  it("wi_m1_24 the last run recorded Genie One missing: Setup needed expanded, the run linked, Start enabled (AC-WI-M1-24.3)", async () => {
    const cfg = config({
      can_start: true,
      grants: CONFIG_EXAMPLE.grants.map((g) => g.id === "eval_identity.genie_one_mcp.access"
        ? { ...g, status: "missing" as const, recorded_run_id: RUN_ID, recorded_at: "2026-10-30T10:00:00Z" }
        : { ...g, status: "ok" as const }),
    })
    const onOpenRun = await renderSetup(access(cfg))
    expect(q("g1e-setup")?.getAttribute("data-state")).toBe("needed")
    expect(q("g1e-setup-recorded-eval_identity.genie_one_mcp.access")?.textContent).toMatch(
      /^The last run couldn't reach Genie One \(run started .+\)\. Fix access, then start a run: it checks again before asking anything\.$/,
    )
    await act(async () => (q("g1e-setup-run-eval_identity.genie_one_mcp.access") as HTMLButtonElement).click())
    expect(onOpenRun).toHaveBeenCalledWith(RUN_ID)
    await renderSet(access(cfg))
    expect(startButton().disabled).toBe(false)
    expect(q("g1e-launch-setup-link")).toBeNull()
  })
})

describe("wi_ux2_10 the first install's banner, from whether any run exists (AC-WI-UX2-10.13)", () => {
  const THREE_STEPS = "Your first run: check setup (this page), add a question set, then run." //2, S8: Home's list

  it("wi_ux2_10 no run yet: Setup and access names the three steps to the first run", async () => {
    api.listGenieOneEvalRuns.mockResolvedValue([])
    await renderSetup(access(config()))
    expect(q("g1e-setup-first-run")?.textContent).toBe(THREE_STEPS)
  })

  it("wi_ux2_10 a run already made: no banner", async () => {
    await renderSetup(access(config()))
    expect(q("g1e-setup-summary")).not.toBeNull()
    expect(q("g1e-setup-first-run")).toBeNull()
  })

  it("wi_ux2_10 no 'no run yet' before the runs have loaded (AC-WI-UX2-10.4)", async () => {
    api.listGenieOneEvalRuns.mockReturnValue(new Promise(() => {}))
    await renderSetup(access(config()))
    expect(q("g1e-setup")).not.toBeNull()
    expect(q("g1e-setup-first-run")).toBeNull()
  })
})

describe("wi_m3_21 Setup and access holds the Personas section (F-098, AC-WI-M3-21.3)", () => {
  it("wi_m3_21 the Personas section sits under the checklist, told whether the caller is an admin", async () => {
    await renderSetup(access({ ...config(), caller_is_admin: false }))
    const screen = q("g1e-setup-screen")!
    const section = q("g1e-personas")
    expect(section).not.toBeNull()
    expect(screen.contains(section)).toBe(true)
    expect(q("g1e-setup")!.compareDocumentPosition(section!) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
    expect(section!.getAttribute("data-admin")).toBe("false")
  })
})

describe("lane M22 Setup and access has a way back to where the person came from", () => {
  it("Back returns through the page's own back", async () => {
    const onSetupBack = vi.fn()
    await act(async () => root.render(
      <GenieOneEval access={access(config())} onOpenRun={vi.fn()} onBackToRuns={() => {}} setup onSetupBack={onSetupBack} />))
    await settleLazyTabs()
    await act(async () => (q("g1e-setup-back") as HTMLButtonElement).click())
    expect(onSetupBack).toHaveBeenCalledTimes(1)
  })
})

describe("wi_m1_17 a required unknown grant that /config probes (AC-WI-M1-17.5)", () => {
  it.each([["absent", undefined], ["config", "config" as const]])(
    "wi_m1_17 a required source %s unknown row says the first run checks it, and Start stays enabled",
    async (_label, source) => {
      const CATALOG = "app_sp.catalog.use_catalog"
      const cfg = config({
        can_start: true,
        grants: CONFIG_EXAMPLE.grants.map((g) => g.id === CATALOG
          ? { ...g, status: "unknown" as const, source }
          : { ...g, status: "ok" as const }),
      })
      await renderSetup(access(cfg))
      const row = q(`g1e-setup-grant-${CATALOG}`)!
      expect(row.getAttribute("data-status")).toBe("unknown")
      expect(row.textContent).toContain("Can't verify yet; the first run checks it")
      expect(q(`g1e-setup-recorded-${CATALOG}`)).toBeNull()
      expect(q(`g1e-setup-sql-${CATALOG}`)).toBeNull()
      await renderSet(access(cfg))
      expect(startButton().disabled).toBe(false)
    },
  )
})

describe("wi_m2_22 a missing-grant reason opens its setup-checklist row (ux-spec copy rules)", () => {
  // Every grant ok: the checklist reads "Ready to run".
  const READY = config({ grants: [CONFIG_EXAMPLE.grants[0], AI_GATEWAY_GRANT] })
  const QUESTION: QuestionResult = {
    ...m2Question("q-07", "not_evaluable"),
    checks: [{ check_id: "citation_match", outcome: "not_evaluable", reason: AI_GATEWAY_REASON }],
  }
  // The app's route, as App.tsx holds it: a reason opens Setup and access.
  // The two buttons stand in for the header's navigation.
  function Routed() {
    const [route, setRoute] = useState<{ runId?: string; setup?: boolean }>({ runId: RUN_ID })
    return (
      <>
        <button type="button" data-testid="nav-run" onClick={() => setRoute({ runId: RUN_ID })} />
        <button type="button" data-testid="nav-setup" onClick={() => setRoute({ setup: true })} />
        <GenieOneEval
          access={access(READY)}
          runId={route.runId}
          setup={route.setup}
          evalTab="questions"
          onOpenRun={(runId) => setRoute({ runId })}
          onBackToRuns={() => setRoute({})}
          onOpenSetup={() => setRoute({ setup: true })}
        />
      </>
    )
  }
  const go = (testId: string) => act(async () => (q(testId) as HTMLButtonElement).click())
  const row = () => document.getElementById(`g1e-setup-grant-${AI_GATEWAY_GRANT.id}`)
  // The v2 table keeps the Sources check under Columns.
  const showSources = () => act(async () => (q("g1e-q-column-citation_match") as HTMLInputElement).click())

  beforeEach(() => {
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({ questions: [QUESTION], asks_failed: 0 }, { status: "succeeded" }))
    Element.prototype.scrollIntoView = vi.fn()
  })
  afterEach(() => {
    delete (Element.prototype as Partial<Element>).scrollIntoView
  })

  it("wi_m2_22 pressing the reason goes to Setup and access with the grant's row focused and in view", async () => {
    await act(async () => root.render(<Routed />))
    await settleLazyTabs()
    await showSources()
    expect(q("g1e-reason-grant")?.textContent).toBe("Not evaluable: no access to system.ai_gateway.usage")
    await act(async () => (q("g1e-reason-grant") as HTMLButtonElement).click())
    expect(q("g1e-setup-screen")).not.toBeNull()
    expect(q("g1e-setup")?.getAttribute("data-state")).toBe("ready")
    expect(q("g1e-setup-group-improves")?.contains(row())).toBe(true)
    expect(q("g1e-setup-group-improves")?.getAttribute("data-open")).toBe("true")
    expect(document.activeElement).toBe(row())
    expect(Element.prototype.scrollIntoView).toHaveBeenCalledExactlyOnceWith({ block: "center" })
    expect(vi.mocked(Element.prototype.scrollIntoView).mock.contexts[0]).toBe(row())
  })

  it("wi_m2_22 a later visit to Setup and access doesn't focus the row again", async () => {
    await act(async () => root.render(<Routed />))
    await settleLazyTabs()
    await showSources()
    expect(q("g1e-reason-grant")).not.toBeNull()
    await act(async () => (q("g1e-reason-grant") as HTMLButtonElement).click())
    expect(document.activeElement).toBe(row())
    await go("nav-run")
    await settleLazyTabs()
    await showSources()
    expect(q("g1e-reason-grant")).not.toBeNull()
    await go("nav-setup")
    expect(document.activeElement).not.toBe(row())
    expect(Element.prototype.scrollIntoView).toHaveBeenCalledTimes(1)
  })
})

describe("wi_m1_15 page states (WI-M1-15)", () => {
  it("wi_m1_15 a 403 from any call shows the no-access page", async () => {
    api.listBenchmarks.mockRejectedValue(new ApiError("Forbidden", 403))  // Home's one read
    await render()
    expect(q("g1e-no-access")?.textContent).toContain("You don't have access to Genie One Eval. Ask a workspace admin for access.")
  })
})

describe("wi_m2_32 history clearing in the launch panel (AC-WI-M2-32.2, 32.5)", () => {
  const box = () => q("g1e-launch-clear-history") as HTMLInputElement
  const REFUSED = "This deployment can't start a run without clearing history yet. Leave the box checked, or ask an admin to deploy the update."
  const ADMIN_ONLY = "Only a workspace admin can turn off history clearing."
  const FORBIDDEN = "Only a workspace admin can start a run with history clearing off."
  // caller_is_admin (openapi 1.10): only an admin may uncheck the box.
  const admin = () => access(config({ caller_is_admin: true }))

  it("wi_m2_32 an admin sees the box checked and enabled with its label, and no note", async () => {
    await renderSet(admin())
    expect(box().checked).toBe(true)
    expect(box().disabled).toBe(false)
    expect(box().closest("label")?.textContent).toBe("Clear the asking group's Genie One history first")
    expect(q("g1e-launch-clear-history-off")).toBeNull()
    expect(q("g1e-launch-clear-history-admin-only")).toBeNull()
  })

  for (const [label, cfg] of [
    ["caller_is_admin false", config({ caller_is_admin: false })],
    ["caller_is_admin absent", CONFIG_EXAMPLE],
  ] as const) {
    it(`wi_m2_32 ${label}: the box is checked and disabled with the admin-only note, and Start clears`, async () => {
      api.startGenieOneEvalRun.mockResolvedValue({ run_id: RUN_ID, job_run_id: 987654321 })
      await renderSet(access(cfg))
      expect(box().checked).toBe(true)
      expect(box().disabled).toBe(true)
      expect(q("g1e-launch-clear-history-admin-only")?.textContent).toBe(ADMIN_ONLY)
      await act(async () => box().click())
      expect(box().checked).toBe(true)
      expect(q("g1e-launch-clear-history-off")).toBeNull()
      await act(async () => startButton().click())
      expect(api.startGenieOneEvalRun).toHaveBeenLastCalledWith({ question_set_ref: SET_REF, repeats: 2, clear_history: true })
    })
  }

  it("wi_m2_32 an admin who unchecked the box and then loses admin starts with clearing on", async () => {
    api.startGenieOneEvalRun.mockResolvedValue({ run_id: RUN_ID, job_run_id: 987654321 })
    await renderSet(admin())
    await act(async () => box().click())
    expect(box().checked).toBe(false)
    await renderSet(access(config({ caller_is_admin: false })))
    expect(box().checked).toBe(true)
    expect(box().disabled).toBe(true)
    await act(async () => startButton().click())
    expect(api.startGenieOneEvalRun).toHaveBeenLastCalledWith({ question_set_ref: SET_REF, repeats: 2, clear_history: true })
  })

  it("wi_m2_32 the admin-only 403 on an opt-out shows its detail under the box, not the no-access screen", async () => {
    api.startGenieOneEvalRun.mockRejectedValue(new ApiError(FORBIDDEN, 403, null, { detail: FORBIDDEN }))
    const a = admin()
    const onOpenRun = await renderSet(a)
    await act(async () => box().click())
    await act(async () => startButton().click())
    expect(q("g1e-no-access")).toBeNull()
    expect(q("g1e-launch-clear-history-refused")?.textContent).toBe(FORBIDDEN)
    expect(q("g1e-launch-start-error")).toBeNull()
    expect(a.recheck).not.toHaveBeenCalled()
    expect(onOpenRun).not.toHaveBeenCalled()
  })

  it("wi_m2_32 a 403 on a start that clears is still lost access", async () => {
    api.startGenieOneEvalRun.mockRejectedValue(new ApiError("Forbidden", 403))
    await renderSet(admin())
    await act(async () => startButton().click())
    expect(q("g1e-no-access")?.textContent).toContain("You don't have access to Genie One Eval.")
    expect(q("g1e-launch-clear-history-refused")).toBeNull()
  })

  it("wi_m2_32 unchecking shows the note and starts with clear_history false; checking again sends true", async () => {
    api.startGenieOneEvalRun.mockResolvedValue({ run_id: RUN_ID, job_run_id: 987654321 })
    await renderSet(admin())
    await act(async () => box().click())
    expect(box().checked).toBe(false)
    expect(q("g1e-launch-clear-history-off")?.textContent).toBe(
      "Earlier answers of this identity can shape this run's answers. Compare it with other runs with care.",
    )
    await act(async () => startButton().click())
    expect(api.startGenieOneEvalRun).toHaveBeenLastCalledWith({ question_set_ref: SET_REF, repeats: 2, clear_history: false })
    await act(async () => box().click())
    expect(q("g1e-launch-clear-history-off")).toBeNull()
    await act(async () => startButton().click())
    expect(api.startGenieOneEvalRun).toHaveBeenLastCalledWith({ question_set_ref: SET_REF, repeats: 2, clear_history: true })
  })

  it("wi_m2_32 the clearing 409 shows its detail under the box, not the missing-grants text, and opens no run", async () => {
    const body = { detail: REFUSED, missing_grants: [], code: "clear_history_not_declared" }
    api.startGenieOneEvalRun.mockRejectedValue(new ApiError(body.detail, 409, null, body))
    const a = admin()
    const onOpenRun = await renderSet(a)
    await act(async () => box().click())
    await act(async () => startButton().click())
    expect(q("g1e-launch-clear-history-refused")?.textContent).toBe(REFUSED)
    expect(q("g1e-launch-start-error")).toBeNull()
    expect(host.textContent).not.toContain("Required grants are missing")
    expect(a.recheck).not.toHaveBeenCalled()
    expect(onOpenRun).not.toHaveBeenCalled()
  })

  it("wi_m2_32 a clearing 409 with no detail falls back to the ux-spec text", async () => {
    const body = { detail: "", missing_grants: [], code: "clear_history_not_declared" }
    api.startGenieOneEvalRun.mockRejectedValue(new ApiError("Conflict", 409, null, body))
    await renderSet(admin())
    await act(async () => box().click())
    await act(async () => startButton().click())
    expect(q("g1e-launch-clear-history-refused")?.textContent).toBe(REFUSED)
  })

  it("wi_m2_32 a missing Genie One API preview row leaves Start enabled; Start follows can_start only (AC-WI-M2-32.1)", async () => {
    const grants = [...CONFIG_EXAMPLE.grants, { ...GENIE_ONE_API_PREVIEW_ROW, status: "missing" as const }]
    await renderSetup(access(config({ grants })))
    expect(q(`g1e-setup-grant-${GENIE_ONE_API_PREVIEW_ROW.id}`)?.getAttribute("data-status")).toBe("missing")
    await renderSet(access(config({ grants })))
    expect(startButton().disabled).toBe(false)
    expect(q("g1e-launch-setup-link")).toBeNull()
  })

  it("wi_m2_32 a 409 without code is still the missing-grants 409, with nothing under the box", async () => {
    const body = { detail: "Required grants are missing", missing_grants: [] }
    api.startGenieOneEvalRun.mockRejectedValue(new ApiError(body.detail, 409, null, body))
    const a = access()
    await renderSet(a)
    await act(async () => startButton().click())
    expect(q("g1e-launch-start-error")?.textContent).toBe("Required grants are missing. See the setup checklist.")
    expect(q("g1e-launch-clear-history-refused")).toBeNull()
    expect(a.recheck).toHaveBeenCalledWith(true)
  })
})

describe("W2 the checklist reads /config on its own (the tab is ready before it answers)", () => {
  it("W2 while /config loads (tab ready, config null, no error), the setup checklist shows its loading state, never a failure", async () => {
    await renderSetup(access(null, { state: "ready", config: null, error: null }))
    expect(q("g1e-setup")?.getAttribute("data-state")).toBe("loading")
    expect(q("g1e-setup")?.textContent).not.toMatch(/Couldn't check setup/)
  })

  it("W2 a /config failure shows the setup error with Try again", async () => {
    const recheck = vi.fn(async () => {})
    await renderSetup(access(null, { state: "ready", config: null, error: "config boom", recheck }))
    expect(q("g1e-setup")?.getAttribute("data-state")).toBe("failed")
    expect(q("g1e-setup")?.textContent).toContain("config boom")
    await act(async () => (q("g1e-setup-retry") as HTMLButtonElement).click())
    expect(recheck).toHaveBeenCalledWith(true)
  })

  it("W2 the set's launch panel shows its loading state while /config loads, never Setup needed", async () => {
    await renderSet(access(null, { state: "ready", config: null, error: null }))
    expect(q("g1e-launch")?.querySelector('[aria-busy="true"]')).not.toBeNull()
    expect(q("g1e-launch-setup-link")).toBeNull()
    expect(host.textContent).not.toContain("Setup needed")
  })
})
