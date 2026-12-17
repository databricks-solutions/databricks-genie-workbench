// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { CONFIG_EXAMPLE, runSummary } from "../../fixtures"
import { SCOPE_EXAMPLE, SCOPE_ID, costEstimate } from "../../fixtures-m3"
import { click, clickEl, get, isDisabled, q, render, setUp, tearDown, text } from "../../scope/test-dom"
import { RunStep } from "./RunStep"

const api = vi.hoisted(() => ({
  listGenieOneEvalScopeBenchmarks: vi.fn(),
  getGenieOneEvalScope: vi.fn(),
  getGenieOneEvalScopeEstimate: vi.fn(),
  listGenieOneEvalRuns: vi.fn(),
  getAskingGroupChoice: vi.fn(),
  startGenieOneEvalRun: vi.fn(),
}))
vi.mock("@/lib/api", async (original) => ({ ...await original<typeof import("@/lib/api")>(), ...api }))

const runButton = "g1e-run-step-run"
const onOpenRun = vi.fn()
const active = runSummary({ scope_id: SCOPE_ID, benchmark_version: 1, status: "running", finished_at: null })
const finished = runSummary({ scope_id: SCOPE_ID, benchmark_version: 1, status: "succeeded" })

beforeEach(() => {
  setUp()
  vi.clearAllMocks()
  api.listGenieOneEvalScopeBenchmarks.mockResolvedValue({ built: true, data: [{
    scope_id: SCOPE_ID, scope_version: 2, plan_version: 1, benchmark_version: 2, dataset_ref: "benchmark_v2", item_count: 30,
  }] })
  api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: SCOPE_EXAMPLE })
  api.getGenieOneEvalScopeEstimate.mockResolvedValue({ built: true, data: costEstimate() })
  api.getAskingGroupChoice.mockResolvedValue({ name: "Group A", source: "default" })
  api.listGenieOneEvalRuns.mockResolvedValue([])
  api.startGenieOneEvalRun.mockRejectedValue(new TypeError("lost confirmation"))
})
afterEach(tearDown)

const show = () => render(<RunStep
  access={{ state: "ready", config: CONFIG_EXAMPLE, error: null, checking: false, recheck: vi.fn() }}
  scopeId={SCOPE_ID} onOpenRun={onOpenRun} onOpenBenchmark={vi.fn()} onForbidden={vi.fn()}
  onOpenSetup={vi.fn()} onSaveWithoutRunning={vi.fn()} onOpenPlan={vi.fn()} onOpenPersonas={vi.fn()} onBackToBenchmarks={vi.fn()}
/>)

describe("wi_ux2_11 Run confirmation", () => {
  it.each([
    { problem: "null history", reply: null },
    { problem: "empty row", reply: [{}] },
    { problem: "null row", reply: [null] },
    { problem: "unknown status", reply: [{ ...finished, status: "other" }] },
    { problem: "wrong scope", reply: [{ ...finished, scope_id: "another" }] },
    { problem: "missing run ID", reply: [{ ...active, run_id: " " }] },
  ])("wi_ux2_27 $problem after a lost start stays blocked until a successful read", async ({ reply }) => {
    api.listGenieOneEvalRuns.mockResolvedValueOnce([]).mockResolvedValueOnce(reply).mockResolvedValue([finished])
    await show()
    await click(runButton)
    expect(api.listGenieOneEvalRuns).toHaveBeenCalledTimes(2)
    expect(isDisabled(runButton)).toBe(true)
    await click(runButton)
    expect(api.startGenieOneEvalRun).toHaveBeenCalledOnce()
    const retry = get("g1e-run-step").querySelector<HTMLButtonElement>('[role="alert"] button')
    expect(retry?.textContent).toBe("Check again")
    await clickEl(retry!)
    expect(api.listGenieOneEvalRuns).toHaveBeenCalledTimes(3)
    expect(isDisabled(runButton)).toBe(false)
    expect(api.startGenieOneEvalRun).toHaveBeenCalledOnce()
  })

  it("wi_ux2_27 an active earlier version supersedes the lost-confirmation warning without guessing which run started", async () => {
    api.listGenieOneEvalRuns.mockResolvedValueOnce([]).mockResolvedValue([active])
    await show()
    await click(runButton)
    expect(isDisabled(runButton)).toBe(true)
    expect(text(`${runButton}-going`)).toContain("View run")
    expect(q(`${runButton}-error`)).toBeNull()
    expect(onOpenRun).not.toHaveBeenCalled()
    await clickEl(get(`${runButton}-going`).querySelector("button")!)
    expect(onOpenRun).toHaveBeenCalledExactlyOnceWith(active.run_id)
    expect(api.startGenieOneEvalRun).toHaveBeenCalledOnce()
  })

  it("wi_ux2_11 the scope definition and plan estimate do not establish how many personas are registered", async () => {
    api.getGenieOneEvalScope.mockResolvedValue({ built: true, data: {
      ...SCOPE_EXAMPLE, definition: { ...SCOPE_EXAMPLE.definition, personas: ["one", "two"] },
    } })
    await show()
    expect(text("g1e-run-step")).not.toMatch(/plus \d+ persona/)
    expect(text("g1e-run-step-personas")).not.toMatch(/\d+ persona|no personas|group only/i)
    expect(text("g1e-run-step-personas")).toMatch(/every saved persona.*alongside this group/i)
    expect(text("g1e-run-step-check-personas")).toBe("Review personas in Check access")
    await click("g1e-asking-group-change")
    expect(isDisabled("g1e-run-step-check-personas")).toBe(true)
    expect(isDisabled(runButton)).toBe(true)
    expect(api.startGenieOneEvalRun).not.toHaveBeenCalled()
  })
})
