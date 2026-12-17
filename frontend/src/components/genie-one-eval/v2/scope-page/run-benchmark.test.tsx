// @vitest-environment jsdom
/**
 * A scope's Run benchmark. A press turns the button busy and disabled at once, reading
 * "Starting run…", and can't start a second run; a reply opens the run; a refusal shows its reason and re-enables the button.
 */
import { act, useEffect } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { ApiError } from "@/lib/api"
import type { GenieOneEvalAccess } from "@/hooks/useGenieOneEvalAccess"
import type { BenchmarkVersionInfo } from "@/types"
import { CONFIG_EXAMPLE } from "../../fixtures"

const api = vi.hoisted(() => ({
  listGenieOneEvalRuns: vi.fn(),
  startGenieOneEvalRun: vi.fn(),
  getGenieOneEvalScopeEstimate: vi.fn(),
  getAskingGroupChoice: vi.fn(),
  checkGenieOneEvalGroup: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { RUN_CHECKING_TEXT, RUN_CLEARS_HISTORY_TEXT, RunBenchmarkButton, STARTING_TEXT } from "./run-benchmark"
import { canStartBenchmark, useRunBenchmark } from "./useRunBenchmark"

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  api.listGenieOneEvalRuns.mockResolvedValue([])
  api.getGenieOneEvalScopeEstimate.mockResolvedValue({ repeats: 2 })
  api.getAskingGroupChoice.mockResolvedValue({ name: "Group A", source: "default" })
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

const ACCESS: GenieOneEvalAccess = { state: "ready", config: CONFIG_EXAMPLE, error: null, checking: false, recheck: vi.fn(async () => {}) }
const VERSION = {
  scope_id: "finance", benchmark_version: 2, scope_version: 4, plan_version: 1, generate_run_id: null,
  dataset_ref: "main.g1e.benchmark_finance__b2", item_count: 60, created_at: "2026-11-04T10:00:00Z", summary: null,
} as BenchmarkVersionInfo
const STARTED = "11111111-2222-4333-8444-555555555555"
const q = (testId: string) => host.querySelector(`[data-testid="${testId}"]`) as HTMLButtonElement | null
const flush = () => act(async () => { await new Promise((r) => setTimeout(r, 0)) })

/** The real hook under the real button, as the scope page mounts them. */
function Scope({ onOpenRun, onForbidden = vi.fn(), hookRef }: { onOpenRun: (id: string) => void; onForbidden?: () => void; hookRef?: { current: ReturnType<typeof useRunBenchmark> | null } }) {
  const run = useRunBenchmark({ access: ACCESS, version: VERSION, runs: [], repeats: 2, onOpenRun, onForbidden })
  useEffect(() => {
    if (hookRef) hookRef.current = run
  })
  return <RunBenchmarkButton run={run} onOpenRun={onOpenRun} onOpenSetup={vi.fn()} testId="g1e-bench-run" />
}

/** Scope results can have both a header and an empty-state action, plus a failed run's retry. */
function SharedActions() {
  const run = useRunBenchmark({ access: ACCESS, version: VERSION, runs: [], onOpenRun: vi.fn(), onForbidden: vi.fn() })
  return <>
    <RunBenchmarkButton run={run} onOpenRun={vi.fn()} onOpenSetup={vi.fn()} testId="header" />
    <RunBenchmarkButton run={run} onOpenRun={vi.fn()} onOpenSetup={vi.fn()} testId="empty" />
    <button data-testid="again" onClick={run.start} disabled={!canStartBenchmark(run)}>Run again</button>
  </>
}

describe("wi_ux2_27 F-158 Run benchmark on a scope (AC-WI-UX2-27.1)", () => {
  it.each(["default", "chosen"])("wi_ux2_27 binds a displayed %s even if the scope's last group changes before Run", async (source) => {
    let latest = "Group A"
    api.getAskingGroupChoice.mockImplementation(async () => ({ name: latest, group_id: null, source }))
    api.startGenieOneEvalRun.mockResolvedValue({ run_id: STARTED })
    await act(async () => root.render(<SharedActions />))
    expect(q("g1e-asking-group-line-words")!.textContent).toContain("Group A")
    latest = "Group B"
    await act(async () => q("again")!.click())
    expect(api.startGenieOneEvalRun).toHaveBeenCalledExactlyOnceWith({
      question_set_ref: VERSION.dataset_ref, clear_history: true, asking_group: "Group A",
    })
  })

  it.each([null, {}, { name: " ", source: "chosen" }, { name: "Group A", source: "other" }, { name: 5, source: "default" }])(
    "wi_ux2_27 an unusable choice %j never submits a blank group, including on retry", async (reply) => {
      api.getAskingGroupChoice.mockResolvedValueOnce(reply)
      await act(async () => root.render(<SharedActions />))
      for (const id of ["header", "empty", "again"]) expect(q(id)!.disabled, id).toBe(true)
      expect(q("g1e-asking-group-line-words")!.textContent).not.toMatch(/undefined|will ask/)
      await act(async () => q("again")!.click())
      expect(api.startGenieOneEvalRun).not.toHaveBeenCalled()
      await act(async () => q("g1e-asking-group-retry")!.click())
      expect(q("again")!.disabled).toBe(false)
      expect(q("g1e-asking-group-line-words")!.textContent).toContain("Group A")
    })

  it("wi_ux2_27 a failed group read keeps every action off but allows an explicit checked choice", async () => {
    api.getAskingGroupChoice.mockRejectedValueOnce(new TypeError("offline"))
    api.checkGenieOneEvalGroup.mockResolvedValueOnce({ name: "Group B", status: "ready", member: true, you_can_act: "ok", app_can_act: "ok" })
    await act(async () => root.render(<SharedActions />))
    for (const id of ["header", "empty", "again"]) expect(q(id)!.disabled, id).toBe(true)
    expect(q("g1e-asking-group-line-words")!.textContent).not.toContain("use the server")
    await act(async () => q("g1e-asking-group-change")!.click())
    await act(async () => {
      const input = q("g1e-asking-group-name")!
      Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!.call(input, "Group B")
      input.dispatchEvent(new Event("input", { bubbles: true }))
    })
    await act(async () => q("g1e-asking-group-check")!.click())
    expect(q("again")!.disabled).toBe(false)
    expect(q("g1e-asking-group-line-words")!.textContent).toContain("Group B")
  })

  it.each([
    { name: "Group B", status: "not_found", member: null },
    { name: "Group B", status: "not_eligible", member: true },
    { name: "Group B", status: "cannot_act", member: false, you_can_act: "missing" },
    { name: "Group B", status: "waiting_for_manager", member: true, app_can_act: "missing" },
    { name: "Group B", status: "ready", member: false },
    { name: "Group C", status: "ready", member: true },
  ])("wi_ux2_27 cannot submit an unconfirmed $name ($status, member $member), even via another action", async (answer) => {
    api.checkGenieOneEvalGroup.mockResolvedValueOnce(answer)
    await act(async () => root.render(<SharedActions />))
    await act(async () => q("g1e-asking-group-change")!.click())
    await act(async () => {
      const input = q("g1e-asking-group-name")!
      Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!.call(input, "Group B")
      input.dispatchEvent(new Event("input", { bubbles: true }))
    })
    await act(async () => q("g1e-asking-group-check")!.click())
    for (const action of ["header", "empty", "again"]) expect(q(action)!.disabled, action).toBe(true)
    expect(q("g1e-asking-group-line-words")!.textContent).toContain("Group A")
    expect(q("g1e-asking-group-picker")!.textContent).not.toMatch(/request was sent|ready:/i)
    expect(api.startGenieOneEvalRun).not.toHaveBeenCalled()
    await act(async () => q("g1e-asking-group-change")!.click())
    expect(q("header")!.disabled).toBe(false)
  })

  it("wi_ux2_27 checking is visible, and the server can confirm the app's first submit at run time", async () => {
    let finish!: () => void
    api.checkGenieOneEvalGroup.mockImplementationOnce(() => new Promise((resolve) => {
      finish = () => resolve({ name: "Group B", status: "unknown_until_run", member: true, you_can_act: "ok", app_can_act: "unknown" })
    }))
    await act(async () => root.render(<SharedActions />))
    await act(async () => q("g1e-asking-group-change")!.click())
    await act(async () => {
      const input = q("g1e-asking-group-name")!
      Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!.call(input, "Group B")
      input.dispatchEvent(new Event("input", { bubbles: true }))
    })
    await act(async () => q("g1e-asking-group-check")!.click())
    expect(q("g1e-asking-group-check")!.textContent).toContain("Checking")
    expect(q("g1e-asking-group-check")!.getAttribute("aria-busy")).toBe("true")
    await act(async () => finish())
    expect(q("g1e-asking-group-result")!.textContent).toContain("next run")
    expect(q("g1e-asking-group-line-words")!.textContent).toContain("Group B")
    expect(q("header")!.disabled).toBe(false)
  })

  it("wi_ux2_27 every action waits for the same edit and shows the group it sends", async () => {
    api.checkGenieOneEvalGroup.mockResolvedValue({ name: "Group B", status: "ready", member: true, you_can_act: "ok", app_can_act: "ok" })
    api.startGenieOneEvalRun.mockResolvedValue({ run_id: STARTED })
    await act(async () => root.render(<SharedActions />))
    await act(async () => q("g1e-asking-group-change")!.click())
    const input = q("g1e-asking-group-name")!
    await act(async () => {
      Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!.call(input, "Group B")
      input.dispatchEvent(new Event("input", { bubbles: true }))
    })
    for (const action of ["header", "empty", "again"]) expect(q(action)!.disabled, action).toBe(true)
    await act(async () => q("g1e-asking-group-check")!.click())
    for (const action of ["header", "empty"]) expect(q(`${action}-action`)!.textContent).toContain("Group B")
    await act(async () => q("empty")!.click())
    expect(api.startGenieOneEvalRun).toHaveBeenCalledExactlyOnceWith({
      question_set_ref: VERSION.dataset_ref, clear_history: true, asking_group: "Group B",
    })
  })

  it("wi_ux2_27 F-158 a press turns the button busy and disabled at once, reading Starting run…, and it can't be pressed twice", async () => {
    api.startGenieOneEvalRun.mockReturnValue(new Promise(() => {}))
    await act(async () => root.render(<Scope onOpenRun={vi.fn()} />))
    await flush()
    await act(async () => q("g1e-bench-run")!.click())
    const button = q("g1e-bench-run")!
    expect([button.textContent, button.disabled, button.getAttribute("aria-busy")]).toEqual([STARTING_TEXT, true, "true"])
    expect(STARTING_TEXT).toBe("Starting run…")
  })

  it("wi_ux2_27 F-158 a second start while one is starting makes no second request", async () => {
    api.startGenieOneEvalRun.mockReturnValue(new Promise(() => {}))
    const hookRef: { current: ReturnType<typeof useRunBenchmark> | null } = { current: null }
    await act(async () => root.render(<Scope onOpenRun={vi.fn()} hookRef={hookRef} />))
    await flush()
    // Two presses before React has re-rendered the disabled button.
    await act(async () => {
      hookRef.current!.start()
      hookRef.current!.start()
    })
    expect(api.startGenieOneEvalRun).toHaveBeenCalledOnce()
  })

  it("wi_ux2_27 F-158 a reply opens the run it started", async () => {
    api.startGenieOneEvalRun.mockResolvedValue({ run_id: STARTED, job_run_id: 9 })
    const onOpenRun = vi.fn()
    await act(async () => root.render(<Scope onOpenRun={onOpenRun} />))
    await flush()
    await act(async () => q("g1e-bench-run")!.click())
    await flush()
    expect(onOpenRun).toHaveBeenCalledWith(STARTED)
  })

  it("wi_ux2_27 F-158 an error shows its reason in words and re-enables the button", async () => {
    api.startGenieOneEvalRun.mockRejectedValue(new ApiError("Starting the job failed.", 502))
    const onOpenRun = vi.fn()
    await act(async () => root.render(<Scope onOpenRun={onOpenRun} />))
    await flush()
    await act(async () => q("g1e-bench-run")!.click())
    await flush()
    const button = q("g1e-bench-run")!
    expect(button.disabled).toBe(false)
    expect(button.textContent).toBe("Run benchmark")
    expect(button.getAttribute("aria-busy")).toBe("false")
    expect(q("g1e-bench-run-error")?.textContent).toContain("Starting the job failed.")
    expect(onOpenRun).not.toHaveBeenCalled()
  })
})

/** The hook with the runs the page has read: null while the read loads or after it failed. */
function WithRuns({ runs }: { runs: Parameters<typeof useRunBenchmark>[0]["runs"] }) {
  const run = useRunBenchmark({ access: ACCESS, version: VERSION, runs, repeats: 2, onOpenRun: vi.fn(), onForbidden: vi.fn() })
  return <RunBenchmarkButton run={run} onOpenRun={vi.fn()} onOpenSetup={vi.fn()} testId="g1e-bench-run" />
}

describe("X1 and X2 Run says what it clears, and waits for the check of a run already going (pre-walk review 2)", () => {
  it("X1 under Run, it says each run clears the asking group's earlier Genie One chats first (W4d)", async () => {
    await act(async () => root.render(<WithRuns runs={[]} />))
    expect(q("g1e-bench-run-clears")?.textContent).toBe(RUN_CLEARS_HISTORY_TEXT)
    expect(q("g1e-bench-run")!.getAttribute("aria-describedby")).toBe(q("g1e-bench-run-clears")!.id)
  })

  it("X2 while the runs aren't read (loading, or the read failed), Run is off and says why", async () => {
    await act(async () => root.render(<WithRuns runs={null} />))
    expect(q("g1e-bench-run")!.disabled).toBe(true)
    expect(q("g1e-bench-run")!.dataset.state).toBe("checking")
    expect(q("g1e-bench-run-checking")?.textContent).toBe(RUN_CHECKING_TEXT)
    await act(async () => root.render(<WithRuns runs={[]} />))
    expect(q("g1e-bench-run")!.disabled).toBe(false)
    expect(q("g1e-bench-run-checking")).toBeNull()
  })

  it("X2 the backend's 409 run_going says a run of this benchmark is going, in its words", async () => {
    api.startGenieOneEvalRun.mockRejectedValue(new ApiError("A run of this benchmark is already going. Wait for it to finish, or open it.", 409, null,
      { detail: "A run of this benchmark is already going. Wait for it to finish, or open it.", missing_grants: [], code: "run_going" }))
    await act(async () => root.render(<WithRuns runs={[]} />))
    await act(async () => q("g1e-bench-run")!.click())
    await flush()
    expect(q("g1e-bench-run-error")?.textContent).toBe("A run of this benchmark is already going. Wait for it to finish, or open it.")
    expect(q("g1e-bench-run-error")?.textContent).not.toMatch(/grants/i)
  })
})
