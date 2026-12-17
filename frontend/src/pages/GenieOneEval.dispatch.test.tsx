// @vitest-environment jsdom
import { act } from "react"
import { createRoot } from "react-dom/client"
import { expect, it, vi } from "vitest"
import { CONFIG_EXAMPLE } from "@/components/genie-one-eval/fixtures"
import { GenieOneEval } from "./GenieOneEval"

const api = vi.hoisted(() => ({
  getCurrentUser: vi.fn(async () => ({ email: null })),
  getGenieOneEvalRun: vi.fn(() => new Promise(() => {})),
  listBenchmarks: vi.fn(async () => []),
  getGenieOneEvalScope: vi.fn(() => new Promise(() => {})),
  listGenieOneEvalScopes: vi.fn(async () => ({ built: true, data: [] })),
  getGenieOneEvalScopePlan: vi.fn(),
  planCode: vi.fn(),
}))
vi.mock("@/lib/api", async (original) => ({ ...await original<typeof import("@/lib/api")>(), ...api }))
// Neither viewer can finish loading. The selected destination must still start its read.
vi.mock("@/components/genie-one-eval/v2/run/RunScreen", () => new Promise(() => {}))
vi.mock("@/components/genie-one-eval/v2/benchmark-home/BenchmarkPage", () => new Promise(() => {}))
vi.mock("@/components/genie-one-eval/plan/PlanGrid", () => {
  api.planCode()
  return new Promise(() => {})
})

it("starts authorized destination reads during lazy imports, once per visit, not per tab", async () => {
  vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true)
  const host = document.createElement("div")
  const root = createRoot(host)
  const render = (route: { runId?: string; benchmarkId?: string; benchmarkTab?: "runs" | "overview" }) =>
    act(async () => root.render(<GenieOneEval {...route} onBackToRuns={vi.fn()} onOpenRun={vi.fn()}
      access={{ state: "ready", config: CONFIG_EXAMPLE, error: null, checking: false, recheck: vi.fn() }} />))
  try {
    await render({ benchmarkId: "b1", benchmarkTab: "overview" })
    await render({ benchmarkId: "b1", benchmarkTab: "runs" })
    expect(api.listBenchmarks.mock.calls).toEqual([["first_paint"]])
    await render({ runId: "r1" })
    await render({ runId: "r1" })
    await render({ runId: "r2" })
    expect(api.getGenieOneEvalRun.mock.calls).toEqual([["r1"], ["r2"]])
    expect(api.listBenchmarks.mock.calls).toEqual([["first_paint"], ["first_paint"]])
  } finally {
    await act(async () => root.unmount())
    vi.unstubAllGlobals()
  }
})

it("loads the editor code only on Plan entry, in parallel with validation, never the plan data before validation", async () => {
  vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true)
  const root = createRoot(document.createElement("div"))
  const render = (plan: boolean) => act(async () => root.render(
    <GenieOneEval {...(plan ? { scopeId: "finance", scopeStep: "plan" as const } : { benchmarkId: "b1" })}
      access={{ state: "ready", config: CONFIG_EXAMPLE, error: null, checking: false, recheck: vi.fn() }}
      onBackToRuns={vi.fn()} onOpenRun={vi.fn()} />,
  ))
  try {
    await render(false)
    expect(api.planCode).not.toHaveBeenCalled()
    await import("@/components/genie-one-eval/v2/new-scope/NewScopeWizard")
    await render(true)
    await vi.waitFor(() => expect(api.getGenieOneEvalScope).toHaveBeenCalledTimes(1))
    await vi.waitFor(() => expect(api.planCode).toHaveBeenCalledTimes(1))
    expect(api.getGenieOneEvalScopePlan).not.toHaveBeenCalled()
  } finally {
    await act(async () => root.unmount())
    vi.unstubAllGlobals()
  }
})
