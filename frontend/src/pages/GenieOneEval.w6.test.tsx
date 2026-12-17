// @vitest-environment jsdom
/**
 * W6 the address always matches the screen. Choosing Write in Chat on a Screens route
 * (a run's Report tab) pushes the plain Genie One Eval route, so Back returns to the run, on Screens (W32's rule); a
 * tab change keeps the address and the screen together; Benchmarks from Chat lands on the Benchmarks home. The page is
 * driven through a small router that does what App's navigate does (push, Back), with the app's own route builder.
 */
import { act, useEffect, useState } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { AI_GATEWAY_GRANT, CONFIG_EXAMPLE, QUESTION_SETS_EXAMPLE, config, runDetail, runSummary } from "@/components/genie-one-eval/fixtures"
import type { GenieOneEvalAccess } from "@/hooks/useGenieOneEvalAccess"
import { buildAppRouteUrl, type AppRoute, type EvalTab } from "@/lib/navigation"
import { resetMeForTests } from "@/components/genie-one-eval/v2/shell/useMe"

const api = vi.hoisted(() => ({
  getCurrentUser: vi.fn(),
  listGenieOneEvalRuns: vi.fn(),
  listGenieOneEvalQuestionSets: vi.fn(),
  getGenieOneEvalRun: vi.fn(),
  getGenieOneEvalRunProgress: vi.fn(),
  getGenieOneEvalRunScorecard: vi.fn(),
  getGenieOneEvalRunReport: vi.fn(),
  listBenchmarks: vi.fn(async () => []),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))
vi.mock("@/components/genie-one-eval/chat/index", () => ({ default: () => <div data-testid="chat-stub">chat face</div> }))

import { GenieOneEval } from "@/pages/GenieOneEval"

const READY = config({ grants: [CONFIG_EXAMPLE.grants[0], AI_GATEWAY_GRANT] })
const ME = "ana@example.com"
const ORIGIN = "https://app.example.com/"
const stored = new Map<string, string>()
let host: HTMLDivElement
let root: Root

beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  stored.clear()
  vi.stubGlobal("localStorage", {
    getItem: (key: string) => stored.get(key) ?? null,
    setItem: (key: string, value: string) => { stored.set(key, String(value)) },
    removeItem: (key: string) => { stored.delete(key) },
  })
  resetMeForTests()
  api.getCurrentUser.mockResolvedValue({ email: ME, is_admin: false, groups: [], auth_source: "obo" })
  api.listGenieOneEvalRuns.mockResolvedValue([runSummary()])
  api.listGenieOneEvalQuestionSets.mockResolvedValue(QUESTION_SETS_EXAMPLE)
  api.getGenieOneEvalRun.mockResolvedValue(runDetail({ asks_failed: 0 }, { status: "succeeded" }))
  api.getGenieOneEvalRunScorecard.mockResolvedValue({ built: false, detail: "Not built yet" })
  api.getGenieOneEvalRunReport.mockResolvedValue({ built: false, detail: "Not built yet" })
  api.listBenchmarks.mockResolvedValue([])
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
  vi.unstubAllGlobals()
})

const access: GenieOneEvalAccess = { state: "ready", config: READY, error: null, checking: false, recheck: vi.fn(async () => {}) }
const q = (testId: string) => host.querySelector(`[data-testid="${testId}"]`) as HTMLElement | null
const selected = (face: "chat" | "screens") => q(`g1e-face-${face}`)?.getAttribute("aria-selected")

async function settle() {
  for (let i = 0; i < 6; i++) await act(async () => { await new Promise((resolve) => setTimeout(resolve, 0)) })
}

/** A history stack as App keeps one: navigate pushes, Back pops. The address is the app's own builder's. */
// The router publishes its stack and its Back/tab actions here after each render (an effect: render never writes outside).
const harness: { history: AppRoute[]; goBack: () => void; goTab: (tab: EvalTab) => void } = {
  history: [], goBack: () => {}, goTab: () => {},
}
const address = () => buildAppRouteUrl(harness.history[harness.history.length - 1], ORIGIN)

function Router({ start }: { start: AppRoute }) {
  const [stack, setStack] = useState<AppRoute[]>([start])
  const route = stack[stack.length - 1]
  const navigate = (next: AppRoute) => setStack((s) => [...s, next])
  const changeTab = (evalTab: EvalTab) => { if (route.runId) navigate({ view: "genie-one-eval", runId: route.runId, evalTab }) }
  useEffect(() => {
    harness.history = stack
    harness.goBack = () => setStack((s) => (s.length > 1 ? s.slice(0, -1) : s))
    harness.goTab = changeTab
  })
  return (
    <GenieOneEval access={access} runId={route.runId} evalTab={route.evalTab}
      onEvalTabChange={changeTab}
      onOpenRun={(runId, evalTab) => navigate({ view: "genie-one-eval", runId, ...(evalTab ? { evalTab } : {}) })}
      onBackToRuns={() => navigate({ view: "genie-one-eval" })} />
  )
}

const RUN_REPORT: AppRoute = { view: "genie-one-eval", runId: "run-1", evalTab: "report" }

async function start(route: AppRoute) {
  await act(async () => root.render(<Router start={route} />))
  await settle()
}
async function choose(face: "chat" | "screens") {
  await act(async () => q(`g1e-face-${face}`)!.click())
  await settle()
}
async function back() {
  await act(async () => harness.goBack())
  await settle()
}

describe("W6 the Chat | Benchmarks face follows the address", () => {
  it("run → Write in Chat pushes the plain route, and Back shows the run again, on Benchmarks", async () => {
    await start(RUN_REPORT)
    expect(selected("screens")).toBe("true")
    const runAddress = address()

    await choose("chat")
    expect(address()).toBe(buildAppRouteUrl({ view: "genie-one-eval" }, ORIGIN))
    expect(q("chat-stub")).not.toBeNull()
    expect(stored.get(`genie-one-eval.face.${ME}`)).toBe("chat")  // The face is still remembered

    await back()
    expect(address()).toBe(runAddress)
    expect(selected("screens")).toBe("true")
    expect(q("chat-stub")).toBeNull()
  })

  it("a run's tab change after Back keeps the address and the screen together", async () => {
    await start(RUN_REPORT)
    await choose("chat")
    await back()
    // The run's tab bar calls onEvalTabChange; the router pushes the run's new tab, as App's handler does.
    await act(async () => harness.goTab("overview"))
    await settle()
    // The address names the run's new tab and Screens shows it; Chat never shows on a run's address.
    expect(harness.history[harness.history.length - 1]).toMatchObject({ runId: "run-1", evalTab: "overview" })
    expect(selected("screens")).toBe("true")
    expect(q("chat-stub")).toBeNull()
  })

  it("Benchmarks from Chat lands on the Benchmarks home, not back on the run", async () => {
    await start(RUN_REPORT)
    await choose("chat")
    await choose("screens")
    expect(address()).toBe(buildAppRouteUrl({ view: "genie-one-eval" }, ORIGIN))
    expect(selected("screens")).toBe("true")
    expect(q("chat-stub")).toBeNull()
  })

  it("choosing Chat on the plain route pushes nothing; the remembered face shows there (C1)", async () => {
    await start({ view: "genie-one-eval" })
    await choose("chat")
    expect(harness.history).toHaveLength(1)
    expect(q("chat-stub")).not.toBeNull()
  })
})
