// @vitest-environment jsdom
/**
 * A deep link to a Screens route (a scope, a run, a benchmark, a question set, Setup, the old scopes link) opens
 * Screens, whatever face was remembered. A plain view keeps the remembered face; W6: Chat picked on a Screens route
 * leaves for the plain view, so the address always names what's on screen.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import {
  AI_GATEWAY_GRANT,
  CONFIG_EXAMPLE,
  QUESTION_SETS_EXAMPLE,
  config,
  runDetail,
  runSummary,
} from "@/components/genie-one-eval/fixtures"
import type { GenieOneEvalAccess } from "@/hooks/useGenieOneEvalAccess"
import { namesScreensRoute, parseAppRoute } from "@/lib/navigation"
import { resetMeForTests } from "@/components/genie-one-eval/v2/shell/useMe"
import type { GenieOneEvalConfig } from "@/types"

const api = vi.hoisted(() => ({
  getCurrentUser: vi.fn(),
  listGenieOneEvalRuns: vi.fn(),
  listGenieOneEvalQuestionSets: vi.fn(),
  getGenieOneEvalRun: vi.fn(),
  getGenieOneEvalRunProgress: vi.fn(),
  getGenieOneEvalRunScorecard: vi.fn(),
  listBenchmarks: vi.fn(async () => []),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

vi.mock("@/components/genie-one-eval/chat/index", () => ({
  default: () => <div data-testid="chat-stub">chat face</div>,
}))

import { GenieOneEval } from "@/pages/GenieOneEval"

const READY = config({ grants: [CONFIG_EXAMPLE.grants[0], AI_GATEWAY_GRANT] })
const ME = "ana@example.com"
const stored = new Map<string, string>()
let host: HTMLDivElement
let root: Root

beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  stored.clear()
  stored.set(`genie-one-eval.face.${ME}`, "chat")  // the person's remembered face is Chat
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

function access(cfg: GenieOneEvalConfig | null = READY): GenieOneEvalAccess {
  return { state: "ready", config: cfg, error: null, checking: false, recheck: vi.fn(async () => {}) }
}

const q = (testId: string) => host.querySelector(`[data-testid="${testId}"]`) as HTMLElement | null

async function settle() {
  for (let i = 0; i < 5; i++) {
    await act(async () => {
      await new Promise((resolve) => setTimeout(resolve, 0))
    })
  }
}

async function render(route: Partial<Parameters<typeof GenieOneEval>[0]>) {
  await act(async () => root.render(
    <GenieOneEval access={access()} onOpenRun={vi.fn()} onBackToRuns={() => {}} onEvalTabChange={() => {}} {...route} />,
  ))
  await settle()
}

const selected = (face: "chat" | "screens") => q(`g1e-face-${face}`)?.getAttribute("aria-selected")

describe("W32 a deep link to a Screens route opens Screens, whatever face was remembered", () => {
  it("a plain view keeps the remembered face: Chat", async () => {
    await render({})
    expect(q("chat-stub")).not.toBeNull()
    expect(selected("chat")).toBe("true")
  })

  it("a scope's step opens Screens, not the remembered Chat", async () => {
    await render({ scopeId: "scope-1", scopeStep: "access" })
    expect(selected("screens")).toBe("true")
    expect(q("chat-stub")).toBeNull()
  })

  it("a run opens Screens, not the remembered Chat", async () => {
    await render({ runId: "run-1" })
    expect(selected("screens")).toBe("true")
    expect(q("chat-stub")).toBeNull()
  })

  it("a benchmark and a question set open Screens too", async () => {
    await render({ benchmarkId: "finance_checks" })
    expect(selected("screens")).toBe("true")
    await act(async () => root.unmount())
    root = createRoot(host)
    await render({ questionSet: "finance-revenue" })
    expect(selected("screens")).toBe("true")
  })

  it("W6: Chat picked on a Screens route leaves for the plain route (the address names the screen), remembered", async () => {
    stored.set(`genie-one-eval.face.${ME}`, "screens")
    const openPlain = vi.fn()
    await render({ runId: "run-1", onBackToRuns: openPlain })
    await act(async () => q("g1e-face-chat")!.click())
    await settle()
    expect(openPlain).toHaveBeenCalledTimes(1)
    expect(stored.get(`genie-one-eval.face.${ME}`)).toBe("chat")
    // Until the address changes, the run's address shows the run: Chat never shows under it.
    expect(q("chat-stub")).toBeNull()
  })

  it("the remembered face itself is not overwritten by a deep link", async () => {
    await render({ runId: "run-1" })
    expect(stored.get(`genie-one-eval.face.${ME}`)).toBe("chat")
  })
})

describe("W32 namesScreensRoute", () => {
  it("names a run, a scope, a benchmark, a question set, a new scope, Setup and the benchmarks list (UI-2: the old scopes link)", () => {
    expect(namesScreensRoute({ runId: "r" })).toBe(true)
    expect(namesScreensRoute({ scopeId: "s" })).toBe(true)
    expect(namesScreensRoute({ benchmarkId: "b" })).toBe(true)
    expect(namesScreensRoute({ questionSet: "q" })).toBe(true)
    expect(namesScreensRoute({ newScope: true })).toBe(true)
    expect(namesScreensRoute({ setup: true })).toBe(true)
    expect(namesScreensRoute({ benchmarks: true })).toBe(true)
    // ?scopes=1 parses as the benchmarks list, so it still opens Screens.
    expect(namesScreensRoute(parseAppRoute("?view=genie-one-eval&scopes=1"))).toBe(true)
  })

  it("a plain view, and How it works, name no Screens route", () => {
    expect(namesScreensRoute({})).toBe(false)
    expect(namesScreensRoute({ runId: null, scopeId: null })).toBe(false)
  })
})
