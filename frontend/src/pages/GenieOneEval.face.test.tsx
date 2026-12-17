// @vitest-environment jsdom
/**
 * The Chat | Screens toggle (charter C1): Screens by default, the choice remembered per signed-in
 * user in localStorage, and the Chat face lazy-loaded so its chunk loads only once Chat is chosen.
 */
import { act, useState } from "react"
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
import { ApiError } from "@/lib/api"
import { faceKey } from "@/components/genie-one-eval/v2/shell/face-preference"
import type { OpenRun } from "@/components/genie-one-eval/chat/ChatPanel"

const api = vi.hoisted(() => ({
  getCurrentUser: vi.fn(),
  listGenieOneEvalRuns: vi.fn(),
  listGenieOneEvalQuestionSets: vi.fn(),
  getGenieOneEvalRun: vi.fn(),
  getGenieOneEvalRunProgress: vi.fn(),
  getGenieOneEvalRunScorecard: vi.fn(),
  listBenchmarks: vi.fn(async () => []),  // BH-1 phase 1: Home's one read
  listGenieOneEvalScopes: vi.fn(async () => ({ built: true, data: [] })),  // UI-2: read beside it
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

// The Chat face's module: a stub that counts when the module is evaluated (its chunk loaded).
const chat = vi.hoisted(() => ({ loaded: vi.fn() }))
vi.mock("@/components/genie-one-eval/chat/index", () => {
  chat.loaded()
  return {
    default: ({ onOpenRun, onOpenBenchmark, onOpenSetup }: {
      onOpenRun?: OpenRun
      onOpenBenchmark?: (benchmarkId: string, version?: number) => void
      onOpenSetup?: () => void
    }) => (
      <div data-testid="chat-stub">
        chat face
        <button data-testid="chat-open-run" onClick={() => onOpenRun?.("run-from-chat", { tab: "recommendations" })}>open</button>
        <button data-testid="chat-review" onClick={() => onOpenRun?.("run-from-chat", {
          filter: { questionIds: ["flight-two"], label: "Missing answer", openQuestion: true, focusSection: "ground_truth" },
        })}>Review ground truth</button>
        <button data-testid="chat-open-benchmark" onClick={() => onOpenBenchmark?.("finance_checks", 2)}>benchmark</button>
        <button data-testid="chat-open-setup" onClick={() => onOpenSetup?.()}>setup</button>
      </div>
    ),
  }
})

import { GenieOneEval } from "@/pages/GenieOneEval"
import { resetMeForTests } from "@/components/genie-one-eval/v2/shell/useMe"
import type { GenieOneEvalConfig } from "@/types"

const READY = config({ grants: [CONFIG_EXAMPLE.grants[0], AI_GATEWAY_GRANT] })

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
  signedInAs("ana@example.com")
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

function signedInAs(email: string) {
  api.getCurrentUser.mockResolvedValue({ email, is_admin: false, groups: [], auth_source: "obo" })
  resetMeForTests()
}

function access(cfg: GenieOneEvalConfig | null = READY): GenieOneEvalAccess {
  return { state: "ready", config: cfg, error: null, checking: false, recheck: vi.fn(async () => {}) }
}

const q = (testId: string) => host.querySelector(`[data-testid="${testId}"]`) as HTMLElement | null

/** Lets the lazy import and the signed-in user's read settle. */
async function settle() {
  for (let i = 0; i < 5; i++) {
    await act(async () => {
      await new Promise((resolve) => setTimeout(resolve, 0))
    })
  }
}

const openRunRoute = vi.fn()

async function render() {
  await act(async () => root.render(
    <GenieOneEval access={access()} onOpenRun={openRunRoute} onBackToRuns={() => {}} onEvalTabChange={() => {}} />,
  ))
  await settle()
}

async function choose(face: "chat" | "screens") {
  await act(async () => q(`g1e-face-${face}`)!.click())
  await settle()
}

const selected = (face: "chat" | "screens") => q(`g1e-face-${face}`)?.getAttribute("aria-selected")

describe("the Chat | Screens toggle (C1)", () => {
  it("Screens is the default: its home shows, the toggle says Screens, and the Chat face isn't there", async () => {
    await render()
    expect(selected("screens")).toBe("true")
    expect(selected("chat")).toBe("false")
    expect(q("g1e-benchmarks")).not.toBeNull()  // Home lists benchmarks
    expect(q("chat-stub")).toBeNull()
  })

  it("the Chat face is lazy: its module isn't loaded until Chat is chosen", async () => {
    await render()
    expect(chat.loaded).not.toHaveBeenCalled()

    await choose("chat")

    expect(chat.loaded).toHaveBeenCalledOnce()
    expect(q("chat-stub")).not.toBeNull()
    expect(q("g1e-home")).toBeNull()
  })

  it("keeps the lean first paint but skips Home enrichment on remembered Chat", async () => {
    stored.set(faceKey("test-viewer"), "chat")
    let resolve!: (value: { email: string }) => void
    api.getCurrentUser.mockReturnValue(new Promise((done) => { resolve = done }))
    await render()
    expect(api.listBenchmarks.mock.calls).toEqual([["first_paint"]])
    expect(api.listGenieOneEvalScopes).not.toHaveBeenCalled()
    await act(async () => resolve({ email: "test-viewer" }))
    await settle()
    expect(selected("chat")).toBe("true")
    expect(api.listBenchmarks).toHaveBeenCalledOnce()
    expect(api.listGenieOneEvalScopes).not.toHaveBeenCalled()
  })

  it("a deliberate face choice during identity resolution wins", async () => {
    let resolve!: (value: { email: string }) => void
    api.getCurrentUser.mockReturnValue(new Promise((done) => { resolve = done }))
    await render()
    await choose("chat")
    await act(async () => resolve({ email: "test-viewer" }))
    await settle()
    expect(selected("chat")).toBe("true")
    expect(stored.get(faceKey("test-viewer"))).toBe("chat")
  })

  it("unavailable identity still lets Home finish, without assuming a stored viewer", async () => {
    api.getCurrentUser.mockRejectedValue(new Error("Unavailable"))
    await render()
    expect(api.listBenchmarks.mock.calls).toEqual([["first_paint"], ["runs"]])
    expect(api.listGenieOneEvalScopes).toHaveBeenCalledOnce()
  })

  it("the choice is remembered per signed-in user, and another user starts on Screens", async () => {
    await render()
    await choose("chat")
    await act(async () => root.unmount())
    root = createRoot(host)

    await render()
    expect(selected("chat")).toBe("true")
    expect(q("chat-stub")).not.toBeNull()

    await act(async () => root.unmount())
    root = createRoot(host)
    signedInAs("ben@example.com")
    await render()
    expect(selected("screens")).toBe("true")
    expect(q("chat-stub")).toBeNull()
  })

  it("the toggle isn't shown on the no-access card, when the page refuses access", async () => {
    await act(async () => root.render(
      <GenieOneEval access={{ ...access(), state: "forbidden" }} onOpenRun={() => {}} onBackToRuns={() => {}} onEvalTabChange={() => {}} />,
    ))
    await settle()
    expect(q("g1e-no-access")).not.toBeNull()
    expect(q("g1e-face-toggle")).toBeNull()
  })

  it("a 403 from a screen hides the toggle and shows the no-access card", async () => {
    api.listBenchmarks.mockRejectedValue(new ApiError("Forbidden", 403))  // Home's one read
    await render()
    expect(q("g1e-no-access")).not.toBeNull()
    expect(q("g1e-face-toggle")).toBeNull()
  })

  it("the toggle is shown while access is granted", async () => {
    await render()
    expect(q("g1e-face-toggle")).not.toBeNull()
  })

  it("the choice is kept in localStorage under a key that names the user", async () => {
    await render()
    await choose("chat")
    const keys = [...stored.keys()]
    expect(keys.some((key) => key.startsWith("genie-one-eval.face.") && key.includes("ana@example.com"))).toBe(true)
  })
})

describe("Chat request k: a run opened from the Chat opens in Screens", () => {
  it("a review detour keeps this Chat mounted without changing the remembered face or embedding the question in history", async () => {
    function Route() {
      const [filters, setFilters] = useState<string[]>()
      return <>
        <button data-testid="history-back" onClick={() => setFilters(undefined)} />
        <GenieOneEval access={access()} onOpenRun={(id, tab, tokens) => {
          openRunRoute(id, tab, tokens)
          setFilters(tokens)
        }} onBackToRuns={() => setFilters(undefined)} runId={filters && "run-from-chat"}
          evalTab={filters && "questions"} questionsRoute={{ filters }} />
      </>
    }
    const viewer = "test-viewer"
    signedInAs(viewer)
    api.getGenieOneEvalRun.mockReturnValue(new Promise(() => {}))
    await act(async () => root.render(<Route />))
    await settle()
    await choose("chat")
    const chatFace = q("chat-stub")
    await act(async () => q("chat-review")!.click())
    await settle()
    expect(openRunRoute).toHaveBeenCalledWith("run-from-chat", "questions", [expect.stringMatching(/^selection:[0-9a-f-]+$/)])
    expect(selected("screens")).toBe("true")
    expect(stored.get(faceKey(viewer))).toBe("chat")
    expect(chatFace?.isConnected).toBe(true)
    await act(async () => q("history-back")!.click())
    await settle()
    expect(selected("chat")).toBe("true")
    expect(q("chat-stub")).toBe(chatFace)
    expect(openRunRoute).toHaveBeenCalledOnce()
  })

  it("choosing Screens first, then Screens' own run opener opens the run on the tab the chat asked for", async () => {
    await render()
    await choose("chat")
    await act(async () => q("chat-open-run")!.click())
    await settle()

    expect(selected("screens")).toBe("true")
    expect(q("chat-stub")).toBeNull()
    expect(openRunRoute).toHaveBeenCalledWith("run-from-chat", "recommendations")
  })

  it("lane B15 (gap 4): a benchmark the chat opens is the Benchmarks view at that version, on Screens", async () => {
    const openBenchmark = vi.fn()
    await act(async () => root.render(
      <GenieOneEval access={access()} onOpenRun={openRunRoute} onBackToRuns={() => {}} onEvalTabChange={() => {}}
        onOpenBenchmark={openBenchmark} />,
    ))
    await settle()
    await choose("chat")
    await act(async () => q("chat-open-benchmark")!.click())
    await settle()
    expect(selected("screens")).toBe("true")
    expect(openBenchmark).toHaveBeenCalledWith("finance_checks", 2)
  })
})

describe("walk W8: Setup and access opens from either face", () => {
  const page = (props: { setup?: boolean; setupRequest?: number; onOpenSetup?: () => void; onBackToRuns?: () => void }) => (
    <GenieOneEval access={access()} onOpenRun={openRunRoute} onBackToRuns={() => {}} onEvalTabChange={() => {}} {...props} />
  )

  it("a setup request (the header's indicator) that arrives while Chat shows switches to Screens, on Setup and access", async () => {
    await act(async () => root.render(page({})))
    await settle()
    await choose("chat")
    expect(q("chat-stub")).not.toBeNull()
    await act(async () => root.render(page({ setup: true, setupRequest: 1 })))
    await settle()
    expect(selected("screens")).toBe("true")
    expect(q("chat-stub")).toBeNull()
    expect(q("g1e-setup-screen")).not.toBeNull()
  })

  it("W6: choosing Chat on Setup and access opens the plain route, where Chat shows; Setup's address shows Screens", async () => {
    const openPlain = vi.fn()
    await act(async () => root.render(page({ setup: true, setupRequest: 1, onBackToRuns: openPlain })))
    await settle()
    await choose("chat")
    expect(openPlain).toHaveBeenCalledTimes(1)
    expect(selected("screens")).toBe("true")
    await act(async () => root.render(page({ onBackToRuns: openPlain })))  // the App's navigate: the plain route
    await settle()
    expect(selected("chat")).toBe("true")
  })

  it("the Chat face's own setup link opens Setup and access on Screens (ChatFaceMount.onOpenSetup)", async () => {
    const openSetup = vi.fn()
    await act(async () => root.render(page({ onOpenSetup: openSetup })))
    await settle()
    await choose("chat")
    await act(async () => q("chat-open-setup")!.click())
    await settle()
    expect(openSetup).toHaveBeenCalledTimes(1)
    expect(selected("screens")).toBe("true")
  })
})

describe("How it works is a tab of the How It Works page, not a face of Genie One Eval", () => {
  it("the toggle has two faces, Write in Chat and Benchmarks; no How it works face", async () => {
    await render()
    expect(q("g1e-face-chat")).not.toBeNull()
    expect(q("g1e-face-screens")).not.toBeNull()
    expect(q("g1e-face-how")).toBeNull()
    expect(q("g1e-how-it-works")).toBeNull()
  })

  it("a How it works face remembered before this change reads as Benchmarks, the default", async () => {
    stored.set(faceKey("ana@example.com"), "how")
    await render()
    expect(selected("screens")).toBe("true")
    expect(q("g1e-how-it-works")).toBeNull()
  })

  it("the header's How it works link opens the How It Works page on its Genie One Eval tab", async () => {
    const onOpenHowItWorks = vi.fn()
    await act(async () => root.render(
      <GenieOneEval access={access()} onOpenRun={openRunRoute} onBackToRuns={() => {}} onEvalTabChange={() => {}} onOpenHowItWorks={onOpenHowItWorks} />,
    ))
    await settle()
    const link = q<HTMLAnchorElement>("g1e-how-link")!
    expect(link.textContent).toBe("How it works")
    expect(new URL(link.href, "https://app.example.com").pathname + new URL(link.href, "https://app.example.com").search)
      .toBe("/?view=how-it-works&tab=genie-one-eval")
    await act(async () => link.click())
    expect(onOpenHowItWorks).toHaveBeenCalledTimes(1)
  })
})

describe("UI-1: the tabs' names; UI-2: Write in Chat on Benchmarks is the Write in Chat tab", () => {
  it("the tab bar says Write in Chat and Benchmarks; the full words are the accessible names", async () => {
    await render()

    expect(q("g1e-face-chat")!.textContent).toBe("Write in Chat")
    expect(q("g1e-face-screens")!.textContent).toBe("Benchmarks")
    expect(q("g1e-face-chat")!.getAttribute("aria-label")).toMatch(/^Write in Chat: /)
    expect(q("g1e-face-screens")!.getAttribute("aria-label")).toMatch(/^Benchmarks: /)
  })

  it("UI-2 Write in Chat on Benchmarks opens the Write in Chat tab: one feature, two ways in", async () => {
    api.listBenchmarks.mockResolvedValue([{ benchmark_id: "finance_checks", name: "finance checks", owner: "member@example.com",
      source: "authored", origin: "chat", scope_id: null, latest_version: 1, created_at: "2026-12-04T10:00:00Z" }])
    await render()
    expect(selected("screens")).toBe("true")
    const button = q("g1e-benchmarks-new-chat")!
    expect(button.textContent).toBe("Write in Chat")
    expect(q("g1e-page-head")!.contains(button)).toBe(true)
    await act(async () => button.click())
    await settle()
    expect(selected("chat")).toBe("true")
    expect(q("chat-stub")).not.toBeNull()
  })

  it("UI-2 with no benchmark yet, the empty state's Write in Chat opens the tab too", async () => {
    await render()
    await act(async () => q("g1e-benchmarks-empty-chat")!.click())
    await settle()
    expect(selected("chat")).toBe("true")
    expect(q("chat-stub")).not.toBeNull()
  })
})
