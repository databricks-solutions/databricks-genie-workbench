// @vitest-environment jsdom
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { AgentStream, AgentStreamHandlers } from "@/components/agent-runtime/rounds"
import type { DraftCsvResult, LiveAskHandlers, RunSummary } from "@/types"
import { recommendation, runDetail, runSummary } from "../fixtures"

const api = vi.hoisted(() => ({
  listGenieOneEvalQuestionSets: vi.fn(),
  listGenieOneEvalRuns: vi.fn(),
  streamGenieOneEvalChatTurn: vi.fn(),
  readQuestionSetDraft: vi.fn(),
  saveQuestionSetDraft: vi.fn(),
  startGenieOneEvalRun: vi.fn(),
  getGenieOneEvalRun: vi.fn(),
  listGenieOneEvalRunRecommendations: vi.fn(),
  markGenieOneEvalRecommendationApplied: vi.fn(),
  planGenieOneEvalRetest: vi.fn(),
  retestGenieOneEvalRecommendation: vi.fn(),
  getGenieOneEvalRunScorecard: vi.fn(),
  streamGenieOneEvalLiveAsk: vi.fn(),
  recordGenieOneEvalVerdict: vi.fn(),
  getGenieOneEvalChatSession: vi.fn(),
  getGenieOneEvalVerdict: vi.fn(),
  getGenieOneEvalRunQuestion: vi.fn(),
  getModels: vi.fn(),
  listBenchmarkVersionItems: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))
const fixesMounts = vi.hoisted(() => ({ n: 0 }))
vi.mock("@/components/genie-one-eval/v2/fixes/Fixes", async () => {
  const { useState } = await vi.importActual<typeof import("react")>("react")
  return {
    Fixes: (props: { run: RunSummary; targetIds?: readonly string[]; onBackToQuestion?: () => void }) => {
      const [mount] = useState(() => ++fixesMounts.n)
      return <div data-testid="screens-fixes" data-run={props.run.run_id} data-mount={mount} data-target={props.targetIds?.join(",")}>
        {props.onBackToQuestion && <button type="button" onClick={props.onBackToQuestion} data-testid="fixes-back">Back to question</button>}
      </div>
    },
  }
})

// Lane Q's workspace and lane M's map, stood in for: the test checks what Chat hands them and what their Back does.
vi.mock("@/components/genie-one-eval/v2/questions/RunQuestionWorkspace", () => ({
  RunQuestionWorkspace: (p: { runId: string; questionId: string; backLabel?: string; onBack: () => void; onOpenQuestion: (id: string) => void
    onOpenFix: (id: string) => void; onOpenFixes?: (ids: readonly string[]) => void }) => (
    <div data-testid="ws" data-run={p.runId} data-question={p.questionId} data-back={p.backLabel}>
      <button type="button" onClick={() => p.onOpenQuestion("q2")} data-testid="ws-next">Next</button>
      <button type="button" onClick={p.onBack} data-testid="ws-back">Back</button>
      <input data-testid="ws-unsaved" />
      <button type="button" onClick={() => p.onOpenFix("fix-b")} data-testid="ws-fix">Review suggested fix</button>
      <button type="button" onClick={() => p.onOpenFixes?.(["fix-a", "fix-b"])} data-testid="ws-fixes">Review 2 related fixes</button>
    </div>
  ),
}))
vi.mock("@/components/genie-one-eval/v2/pathmap/QuestionPathMap", () => ({ QuestionPathMap: () => null }))

vi.mock("@/components/genie-one-eval/v2/shell/useMe", () => ({ useMe: () => me.email }))
// Screens' poller, stood in for: a test fires its terminal callback to end the linked run.
const poll = vi.hoisted(() => ({ onTerminal: null as null | ((p: unknown) => void) }))
vi.mock("@/hooks/useRunProgress", () => ({
  useRunProgress: (_runId: string, active: boolean, onTerminal?: (p: unknown) => void) => {
    if (active) poll.onTerminal = onTerminal ?? null
    return { progress: null, failures: 0, updatedAt: null, forbidden: false, error: null }
  },
}))
const me = vi.hoisted(() => ({ email: null as string | null }))

import { findings, screenText } from "@/components/genie-one-eval/v2/quality-rules"
import ChatFace from "./index"
import { BACK_TO_CHAT_TEXT, NEW_CHAT_TEXT, SESSION_ENDED_TEXT, TOOL_NO_LAKEBASE_TEXT, newChatUnsavedText } from "./chat-copy"
import { checkLabel } from "@/lib/genie-one-eval"
import type { DraftClient } from "./draft-types"
import { chatSessionKey, rememberRecentChat } from "./session-memory"
import { QUESTION_MAX_CHARS } from "./live-ask"
import { answerScript, fakeLiveAsk } from "./live-ask-fake"

const RUN = "c0ffee00-feed-4ace-8bad-decafbad0001"

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  me.email = null
  const data = new Map<string, string>()
  vi.stubGlobal("localStorage", {
    getItem: (k: string) => data.get(k) ?? null,
    setItem: (k: string, v: string) => { data.set(k, v) },
    removeItem: (k: string) => { data.delete(k) },
  })
  api.listGenieOneEvalQuestionSets.mockResolvedValue([])
  api.listGenieOneEvalRuns.mockResolvedValue([runSummary({ run_id: RUN, question_set_name: "finance" })])
  api.getModels.mockResolvedValue([])
  api.getGenieOneEvalRun.mockRejectedValue(new Error("not read in this test"))
  api.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: false, detail: "" })
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

/** chat-3y: a part the chat loads lazily is on screen once its module has arrived. */
const loaded = (load: () => Promise<unknown>) => act(async () => { await load(); await new Promise((r) => setTimeout(r, 0)) })

function byTestId(id: string): HTMLElement {
  const el = host.querySelector<HTMLElement>(`[data-testid="${id}"]`)
  if (!el) throw new Error(`no ${id}`)
  return el
}

async function type(text: string) {
  const box = byTestId("chat-input") as HTMLTextAreaElement
  await act(async () => {
    const setter = Object.getOwnPropertyDescriptor(HTMLTextAreaElement.prototype, "value")!.set!
    setter.call(box, text)
    box.dispatchEvent(new Event("input", { bubbles: true }))
  })
}

describe("the Chat face's shell (Chat 1, H1)", () => {
  it("opens on the composer, without an empty column or speculative collection reads", async () => {
    api.listGenieOneEvalQuestionSets.mockClear()
    api.listGenieOneEvalRuns.mockClear()
    await act(async () => root.render(<ChatFace />))

    expect(byTestId("g1e-chat-face")).toBeTruthy()
    expect(byTestId("g1e-chat-column")).toBeTruthy()
    expect(api.listGenieOneEvalQuestionSets).not.toHaveBeenCalled()
    expect(api.listGenieOneEvalRuns).not.toHaveBeenCalled()
    expect(byTestId("g1e-chat-side-panel").closest("[hidden]")).not.toBeNull()
    expect(byTestId("chat-send").textContent).toContain("Send to assistant")
    expect(host.querySelector('[data-testid="g1e-chat-tab-fixes"]')).toBeNull()
  })

  it("selects the example for editing without sending and keeps the composer through the first turn", async () => {
    const stream = vi.fn(() => () => {})
    await act(async () => root.render(<ChatFace stream={stream} />))
    const input = byTestId("chat-input") as HTMLTextAreaElement
    await act(async () => byTestId("g1e-chat-example").click())
    expect(document.activeElement).toBe(input)
    expect(input.value).toContain("net sales")
    expect(input.selectionStart).toBe(0)
    expect(input.selectionEnd).toBe(input.value.length)
    expect(stream).not.toHaveBeenCalled()
    await type("My own question")
    expect(host.querySelector('[data-testid="g1e-chat-example"]')).toBeNull()
    await act(async () => byTestId("chat-send").click())
    expect(byTestId("chat-input")).toBe(input)
    expect(stream).toHaveBeenCalledExactlyOnceWith(expect.objectContaining({ message: "My own question" }), expect.anything())
    expect(host.querySelector('[data-testid="chat-empty"]')).toBeNull()
  })

  it("doesn't adopt a late restore's draft, run, or history after a fresh send", async () => {
    me.email = "test-reviewer"
    const old = "c".repeat(32)
    localStorage.setItem(chatSessionKey(me.email), old)
    let resolve!: (session: import("@/types").ChatSession) => void
    const read = () => new Promise<import("@/types").ChatSession>((done) => { resolve = done })
    api.readQuestionSetDraft.mockClear()
    api.listGenieOneEvalRuns.mockClear()
    await act(async () => root.render(<ChatFace sessions={{ read }} stream={() => () => {}} />))
    expect(host.textContent).toContain("Opening your chat")
    expect(host.querySelector('[data-testid="chat-empty"]')).toBeNull()
    await type("Start a different test")
    await act(async () => byTestId("chat-send").click())
    await act(async () => resolve({ session_id: old, draft_id: "aa".repeat(16), run_ids: [RUN], history: [{ role: "user", content: "Old question" }] }))
    expect(api.readQuestionSetDraft).not.toHaveBeenCalled()
    expect(api.listGenieOneEvalRuns).not.toHaveBeenCalled()
    expect(host.textContent).not.toContain("Old question")
    expect(host.textContent).not.toContain("Opening your chat")
  })

  it("keeps the new session when the user identity arrives after the first reply", async () => {
    const read = vi.fn()
    const email = "late-test-viewer"
    const fresh = "d".repeat(32)
    localStorage.setItem(chatSessionKey(email), "a".repeat(32))
    const stream: AgentStream = (_, handlers) => {
      handlers.onEvent({ event: "session", data: { session_id: fresh } })
      handlers.onEvent({ event: "done", data: { needs_continuation: false } })
      return () => {}
    }
    const props = { sessions: { read }, stream }
    await act(async () => root.render(<ChatFace {...props} />))
    await type("Fresh question")
    await act(async () => byTestId("chat-send").click())
    me.email = email
    await act(async () => root.render(<ChatFace {...props} />))
    expect(read).not.toHaveBeenCalled()
    expect(localStorage.getItem(chatSessionKey(email))).toBe(fresh)
  })

  it("chat-3ab (lane B19): the composer takes no more than the one question bound", async () => {
    await act(async () => root.render(<ChatFace />))

    expect(byTestId("chat-input").getAttribute("maxlength")).toBe(String(QUESTION_MAX_CHARS))
  })

  it("sends what the user types and shows the reply", async () => {
    let h: AgentStreamHandlers | null = null
    const stream: AgentStream = (_body, handlers) => {
      h = handlers
      return () => {}
    }
    await act(async () => root.render(<ChatFace stream={stream} />))

    await type("What can you do?")
    await act(async () => byTestId("chat-send").click())
    await act(async () => {
      h!.onEvent({ event: "message", data: { content: "I can help you test Genie One.", ui_elements: null } })
      h!.onEvent({ event: "done", data: { needs_continuation: false } })
    })

    const text = byTestId("g1e-chat-column").textContent
    expect(text).toContain("What can you do?")
    expect(text).toContain("I can help you test Genie One.")
  })

  it("by default, a turn goes to the chat route and the draft is read through api.ts", async () => {
    let h: AgentStreamHandlers | null = null
    api.streamGenieOneEvalChatTurn.mockImplementation((_body: unknown, handlers: AgentStreamHandlers) => {
      h = handlers
      return () => {}
    })
    api.readQuestionSetDraft.mockResolvedValue({
      draft_id: "d0".repeat(16), name: "Chat questions", owner: "a", revision: 2, created_at: "", updated_at: "",
      questions: [{ id: "q1", question: "Revenue?", expected_answer: null, expected_facts: [], expected_sources: [] }],
    })
    await act(async () => root.render(<ChatFace />))

    await type("hello")
    await act(async () => byTestId("chat-send").click())
    expect(api.streamGenieOneEvalChatTurn).toHaveBeenCalledWith(
      { message: "hello", session_id: null, notes: [] }, expect.anything())

    await act(async () => h!.onEvent({ event: "draft_changed", data: { draft_id: "d0".repeat(16), revision: 2 } }))
    expect(api.readQuestionSetDraft).toHaveBeenCalledWith("d0".repeat(16))
    expect(host.querySelectorAll('[data-testid="g1e-chat-draft-question"]')).toHaveLength(1)
  })

  it("Save's note reaches the chat route on a turn of its own, once the turn going ends", async () => {
    const turns: { body: unknown; h: AgentStreamHandlers }[] = []
    api.streamGenieOneEvalChatTurn.mockImplementation((body: unknown, handlers: AgentStreamHandlers) => {
      turns.push({ body, h: handlers })
      return () => {}
    })
    api.readQuestionSetDraft.mockResolvedValue({
      draft_id: "d0".repeat(16), name: "Chat questions", owner: "a", revision: 2, created_at: "", updated_at: "",
      questions: [{ id: "q1", question: "Revenue?", expected_answer: null, expected_facts: [], expected_sources: [] }],
    })
    api.saveQuestionSetDraft.mockResolvedValue({ benchmark_id: "draft_x", version: 1, skipped: 0,
      question_set_ref: "main.demo.benchmark_draft_x__b1" })
    await act(async () => root.render(<ChatFace />))
    await type("Add a question")
    await act(async () => byTestId("chat-send").click())
    expect(turns).toHaveLength(1)
    await act(async () => {
      turns[0].h.onEvent({ event: "session", data: { session_id: "c".repeat(32) } })
      turns[0].h.onEvent({ event: "draft_changed", data: { draft_id: "d0".repeat(16), revision: 2 } })
      turns[0].h.onEvent({ event: "done", data: { needs_continuation: false } })
    })

    await act(async () => byTestId("g1e-chat-draft-save").click())

    expect(api.saveQuestionSetDraft).toHaveBeenCalledWith("d0".repeat(16), expect.objectContaining({ revision: 2 }))
    expect(turns).toHaveLength(2)
    expect(turns[1].body).toEqual({ message: "", session_id: "c".repeat(32), notes: [{
      kind: "draft_saved", draft_id: "d0".repeat(16), revision: 2,
      question_set_ref: "main.demo.benchmark_draft_x__b1" }] })
  })

  it("when the agent reads a run's fixes, the panel shows that run", async () => {
    let h: AgentStreamHandlers | null = null
    const stream: AgentStream = (_body, handlers) => {
      h = handlers
      return () => {}
    }
    await act(async () => root.render(<ChatFace stream={stream} />))
    await type("What should I fix?")
    await act(async () => byTestId("chat-send").click())

    await act(async () => h!.onEvent({ event: "tool_call", data: { tool: "run_fixes", args: { run_id: RUN } } }))
    await loaded(() => import("./ChatPanel"))
    await loaded(() => import("@/components/genie-one-eval/v2/fixes/Fixes"))

    const shown = host.querySelector<HTMLElement>('[data-testid="screens-fixes"]')
    expect(shown).not.toBeNull()
    expect(shown!.dataset.run).toBe(RUN)
  })

  it("the chat's draft events reach the draft panel: draft_changed reads it, confirm shows the ask", async () => {
    let h: AgentStreamHandlers | null = null
    const stream: AgentStream = (_body, handlers) => {
      h = handlers
      return () => {}
    }
    const read = vi.fn(async () => ({
      draft_id: "d0".repeat(16), name: "Chat questions", owner: "a", revision: 2, created_at: "", updated_at: "",
      questions: [{ id: "q1", question: "Revenue?", expected_answer: null, expected_facts: [], expected_sources: [] }],
    }))
    const drafts = { read, edit: vi.fn(), save: vi.fn(), startRun: vi.fn() }
    await act(async () => root.render(<ChatFace stream={stream} drafts={drafts} />))
    await type("Add a question")
    await act(async () => byTestId("chat-send").click())

    await act(async () => {
      h!.onEvent({ event: "draft_changed", data: { draft_id: "d0".repeat(16), revision: 2 } })
      h!.onEvent({ event: "tool_call", data: { tool: "propose_facts", args: { question_id: "q1", facts: ["4.2 million"] } } })
      h!.onEvent({ event: "confirm", data: { action: "save", draft_id: "d0".repeat(16), revision: 2, question_set_ref: null } })
    })

    expect(read).toHaveBeenCalledWith("d0".repeat(16))
    expect(host.querySelector('[data-testid="g1e-chat-fact-confirm"]')).not.toBeNull()
    expect(host.querySelector('[data-testid="g1e-chat-draft-asked"]')?.textContent).toContain("saving")
  })

  it("the send button is disabled with nothing typed", async () => {
    await act(async () => root.render(<ChatFace />))

    expect((byTestId("chat-send") as HTMLButtonElement).disabled).toBe(true)
  })

  it("returning to the chat picks up the remembered session: its conversation, its draft and its newest run", async () => {
    me.email = "alice@example.com"
    localStorage.setItem(chatSessionKey("alice@example.com"), "c".repeat(32))
    const read = vi.fn(async () => ({ session_id: "c".repeat(32), draft_id: "d0".repeat(16), run_ids: ["r-old", RUN],
      history: [{ role: "user" as const, content: "Add a question" }, { role: "assistant" as const, content: "Added it." }] }))
    let body: unknown = null
    const stream: AgentStream = (b) => { body = b; return () => {} }
    const drafts = { read: vi.fn(async () => ({ draft_id: "d0".repeat(16), name: "Chat questions", owner: "a", revision: 2,
      created_at: "", updated_at: "", questions: [] })), edit: vi.fn(), save: vi.fn(), startRun: vi.fn() }

    await act(async () => root.render(<ChatFace stream={stream} drafts={drafts} sessions={{ read }} />))

    expect(read).toHaveBeenCalledWith("c".repeat(32))
    expect(byTestId("g1e-chat-column").textContent).toContain("Add a question")
    expect(byTestId("g1e-chat-column").textContent).toContain("Added it.")
    expect(byTestId("chat-announce").textContent).toBe("")
    expect(drafts.read).toHaveBeenCalledWith("d0".repeat(16))
    await type("Run it")
    await act(async () => byTestId("chat-send").click())
    expect(body).toEqual({ message: "Run it", session_id: "c".repeat(32), notes: [] })
  })

  it.each(["unchanged", "dirty", "missing"])("restores a benchmark draft without a session save receipt: %s", async (mode) => {
    me.email = "test-reviewer"
    const session = "c".repeat(32)
    localStorage.setItem(chatSessionKey(me.email), session)
    const row = { draft_id: "d0".repeat(16), name: "Sales", owner: "a", revision: 4, created_at: "", updated_at: "",
      benchmark_id: "sales", base_version: 2,
      questions: [{ id: "q1", question: "Revenue?", origin: "chat" as const, expected_answer: "42", expected_facts: [], expected_sources: [] }] }
    const read = vi.fn(async () => ({ session_id: session, draft_id: row.draft_id, run_ids: [], saved: null, history: [
      { role: "assistant" as const, content: "Try it live.", steps: [{ tool: "offer_try", result: { offered: {
        action: "try_question", draft_id: row.draft_id, question_id: "q1", question: "Revenue?" } } }] },
    ] }))
    const drafts = { read: vi.fn(async () => row), create: vi.fn(), edit: vi.fn(), save: vi.fn(), startRun: vi.fn(),
      drafts: vi.fn(async () => [{ ...row, draft_id: mode === "missing" ? "other" : row.draft_id, revision_saved: mode === "unchanged", question_count: 1 }]),
      versions: vi.fn(async () => [{ benchmark_id: "sales", version: 2, dataset_ref: "dataset2", item_count: 1, created_at: null }]),
      versionItems: vi.fn(async () => [{ question_id: "q1", question: "Revenue?", origin: "chat" }] as never) }
    await act(async () => root.render(<ChatFace drafts={drafts} sessions={{ read }} />))
    expect(drafts.create).not.toHaveBeenCalled()
    expect(drafts.read).toHaveBeenCalledTimes(1)
    expect(host.querySelector('[data-testid="g1e-chat-draft-try-live"]')).toBeNull()
    if (mode === "missing") {
      expect(host.querySelector('[data-testid="g1e-chat-draft-ask-live"]')).toBeNull()
      expect(host.querySelector('[data-testid="g1e-live-ask"]')).toBeNull()
      expect(host.textContent).toContain("Needs attention")
    } else {
      expect(byTestId("g1e-chat-draft-ask-live")).toBeTruthy()
      expect(byTestId("g1e-chat-live-slot").getAttribute("aria-label")).toBe(byTestId("g1e-chat-draft-ask-live").getAttribute("aria-label"))
      const save = byTestId("g1e-chat-draft-save") as HTMLButtonElement
      expect(save.disabled).toBe(mode === "unchanged")
      if (mode === "dirty") expect(save.textContent).toContain("Save as version 3")
    }
  })

  describe.each(["after save", "receipt", "unavailable", "checking", "new question"])("restored offer: %s", (mode) => {
    it.each(["right", "wrong"])("only auto-edits a verified new question on %s", async (grade) => {
      me.email = "test-reviewer"
      const session = crypto.randomUUID().replaceAll("-", "")
      localStorage.setItem(chatSessionKey(me.email), session)
      const row = { draft_id: "d0".repeat(16), name: "Sales", owner: "a", revision: 4, created_at: "", updated_at: "",
        benchmark_id: "sales", base_version: 2, questions: [
          { id: "q1", question: "Revenue?", origin: "chat" as const, expected_answer: null, expected_facts: [], expected_sources: [] },
          { id: "q2", question: "Orders?", origin: "chat" as const, expected_answer: "42", expected_facts: [], expected_sources: [] },
        ] }
      const read = async () => ({ session_id: session, draft_id: row.draft_id, run_ids: [],
        saved: mode === "after save" ? null : { revision: mode === "new question" ? 3 : 4, question_set_ref: "dataset2" },
        history: [{ role: "assistant" as const, content: "Try it live.", steps: [{ tool: "offer_try", result: { offered: {
          action: "try_question", draft_id: row.draft_id, question_id: "q1", question: "Revenue?" } } }] }] })
      const edit = vi.fn(async () => ({ ...row, revision: 5 }))
      const drafts: DraftClient = { read: async () => row, edit, startRun: vi.fn(),
        save: async () => ({ benchmark_id: "sales", version: 3, question_set_ref: "main.demo.benchmark_sales__b3", skipped: 0 }),
        drafts: async () => [{ ...row, revision_saved: false, question_count: 2 }],
        versions: async () => [{ benchmark_id: "sales", version: 2, dataset_ref: "dataset2", item_count: 1, created_at: null }],
        versionItems: async (_, version) => {
          if (mode === "unavailable") throw new Error("unavailable")
          if (mode === "checking") return new Promise<never>(() => {})
          return row.questions.filter((q) => version === 3 || q.id === (mode === "new question" ? "q2" : "q1"))
            .map((q) => ({ ...q, question_id: q.id })) as never
        } }
      const live = fakeLiveAsk(answerScript())
      await act(async () => root.render(<ChatFace live={live} drafts={drafts} sessions={{ read }} stream={() => () => {}} />))
      if (mode === "after save") {
        await act(async () => byTestId("g1e-chat-draft-save").click())
        expect(byTestId("g1e-chat-draft-saved-version").textContent).toContain("version 3")
      }
      vi.useFakeTimers()
      try {
        await act(async () => byTestId("g1e-live-ask").click())
        await act(async () => vi.advanceTimersByTimeAsync(50))
        await act(async () => byTestId(`g1e-live-${grade}`).click())
      } finally {
        vi.useRealTimers()
      }
      expect(live.verdicts).toHaveLength(1)
      expect(edit).toHaveBeenCalledTimes(mode === "new question" ? 1 : 0)
      const canReplace = grade === "right" && (mode === "receipt" || mode === "after save")
      expect(!!host.querySelector('[data-testid="g1e-use-ground-truth"]')).toBe(canReplace)
    })
  })

  it("RW7: by default the session is read back through api.ts, and its saved version shows Saved and Run in the panel", async () => {
    me.email = "alice@example.com"
    localStorage.setItem(chatSessionKey("alice@example.com"), "c".repeat(32))
    api.getGenieOneEvalChatSession.mockResolvedValue({ session_id: "c".repeat(32), draft_id: "d0".repeat(16), run_ids: [],
      history: [{ role: "user", content: "Add a question" }], saved: { revision: 2, question_set_ref: "/v/draft-r2.yaml" } })
    api.readQuestionSetDraft.mockResolvedValue({ draft_id: "d0".repeat(16), name: "Chat questions", owner: "a", revision: 2,
      created_at: "", updated_at: "", benchmark_id: "chat-questions", base_version: 1,
      questions: [{ id: "q1", question: "Revenue?", expected_answer: null, expected_facts: [], expected_sources: [] }] })
    // The version read back is the draft's own benchmark and base version; its items hold 5 graded questions.
    api.listBenchmarkVersionItems.mockResolvedValue(Array.from({ length: 5 }, (_, i) => ({ question_id: `q${i + 1}`, graded_by: "u1" })))
    api.startGenieOneEvalRun.mockResolvedValue({ run_id: "c0ffee00-feed-4ace-8bad-decafbad0009", job_run_id: 11 })
    api.getGenieOneEvalRun.mockRejectedValue(new Error("not read here"))
    api.streamGenieOneEvalChatTurn.mockImplementation(() => () => {})

    await act(async () => root.render(<ChatFace />))
    await act(async () => { await new Promise((r) => setTimeout(r, 0)) })

    expect(api.getGenieOneEvalChatSession).toHaveBeenCalledWith("c".repeat(32))
    expect(host.querySelector('[data-testid="g1e-chat-draft-saved"]')?.textContent).toBe("Saved")
    expect(api.listBenchmarkVersionItems).toHaveBeenCalledWith("chat-questions", 1)
    await act(async () => host.querySelector<HTMLElement>('[data-testid="g1e-chat-draft-rerun"]')!.click())
    expect(api.startGenieOneEvalRun).toHaveBeenCalledWith({ question_set_ref: "/v/draft-r2.yaml" })
  })

  it("request w: a session read back draws its cards again from each reply's steps, its words first", async () => {
    me.email = "alice@example.com"
    localStorage.setItem(chatSessionKey("alice@example.com"), "c".repeat(32))
    const RUN_ID = "c0ffee00-feed-4ace-8bad-decafbad0009"
    api.getGenieOneEvalChatSession.mockResolvedValue({ session_id: "c".repeat(32), draft_id: "d0".repeat(16), run_ids: [], saved: null,
      history: [
        { role: "user", content: "Add a question" },
        { role: "assistant", content: "Added it. Try it live:", steps: [{ tool: "offer_try", result: { offered: {
          action: "try_question", draft_id: "d0".repeat(16), question_id: "q1", question: "Revenue?" } } }] },
        { role: "user", content: "How did it go?" },
        { role: "assistant", content: "", steps: [{ tool: "run_results", result: { run_id: RUN_ID, status: "succeeded",
          questions: [{ question_id: "q1" }] } }] },
      ] })
    api.readQuestionSetDraft.mockResolvedValue({ draft_id: "d0".repeat(16), name: "Chat questions", owner: "a", revision: 2,
      created_at: "", updated_at: "", questions: [{ id: "q1", question: "Revenue?", expected_answer: null, expected_facts: [], expected_sources: [] }] })
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({ questions: [
      { question_id: "q1", question: "Revenue?", kind: "target", outcome: "pass", inconsistent: false, repeats_errored: 0,
        checks: [{ check_id: "rows_match", outcome: "pass" }], repeats: [{ repeat: 1, status: "ok", error_code: null, deep_link: null, citations: [] }] },
      { question_id: "q2", question: "Stores?", kind: "target", outcome: "fail", inconsistent: false, repeats_errored: 0,
        checks: [{ check_id: "rows_match", outcome: "fail" }], repeats: [{ repeat: 1, status: "ok", error_code: null, deep_link: null, citations: [] }] },
    ] } as never, { run_id: RUN_ID, status: "succeeded" }))
    api.getGenieOneEvalRunQuestion.mockResolvedValue({ built: false, detail: "" })
    api.getGenieOneEvalVerdict.mockImplementation(async (ref: string) => ({ ref, verdict: null, assessment_id: null, trace_id: "t" }))
    api.streamGenieOneEvalChatTurn.mockImplementation(() => () => {})

    await act(async () => root.render(<ChatFace />))
    await loaded(() => import("./RunAnswers"))
    const transcript = byTestId("chat-transcript")
    expect(transcript.textContent).toContain("Added it. Try it live:")
    const live = byTestId("g1e-live-answer")
    expect(live.textContent).toContain("Revenue?")
    // The reply's words come before its card, as they did live.
    expect(transcript.textContent!.indexOf("Added it.")).toBeLessThan(transcript.textContent!.indexOf(live.textContent!.slice(0, 20)))
    // The run's answers, for the one question the read was about.
    expect([...host.querySelectorAll<HTMLElement>('[data-testid="g1e-run-answer"]')].map((el) => el.dataset.questionId)).toEqual(["q1"])
  })

  describe("chat-3ak (the human's walk): New chat, and the last one kept", () => {
    const C = "c".repeat(32)
    const held = (questions: unknown[] = []) => ({
      read: vi.fn(async () => ({ draft_id: "d0".repeat(16), name: "Chat questions", owner: "a", revision: 2, created_at: "", updated_at: "", questions })),
      edit: vi.fn(), save: vi.fn(), startRun: vi.fn(),
    })
    const session = () => vi.fn(async (id: string) => ({ session_id: id, draft_id: "d0".repeat(16), run_ids: [], saved: null,
      history: [{ role: "user" as const, content: "What was revenue last quarter?" }, { role: "assistant" as const, content: "Added it." }] }))
    const settle = () => act(async () => { for (let i = 0; i < 5; i++) await new Promise((r) => setTimeout(r, 0)) })

    it("isn't offered on an empty chat", async () => {
      await act(async () => root.render(<ChatFace stream={() => () => {}} sessions={null} />))

      expect(host.querySelector('[data-testid="g1e-chat-new"]')).toBeNull()
    })

    it.each(["recent", "new"])("ignores a superseded restore after switching to %s", async (destination) => {
      me.email = "test-reviewer"
      const b = "b".repeat(32)
      rememberRecentChat(localStorage, me.email, { id: b, title: "Chat B", at: new Date().toISOString() })
      localStorage.setItem(chatSessionKey(me.email), C)
      let finish!: () => void
      const read = (id: string) => new Promise<import("@/types").ChatSession>((resolve) => {
        const done = () => resolve({ session_id: id, draft_id: null, run_ids: id === C ? [RUN] : [],
          history: [{ role: "user", content: id === C ? "Old question" : "Question B" }] })
        if (id === C) finish = done
        else done()
      })
      await act(async () => root.render(<ChatFace sessions={{ read }} />))
      if (destination === "recent") {
        await act(async () => byTestId("g1e-chat-recent").click())
        await act(async () => byTestId("g1e-chat-recent-menu-option").click())
      } else {
        await act(async () => byTestId("g1e-chat-new").click())
      }
      await act(async () => finish())
      expect(localStorage.getItem(chatSessionKey(me.email))).toBe(destination === "recent" ? b : null)
      expect(host.textContent).not.toContain("Old question")
      expect(host.textContent?.includes("Question B")).toBe(destination === "recent")
      expect(host.querySelector('[data-testid="g1e-chat-tab-fixes"]')).toBeNull()
    })

    it("starts a fresh chat; the last one stays under Recent chats, and picking it reads it back", async () => {
      me.email = "alice@example.com"
      localStorage.setItem(chatSessionKey("alice@example.com"), C)
      const read = session()
      await act(async () => root.render(<ChatFace stream={() => () => {}} drafts={held()} sessions={{ read }} />))
      await settle()
      expect(byTestId("chat-transcript").textContent).toContain("What was revenue last quarter?")

      await act(async () => byTestId("g1e-chat-new").click())
      await settle()

      expect(byTestId("chat-empty")).toBeTruthy()  // the first screen, a fresh chat
      expect(localStorage.getItem(chatSessionKey("alice@example.com"))).toBeNull()
      expect(byTestId("g1e-chat-notice").textContent).toBe(NEW_CHAT_TEXT)

      await act(async () => byTestId("g1e-chat-recent").click())
      const option = host.querySelector<HTMLElement>(`[data-testid="g1e-chat-recent-menu-option"][data-choice="${C}"]`)!
      expect(option.textContent).toContain("What was revenue last quarter?")
      await act(async () => option.click())
      await settle()

      expect(read).toHaveBeenLastCalledWith(C)
      expect(byTestId("chat-transcript").textContent).toContain("What was revenue last quarter?")
    })

    it("with unsaved questions in the draft, says in one line that they're kept with the last chat", async () => {
      me.email = "alice@example.com"
      localStorage.setItem(chatSessionKey("alice@example.com"), C)
      const qs = [{ id: "q1", question: "A?", expected_answer: null, expected_facts: [], expected_sources: [] },
        { id: "q2", question: "B?", expected_answer: null, expected_facts: [], expected_sources: [] }]
      await act(async () => root.render(<ChatFace stream={() => () => {}} drafts={held(qs)} sessions={{ read: session() }} />))
      await settle()

      await act(async () => byTestId("g1e-chat-new").click())
      await settle()

      expect(byTestId("g1e-chat-notice").textContent).toBe(newChatUnsavedText(2))
      expect(host.querySelector('[role="dialog"], [role="alertdialog"]')).toBeNull()  // nothing is lost, so no dialog
    })
  })

  it("RW7: a session saved at an older revision says the draft has changed since", async () => {
    me.email = "alice@example.com"
    localStorage.setItem(chatSessionKey("alice@example.com"), "c".repeat(32))
    const read = vi.fn(async () => ({ session_id: "c".repeat(32), draft_id: "d0".repeat(16), run_ids: [], history: [],
      saved: { revision: 1, question_set_ref: "/v/draft-r1.yaml" } }))
    const drafts = { read: vi.fn(async () => ({ draft_id: "d0".repeat(16), name: "Chat questions", owner: "a", revision: 3,
      created_at: "", updated_at: "", questions: [] })), edit: vi.fn(), save: vi.fn(), startRun: vi.fn() }

    await act(async () => root.render(<ChatFace stream={() => () => {}} drafts={drafts} sessions={{ read }} />))

    expect(host.querySelector('[data-testid="g1e-chat-draft-saved"]')?.textContent).toBe("The saved version doesn’t include your latest changes.")
  })

  it("a remembered session that has ended (404) starts a new chat, says so in one line, and is forgotten", async () => {
    me.email = "alice@example.com"
    localStorage.setItem(chatSessionKey("alice@example.com"), "c".repeat(32))
    const read = vi.fn(async () => { throw Object.assign(new Error("Session not found or expired"), { status: 404 }) })

    await act(async () => root.render(<ChatFace stream={() => () => {}} sessions={{ read }} />))

    expect(byTestId("g1e-chat-notice").textContent).toBe(SESSION_ENDED_TEXT)
    expect(localStorage.getItem(chatSessionKey("alice@example.com"))).toBeNull()
  })

  it("a remembered session that can't be read just now starts fresh but is kept for next time", async () => {
    me.email = "alice@example.com"
    localStorage.setItem(chatSessionKey("alice@example.com"), "c".repeat(32))
    const read = vi.fn(async () => { throw Object.assign(new Error("Bad gateway"), { status: 502 }) })

    await act(async () => root.render(<ChatFace stream={() => () => {}} sessions={{ read }} />))

    expect(byTestId("g1e-chat-notice").textContent).toContain("Couldn't reopen your earlier chat")
    expect(localStorage.getItem(chatSessionKey("alice@example.com"))).toBe("c".repeat(32))
  })

  it("retries only the unreadable session, preserving text entered before identity resolved", async () => {
    const id = "b".repeat(32)
    const read = vi.fn().mockRejectedValueOnce(new Error()).mockResolvedValueOnce({
      session_id: id, draft_id: null, run_ids: [], history: [{ role: "assistant", content: "Earlier reply" }],
    })
    const sessions = { read }
    await act(async () => root.render(<ChatFace sessions={sessions} />))
    const input = byTestId("chat-input") as HTMLTextAreaElement
    await type("Still writing")
    me.email = "test-reviewer"
    localStorage.setItem(chatSessionKey(me.email), id)
    await act(async () => root.render(<ChatFace sessions={sessions} />))
    await act(async () => byTestId("g1e-chat-restore-retry").click())
    expect(read.mock.calls).toEqual([[id], [id]])
    expect(byTestId("chat-input")).toBe(input)
    expect(input.value).toBe("Still writing")
    expect(byTestId("chat-pane").textContent).toContain("Earlier reply")
    expect(byTestId("chat-announce").textContent).toBe("")
  })

  it("a new session is remembered for the signed-in user", async () => {
    me.email = "alice@example.com"
    let h: AgentStreamHandlers | null = null
    const stream: AgentStream = (_b, handlers) => { h = handlers; return () => {} }
    await act(async () => root.render(<ChatFace stream={stream} sessions={{ read: vi.fn() }} />))
    await type("hello")
    await act(async () => byTestId("chat-send").click())

    await act(async () => h!.onEvent({ event: "session", data: { session_id: "e".repeat(32) } }))

    expect(localStorage.getItem(chatSessionKey("alice@example.com"))).toBe("e".repeat(32))
  })

  it("with nothing remembered, no session is read", async () => {
    me.email = "alice@example.com"
    const read = vi.fn()

    await act(async () => root.render(<ChatFace stream={() => () => {}} sessions={{ read }} />))

    expect(read).not.toHaveBeenCalled()
    expect(host.querySelector('[data-testid="g1e-chat-notice"]')).toBeNull()
  })

  it("walk-readiness: the empty face (no draft, no runs) and the ended-session notice pass the v2 gate's rules", async () => {
    api.listGenieOneEvalRuns.mockResolvedValue([])
    me.email = "alice@example.com"
    localStorage.setItem(chatSessionKey("alice@example.com"), "c".repeat(32))
    const read = vi.fn(async () => { throw Object.assign(new Error("gone"), { status: 404 }) })

    await act(async () => root.render(<ChatFace stream={() => () => {}} sessions={{ read }} />))

    expect(byTestId("g1e-chat-benchmark-empty")).toBeTruthy()
    expect(host.querySelector('[data-testid="g1e-chat-tab-fixes"]')).toBeNull()  // chat-3aa: no run, no Fixes tab
    expect(findings(screenText(host)).filter((f) => !/^an old answer-key word: .*\bdraft\b/i.test(f))).toEqual([])
  })

  describe("CW4, CW5: the shared chat interface in the Chat face", () => {
    function scripted() {
      const turns: { body: unknown; h: AgentStreamHandlers; abort: ReturnType<typeof vi.fn> }[] = []
      const stream: AgentStream = (body, h) => {
        const abort = vi.fn()
        turns.push({ body, h, abort })
        return abort
      }
      return { turns, stream }
    }

    // chat-3ad: the turn's watchdog runs on a fake clock the test moves itself, never racing the machine's load.
    const onClock = () => vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] })
    const advance = (ms: number) => act(async () => { await vi.advanceTimersByTimeAsync(ms) })

    it("chat-3v: a stream that goes quiet (no event, not even a heartbeat) ends in plain words with Retry, never a stuck spinner", async () => {
      onClock()
      try {
      const { turns, stream } = scripted()
      await act(async () => root.render(<ChatFace stream={stream} stallMs={30} />))
      await type("Check the runs")
      await act(async () => byTestId("chat-send").click())
      await act(async () => turns[0].h.onEvent({ event: "session", data: { session_id: "c".repeat(32) } }))

      await advance(29)
      expect(turns[0].abort).not.toHaveBeenCalled()  // just inside the limit
      // Silence: the watchdog gives the turn up and the hook reconnects; silence again, until its reconnects run out.
      for (let i = 0; i < 6; i++) await advance(40)

      expect(turns[0].abort).toHaveBeenCalled()
      expect(host.querySelector('[data-testid="chat-error"]')).not.toBeNull()
      expect(host.querySelector('[data-testid="chat-retry"]')).not.toBeNull()
      expect((byTestId("chat-input") as HTMLTextAreaElement).disabled).toBe(false)
      } finally { vi.useRealTimers() }
    })

    it("chat-3v: heartbeats keep a long turn alive", async () => {
      onClock()
      try {
      const { turns, stream } = scripted()
      await act(async () => root.render(<ChatFace stream={stream} stallMs={60} />))
      await type("Check the runs")
      await act(async () => byTestId("chat-send").click())
      for (let i = 0; i < 4; i++) {
        await advance(30)
        await act(async () => turns[0].h.onEvent({ event: "heartbeat", data: {} }))
      }

      expect(turns[0].abort).not.toHaveBeenCalled()  // 120 ms in all, but never 60 ms without a heartbeat
      expect(host.querySelector('[data-testid="chat-error"]')).toBeNull()
      await advance(59)
      expect(turns[0].abort).not.toHaveBeenCalled()
      await advance(2)
      expect(turns[0].abort).toHaveBeenCalled()  // the last heartbeat armed the watch afresh, and it fires on time
      } finally { vi.useRealTimers() }
    })

    it("chat-3v: a session that ended mid-chat (404) says so, and Retry goes on in a new session that keeps the draft", async () => {
      const DRAFT = "d0".repeat(16)
      const { turns, stream } = scripted()
      api.readQuestionSetDraft.mockResolvedValue({ draft_id: DRAFT, name: "Chat questions", owner: "a", revision: 2, created_at: "", updated_at: "", questions: [] })
      await act(async () => root.render(<ChatFace stream={stream} />))
      await type("Add a question")
      await act(async () => byTestId("chat-send").click())
      await act(async () => {
        turns[0].h.onEvent({ event: "session", data: { session_id: "c".repeat(32) } })
        turns[0].h.onEvent({ event: "draft_changed", data: { draft_id: DRAFT, revision: 2 } })
        turns[0].h.onEvent({ event: "done", data: { needs_continuation: false } })
      })
      await type("And another")
      await act(async () => byTestId("chat-send").click())
      expect((turns[1].body as { session_id?: string }).session_id).toBe("c".repeat(32))

      await act(async () => turns[1].h.onDrop({ status: 404, message: "Session not found or expired" } as never))

      expect(byTestId("g1e-chat-notice").textContent?.length).toBeGreaterThan(0)
      expect(byTestId("chat-error").textContent).not.toContain("Session not found")
      await act(async () => byTestId("chat-retry").click())
      const retried = turns[2].body as { session_id?: string | null; message: string; notes?: { kind: string; draft_id?: string }[] }
      expect(retried.session_id ?? null).toBeNull()  // a new session, not the ended one
      expect(retried.message).toBe("And another")
      expect(retried.notes).toContainEqual(expect.objectContaining({ kind: "draft_opened", draft_id: DRAFT }))
    })

    it("chat-3s: the first screen offers the three ways in, each one press, and sends nothing itself", async () => {
      const { turns, stream } = scripted()
      const drafts = { read: vi.fn(), edit: vi.fn(), save: vi.fn(), startRun: vi.fn(), benchmarks: vi.fn(async () => []),
        create: vi.fn(), importCsv: vi.fn() }
      await act(async () => root.render(<ChatFace stream={stream} drafts={drafts as never} />))
      await act(async () => { await new Promise((r) => setTimeout(r, 0)) })

      expect(drafts.benchmarks).not.toHaveBeenCalled()
      expect(byTestId("chat-input")).toBeTruthy()
      // A CSV: its file picker opens.
      const picker = vi.spyOn(byTestId("g1e-chat-csv-input") as HTMLInputElement, "click").mockImplementation(() => {})
      await act(async () => byTestId("g1e-chat-way-csv").click())
      expect(picker).toHaveBeenCalledTimes(1)
      // A benchmark: chat-3aa, the panel's benchmark picker opens, its search taking the focus.
      await act(async () => byTestId("g1e-chat-way-benchmark").click())
      expect(drafts.benchmarks).toHaveBeenCalledTimes(1)
      expect(document.activeElement).toBe(byTestId("g1e-chat-benchmark-picker-search"))
      expect(turns).toHaveLength(0)
    })

    it("uses one workspace across sizes, and Escape dismisses the picker before the sheet", async () => {
      const drafts = { read: vi.fn(), edit: vi.fn(), save: vi.fn(), startRun: vi.fn(), benchmarks: vi.fn(async () => []), create: vi.fn() }
      await act(async () => root.render(<ChatFace drafts={drafts} />))
      const face = byTestId("g1e-chat-face")
      const input = byTestId("chat-input") as HTMLTextAreaElement
      await type("Unsent question")
      const trigger = byTestId("g1e-chat-way-benchmark")
      trigger.focus()
      await act(async () => trigger.click())
      const sheet = byTestId("g1e-chat-workspace")
      const search = byTestId("g1e-chat-benchmark-picker-search")
      expect(sheet.getAttribute("aria-modal")).toBe("true")
      expect(byTestId("g1e-chat-column").hasAttribute("inert")).toBe(true)
      const resize = async (width: number) => {
        vi.spyOn(face, "getBoundingClientRect").mockReturnValue({ width, top: 0 } as DOMRect)
        await act(async () => { window.dispatchEvent(new Event("resize")) })
      }
      await resize(1100)
      expect(sheet.getAttribute("role")).toBe("region")
      expect(byTestId("g1e-chat-column").hasAttribute("inert")).toBe(false)
      await resize(320)
      expect(document.activeElement).toBe(search)
      expect(drafts.benchmarks).toHaveBeenCalledTimes(1)
      const escape = async () => act(async () => {
        document.activeElement?.dispatchEvent(new KeyboardEvent("keydown", { key: "Escape", bubbles: true, cancelable: true }))
      })
      await escape()
      expect(sheet.closest("[hidden]")).toBeNull()
      await escape()
      expect(sheet.closest("[hidden]")).not.toBeNull()
      expect(document.activeElement).toBe(trigger)
      expect(byTestId("chat-input")).toBe(input)
      expect(input.value).toBe("Unsent question")
    })

    it("chat-3s: with no CSV import or no benchmarks to pick, those ways aren't offered", async () => {
      const drafts = { read: vi.fn(), edit: vi.fn(), save: vi.fn(), startRun: vi.fn() }
      await act(async () => root.render(<ChatFace stream={scripted().stream} drafts={drafts as never} />))

      expect(byTestId("chat-input")).toBeTruthy()
      expect(host.querySelector('[data-testid="g1e-chat-way-csv"]')).toBeNull()
      expect(host.querySelector('[data-testid="g1e-chat-way-benchmark"]')).toBeNull()
    })

    it("chat-3s: a screen reader hears a reply once it's whole, never while it streams", async () => {
      const { turns, stream } = scripted()
      await act(async () => root.render(<ChatFace stream={stream} />))
      await type("Check the runs")
      await act(async () => byTestId("chat-send").click())

      expect(byTestId("chat-pane").getAttribute("aria-live")).toBe("off")
      await act(async () => turns[0].h.onEvent({ event: "message_delta", data: { content: "Two runs fin" } }))
      expect(byTestId("chat-announce").textContent).toBe("")
      await act(async () => {
        turns[0].h.onEvent({ event: "message", data: { content: "Two runs finished today." } })
        turns[0].h.onEvent({ event: "done", data: { needs_continuation: false } })
      })
      expect(byTestId("chat-announce").textContent).toBe("Two runs finished today.")
    })

    it("a round of tool steps is one quiet line in words, never 'Done a step'", async () => {
      const { turns, stream } = scripted()
      await act(async () => root.render(<ChatFace stream={stream} />))
      await type("What should I fix?")
      await act(async () => byTestId("chat-send").click())

      await act(async () => {
        turns[0].h.onEvent({ event: "tool_call", data: { tool: "list_runs", args: {} } })
        turns[0].h.onEvent({ event: "tool_result", data: { tool: "list_runs", result: { runs: [{}, {}] } } })
        turns[0].h.onEvent({ event: "tool_call", data: { tool: "run_fixes", args: { run_id: RUN } } })
        turns[0].h.onEvent({ event: "tool_result", data: { tool: "run_fixes", result: { owners: [{ levers: [{ fixes: [{}, {}, {}] }] }] } } })
        turns[0].h.onEvent({ event: "message", data: { content: "Fix the revenue comment first." } })
        turns[0].h.onEvent({ event: "done", data: { needs_continuation: false } })
      })

      // Each tool call as Create shows it, named in words with what it found; never the narration twice.
      const steps = [...host.querySelectorAll<HTMLElement>('[data-testid="chat-tool-step"]')]
      expect(steps.map((s) => s.querySelector("button")?.textContent)).toEqual(["Read the runs· 2 runs", "Read the fixes· 3 fixes"])
      expect(byTestId("g1e-chat-column").textContent).not.toContain("Done a step")
      expect(byTestId("g1e-chat-column").textContent).not.toContain("run_fixes")
      expect(byTestId("chat-assistant-message").textContent).toContain("Fix the revenue comment first.")
    })

    it("Stop ends the turn the agent is writing, and Send comes back", async () => {
      const { turns, stream } = scripted()
      await act(async () => root.render(<ChatFace stream={stream} />))
      await type("Check the runs")
      await act(async () => byTestId("chat-send").click())

      await act(async () => byTestId("chat-stop").click())

      expect(turns[0].abort).toHaveBeenCalled()
      expect(host.querySelector('[data-testid="chat-stop"]')).toBeNull()
      expect(host.querySelector('[data-testid="chat-send"]')).not.toBeNull()
    })

    it("CW6: the agent's choices show as chips once its turn ends; one sends its words, and free text still works", async () => {
      const { turns, stream } = scripted()
      await act(async () => root.render(<ChatFace stream={stream} />))
      await type("Add a question about store openings")
      await act(async () => byTestId("chat-send").click())
      await act(async () => {
        turns[0].h.onEvent({ event: "message", data: { content: "Which assets should answer it?" } })
        turns[0].h.onEvent({ event: "tool_call", data: { tool: "offer_choices", args: { options: ["sales.stores", "I don't know"] } } })
        turns[0].h.onEvent({ event: "tool_result", data: { tool: "offer_choices", result: { offered: ["sales.stores", "I don't know"] } } })
      })
      expect(host.querySelector('[data-testid="chat-suggestions"]')).toBeNull() // not while the turn is going

      await act(async () => turns[0].h.onEvent({ event: "done", data: { needs_continuation: false } }))

      expect(host.querySelector('[data-testid="chat-suggestions"]')?.getAttribute("aria-label")).toBe("Suggested answers")
      expect(host.querySelector('[data-testid="chat-tool-step"]')).toBeNull()  // the choices are the chips, not a step
      const chips = [...host.querySelectorAll<HTMLElement>('[data-testid="chat-suggestion"]')]
      expect(chips.map((c) => c.textContent)).toEqual(["sales.stores", "I don't know"])
      expect((byTestId("chat-input") as HTMLTextAreaElement).disabled).toBe(false)

      await type("My next question")
      await act(async () => chips[0].click())
      expect((byTestId("chat-input") as HTMLTextAreaElement).value).toBe("My next question")

      expect((turns[1].body as { message: string }).message).toBe("sales.stores")
      expect(host.querySelector('[data-testid="chat-suggestions"]')).toBeNull()

      // The answer's turn offers nothing: the earlier choices don't come back.
      await act(async () => {
        turns[1].h.onEvent({ event: "message", data: { content: "Added it with sales.stores as its source." } })
        turns[1].h.onEvent({ event: "done", data: { needs_continuation: false } })
      })
      expect(host.querySelector('[data-testid="chat-suggestions"]')).toBeNull()
    })

    it("keeps a repeated question in the reply once and offers prominent, single-send next steps", async () => {
      const { turns, stream } = scripted()
      await act(async () => root.render(<ChatFace stream={stream} />))
      await type("Check the flight count")
      await act(async () => byTestId("chat-send").click())
      const question = "What next?"
      const offered = ["Add expected facts", "Add another question"]
      await act(async () => {
        const emit = turns[0].h.onEvent
        emit({ event: "message", data: { content: "I added the question." } })
        emit({ event: "tool_call", data: { tool: "offer_choices", args: { question, options: offered } } })
        emit({ event: "tool_result", data: { tool: "offer_choices", result: { question, offered } } })
        emit({ event: "message", data: { content: question } })
        emit({ event: "done", data: { needs_continuation: false } })
      })
      expect(host.querySelectorAll('[data-testid="chat-assistant-message"]')).toHaveLength(1)
      expect(byTestId("chat-assistant-message").textContent).toContain(question)
      expect(host.querySelector('[data-testid="g1e-chat-choices-question"]')).toBeNull()
      expect(byTestId("chat-suggestions").getAttribute("aria-label")).toBe(question)
      const actions = [...host.querySelectorAll<HTMLButtonElement>('button[data-testid="chat-suggestion"]')]
      expect(actions.map((action) => action.textContent)).toEqual(offered)
      expect(actions.every((action) => action.querySelector('svg[aria-hidden="true"]'))).toBe(true)
      expect(actions[1].getAttribute("aria-label")).toBe("Send to assistant: Add another question")
      await act(async () => actions[1].click())
      expect(turns).toHaveLength(2)
      expect(turns[1].body).toMatchObject({ message: offered[1] })
    })

    it("keeps the choice prompt in reach while reading earlier text and removes the duplicate on jump", async () => {
      const { turns, stream } = scripted()
      await act(async () => root.render(<ChatFace stream={stream} />))
      await type("Check flight performance")
      await act(async () => byTestId("chat-send").click())
      const question = "Which year should I use?"
      await act(async () => {
        const emit = turns[0].h.onEvent
        emit({ event: "message", data: { content: question } })
        emit({ event: "tool_result", data: { tool: "offer_choices", result: { question, offered: ["2024", "2025"] } } })
        emit({ event: "done", data: { needs_continuation: false } })
      })

      const pane = byTestId("chat-pane")
      const prompt = () => host.querySelector('[data-testid="g1e-chat-choices-question"]')
      const choice = byTestId("chat-suggestion")
      Object.defineProperties(pane, { scrollHeight: { value: 900 }, clientHeight: { value: 300 } })
      expect(prompt()).toBeNull()
      for (const top of [580, 552, 551, 100]) {
        pane.scrollTop = top
        await act(async () => pane.dispatchEvent(new Event("scroll")))
        expect(prompt()?.textContent).toBe(question)
        expect(pane.contains(prompt())).toBe(false)
        // A clipped last line must not auto-follow back to the bottom as the new prompt resizes the log.
        // The choices require the last line, even when the 48px Jump threshold isn't crossed.
        if (600 - top > 48) expect(byTestId("chat-jump").textContent).toBe("Jump to latest")
        else expect(host.querySelector('[data-testid="chat-jump"]')).toBeNull()
        expect(pane.scrollTop).toBe(top)
        expect(byTestId("chat-suggestion")).toBe(choice)
      }
      await act(async () => byTestId("chat-jump").click())
      expect(prompt()).toBeNull()
      expect(byTestId("chat-assistant-message").textContent).toContain(question)
      expect(byTestId("chat-suggestion")).toBe(choice)
    })

    it("reserves a bounded scroll area for suggestions even when the keyboard takes up space", async () => {
      const { turns, stream } = scripted()
      await act(async () => root.render(<ChatFace stream={stream} />))
      await type("What else can I check?")
      await act(async () => byTestId("chat-send").click())
      await act(async () => {
        const emit = turns[0].h.onEvent
        emit({ event: "tool_result", data: { tool: "offer_choices", result: { offered: ["Add expected facts", "Add another question"] } } })
        emit({ event: "done", data: { needs_continuation: false } })
      })
      const tray = byTestId("chat-suggestions").parentElement!
      expect(tray.classList.contains("shrink-0")).toBe(true)
      expect(tray.className).toContain("max-h-")
      expect(tray.className).toContain("overflow-y-auto")
    })

    it("keeps the choice prompt when only the end of a different question matches", async () => {
      const { turns, stream } = scripted()
      await act(async () => root.render(<ChatFace stream={stream} />))
      await type("Which area should I use?")
      await act(async () => byTestId("chat-send").click())
      await act(async () => {
        const emit = turns[0].h.onEvent
        emit({ event: "message", data: { content: "Did you mean Northwest?" } })
        emit({ event: "tool_result", data: { tool: "offer_choices", result: { question: "west?", offered: ["West", "Northwest"] } } })
        emit({ event: "done", data: { needs_continuation: false } })
      })
      expect(byTestId("g1e-chat-choices-question").textContent).toBe("west?")
    })

    it("chat-3n: the choices' one line, saying what the user is choosing, shows above them and names them", async () => {
      const { turns, stream } = scripted()
      await act(async () => root.render(<ChatFace stream={stream} />))
      await type("Add a question about store openings")
      await act(async () => byTestId("chat-send").click())
      const question = "Which Genie Agent should answer this? I found 3."
      await act(async () => {
        turns[0].h.onEvent({ event: "tool_result", data: { tool: "offer_choices", result: { question, offered: ["Sales agent", "I don't know"] } } })
        turns[0].h.onEvent({ event: "done", data: { needs_continuation: false } })
      })

      expect(byTestId("g1e-chat-choices-question").textContent).toBe(question)
      expect(byTestId("chat-suggestions").getAttribute("aria-label")).toBe(question)
      await act(async () => host.querySelector<HTMLElement>('[data-testid="chat-suggestion"]')!.click())
      expect(host.querySelector('[data-testid="g1e-chat-choices-question"]')).toBeNull()
    })

    it("a refused offer shows no chips", async () => {
      const { turns, stream } = scripted()
      await act(async () => root.render(<ChatFace stream={stream} />))
      await type("hi")
      await act(async () => byTestId("chat-send").click())

      await act(async () => {
        turns[0].h.onEvent({ event: "tool_result", data: { tool: "offer_choices", result: { error: "too_few_choices", message: "x" } } })
        turns[0].h.onEvent({ event: "done", data: { needs_continuation: false } })
      })

      expect(host.querySelector('[data-testid="chat-suggestions"]')).toBeNull()
    })

    it("Retry on a failed turn sends the last message again", async () => {
      const { turns, stream } = scripted()
      await act(async () => root.render(<ChatFace stream={stream} />))
      await type("Check the runs")
      await act(async () => byTestId("chat-send").click())
      await act(async () => {
        turns[0].h.onEvent({ event: "error", data: { message: "The model endpoint refused the request." } })
        turns[0].h.onEvent({ event: "done", data: { needs_continuation: false } })
      })

      await act(async () => byTestId("chat-retry").click())

      expect((turns[1].body as { message: string }).message).toBe("Check the runs")
      expect(host.querySelector('[data-testid="chat-error"]')).toBeNull()
    })

    it.each([
      ["an error event", (h: AgentStreamHandlers) => {
        h.onEvent({ event: "error", data: { message: "Error code: 400 - {'error': {'type': 'invalid_request_error'}}" } })
        h.onEvent({ event: "done", data: { needs_continuation: false } })
      }],
      ["a refusal", (h: AgentStreamHandlers) => h.onDrop({ status: 500, message: "The call failed: RuntimeError" })],
      ["a dropped stream", (h: AgentStreamHandlers) => h.onDrop()],
    ])("chat-3r: %s shows plain words, never a raised class or payload, and Retry", async (_name, fail) => {
      const { turns, stream } = scripted()
      await act(async () => root.render(<ChatFace stream={stream} />))
      await type("Check the runs")
      await act(async () => byTestId("chat-send").click())
      await act(async () => fail(turns[0].h))

      const line = byTestId("chat-error").textContent ?? ""
      expect(line).not.toMatch(/Error code|RuntimeError|\{|invalid_request_error/)
      expect(line.length).toBeGreaterThan(0)
      expect(host.querySelector('[data-testid="chat-retry"]')).not.toBeNull()
    })
  })

  it("CW1: the stream scrolls in its own pane, the composer stays outside it, and a reader who scrolled up can jump back", async () => {
    let h: AgentStreamHandlers | null = null
    const stream: AgentStream = (_b, handlers) => { h = handlers; return () => {} }
    await act(async () => root.render(<ChatFace stream={stream} />))
    await type("hello")
    await act(async () => byTestId("chat-send").click())
    const log = byTestId("chat-pane")

    expect(log.getAttribute("role")).toBe("log")
    expect(log.getAttribute("aria-label")).toBe("Conversation")
    expect(log.className).toContain("overflow-y-auto")
    expect(log.contains(byTestId("chat-input"))).toBe(false)
    expect(byTestId("g1e-chat-face").style.getPropertyValue("--chat-height")).toBe(`${window.innerHeight - 16}px`)
    expect(byTestId("g1e-chat-column").className).toContain("h-full")

    Object.defineProperty(log, "scrollHeight", { configurable: true, get: () => 2000 })
    Object.defineProperty(log, "clientHeight", { configurable: true, get: () => 500 })
    log.scrollTop = 0
    await act(async () => log.dispatchEvent(new Event("scroll")))
    await act(async () => h!.onEvent({ event: "message", data: { content: "Hi." } }))

    expect(log.scrollTop).toBe(0)
    expect(host.querySelector('[data-testid="chat-jump"]')?.textContent).toBe("Jump to latest")
    await act(async () => byTestId("chat-jump").click())
    expect(log.scrollTop).toBe(log.scrollHeight - log.clientHeight)
    expect(host.querySelector('[data-testid="chat-jump"]')).toBeNull()
  })
})

describe("ADR-112 BM3 and request v: a CSV of questions, and a draft the panel opens", () => {
  const D = "d0".repeat(16)
  const opened = { draft_id: D, name: "Chat questions", owner: "a", revision: 1, questions: [], created_at: "", updated_at: "", benchmark_id: null }
  const withRows: DraftCsvResult = { ...opened, revision: 2, questions: [{ id: "q1", question: "Revenue?", expected_answer: null, expected_facts: [], expected_sources: [] }],
    rows: [{ row: 2, status: "added", question_id: "q1", reason: null }, { row: 3, status: "refused", question_id: null, reason: "question is empty" }] }
  let turns: { body: { notes: unknown[] } }[]
  const stream: AgentStream = (body) => { turns.push({ body: body as never }); return () => {} }
  const clientWith = (over: Partial<DraftClient> = {}) => ({
    read: vi.fn(async () => withRows), edit: vi.fn(), save: vi.fn(), startRun: vi.fn(),
    benchmarks: vi.fn(async () => []), create: vi.fn(async () => opened), importCsv: vi.fn(async () => withRows), ...over,
  })
  beforeEach(() => { turns = [] })

  async function pickFile(name = "questions.csv") {
    const input = host.querySelector<HTMLInputElement>('[data-testid="g1e-chat-csv-input"]')!
    const file = new File(["question\nRevenue?\n\n"], name, { type: "text/csv" })
    Object.defineProperty(input, "files", { configurable: true, value: [file] })
    await act(async () => { input.dispatchEvent(new Event("change", { bubbles: true })) })
    await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
    return file
  }

  it("keeps one visible import announcement when the first trigger moves into the composer", async () => {
    let open!: () => void
    let finish!: () => void
    const c = clientWith({
      create: () => new Promise((resolve) => { open = () => resolve(opened) }),
      importCsv: () => new Promise((resolve) => { finish = () => resolve(withRows) }),
    })
    await act(async () => root.render(<ChatFace stream={stream} drafts={c as never} />))
    const progress = () => [...host.querySelectorAll('[role="status"]')].filter((s) => s.textContent?.includes("Adding questions…"))
    await pickFile()
    expect(progress()).toHaveLength(1)
    expect(progress()[0].closest(".sr-only,[hidden],[aria-busy=true]")).toBeNull()
    const status = progress()[0]
    expect(byTestId("g1e-chat-way-csv").getAttribute("aria-busy")).toBe("true")
    await act(async () => open())
    expect(host.querySelector('[data-testid="g1e-chat-way-csv"]')).toBeNull()
    expect(byTestId("g1e-chat-csv").getAttribute("aria-busy")).toBe("true")
    expect(progress()).toHaveLength(1)
    expect(progress()[0]).toBe(status)
    expect((byTestId("g1e-chat-draft-save") as HTMLButtonElement).disabled).toBe(true)
    expect(host.textContent).not.toContain("Saving benchmark…")
    await act(async () => finish())
    expect(progress()).toHaveLength(0)
    expect(byTestId("g1e-chat-csv-report").textContent).toMatch(/only.*refused/i)
    expect(c.save).not.toHaveBeenCalled()
  })

  it("with no draft yet, the file opens one, adds its rows at its revision, reports each row, and tells the chat", async () => {
    const c = clientWith()
    await act(async () => root.render(<ChatFace stream={stream} drafts={c as never} />))

    const file = await pickFile()

    expect(c.create).toHaveBeenCalledWith("Chat questions", null)
    expect(c.importCsv).toHaveBeenCalledWith(D, 1, file)
    const report = byTestId("g1e-chat-csv-report")
    expect(report.getAttribute("data-added")).toBe("1")
    expect(report.querySelector('[data-testid="g1e-chat-csv-refused"]')?.textContent).toContain("question is empty")
    expect(turns.at(-1)?.body.notes).toEqual([{ kind: "draft_opened", draft_id: D }])
    expect(host.querySelectorAll('[data-testid="g1e-chat-draft-question"]')).toHaveLength(1)  // the rows, as draft questions
    await act(async () => report.querySelector("button")!.click())
    expect(document.activeElement).toBe(byTestId("g1e-chat-draft-question"))
    expect(byTestId("g1e-chat-draft-question").getAttribute("aria-current")).toBe("true")
    expect(c.importCsv).toHaveBeenCalledTimes(1)
    expect(turns).toHaveLength(1)
  })

  it("doesn't highlight a different CSV question even when the ID and revision were reused", async () => {
    const c = clientWith({ read: async () => ({ ...withRows, questions: [{ ...withRows.questions[0], question: "Cost?" }] }) })
    await act(async () => root.render(<ChatFace stream={stream} drafts={c as never} />))
    await pickFile()
    await act(async () => byTestId("g1e-chat-csv-report").querySelector("button")!.click())
    expect(byTestId("g1e-chat-draft-question").hasAttribute("aria-current")).toBe(false)
    expect(c.importCsv).toHaveBeenCalledTimes(1)
    expect(turns).toHaveLength(1)
  })

  it("a file the route refuses says so in its words, and adds nothing", async () => {
    const c = clientWith({ importCsv: vi.fn(async () => { throw Object.assign(new Error("The file has no question column."), { status: 422 }) }) })
    await act(async () => root.render(<ChatFace stream={stream} drafts={c as never} />))

    await pickFile()

    const report = byTestId("g1e-chat-csv-report")
    expect(report.getAttribute("role")).toBe("alert")
    expect(report.textContent).toBe("The file has no question column.")
  })

  it("chat-3aa: picking a benchmark in the empty tab's picker opens the draft from it and tells the chat at once", async () => {
    const c = clientWith({ benchmarks: vi.fn(async () => [{ benchmark_id: "finance", name: "Finance questions", owner: "a", source: "authored", scope_id: null, latest_version: 2, created_at: "" }]) })
    await act(async () => root.render(<ChatFace stream={stream} drafts={c as never} />))
    await act(async () => { await new Promise((r) => setTimeout(r, 0)) })

    await act(async () => byTestId("g1e-chat-way-benchmark").click())  // chat-3aj: the chat's own way in
    await act(async () => host.querySelector<HTMLElement>('[data-testid="g1e-chat-benchmark-picker-option"][data-choice="finance"]')!.click())

    expect(c.create).toHaveBeenCalledWith("Chat questions", "finance")
    expect(turns.at(-1)?.body.notes).toEqual([{ kind: "draft_opened", draft_id: D }])
  })
})

describe("MS1: Create's model picker in the chat", () => {
  const models = [
    { name: "model-a", displayName: "Model A", isDefault: true },
    { name: "model-b", displayName: "Model B", isDefault: false },
  ]
  beforeEach(() => { api.getModels.mockResolvedValue(models) })

  it("bounds the model trigger beside Send and Stop while retaining the full model name", async () => {
    const displayName = "Long model name for the compact composer"
    api.getModels.mockResolvedValueOnce([{ ...models[0], displayName }])
    await act(async () => root.render(<ChatFace stream={() => () => {}} />))
    const trigger = byTestId("chat-composer").querySelector<HTMLButtonElement>('[aria-haspopup="listbox"]')!
    await type("Explain")
    for (const action of ["chat-send", "chat-stop"]) {
      expect(trigger.classList.contains("max-w-full")).toBe(true)
      expect(trigger.querySelector(".truncate")?.textContent).toBe(displayName)
      expect(trigger.title).toContain(displayName)
      expect(trigger.getAttribute("aria-label")).toContain(displayName)
      expect(byTestId(action).textContent).toContain("assistant")
      if (action === "chat-send") await act(async () => byTestId(action).click())
    }
  })

  it.each(["empty", "failed"])("distinguishes model loading from %s without exposing an error body", async (mode) => {
    let settle!: () => void
    api.getModels.mockImplementationOnce(() => new Promise((resolve, reject) => {
      settle = () => mode === "empty" ? resolve([]) : reject(new Error("raw upstream detail"))
    }))
    await act(async () => root.render(<ChatFace />))
    const trigger = byTestId("chat-composer").querySelector<HTMLButtonElement>('[aria-haspopup="listbox"]')!
    expect(trigger.textContent).toContain("Loading models")
    await act(async () => settle())
    expect(trigger.textContent).toContain(mode === "empty" ? "No alternative models" : "Models unavailable")
    expect(trigger.textContent).not.toContain("raw upstream detail")
  })

  it("returns Escape focus to the model button without changing the model or sending", async () => {
    const stream = vi.fn(() => () => {})
    await act(async () => root.render(<ChatFace stream={stream} />))
    const opener = byTestId("chat-composer").querySelector<HTMLButtonElement>('[aria-haspopup="listbox"]')!
    await act(async () => opener.click())
    const option = host.querySelector('[role="option"]')!
    expect(document.activeElement).toBe(option)
    await act(async () => { option.dispatchEvent(new KeyboardEvent("keydown", { key: "Escape", bubbles: true })) })
    expect(document.activeElement === opener).toBe(true)
    expect(opener.textContent).toContain("Model A")
    expect(opener.getAttribute("aria-expanded")).toBe("false")
    expect(stream).not.toHaveBeenCalled()
  })

  async function pick(name: string) {
    const opener = host.querySelector<HTMLButtonElement>('[data-testid="chat-composer"] button[aria-haspopup="listbox"]')!
    await act(async () => opener.click())
    const option = [...host.querySelectorAll<HTMLElement>('[role="option"]')].find((o) => o.textContent?.includes(name))!
    await act(async () => option.click())
  }

  it("the chosen model goes with the turn that starts the session, and not with later turns", async () => {
    const turns: { body: Record<string, unknown>; h: AgentStreamHandlers }[] = []
    const stream: AgentStream = (body, h) => { turns.push({ body: body as Record<string, unknown>, h }); return () => {} }
    await act(async () => root.render(<ChatFace stream={stream} />))

    await pick("Model B")
    expect(byTestId("chat-composer").textContent).toContain("Model B")
    await type("hello")
    await act(async () => byTestId("chat-send").click())
    expect(turns[0].body.model).toBe("model-b")

    await act(async () => {
      turns[0].h.onEvent({ event: "session", data: { session_id: "c".repeat(32) } })
      turns[0].h.onEvent({ event: "done", data: { needs_continuation: false } })
    })
    await type("again")
    await act(async () => byTestId("chat-send").click())
    expect(turns[1].body.model).toBeUndefined()
  })

  it("with no choice, no model is sent and the session takes the default", async () => {
    let body: Record<string, unknown> | null = null
    await act(async () => root.render(<ChatFace stream={(b) => { body = b as Record<string, unknown>; return () => {} }} />))

    await type("hello")
    await act(async () => byTestId("chat-send").click())

    expect(body!.model).toBeUndefined()
  })

  it("once the session exists, the picker is fixed: the server keeps the first choice", async () => {
    let h: AgentStreamHandlers | null = null
    await act(async () => root.render(<ChatFace stream={(_b, handlers) => { h = handlers; return () => {} }} />))
    const opener = () => host.querySelector<HTMLButtonElement>('[data-testid="chat-composer"] button[aria-haspopup="listbox"]')!
    expect(opener().disabled).toBe(false)

    await type("hello")
    await act(async () => byTestId("chat-send").click())
    await act(async () => {
      h!.onEvent({ event: "session", data: { session_id: "c".repeat(32) } })
      h!.onEvent({ event: "done", data: { needs_continuation: false } })
    })

    expect(opener().disabled).toBe(true)
  })
})

describe("CH5: an action's button in the agent's message, the panel's own action", () => {
  const DRAFT = "d0".repeat(16)
  const REF = "/Volumes/main/g1e/question_sets/draft-x-r2.yaml"
  const SAVED_REF = "main.demo.benchmark_draft_x__b1"
  const NEW_RUN = "c0ffee00-feed-4ace-8bad-decafbad0009"
  const FIX = "ab".repeat(32)
  const TWIN = "ef".repeat(32)
  let turns: { body: unknown; h: AgentStreamHandlers }[]

  beforeEach(() => {
    turns = []
    for (const fn of Object.values(api)) fn.mockClear()  // each test counts its own calls
    api.streamGenieOneEvalChatTurn.mockImplementation((body: unknown, handlers: AgentStreamHandlers) => {
      turns.push({ body, h: handlers })
      return () => {}
    })
    api.readQuestionSetDraft.mockResolvedValue({
      draft_id: DRAFT, name: "Chat questions", owner: "a", revision: 2, created_at: "", updated_at: "",
      questions: [{ id: "q1", question: "Revenue?", expected_answer: null, expected_facts: [], expected_sources: [] }],
    })
    api.saveQuestionSetDraft.mockResolvedValue({ benchmark_id: "draft_x", version: 1, skipped: 0, question_set_ref: SAVED_REF })
    api.startGenieOneEvalRun.mockResolvedValue({ run_id: NEW_RUN, job_run_id: 12 })
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({}, { run_id: NEW_RUN, status: "queued" }))
    api.getGenieOneEvalRunScorecard.mockResolvedValue({ built: false, detail: "" })
  })

  /** One turn whose agent did these steps, then ended. */
  async function agentDid(...steps: { tool: string; args?: Record<string, unknown>; result: unknown }[]) {
    await type("Go on")
    await act(async () => byTestId("chat-send").click())
    const h = turns.at(-1)!.h
    await act(async () => {
      h.onEvent({ event: "session", data: { session_id: "c".repeat(32) } })
      h.onEvent({ event: "draft_changed", data: { draft_id: DRAFT, revision: 2 } })
      for (const s of steps) {
        h.onEvent({ event: "tool_call", data: { tool: s.tool, args: s.args ?? {} } })
        h.onEvent({ event: "tool_result", data: { tool: s.tool, result: s.result } })
      }
      h.onEvent({ event: "message", data: { content: "Over to you." } })
      h.onEvent({ event: "done", data: { needs_continuation: false } })
    })
    if (steps.some((s) => s.tool === "run_results")) await loaded(() => import("./RunAnswers"))
    if (steps.some((s) => s.tool === "run_fixes")) {
      await loaded(() => import("./ChatPanel"))
      await loaded(() => import("../v2/fixes/Fixes"))
    }
  }
  const cards = () => [...host.querySelectorAll<HTMLElement>('[data-testid="chat-card"]')]
  const notesOf = (n: number) => (turns[n]?.body as { notes: unknown[] } | undefined)?.notes ?? "no such turn"

  it("chat-3ac: a removal the agent asks for is the person's Remove, which calls the draft's edit route; nothing before the press", async () => {
    const drafts = { read: vi.fn(async () => ({ draft_id: DRAFT, name: "Chat questions", owner: "a", revision: 2, created_at: "", updated_at: "",
      questions: [{ id: "q1", question: "Revenue?", expected_answer: null, expected_facts: [], expected_sources: [] }] })),
    edit: vi.fn(async () => ({ draft_id: DRAFT, name: "Chat questions", owner: "a", revision: 3, created_at: "", updated_at: "", questions: [] })),
    save: vi.fn(), startRun: vi.fn() }
    await act(async () => root.render(<ChatFace drafts={drafts} />))
    await agentDid({ tool: "remove_question", result: { confirm: { action: "remove_question", draft_id: DRAFT, question_id: "q1", question: "Revenue?" } } })

    expect(drafts.edit).not.toHaveBeenCalled()
    await act(async () => byTestId("g1e-chat-message-remove").click())

    expect(drafts.edit).toHaveBeenCalledWith(DRAFT, 2, [{ op: "remove", question_id: "q1" }])
    expect(host.querySelector('[data-testid="g1e-chat-message-remove"]')).toBeNull()
    expect(notesOf(1)).toEqual([{ kind: "draft_edited", draft_id: DRAFT, revision: 3 }])  // The chat is told
  })

  it("chat-3ac: many questions the agent asks to add are listed, and the person's Add adds them at the next free ids", async () => {
    const drafts = { read: vi.fn(async () => ({ draft_id: DRAFT, name: "Chat questions", owner: "a", revision: 2, created_at: "", updated_at: "",
      questions: [{ id: "q1", question: "Revenue?", expected_answer: null, expected_facts: [], expected_sources: [] }] })),
    edit: vi.fn(async () => ({ draft_id: DRAFT, name: "Chat questions", owner: "a", revision: 3, created_at: "", updated_at: "", questions: [] })),
    save: vi.fn(), startRun: vi.fn() }
    const asked = [{ question: "A?" }, { question: "B?", expected_answer: "b" }]
    await act(async () => root.render(<ChatFace drafts={drafts} />))
    await agentDid({ tool: "add_questions", result: { confirm: { action: "add_questions", draft_id: DRAFT, questions: asked } } })

    expect(byTestId("g1e-chat-message-add-list").textContent).toContain("B?")
    expect(host.querySelector('[data-testid="g1e-chat-added-line"]')).toBeNull()  // nothing is added before the press
    await act(async () => byTestId("g1e-chat-message-add").click())

    expect(drafts.edit).toHaveBeenCalledWith(DRAFT, 2, [{ op: "add", question_id: "q2", question: "A?" },
      { op: "add", question_id: "q3", question: "B?", expected_answer: "b" }])
    expect(notesOf(1)).toEqual([{ kind: "draft_edited", draft_id: DRAFT, revision: 3 }])
    // This synthetic response omits both IDs. The write answered, but those rows cannot be attributed.
    expect(cards()[0].textContent).not.toContain("Added 2 questions")
    expect(cards()[0].textContent).toContain("Check the current draft")
  })

  it("chat-3ak: a tool refused for no Lakebase shows one plain line with what to do and the Setup opener; the raw result stays folded", async () => {
    const onOpenSetup = vi.fn()
    await act(async () => root.render(<ChatFace onOpenSetup={onOpenSetup} />))
    await agentDid({ tool: "add_questions", args: { questions: [{ question: "Revenue?" }] },
      result: { error: "unavailable", lasting: true, message: "Drafts can't be saved: this install has no Lakebase database." } })

    expect(byTestId("chat-tool-error").textContent).toContain(TOOL_NO_LAKEBASE_TEXT)
    expect(host.querySelector('[data-testid="chat-tool-json"]')).toBeNull()
    await act(async () => byTestId("g1e-chat-tool-open-setup").click())
    expect(onOpenSetup).toHaveBeenCalledTimes(1)
  })

  it("chat-3ak: a refusal the agent explains itself (a stale draft) gets no line of its own", async () => {
    await act(async () => root.render(<ChatFace />))
    await agentDid({ tool: "edit_question", args: { question_id: "q1" }, result: { error: "stale_revision", message: "Read it again." } })

    expect(host.querySelector('[data-testid="chat-tool-error"]')).toBeNull()
  })

  it("ask_to_save puts Save in the message; it saves as the panel's Save does, tells the chat, and the panel says Saved", async () => {
    await act(async () => root.render(<ChatFace />))
    await agentDid({ tool: "ask_to_save", result: { confirm: { action: "save", draft_id: DRAFT, revision: 2, question_set_ref: null } } })

    expect(cards()).toHaveLength(1)
    expect(byTestId("chat-transcript").textContent).not.toContain("Asked you to save")
    await act(async () => byTestId("g1e-chat-message-save").click())

    expect(api.saveQuestionSetDraft).toHaveBeenCalledWith(DRAFT, expect.objectContaining({ revision: 2 }))
    expect(notesOf(1)).toEqual([{ kind: "draft_saved", draft_id: DRAFT, revision: 2, question_set_ref: SAVED_REF }])
    const savedLine = host.querySelector('[data-testid="g1e-chat-draft-saved"]') ?? host.querySelector('[data-testid="g1e-chat-draft-saved-version"]')
    expect(savedLine?.textContent).toContain("Saved")
    expect(cards()[0].textContent).toContain("Saved as version 1 of the benchmark.")
    expect(host.querySelector('[data-testid="g1e-chat-message-save"]')).toBeNull()
    expect(host.querySelector('[data-testid="g1e-chat-draft-run"]')).toBeNull()  // No Run while writing
  })

  it("holds the Save card pending, then keeps its exact confirmed version after another edit", async () => {
    let finish!: () => void
    api.saveQuestionSetDraft.mockImplementationOnce(() => new Promise((resolve) => {
      finish = () => resolve({ benchmark_id: "b", version: 3, question_set_ref: "main.demo.benchmark_b__b3", skipped: 1 })
    }))
    const drafts = { read: api.readQuestionSetDraft, edit: vi.fn(), save: api.saveQuestionSetDraft, startRun: vi.fn() }
    await act(async () => root.render(<ChatFace drafts={drafts} />))
    await agentDid({ tool: "ask_to_save", result: { confirm: { action: "save", draft_id: DRAFT, revision: 2 } } })
    await act(async () => byTestId("g1e-chat-message-save").click())
    expect(cards()[0].textContent).toContain("Saving benchmark")
    expect(cards()[0].textContent).not.toContain("Saved.")
    expect(turns).toHaveLength(1)
    await act(async () => finish())
    expect(cards()[0].textContent).toMatch(/version 3.*1 question was left out/i)
    expect(byTestId("g1e-chat-workspace-toggle").textContent).toContain("Version 3")
    const original = await api.readQuestionSetDraft.mock.results[0].value
    api.readQuestionSetDraft.mockResolvedValueOnce({ ...original, benchmark_id: "b", base_version: 3, revision: 3 })
    await act(async () => turns[1].h.onEvent({ event: "draft_changed", data: { draft_id: DRAFT, revision: 3 } }))
    expect(cards()[0].textContent).toContain("version 3")
    expect(byTestId("g1e-chat-workspace-toggle").textContent).toMatch(/Version 3.*Unsaved edits/)
    expect(drafts.save).toHaveBeenCalledTimes(1)
    expect(drafts.startRun).not.toHaveBeenCalled()
  })

  it("does not call a lost Run reply a refusal or start a second run", async () => {
    api.startGenieOneEvalRun.mockRejectedValueOnce(Object.assign(new Error("not for display"), { status: 408 }))
    await act(async () => root.render(<ChatFace />))
    await agentDid({ tool: "ask_to_run", result: { confirm: { action: "run", draft_id: DRAFT, revision: 2, question_set_ref: REF } } })
    await act(async () => byTestId("g1e-chat-message-run").click())
    expect(cards()[0].textContent).toMatch(/couldn’t confirm.*check.*runs/i)
    expect(cards()[0].textContent).not.toMatch(/not for display|Try again/)
    expect(api.startGenieOneEvalRun).toHaveBeenCalledTimes(1)
    expect(turns).toHaveLength(1)
  })

  it("ask_to_run puts Run in the message; it runs the version the agent named, tells the chat, and the panel follows the run", async () => {
    await act(async () => root.render(<ChatFace />))
    await agentDid({ tool: "ask_to_run", result: { confirm: { action: "run", draft_id: DRAFT, revision: 2, question_set_ref: REF } } })

    await act(async () => byTestId("g1e-chat-message-run").click())

    expect(api.startGenieOneEvalRun).toHaveBeenCalledWith({ question_set_ref: REF })
    expect(notesOf(1)).toEqual([{ kind: "run_started", run_id: NEW_RUN }])
    expect(api.getGenieOneEvalRun).toHaveBeenCalledWith(NEW_RUN)
    expect(cards()[0].textContent).toContain("Run started")
    expect(host.querySelector('[data-testid="g1e-chat-message-run"]')).toBeNull()
  })

  it("a refused Run says why in the message, in the panel's words, and keeps the button", async () => {
    api.startGenieOneEvalRun.mockRejectedValue(Object.assign(new Error("no"), { status: 409 }))
    await act(async () => root.render(<ChatFace />))
    await agentDid({ tool: "ask_to_run", result: { confirm: { action: "run", draft_id: DRAFT, revision: 2, question_set_ref: REF } } })

    await act(async () => byTestId("g1e-chat-message-run").click())

    expect(cards()[0].querySelector('[role="alert"]')?.textContent).toBe("The run couldn't start. Try again, or start it from Benchmarks.")
    expect(byTestId("g1e-chat-message-run")).toBeTruthy()
    expect(turns).toHaveLength(1)
  })

  it("Open in Screens in the message opens that run with Screens' opener", async () => {
    const onOpenRun = vi.fn()
    await act(async () => root.render(<ChatFace onOpenRun={onOpenRun} />))
    await agentDid({ tool: "offer_action", args: { action: "open_run", run_id: RUN }, result: { offered: { action: "open_run", run_id: RUN } } })

    expect(cards()[0].textContent).toContain("finance")
    await act(async () => byTestId("g1e-chat-message-open-run").click())

    expect(onOpenRun).toHaveBeenCalledWith(RUN)
  })

  it("Mark applied in the message marks every member of the fix's card, tells the chat each, and the panel's list reads again", async () => {
    const rec = recommendation({ recommendation_id: FIX, run_id: RUN, lever: "comment", fix_state: "proposed" })
    const twin = { ...rec, recommendation_id: TWIN }
    api.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: true, data: {
      run_id: RUN, status: "succeeded", ready: true, agent_names: {},
      groups: [{ owner_role: rec.owner_role, owner_ref: rec.owner_ref, levers: [{ lever: "comment", recommendations: [rec, twin] }] }],
    } })
    api.markGenieOneEvalRecommendationApplied.mockImplementation(async (id: string) => ({ ...rec, recommendation_id: id, fix_state: "applied" }))
    await act(async () => root.render(<ChatFace />))
    await agentDid({ tool: "run_fixes", args: { run_id: RUN }, result: {} },
      { tool: "offer_action", args: { action: "mark_applied", run_id: RUN, fix_id: FIX }, result: { offered: { action: "mark_applied", run_id: RUN, fix_id: FIX } } })
    const before = byTestId("screens-fixes").getAttribute("data-mount")
    const reads = api.listGenieOneEvalRunRecommendations.mock.calls.length

    await act(async () => byTestId("g1e-chat-message-mark-applied").click())

    expect(api.markGenieOneEvalRecommendationApplied.mock.calls.map((c) => c[0])).toEqual([FIX, TWIN])
    expect(api.listGenieOneEvalRunRecommendations.mock.calls.length).toBeGreaterThan(reads)  // the fix's button reads its state again
    expect(cards()[0].textContent).toContain("Marked applied.")
    expect(byTestId("screens-fixes").getAttribute("data-mount")).not.toBe(before)
    // C3W2: the note starts the agent's turn by itself; the second waits for that turn to end, then starts its own.
    expect(notesOf(1)).toEqual([{ kind: "fix_marked_applied", recommendation_id: FIX }])
    await act(async () => turns[1].h.onEvent({ event: "done", data: { needs_continuation: false } }))
    expect(notesOf(2)).toEqual([{ kind: "fix_marked_applied", recommendation_id: TWIN }])
  })

  it("Retest now in the message opens Screens' Retest dialog; starting it tells the chat the run", async () => {
    const rec = recommendation({ recommendation_id: FIX, run_id: RUN, lever: "comment", fix_state: "applied",
      applied: { applied_by: "Reviewer", applied_at: "2026-11-01T10:00:00Z", before_run_id: RUN } })
    api.planGenieOneEvalRetest.mockResolvedValue({
      recommendation_ids: [FIX], question_ids: rec.expected_effect.question_ids, before_run_id: RUN, must_never_break_run_id: null,
      control: { count: 4 }, held_out: { count: 0 }, decisive: { fix: 1, control: 4 },
      can_verdict: false, verdict_reason: "fix_below_min_read", reachable: [],
    })
    api.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: true, data: {
      run_id: RUN, status: "succeeded", ready: true, agent_names: {},
      groups: [{ owner_role: rec.owner_role, owner_ref: rec.owner_ref, levers: [{ lever: "comment", recommendations: [rec] }] }],
    } })
    api.retestGenieOneEvalRecommendation.mockResolvedValue({ run_id: NEW_RUN })
    await act(async () => root.render(<ChatFace />))
    await agentDid({ tool: "offer_action", args: { action: "retest", run_id: RUN, fix_id: FIX }, result: { offered: { action: "retest", run_id: RUN, fix_id: FIX } } })

    await act(async () => byTestId("g1e-chat-message-retest").click())
    await loaded(() => import("@/components/genie-one-eval/v2/fixes/RetestDialog"))
    expect(byTestId("g1e-retest-dialog")).toBeTruthy()
    await act(async () => byTestId("g1e-retest-start").click())

    expect(api.retestGenieOneEvalRecommendation).toHaveBeenCalledWith(FIX)
    expect(cards()[0].textContent).toContain("Retest started")
    expect(host.querySelector('[data-testid="g1e-retest-dialog"]')).toBeNull()
    expect(notesOf(1)).toEqual([{ kind: "retest_started", run_id: NEW_RUN }])  // C3W2: at once, a turn of its own
  })

  it("a fix that moved on since the agent offered its button offers none, and says where it is", async () => {
    const rec = recommendation({ recommendation_id: FIX, run_id: RUN, lever: "comment", fix_state: "applied" })
    api.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: true, data: {
      run_id: RUN, status: "succeeded", ready: true, agent_names: {},
      groups: [{ owner_role: rec.owner_role, owner_ref: rec.owner_ref, levers: [{ lever: "comment", recommendations: [rec] }] }],
    } })
    await act(async () => root.render(<ChatFace />))
    await agentDid({ tool: "offer_action", result: { offered: { action: "mark_applied", run_id: RUN, fix_id: FIX } } })

    expect(host.querySelector('[data-testid="g1e-chat-message-mark-applied"]')).toBeNull()
    expect(cards()[0].textContent).toContain("Marked applied.")
  })

  describe("chat-3ag (the human's walk): one live card, in the conversation", () => {
    const twoQuestions = () => ({
      read: vi.fn(async () => ({ draft_id: DRAFT, name: "Chat questions", owner: "a", revision: 2, created_at: "", updated_at: "", questions: [
        { id: "q1", question: "Revenue?", expected_answer: null, expected_facts: [], expected_sources: [] },
        { id: "q2", question: "Stores opened?", expected_answer: null, expected_facts: [], expected_sources: [] },
      ] })), edit: vi.fn(), save: vi.fn(), startRun: vi.fn(),
    })
    const panelLive = () => [...host.querySelectorAll('[data-testid="g1e-chat-side-panel"] [data-testid="g1e-live-answer"]')]
    const columnLive = () => [...host.querySelectorAll<HTMLElement>('[data-testid="g1e-chat-column"] [data-testid="g1e-live-answer"]')]
    const tryLive = (qid: string) => host.querySelector<HTMLElement>(
      `[data-testid="g1e-chat-draft-question"][data-question-id="${qid}"] [data-testid="g1e-chat-draft-try-live"]`)!

    it("names the show and hide actions, keeps the count and returns keyboard focus to the same control", async () => {
      await act(async () => root.render(<ChatFace drafts={twoQuestions()} />))
      await agentDid({ tool: "read_draft", result: { draft: null } })
      const toggle = byTestId("g1e-chat-workspace-toggle")
      expect(toggle.textContent).toContain("Show draft")
      expect(toggle.textContent).toContain("2 questions")
      expect(toggle.getAttribute("aria-expanded")).toBe("false")
      expect(toggle.getAttribute("aria-controls")).toBe(byTestId("g1e-chat-workspace").id)
      toggle.focus()
      await act(async () => toggle.click())
      expect(toggle.textContent).toContain("Hide draft")
      expect(toggle.getAttribute("aria-expanded")).toBe("true")
      await act(async () => byTestId("g1e-chat-workspace-close").click())
      expect(document.activeElement).toBe(toggle)
      expect(toggle.textContent).toContain("Show draft")
      expect(tryLive("q2")).toBeTruthy()
    })

    it("labels the shared workspace and preserves a manually selected Fixes tab across collapse", async () => {
      await act(async () => root.render(<ChatFace drafts={twoQuestions()} />))
      await agentDid({ tool: "run_changes", args: { run_id: RUN }, result: {} })
      const toggle = byTestId("g1e-chat-workspace-toggle")
      await act(async () => toggle.click())
      await act(async () => byTestId("g1e-chat-tab-fixes").click())
      await loaded(() => import("./ChatPanel"))
      await act(async () => byTestId("g1e-chat-workspace-close").click())
      expect(toggle.textContent).toContain("Show workspace")
      expect(toggle.textContent).toContain("2 questions")
      await act(async () => toggle.click())
      expect(toggle.textContent).toContain("Hide workspace")
      expect(byTestId("g1e-chat-tab-fixes").getAttribute("aria-selected")).toBe("true")
    })

    it("a review detour releases the sheet and reloads Fixes without discarding unsent work or sending a turn", async () => {
      const drafts = twoQuestions()
      const renderFace = (reviewing: boolean) => act(async () => root.render(<ChatFace drafts={drafts} reviewing={reviewing} />))
      await renderFace(false)
      await agentDid({ tool: "run_fixes", args: { run_id: RUN }, result: {} })
      await type("Keep this question unsent")
      const toggle = byTestId("g1e-chat-workspace-toggle")
      if (toggle.getAttribute("aria-expanded") !== "true") await act(async () => toggle.click())
      const original = byTestId("screens-fixes")
      expect(byTestId("g1e-chat-column").hasAttribute("inert")).toBe(true)
      await renderFace(true)
      expect(byTestId("g1e-chat-column").hasAttribute("inert")).toBe(false)
      expect(original.isConnected).toBe(false)
      await renderFace(false)
      expect(byTestId("screens-fixes").dataset.run).toBe(RUN)
      expect(byTestId("g1e-chat-column").hasAttribute("inert")).toBe(true)
      expect((byTestId("chat-input") as HTMLTextAreaElement).value).toBe("Keep this question unsent")
      expect(turns).toHaveLength(1)
    })

    it("Try live in the panel focuses the agent's card already in the conversation, and draws no second card", async () => {
      await act(async () => root.render(<ChatFace drafts={twoQuestions()} />))
      await agentDid({ tool: "offer_try", args: { question_id: "q1" }, result: { offered: { action: "try_question", draft_id: DRAFT, question_id: "q1", question: "Revenue?" } } })

      await act(async () => byTestId("g1e-chat-workspace-toggle").click())
      expect(byTestId("g1e-chat-column").hasAttribute("inert")).toBe(true)
      await act(async () => tryLive("q1").click())

      expect(byTestId("g1e-chat-column").hasAttribute("inert")).toBe(false)
      expect(panelLive()).toHaveLength(0)
      expect(columnLive()).toHaveLength(1)
      expect(columnLive()[0].closest('[data-testid="g1e-chat-live-slot"]')?.contains(document.activeElement)).toBe(true)
    })

    it("Try live moves only the transcript, even when the card is below the fold", async () => {
      await act(async () => root.render(<ChatFace drafts={twoQuestions()} />))
      await agentDid({ tool: "offer_try", args: { question_id: "q1" }, result: { offered: { action: "try_question", draft_id: DRAFT, question_id: "q1", question: "Revenue?" } } })
      const pane = byTestId("chat-pane")
      const slot = byTestId("g1e-chat-live-slot")
      pane.scrollTop = 100
      vi.spyOn(pane, "getBoundingClientRect").mockReturnValue(new DOMRect(0, 223, 300, 120))
      vi.spyOn(slot, "getBoundingClientRect").mockImplementation(() => new DOMRect(0, 723 - pane.scrollTop, 300, 160))
      slot.scrollIntoView = vi.fn()
      await act(async () => byTestId("g1e-chat-workspace-toggle").click())
      await act(async () => tryLive("q1").click())
      expect(slot.scrollIntoView).not.toHaveBeenCalled()
      expect(slot.getBoundingClientRect().top).toBe(223)
      expect(document.activeElement).toBe(slot)
    })

    it("Try live for a question with no card yet starts one at the end of the conversation, once, and focuses it", async () => {
      await act(async () => root.render(<ChatFace drafts={twoQuestions()} />))
      await agentDid({ tool: "read_draft", result: { draft: null } })

      await act(async () => tryLive("q2").click())
      await act(async () => tryLive("q2").click())

      expect(panelLive()).toHaveLength(0)
      expect(columnLive()).toHaveLength(1)
      expect(columnLive()[0].textContent).toContain("Stores opened?")
      expect(columnLive()[0].closest('[data-testid="g1e-chat-live-slot"]')?.contains(document.activeElement)).toBe(true)
    })
  })

  it("Chat 3: offer_try puts the live card in the message; Ask goes to api.ts's live ask, and a later ask names the session's run", async () => {
    const asks: { body: Record<string, unknown>; h: LiveAskHandlers }[] = []
    api.streamGenieOneEvalLiveAsk.mockImplementation((body: Record<string, unknown>, h: LiveAskHandlers) => {
      asks.push({ body, h })
      return () => {}
    })
    api.recordGenieOneEvalVerdict.mockResolvedValue({ ref: "obs-1", verdict: "right", recorded: true, trace_id: "tr-1" })
    const offered = { action: "try_question", draft_id: DRAFT, question_id: "q1", question: "Revenue?" }
    await act(async () => root.render(<ChatFace />))
    await agentDid({ tool: "offer_try", args: { question_id: "q1" }, result: { offered } },
      { tool: "offer_try", args: { question_id: "q1" }, result: { offered } })

    expect(asks).toHaveLength(0)  // nothing is asked until the user presses Ask
    const cardsShown = [...host.querySelectorAll<HTMLElement>('[data-testid="g1e-live-answer"]')]
    expect(cardsShown).toHaveLength(2)
    expect(cardsShown[0].textContent).toContain("Genie One answers as you")
    await act(async () => cardsShown[0].querySelector<HTMLElement>('[data-testid="g1e-live-ask"]')!.click())
    expect(asks[0].body).toEqual({ question: "Revenue?", draft_id: DRAFT, question_id: "q1", session_id: "c".repeat(32) })
    await act(async () => {
      asks[0].h.onStarted({ run_id: "run-i1", observation_ref: "obs-1", question_id: "q1", contamination: { possibly: false, marked_run_id: null } })
      asks[0].h.onFinalAnswer({ text: "Revenue was $4.2M." })
      asks[0].h.onDone({ observation_ref: "obs-1", trace_id: "tr-1", status: "completed", trace_status: "ok" })
    })
    await act(async () => cardsShown[0].querySelector<HTMLElement>('[data-testid="g1e-live-right"]')!.click())
    expect(api.recordGenieOneEvalVerdict).toHaveBeenCalledWith("obs-1", { verdict: "right" })

    await act(async () => cardsShown[1].querySelector<HTMLElement>('[data-testid="g1e-live-ask"]')!.click())
    expect(asks[1]?.body).toMatchObject({ run_id: "run-i1", session_id: "c".repeat(32) })
  })

  it("C3W2: Run in the message starts the agent's turn by itself; C3W1: the run ending starts another, naming it", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({}, { run_id: NEW_RUN, status: "running" }))
    await act(async () => root.render(<ChatFace />))
    await agentDid({ tool: "ask_to_run", result: { confirm: { action: "run", draft_id: DRAFT, revision: 2, question_set_ref: REF } } })

    await act(async () => byTestId("g1e-chat-message-run").click())

    expect(notesOf(1)).toEqual([{ kind: "run_started", run_id: NEW_RUN }])  // no "I've pressed Run" needed
    await act(async () => turns[1].h.onEvent({ event: "done", data: { needs_continuation: false } }))
    const reads = api.getGenieOneEvalRun.mock.calls.length
    expect(byTestId("g1e-chat-column").contains(byTestId("g1e-chat-draft-run-status"))).toBe(true)
    await act(async () => byTestId("g1e-chat-workspace-toggle").click())
    expect(byTestId("g1e-chat-side-panel").contains(byTestId("g1e-chat-draft-run-status"))).toBe(true)
    await act(async () => byTestId("g1e-chat-workspace-close").click())
    expect(api.getGenieOneEvalRun.mock.calls).toHaveLength(reads)
    expect(host.querySelectorAll('[data-testid="g1e-chat-draft-run-status"]')).toHaveLength(1)
    expect(turns).toHaveLength(2)  // the agent doesn't poll; nothing more until the run ends
    await act(async () => poll.onTerminal!({ status: "succeeded" }))
    expect(notesOf(2)).toEqual([{ kind: "run_finished", run_id: NEW_RUN, status: "succeeded" }])  // api 1.92
  })

  it("C3W2: a button pressed while the agent writes starts its own turn when that turn ends", async () => {
    await act(async () => root.render(<ChatFace />))
    await agentDid({ tool: "ask_to_save", result: { confirm: { action: "save", draft_id: DRAFT, revision: 2, question_set_ref: null } } })
    await type("And one more question")
    await act(async () => byTestId("chat-send").click())
    expect(turns).toHaveLength(2)

    await act(async () => byTestId("g1e-chat-message-save").click())
    expect(turns).toHaveLength(2)
    await act(async () => turns[1].h.onEvent({ event: "done", data: { needs_continuation: false } }))

    expect(notesOf(2)).toEqual([{ kind: "draft_saved", draft_id: DRAFT, revision: 2, question_set_ref: SAVED_REF }])
  })

  describe("C3W6: the user's own buttons under each run answer", () => {
    const FINISHED = "c0ffee00-feed-4ace-8bad-decafbad0009"
    const detail = () => runDetail({
      questions: [{
        question_id: "q1", question: "Revenue?", kind: "target", outcome: "pass", inconsistent: false, repeats_errored: 0,
        checks: [{ check_id: "rows_match", outcome: "pass" }], answer_outcome: "pass",
        repeats: [
          { repeat: 1, status: "ok", error_code: null, deep_link: null, citations: [{ kind: "table_or_metric_view", ref: "main.sales.orders", label: "sales.orders", url: "" }] },
          { repeat: 2, status: "ok", error_code: null, deep_link: null, citations: [] },
        ],
      }],
    } as never, { run_id: FINISHED, status: "succeeded" })
    const readResults = { tool: "run_results", args: { run_id: FINISHED }, result: { run_id: FINISHED, status: "succeeded", questions: [{ question_id: "q1" }] } }

    beforeEach(() => {
      api.getGenieOneEvalRun.mockResolvedValue(detail())
      api.getGenieOneEvalVerdict.mockImplementation(async (ref: string) => ({ ref, verdict: ref.endsWith(":2") ? "wrong" : null, assessment_id: null, trace_id: "t" }))
      api.getGenieOneEvalRunQuestion.mockResolvedValue({ built: false, detail: "" })
      api.recordGenieOneEvalVerdict.mockImplementation(async (ref: string, body: { verdict: "right" | "wrong" }) => ({ ref, verdict: body.verdict, recorded: true, trace_id: "t" }))
    })

    it("each ask of each question shows its cited sources and Right, Wrong, Fix facts and Fix sources", async () => {
      await act(async () => root.render(<ChatFace />))
      await agentDid(readResults)
      await act(async () => { await new Promise((r) => setTimeout(r, 0)) })

      const asks = [...host.querySelectorAll<HTMLElement>('[data-testid="g1e-run-answer-ask"]')]
      expect(asks).toHaveLength(2)
      expect(asks[0].textContent).toContain("Ask 1 of 2")
      expect(asks[0].textContent).toContain("Cited: sales.orders")
      for (const id of ["g1e-live-right", "g1e-live-wrong", "g1e-live-fix-sources", "g1e-live-fix-facts"]) {
        expect(asks[0].querySelector(`[data-testid="${id}"]`)).not.toBeNull()
      }
      expect(byTestId("g1e-run-answer").textContent).toContain("Right")  // its answer, in Screens' words
    })

    it("reads back the user's own verdict on each answer, by its {run_id}:{question_id}:{repeat}", async () => {
      await act(async () => root.render(<ChatFace />))
      await agentDid(readResults)
      await act(async () => { await new Promise((r) => setTimeout(r, 0)) })

      expect(api.getGenieOneEvalVerdict.mock.calls.map((c) => c[0]).sort()).toEqual([`${FINISHED}:q1:1`, `${FINISHED}:q1:2`])
      const asks = [...host.querySelectorAll<HTMLElement>('[data-testid="g1e-run-answer-ask"]')]
      expect(asks[1].querySelector('[data-testid="g1e-live-wrong"]')?.getAttribute("aria-pressed")).toBe("true")
      expect(asks[0].querySelector('[data-testid="g1e-live-right"]')?.getAttribute("aria-pressed")).toBe("false")
    })

    it("Right records the verdict on that answer and tells the chat at once (verdict_recorded)", async () => {
      await act(async () => root.render(<ChatFace />))
      await agentDid(readResults)
      await act(async () => { await new Promise((r) => setTimeout(r, 0)) })

      const first = host.querySelector<HTMLElement>('[data-testid="g1e-run-answer-ask"]')!
      await act(async () => first.querySelector<HTMLElement>('[data-testid="g1e-live-right"]')!.click())

      expect(api.recordGenieOneEvalVerdict).toHaveBeenCalledWith(`${FINISHED}:q1:1`, { verdict: "right" })
      expect(notesOf(1)).toEqual([{ kind: "verdict_recorded", observation_ref: `${FINISHED}:q1:1`, verdict: "right" }])
    })

    it("a verdict that repeats the last one tells the chat nothing", async () => {
      api.recordGenieOneEvalVerdict.mockImplementation(async (ref: string, body: { verdict: "right" | "wrong" }) => ({ ref, verdict: body.verdict, recorded: false, trace_id: "t" }))
      await act(async () => root.render(<ChatFace />))
      await agentDid(readResults)
      await act(async () => { await new Promise((r) => setTimeout(r, 0)) })

      await act(async () => host.querySelector<HTMLElement>('[data-testid="g1e-live-wrong"]')!.click())

      expect(turns).toHaveLength(1)
    })

    it("api 1.91: each question shows the API's missing, cited and extra sources, as read from the run's question", async () => {
      const item = (ref: string, label: string) => ({ kind: "table_or_metric_view" as const, ref, label })
      api.getGenieOneEvalRunQuestion.mockResolvedValue({ built: true, data: { sources: {
        outcome: "fail", answer_status: "checked", repeat: 1,
        expected: [item("main.sales.orders", "sales.orders"), item("main.sales.returns", "sales.returns")],
        cited: [item("main.sales.orders", "sales.orders"), item("main.web.visits", "web.visits")],
        missing: [item("main.sales.returns", "sales.returns")], extra: [item("main.web.visits", "web.visits")],
      } } })
      await act(async () => root.render(<ChatFace />))
      await agentDid(readResults)
      await act(async () => { await new Promise((r) => setTimeout(r, 0)) })

      expect(api.getGenieOneEvalRunQuestion).toHaveBeenCalledWith(FINISHED, "q1")
      expect(byTestId("g1e-answer-sources-missing").textContent).toContain("sales.returns")
      expect(byTestId("g1e-answer-sources-missing").textContent).not.toContain("web.visits")
      expect(byTestId("g1e-answer-sources-cited").textContent).toContain("sales.orders")
      expect(byTestId("g1e-answer-sources-extra").textContent).toContain("web.visits")
      expect(host.querySelector('[data-testid="g1e-answer-sources-answer-not-checked"]')).toBeNull()
    })

    // Answer_status no longer returns uncalibrated, so not_checked is the one status that says so.
    it.each([["not_checked", "g1e-answer-sources-answer-not-checked"]])(
      "api 1.91: an answer %s says so", async (status, testId) => {
        api.getGenieOneEvalRunQuestion.mockResolvedValue({ built: true, data: { sources: {
          outcome: "pass", answer_status: status, repeat: 1, expected: [], cited: [], missing: [], extra: [] } } })
        await act(async () => root.render(<ChatFace />))
        await agentDid(readResults)
        await act(async () => { await new Promise((r) => setTimeout(r, 0)) })

        expect(host.querySelector(`[data-testid="${testId}"]`)).not.toBeNull()
      })

    it("api 1.91: a question with no expected sources shows no lists, and one the API gives no sources shows none", async () => {
      api.getGenieOneEvalRunQuestion.mockResolvedValueOnce({ built: true, data: { sources: {
        outcome: "not_evaluable", answer_status: "checked", repeat: null, expected: [], cited: [], missing: [], extra: [] } } })
      await act(async () => root.render(<ChatFace />))
      await agentDid(readResults)
      await act(async () => { await new Promise((r) => setTimeout(r, 0)) })

      expect(host.querySelector('[data-testid="g1e-answer-sources-none"]')).not.toBeNull()
      expect(host.querySelector('[data-testid="g1e-answer-sources-missing"]')).toBeNull()
    })

    it("each ask shows Genie One's own answer from the run's question, and the question's checks by name", async () => {
      api.getGenieOneEvalRunQuestion.mockResolvedValue({ built: true, data: { sources: null, repeats: [
        { repeat: 1, final_answer: "Revenue was $4.2M." }, { repeat: 2, final_answer: null }] } })
      await act(async () => root.render(<ChatFace />))
      await agentDid(readResults)
      await act(async () => { await new Promise((r) => setTimeout(r, 0)) })

      const asks = [...host.querySelectorAll<HTMLElement>('[data-testid="g1e-run-answer-ask"]')]
      expect(asks[0].textContent).toContain("Revenue was $4.2M.")
      expect(asks[1].textContent).not.toContain("Revenue was $4.2M.")
      expect(byTestId("g1e-run-answer-checks").textContent).toContain("Calculation pass")
    })

    it("shows the reference beside a single answer without certifying the final figure", async () => {
      const one = detail()
      one.questions[0].repeats = one.questions[0].repeats.slice(0, 1)
      api.getGenieOneEvalRun.mockResolvedValue(one)
      api.getGenieOneEvalRunQuestion.mockResolvedValue({ built: true, data: {
        run_id: FINISHED, question_id: "q1", reference: { result: { row_count: 1, columns: ["Net"], rows: [["$4.2M"]], rows_cut: false } },
        repeats: [{ repeat: 1, final_answer: "Net sales were $4.5M." }],
      } })
      await act(async () => root.render(<ChatFace />))
      await agentDid(readResults)
      await loaded(() => import("./RunAnswers"))
      expect(byTestId("g1e-run-answer").firstElementChild?.textContent).toContain("Calculation matched")
      expect(byTestId("g1e-run-answer").textContent).toContain("Net: $4.2M")
      expect(byTestId("g1e-run-answer").textContent).toContain("Check the final figure")
      expect(byTestId("g1e-run-answer-text").textContent).toContain("$4.5M")
      expect(byTestId("g1e-live-wrong")).toBeTruthy()
    })

    it("a question whose sources block shows, asked once, doesn't repeat what it cited under the answer", async () => {
      const one = detail()
      one.questions[0].repeats = one.questions[0].repeats.slice(0, 1)
      api.getGenieOneEvalRun.mockResolvedValue(one)
      const item = { kind: "table_or_metric_view" as const, ref: "main.sales.orders", label: "sales.orders" }
      api.getGenieOneEvalRunQuestion.mockResolvedValue({ built: true, data: { repeats: [], sources: {
        outcome: "pass", answer_status: "checked", repeat: 1, expected: [item], cited: [item], missing: [], extra: [] } } })
      await act(async () => root.render(<ChatFace />))
      await agentDid(readResults)
      await act(async () => { await new Promise((r) => setTimeout(r, 0)) })

      expect(byTestId("g1e-answer-sources-cited").textContent).toContain("sales.orders")
      expect(byTestId("g1e-run-answer-ask").textContent).not.toContain("Cited:")
      // Asked once, the answer leads its sources.
      const order = byTestId("g1e-run-answer-text").compareDocumentPosition(byTestId("g1e-answer-sources-cited"))
      expect(order & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
    })

    it("item 4: Open shows the question workspace over the chat, steps within the run, and Back returns to the chat", async () => {
      await act(async () => root.render(<ChatFace />))
      await agentDid(readResults)
      await act(async () => { await new Promise((r) => setTimeout(r, 0)) })

      const open = byTestId("g1e-run-answer-open")
      open.focus()
      await act(async () => open.click())
      await act(async () => { await new Promise((r) => setTimeout(r, 0)) })

      expect(byTestId("ws").dataset).toMatchObject({ run: FINISHED, question: "q1" })
      expect(byTestId("g1e-chat-face").hidden).toBe(true)  // the chat stays mounted, hidden beneath it
      expect(document.activeElement).toBe(byTestId("g1e-chat-question-region"))
      expect(byTestId("ws").dataset.back).toBe(BACK_TO_CHAT_TEXT)  // backLabel: its own Back says where it goes
      const buttons = [...host.querySelectorAll("[data-testid=g1e-chat-question-view] button")]
      expect(buttons.filter((b) => b.textContent?.includes("Back"))).toHaveLength(1)
      await act(async () => byTestId("ws-next").click())
      expect(byTestId("ws").dataset.question).toBe("q2")

      await act(async () => byTestId("ws-back").click())
      await act(async () => { await new Promise((r) => setTimeout(r, 20)) })

      expect(host.querySelector('[data-testid="ws"]')).toBeNull()
      expect(byTestId("g1e-chat-face").hidden).toBe(false)
      expect(document.activeElement).toBe(byTestId("g1e-run-answer-open"))
    })

    it("rejects a mismatched run before offering its question workspace", async () => {
      api.getGenieOneEvalRun.mockResolvedValue({ ...detail(), run: runSummary({ run_id: RUN }) })
      await act(async () => root.render(<ChatFace />))
      await agentDid(readResults)
      await loaded(() => import("./RunAnswers"))
      expect(host.querySelector("[data-testid=g1e-run-answer-open]")).toBeNull()
      expect(byTestId("g1e-run-answers-retry")).toBeTruthy()
    })

    it.each([["ws-fix", "fix-b"], ["ws-fixes", "fix-a,fix-b"]])("opens %s on the answer's original run and returns to the intact workspace", async (button, target) => {
      // The older source need not be in the panel's recent-runs list.
      if (button === "ws-fix") api.listGenieOneEvalRuns.mockResolvedValue([runSummary({ run_id: RUN }), detail().run])
      await act(async () => root.render(<ChatFace />))
      await agentDid(readResults, { tool: "run_changes", args: { run_id: RUN }, result: {} })
      await loaded(() => import("./RunAnswers"))
      if (button === "ws-fix") await act(async () => byTestId("g1e-chat-tab-fixes").click())
      const open = byTestId("g1e-run-answer-open")
      open.focus()
      await act(async () => open.click())
      await loaded(() => import("../v2/questions/RunQuestionWorkspace"))
      await act(async () => byTestId("ws-next").click())
      const draft = byTestId("ws-unsaved") as HTMLInputElement
      draft.value = "correction"
      const link = byTestId(button)
      link.focus()
      await act(async () => link.click())
      await loaded(() => import("../v2/fixes/Fixes"))
      expect(byTestId("g1e-chat-tab-fixes").getAttribute("aria-selected")).toBe("true")
      expect(byTestId("screens-fixes").dataset).toMatchObject({ run: FINISHED, target })
      expect(byTestId("ws").closest("[hidden]")).not.toBeNull()
      expect(turns).toHaveLength(1)
      await act(async () => byTestId("g1e-chat-run-switcher").click())
      await act(async () => host.querySelector<HTMLElement>(`[data-choice="${RUN}"]`)!.click())
      expect(byTestId("screens-fixes").dataset.run).toBe(RUN)
      expect(byTestId("screens-fixes").dataset.target).toBeUndefined()
      await act(async () => byTestId("fixes-back").click())
      expect(byTestId("ws").closest("[hidden]")).toBeNull()
      expect(byTestId("ws").dataset.question).toBe("q2")
      expect(byTestId("ws-unsaved")).toBe(draft)
      expect(draft.value).toBe("correction")
      expect(document.activeElement).toBe(link)
      await act(async () => byTestId("ws-back").click())
      if (button === "ws-fix") {
        expect(byTestId("screens-fixes").dataset.run).toBe(RUN)
        expect(byTestId("screens-fixes").dataset.target).toBeUndefined()
      } else {
        expect(byTestId("g1e-chat-tab-benchmark").getAttribute("aria-selected")).toBe("true")
      }
    })

    it("TL1: the Tools check shows beside the others, by its glossary name", async () => {
      const withTools = detail()
      withTools.questions[0].checks = [{ check_id: "rows_match", outcome: "pass" }, { check_id: "citation_match", outcome: "pass" },
        { check_id: "right_tool", outcome: "fail" }] as never
      api.getGenieOneEvalRun.mockResolvedValue(withTools)
      await act(async () => root.render(<ChatFace />))
      await agentDid(readResults)
      await act(async () => { await new Promise((r) => setTimeout(r, 0)) })

      const checks = byTestId("g1e-run-answer-checks").textContent ?? ""
      expect(checks).toContain(`${checkLabel("right_tool")} fail`)
      expect(checks).toContain(`${checkLabel("citation_match")} pass`)
      expect(checks).not.toContain("right_tool")
    })

    it("RM1, HG1: the judges' result and your grade show side by side, and your verdict is the outcome", async () => {
      // The judges passed it (Right); you said Wrong on both asks.
      api.getGenieOneEvalVerdict.mockImplementation(async (ref: string) => ({ ref, verdict: "wrong", assessment_id: null, trace_id: "t" }))
      await act(async () => root.render(<ChatFace />))
      await agentDid(readResults)
      await act(async () => { await new Promise((r) => setTimeout(r, 0)) })

      const grades = byTestId("g1e-run-answer-grades")
      expect(grades.dataset).toMatchObject({ judges: "right", grade: "wrong" })
      expect(byTestId("g1e-run-answer").querySelector('[data-testid="g1e-run-answer-disagrees"]')).toBeNull()  // not until B9
      expect(byTestId("g1e-run-answer").firstElementChild?.textContent).toContain("Wrong")  // yours, not the judges'
    })

    it("RM1: once lane B9 lands, the saved grade is your grade and disagreement shows", async () => {
      const withGrade = detail()
      Object.assign(withGrade.questions[0], { saved_grade: { verdict: "wrong", graded_by_you: true }, disagrees: true })
      api.getGenieOneEvalRun.mockResolvedValue(withGrade)
      await act(async () => root.render(<ChatFace />))
      await agentDid(readResults)
      await act(async () => { await new Promise((r) => setTimeout(r, 0)) })

      expect(byTestId("g1e-run-answer-grades").dataset.grade).toBe("wrong")
      expect(byTestId("g1e-run-answer-disagrees")).not.toBeNull()
      // Lane M24d (the confirm it goes to this answer's verdict.
      await act(async () => byTestId("g1e-run-answer-confirm").click())
      expect((document.activeElement as HTMLElement | null)?.dataset.testid).toBe("g1e-live-right")
    })

    // Lane M24d (the one rule on every screen: your verdict on this run decides, and the
    // grade given at save only marks where the judges disagree, never the outcome.
    it("M24d, HG1: with no verdict on this run's answer, the judges' outcome shows, and a saved grade only marks disagreement", async () => {
      api.getGenieOneEvalVerdict.mockImplementation(async (ref: string) => ({ ref, verdict: null, assessment_id: null, trace_id: "t" }))
      const graded = detail()  // the judges passed it: Right
      Object.assign(graded.questions[0], { saved_grade: { verdict: "wrong", graded_by_you: true }, disagrees: true })
      api.getGenieOneEvalRun.mockResolvedValue(graded)
      await act(async () => root.render(<ChatFace />))
      await agentDid(readResults)
      await act(async () => { await new Promise((r) => setTimeout(r, 0)) })

      expect(byTestId("g1e-run-answer").firstElementChild?.textContent).toContain("Calculation matched")
      expect(byTestId("g1e-run-answer-grades").dataset.judges).toBe("right")
      expect(byTestId("g1e-run-answer-disagrees")).not.toBeNull()
    })

    it("answers that can't be read offer Try again, which reads the run again", async () => {
      api.getGenieOneEvalRun.mockRejectedValueOnce(Object.assign(new Error("x"), { status: 502 }))
      await act(async () => root.render(<ChatFace />))
      await agentDid(readResults)
      await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
      expect(host.querySelector('[data-testid="g1e-run-answers-unreadable"]')).not.toBeNull()

      await act(async () => byTestId("g1e-run-answers-retry").click())
      await act(async () => { await new Promise((r) => setTimeout(r, 0)) })

      expect(host.querySelector('[data-testid="g1e-run-answers"]')).not.toBeNull()
    })

    it("a run still going, or a refused read, shows no answers card", async () => {
      await act(async () => root.render(<ChatFace />))
      await agentDid({ ...readResults, result: { run_id: FINISHED, status: "running", questions: [] } },
        { tool: "run_results", args: { run_id: FINISHED }, result: { error: "upstream", message: "x" } })

      expect(host.querySelector('[data-testid="g1e-run-answers"]')).toBeNull()
    })
  })

  it("a refused offer, or one still running, is a step, never a button", async () => {
    await act(async () => root.render(<ChatFace />))
    await agentDid({ tool: "offer_action", result: { error: "not_now", message: "The fix is applied." } },
      { tool: "ask_to_save", result: { error: "empty", message: "No questions." } })

    expect(cards()).toHaveLength(0)
    expect(host.querySelector('[data-testid="g1e-chat-message-action"]')).toBeNull()
    expect([...host.querySelectorAll('[data-testid="chat-tool-step"]')].map((s) => s.getAttribute("data-state"))).toEqual(["error", "error"])
  })

  it("the buttons' words pass the v2 gate's rules (the old-word rule's 'draft', the contract's noun, aside: request o)", async () => {
    await act(async () => root.render(<ChatFace onOpenRun={vi.fn()} />))
    await agentDid({ tool: "ask_to_save", result: { confirm: { action: "save", draft_id: DRAFT, revision: 2, question_set_ref: null } } },
      { tool: "ask_to_run", result: { confirm: { action: "run", draft_id: DRAFT, revision: 2, question_set_ref: REF } } },
      { tool: "offer_action", result: { offered: { action: "open_run", run_id: RUN } } })

    expect(cards()).toHaveLength(3)
    expect(findings(screenText(byTestId("chat-transcript"))).filter((f) => !/^an old answer-key word: .*\bdraft\b/i.test(f))).toEqual([])
  })
})
