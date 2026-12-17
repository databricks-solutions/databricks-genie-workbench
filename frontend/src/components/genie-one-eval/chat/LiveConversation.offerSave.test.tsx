// @vitest-environment jsdom
import { act } from "react"
import { createRoot } from "react-dom/client"
import { expect, it, vi } from "vitest"
import ChatFace from "./index"
import type { DraftClient } from "./draft-types"
import { answerScript, fakeLiveAsk } from "./live-ask-fake"
import { chatSessionKey } from "./session-memory"

vi.mock("@/components/genie-one-eval/v2/shell/useMe", () => ({ useMe: () => "author" }))
vi.mock("@/hooks/useWorkspaceHost", () => ({ useWorkspaceHost: () => null }))
vi.mock("@/lib/api", async (original) => ({
  ...(await original<typeof import("@/lib/api")>()),
  getModels: async () => [], listGenieOneEvalQuestionSets: async () => [], listGenieOneEvalRuns: async () => [],
}))

it("keeps the offered answer and unsent follow-up across save; only an explicit Ask again opens a fresh replay", async () => {
  const session = crypto.randomUUID().replaceAll("-", "")
  const row = { draft_id: "d0".repeat(16), name: "Sales", owner: "author", revision: 4, created_at: "", updated_at: "",
    benchmark_id: "sales", questions: [
      { id: "q1", question: "Revenue?", origin: "chat" as const, expected_answer: null, expected_facts: [], expected_sources: [] },
    ] }
  const read = async () => ({ session_id: session, draft_id: row.draft_id, run_ids: [], saved: null,
    history: [{ role: "assistant" as const, content: "Try it live.", steps: [{ tool: "offer_try", result: { offered: {
      action: "try_question", draft_id: row.draft_id, question_id: "q1", question: "Revenue?" } } }] }] })
  const drafts: DraftClient = { read: async () => row, edit: vi.fn(), startRun: vi.fn(),
    save: vi.fn(async () => ({ benchmark_id: "sales", version: 1, question_set_ref: "main.demo.benchmark_sales__b1", skipped: 0 })),
    versionItems: async () => row.questions.map((q) => ({ ...q, question_id: q.id })) as never }
  const live = fakeLiveAsk(answerScript().map((e) => e.event === "done"
    ? { ...e, data: { ...e.data, conversation_id: "original" } } : e))
  const host = document.createElement("div")
  document.body.appendChild(host)
  const root = createRoot(host)
  const get = (id: string) => host.querySelector<HTMLElement>(`[data-testid="g1e-${id}"]`)
  const click = (id: string) => act(async () => get(id)!.click())
  vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true)
  const kept = new Map([[chatSessionKey("author"), session]])
  vi.stubGlobal("localStorage", { getItem: (k: string) => kept.get(k) ?? null,
    setItem: (k: string, v: string) => kept.set(k, v), removeItem: (k: string) => kept.delete(k) })
  try {
    await act(async () => root.render(<ChatFace live={live} drafts={drafts} sessions={{ read }} stream={() => () => {}} />))
    vi.useFakeTimers()
    await click("live-ask")
    await act(async () => vi.advanceTimersByTimeAsync(50))
    vi.useRealTimers()
    const answer = get("live-final")
    expect(answer?.textContent).toContain("Revenue last quarter")
    await click("live-follow-up-open")
    const field = get("live-follow-up-input") as HTMLTextAreaElement
    await act(async () => {
      Object.getOwnPropertyDescriptor(HTMLTextAreaElement.prototype, "value")!.set!.call(field, "Compare with last year")
      field.dispatchEvent(new Event("input", { bubbles: true }))
    })
    await click("chat-draft-save")
    expect(get("chat-draft-saved-version")?.textContent).toContain("version 1")
    expect(get("live-final")).toBe(answer)
    expect(get("live-follow-up-input")).toBe(field)
    expect(field.value).toBe("Compare with last year")
    await click("live-right")
    expect(live.verdicts).toHaveLength(1)
    expect(drafts.edit).not.toHaveBeenCalled()
    expect(get("use-ground-truth")).toBeNull()
    expect(get("live-ask")).toBeNull()
    await click("chat-draft-ask-live")
    expect(get("live-ask")).not.toBeNull()
    expect(get("live-follow-up-input")).toBe(field)
    expect(live.asked).toHaveLength(1)
    await click("live-ask")
    expect(live.asked).toHaveLength(2)
    expect(live.asked[1]).not.toHaveProperty("conversation_id")
    expect(live.asked[1]).not.toHaveProperty("run_id")
  } finally {
    vi.useRealTimers()
    await act(async () => root.unmount())
    host.remove()
    sessionStorage.clear()
    vi.unstubAllGlobals()
  }
})
