// @vitest-environment jsdom
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { AgentStream, AgentStreamHandlers } from "@/components/agent-runtime/rounds"
import type { Draft } from "@/types"
import ChatFace from "../../chat"
import { rememberRecentChat } from "../../chat/session-memory"

vi.mock("@/components/genie-one-eval/v2/shell/useMe", () => ({ useMe: () => "writer" }))
vi.mock("@/hooks/useWorkspaceHost", () => ({ useWorkspaceHost: () => null }))
vi.mock("@/lib/api", async (original) => ({ ...await original<typeof import("@/lib/api")>(), getModels: async () => [] }))

const row = (id: string, question: string, expected_answer: string | null = null) =>
  ({ id, question, expected_answer, expected_facts: [], expected_sources: [] })
const initial: Draft = {
  draft_id: "d", owner: "writer", name: "Flights", revision: 2, created_at: "", updated_at: "",
  questions: [row("a", "How many?", "Five"), row("b", "Where?"), row("c", "When?")],
}
const updated = { ...initial, revision: 3, questions: [initial.questions[1], row("c", "When in 2025?"), initial.questions[0]] }
const binding = ({ draft_id, revision }: Draft) => ({ draft_id, revision })
const events = (draft: Draft) => ({ draft, changed: binding(draft) })
const add = {
  tool: "add_questions", args: { questions: initial.questions.map(({ question, expected_answer }) => ({ question, expected_answer })) },
  result: { ...events(initial), offered: { action: "try_question", draft_id: "d", question_id: "a", question: "How many?" } },
}
const edit = { tool: "edit_question", args: { question_id: "c", question: "When in 2025?" }, result: events(updated) }

describe("Write · confirmed draft receipts", () => {
  let host: HTMLElement
  let root: Root
  let current: Draft
  let turns: AgentStreamHandlers[]
  const stream: AgentStream = (_, h) => { turns.push(h); return () => {} }
  const read = vi.fn(async () => current)
  const drafts = { read, edit: vi.fn(), save: vi.fn(), startRun: vi.fn() }
  const sessions = { read: vi.fn() }
  const get = (id: string) => host.querySelector<HTMLElement>(`[data-testid="${id}"]`)!
  const click = (id: string) => act(async () => get(id).click())
  const box = () => get("chat-input") as HTMLTextAreaElement
  const type = (value: string) => act(async () => {
    Object.getOwnPropertyDescriptor(HTMLTextAreaElement.prototype, "value")!.set!.call(box(), value)
    box().dispatchEvent(new Event("input", { bubbles: true }))
  })
  const resize = async (width: number) => {
    vi.spyOn(get("g1e-chat-face"), "getBoundingClientRect").mockReturnValue({ width, top: 0 } as DOMRect)
    vi.stubGlobal("innerWidth", width)
    await act(async () => { window.dispatchEvent(new Event("resize")) })
  }
  const render = async () => act(async () => root.render(<ChatFace drafts={drafts} sessions={sessions} stream={stream} />))
  async function change(step: { tool: string; args: object; result: unknown }, next: Draft | null, announced = next) {
    if (next) current = next
    await type("Please check")
    box().focus()
    await click("chat-send")
    await act(async () => {
      const emit = turns.at(-1)!.onEvent
      emit({ event: "session", data: { session_id: "c".repeat(32) } })
      emit({ event: "tool_call", data: { tool: step.tool, args: step.args } })
      emit({ event: "tool_result", data: { tool: step.tool, result: step.result } })
      if (announced) emit({ event: "draft_changed", data: binding(announced) })
      emit({ event: "done", data: { needs_continuation: false } })
    })
  }
  beforeEach(() => {
    vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true)
    const data = new Map<string, string>()
    vi.stubGlobal("localStorage", { getItem: (k: string) => data.get(k) ?? null, setItem: (k: string, v: string) => data.set(k, v) })
    turns = []
    vi.clearAllMocks()
    host = document.createElement("div")
    document.body.append(host)
    root = createRoot(host)
  })
  afterEach(async () => {
    await act(async () => root.unmount())
    host.remove()
    vi.restoreAllMocks()
    vi.unstubAllGlobals()
  })

  it("opens the first confirmed draft on desktop without taking focus, then honors collapse", async () => {
    await render()
    await resize(1350)
    expect(get("g1e-chat-workspace-toggle")).toBeNull()
    await change(add, initial)
    expect(get("g1e-chat-workspace-toggle").getAttribute("aria-expanded")).toBe("true")
    expect(document.activeElement).toBe(box())
    const handle = host.querySelector<HTMLElement>('[role="separator"]')!
    const before = Number(handle.getAttribute("aria-valuenow"))
    await act(async () => { handle.dispatchEvent(new KeyboardEvent("keydown", { key: "ArrowLeft", bubbles: true })) })
    expect(Number(handle.getAttribute("aria-valuenow"))).toBeGreaterThan(before)
    await resize(375)
    expect(get("g1e-chat-workspace-toggle").getAttribute("aria-expanded")).toBe("false")
    expect(document.activeElement).toBe(box())
    await resize(1350)
    expect(document.activeElement).toBe(box())
    await click("g1e-chat-workspace-close")
    await change(edit, updated)
    expect(get("g1e-chat-workspace-toggle").getAttribute("aria-expanded")).toBe("false")
    expect(turns).toHaveLength(2)
  })

  it("uses authorized rows, not array positions; review reveals only the edited question, retaining the composer", async () => {
    await render()
    await change(add, initial)
    expect(get("g1e-chat-added-line")?.textContent).toContain("3 questions added")
    expect(get("g1e-chat-added-line").textContent).toContain("2 without an expected answer or facts")
    expect(get("g1e-chat-workspace-toggle").textContent).toContain("Unsaved")
    expect(get("g1e-chat-workspace-toggle").getAttribute("aria-expanded")).toBe("false")
    await click("g1e-chat-review-questions")
    expect(host.querySelectorAll('[data-question-id][data-highlighted]')).toHaveLength(3)
    await click("g1e-chat-workspace-close")
    await change(edit, updated)
    expect(get("chat-pane").textContent).toMatch(/Question 2 updated.*Before.*When\?.*After.*When in 2025\?/)
    await type("Unsent question")
    const review = get("g1e-chat-review-questions")
    expect(review.textContent).toBe("Review question 2")
    review.focus()
    await click("g1e-chat-review-questions")
    const target = host.querySelector<HTMLElement>('[data-question-id="c"]')!
    expect(document.activeElement).toBe(target)
    expect(target.getAttribute("aria-current")).toBe("true")
    expect(host.querySelectorAll("[data-question-id][data-highlighted]")).toHaveLength(1)
    expect(target.textContent).toContain("No expected answer or facts")
    await resize(1300)
    await resize(320)
    expect(document.activeElement).toBe(target)
    await click("g1e-chat-workspace-close")
    expect(document.activeElement).toBe(review)
    expect(box().value).toBe("Unsent question")
    expect(host.textContent).not.toContain("Ask about this")
    expect(read).toHaveBeenCalledTimes(2)
    expect(turns).toHaveLength(2)
  })

  it("keeps a long confirmed expected answer comparison short with full text on request", async () => {
    await render()
    await change(add, initial)
    const answer = "Detailed expected answer. ".repeat(70)
    const next = { ...initial, revision: 3, questions: [row("a", "How many?", answer), ...initial.questions.slice(1)] }
    await change({ tool: "edit_question", args: { question_id: "a", expected_answer: answer }, result: events(next) }, next)
    const line = get("g1e-chat-edited-line")
    expect(line.textContent).toContain("Expected answer")
    expect(line.querySelector("details:not([open])")?.textContent?.includes(answer)).toBe(true)
    expect(line.textContent).toContain("Five")
  })

  it("doesn't offer an outdated save when the read is behind the announced revision; reload is read only", async () => {
    await render()
    await change(add, initial)
    await change(edit, initial, updated)
    expect(get("g1e-chat-workspace-toggle").textContent).toContain("Needs attention")
    await click("g1e-chat-workspace-toggle")
    expect((get("g1e-chat-draft-save") as HTMLButtonElement).disabled).toBe(true)
    const reload = [...host.querySelectorAll("button")].find((b) => b.textContent === "Reload draft")!
    current = updated
    await act(async () => reload.click())
    expect(get("g1e-chat-workspace-toggle").textContent).not.toContain("Needs attention")
    expect(drafts.save).not.toHaveBeenCalled()
    expect(turns).toHaveLength(2)
  })

  it.each(["concurrent", "stale event", "different id", "mismatched text", "other owner", "no prior read", "ambiguous rows", "warning"])(
    "does not claim an edit for %s", async (mode) => {
      await render()
      if (mode !== "no prior read") await change(add, initial)
      const next = mode === "concurrent" ? { ...updated, revision: 4 }
        : mode === "different id" ? { ...updated, questions: [...initial.questions.slice(0, 2), row("d", "When in 2025?")] }
          : mode === "mismatched text" ? { ...updated, questions: initial.questions }
            : mode === "other owner" ? { ...updated, owner: "someone else" }
              : mode === "ambiguous rows" ? { ...updated, questions: [...updated.questions, updated.questions[2]] }
                : updated
      const step = mode === "warning" ? { ...edit, result: { ...edit.result, warning: "private" } } : edit
      await change(step, next, mode === "stale event" ? initial : updated)
      const last = get("chat-transcript").lastElementChild!
      expect(last.textContent).toContain("Check the current draft")
      expect(last.textContent).not.toMatch(/Edited a question|updated|Before|After|private/)
      expect(last.querySelector("button")).toBeNull()
    },
  )

  it("warns about exclusions on the closed draft and the message's Save before a press", async () => {
    await render()
    const next = { ...initial, questions: [{ ...initial.questions[1], needs_facts: true }, initial.questions[0]] }
    await change({ tool: "ask_to_save", args: {}, result: { confirm: { action: "save", ...binding(next) } } }, next)
    expect(get("g1e-chat-workspace-toggle").textContent).toContain("1 needs correction")
    expect(get("chat-card").textContent).toContain("1 question will be left out")
    expect(drafts.save).not.toHaveBeenCalled()
    expect(turns).toHaveLength(1)
  })

  it("doesn't claim an edit or offer review when the tool's owner contradicts the fresh read", async () => {
    await render()
    await change(add, initial)
    await change({ ...edit, result: events({ ...updated, owner: "different" }) }, updated)
    expect(get("g1e-chat-edited-line")).toBeNull()
    expect(get("g1e-chat-review-questions")).toBeNull()
  })

  it.each(["source", "different target", "different version", "other row's grade", "other row's tools", "missing facts"])(
    "withholds the edit receipt when the evidence conflicts: %s", async (fault) => {
      await render()
      await change(add, initial)
      const fresh = structuredClone(updated) as Draft
      const reported = structuredClone(updated) as Draft
      if (fault === "source") reported.questions[1].expected_sources = [{ kind: "table_or_metric_view", ref: "demo.sample.flights" }]
      if (fault === "different target") fresh.benchmark_id = "another"
      if (fault === "different version") fresh.base_version = 7
      if (fault === "other row's grade") fresh.questions[0].needs_facts = true
      if (fault === "other row's tools") {
        fresh.questions[0].expected_tools = [{ name: "flight_count", kind: "tool" }]
        reported.questions[0].expected_tools = fresh.questions[0].expected_tools
      }
      if (fault === "missing facts") Reflect.deleteProperty(reported.questions[1], "expected_facts")
      await change({ ...edit, result: events(reported) }, fresh)
      expect(get("g1e-chat-edited-line")).toBeNull()
      expect(get("g1e-chat-review-questions")).toBeNull()
      expect(get("chat-transcript").textContent).toContain("Check the current draft")
    },
  )

  it("a refused or unbound add never claims that the requested count was written", async () => {
    await render()
    await change({ ...add, result: { error: "upstream" } }, null)
    expect(get("chat-tool-error").textContent).toContain("Check your draft")
    expect(get("chat-transcript").textContent).not.toMatch(/Nothing was changed|Not completed/)
    await change({ ...add, result: { offered: add.result.offered } }, initial)
    expect(get("chat-transcript").textContent).not.toContain("3 questions added")
    expect(get("chat-transcript").textContent).toContain("Check the current draft")
    expect(get("g1e-chat-review-questions")).toBeNull()
  })

  it("never points Try live at an obsolete offer after editing the same question id", async () => {
    await render()
    await change(add, initial)
    const live = async () => {
      await click("g1e-chat-workspace-toggle")
      const target = host.querySelector<HTMLButtonElement>('[data-question-id=c] [data-testid=g1e-chat-draft-try-live]')!
      await act(async () => target.click())
      return document.activeElement!
    }
    expect((await live()).textContent).toContain("When?")
    await change(edit, updated)
    const slot = await live()
    expect(slot.textContent).toContain("When in 2025?")
    expect(slot.querySelector("[data-testid=g1e-live-first-ask]")?.textContent).toContain("as you")
    expect(slot.querySelector("h3 svg[aria-hidden=true]")).toBeTruthy()
    expect(turns).toHaveLength(2)
    expect(drafts.save).not.toHaveBeenCalled()
  })

  it("keeps recent chats local and collapsible; at narrower widths only the existing menu remains", async () => {
    rememberRecentChat(localStorage, "writer", { id: "a".repeat(32), title: "Separate draft", at: "2026-12-01" })
    await render()
    await resize(1350)
    expect(get("g1e-chat-history")?.textContent).toContain("Separate draft")
    await click("g1e-chat-history-toggle")
    expect(get("g1e-chat-history").hidden).toBe(true)
    await resize(1100)
    expect(get("g1e-chat-history")).toBeNull()
    await click("g1e-chat-recent")
    expect(get("g1e-chat-recent-menu-option").textContent).toContain("Separate draft")
    expect(sessions.read).not.toHaveBeenCalled()
    expect(read).not.toHaveBeenCalled()
    expect(turns).toHaveLength(0)
  })
})
