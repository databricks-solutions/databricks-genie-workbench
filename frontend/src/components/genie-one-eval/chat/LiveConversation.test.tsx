// @vitest-environment jsdom
/** chat-3af: a conversation held live in Chat, saved as one draft item, and asked
 * again turn by turn. */
import { act, StrictMode } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { ChatNote, Draft, DraftTurn, LiveAskHandlers, LiveAskRequest } from "@/types"
import type { DraftClient } from "./draft-types"
import { LiveConversation } from "./LiveConversation"
import { CONVERSATION_TURNS_MAX, GOAL_MAX_CHARS, isGraded } from "./conversation"
import { QUESTION_MAX_CHARS, type LiveAskClient } from "./live-ask"
import { rememberThread } from "./thread-memory"
import { useDraft } from "./useDraft"
import { RIGHT_TEXT, WRONG_TEXT } from "./chat-copy"

vi.mock("@/hooks/useWorkspaceHost", () => ({ useWorkspaceHost: () => null }))

const D = "d0".repeat(16)
const RUN = "c0ffee00-feed-4ace-8bad-decafbad0001"
const CONV = "conv-abc123"

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  sessionStorage.clear()
  const kept = new Map<string, string>()
  vi.stubGlobal("localStorage", { getItem: (k: string) => kept.get(k) ?? null, setItem: (k: string, v: string) => { kept.set(k, v) },
    removeItem: (k: string) => { kept.delete(k) }, clear: () => kept.clear() })
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
  vi.unstubAllGlobals()
})

const q = (id: string) => host.querySelector<HTMLElement>(`[data-testid="${id}"]`)
const all = (id: string) => [...host.querySelectorAll<HTMLElement>(`[data-testid="${id}"]`)]

/** A live client the test answers by hand: each ask is held until `answer(i)` plays it through to done. */
function hand(conversationId: string | null = CONV) {
  const asks: { body: LiveAskRequest; h: LiveAskHandlers }[] = []
  const client: LiveAskClient & { asks: typeof asks; answer: (i: number) => Promise<void> } = {
    asks,
    stream: (body, h) => { asks.push({ body, h }); return () => {} },
    verdict: vi.fn(async (ref: string, body) => ({ ref, verdict: body.verdict, recorded: true, trace_id: "t" })) as never,
    current: vi.fn(async (ref: string) => ({ ref, verdict: null })) as never,
    answer: async (i: number) => {
      const { body, h } = asks[i]
      const ref = `${RUN}:${body.question_id}:1`
      await act(async () => {
        h.onStarted({ run_id: RUN, observation_ref: ref, question_id: body.question_id!, contamination: { possibly: false, marked_run_id: null } })
        h.onFinalAnswer({ text: `Answer to ${body.question}` })
        h.onDone({ observation_ref: ref, trace_id: `tr-${i}`, status: "completed", trace_status: "ok",
          ...(conversationId ? { conversation_id: conversationId } : {}) } as never)
      })
    },
  }
  return client
}

const question = (over: Partial<Draft["questions"][number]> = {}) =>
  ({ id: "q1", question: "What was net revenue last quarter?", expected_answer: null, expected_facts: [], expected_sources: [], ...over })
function draftClient(questions = [question()]): DraftClient & { edit: ReturnType<typeof vi.fn> } {
  const draft = (): Draft => ({ draft_id: D, name: "Chat questions", owner: "a", revision: 2, created_at: "", updated_at: "", questions })
  return { read: vi.fn(async () => draft()), edit: vi.fn(async () => ({ ...draft(), revision: 3 })), save: vi.fn(), startRun: vi.fn() } as never
}

function Harness({ live, drafts, notes, replay, keepGrade }: { live: LiveAskClient; drafts: DraftClient; notes: ChatNote[]; replay?: DraftTurn[]; keepGrade?: boolean }) {
  const actions = useDraft({ client: drafts, draftId: D, changed: 0, onNote: (n) => notes.push(n), onRun: () => {} })
  return <>
    <LiveConversation question="What was net revenue last quarter?" draftId={D} questionId="q1" client={live} draft={actions}
      sessionId="s1" onNote={(n) => notes.push(n)} replay={replay} keepGrade={keepGrade} />
    <textarea aria-label="Message the assistant" data-testid="assistant" />
  </>
}

async function render(live: LiveAskClient, drafts = draftClient(), replay?: DraftTurn[]) {
  const notes: ChatNote[] = []
  await act(async () => root.render(<Harness live={live} drafts={drafts} notes={notes} replay={replay} />))
  await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
  return notes
}

async function followUp(text: string) {
  if (!q("g1e-live-follow-up-input")) await act(async () => q("g1e-live-follow-up-open")!.click())
  const box = q("g1e-live-follow-up-input") as HTMLTextAreaElement
  await act(async () => {
    Object.getOwnPropertyDescriptor(HTMLTextAreaElement.prototype, "value")!.set!.call(box, text)
    box.dispatchEvent(new Event("input", { bubbles: true }))
  })
  await act(async () => q("g1e-live-follow-up-ask")!.click())
}

describe("a conversation held live", () => {
  it("opens a focused local follow-up only on request, preserving both drafts on collapse", async () => {
    const live = hand()
    await render(live)
    await act(async () => q("g1e-live-ask")!.click())
    await live.answer(0)
    const main = q("assistant") as HTMLTextAreaElement
    main.value = "An unrelated question"
    expect(host.querySelectorAll("textarea")).toHaveLength(1)
    const open = q("g1e-live-follow-up-open")!
    expect(open.textContent).toBe("Ask a follow-up")
    await act(async () => open.click())
    const field = q("g1e-live-follow-up-input") as HTMLTextAreaElement
    expect(document.activeElement).toBe(field)
    expect(field.labels?.[0].textContent).toContain("Follow up with Genie One as you")
    expect(field.maxLength).toBe(QUESTION_MAX_CHARS)
    expect(q("g1e-live-follow-up")?.textContent).toContain(question().question)
    expect((q("g1e-live-follow-up-ask") as HTMLButtonElement).disabled).toBe(true)
    await act(async () => {
      Object.getOwnPropertyDescriptor(HTMLTextAreaElement.prototype, "value")!.set!.call(field, "Compare with last year")
      field.dispatchEvent(new Event("input", { bubbles: true }))
    })
    await act(async () => field.dispatchEvent(new KeyboardEvent("keydown", { key: "Escape", bubbles: true })))
    expect(document.activeElement).toBe(open)
    expect(q("g1e-live-follow-up-input")).toBeNull()
    await act(async () => open.click())
    expect((q("g1e-live-follow-up-input") as HTMLTextAreaElement).value).toBe("Compare with last year")
    expect(live.asks).toHaveLength(1)
    await act(async () => q("g1e-live-follow-up-ask")!.click())
    expect(live.asks[1].body).toMatchObject({ conversation_id: CONV, question: "Compare with last year" })
    await live.answer(1)
    expect(q("g1e-live-follow-up-input")).toBeNull()
    expect(main.value).toBe("An unrelated question")
    expect(main.isConnected).toBe(true)
  })

  it("after an answer, a follow-up continues the same Genie One conversation, as its own turn", async () => {
    const live = hand()
    await render(live)
    await act(async () => q("g1e-live-ask")!.click())
    await live.answer(0)

    await followUp("And the quarter before?")

    expect(live.asks).toHaveLength(2)
    expect(live.asks[1].body.conversation_id).toBe(CONV)
    expect(live.asks[1].body.question).toBe("And the quarter before?")
    expect(live.asks[1].body.question_id).not.toBe(live.asks[0].body.question_id)
    expect(all("g1e-live-answer").map((c) => c.dataset.turn)).toEqual(["1", "2"])
  })

  it("an answer that names no Genie One conversation offers no follow-up", async () => {
    const live = hand(null)
    await render(live)
    await act(async () => q("g1e-live-ask")!.click())
    await live.answer(0)

    expect(q("g1e-live-follow-up-input")).toBeNull()
    expect(q("g1e-live-follow-up-open")).toBeNull()
  })

  it("doesn't attach a follow-up or offer to save when the draft reused the parent ID", async () => {
    const live = hand()
    const drafts = draftClient([question({ question: "An unrelated question" })])
    await render(live, drafts)
    await act(async () => q("g1e-live-ask")!.click())
    await live.answer(0)
    await followUp("Compare with the previous quarter?")
    await live.answer(1)
    expect(q("g1e-live-save-conversation")).toBeNull()
    await act(async () => all("g1e-live-right")[1].click())
    expect(live.verdict).toHaveBeenCalledTimes(1)
    expect(drafts.edit).not.toHaveBeenCalled()
  })

  it("each turn is graded as a single answer is: its own Right and Wrong, recorded against that turn's answer", async () => {
    const live = hand()
    await render(live)
    await act(async () => q("g1e-live-ask")!.click())
    await live.answer(0)
    await followUp("And the quarter before?")
    await live.answer(1)

    const turn2 = all("g1e-live-answer")[1]
    const wrong = [...turn2.querySelectorAll("button")].find((b) => b.textContent === WRONG_TEXT)!
    await act(async () => wrong.click())

    expect(live.verdict).toHaveBeenCalledWith(`${RUN}:${live.asks[1].body.question_id}:1`, expect.objectContaining({ verdict: "wrong" }))
  })

  it("a follow-up's Right attaches it to the question it follows as its next turn, and adds no question", async () => {
    const live = hand()
    const drafts = draftClient()
    await render(live, drafts)
    await act(async () => q("g1e-live-ask")!.click())
    await live.answer(0)
    await followUp("And the quarter before?")
    await live.answer(1)

    const right = [...all("g1e-live-answer")[1].querySelectorAll("button")].find((b) => b.textContent === RIGHT_TEXT)!
    await act(async () => right.click())

    expect(drafts.edit).toHaveBeenCalledWith(D, 2, [{ op: "add_turn", question_id: "q1", turn: 2,
      observation_ref: `${RUN}:${live.asks[1].body.question_id}:1` }])
    expect(drafts.edit.mock.calls.flatMap((c) => c[2] as { op: string }[]).some((e) => e.op === "add")).toBe(false)
  })

  it("a follow-up's Right still attaches after the draft is saved while the conversation is open", async () => {
    // Saving puts the question in the saved benchmark, so the parent starts passing keepGrade (Ask again). The
    // conversation already on screen keeps the mode it started in, so its next turn still attaches to the draft.
    const live = hand()
    const drafts = draftClient()
    const notes = await render(live, drafts)
    await act(async () => q("g1e-live-ask")!.click())
    await live.answer(0)
    await followUp("And the quarter before?")
    await act(async () => root.render(<Harness live={live} drafts={drafts} notes={notes} keepGrade />))
    await live.answer(1)

    const right = [...all("g1e-live-answer")[1].querySelectorAll("button")].find((b) => b.textContent === RIGHT_TEXT)!
    await act(async () => right.click())

    expect(drafts.edit).toHaveBeenCalledWith(D, 2, [{ op: "add_turn", question_id: "q1", turn: 2,
      observation_ref: `${RUN}:${live.asks[1].body.question_id}:1` }])
  })

  it("two or more answered turns save onto the question they follow, each turn it doesn't hold as its next turn, with the goal", async () => {
    const live = hand()
    const drafts = draftClient()
    const notes = await render(live, drafts)
    await act(async () => q("g1e-live-ask")!.click())
    await live.answer(0)
    expect(q("g1e-live-save-conversation")).toBeNull()  // one turn is a single question still
    await followUp("And the quarter before?")
    await live.answer(1)

    const goal = q("g1e-live-conversation-goal") as HTMLInputElement
    expect(goal.maxLength).toBe(GOAL_MAX_CHARS)
    expect(q("g1e-live-save-conversation")?.textContent).toBe("Save conversation as one question")
    expect(q("g1e-live-conversation-save")?.textContent).toMatch(/draft.*saved benchmark/i)
    await act(async () => {
      Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!.call(goal, "Compare two quarters")
      goal.dispatchEvent(new Event("input", { bubbles: true }))
    })
    await act(async () => q("g1e-live-save-conversation")!.click())

    const refs = live.asks.map((a) => `${RUN}:${a.body.question_id}:1`)
    // Turn 1 is the question itself, so the save attaches only turn 2, as the item's next turn, and no question is added.
    expect(drafts.edit).toHaveBeenCalledWith(D, 2, [{ op: "add_turn", question_id: "q1", turn: 2, observation_ref: refs[1],
      goal: "Compare two quarters" }])
    expect(notes).toContainEqual({ kind: "draft_edited", draft_id: D, revision: 3 })
  })

  it("stops offering follow-ups at the conversation's limit", async () => {
    const live = hand()
    await render(live)
    await act(async () => q("g1e-live-ask")!.click())
    await live.answer(0)
    for (let i = 1; i < CONVERSATION_TURNS_MAX; i++) {
      await followUp(`Follow-up ${i}?`)
      await live.answer(i)
    }

    expect(live.asks).toHaveLength(CONVERSATION_TURNS_MAX)
    expect(q("g1e-live-follow-up-input")).toBeNull()
    expect(q("g1e-live-follow-up-open")).toBeNull()
    expect(q("g1e-live-conversation-limit")?.textContent).toMatch(/new question/i)
    expect(q("g1e-live-save-conversation")).not.toBeNull()
  })
})

describe("a held conversation drawn again after a reload", () => {
  it("does not restore a previous question or its cached answer under a reused id", async () => {
    const live = hand()
    await render(live)
    await act(async () => q("g1e-live-ask")!.click())
    await live.answer(0)
    await act(async () => root.unmount())
    root = createRoot(host)
    rememberThread("s1", "q1.held", { key: "a", turns: [{ question: "Obsolete question?", questionId: "q1", ref: "old" }] })
    const read = vi.fn(async () => { throw new Error("should not read the old thread") })
    const again = { ...hand(), answer: read }
    await render(again)
    expect(read).not.toHaveBeenCalled()
    expect(host.textContent).not.toContain("Obsolete question")
    expect(q("g1e-live-final")).toBeNull()
    expect(q("g1e-live-ask")).not.toBeNull()
    expect(again.asks).toHaveLength(0)
  })

  it("a turn answered live is never read back: its own streamed answer (and its citations) stay", async () => {
    // 2026-12-22: the one read a streamed answer makes is its tool calls (the Used: line); the answer is never replaced.
    const read = vi.fn(async (ref: string) => ({ ref, run_id: RUN, question_id: ref.split(":")[1], question: null, status: "completed",
      answer: "Read back instead", citations: [], tool_calls: [{ service: "sales_mcp", tool: "lookup" }], error: null, conversation_id: CONV }))
    const live = hand()
    const play = live.answer  // the test's own player; the client's read-back (GET /ask/{ref}) is the same name
    live.answer = read as never
    await render(live as never)
    await act(async () => q("g1e-live-ask")!.click())
    await play(0)
    await act(async () => { await new Promise((r) => setTimeout(r, 0)) })

    expect(read.mock.calls.length).toBeLessThanOrEqual(1)
    expect(q("g1e-live-final")?.textContent).toContain("Answer to")
    expect(q("g1e-live-final")?.textContent).not.toContain("Read back instead")
  })

  it("keeps each turn's ref for the chat session, reads every answer back by its ref, and goes on from the last turn", async () => {
    localStorage.clear()
    const live = hand()
    await render(live)
    await act(async () => q("g1e-live-ask")!.click())
    await live.answer(0)
    await followUp("And the quarter before?")
    await live.answer(1)
    const refs = live.asks.map((a) => `${RUN}:${a.body.question_id}:1`)

    // A reload in a new tab: this tab's kept answers are gone; the thread's refs are read back from the server.
    await act(async () => root.unmount())
    sessionStorage.clear()
    root = createRoot(host)
    const read = vi.fn(async (ref: string) => ({ ref, run_id: RUN, question_id: ref.split(":")[1], question: null, status: "completed",
      answer: `Read back ${ref.split(":")[1]}`, citations: [], tool_calls: null, error: null, conversation_id: CONV }))
    const again = { ...hand(), answer: read }
    await render(again as never)

    expect(read.mock.calls.map((c) => c[0])).toEqual(refs)
    const cards = all("g1e-live-answer")
    expect(cards.map((c) => c.dataset.turn)).toEqual(["1", "2"])
    expect(cards[1].textContent).toContain("And the quarter before?")
    expect(cards[1].querySelector('[data-testid="g1e-live-final"]')?.textContent).toContain("Read back")
    expect(again.asks).toHaveLength(0)  // nothing is asked again
    expect(q("g1e-live-follow-up-open")).not.toBeNull()  // and the thread can go on, in the same conversation
    expect(all("g1e-live-announce").map((a) => a.textContent)).toEqual(["", ""])
    expect(q("g1e-live-save-conversation")).not.toBeNull()
  })

  it("does not repeat an interrupted follow-up on reload; a fresh press continues the parent's conversation", async () => {
    const live = hand()
    await render(live)
    await act(async () => q("g1e-live-ask")!.click())
    await live.answer(0)
    await followUp("Compare?")
    await act(async () => live.asks[1].h.onDrop())
    await act(async () => root.unmount())
    root = createRoot(host)
    const again = hand()
    await render(again)
    expect(again.asks).toHaveLength(0)
    expect(q("g1e-live-save-conversation")).toBeNull()
    expect(q("g1e-live-follow-up-open")).toBeNull()
    await act(async () => q("g1e-live-ask")!.click())
    expect(again.asks.map((a) => a.body)).toMatchObject([{ question: "Compare?", conversation_id: CONV }])
  })

  it("a failed restore offers a read retry, never a new ask or a premature save", async () => {
    rememberThread("s1", "q1.held", { key: "a", turns: [
      { question: question().question, questionId: "q1", ref: "r1" },
      { question: "Compare?", questionId: "q1.ca.t2", ref: "r2" },
    ] })
    const read = vi.fn(async (ref: string) => ({ ref, run_id: RUN, question_id: ref === "r1" ? "q1" : "q1.ca.t2", question: null,
      status: "completed" as const, answer: "Restored", citations: [], tool_calls: null, error: null, conversation_id: CONV }))
    read.mockRejectedValueOnce(new Error("unavailable"))
    const again = { ...hand(), answer: read }
    await render(again)
    expect(q("g1e-live-ask")).toBeNull()
    expect(q("g1e-live-save-conversation")).toBeNull()
    expect(q("g1e-live-follow-up-open")).toBeNull()
    await act(async () => q("g1e-live-read-retry")!.click())
    expect(read.mock.calls.flat()).toEqual(["r1", "r2", "r1"])
    expect(q("g1e-live-save-conversation")).not.toBeNull()
    expect(again.asks).toHaveLength(0)
  })
})

describe("Ask again live on a saved conversation", () => {
  const turns: DraftTurn[] = [
    { turn: 1, question: "What was net revenue last quarter?", expected_answer: "$4.2M", expected_facts: [], expected_sources: [], graded_by: "u" },
    { turn: 2, question: "And the quarter before?", expected_answer: null, expected_facts: [], expected_sources: [], needs_facts: true },
    { turn: 3, question: "So what was the growth?", expected_answer: null, expected_facts: [], expected_sources: [] },
  ]

  it("a replay only advances on a fresh complete answer; a saved prefix is not permission to ask", async () => {
    rememberThread("s1", "q1.replay", { key: "a", turns: [{ question: turns[0].question, questionId: "q1.ca.t1", ref: "r1" }] })
    const live = { ...hand(), answer: vi.fn(async () => ({ ref: "r1", run_id: RUN, question_id: "q1.ca.t1", question: null,
      status: "completed" as const, answer: "Restored", citations: [], tool_calls: null, error: null, conversation_id: CONV })) }
    await render(live, draftClient(), turns)
    expect(live.asks).toHaveLength(0)
    expect(q("g1e-live-announce")?.textContent).toBe("")
    expect(q("g1e-live-replay-paused")?.textContent).toContain("Replay paused")
    await act(async () => q("g1e-live-replay-resume")!.click())
    expect(live.asks.map((a) => a.body)).toMatchObject([{ question: turns[1].question, conversation_id: CONV }])
  })

  it("an incomplete middle turn never launches the next saved turn", async () => {
    const live = hand()
    await render(live, draftClient(), turns)
    await act(async () => q("g1e-live-ask")!.click())
    await live.answer(0)
    const { h, body } = live.asks[1]
    await act(async () => {
      h.onStarted({ run_id: RUN, observation_ref: "r2", question_id: body.question_id!, contamination: { possibly: false, marked_run_id: null } })
      h.onFinalAnswer({ text: "Partial answer" })
      h.onDone({ status: "incomplete", observation_ref: "r2", trace_id: null, trace_status: null, conversation_id: CONV })
    })
    expect(live.asks).toHaveLength(2)
    expect(host.textContent).toContain("incomplete")
    expect(q("g1e-live-replay-resume")).toBeNull()
    expect(all("g1e-live-announce")[1].textContent).toBe("")
  })

  it("a failed middle turn preserves evidence and only an explicit retry resumes replay", async () => {
    const live = hand()
    await render(live, draftClient(), turns)
    await act(async () => q("g1e-live-ask")!.click())
    await live.answer(0)
    const { h, body } = live.asks[1]
    await act(async () => {
      h.onStarted({ run_id: RUN, observation_ref: "r2", question_id: body.question_id!, contamination: { possibly: false, marked_run_id: null } })
      h.onFinalAnswer({ text: "Partial answer" })
      h.onDrop()
    })
    expect(live.asks).toHaveLength(2)
    expect(all("g1e-live-final")[1].textContent).toBe("Partial answer")
    expect(q("g1e-live-error")?.dataset.phase).toBe("dropped")
    expect(q("g1e-live-replay-resume")).toBeNull()
    await act(async () => q("g1e-live-ask-again")!.click())
    expect(live.asks[2].body).toEqual(body)
    await live.answer(2)
    expect(live.asks[3].body).toMatchObject({ question: turns[2].question, conversation_id: CONV })
    expect(all("g1e-live-answer")).toHaveLength(3)
  })

  it("replays once per turn under StrictMode, up to the limit, with mixed grades counted as ungraded", async () => {
    const live = hand()
    const replay = Array.from({ length: CONVERSATION_TURNS_MAX }, (_, i) => ({ ...turns[i % 3], turn: i + 1 }))
    expect(isGraded({ turns: replay, graded_by: "u" })).toBe(false)
    expect(isGraded({ turns: replay.map((t) => ({ ...t, graded_by: "u", needs_facts: false })) })).toBe(true)
    await act(async () => root.render(<StrictMode><Harness live={live} drafts={draftClient()} notes={[]} replay={replay} /></StrictMode>))
    expect(live.asks).toHaveLength(0)
    await act(async () => q("g1e-live-ask")!.click())
    for (let i = 0; i < replay.length; i++) {
      expect(live.asks).toHaveLength(i + 1)
      expect(live.asks[i].body.conversation_id).toBe(i === 0 ? undefined : CONV)
      await live.answer(i)
    }
    expect(live.asks.map((a) => a.body.question)).toEqual(replay.map((t) => t.question))
    expect(q("g1e-live-follow-up-open")).toBeNull()
    expect(q("g1e-live-save-conversation")).toBeNull()
  })

  it("replays its turns in order in one live conversation, each new answer beside the turn's earlier grade", async () => {
    const live = hand()
    await render(live, draftClient(), turns)
    await act(async () => q("g1e-live-ask")!.click())
    await live.answer(0)
    await live.answer(1)

    expect(live.asks.map((a) => a.body.question)).toEqual(turns.map((t) => t.question))
    expect(live.asks[1].body.conversation_id).toBe(CONV)
    expect(live.asks[2].body.conversation_id).toBe(CONV)
    const earlier = all("g1e-live-earlier-grade").map((e) => e.dataset.grade)
    expect(earlier).toEqual(["right", "wrong", "none"])
    expect(q("g1e-live-follow-up-input")).toBeNull()      // a replay asks the saved turns only
    expect(q("g1e-live-save-conversation")).toBeNull()
  })

  it("a replayed turn's verdict is feedback only: the saved conversation's grades are kept", async () => {
    const live = hand()
    const drafts = draftClient()
    await render(live, drafts, turns.slice(0, 2))
    await act(async () => q("g1e-live-ask")!.click())
    await live.answer(0)
    const right = [...all("g1e-live-answer")[0].querySelectorAll("button")].find((b) => b.textContent === RIGHT_TEXT)!
    await act(async () => right.click())

    expect(live.verdict).toHaveBeenCalled()
    expect(drafts.edit).not.toHaveBeenCalled()
  })
})
