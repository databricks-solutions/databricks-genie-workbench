// @vitest-environment jsdom
/** Chat 3 (C2r): the live answer card, on a local fake of stream. */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { findings, screenText } from "@/components/genie-one-eval/v2/quality-rules"
import type { ChatNote, Draft, StreamRefused } from "@/types"
import type { DraftClient } from "./draft-types"
import { LiveAnswerCard } from "./LiveAnswerCard"
import { answerScript, fakeLiveAsk } from "./live-ask-fake"
import {
  ACCEPT_NOT_YET_TEXT, LIVE_ANSWERED_TEXT, snippetNotKeptText, unavailableNotKeptText, LIVE_INVALID_TEXT, LIVE_TOO_LONG_TEXT, RIGHT_NOT_KEPT_UNTRACED_TEXT, VERDICT_FAILED_TEXT, VERDICT_NOT_WRITTEN_TEXT,
  VERDICT_NO_TRACE_TEXT, VERDICT_STORE_UNREACHABLE_TEXT, VERDICT_TRACE_PENDING_TEXT, WRONG_KEPT_UNTRACED_TEXT,
} from "./chat-copy"
import { LIVE_NOTES, LIVE_NOTE_KINDS } from "./live-notes"
import { QUESTION_MAX_CHARS, playLiveAsk, type LiveAskClient, type LiveAskEvent, type LiveAskHandlers, type LiveAskStarted } from "./live-ask"
import { useDraft } from "./useDraft"
import { LiveSlot } from "./LiveSlot"
import { liveSlotKey } from "./conversation"
import { loadMarkdown } from "@/components/agent-runtime/chat-ui/markdown-loader"
import type { AgentStream, AgentStreamHandlers } from "@/components/agent-runtime/rounds"
import { useAgentRounds } from "@/components/agent-runtime/useAgentRounds"
import { useWorkspaceHost } from "@/hooks/useWorkspaceHost"

vi.mock("@/hooks/useWorkspaceHost", () => ({ useWorkspaceHost: vi.fn(() => null) }))

const DRAFT = "d0".repeat(16)
const QUESTION = "What was revenue last quarter?"

let host: HTMLDivElement
let root: Root
let draft: Draft
let client: DraftClient & { edit: ReturnType<typeof vi.fn> }
let notes: ChatNote[]
/** chat-3ai: the notes the user's buttons sent, without the card's own live_asked and live_answered (on since api 1.130). */
const buttonNotes = () => notes.filter((n) => !LIVE_NOTE_KINDS.has(n.kind))
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  // chat-3r: each test's tab is new: no live answer kept from another test.
  const kept = new Map<string, string>()
  vi.stubGlobal("sessionStorage", { getItem: (k: string) => kept.get(k) ?? null, setItem: (k: string, v: string) => kept.set(k, v),
    removeItem: (k: string) => kept.delete(k) })
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
  vi.mocked(useWorkspaceHost).mockReturnValue(null)
  notes = []
  draft = {
    draft_id: DRAFT, name: "Finance questions", owner: "a", revision: 3, created_at: "", updated_at: "",
    questions: [{ id: "q1", question: QUESTION, expected_answer: null, expected_facts: [], expected_sources: [{ kind: "page", ref: "p-glossary" }] }],
  }
  client = {
    read: vi.fn(async () => draft),
    edit: vi.fn(async (_id: string, revision: number, edits) => ({ ...draft, revision: revision + 1, questions: [{ ...draft.questions[0], ...edits[0], op: undefined }] })),
    save: vi.fn(),
    startRun: vi.fn(),
  } as never
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
  vi.unstubAllGlobals()
})

const q = (id: string) => host.querySelector<HTMLElement>(`[data-testid="${id}"]`)
/** The fake plays one event a tick: wait for the whole script. */
const flush = () => act(async () => { for (let i = 0; i < 30; i++) await new Promise((r) => setTimeout(r, 5)) })

function Harness({ live, runId = null, onStarted, keepGrade, sessionId = "s1", stallMs, question = QUESTION, onOpenSetup }: { live: LiveAskClient; runId?: string | null; onStarted?: (s: LiveAskStarted) => void; keepGrade?: boolean; sessionId?: string; stallMs?: number; question?: string; onOpenSetup?: () => void }) {
  const actions = useDraft({ client, draftId: DRAFT, changed: 0, onNote: (n) => notes.push(n), onRun: () => {} })
  return <LiveAnswerCard question={question} draftId={DRAFT} questionId="q1" client={live} draft={actions} runId={runId} sessionId={sessionId}
    onStarted={onStarted} onNote={(n) => notes.push(n)} keepGrade={keepGrade} stallMs={stallMs} onOpenSetup={onOpenSetup} />
}

/** A stream the test drives by hand, to see the card mid-answer. */
function manual(): LiveAskClient & { emit: (e: LiveAskEvent) => void; drop: (refused?: StreamRefused) => void; bodies: unknown[];
  keepalive: () => void; aborted: number } {
  let handlers: LiveAskHandlers | null = null
  const bodies: unknown[] = []
  return {
    bodies,
    emit: (e) => playLiveAsk(handlers!, e),
    drop: (refused) => handlers!.onDrop(refused),
    keepalive: () => handlers!.onKeepalive?.(),
    aborted: 0,
    stream(body, h) { bodies.push(body); handlers = h; return () => { this.aborted += 1 } },
    verdict: vi.fn(),
    current: vi.fn(async (ref: string) => ({ ref, verdict: null, assessment_id: null, trace_id: null })),
  }
}

async function typeInto(el: HTMLInputElement, text: string) {
  await act(async () => {
    Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!.call(el, text)
    el.dispatchEvent(new Event("input", { bubbles: true }))
  })
}

describe("chat-3x: a live answer that goes quiet is never a spinner left turning", () => {
  // chat-3ad: the watchdog runs on a fake clock the test moves itself, so no load on the machine races its arm and fire.
  beforeEach(() => { vi.useFakeTimers({ toFake: ["setTimeout", "clearTimeout"] }) })
  afterEach(() => { vi.useRealTimers() })
  const pause = (ms: number) => act(async () => { await vi.advanceTimersByTimeAsync(ms) })

  it("a stream silent past the limit (not even a keepalive) is given up: it says so, with Ask again", async () => {
    const live = manual()
    await act(async () => root.render(<Harness live={live} stallMs={30} />))
    await act(async () => q("g1e-live-ask")!.click())
    const [started] = answerScript()
    await act(async () => live.emit(started))

    await pause(29)
    expect(live.aborted).toBe(0)  // just inside the limit, still waiting
    await pause(2)

    expect(live.aborted).toBe(1)
    expect(q("g1e-live-error")?.dataset.phase).toBe("dropped")
    expect(q("g1e-live-ask-again")).not.toBeNull()
    expect(q("g1e-live-answer")?.getAttribute("aria-busy")).toBeNull()
    expect(notes).toEqual([])
  })

  it("keepalives keep a slow answer alive", async () => {
    const live = manual()
    await act(async () => root.render(<Harness live={live} stallMs={50} />))
    await act(async () => q("g1e-live-ask")!.click())
    for (let i = 0; i < 4; i++) {
      await pause(30)
      await act(async () => live.keepalive())
    }

    expect(live.aborted).toBe(0)  // 120 ms in all, past the 50 ms limit, but never 50 ms without a keepalive
    expect(q("g1e-live-error")).toBeNull()
    await pause(49)
    expect(live.aborted).toBe(0)
    await pause(2)
    expect(live.aborted).toBe(1)  // the last keepalive armed the watch afresh, and it fires on time
  })

  it("a finished answer stops the watch", async () => {
    const live = manual()
    await act(async () => root.render(<Harness live={live} stallMs={30} />))
    await act(async () => q("g1e-live-ask")!.click())
    await act(async () => { for (const e of answerScript()) live.emit(e) })

    await pause(60)

    expect(live.aborted).toBe(0)
    expect(q("g1e-live-error")).toBeNull()
    expect(q("g1e-live-final")).not.toBeNull()
  })
})

describe("a personal Genie One thread", () => {
  async function finish(id: string | null, status: "completed" | "incomplete" = "completed") {
    const live = manual()
    await act(async () => root.render(<Harness live={live} />))
    await act(async () => q("g1e-live-ask")!.click())
    const events = answerScript()
    await act(async () => { live.emit(events[0]); live.emit(events[1]) })
    expect(q("g1e-live-thread")).toBeNull()
    await act(async () => {
      live.emit({ event: "final_answer", data: { text: "Revenue grew." } })
      live.emit({ event: "done", data: { observation_ref: "obs-1", trace_id: null, trace_status: null, status, conversation_id: id } })
    })
    return live
  }

  it("opens the completed answer's own thread as the user, including on reload, without another ask", async () => {
    vi.mocked(useWorkspaceHost).mockReturnValue("workspace.example.com")
    const live = await finish("thread_1-A")
    const href = "https://workspace.example.com/one/chat/threads/thread_1-A"
    const link = q("g1e-live-thread") as HTMLAnchorElement
    expect(link.textContent).toContain("Open in Genie One")
    expect(link.href).toBe(href)
    expect(link.target).toBe("_blank")
    expect(link.rel).toContain("noopener")
    expect(link.rel).toContain("noreferrer")
    await act(async () => root.unmount())
    root = createRoot(host)
    await act(async () => root.render(<Harness live={live} />))
    expect(q("g1e-live-thread")?.getAttribute("href")).toBe(href)
    expect(live.bodies).toHaveLength(1)
  })

  it.each([null, "", "../other", "x?aid=other", "x#other", "x\n", "x".repeat(129)])("omits invalid thread %s", async (id) => {
    vi.mocked(useWorkspaceHost).mockReturnValue("workspace.example.com")
    await finish(id)
    expect(q("g1e-live-thread")).toBeNull()
  })

  it("does not guess the host or link an unfinished response", async () => {
    await finish("thread")
    expect(q("g1e-live-thread")).toBeNull()
  })

  it("does not link an incomplete response", async () => {
    vi.mocked(useWorkspaceHost).mockReturnValue("workspace.example.com")
    await finish("thread", "incomplete")
    expect(q("g1e-live-thread")).toBeNull()
  })
})

describe("chat-3r: a live card read back on reload", () => {

  it("comes back with its recorded answer and sources, and its verdict read back, without asking again", async () => {
    const first = fakeLiveAsk(answerScript())
    await act(async () => root.render(<Harness live={first} />))
    await flush()
    await act(async () => q("g1e-live-ask")!.click())
    await flush()
    const answerText = q("g1e-live-final")?.textContent
    await act(async () => root.unmount())

    // The reload: a new card for the same question in the same session, with nothing asked yet.
    root = createRoot(host)
    const again = fakeLiveAsk(answerScript())
    again.current = vi.fn(async (ref: string) => ({ ref, verdict: "right" as const, assessment_id: "a-1", trace_id: "t" }))
    await act(async () => root.render(<Harness live={again} />))
    await flush()

    expect(again.asked).toEqual([])
    expect(q("g1e-live-final")?.textContent).toBe(answerText)
    expect(q("g1e-live-sources")).not.toBeNull()
    expect(again.current).toHaveBeenCalledWith("obs-1")
    expect(q("g1e-live-right")?.getAttribute("aria-pressed")).toBe("true")
    expect(q("g1e-live-ask")).toBeNull()
  })

  it("chat-3s: a screen reader hears the answer once, in plain words, when it's done; a card read back stays quiet", async () => {
    const live = manual()
    await act(async () => root.render(<Harness live={live} />))
    await act(async () => q("g1e-live-ask")!.click())
    const script = answerScript()
    await act(async () => { for (const e of script.slice(0, -1)) live.emit(e) })
    expect(q("g1e-live-announce")?.textContent).toBe("")  // still streaming
    await act(async () => live.emit(script.at(-1)!))
    const heard = q("g1e-live-announce")?.textContent ?? ""
    expect(heard.length).toBeGreaterThan(0)
    expect(heard).not.toContain("**")
    await act(async () => root.unmount())

    root = createRoot(host)
    await act(async () => root.render(<Harness live={fakeLiveAsk(answerScript())} />))
    await flush()
    expect(q("g1e-live-final")).not.toBeNull()
    expect(q("g1e-live-announce")?.textContent).toBe("")
  })

  it("chat-3aj (W7): it hears 'Genie One answered' and the headline only, never the sources footer or the rest", async () => {
    const live = manual()
    await act(async () => root.render(<Harness live={live} />))
    await act(async () => q("g1e-live-ask")!.click())
    const [started] = answerScript()
    const text = ["We ran **1,382** flights last quarter. Each leg counts as one flight, and transfers count twice.", "",
      "More detail follows here.", "", '<a id="source-b7-0-3"></a> **Source 3: Flight-Count Disambiguation**', "KNOWLEDGE_PAGE: p1"].join("\n")
    await act(async () => {
      live.emit(started)
      live.emit({ event: "final_answer", data: { text } } as never)
      live.emit({ event: "done", data: { observation_ref: "obs-1", trace_id: "tr-1", status: "completed", trace_status: "ok" } } as never)
    })

    expect(q("g1e-live-announce")?.textContent).toBe(`${LIVE_ANSWERED_TEXT} We ran 1,382 flights last quarter.`)
  })

  it("a card with nothing recorded starts blank, with Ask", async () => {
    const live = fakeLiveAsk(answerScript())
    await act(async () => root.render(<Harness live={live} />))
    await flush()

    expect(q("g1e-live-ask")).not.toBeNull()
    expect(q("g1e-live-final")).toBeNull()
  })

  it("another session's answer to the same question is not this card's", async () => {
    const first = fakeLiveAsk(answerScript())
    await act(async () => root.render(<Harness live={first} />))
    await flush()
    await act(async () => q("g1e-live-ask")!.click())
    await flush()
    await act(async () => root.unmount())

    root = createRoot(host)
    await act(async () => root.render(<Harness live={fakeLiveAsk(answerScript())} sessionId="s2" />))
    await flush()

    expect(q("g1e-live-final")).toBeNull()
  })

  it("Ask again live is a separate explicit choice, not the cached Try live answer", async () => {
    const first = manual()
    await act(async () => root.render(<Harness live={first} />))
    await act(async () => q("g1e-live-ask")!.click())
    await act(async () => { for (const event of answerScript()) first.emit(event) })
    await act(async () => root.unmount())
    root = createRoot(host)
    const again = manual()
    await act(async () => root.render(<Harness live={again} keepGrade />))
    expect(q("g1e-live-final")).toBeNull()
    expect(again.bodies).toHaveLength(0)
    await act(async () => q("g1e-live-ask")!.click())
    expect(again.bodies).toEqual([{ question: QUESTION, draft_id: DRAFT, question_id: "q1", session_id: "s1" }])
  })
})

describe("asking (C2r, CH2)", () => {
  it("a fact confirmed mid-stream goes alone; only after done can the next message carry both live notes", async () => {
    const live = manual()
    const onStarted = vi.fn()
    const turns: { body: Parameters<AgentStream>[0]; h: AgentStreamHandlers }[] = []
    const stream: AgentStream = (body, h) => { turns.push({ body, h }); return () => {} }
    function Panel() {
      const { send, tell } = useAgentRounds({ stream })
      const onNote = (note: ChatNote) => tell(note, { now: !LIVE_NOTE_KINDS.has(note.kind) })
      const actions = useDraft({ client, draftId: DRAFT, changed: 0, onNote, onRun: () => {} })
      return <>
        <LiveAnswerCard question={QUESTION} draftId={DRAFT} questionId="q1" client={live} draft={actions}
          onStarted={onStarted} onNote={onNote} />
        <button data-testid="confirm" onClick={() => void actions.confirmFact("q1", "4200000")}>Confirm fact</button>
        <button data-testid="send" onClick={() => send("What next?")}>Send</button>
      </>
    }
    await act(async () => root.render(<Panel />))
    await act(async () => q("g1e-live-ask")!.click())
    const events = answerScript({ end: "incomplete" })
    await act(async () => { for (const e of events.slice(0, -1)) live.emit(e) })
    expect(onStarted).toHaveBeenCalledWith(events[0].data)
    expect(turns).toHaveLength(0)
    await act(async () => q("confirm")!.click())
    expect(client.edit).toHaveBeenCalledOnce()
    expect(turns[0].body.notes).toEqual([{ kind: "fact_confirmed", draft_id: DRAFT, question_id: "q1" }])

    await act(async () => live.emit(events.at(-1)!))
    await act(async () => turns[0].h.onEvent({ event: "done", data: { needs_continuation: false } }))
    expect(turns).toHaveLength(1)
    await act(async () => q("send")!.click())
    expect(turns[1].body.notes).toEqual([
      { kind: "live_asked", question_id: "q1", observation_ref: "obs-1" },
      { kind: "live_answered", question_id: "q1", observation_ref: "obs-1", status: "incomplete" },
    ])
  })

  it.each(["error", "drop"])("a live %s leaves no answer reference for a later turn, even after a late done", async (end) => {
    const live = manual()
    await act(async () => root.render(<Harness live={live} />))
    await act(async () => q("g1e-live-ask")!.click())
    await act(async () => {
      live.emit(answerScript()[0])
      if (end === "drop") live.drop()
      else live.emit(answerScript({ end: "error" }).at(-1)!)
      live.emit(answerScript().at(-1)!)
    })
    expect(notes).toEqual([])
  })

  it("focus and revisiting the registered offer never send; the first press starts one live request", async () => {
    const live = manual()
    const slot = liveSlotKey("q1", false)
    const register = vi.fn()
    const draw = () => <LiveSlot slot={slot} register={register} label={QUESTION}><Harness live={live} /></LiveSlot>
    await act(async () => root.render(draw()))
    const node = q("g1e-chat-live-slot")!
    expect(register).toHaveBeenCalledWith(slot, node)
    node.focus()
    await act(async () => root.render(draw()))
    expect(document.activeElement).toBe(node)
    expect(register).toHaveBeenCalledTimes(1)
    expect(node.querySelector("h3")?.textContent).toBe("Ready to ask Genie One")
    expect(node.textContent).toContain(QUESTION)
    expect(q("g1e-live-first-ask")?.textContent).toMatch(/as you.*your access.*history.*influenced/i)
    expect(live.bodies).toHaveLength(0)
    await act(async () => q("g1e-live-ask")!.click())
    const waiting = node.textContent
    await act(async () => live.keepalive())
    expect(node.textContent).toBe(waiting)
    await act(async () => { for (const event of answerScript()) live.emit(event) })
    node.focus()
    await act(async () => root.render(draw()))
    expect(live.bodies).toHaveLength(1)
  })

  it("says Genie One answers as the user before the first ask, and asks only when the user presses Ask", async () => {
    const live = fakeLiveAsk(answerScript())
    await act(async () => root.render(<Harness live={live} />))
    await flush()

    expect(q("g1e-live-first-ask")?.textContent).toContain("answers as you")
    expect(live.asked).toEqual([])
    await act(async () => q("g1e-live-ask")!.click())

    expect(live.asked).toEqual([{ question: QUESTION, draft_id: DRAFT, question_id: "q1", session_id: "s1" }])
    expect(q("g1e-live-first-ask")).toBeNull()
  })

  it("streams the commentary, replacing each item, then the final answer replaces it in place, never appended", async () => {
    const live = manual()
    await act(async () => root.render(<Harness live={live} />))
    await act(async () => q("g1e-live-ask")!.click())
    const [started, c0, c0b, , c1, , , , f1, f2, done] = answerScript()

    await act(async () => { live.emit(started); live.emit(c0) })
    expect(q("g1e-live-commentary")?.textContent).toBe("Looking for revenue…")
    expect(q("g1e-live-commentary")?.querySelector('svg[aria-hidden="true"]')).toBeTruthy()
    await act(async () => { live.emit(c0b); live.emit(c1) })
    await act(async () => live.emit({ event: "commentary", data: { index: 3, text: " " } }))
    expect(q("g1e-live-commentary")?.textContent).toBe("Summing net amounts for last quarter.")
    expect(q("g1e-live-commentary")?.closest('[aria-live="polite"]')).toBeNull()
    expect(q("g1e-live-steps")?.querySelector("li")?.textContent).toBe("Looking for revenue in the sales tables.")
    expect(q("g1e-live-answer")?.getAttribute("aria-busy")).toBe("true")

    await act(async () => live.emit(f1))
    expect(q("g1e-live-final")?.textContent).toBe("Revenue last quarter was")
    await act(async () => { live.emit(f2); live.emit(done) })
    expect(q("g1e-live-final")?.textContent).toBe("Revenue last quarter was $4.2M, up 8% on the quarter before.")
    expect(q("g1e-live-commentary")).toBeNull()
    expect(q("g1e-live-steps")?.querySelectorAll("li")).toHaveLength(2)
    expect(q("g1e-live-final")!.compareDocumentPosition(q("g1e-live-steps")!) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
    expect(q("g1e-live-answer")?.getAttribute("aria-busy")).toBeNull()
  })

  it("keeps a table local, the first source visible and a keyboard shortcut to grading past the evidence", async () => {
    const live = manual()
    await act(async () => root.render(<Harness live={live} />))
    await act(async () => q("g1e-live-ask")!.click())
    expect(q("g1e-live-sources")).toBeNull()
    const events = answerScript()
    await act(async () => {
      await loadMarkdown()
      live.emit(events[0])
      for (let i = 0; i < 6; i++) {
        live.emit({ event: "citation", data: { kind: "web", ref: `s${i}`, label: `Source ${i}`, url: `https://example.org/${i}`, names_a_source: true } })
      }
      live.emit({ event: "final_answer", data: { text: `| Quarter | Amount |\n| --- | --- |\n${"| Q1 | 12 |\n".repeat(50)}` } })
      live.emit(events.at(-1)!)
    })
    expect(q("g1e-live-final")?.querySelector("table")?.parentElement?.className).toContain("overflow-x-auto")
    const sources = q("g1e-live-sources")!
    expect(sources.querySelector("a")?.textContent).toBe("Source 0")
    expect(sources.querySelector("a")?.closest("details")).toBeNull()
    expect(sources.querySelector("details")?.textContent).toContain("Source 5")
    expect(sources.querySelector("details")?.textContent).toContain("example.org, external")
    const skip = q("g1e-live-skip-evidence")!
    await act(async () => skip.click())
    expect(document.activeElement?.contains(q("g1e-live-right"))).toBe(true)
    expect(document.activeElement).not.toBe(document.body)
  })

  it("keeps partial text beside the drop without announcing completion or claiming there were no sources", async () => {
    const live = manual()
    await act(async () => root.render(<Harness live={live} />))
    await act(async () => q("g1e-live-ask")!.click())
    await act(async () => {
      live.emit(answerScript()[0])
      live.emit({ event: "final_answer", data: { text: "So far" } })
      live.drop()
    })
    expect(q("g1e-live-final")?.textContent).toBe("So far")
    expect(q("g1e-live-error")?.getAttribute("role")).toBe("alert")
    expect(q("g1e-live-announce")?.textContent).toBe("")
    expect(q("g1e-live-sources")).toBeNull()
    expect(q("g1e-live-right")).toBeNull()
  })

  it("shows each source as it's cited, once, and never a citation that names no source", async () => {
    const live = manual()
    await act(async () => root.render(<Harness live={live} />))
    await act(async () => q("g1e-live-ask")!.click())
    const script = answerScript()

    await act(async () => { for (const e of script.slice(0, 4)) live.emit(e) })
    expect(q("g1e-live-sources")?.textContent).toBe("Sources: sales.orders")
    await act(async () => { for (const e of script.slice(4)) live.emit(e) })
    expect(q("g1e-live-sources")?.textContent).toBe("Sources: sales.orders, Sales agent")
    expect(host.textContent).not.toContain("A search result")
  })

  it("an answer citing nothing says so once it's done", async () => {
    const script = answerScript().filter((e) => e.event !== "citation")
    await act(async () => root.render(<Harness live={fakeLiveAsk(script)} />))
    await act(async () => q("g1e-live-ask")!.click())
    await flush()

    expect(q("g1e-live-sources")?.textContent).toBe("Cited no sources")
  })

  it("a possibly influenced answer says so, above the answer", async () => {
    await act(async () => root.render(<Harness live={fakeLiveAsk(answerScript({ possibly: true }))} />))
    await act(async () => q("g1e-live-ask")!.click())
    await flush()

    const notice = q("g1e-live-contaminated")
    expect(notice?.textContent).toContain("may not be independent")
    expect((notice?.compareDocumentPosition(q("g1e-live-final")!) ?? 0) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
  })

  it("an answer that isn't possibly influenced says nothing of it", async () => {
    await act(async () => root.render(<Harness live={fakeLiveAsk(answerScript())} />))
    await act(async () => q("g1e-live-ask")!.click())
    await flush()

    expect(q("g1e-live-contaminated")).toBeNull()
  })

  it("an incomplete answer says so", async () => {
    await act(async () => root.render(<Harness live={fakeLiveAsk(answerScript({ end: "incomplete" }))} />))
    await act(async () => q("g1e-live-ask")!.click())
    await flush()

    expect(host.textContent).toContain("this answer is incomplete")
    expect(q("g1e-live-announce")?.textContent).toBe("")
  })

  it("an error shows its message, never its code, and offers Ask again", async () => {
    const live = fakeLiveAsk(answerScript({ end: "error" }))
    await act(async () => root.render(<Harness live={live} />))
    await act(async () => q("g1e-live-ask")!.click())
    await flush()

    expect(q("g1e-live-error")?.textContent).toBe("Genie One couldn't finish this answer.")
    expect(host.textContent).not.toContain("GENIE_ONE_FAILED")
    expect(q("g1e-live-right")).toBeNull()
    await act(async () => q("g1e-live-ask-again")!.click())
    expect(live.asked).toHaveLength(2)
  })

  it("chat-3r: an error whose message is the server's raised text shows plain words instead, with Ask again", async () => {
    const live = manual()
    await act(async () => root.render(<Harness live={live} />))
    await act(async () => q("g1e-live-ask")!.click())
    const [started] = answerScript()
    await act(async () => {
      live.emit(started)
      live.emit({ event: "error", data: { code: "GENIE_ONE_FAILED", message: "Error code: 502 - {'error': 'upstream'} RuntimeError" } } as never)
    })

    expect(q("g1e-live-error")?.textContent).not.toMatch(/Error code|RuntimeError|\{/)
    expect(q("g1e-live-ask-again")).not.toBeNull()
  })

  it("CW8a: a request refused before its stream began (no started) is an error, never the answer stopping", async () => {
    const live = fakeLiveAsk([], { drop: true })
    await act(async () => root.render(<Harness live={live} />))
    await act(async () => q("g1e-live-ask")!.click())
    await flush()

    expect(q("g1e-live-error")?.getAttribute("data-phase")).toBe("error")
    expect(q("g1e-live-error")?.textContent).not.toContain("stopped coming")
    expect(q("g1e-live-ask-again")).not.toBeNull()
  })

  it("request u: a refused ask shows the route's own words when it gives them", async () => {
    const live = manual()
    await act(async () => root.render(<Harness live={live} />))
    await act(async () => q("g1e-live-ask")!.click())

    await act(async () => live.drop({ status: 503, message: "No SQL warehouse is set for Genie One Eval." }))

    expect(q("g1e-live-error")?.getAttribute("data-phase")).toBe("error")
    expect(q("g1e-live-error")?.textContent).toBe("No SQL warehouse is set for Genie One Eval.")
  })

  it.each([401, 404, 422, 503])("request u: a refusal (%i) without words gets its own words", async (status) => {
    const live = manual()
    await act(async () => root.render(<Harness live={live} />))
    await act(async () => q("g1e-live-ask")!.click())

    await act(async () => live.drop({ status, message: "" }))

    expect(q("g1e-live-error")?.getAttribute("data-status")).toBe(String(status))
    expect(q("g1e-live-error")?.textContent).not.toBe("")
  })

  it("chat-3ab: the route's 422 is said in plain words, never the framework's validation text", async () => {
    const live = manual()
    await act(async () => root.render(<Harness live={live} />))
    await act(async () => q("g1e-live-ask")!.click())

    await act(async () => live.drop({ status: 422, message: "String should have at most 2000 characters" }))

    expect(q("g1e-live-error")?.textContent).toBe(LIVE_INVALID_TEXT)
    expect(q("g1e-live-ask-again")).not.toBeNull()
  })

  it("chat-3ab (lane B19): a question over the bound is refused in words with nothing sent", async () => {
    const live = manual()
    await act(async () => root.render(<Harness live={live} question={"x".repeat(QUESTION_MAX_CHARS + 1)} />))

    await act(async () => q("g1e-live-ask")!.click())

    expect(live.bodies).toEqual([])
    expect(q("g1e-live-error")?.textContent).toBe(LIVE_TOO_LONG_TEXT)
  })

  it("chat-3ab: a question at the bound is asked", async () => {
    const live = manual()
    await act(async () => root.render(<Harness live={live} question={"x".repeat(QUESTION_MAX_CHARS)} />))

    await act(async () => q("g1e-live-ask")!.click())

    expect(live.bodies).toHaveLength(1)
    expect(q("g1e-live-error")).toBeNull()
  })

  it("a dropped stream says the answer stopped and offers Ask again", async () => {
    await act(async () => root.render(<Harness live={fakeLiveAsk(answerScript().slice(0, 3), { drop: true })} />))
    await act(async () => q("g1e-live-ask")!.click())
    await flush()

    expect(q("g1e-live-error")?.getAttribute("data-phase")).toBe("dropped")  // it began, then broke
    expect(q("g1e-live-ask-again")).not.toBeNull()
  })

  it("hands the session's run up, and a later ask names it", async () => {
    const onStarted = vi.fn()
    const live = fakeLiveAsk(answerScript())
    await act(async () => root.render(<Harness live={live} runId="run-i1" onStarted={onStarted} />))
    await act(async () => q("g1e-live-ask")!.click())
    await flush()

    expect(onStarted).toHaveBeenCalledWith(expect.objectContaining({ run_id: "run-i1", observation_ref: "obs-1" }))
    expect(live.asked[0]).toMatchObject({ run_id: "run-i1" })
  })
})

describe("fresh observations for saved questions", () => {
  it("isolates a replay and its retry from earlier attempts, even if the first answer finishes late", async () => {
    const attempts: LiveAskHandlers[] = []
    const live = manual()
    live.stream = (body, h) => { live.bodies.push(body); attempts.push(h); return () => {} }
    live.verdict = vi.fn(fakeLiveAsk([]).verdict)
    await act(async () => root.render(<Harness live={live} runId="previous" keepGrade />))
    await act(async () => q("g1e-live-ask")!.click())
    await act(async () => {
      playLiveAsk(attempts[0], answerScript()[0])
      attempts[0].onDrop()
    })
    await act(async () => root.render(<Harness live={live} runId="run-i1" keepGrade />))
    await act(async () => q("g1e-live-ask-again")!.click())
    expect(live.bodies).toHaveLength(2)
    for (const body of live.bodies) expect(body).not.toHaveProperty("run_id")
    await act(async () => {
      for (const e of answerScript()) {
        if (e.event === "started") e.data.run_id = "run-i2"
        if (e.event === "started" || e.event === "done") e.data.observation_ref = "obs-2"
        playLiveAsk(attempts[1], e)
      }
      for (const e of answerScript().slice(1)) playLiveAsk(attempts[0], e)
    })
    await act(async () => q("g1e-live-right")!.click())
    expect(live.verdict).toHaveBeenCalledWith("obs-2", expect.objectContaining({ verdict: "right" }))
    expect(client.edit).not.toHaveBeenCalled()
  })

  it("does not offer a verdict or send notes if completion names a different answer", async () => {
    const live = manual()
    await act(async () => root.render(<Harness live={live} keepGrade />))
    await act(async () => q("g1e-live-ask")!.click())
    await act(async () => {
      for (const e of answerScript()) {
        if (e.event === "done") e.data.observation_ref = "other"
        live.emit(e)
      }
    })
    expect(q("g1e-live-right")).toBeNull()
    expect(q("g1e-live-ask-again")).not.toBeNull()
    expect(notes).toEqual([])
  })
})

describe("the user's verdict and corrections (CH4)", () => {
  async function answered(options: Parameters<typeof fakeLiveAsk>[1] = {}) {
    const live = fakeLiveAsk(answerScript(), options)
    await act(async () => root.render(<Harness live={live} />))
    await flush()
    await act(async () => q("g1e-live-ask")!.click())
    await flush()
    return live
  }

  it("no verdict or correction button until the answer is done", async () => {
    const live = manual()
    await act(async () => root.render(<Harness live={live} />))
    await act(async () => q("g1e-live-ask")!.click())
    await act(async () => { for (const e of answerScript().slice(0, -1)) live.emit(e) })

    for (const id of ["g1e-live-right", "g1e-live-wrong", "g1e-live-fix-sources", "g1e-live-fix-facts"]) expect(q(id)).toBeNull()
  })

  it("Right records the verdict on the ask's observation; the same again says it was already said", async () => {
    const live = await answered()

    await act(async () => q("g1e-live-right")!.click())
    expect(live.verdicts).toEqual([{ ref: "obs-1", body: { verdict: "right" } }])
    expect(q("g1e-live-verdict-said")?.textContent).toBe("Feedback recorded: Right.")
    expect(q("g1e-live-right")?.getAttribute("aria-pressed")).toBe("true")
    await act(async () => q("g1e-live-right")!.click())
    expect(q("g1e-live-verdict-said")?.textContent).toBe("You'd already said Right.")
    await act(async () => q("g1e-live-wrong")!.click())
    expect(live.verdicts.at(-1)).toEqual({ ref: "obs-1", body: { verdict: "wrong" } })
    expect(q("g1e-live-verdict-said")?.textContent).toBe("Feedback recorded: Wrong.")
    // api 1.92: each recorded verdict is told to the chat; the repeat, recorded false, isn't.
    expect(buttonNotes()).toEqual([
      { kind: "verdict_recorded", observation_ref: "obs-1", verdict: "right" },
      { kind: "verdict_recorded", observation_ref: "obs-1", verdict: "wrong" }])
  })

  it("chat-3ah (C4; on since api 1.130): the card tells the chat it asked, then that Genie One answered", async () => {
    await answered()

    expect(notes).toEqual([
      { kind: "live_asked", question_id: "q1", observation_ref: "obs-1" },
      { kind: "live_answered", question_id: "q1", observation_ref: "obs-1", status: "completed" },
    ])
  })

  it("chat-3ah (C4): with the live notes switched off, the card sends none", async () => {
    LIVE_NOTES.on = false
    try {
      await answered()
    } finally {
      LIVE_NOTES.on = true
    }

    expect(notes.filter((n) => LIVE_NOTE_KINDS.has(n.kind))).toEqual([])
  })

  it("chat-3ah (C3): a pressed verdict shows pending on that button only; the other stays pressable", async () => {
    const live = manual()
    live.verdict = vi.fn(() => new Promise(() => {})) as never  // the verdict never lands, as on dev
    await act(async () => root.render(<Harness live={live} />))
    await act(async () => q("g1e-live-ask")!.click())
    await act(async () => { for (const e of answerScript()) live.emit(e) })

    await act(async () => q("g1e-live-right")!.click())

    expect(q("g1e-live-right")?.getAttribute("aria-busy")).toBe("true")
    expect(q("g1e-live-right")?.textContent).toBe("Right")
    expect(q("g1e-verdict-status")?.textContent).toBe("Recording feedback: Right…")
    expect((q("g1e-live-wrong") as HTMLButtonElement).disabled).toBe(false)
    expect(q("g1e-live-wrong")?.getAttribute("aria-busy")).toBeNull()
  })

  it.each([[500, VERDICT_FAILED_TEXT], [502, VERDICT_NOT_WRITTEN_TEXT]])(
    "chat-3ah (C3): a verdict that fails (%i) says what happened and what to do next, and both buttons work again", async (status, words) => {
      const live = manual()
      live.verdict = vi.fn(async () => { throw Object.assign(new Error("x"), { status }) }) as never
      await act(async () => root.render(<Harness live={live} />))
      await act(async () => q("g1e-live-ask")!.click())
      await act(async () => { for (const e of answerScript()) live.emit(e) })

      await act(async () => q("g1e-live-right")!.click())

      expect(q("g1e-live-verdict-said")?.textContent).toBe(words)
      expect((q("g1e-live-right") as HTMLButtonElement).disabled).toBe(false)
      expect((q("g1e-live-wrong") as HTMLButtonElement).disabled).toBe(false)
    })

  it.each([["right", "g1e-live-right"], ["wrong", "g1e-live-wrong"]])(
    "RM1: asked again live, a %s verdict is recorded but the saved grade stays: nothing in the draft is edited", async (verdict, button) => {
      const live = fakeLiveAsk(answerScript())
      await act(async () => root.render(<Harness live={live} keepGrade />))
      await flush()
      await act(async () => q("g1e-live-ask")!.click())
      await flush()

      await act(async () => q(button)!.click())
      await flush()

      expect(live.verdicts.map((v) => v.body.verdict)).toEqual([verdict])
      expect(client.edit).not.toHaveBeenCalled()
      expect(buttonNotes()).toEqual([{ kind: "verdict_recorded", observation_ref: "obs-1", verdict }])
    })

  it("ADR-112: a Right verdict keeps the answer (accept_answer) and says which cited sources it didn't keep", async () => {
    client.edit.mockImplementation(async (_id: string, revision: number) => ({ ...draft, revision: revision + 1,
      dropped_citations: [{ question_id: "q1", kind: "web", ref: "https://example.com/q" }] }))
    await answered()

    await act(async () => q("g1e-live-right")!.click())

    expect(client.edit).toHaveBeenCalledWith(DRAFT, 3, [{ op: "accept_answer", question_id: "q1", observation_ref: "obs-1" }])
    expect(q("g1e-answer-kept")?.textContent).toContain("https://example.com/q")
  })

  it("ADR-112: a Right verdict the server won't keep says why, in words", async () => {
    client.edit.mockRejectedValueOnce(Object.assign(new Error("verdict_not_right"), { status: 409 }))
    await answered()

    await act(async () => q("g1e-live-right")!.click())

    expect(q("g1e-answer-kept")?.getAttribute("role")).toBe("alert")
    expect(q("g1e-answer-kept")?.textContent).not.toContain("verdict_not_right")
  })

  describe("W4-3, W4-5: a source that can't be kept is said in words, never as an anchor", () => {
    const ID = "6f1c2d3e-0000-4000-8000-00000000b001"
    const TEXT = [
      `Revenue was **$4.2M** [Airline Flight Operations](#source-${ID}-0-2), by the flight-count rule [Flight-Count Disambiguation](#source-${ID}-0-3) [Knowledge snippet](#source-${ID}-0-4).`,
      "",
      `<a id="source-${ID}-0-2"></a>`, "Source 2: Airline Flight Operations", `GENIE_SPACE: ${"0123456789abcdef".repeat(2)}`, "",
      `<a id="source-${ID}-0-3"></a>`, "Source 3: Flight-Count Disambiguation", "This source is unavailable in this response.", "",
      `<a id="source-${ID}-0-4"></a>`, "Source 4: Knowledge snippet", "A flight counts once per leg flown.", "Diverted legs count at their landing.",
    ].join("\n")
    // The usual script, its answer this text, a snippet cited after the web page.
    const script = (): LiveAskEvent[] => answerScript().map((e) => (e.event === "final_answer" ? { ...e, data: { text: TEXT } } : e))
      .flatMap((e) => (e.event === "citation" && e.data.kind === "web"
        ? [e, { event: "citation", data: { kind: "snippet", ref: `${ID}-0-4`, label: "Knowledge snippet", url: `#source-${ID}-0-4`, names_a_source: true } } as LiveAskEvent]
        : [e]))

    it("a Right's dropped sources: the unavailable one by its name, the snippet by its first line", async () => {
      client.edit.mockImplementation(async (_id: string, revision: number) => ({ ...draft, revision: revision + 1, dropped_citations: [
        { question_id: "q1", kind: "unknown", ref: `#source-${ID}-0-3` }, { question_id: "q1", kind: "snippet", ref: `${ID}-0-4` }] }))
      const live = fakeLiveAsk(script())
      await act(async () => root.render(<Harness live={live} />))
      await flush()
      await act(async () => q("g1e-live-ask")!.click())
      await flush()

      await act(async () => q("g1e-live-right")!.click())
      await flush()

      const said = q("g1e-answer-kept")!.textContent ?? ""
      expect(said).toContain(unavailableNotKeptText("Flight-Count Disambiguation"))
      // The snippet's opening words, one line and an ellipsis; its full text is behind "Show the snippet".
      expect(said).toContain(snippetNotKeptText("A flight counts once per leg flown…"))
      expect(said).not.toContain("Diverted legs count")
      expect(said).not.toContain("source-")
      expect(said).not.toContain(ID)
    })

    it("Fix sources never offers a snippet: it has no lasting ID to expect", async () => {
      const live = fakeLiveAsk(script())
      await act(async () => root.render(<Harness live={live} />))
      await flush()
      await act(async () => q("g1e-live-ask")!.click())
      await flush()

      await act(async () => q("g1e-live-fix-sources")!.click())

      const options = [...host.querySelectorAll<HTMLElement>("[data-testid='g1e-live-source-option']")].map((o) => o.parentElement?.textContent ?? "")
      expect(options.length).toBeGreaterThan(0)
      expect(options.some((o) => o.includes("Knowledge snippet"))).toBe(false)
    })
  })

  it("L3-38: once the answer arrives, the card says the next step is to grade it, until it's graded", async () => {
    client.edit.mockImplementation(async (_id: string, revision: number) => ({ ...draft, revision: revision + 1 }))
    await answered()

    expect(q("g1e-live-grade-next")).not.toBeNull()
    expect(q("g1e-live-grade-next")!.textContent).toBe("Is this answer right?")
    await act(async () => q("g1e-live-right")!.click())
    await flush()

    expect(q("g1e-live-grade-next")).toBeNull()
  })

  it("L3-34: a keep refused right after your own Right says it isn't kept yet, and its retry keeps it", async () => {
    client.edit.mockRejectedValueOnce(Object.assign(new Error("verdict_not_right"), { status: 409 }))
    client.edit.mockImplementationOnce(async (_id: string, revision: number) => ({ ...draft, revision: revision + 1 }))
    await answered()

    await act(async () => q("g1e-live-right")!.click())

    expect(q("g1e-answer-kept")?.textContent).toBe(ACCEPT_NOT_YET_TEXT)
    await act(async () => q("g1e-answer-keep-retry")!.click())
    await flush()

    expect(client.edit).toHaveBeenLastCalledWith(DRAFT, 3, [{ op: "accept_answer", question_id: "q1", observation_ref: "obs-1" }])
    expect(q("g1e-answer-kept")?.textContent).toBe("Expected answer kept in your draft.")
    expect(q("g1e-answer-keep-retry")).toBeNull()
  })

  it("ADR-112 (BM2): a Wrong verdict marks the question as waiting for facts, and it says so", async () => {
    client.edit.mockImplementation(async (_id: string, revision: number, edits: { needs_facts?: boolean }[]) => ({
      ...draft, revision: revision + 1, questions: [{ ...draft.questions[0], needs_facts: edits[0].needs_facts === true }] }))
    await answered()

    await act(async () => q("g1e-live-wrong")!.click())

    expect(client.edit).toHaveBeenCalledWith(DRAFT, 3, [{ op: "edit", question_id: "q1", needs_facts: true }])
    expect(q("g1e-answer-needs-facts")).not.toBeNull()
  })

  it.each([[404, "Only the person who asked"], [409, VERDICT_NO_TRACE_TEXT], [502, VERDICT_NOT_WRITTEN_TEXT], [500, VERDICT_FAILED_TEXT]])(
    "a refused verdict (%i) says why in words", async (status, words) => {
      const live = await answered()
      live.verdict = vi.fn(async () => { throw Object.assign(new Error("x"), { status }) })

      await act(async () => q("g1e-live-wrong")!.click())

      expect(q("g1e-live-verdict-said")?.textContent).toContain(words)
      expect(q("g1e-live-verdict-said")?.getAttribute("role")).toBe("alert")
    })

  it("chat-3n: a verdict that can't be recorded yet (409) offers Ask again, which asks anew", async () => {
    const live = await answered()
    live.verdict = vi.fn(async () => { throw Object.assign(new Error("x"), { status: 409 }) })

    await act(async () => q("g1e-live-right")!.click())
    expect(q("g1e-live-verdict-said")?.getAttribute("role")).toBe("alert")
    await act(async () => q("g1e-live-verdict-ask-again")!.click())

    expect(live.asked).toHaveLength(2)
  })

  describe("chat-3ai (api 1.130, lane B25): a 409's reason, in words", () => {
    const refused = (code: string) => vi.fn(async () => {
      throw Object.assign(new Error(`answer_has_no_trace: ${code}: the core's words`), { status: 409 })
    })

    it("trace_store_unreachable on a Wrong: says why, and the Wrong is kept in the draft (it needs no trace)", async () => {
      const live = await answered()
      live.verdict = refused("trace_store_unreachable")

      await act(async () => q("g1e-live-wrong")!.click())
      await flush()

      expect(q("g1e-live-verdict-said")?.textContent).toBe(VERDICT_STORE_UNREACHABLE_TEXT)
      expect(client.edit).toHaveBeenCalledWith(DRAFT, expect.any(Number), [{ op: "edit", question_id: "q1", needs_facts: true }])
      expect(q("g1e-answer-kept")?.textContent).toBe(WRONG_KEPT_UNTRACED_TEXT)
    })

    it("trace_store_unreachable on a Right: says why, and that a Right is kept once it can be recorded (keeping it needs the trace)", async () => {
      const live = await answered()
      live.verdict = refused("trace_store_unreachable")

      await act(async () => q("g1e-live-right")!.click())
      await flush()

      expect(q("g1e-live-verdict-said")?.textContent).toBe(VERDICT_STORE_UNREACHABLE_TEXT)
      expect(client.edit).not.toHaveBeenCalled()
      expect(q("g1e-answer-kept")?.textContent).toBe(RIGHT_NOT_KEPT_UNTRACED_TEXT)
    })

    it("trace_pending: still saving the answer; try again in a moment, and no Ask again", async () => {
      const live = await answered()
      live.verdict = refused("trace_pending")

      await act(async () => q("g1e-live-right")!.click())

      expect(q("g1e-live-verdict-said")?.textContent).toBe(VERDICT_TRACE_PENDING_TEXT)
      expect(q("g1e-live-verdict-ask-again")).toBeNull()
    })

    it.each([["store_unreachable", "trace_store_unreachable"], ["pending", "trace_pending"], ["none", "no_trace"]])(
      "chat-3aj (W1b): the bare reason (%s) reads as its wire code (%s) does", async (bare, wire) => {
        const live = await answered()
        live.verdict = refused(bare)
        await act(async () => q("g1e-live-right")!.click())
        const said = q("g1e-live-verdict-said")?.textContent
        live.verdict = refused(wire)
        await act(async () => q("g1e-live-right")!.click())

        expect(said).toBe(q("g1e-live-verdict-said")?.textContent)
      })

    it("chat-3aj (W1b): the trace store out of reach names who can fix it and where, never 'try again'", async () => {
      const live = await answered()
      live.verdict = refused("trace_store_unreachable")

      await act(async () => q("g1e-live-right")!.click())

      expect(q("g1e-live-verdict-said")?.textContent).toBe(VERDICT_STORE_UNREACHABLE_TEXT)
      expect(VERDICT_STORE_UNREACHABLE_TEXT).not.toMatch(/try again/i)
      expect(q("g1e-live-verdict-ask-again")).toBeNull()
    })

    it("chat-3aj (W1b): with the page's Setup opener, the line links Setup and access; without it, the words alone", async () => {
      const onOpenSetup = vi.fn()
      const live = manual()
      live.verdict = refused("trace_store_unreachable")
      await act(async () => root.render(<Harness live={live} onOpenSetup={onOpenSetup} />))
      await act(async () => q("g1e-live-ask")!.click())
      await act(async () => { for (const e of answerScript()) live.emit(e) })
      await act(async () => q("g1e-live-right")!.click())

      await act(async () => q("g1e-live-open-setup")!.click())
      expect(onOpenSetup).toHaveBeenCalledTimes(1)
    })

    it("chat-3aj (W1b): without the page's Setup opener, the words alone say where", async () => {
      const live = await answered()
      live.verdict = refused("trace_store_unreachable")

      await act(async () => q("g1e-live-right")!.click())

      expect(q("g1e-live-open-setup")).toBeNull()
      expect(q("g1e-live-verdict-said")?.textContent).toBe(VERDICT_STORE_UNREACHABLE_TEXT)
    })

    it("no_trace: as before, with Ask again", async () => {
      const live = await answered()
      live.verdict = refused("no_trace")

      await act(async () => q("g1e-live-right")!.click())

      expect(q("g1e-live-verdict-said")?.textContent).toBe(VERDICT_NO_TRACE_TEXT)
      expect(q("g1e-live-verdict-ask-again")).not.toBeNull()
    })

    it("checks a 502 TimeoutError without assuming the write failed or resubmitting", async () => {
      const live = await answered()
      const current = vi.spyOn(live, "current")
      live.verdict = vi.fn(async () => { throw Object.assign(new Error("The verdict couldn't be recorded: MLflow failed to log (TimeoutError)."), { status: 502 }) })

      await act(async () => q("g1e-live-right")!.click())

      expect(current).toHaveBeenCalledWith("obs-1")
      expect(q("g1e-live-verdict-said")?.textContent).toContain("No feedback found")
      expect(live.verdict).toHaveBeenCalledOnce()
      expect(client.edit).not.toHaveBeenCalled()
    })
  })

  it("a verdict refused for another reason offers no Ask again", async () => {
    const live = await answered()
    live.verdict = vi.fn(async () => { throw Object.assign(new Error("x"), { status: 404 }) })

    await act(async () => q("g1e-live-right")!.click())

    expect(q("g1e-live-verdict-ask-again")).toBeNull()
  })

  it("Fix facts adds the user's value to the question's facts with one draft edit, and tells the chat", async () => {
    await answered()

    await act(async () => q("g1e-live-fix-facts")!.click())
    await typeInto(q("g1e-live-fact-input") as HTMLInputElement, " 4200000 ")
    await act(async () => q("g1e-live-save-fact")!.click())

    expect(client.edit).toHaveBeenCalledWith(DRAFT, 3, [{ op: "edit", question_id: "q1", expected_facts: ["4200000"] }])
    expect(buttonNotes()).toEqual([{ kind: "fact_confirmed", draft_id: DRAFT, question_id: "q1" }])
    expect(q("g1e-live-facts-form")?.textContent).toContain("Updated in your draft.")
  })

  it("the facts box takes the focus, Enter saves, and it then shows the facts held and closes as Done", async () => {
    await answered()

    await act(async () => q("g1e-live-fix-facts")!.click())
    const box = q("g1e-live-fact-input") as HTMLInputElement
    expect(document.activeElement).toBe(box)
    await typeInto(box, "4200000")
    await act(async () => { box.dispatchEvent(new KeyboardEvent("keydown", { key: "Enter", bubbles: true })) })
    await flush()

    expect(client.edit).toHaveBeenCalledWith(DRAFT, 3, [{ op: "edit", question_id: "q1", expected_facts: ["4200000"] }])
    expect(q("g1e-live-facts-held")?.textContent).toContain("4200000")
    await act(async () => q("g1e-live-facts-close")!.click())
    expect(q("g1e-live-facts-form")).toBeNull()
  })

  it("a fact the draft refuses says why in the draft's words", async () => {
    await answered()
    client.edit.mockRejectedValueOnce(Object.assign(new Error("no"), { status: 422 }))

    await act(async () => q("g1e-live-fix-facts")!.click())
    await typeInto(q("g1e-live-fact-input") as HTMLInputElement, "about four million")
    await act(async () => q("g1e-live-save-fact")!.click())

    expect(q("g1e-live-facts-form")?.querySelector('[role="alert"]')?.textContent).toContain("only a number or an exact value in double quotes")
    expect(buttonNotes()).toEqual([])
  })

  it("Fix sources offers the expected sources and the cited ones a question can expect, and saves the picks as one edit", async () => {
    await answered()

    await act(async () => q("g1e-live-fix-sources")!.click())
    const options = [...host.querySelectorAll<HTMLInputElement>('[data-testid="g1e-live-source-option"]')]
    expect(options.map((o) => o.nextElementSibling?.firstChild?.textContent)).toEqual(["p-glossary", "sales.orders", "Sales agent"])
    expect(options.map((o) => o.parentElement?.lastElementChild?.textContent)).toEqual(["In draft", "Cited", "Cited"])
    expect(options.map((o) => o.checked)).toEqual([true, false, false])
    await act(async () => { options[0].click(); options[1].click() })
    await act(async () => q("g1e-live-save-sources")!.click())

    // A cited source keeps its name for display; the ref stays its identity.
    expect(client.edit).toHaveBeenCalledWith(DRAFT, 3, [{ op: "edit", question_id: "q1",
      expected_sources: [{ kind: "table_or_metric_view", ref: "main.sales.orders", name: "sales.orders" }] }])
    expect(q("g1e-live-sources-form")).toBeNull()
    expect(host.textContent).toContain("Expected sources saved")
    expect(buttonNotes()).toEqual([{ kind: "sources_corrected", draft_id: DRAFT, question_id: "q1", revision: 4 }])  // api 1.92
  })

  it("its words pass the v2 gate's rules (the old-word rule's 'draft' aside: request o)", async () => {
    await answered()
    await act(async () => q("g1e-live-fix-sources")!.click())
    await act(async () => q("g1e-live-fix-facts")!.click())

    expect(findings(screenText(host)).filter((f) => !/^an old answer-key word: .*\bdraft\b/i.test(f))).toEqual([])
  })
})
