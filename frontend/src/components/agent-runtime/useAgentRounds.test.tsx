// @vitest-environment jsdom
import { act, useEffect } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { MAX_AUTO_RECONNECTS } from "@/lib/reconnect-policy"
import type { AgentEvent, AgentStream, AgentStreamHandlers } from "./rounds"
import { useAgentRounds, type AgentRounds } from "./useAgentRounds"
import { ChatTranscript } from "./chat-ui"

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

/** A stream that records each request and hands the test its handlers. */
function scripted() {
  const calls: { body: Parameters<AgentStream>[0]; h: AgentStreamHandlers }[] = []
  const stream: AgentStream = (body, h) => {
    calls.push({ body, h })
    return () => {}
  }
  return { calls, stream }
}

async function mount(stream: AgentStream, onAgentEvent = vi.fn(), onEvent?: (e: AgentEvent) => void) {
  const out: { current: AgentRounds | null } = { current: null }
  const keep = (r: AgentRounds) => {
    out.current = r
  }
  function Probe({ onValue }: { onValue: (r: AgentRounds) => void }) {
    const r = useAgentRounds({ stream, onAgentEvent, onEvent })
    useEffect(() => onValue(r))
    return null
  }
  await act(async () => root.render(<Probe onValue={keep} />))
  return out
}

describe("contract f: useAgentRounds", () => {
  it("sends the message, then continues with an empty one while the round asks to", async () => {
    const { calls, stream } = scripted()
    const r = await mount(stream)

    await act(async () => r.current!.send("Make a set"))
    expect(calls[0].body).toEqual({ message: "Make a set", session_id: null, notes: [] })
    expect(r.current!.state.items[0]).toMatchObject({ role: "user", text: "Make a set" })

    await act(async () => {
      calls[0].h.onEvent({ event: "session", data: { session_id: "s1" } })
      calls[0].h.onEvent({ event: "done", data: { needs_continuation: true } })
    })
    expect(calls[1].body).toEqual({ message: "", session_id: "s1", notes: [] })

    await act(async () => calls[1].h.onEvent({ event: "done", data: { needs_continuation: false } }))
    expect(calls).toHaveLength(2)
    expect(r.current!.state.busy).toBe(false)
  })

  it("keeps a draft binding and pending updates in order within the 20-note request limit, including Retry", async () => {
    const { calls, stream } = scripted()
    const r = await mount(stream)
    const notes = [{ kind: "draft_opened" }, ...Array.from({ length: 20 }, (_, i) => ({
      kind: i % 2 ? "live_answered" : "live_asked", observation_ref: `obs-${Math.floor(i / 2)}`,
    })), { kind: "draft_saved" }]
    await act(async () => notes.forEach((n) => r.current!.tell(n)))
    expect(calls).toHaveLength(0)
    await act(async () => r.current!.send("Review this"))
    expect(calls[0].body.notes).toEqual(notes.slice(0, 20))
    await act(async () => calls[0].h.onDrop({ status: 503, message: "Unavailable" }))
    await act(async () => r.current!.retry())
    expect(calls[1].body).toEqual(calls[0].body)
    await act(async () => {
      calls[1].h.onEvent({ event: "session", data: { session_id: "s1" } })
      calls[1].h.onEvent({ event: "done", data: { needs_continuation: false } })
    })
    expect(calls[2].body).toEqual({ message: "", session_id: "s1", notes: notes.slice(20) })
    await act(async () => calls[2].h.onEvent({ event: "done", data: { needs_continuation: false } }))
    expect(calls).toHaveLength(3)
    expect(r.current!.state.busy).toBe(false)
  })

  it("reconnects a dropped round as a continuation, up to the shared cap", async () => {
    const { calls, stream } = scripted()
    const r = await mount(stream)
    await act(async () => r.current!.send("hi"))
    await act(async () => calls[0].h.onEvent({ event: "session", data: { session_id: "s1" } }))

    for (let i = 0; i < MAX_AUTO_RECONNECTS; i++) {
      await act(async () => calls[calls.length - 1].h.onDrop())
      expect(calls[calls.length - 1].body).toEqual({ message: "", session_id: "s1", notes: [] })
    }
    await act(async () => calls[calls.length - 1].h.onDrop())

    expect(calls).toHaveLength(1 + MAX_AUTO_RECONNECTS)
    expect(r.current!.state.items.at(-1)).toMatchObject({ role: "error" })
    expect(r.current!.state.busy).toBe(false)
  })

  it("a drop before any session isn't retried", async () => {
    const { calls, stream } = scripted()
    const r = await mount(stream)
    await act(async () => r.current!.send("hi"))
    await act(async () => calls[0].h.onDrop())

    expect(calls).toHaveLength(1)
    expect(r.current!.state.items.at(-1)).toMatchObject({ role: "error" })
  })

  it("passes an agent's own events to the caller", async () => {
    const { calls, stream } = scripted()
    const onAgentEvent = vi.fn()
    const r = await mount(stream, onAgentEvent)
    await act(async () => r.current!.send("hi"))
    await act(async () => calls[0].h.onEvent({ event: "draft_changed", data: { revision: 3 } }))

    expect(onAgentEvent).toHaveBeenCalledWith({ event: "draft_changed", data: { revision: 3 } })
  })

  it("passes every event, the runtime's too, to onEvent", async () => {
    const { calls, stream } = scripted()
    const onEvent = vi.fn()
    const r = await mount(stream, vi.fn(), onEvent)
    await act(async () => r.current!.send("hi"))
    await act(async () => calls[0].h.onEvent({ event: "tool_call", data: { tool: "run_fixes", args: { run_id: "r1" } } }))

    expect(onEvent).toHaveBeenCalledWith({ event: "tool_call", data: { tool: "run_fixes", args: { run_id: "r1" } } })
  })

  it("a note that links something goes at once, as a turn of its own", async () => {
    const { calls, stream } = scripted()
    const r = await mount(stream)

    await act(async () => r.current!.tell({ kind: "run_started", run_id: "r1" }, { now: true }))

    expect(calls[0].body).toEqual({ message: "", session_id: null, notes: [{ kind: "run_started", run_id: "r1" }] })
    expect(r.current!.state.busy).toBe(true)
  })

  it("other notes ride with the next message, once", async () => {
    const { calls, stream } = scripted()
    const r = await mount(stream)

    await act(async () => r.current!.tell({ kind: "fact_confirmed", question_id: "q1" }))
    expect(calls).toHaveLength(0)
    await act(async () => r.current!.send("next"))
    await act(async () => calls[0].h.onEvent({ event: "done", data: { needs_continuation: false } }))
    await act(async () => r.current!.send("after"))

    expect(calls[0].body.notes).toEqual([{ kind: "fact_confirmed", question_id: "q1" }])
    expect(calls[1].body.notes).toEqual([])
  })

  it("C3W2: a note sent at once while a turn is going opens a turn of its own as soon as that turn ends", async () => {
    const { calls, stream } = scripted()
    const r = await mount(stream)
    await act(async () => r.current!.send("one"))

    await act(async () => r.current!.tell({ kind: "run_started", run_id: "r1" }, { now: true }))

    expect(calls).toHaveLength(1)
    await act(async () => calls[0].h.onEvent({ event: "session", data: { session_id: "s1" } }))
    await act(async () => calls[0].h.onEvent({ event: "done", data: { needs_continuation: false } }))
    expect(calls).toHaveLength(2)
    expect(calls[1].body).toEqual({ message: "", session_id: "s1", notes: [{ kind: "run_started", run_id: "r1" }] })
    expect(r.current!.state.busy).toBe(true)
    await act(async () => calls[1].h.onEvent({ event: "done", data: { needs_continuation: false } }))
    await act(async () => r.current!.send("three"))
    expect(calls[2].body.notes).toEqual([])  // told once
  })

  it("C3W2: a note that isn't at once still rides with the next message, even when a turn ends", async () => {
    const { calls, stream } = scripted()
    const r = await mount(stream)
    await act(async () => r.current!.send("one"))
    await act(async () => r.current!.tell({ kind: "fact_confirmed", question_id: "q1" }))

    await act(async () => calls[0].h.onEvent({ event: "done", data: { needs_continuation: false } }))

    expect(calls).toHaveLength(1)
    expect(r.current!.state.busy).toBe(false)
  })

  it("C3W2: Stop doesn't send a waiting note on its own; it rides with the next message", async () => {
    const { calls, stream } = scripted()
    const r = await mount(stream)
    await act(async () => r.current!.send("one"))
    await act(async () => r.current!.tell({ kind: "run_started", run_id: "r1" }, { now: true }))

    await act(async () => r.current!.stop())
    expect(calls).toHaveLength(1)
    await act(async () => r.current!.send("two"))
    expect(calls[1].body.notes).toEqual([{ kind: "run_started", run_id: "r1" }])
  })

  it("request u: a turn refused before its stream began shows the route's words and doesn't reconnect", async () => {
    const { calls, stream } = scripted()
    const r = await mount(stream)
    await act(async () => r.current!.send("one"))
    await act(async () => calls[0].h.onEvent({ event: "session", data: { session_id: "s1" } }))

    await act(async () => calls[0].h.onDrop({ status: 422, message: "That model isn't one this app can use." }))

    expect(calls).toHaveLength(1)
    expect(r.current!.state.busy).toBe(false)
    expect(r.current!.state.items.at(-1)).toMatchObject({ role: "error", text: "That model isn't one this app can use." })
  })

  it("request u: a broken connection (no refusal) still reconnects", async () => {
    const { calls, stream } = scripted()
    const r = await mount(stream)
    await act(async () => r.current!.send("one"))
    await act(async () => calls[0].h.onEvent({ event: "session", data: { session_id: "s1" } }))

    await act(async () => calls[0].h.onDrop())

    expect(calls).toHaveLength(2)
  })

  it("ignores a send while a turn is going", async () => {
    const { calls, stream } = scripted()
    const r = await mount(stream)
    await act(async () => r.current!.send("one"))
    await act(async () => r.current!.send("two"))

    expect(calls).toHaveLength(1)
  })

  it("resumes a session: its conversation shows, and the next message continues it", async () => {
    const { calls, stream } = scripted()
    const r = await mount(stream)

    await act(async () => r.current!.resume("s9", [
      { role: "user", content: "Add a question" }, { role: "assistant", content: "Added it." }]))

    expect(r.current!.state.items.map((i) => [i.role, i.text])).toEqual([["user", "Add a question"], ["assistant", "Added it."]])
    expect(r.current!.state.sessionId).toBe("s9")
    await act(async () => r.current!.send("Run it"))
    expect(calls[0].body).toEqual({ message: "Run it", session_id: "s9", notes: [] })
    expect(r.current!.state.items.at(-1)).toMatchObject({ role: "user", text: "Run it" })
  })

  it("a resume once the chat has a session of its own changes nothing", async () => {
    const { calls, stream } = scripted()
    const r = await mount(stream)
    await act(async () => r.current!.send("hi"))
    await act(async () => calls[0].h.onEvent({ event: "session", data: { session_id: "s1" } }))

    await act(async () => r.current!.resume("s9", [{ role: "user", content: "old" }]))

    expect(r.current!.state.sessionId).toBe("s1")
    expect(r.current!.state.items.map((i) => i.text)).not.toContain("old")
  })

  it("CW5: retry sends the last message again, drops the error it answers, and doesn't repeat the user's line", async () => {
    const { calls, stream } = scripted()
    const r = await mount(stream)
    await act(async () => r.current!.send("Check the runs"))
    await act(async () => {
      calls[0].h.onEvent({ event: "session", data: { session_id: "s1" } })
      calls[0].h.onEvent({ event: "error", data: { message: "The model endpoint refused the request." } })
      calls[0].h.onEvent({ event: "done", data: { needs_continuation: false } })
    })
    expect(r.current!.state.items.map((i) => i.role)).toEqual(["user", "error"])

    await act(async () => r.current!.retry())

    expect(calls[1].body).toEqual({ message: "Check the runs", session_id: "s1", notes: [] })
    expect(r.current!.state.items.map((i) => i.role)).toEqual(["user"])
    expect(r.current!.state.busy).toBe(true)
  })

  it("L3-53: a note rides its turn's first round only; the continuation round never sends it again", async () => {
    const { calls, stream } = scripted()
    const r = await mount(stream)
    const note = { kind: "verdict_recorded", observation_ref: "o1", verdict: "right" }
    await act(async () => r.current!.tell(note, { now: true }))
    await act(async () => {
      calls[0].h.onEvent({ event: "session", data: { session_id: "s1" } })
      calls[0].h.onEvent({ event: "done", data: { needs_continuation: true } })
    })
    await act(async () => calls[1].h.onDrop())  // a dropped continuation reconnects, still without the note

    expect(calls[0].body).toMatchObject({ notes: [note] })
    expect(calls.slice(1).map((c) => c.body)).toEqual([
      { message: "", session_id: "s1", notes: [] }, { message: "", session_id: "s1", notes: [] }])
  })

  it("L3-35: retry resends a failed message's notes with it", async () => {
    const { calls, stream } = scripted()
    const r = await mount(stream)
    const note = { kind: "draft_edited", question_id: "q1" }
    await act(async () => r.current!.tell(note))
    await act(async () => r.current!.send("Check the runs"))
    await act(async () => calls[0].h.onDrop({ status: 422, message: "The request was refused." }))

    await act(async () => r.current!.retry())

    expect(calls[1].body).toMatchObject({ message: "Check the runs", notes: [note] })
  })

  it("L3-35: retry resends a failed turn of notes alone as that turn, not the last message", async () => {
    const { calls, stream } = scripted()
    const r = await mount(stream)
    await act(async () => r.current!.send("Add a question"))
    await act(async () => {
      calls[0].h.onEvent({ event: "session", data: { session_id: "s1" } })
      calls[0].h.onEvent({ event: "done", data: { needs_continuation: false } })
    })
    const note = { kind: "verdict_recorded", observation_ref: "o1", verdict: "right" }
    await act(async () => r.current!.tell(note, { now: true }))
    await act(async () => calls[1].h.onDrop({ status: 422, message: "The request was refused." }))
    const users = r.current!.state.items.filter((i) => i.role === "user").length

    await act(async () => r.current!.retry())

    expect(calls[2].body).toEqual({ message: "", session_id: "s1", notes: [note] })
    expect(r.current!.state.items.filter((i) => i.role === "user")).toHaveLength(users)
    expect(r.current!.state.items.map((i) => i.role)).not.toContain("error")
  })

  it("CH1 (chat turn 2): a refused turn's notes reach the agent when the person types on instead of pressing Retry", async () => {
    const { calls, stream } = scripted()
    const r = await mount(stream)
    const note = { kind: "verdict_recorded", observation_ref: "o1", verdict: "right" }
    await act(async () => r.current!.tell(note, { now: true }))
    await act(async () => calls[0].h.onDrop({ status: 422, message: "The request was refused." }))

    await act(async () => r.current!.send("What about in 2025?"))

    // The verdict's note was never told: the next turn carries it, so the agent doesn't ask again what's settled.
    expect(calls[1].body).toMatchObject({ message: "What about in 2025?", notes: [note] })
  })

  it("CH1: a note the route names as refused (notes[i]) is not carried again, so the next turn isn't refused by it", async () => {
    const { calls, stream } = scripted()
    const r = await mount(stream)
    const bad = { kind: "live_asked", question_id: "q1", observation_ref: "o-bad" }
    const good = { kind: "live_answered", question_id: "q1", observation_ref: "o-good", status: "completed" }
    await act(async () => r.current!.tell(bad))
    await act(async () => r.current!.tell(good))
    await act(async () => r.current!.send("Check the runs"))
    await act(async () => calls[0].h.onDrop({ status: 422, message: "notes[0]: no such answer" }))

    await act(async () => r.current!.send("Next"))

    expect(calls[1].body.notes).toEqual([good])
  })

  it("Retry omits only the rejected index and keeps valid notes in order, once, including a later edit", async () => {
    const { calls, stream } = scripted()
    const r = await mount(stream)
    const first = { kind: "fact_confirmed", question_id: "q1" }
    const bad = { kind: "live_asked", question_id: "q2", observation_ref: "unavailable" }
    const last = { kind: "fact_confirmed", question_id: "q3" }
    const edit = { kind: "draft_edited", draft_id: "d".repeat(32), revision: 3 }
    await act(async () => {
      for (const note of [first, bad, last]) r.current!.tell(note)
      r.current!.send("Check the runs")
      r.current!.tell(edit, { now: true })
      calls[0].h.onDrop({ status: 422, message: "notes[1]: no such answer" })
    })
    expect(calls).toHaveLength(1)
    await act(async () => r.current!.retry())
    expect(calls[1].body).toMatchObject({ message: "Check the runs", notes: [first, last, edit] })
    await act(async () => calls[1].h.onDrop({ status: 503, message: "Unavailable" }))
    await act(async () => r.current!.retry())
    expect(calls[2].body.notes).toEqual([first, last, edit])
  })

  it("a queued button consumed by Retry cannot start another turn for a later passive note", async () => {
    const { calls, stream } = scripted()
    const r = await mount(stream)
    const edit = { kind: "draft_edited", draft_id: "d".repeat(32), revision: 3 }
    const live = { kind: "live_asked", question_id: "q1", observation_ref: "o1" }
    await act(async () => {
      r.current!.send("Check the runs")
      r.current!.tell(edit, { now: true })
      calls[0].h.onDrop({ status: 503, message: "Unavailable" })
      r.current!.retry()
      r.current!.tell(live)
      calls[1].h.onEvent({ event: "done", data: { needs_continuation: false } })
    })
    expect(calls[1].body.notes).toEqual([edit])
    expect(calls).toHaveLength(2)
    await act(async () => r.current!.send("Next"))
    expect(calls[2].body.notes).toEqual([live])
  })

  it("a rejected note-only turn retries the remaining notes without replaying the refused one", async () => {
    const { calls, stream } = scripted()
    const r = await mount(stream)
    const bad = { kind: "live_asked", question_id: "q1", observation_ref: "unavailable" }
    const good = { kind: "draft_edited", draft_id: "d".repeat(32), revision: 2 }
    await act(async () => {
      r.current!.tell(bad)
      r.current!.tell(good, { now: true })
      calls[0].h.onDrop({ status: 422, message: "notes[0]: no such answer" })
      r.current!.retry()
    })
    expect(calls[1].body).toMatchObject({ message: "", notes: [good] })
  })

  it("when the only note was refused, Retry sends neither an empty continuation nor a previous message", async () => {
    const { calls, stream } = scripted()
    const r = await mount(stream)
    const edit = { kind: "draft_edited", draft_id: "d".repeat(32), revision: 2 }
    await act(async () => {
      r.current!.send("Go on")
      calls[0].h.onEvent({ event: "session", data: { session_id: "s1" } })
      calls[0].h.onEvent({ event: "done", data: { needs_continuation: false } })
      r.current!.tell(edit, { now: true })
      calls[1].h.onDrop({ status: 422, message: "notes[0]: no such revision" })
    })
    await act(async () => r.current!.retry())
    expect(calls).toHaveLength(2)
    expect(r.current!.state.busy).toBe(false)
    expect(r.current!.state.items.at(-1)?.role).toBe("error")
    await act(async () => r.current!.send("Next"))
    expect(calls[2].body).toEqual({ message: "Next", session_id: "s1", notes: [] })
  })

  it("Eval Chat offers no dead Retry for a refused update alone, but a refused message can still be sent", async () => {
    const { calls, stream } = scripted()
    const edit = { kind: "draft_edited", draft_id: "d".repeat(32), revision: 2 }
    function Panel() {
      const { state, send, retry, tell } = useAgentRounds({ stream })
      return <>
        <button data-testid="edit" onClick={() => tell(edit, { now: true })}>Edit</button>
        <button data-testid="send" onClick={() => send("Next")}>Send</button>
        <ChatTranscript evalMode items={state.items} toolLabel={() => null} onRetry={state.busy ? undefined : retry} />
      </>
    }
    await act(async () => root.render(<Panel />))
    const button = (id: string) => host.querySelector<HTMLButtonElement>(`[data-testid="${id}"]`)
    await act(async () => button("edit")!.click())
    await act(async () => calls[0].h.onDrop({ status: 422, message: "notes[0]: no such revision" }))
    expect(host.querySelector('[role="alert"]')).not.toBeNull()
    expect(button("chat-retry")).toBeNull()
    await act(async () => button("send")!.click())
    await act(async () => calls[1].h.onDrop({ status: 503, message: "Unavailable" }))
    await act(async () => button("chat-retry")!.click())
    expect(calls[2].body).toMatchObject({ message: "Next", notes: [] })
  })

  it("CH1: after a refused turn, Retry sends its notes once, even when the person has not typed on", async () => {
    const { calls, stream } = scripted()
    const r = await mount(stream)
    const note = { kind: "draft_edited", draft_id: "d".repeat(32), revision: 2 }
    await act(async () => r.current!.tell(note))
    await act(async () => r.current!.send("Check the runs"))
    await act(async () => calls[0].h.onDrop({ status: 422, message: "The request was refused." }))

    await act(async () => r.current!.retry())
    expect(calls[1].body).toMatchObject({ message: "Check the runs", notes: [note] })
    await act(async () => calls[1].h.onDrop({ status: 503, message: "The request was refused." }))
    await act(async () => r.current!.retry())

    expect(calls[2].body).toMatchObject({ message: "Check the runs", notes: [note] })
  })

  it("retry with nothing sent yet, or while a turn is going, does nothing", async () => {
    const { calls, stream } = scripted()
    const r = await mount(stream)

    await act(async () => r.current!.retry())
    expect(calls).toHaveLength(0)

    await act(async () => r.current!.send("Check the runs"))
    await act(async () => r.current!.retry())
    expect(calls).toHaveLength(1)
  })
})
