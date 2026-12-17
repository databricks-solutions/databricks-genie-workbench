import { afterEach, describe, expect, it, vi } from "vitest"
import type { ReviewChatTurnRequest } from "@/types"
import { cancelGenieOneEvalReviewTurn, getGenieOneEvalReviewSession, isReviewReply, streamGenieOneEvalReviewTurn } from "./api"

const sessionId = "a".repeat(32)
const body = {
  run_id: crypto.randomUUID(),
  turn_id: "turn-1",
  message: "What should I check?",
  publication_id: "pub-v1",
  session_id: null,
}
const reply = {
  turn_id: body.turn_id,
  role: "assistant",
  content: "This run: check the café total.",
  verified: true,
  evidence_citations: [{ handle: "ev:review:q1", label: "Saved finding" }],
  guide_citations: [],
  ui_elements: [{ kind: "answer", label: "Compare answer", question_id: "q1" }],
}
const frame = (event: string, data: unknown) => `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`
const session = frame("session", { session_id: sessionId })
const message = frame("message", reply)
const terminal = { turn_id: body.turn_id, status: "completed", needs_continuation: false }
const done = frame("done", terminal)
const error = frame("error", { code: "advisor_error", message: "PRIVATE" })
const headers = { "Content-Type": "text/event-stream; charset=utf-8" }
const format = "Genie-One-Eval-Reply-Format"
const handle = reply.evidence_citations[0].handle
const binding = { handle, destination: { ...reply.ui_elements[0] } }
const line = { text: "Counts are unavailable.", handles: [handle] }
const next = { text: "Inspect evidence.", binding }
const blocks = { lead: "Review is partial.", this_run: [line, line], next }
const projected = { ...reply, blocks }

function stream(response: Response, request: ReviewChatTurnRequest = body) {
  const fetch = vi.fn().mockResolvedValue(response)
  vi.stubGlobal("fetch", fetch)
  const handlers = {
    onSession: vi.fn(), onActivity: vi.fn(), onMessage: vi.fn(),
    onDone: vi.fn(), onDrop: vi.fn(), onError: vi.fn(),
  }
  const abort = streamGenieOneEvalReviewTurn(request, handlers)
  return { ...handlers, fetch, abort }
}

afterEach(() => {
  vi.unstubAllGlobals()
  vi.useRealTimers()
})

describe("Advisor wire protocol (real fetch reader, synthetic response only)", () => {
  it.each([["old server", reply], ["projection", projected]] as const)(
    "opts in on a single deliberate POST and accepts %s", async (_, response) => {
      const h = stream(new Response(session + frame("message", response) + done, { headers }))
      await vi.waitFor(() => expect(h.onDrop.mock.calls.length + h.onDone.mock.calls.length).toBe(1))
      expect(h.onMessage).toHaveBeenCalledExactlyOnceWith(response)
      expect(h.fetch).toHaveBeenCalledOnce()
      const options = h.fetch.mock.calls[0][1]
      expect(options.cache).toBe("no-store")
      expect(new Headers(options.headers).get(format)).toBe("blocks-v1")
      expect(JSON.parse(options.body)).toEqual(body)
    },
  )

  it("opts into GET only, never cancellation", async () => {
    const fetch = vi.fn().mockImplementation(() => Response.json({}))
    vi.stubGlobal("fetch", fetch)
    await getGenieOneEvalReviewSession(sessionId)
    await cancelGenieOneEvalReviewTurn(sessionId, body.turn_id)
    expect(fetch.mock.calls.map(([, init]) => [init.method, new Headers(init.headers).get(format)]))
      .toEqual([["GET", "blocks-v1"], ["POST", null]])
  })

  it.each(["sources", "answer", "ground_truth", "suggestion"])("requires a unique exact %s binding", kind => {
    const destination = kind === "suggestion"
      ? { kind, label: "Inspect", recommendation_id: "b".repeat(64) }
      : { kind, label: "Inspect", question_id: "q1", repeat_num: 1, turn_num: 3 }
    const step = { ...next, binding: { handle, destination: { ...destination } } }
    const rich = { ...projected, ui_elements: [destination], blocks: { ...blocks, next: step } }
    expect(isReviewReply(rich, body)).toBe(true)
    expect(isReviewReply({ ...rich, ui_elements: [destination, destination] }, body)).toBe(false)
    for (const patch of [{ label: "Other" }, { kind: "guide" }, { question_id: "other" }, { repeat_num: 2 },
      { turn_num: 1 }, { url: "extra" }, { recommendation_id: "c".repeat(64) },
      kind === "suggestion" ? { turn_num: null } : { recommendation_id: null }]) {
      expect(isReviewReply({ ...rich, ui_elements: [{ ...destination, ...patch }] }, body)).toBe(false)
    }
  })

  it("rejects unknown shapes and unresolved references without treating them as legacy", () => {
    const optional = { suggested_wording: "Which period?", clarifying_question: "Which result?" }
    expect(isReviewReply({ ...projected, blocks: { ...blocks, ...optional, next: { text: next.text } } }, body)).toBe(true)
    const invalidLines = [
      null, { ...line, text: "" }, { ...line, url: "extra" },
      ...[null, [], [handle, handle], ["unknown"], [1]].map(handles => ({ ...line, handles })),
    ]
    const invalidBindings = [
      null, {}, { ...binding, handle: "unknown" }, { ...binding, extra: "extra" },
      { ...binding, destination: { ...binding.destination, url: "extra" } },
    ]
    const invalidSteps = [null, {}, { text: " " }, { ...next, extra: true }, ...invalidBindings.map(binding => ({ ...next, binding }))]
    const invalidBlocks = [
      null, false, [], {}, { ...blocks, version: 2 }, { ...blocks, lead: " " },
      { ...blocks, suggested_wording: null }, { ...blocks, clarifying_question: "" }, { ...blocks, this_run: null },
      ...invalidLines.map(item => ({ ...blocks, this_run: [item] })),
      ...invalidSteps.map(next => ({ ...blocks, next })),
    ]
    for (const bad of invalidBlocks) {
      expect(isReviewReply({ ...reply, blocks: bad }, body), JSON.stringify(bad)).toBe(false)
    }
    for (const patch of [{ role: "user" }, { verified: false }, { evidence_citations: [] }, { extra: true },
      { evidence_citations: [...reply.evidence_citations, ...reply.evidence_citations] }, { content: "" }]) {
      expect(isReviewReply({ ...projected, ...patch }, body)).toBe(false)
    }
    expect(isReviewReply({ ...projected, verified: false, ui_elements: [],
      content: "I can show the recorded finding, but couldn't verify that explanation." }, body)).toBe(false)
  })

  it("handles split UTF-8, CRLF, comments and heartbeat; withholds a completed frame until clean EOF", async () => {
    let writer!: ReadableStreamDefaultController<Uint8Array>
    const events = new ReadableStream<Uint8Array>({ start(controller) { writer = controller } })
    const h = stream(new Response(events, { headers }))
    const frames = session + ": keepalive\n\n" + frame("heartbeat", { status: "waiting" })
      + frame("activity", { label: "Verifying explanation..." }) + message + done
    for (const byte of new TextEncoder().encode(frames.replaceAll("\n", "\r\n"))) {
      writer.enqueue(Uint8Array.of(byte))
    }
    await vi.waitFor(() => expect(h.onActivity).toHaveBeenCalledWith("Verifying explanation..."))
    expect(h.onSession).toHaveBeenCalledWith(sessionId)
    expect(h.onMessage).not.toHaveBeenCalled()
    expect(h.onDone).not.toHaveBeenCalled()
    writer.close()
    await vi.waitFor(() => expect(h.onDone).toHaveBeenCalledWith({ turn_id: body.turn_id, status: "completed" }))
    expect(h.onMessage).toHaveBeenCalledExactlyOnceWith(reply)
    expect(h.onDrop).not.toHaveBeenCalled()
    expect(h.fetch).toHaveBeenCalledExactlyOnceWith("/api/genie-one-eval/chat/review/turn",
      expect.objectContaining({ method: "POST", body: JSON.stringify(body), redirect: "error" }))
  })

  it.each([
    ["missing session", message + done],
    ["invalid session", frame("session", { session_id: "bad" }) + message + done],
    ["duplicate session", session + session + message + done],
    ["raw delta", session + frame("message_delta", { token: "PRIVATE" }) + message + done],
    ["unsafe activity", session + frame("activity", { label: "PRIVATE" }) + message + done],
    ["missing reply", session + done],
    ["duplicate reply", session + message + message + done],
    ["late frame", session + message + done + done],
    ["blank terminal", session + message + frame("done", {})],
    ["continuation", session + message + frame("done", { ...terminal, needs_continuation: true })],
    ["malformed frame", session + "event: message\ndata: {broken\n\n" + message + done],
    ["extra field", session + "event: message\ndata: {}\n" + message + done],
    ["oversize", session + frame("message", { ...reply, content: "a".repeat(1_100_000) }) + done],
    ["truncated", session + message + done.slice(0, -1)],
    ["unframed tail", session + message + done + "unfinished"],
    ["crossed done", session + message + frame("done", { ...terminal, turn_id: "other" })],
    ["failed completion", session + message + frame("done", { ...terminal, status: "failed" })],
    ["error then completed", session + error + message + done],
    ...Object.entries({
      "wrong role": { role: "user" },
      "crossed reply": { turn_id: "other" },
      "blank content": { content: " " },
      "unsafe fields": { sql: "PRIVATE" },
      "unknown blocks field": { blocks: { ...blocks, url: "PRIVATE" } },
      "null blocks": { blocks: null },
      "binding not supplied": { blocks, ui_elements: [] },
      "truthy verified": { verified: "true" },
      "arbitrary fallback": { verified: false },
      "no proof": { evidence_citations: [] },
      "empty citation": { evidence_citations: [{ handle: "", label: "x" }] },
      "missing guides": { guide_citations: null },
      "invalid guide": { guide_citations: [{}] },
      "missing destinations": { ui_elements: null },
      "unsupported action": { ui_elements: [{ kind: "apply", label: "Apply" }] },
      "unbound destination": { ui_elements: [{ kind: "answer", label: "View" }] },
      "invalid attempt": { ui_elements: [{ ...reply.ui_elements[0], repeat_num: 0 }] },
      "untrusted link": { ui_elements: [{ ...reply.ui_elements[0], url: "PRIVATE" }] },
    }).map(([name, patch]) => [name, session + frame("message", { ...reply, ...patch }) + done]),
  ])("drops %s without publishing a reply, error text or successful terminal", async (_name, wire) => {
    const h = stream(new Response(wire, { headers }))
    await vi.waitFor(() => expect(h.onDrop.mock.calls.length + h.onDone.mock.calls.length).toBeGreaterThan(0))
    expect(h.onMessage).not.toHaveBeenCalled()
    expect(h.onActivity).not.toHaveBeenCalled()
    expect(h.onDone).not.toHaveBeenCalled()
    expect(h.onError).not.toHaveBeenCalled()
    expect(h.onDrop).toHaveBeenCalledExactlyOnceWith()
    expect(h.fetch).toHaveBeenCalledTimes(1)
  })

  it("refuses another session even before announcing its ID", async () => {
    const h = stream(new Response(session + message + done, { headers }), { ...body, session_id: "b".repeat(32) })
    await vi.waitFor(() => expect(h.onSession.mock.calls.length + h.onDrop.mock.calls.length).toBe(1))
    expect(h.onSession).not.toHaveBeenCalled()
    expect(h.onMessage).not.toHaveBeenCalled()
  })

  it("reports uncertainty without forwarding error detail", async () => {
    const h = stream(new Response(session + error + frame("done", { ...terminal, status: "uncertain" }), { headers }))
    await vi.waitFor(() => expect(h.onDone).toHaveBeenCalledWith({ turn_id: body.turn_id, status: "uncertain" }))
    expect(h.onError).toHaveBeenCalledOnce()
    expect(JSON.stringify(h.onError.mock.calls)).not.toContain("PRIVATE")
    expect(h.onMessage).not.toHaveBeenCalled()
  })

  it.each(["cancelled", "uncertain"])("handles a lost completion race: done %s without an error or reply", async status => {
    const h = stream(new Response(session + frame("done", { ...terminal, status }), { headers }))
    await vi.waitFor(() => expect(h.onDrop.mock.calls.length + h.onDone.mock.calls.length).toBe(1))
    expect(h.onDone).toHaveBeenCalledWith({ turn_id: body.turn_id, status })
    expect(h.onMessage).not.toHaveBeenCalled()
    expect(h.onError).not.toHaveBeenCalled()
  })

  it.each(["answer", "suggestion"])("refuses a %s destination outside the requested focus", async kind => {
    const ui_elements = kind === "answer"
      ? [{ kind, label: "Answer", question_id: "q1", repeat_num: 1, turn_num: 2 }]
      : [{ kind, label: "Fix", recommendation_id: "a".repeat(64) }]
    const wire = session + frame("message", { ...reply, ui_elements }) + done
    const h = stream(new Response(wire, { headers }), {
      ...body, focus_question_id: "q1", focus_repeat_num: 2, focus_turn_num: 2,
    })
    await vi.waitFor(() => expect(h.onDrop.mock.calls.length + h.onDone.mock.calls.length).toBe(1))
    expect(h.onDrop).toHaveBeenCalledExactlyOnceWith()
    expect(h.onMessage).not.toHaveBeenCalled()
  })

  it("does not silently select one attempt for a combined question result", async () => {
    const ui_elements = [{ ...reply.ui_elements[0], repeat_num: 1 }]
    const wire = session + frame("message", { ...reply, ui_elements }) + done
    const h = stream(new Response(wire, { headers }), { ...body, focus_question_id: "q1" })
    await vi.waitFor(() => expect(h.onDrop.mock.calls.length + h.onDone.mock.calls.length).toBe(1))
    expect(h.onMessage).not.toHaveBeenCalled()
  })

  it("keeps the cancellation timeout active while reading the response body", async () => {
    vi.useFakeTimers()
    const fetch = vi.fn().mockResolvedValue(new Response(new ReadableStream()))
    vi.stubGlobal("fetch", fetch)
    void cancelGenieOneEvalReviewTurn(sessionId, body.turn_id).catch(() => {})
    await vi.advanceTimersByTimeAsync(30_001)
    expect(fetch).toHaveBeenCalledExactlyOnceWith(
      `/api/genie-one-eval/chat/review/sessions/${sessionId}/turns/${body.turn_id}/cancel`,
      expect.objectContaining({ method: "POST", redirect: "error" }),
    )
    expect(fetch.mock.calls[0][1].signal.aborted).toBe(true)
  })

  it("forwards only HTTP status and safe copy, with no fallback", async () => {
    const h = stream(Response.json({ detail: "PRIVATE" }, { status: 404 }))
    await vi.waitFor(() => expect(h.onDrop).toHaveBeenCalledWith(expect.objectContaining({ status: 404 })))
    expect(JSON.stringify(h.onDrop.mock.calls)).not.toContain("PRIVATE")
    expect(h.fetch).toHaveBeenCalledTimes(1)
  })

  it("does not assume a quiet connection will finish or retry when it times out", async () => {
    vi.useFakeTimers()
    const h = stream(new Response(new ReadableStream(), { headers }))
    await vi.advanceTimersByTimeAsync(300_001)
    expect(h.onDrop).toHaveBeenCalledExactlyOnceWith()
    expect(h.fetch.mock.calls[0][1].signal.aborted).toBe(true)
    expect(h.fetch).toHaveBeenCalledTimes(1)
  })

  it("suppresses buffered callbacks even when fetch ignores abort", async () => {
    const h = stream(new Response(session + message + done, { headers }))
    h.abort()
    await new Promise((resolve) => setTimeout(resolve, 0))
    expect(h.onSession).not.toHaveBeenCalled()
    expect(h.onMessage).not.toHaveBeenCalled()
    expect(h.onDone).not.toHaveBeenCalled()
    expect(h.onDrop).not.toHaveBeenCalled()
  })

  it("reauthorizes with an uncached GET", async () => {
    const fetch = vi.fn().mockResolvedValue(Response.json({ session_id: sessionId }))
    vi.stubGlobal("fetch", fetch)
    await getGenieOneEvalReviewSession(sessionId)
    expect(fetch).toHaveBeenCalledExactlyOnceWith(`/api/genie-one-eval/chat/review/sessions/${sessionId}`,
      expect.objectContaining({ method: "GET", cache: "no-store", redirect: "error" }))
  })
})
