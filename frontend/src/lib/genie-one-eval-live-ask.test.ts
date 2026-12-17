// Chat 3: the live ask's client and the verdict's client mirror api 1.90.
// The live ask reads the same SSE reader as the chat turn; the verdict is one JSON call. No network: fetch is stubbed.
import { afterEach, describe, expect, it, vi } from "vitest"
import { recordGenieOneEvalVerdict, streamGenieOneEvalLiveAsk } from "./api"
import type { LiveAskHandlers, LiveAskRequest, VerdictRequest, VerdictResponse } from "@/types"

const REF = "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b:ask-1:1"

/** A fetch whose body streams the SSE chunks, then ends (or, with `drop`, fails mid-read). */
function sseFetch(chunks: string[], drop = false) {
  const encoder = new TextEncoder()
  let index = 0
  return vi.fn(async () => ({
    ok: true,
    body: {
      getReader: () => ({
        read: async () => {
          if (index < chunks.length) return { done: false, value: encoder.encode(chunks[index++]) }
          if (drop) throw new TypeError("network error")
          return { done: true, value: undefined }
        },
      }),
    },
  }))
}

/** Every handler, recording its calls in order, and a promise that resolves on done or error (or on the drop). */
function recorder() {
  const calls: { name: string; payload?: unknown }[] = []
  let settle: () => void = () => {}
  const settled = new Promise<void>((resolve) => {
    settle = resolve
  })
  const handlers: LiveAskHandlers = {
    onStarted: (payload) => calls.push({ name: "started", payload }),
    onCommentary: (payload) => calls.push({ name: "commentary", payload }),
    onFinalAnswer: (payload) => calls.push({ name: "final_answer", payload }),
    onCitation: (payload) => calls.push({ name: "citation", payload }),
    onDone: (payload) => {
      calls.push({ name: "done", payload })
      settle()
    },
    onError: (payload) => {
      calls.push({ name: "error", payload })
      settle()
    },
    onDrop: () => {
      calls.push({ name: "drop" })
      settle()
    },
  }
  return { calls, handlers, settled }
}

afterEach(() => {
  vi.unstubAllGlobals()
})

describe("streamGenieOneEvalLiveAsk (api 1.90: the typed events of the one SSE reader)", () => {
  it("relays started, commentary, final_answer (a replacement), citation and done, typed, in order", async () => {
    const started = {
      run_id: REF.split(":")[0],
      observation_ref: REF,
      question_id: "ask-1",
      contamination: { possibly: false, marked_run_id: null },
    }
    const payload = [
      `event: started\ndata: ${JSON.stringify(started)}`,
      'event: commentary\ndata: {"index":0,"text":"Checking the calendar"}',
      'event: final_answer\ndata: {"text":"Revenue"}',
      'event: final_answer\ndata: {"text":"Revenue was 3.9M."}',
      `event: citation\ndata: ${JSON.stringify({
        kind: "agent", ref: "0123456789abcdef0123456789abcdef", label: "Sales", url: "https://h/genie/rooms/x",
        names_a_source: true,
      })}`,
      `event: done\ndata: ${JSON.stringify({ observation_ref: REF, trace_id: "tr-1", status: "completed", trace_status: "ok" })}`,
      "",
    ].join("\n\n")
    vi.stubGlobal("fetch", sseFetch([payload]))
    const { calls, handlers, settled } = recorder()

    streamGenieOneEvalLiveAsk({ question: "What was revenue?" }, handlers)
    await settled

    expect(calls.map((c) => c.name)).toEqual(["started", "commentary", "final_answer", "final_answer", "citation", "done"])
    expect(calls[0].payload).toEqual(started)
    expect(calls[2].payload).toEqual({ text: "Revenue" })
    expect(calls[3].payload).toEqual({ text: "Revenue was 3.9M." })  // the replacement: the whole answer, never a tail
    expect((calls[4].payload as { names_a_source: boolean }).names_a_source).toBe(true)
    expect(calls[5].payload).toEqual({ observation_ref: REF, trace_id: "tr-1", status: "completed", trace_status: "ok" })
  })

  it("relays an error in words: the class in code, the words in message, and the observation_ref", async () => {
    const error = { observation_ref: REF, code: "conversation_busy", message: "Genie One is still answering an earlier question." }
    vi.stubGlobal("fetch", sseFetch([`event: error\ndata: ${JSON.stringify(error)}\n\n`]))
    const { calls, handlers, settled } = recorder()

    streamGenieOneEvalLiveAsk({ question: "Again?", conversation_id: "cv-1" }, handlers)
    await settled

    expect(calls).toEqual([{ name: "error", payload: error }])
  })

  it("lane B16: an ask's error is its end, never a drop as well", async () => {
    const error = { observation_ref: REF, code: "conversation_busy", message: "Genie One is still answering an earlier question." }
    vi.stubGlobal("fetch", sseFetch([`event: error\ndata: ${JSON.stringify(error)}\n\n`]))
    const { calls, handlers, settled } = recorder()
    streamGenieOneEvalLiveAsk({ question: "Again?" }, handlers)
    await settled
    await new Promise((resolve) => setTimeout(resolve, 0))
    expect(calls.map((c) => c.name)).toEqual(["error"])
  })

  it("lane B16: an ask's stream that closes after started, with no done or error, is a drop", async () => {
    const started = { run_id: REF.split(":")[0], observation_ref: REF, question_id: "ask-1",
      contamination: { possibly: false, marked_run_id: null } }
    vi.stubGlobal("fetch", sseFetch([`event: started\ndata: ${JSON.stringify(started)}\n\n`]))
    const { calls, handlers, settled } = recorder()
    streamGenieOneEvalLiveAsk({ question: "Q?" }, handlers)
    await settled
    expect(calls.map((c) => c.name)).toEqual(["started", "drop"])
  })

  it("lane B16: the 15-second keepalive while Genie One thinks reaches onKeepalive", async () => {
    vi.stubGlobal("fetch", sseFetch([": keepalive\n\n",
      `event: done\ndata: ${JSON.stringify({ observation_ref: REF, trace_id: null, status: "completed", trace_status: null })}\n\n`]))
    const { calls, handlers, settled } = recorder()
    streamGenieOneEvalLiveAsk({ question: "Q?" }, { ...handlers, onKeepalive: () => calls.push({ name: "keepalive" }) })
    await settled
    expect(calls.map((c) => c.name)).toEqual(["keepalive", "done"])
  })

  it("posts the body to the live-ask route under /api, unchanged", async () => {
    const fetchMock = sseFetch([`event: done\ndata: ${JSON.stringify({ observation_ref: REF, trace_id: null, status: "completed", trace_status: null })}\n\n`])
    vi.stubGlobal("fetch", fetchMock)
    const body: LiveAskRequest = { question: "Q?", draft_id: "a".repeat(32), session_id: "b".repeat(32) }
    const { handlers, settled } = recorder()

    streamGenieOneEvalLiveAsk(body, handlers)
    await settled

    const [url, init] = fetchMock.mock.calls[0] as unknown as [string, RequestInit]
    expect(url).toBe("/api/genie-one-eval/ask/live")
    expect(init.method).toBe("POST")
    expect(JSON.parse(init.body as string)).toEqual(body)
  })

  it("a dropped connection is onDrop, never a fabricated error: the ask goes on server-side", async () => {
    vi.stubGlobal("fetch", sseFetch(['event: started\ndata: {"run_id":"r"}\n\n'], true))
    const { calls, handlers, settled } = recorder()

    streamGenieOneEvalLiveAsk({ question: "Q?" }, handlers)
    await settled

    expect(calls.map((c) => c.name)).toEqual(["started", "drop"])
  })
})

describe("recordGenieOneEvalVerdict (api 1.90: POST /ask/{ref}/verdict)", () => {
  it("posts the verdict as JSON to the encoded ref and returns the recorded verdict", async () => {
    const response: VerdictResponse = { ref: REF, verdict: "wrong", recorded: true, trace_id: "tr-1", assessment_id: "a-2" }
    const fetchMock = vi.fn(async () => ({ ok: true, json: async () => response }))
    vi.stubGlobal("fetch", fetchMock)
    const body: VerdictRequest = { verdict: "wrong", note: "the sources are off" }

    const out = await recordGenieOneEvalVerdict(REF, body)

    const [url, init] = fetchMock.mock.calls[0] as unknown as [string, RequestInit]
    expect(url).toBe(`/api/genie-one-eval/ask/${encodeURIComponent(REF)}/verdict`)
    expect(init.method).toBe("POST")
    expect(JSON.parse(init.body as string)).toEqual(body)
    expect(out).toEqual(response)
  })
})
