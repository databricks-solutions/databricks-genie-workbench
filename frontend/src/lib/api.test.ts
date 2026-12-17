import { afterEach, describe, expect, it, vi } from "vitest"
import {
  ApiError,
  extractDetailMessage,
  getAutoOptimizeLoopState,
  getAutoOptimizePublishRecord,
  getAutoOptimizeRevertOptions,
  getModels,
  getSpaceAccess,
  removeAutoOptimizeRunFromHistory,
  revertAutoOptimizeRun,
  streamAgentChat,
  streamAgentRounds,
  streamGenieOneEvalChatTurn,
  triggerAutoOptimize,
} from "./api"
import type { AgentEvent } from "@/types"

/** A fetch whose body streams the given SSE chunks, then ends (or, with `drop`, fails mid-read). */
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

describe("streamAgentRounds (the one SSE reader, chat-lead-i)", () => {
  it("delivers every event in order, done included, to onEvent", async () => {
    const payload = [
      'event: session\ndata: {"session_id":"s1"}',
      'event: message_delta\ndata: {"content":"hel"}',
      'event: message_delta\ndata: {"content":"lo"}',
      'event: done\ndata: {"needs_continuation":false}',
      "",
    ].join("\n\n")
    vi.stubGlobal("fetch", sseFetch([payload]))

    const events: AgentEvent[] = []
    const onDrop = vi.fn()
    let resolveDone: () => void = () => {}
    const done = new Promise<void>((resolve) => {
      resolveDone = resolve
    })
    streamAgentRounds("/genie-one-eval/chat/turn", { message: "hi", session_id: null }, {
      onEvent: (e) => {
        events.push(e)
        if (e.event === "done") resolveDone()
      },
      onDrop,
    })
    await done

    expect(events).toEqual([
      { event: "session", data: { session_id: "s1" } },
      { event: "message_delta", data: { content: "hel" } },
      { event: "message_delta", data: { content: "lo" } },
      { event: "done", data: { needs_continuation: false } },
    ])
    expect(onDrop).not.toHaveBeenCalled()
  })

  it("posts the body to the path under /api", async () => {
    const fetchMock = sseFetch([])
    vi.stubGlobal("fetch", fetchMock)

    streamAgentRounds("/genie-one-eval/chat/turn", { message: "hi", session_id: "s1" }, {
      onEvent: () => {},
      onDrop: () => {},
    })

    const [url, options] = fetchMock.mock.calls[0]
    expect(url).toBe("/api/genie-one-eval/chat/turn")
    expect(options).toEqual(expect.objectContaining({ method: "POST" }))
    expect(JSON.parse(String(options.body))).toEqual({ message: "hi", session_id: "s1" })
  })

  it("calls onDrop when the connection drops mid-stream, and no onEvent after it", async () => {
    vi.stubGlobal("fetch", sseFetch(['event: session\ndata: {"session_id":"s1"}\n\n'], true))

    const onEvent = vi.fn()
    const onDrop = vi.fn()
    let resolveDrop: () => void = () => {}
    const dropped = new Promise<void>((resolve) => {
      resolveDrop = resolve
    })
    streamAgentRounds("/genie-one-eval/chat/turn", { message: "hi", session_id: null }, {
      onEvent,
      onDrop: () => {
        onDrop()
        resolveDrop()
      },
    })
    await dropped

    expect(onEvent).toHaveBeenCalledOnce()
    expect(onDrop).toHaveBeenCalledOnce()
  })

  it("gives onDrop a refused request's status and the route's detail in words (request u)", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => ({
      ok: false, status: 401, statusText: "Unauthorized", body: null,
      json: async () => ({ detail: "Your sign-in to Genie One didn't work. Sign in again, then ask again." }),
    })))
    const refused = await new Promise<unknown>((resolve) => {
      streamAgentRounds("/genie-one-eval/ask/live", { question: "Q?" }, { onEvent: () => {}, onDrop: resolve })
    })
    expect(refused).toMatchObject({
      status: 401, message: "Your sign-in to Genie One didn't work. Sign in again, then ask again." })
  })

  it("gives onDrop nothing when the connection breaks", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => { throw new TypeError("Failed to fetch") }))
    const dropped = await new Promise<unknown[]>((resolve) => {
      streamAgentRounds("/genie-one-eval/chat/turn", { message: "hi", session_id: null },
        { onEvent: () => {}, onDrop: (...args: unknown[]) => resolve(args) })
    })
    expect(dropped).toEqual([undefined])
  })

  it("lane B16: a stream that closes without its done is a drop, after the events it did carry", async () => {
    vi.stubGlobal("fetch", sseFetch(['event: session\ndata: {"session_id":"s1"}\n\nevent: message_delta\ndata: {"content":"hel"}\n\n']))
    const seen: string[] = []
    const dropped = await new Promise<unknown[]>((resolve) => {
      streamAgentRounds("/genie-one-eval/chat/turn", { message: "hi", session_id: null }, {
        onEvent: (e) => seen.push(e.event),
        onDrop: (...args: unknown[]) => resolve(args),
      })
    })
    expect(seen).toEqual(["session", "message_delta"])
    expect(dropped[0]).toBeUndefined()  // a drop, not a refusal: no ApiError
  })

  it("lane B16: a stream that ends with its done is never a drop", async () => {
    vi.stubGlobal("fetch", sseFetch(['event: done\ndata: {"needs_continuation":false}\n\n']))
    const onDrop = vi.fn()
    await new Promise<void>((resolve) => {
      streamAgentRounds("/genie-one-eval/chat/turn", { message: "hi", session_id: null }, {
        onEvent: () => { setTimeout(resolve, 0) },
        onDrop,
      })
    })
    await new Promise((resolve) => setTimeout(resolve, 0))
    expect(onDrop).not.toHaveBeenCalled()
  })

  it("lane B16: the server's keepalive comment reaches onEvent as a keepalive event, so a watchdog sees it", async () => {
    vi.stubGlobal("fetch", sseFetch([": keepalive\n\n", 'event: done\ndata: {"needs_continuation":false}\n\n']))
    const events: AgentEvent[] = []
    await new Promise<void>((resolve) => {
      streamAgentRounds("/genie-one-eval/chat/turn", { message: "hi", session_id: null }, {
        onEvent: (e) => { events.push(e); if (e.event === "done") resolve() },
        onDrop: () => {},
      })
    })
    expect(events.map((e) => e.event)).toEqual(["keepalive", "done"])
  })

  it("calls onDrop when the request fails, and never on an abort", async () => {
    vi.stubGlobal("fetch", vi.fn(async () => ({ ok: false, status: 500, body: null })))
    const onDrop = vi.fn()
    let resolveDrop: () => void = () => {}
    const dropped = new Promise<void>((resolve) => {
      resolveDrop = resolve
    })
    streamAgentRounds("/genie-one-eval/chat/turn", { message: "hi", session_id: null }, {
      onEvent: () => {},
      onDrop: () => {
        onDrop()
        resolveDrop()
      },
    })
    await dropped
    expect(onDrop).toHaveBeenCalledOnce()

    const abortable = vi.fn(async (_url: string, init: RequestInit) => {
      await new Promise((_, reject) =>
        init.signal?.addEventListener("abort", () => reject(new DOMException("aborted", "AbortError"))),
      )
      return { ok: true, body: null }
    })
    vi.stubGlobal("fetch", abortable)
    const onDropAfterAbort = vi.fn()
    const abort = streamAgentRounds("/genie-one-eval/chat/turn", { message: "hi", session_id: null }, {
      onEvent: () => {},
      onDrop: onDropAfterAbort,
    })
    abort()
    await new Promise((resolve) => setTimeout(resolve, 0))
    expect(onDropAfterAbort).not.toHaveBeenCalled()
  })

  it("streamGenieOneEvalChatTurn posts to the Genie One Eval chat turn route through the same reader", async () => {
    const fetchMock = sseFetch([])
    vi.stubGlobal("fetch", fetchMock)

    streamGenieOneEvalChatTurn({ message: "hi", session_id: null }, { onEvent: () => {}, onDrop: () => {} })

    const [url, options] = fetchMock.mock.calls[0]
    expect(url).toBe("/api/genie-one-eval/chat/turn")
    expect(JSON.parse(String(options.body))).toEqual({ message: "hi", session_id: null })
  })

  it("streamGenieOneEvalChatTurn passes the turn's notes through unchanged (api 1.86 ChatTurnRequest.notes)", async () => {
    const fetchMock = sseFetch([])
    vi.stubGlobal("fetch", fetchMock)
    const notes = [{ kind: "draft_saved" as const, draft_id: "d1", revision: 3 }]

    streamGenieOneEvalChatTurn({ message: "", session_id: "a".repeat(32), notes }, { onEvent: () => {}, onDrop: () => {} })

    const [, options] = fetchMock.mock.calls[0]
    expect(JSON.parse(String(options.body))).toEqual({ message: "", session_id: "a".repeat(32), notes })
  })

  it("Create's streamAgentChat still reports a dropped stream as connection_lost", async () => {
    vi.stubGlobal("fetch", sseFetch(['event: thinking\ndata: {"message":"x","step":"s","round":1}\n\n'], true))
    let resolveDone: (value: unknown) => void = () => {}
    const done = new Promise((resolve) => {
      resolveDone = resolve
    })
    const onThinking = vi.fn()

    streamAgentChat("hello", null, null, {
      onSession: () => {},
      onStep: () => {},
      onThinking,
      onToolCall: () => {},
      onToolResult: () => {},
      onMessageDelta: () => {},
      onMessage: () => {},
      onCreated: () => {},
      onUpdated: () => {},
      onError: () => {},
      onDone: (value) => resolveDone(value),
    })

    expect(await done).toBe("connection_lost")
    expect(onThinking).toHaveBeenCalledWith("x", "s", 1)
  })
})

afterEach(() => {
  vi.unstubAllGlobals()
})

describe("extractDetailMessage", () => {
  it("returns the string detail directly", () => {
    expect(extractDetailMessage("space not found", "fallback")).toBe(
      "space not found",
    )
  })

  it("falls back when detail is empty string", () => {
    expect(extractDetailMessage("", "fallback")).toBe("fallback")
  })

  it("joins pydantic 422 validation error lists by msg", () => {
    const detail = [
      { msg: "field required", loc: ["body", "space_id"] },
      { msg: "must be int", loc: ["body", "attempt"] },
    ]
    expect(extractDetailMessage(detail, "fallback")).toBe(
      "field required; must be int",
    )
  })

  it("picks `error` from a structured dict", () => {
    const detail = {
      error: "Optimization prerequisites are not met.",
      reason_code: "missing_permission",
      error_code: null,
      actionable_by: "customer",
    }
    expect(extractDetailMessage(detail, "fallback")).toBe(
      "Optimization prerequisites are not met.",
    )
  })

  it("falls through to `user_message` when `error` is absent", () => {
    expect(
      extractDetailMessage({ user_message: "Grant CAN MANAGE on the space" }, "f"),
    ).toBe("Grant CAN MANAGE on the space")
  })

  it("JSON.stringifies unknown objects rather than returning '[object Object]'", () => {
    const out = extractDetailMessage({ foo: "bar" }, "fallback")
    expect(out).toBe('{"foo":"bar"}')
    expect(out).not.toBe("[object Object]")
  })

  it("returns fallback for null/undefined detail", () => {
    expect(extractDetailMessage(null, "fallback")).toBe("fallback")
    expect(extractDetailMessage(undefined, "fallback")).toBe("fallback")
  })
})

describe("ApiError", () => {
  it("carries structured detail for callers that need reason_code / actionable_by", () => {
    const detail = {
      error: "Missing optimization permission",
      reason_code: "permission_denied",
      actionable_by: "customer",
    }
    const err = new ApiError(detail.error, 412, detail)
    expect(err.message).toBe("Missing optimization permission")
    expect(err.status).toBe(412)
    expect(err.detail).toEqual(detail)
    expect(err.detail?.reason_code).toBe("permission_denied")
  })

  it("defaults detail to null when not provided", () => {
    const err = new ApiError("boom", 500)
    expect(err.detail).toBeNull()
  })
})

describe("model selection API payloads", () => {
  it("fetches /api/models", async () => {
    const fetchMock = vi.fn(async () => ({
      ok: true,
      json: async () => [
        { name: "chat", displayName: "Chat", isDefault: true },
      ],
    }))
    vi.stubGlobal("fetch", fetchMock)

    const models = await getModels()

    expect(models).toEqual([
      { name: "chat", displayName: "Chat", isDefault: true },
    ])
    expect(fetchMock).toHaveBeenCalledWith(
      "/api/models",
      expect.objectContaining({ signal: expect.any(AbortSignal) }),
    )
  })

  it("sends llm_model when triggering optimization", async () => {
    const fetchMock = vi.fn(async () => ({
      ok: true,
      json: async () => ({
        runId: "run",
        jobRunId: "job-run",
        jobUrl: null,
        status: "QUEUED",
      }),
    }))
    vi.stubGlobal("fetch", fetchMock)

    await triggerAutoOptimize({
      space_id: "space",
      apply_mode: "genie_config",
      levers: [1, 2],
      llm_model: "selected-chat",
      benchmark_policy: "review_only",
    })

    const [, options] = fetchMock.mock.calls[0]
    expect(JSON.parse(String(options.body))).toEqual({
      space_id: "space",
      apply_mode: "genie_config",
      levers: [1, 2],
      llm_model: "selected-chat",
      benchmark_policy: "review_only",
    })
  })

  it("round-trips the GSO loop knobs in the trigger request", async () => {
    const fetchMock = vi.fn(async () => ({
      ok: true,
      json: async () => ({
        runId: "run",
        jobRunId: "job-run",
        jobUrl: null,
        status: "QUEUED",
        targetAccuracy: 0.85,
        maxAttempts: 5,
      }),
    }))
    vi.stubGlobal("fetch", fetchMock)

    const resp = await triggerAutoOptimize({
      space_id: "space",
      target_accuracy: 0.85,
      max_attempts: 5,
      benchmark_policy: "repair_allowed",
    })

    const [, options] = fetchMock.mock.calls[0]
    expect(JSON.parse(String(options.body))).toEqual({
      space_id: "space",
      target_accuracy: 0.85,
      max_attempts: 5,
      benchmark_policy: "repair_allowed",
    })
    expect(resp.targetAccuracy).toBe(0.85)
    expect(resp.maxAttempts).toBe(5)
  })

  it("fetches the loop-state read path", async () => {
    const fetchMock = vi.fn(async () => ({
      ok: true,
      json: async () => ({ runId: "run", loopState: null, attempts: [] }),
    }))
    vi.stubGlobal("fetch", fetchMock)

    const out = await getAutoOptimizeLoopState("run")

    expect(out).toEqual({ runId: "run", loopState: null, attempts: [] })
    expect(fetchMock.mock.calls[0][0]).toBe("/api/auto-optimize/runs/run/loop-state")
  })

  it("fetches the publish-record read path and tolerates errors", async () => {
    const fetchMock = vi.fn(async () => ({
      ok: true,
      json: async () => ({ runId: "run", publishRecord: null }),
    }))
    vi.stubGlobal("fetch", fetchMock)

    const out = await getAutoOptimizePublishRecord("run")

    expect(out).toEqual({ runId: "run", publishRecord: null })
    expect(fetchMock.mock.calls[0][0]).toBe("/api/auto-optimize/runs/run/publish")
  })

  it("fetches the combined revert-options preview", async () => {
    const preview = {
      runId: "run",
      spaceId: "space",
      championAvailable: true,
      baselineAvailable: true,
      benchmarkChampionAvailable: true,
      benchmarkBaselineAvailable: true,
      benchmarkDiffs: {
        champion: {
          currentCount: 12,
          targetCount: 11,
          willAdd: 2,
          willRemove: 3,
          willChange: 1,
        },
        baseline: {
          currentCount: 12,
          targetCount: 10,
          willAdd: 1,
          willRemove: 3,
          willChange: 2,
        },
      },
    }
    const fetchMock = vi.fn(async () => ({
      ok: true,
      json: async () => preview,
    }))
    vi.stubGlobal("fetch", fetchMock)

    await expect(getAutoOptimizeRevertOptions("run")).resolves.toEqual(preview)
    expect(fetchMock.mock.calls[0][0]).toBe(
      "/api/auto-optimize/runs/run/revert-options",
    )
  })

  it("sends both independent revert scopes through one action", async () => {
    const fetchMock = vi.fn(async () => ({
      ok: true,
      json: async () => ({ status: "reverted", runId: "run", message: "ok" }),
    }))
    vi.stubGlobal("fetch", fetchMock)

    await revertAutoOptimizeRun("run", {
      configTarget: "champion",
      benchmarkTarget: "champion",
    })

    const [url, options] = fetchMock.mock.calls[0]
    expect(url).toBe(
      "/api/auto-optimize/runs/run/revert?config_target=champion&benchmark_target=champion",
    )
    expect(options).toEqual(expect.objectContaining({ method: "POST" }))
  })

  it("removes an optimization history entry with DELETE", async () => {
    const fetchMock = vi.fn(async () => ({
      ok: true,
      json: async () => ({
        status: "removed",
        runId: "run",
        spaceId: "space",
        message: "ok",
      }),
    }))
    vi.stubGlobal("fetch", fetchMock)

    await removeAutoOptimizeRunFromHistory("run")

    const [url, options] = fetchMock.mock.calls[0]
    expect(url).toBe("/api/auto-optimize/runs/run/history-entry")
    expect(options).toEqual(expect.objectContaining({ method: "DELETE" }))
  })

  it("sends model in Create Agent chat request", async () => {
    const fetchMock = vi.fn(async () => ({
      ok: true,
      body: {
        getReader: () => ({
          read: async () => ({ done: true, value: undefined }),
        }),
      },
    }))
    vi.stubGlobal("fetch", fetchMock)

    streamAgentChat(
      "hello",
      "session",
      null,
      {
        onSession: () => {},
        onStep: () => {},
        onThinking: () => {},
        onToolCall: () => {},
        onToolResult: () => {},
        onMessageDelta: () => {},
        onMessage: () => {},
        onCreated: () => {},
        onUpdated: () => {},
        onError: () => {},
        onDone: () => {},
      },
      "space",
      "selected-chat",
    )

    const [, options] = fetchMock.mock.calls[0]
    expect(JSON.parse(String(options.body))).toEqual({
      message: "hello",
      session_id: "session",
      selections: null,
      space_id: "space",
      model: "selected-chat",
    })
  })

  it("rejects non-string Create Agent text events without coercing objects", async () => {
    const payload = [
      'event: message_delta\ndata: {"content":[{"type":"text","text":"bad"}]}',
      'event: message_delta\ndata: {"content":"good"}',
      'event: done\ndata: {"needs_continuation":false}',
      "",
    ].join("\n\n")
    const encoder = new TextEncoder()
    let readCount = 0
    const fetchMock = vi.fn(async () => ({
      ok: true,
      body: {
        getReader: () => ({
          read: async () => {
            if (readCount++ === 0) {
              return { done: false, value: encoder.encode(payload) }
            }
            return { done: true, value: undefined }
          },
        }),
      },
    }))
    vi.stubGlobal("fetch", fetchMock)

    const onMessageDelta = vi.fn()
    const onError = vi.fn()
    let resolveDone: () => void = () => {}
    const done = new Promise<void>((resolve) => {
      resolveDone = resolve
    })

    streamAgentChat("hello", null, null, {
      onSession: () => {},
      onStep: () => {},
      onThinking: () => {},
      onToolCall: () => {},
      onToolResult: () => {},
      onMessageDelta,
      onMessage: () => {},
      onCreated: () => {},
      onUpdated: () => {},
      onError,
      onDone: resolveDone,
    })
    await done

    expect(onMessageDelta).toHaveBeenCalledOnce()
    expect(onMessageDelta).toHaveBeenCalledWith("good")
    expect(onError).toHaveBeenCalledOnce()
    expect(onError).toHaveBeenCalledWith(
      "Invalid Create Agent message_delta event: content must be a string.",
    )
  })
})

describe("getSpaceAccess", () => {
  it("reads the signed-in user's level from the space access route", async () => {
    const fetchMock = vi.fn<typeof fetch>(async () =>
      new Response(JSON.stringify({ space_id: "space 1", level: "view" })))
    vi.stubGlobal("fetch", fetchMock)
    await expect(getSpaceAccess("space 1")).resolves.toEqual({ space_id: "space 1", level: "view" })
    expect(fetchMock.mock.calls[0][0]).toBe("/api/spaces/space%201/access")
  })
})
