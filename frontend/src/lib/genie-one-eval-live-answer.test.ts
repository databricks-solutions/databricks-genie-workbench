// api 1.122: the typed client reads a live answer back for its asker, from the stored observation.
// It mirrors backend/models.py LiveAnswerView. No network: fetch is stubbed.
import { afterEach, describe, expect, it, vi } from "vitest"
import { getLiveAnswer } from "./api"
import type { LiveAnswerView } from "@/types"

const RUN_ANSWER_REF = "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b:ask-1:1"

afterEach(() => {
  vi.unstubAllGlobals()
})

describe("getLiveAnswer (api 1.122, lane P9: GET /ask/{ref})", () => {
  it("gets the encoded ref's stored answer with no body and returns it as the asker reads it back", async () => {
    const answer: LiveAnswerView = {
      ref: RUN_ANSWER_REF,
      run_id: "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b",
      question_id: "ask-1",
      question: "What was net revenue last quarter?",
      status: "completed",
      answer: "Net revenue was 3.9 million.",
      citations: [{ kind: "table_or_metric_view", ref: "main.demo.mv_revenue", label: "Revenue", url: "https://ws/mv", names_a_source: true }],
      tool_calls: null,
      error: null,
    }
    const fetchMock = vi.fn(async () => ({ ok: true, json: async () => answer }))
    vi.stubGlobal("fetch", fetchMock)

    const out = await getLiveAnswer(RUN_ANSWER_REF)

    const [url, init] = fetchMock.mock.calls[0] as unknown as [string, RequestInit | undefined]
    expect(url).toBe(`/api/genie-one-eval/ask/${encodeURIComponent(RUN_ANSWER_REF)}`)
    expect(init?.method ?? "GET").toBe("GET")
    expect(init?.body).toBeUndefined()
    expect(out).toEqual(answer)
  })

  it("passes an error answer through with its words and no answer text", async () => {
    const failed: LiveAnswerView = {
      ref: RUN_ANSWER_REF, run_id: "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b", question_id: "ask-1", question: null,
      status: "error", answer: null, citations: [], tool_calls: null, error: "Genie One didn't answer in time.",
    }
    vi.stubGlobal("fetch", vi.fn(async () => ({ ok: true, json: async () => failed })))

    const out = await getLiveAnswer(RUN_ANSWER_REF)

    expect(out.status).toBe("error")
    expect(out.answer).toBeNull()
    expect(out.error).toBe("Genie One didn't answer in time.")
  })
})
