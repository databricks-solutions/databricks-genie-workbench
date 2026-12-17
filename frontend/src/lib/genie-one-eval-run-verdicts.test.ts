// the verdict client serves a live ask and a run's answer alike, and the caller's read-back
// (getGenieOneEvalVerdict, gap G3) mirrors backend/models.py CurrentVerdict and the ChatNote kinds of api 1.92.
// No network: fetch is stubbed.
import { afterEach, describe, expect, it, vi } from "vitest"
import { getGenieOneEvalVerdict, recordGenieOneEvalVerdict } from "./api"
import type { ChatNote, CurrentVerdict, VerdictRequest, VerdictResponse } from "@/types"

const RUN_ANSWER_REF = "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b:q-1:1"

afterEach(() => {
  vi.unstubAllGlobals()
})

describe("recordGenieOneEvalVerdict serves a run's answer as well as a live ask (api 1.92)", () => {
  it("posts a run's answer ref to the same route, encoded, and returns the recorded verdict", async () => {
    const response: VerdictResponse = {
      ref: RUN_ANSWER_REF,
      verdict: "right",
      recorded: true,
      trace_id: "tr-9",
      assessment_id: "a-4",
    }
    const fetchMock = vi.fn(async () => ({ ok: true, json: async () => response }))
    vi.stubGlobal("fetch", fetchMock)
    const body: VerdictRequest = { verdict: "right", note: null }

    const out = await recordGenieOneEvalVerdict(RUN_ANSWER_REF, body)

    const [url, init] = fetchMock.mock.calls[0] as unknown as [string, RequestInit]
    expect(url).toBe(`/api/genie-one-eval/ask/${encodeURIComponent(RUN_ANSWER_REF)}/verdict`)
    expect(init.method).toBe("POST")
    expect(out).toEqual(response)
  })
})

describe("getGenieOneEvalVerdict (api 1.92: GET /ask/{ref}/verdict, the caller's own verdict)", () => {
  it("gets the encoded ref's verdict with no body and returns the caller's current verdict", async () => {
    const current: CurrentVerdict = {
      ref: RUN_ANSWER_REF,
      verdict: "wrong",
      assessment_id: "a-7",
      trace_id: "tr-9",
    }
    const fetchMock = vi.fn(async () => ({ ok: true, json: async () => current }))
    vi.stubGlobal("fetch", fetchMock)

    const out = await getGenieOneEvalVerdict(RUN_ANSWER_REF)

    const [url, init] = fetchMock.mock.calls[0] as unknown as [string, RequestInit | undefined]
    expect(url).toBe(`/api/genie-one-eval/ask/${encodeURIComponent(RUN_ANSWER_REF)}/verdict`)
    expect(init?.method ?? "GET").toBe("GET")
    expect(init?.body).toBeUndefined()
    expect(out).toEqual(current)
  })

  it("returns a null verdict when the caller has recorded none", async () => {
    const none: CurrentVerdict = { ref: RUN_ANSWER_REF, verdict: null, assessment_id: null, trace_id: "tr-9" }
    vi.stubGlobal("fetch", vi.fn(async () => ({ ok: true, json: async () => none })))

    const out = await getGenieOneEvalVerdict(RUN_ANSWER_REF)

    expect(out.verdict).toBeNull()
    expect(out.assessment_id).toBeNull()
  })
})

describe("ChatNote kinds of api 1.92 (type shapes; the field-by-field parity is genie-one-eval.types.test.ts)", () => {
  it("carries each new kind with its own fields", () => {
    const notes: ChatNote[] = [
      { kind: "verdict_recorded", observation_ref: RUN_ANSWER_REF, verdict: "right" },
      { kind: "sources_corrected", draft_id: "0".repeat(32), question_id: "q-1", revision: 3 },
      { kind: "run_finished", run_id: "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b", status: "partial" },
    ]
    expect(notes.map((n) => n.kind)).toEqual(["verdict_recorded", "sources_corrected", "run_finished"])
  })
})
