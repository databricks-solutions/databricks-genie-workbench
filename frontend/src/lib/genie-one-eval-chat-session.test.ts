// Chat request m (api 1.86 route, api 1.88 field): the Chat session reader in api.ts.
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { ApiError, getGenieOneEvalChatSession, listQuestionSetDrafts } from "@/lib/api"

const SESSION = "c".repeat(32)
const fetchMock = vi.fn()

beforeEach(() => {
  fetchMock.mockReset()
  vi.stubGlobal("fetch", fetchMock)
})
afterEach(() => {
  vi.unstubAllGlobals()
})

describe("getGenieOneEvalChatSession", () => {
  it("reads the caller's session from GET /chat/sessions/{id}, with the saved field", async () => {
    const body = {
      session_id: SESSION, history: [], draft_id: null, run_ids: [],
      saved: { revision: 3, question_set_ref: "/Volumes/c/s/question_sets/d.yaml" },
    }
    fetchMock.mockResolvedValueOnce(new Response(JSON.stringify(body), { status: 200 }))

    const session = await getGenieOneEvalChatSession(SESSION)

    expect(session.saved).toEqual({ revision: 3, question_set_ref: "/Volumes/c/s/question_sets/d.yaml" })
    const url = String(fetchMock.mock.calls[0][0])
    expect(url.endsWith(`/api/genie-one-eval/chat/sessions/${SESSION}`)).toBe(true)
  })

  it("encodes the session ID in the path", async () => {
    fetchMock.mockResolvedValueOnce(new Response(JSON.stringify({ session_id: SESSION }), { status: 200 }))

    await getGenieOneEvalChatSession("a/b")

    expect(String(fetchMock.mock.calls[0][0])).toContain("/chat/sessions/a%2Fb")
  })

  it("throws an ApiError carrying the 404 for someone else's, an expired or a deleted session", async () => {
    fetchMock.mockResolvedValueOnce(new Response(JSON.stringify({ detail: "not found" }), { status: 404 }))

    const failure = await getGenieOneEvalChatSession(SESSION).catch((error: unknown) => error)

    expect(failure).toBeInstanceOf(ApiError)
    expect((failure as ApiError).status).toBe(404)
  })
})

describe("listQuestionSetDrafts (api 1.89, request p)", () => {
  it("reads the caller's drafts from GET /question-sets/drafts with the limit", async () => {
    const summary = { draft_id: "d".repeat(32), name: "finance", revision: 2, question_count: 3, updated_at: "2026-12-02T10:00:00Z" }
    fetchMock.mockResolvedValueOnce(new Response(JSON.stringify([summary]), { status: 200 }))

    const drafts = await listQuestionSetDrafts(5)

    expect(drafts).toEqual([summary])
    expect(String(fetchMock.mock.calls[0][0])).toContain("/api/genie-one-eval/question-sets/drafts?limit=5")
  })
})
