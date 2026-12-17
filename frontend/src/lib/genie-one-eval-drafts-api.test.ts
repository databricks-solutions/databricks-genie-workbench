import { afterEach, describe, expect, it, vi } from "vitest"
import {
  ApiError,
  createQuestionSetDraft,
  editQuestionSetDraft,
  importQuestionSetDraftCsv,
  readQuestionSetDraft,
  retargetQuestionSetDraft,
  saveQuestionSetDraft,
} from "@/lib/api"
import type { Draft, DraftCsvResult, DraftEditRequest, SavedVersion } from "@/types"

// api 1.86: the draft routes' client functions. Each is the route the contract names,
// with the method and the body it takes; a stale revision is an ApiError, as every route's refusal is.

const DRAFT_ID = "0123456789abcdef0123456789abcdef"
const BASE = "/api/genie-one-eval/question-sets/drafts"

const draft: Draft = {
  draft_id: DRAFT_ID,
  name: "finance revenue checks",
  owner: "member@example.com",
  revision: 1,
  questions: [],
  created_at: "2026-12-02T10:00:00Z",
  updated_at: "2026-12-02T10:00:00Z",
}

function stubFetch(status: number, body: unknown) {
  const fetchMock = vi.fn(async (url: string, init?: RequestInit) => {
    void url
    void init
    return {
      ok: status >= 200 && status < 300,
      status,
      statusText: String(status),
      headers: new Headers({ "Content-Type": "application/json" }),
      json: async () => body,
      text: async () => JSON.stringify(body),
    }
  })
  vi.stubGlobal("fetch", fetchMock)
  return fetchMock
}

afterEach(() => {
  vi.unstubAllGlobals()
})

describe("question-set draft routes (api 1.86)", () => {
  it("creates a draft with a POST of the name", async () => {
    const fetchMock = stubFetch(201, draft)
    const result = await createQuestionSetDraft({ name: "finance revenue checks" })
    expect(result).toEqual(draft)
    const [url, init] = fetchMock.mock.calls[0]
    expect(url).toBe(BASE)
    expect(init?.method).toBe("POST")
    expect(JSON.parse(String(init?.body))).toEqual({ name: "finance revenue checks" })
  })

  it("reads the owner's draft with a GET of its id", async () => {
    const fetchMock = stubFetch(200, draft)
    await readQuestionSetDraft(DRAFT_ID)
    const [url, init] = fetchMock.mock.calls[0]
    expect(url).toBe(`${BASE}/${DRAFT_ID}`)
    expect(init?.method ?? "GET").toBe("GET")
  })

  it("edits with a POST to /edits, naming the revision it read", async () => {
    const fetchMock = stubFetch(200, { ...draft, revision: 2 })
    const request: DraftEditRequest = {
      revision: 1,
      edits: [{ op: "add", question_id: "q-net-revenue", question: "What was net revenue last quarter?" }],
    }
    const result = await editQuestionSetDraft(DRAFT_ID, request)
    expect(result.revision).toBe(2)
    const [url, init] = fetchMock.mock.calls[0]
    expect(url).toBe(`${BASE}/${DRAFT_ID}/edits`)
    expect(init?.method).toBe("POST")
    expect(JSON.parse(String(init?.body))).toEqual(request)
  })

  it("saves with a POST to /save and returns the version and its ref", async () => {
    const saved: SavedVersion = {  // ADR-112: the benchmark version the save wrote
      benchmark_id: "finance_checks",
      version: 2,
      question_set_ref: "main.demo.benchmark_finance_checks__b2",
      skipped: 0,
    }
    const fetchMock = stubFetch(200, saved)
    const result = await saveQuestionSetDraft(DRAFT_ID, { revision: 2 })
    expect(result).toEqual(saved)
    const [url, init] = fetchMock.mock.calls[0]
    expect(url).toBe(`${BASE}/${DRAFT_ID}/save`)
    expect(JSON.parse(String(init?.body))).toEqual({ revision: 2 })
  })

  it("lane B22 (request y): retargets the draft by POSTing the revision and the benchmark, or null for a new one", async () => {
    const fetchMock = stubFetch(200, { ...draft, revision: 3, benchmark_id: "finance_checks", base_version: 1 })
    const moved = await retargetQuestionSetDraft(DRAFT_ID, { revision: 2, benchmark_id: "finance_checks" })
    expect((moved as Draft).benchmark_id).toBe("finance_checks")
    const [url, init] = fetchMock.mock.calls[0]
    expect(url).toBe(`${BASE}/${DRAFT_ID}/target`)
    expect(init?.method).toBe("POST")
    expect(JSON.parse(String(init?.body))).toEqual({ revision: 2, benchmark_id: "finance_checks" })
    await retargetQuestionSetDraft(DRAFT_ID, { revision: 3, benchmark_id: null })
    expect(JSON.parse(String(fetchMock.mock.calls[1][1]?.body))).toEqual({ revision: 3, benchmark_id: null })
  })

  it("refuses a stale revision as an ApiError with status 409", async () => {
    stubFetch(409, { detail: "stale_revision" })
    const failure = await editQuestionSetDraft(DRAFT_ID, { revision: 1, edits: [{ op: "remove", question_id: "q" }] })
      .catch((error: unknown) => error)
    expect(failure).toBeInstanceOf(ApiError)
    expect((failure as ApiError).status).toBe(409)
  })

  it("sends a CSV file as text/csv to /csv, naming the revision it read", async () => {
    const reply: DraftCsvResult = { ...draft, revision: 2, rows: [{ row: 1, status: "added", question_id: "csv-0123456789ab", reason: null }] }
    const fetchMock = stubFetch(200, reply)
    const file = "question\nWhat was net revenue last quarter?\n"
    expect(await importQuestionSetDraftCsv(DRAFT_ID, 1, file)).toEqual(reply)
    const [url, init] = fetchMock.mock.calls[0]
    expect(url).toBe(`${BASE}/${DRAFT_ID}/csv?revision=1`)
    expect(init?.method).toBe("POST")
    expect(new Headers(init?.headers).get("Content-Type")).toBe("text/csv")
    expect(init?.body).toBe(file)
  })
})
