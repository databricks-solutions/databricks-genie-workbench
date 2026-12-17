/**
 * "Describe a change" + Apply waited on one request for the model's
 * answer, and the browser and the Apps proxy gave up at 30 s. The brief is now proposed in the background (api 1.212):
 * one POST that answers at once, then a poll of the app's memory until the proposal ends. Synthetic data only.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import {
  ApiError,
  BRIEF_POLL_MS,
  BRIEF_WAIT_MS,
  BriefProposalFailed,
  proposeGenieOneEvalScopePlanFromBrief,
} from "@/lib/api"
import type { BriefProposal, Plan } from "@/types"

const SCOPE_ID = "finance-revenue"
const PROPOSAL_ID = "3f2b8c1e-6a4d-4e2f-9b7a-1c0d2e3f4a5b"
const BRIEF = "Revenue by region"
const PROPOSALS = `/api/genie-one-eval/scopes/${SCOPE_ID}/plan/brief/proposals`
const PLAN = { scope_id: SCOPE_ID, scope_version: 1, plan_version: null, source: "brief", brief: BRIEF, cells: [], rubric_items: [] } as unknown as Plan

const proposal = (over: Partial<BriefProposal> = {}): BriefProposal => ({
  proposal_id: PROPOSAL_ID, scope_id: SCOPE_ID, brief: BRIEF, status: "proposing", plan: null, failure: null, ...over,
})

/** Each fetch answers the next [status, body]; the last one repeats. */
function replies(...answers: [number, unknown][]) {
  const calls: { url: string; method: string; body: unknown }[] = []
  const fetchMock = vi.fn(async (url: string, init?: RequestInit) => {
    calls.push({ url, method: init?.method ?? "GET", body: init?.body == null ? undefined : JSON.parse(String(init.body)) })
    const [status, body] = answers[Math.min(calls.length - 1, answers.length - 1)]
    return {
      ok: status >= 200 && status < 300, status, statusText: String(status),
      headers: new Headers({ "Content-Type": "application/json" }),
      json: async () => body, text: async () => JSON.stringify(body),
    }
  })
  vi.stubGlobal("fetch", fetchMock)
  return calls
}

async function settle<T>(promise: Promise<T>): Promise<T | unknown> {
  const caught = promise.catch((e: unknown) => e)
  await vi.runAllTimersAsync()
  return caught
}

beforeEach(() => { vi.useFakeTimers() })
afterEach(() => {
  vi.useRealTimers()
  vi.unstubAllGlobals()
})

describe("w20 a brief is proposed in the background and polled", () => {
  it("w20 starts once, polls while proposing, and gives the proposed plan", async () => {
    const calls = replies([202, proposal()], [200, proposal()], [200, proposal({ status: "proposed", plan: PLAN })])
    const result = await settle(proposeGenieOneEvalScopePlanFromBrief(SCOPE_ID, BRIEF))
    expect(result).toEqual({ built: true, data: PLAN })
    expect(calls.map((c) => `${c.method} ${c.url}`)).toEqual([
      `POST ${PROPOSALS}`, `GET ${PROPOSALS}/${PROPOSAL_ID}`, `GET ${PROPOSALS}/${PROPOSAL_ID}`])
    expect(calls[0].body).toEqual({ brief: BRIEF })
  })

  it("w20 waits BRIEF_POLL_MS between polls, so no request is held", async () => {
    const calls = replies([202, proposal()], [200, proposal()], [200, proposal({ status: "proposed", plan: PLAN })])
    void proposeGenieOneEvalScopePlanFromBrief(SCOPE_ID, BRIEF)
    await vi.advanceTimersByTimeAsync(0)
    expect(calls).toHaveLength(1)
    await vi.advanceTimersByTimeAsync(BRIEF_POLL_MS)
    expect(calls).toHaveLength(2)
    await vi.runAllTimersAsync()
  })

  it.each([
    ["model_timeout"], ["model_rate_limited"], ["model_unavailable"], ["asset_outside_scope"], ["brief_invalid"],
  ] as const)("w20 a failed proposal (%s) throws BriefProposalFailed with its failure", async (code) => {
    const failure = { code, detail: "words", asset: code === "asset_outside_scope" ? "main.hr.salaries" : null, cell_id: null, rule: null }
    replies([202, proposal()], [200, proposal({ status: "failed", failure })])
    const error = await settle(proposeGenieOneEvalScopePlanFromBrief(SCOPE_ID, BRIEF))
    expect(error).toBeInstanceOf(BriefProposalFailed)
    expect((error as BriefProposalFailed).code).toBe(code)
    expect((error as BriefProposalFailed).failure).toEqual(failure)
  })

  it("w20 a poll's 404 (the app restarted) is proposal_lost", async () => {
    replies([202, proposal()], [404, { detail: "Not Found" }])
    const error = await settle(proposeGenieOneEvalScopePlanFromBrief(SCOPE_ID, BRIEF))
    expect((error as BriefProposalFailed).code).toBe("proposal_lost")
  })

  it("w20 still proposing when the screen stops waiting is proposal_timed_out", async () => {
    const calls = replies([202, proposal()], [200, proposal()])
    const error = await settle(proposeGenieOneEvalScopePlanFromBrief(SCOPE_ID, BRIEF))
    expect((error as BriefProposalFailed).code).toBe("proposal_timed_out")
    expect(calls.length).toBeLessThanOrEqual(Math.ceil(BRIEF_WAIT_MS / BRIEF_POLL_MS) + 2)
  })

  it("w20 a refused start throws its ApiError, as planFromBrief did", async () => {
    replies([422, { detail: [{ type: "string_too_long", loc: ["body", "brief"], msg: "too long" }] }])
    const error = await settle(proposeGenieOneEvalScopePlanFromBrief(SCOPE_ID, BRIEF))
    expect(error).toBeInstanceOf(ApiError)
    expect((error as ApiError).status).toBe(422)
  })

  it("w20 a 501 start is not built, without polling", async () => {
    const calls = replies([501, { detail: "Not built yet" }])
    expect(await settle(proposeGenieOneEvalScopePlanFromBrief(SCOPE_ID, BRIEF))).toEqual({ built: false, detail: "Not built yet" })
    expect(calls).toHaveLength(1)
  })
})
