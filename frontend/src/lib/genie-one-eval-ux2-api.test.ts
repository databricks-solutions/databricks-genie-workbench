import { afterEach, describe, expect, it, vi } from "vitest"
import { loadContract } from "../../test-support/g1e-contract"
import {
  ApiError,
  cancelGenieOneEvalRun,
  getGenieOneEvalRunChanges,
  markGenieOneEvalRecommendationApplied,
  retestGenieOneEvalRecommendation,
  retestGenieOneEvalRecommendations,
  planGenieOneEvalRetest,
  setGenieOneEvalRunAsBaseline,
} from "@/lib/api"

type Operation = {
  operationId: string
  "x-filled-by"?: string
  responses: Record<string, { content?: Record<string, { example?: unknown }> }>
}
// Null where .harness/ is stripped (upstream): the contract-driven suites skip.
const contract = loadContract<{ paths: Record<string, Record<string, Operation>> }>("api/openapi.yaml")

const ux2Operations = Object.entries(contract?.paths ?? {}).flatMap(([path, methods]) =>
  Object.entries(methods)
    .filter(([, op]) => typeof op === "object" && op !== null && (op["x-filled-by"] ?? "").startsWith("WI-UX2-"))
    .map(([method, op]) => ({ path, method, op })),
)

const RUN_ID = "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b"
const RECOMMENDATION_ID = "92908a6ba721".padEnd(64, "0")
const BODY = { recommendation_ids: [RECOMMENDATION_ID] }

/** One client function per WI-UX2 route; `stub` marks one still answering 501 (none from api 1.22). */
const ROUTES: Record<string, { call: () => Promise<unknown>; stub: boolean; body?: unknown }> = {
  getRunChanges: { call: () => getGenieOneEvalRunChanges(RUN_ID), stub: false },
  setRunAsBaseline: { call: () => setGenieOneEvalRunAsBaseline(RUN_ID), stub: false },
  cancelRun: { call: () => cancelGenieOneEvalRun(RUN_ID), stub: false },
  markRecommendationApplied: { call: () => markGenieOneEvalRecommendationApplied(RECOMMENDATION_ID), stub: false },
  retestRecommendation: { call: () => retestGenieOneEvalRecommendation(RECOMMENDATION_ID), stub: false },
  retestRecommendations: { call: () => retestGenieOneEvalRecommendations(BODY), stub: false, body: BODY },
  // Lane M24d (the the retest's plan, read without starting it.
  planRetest: { call: () => planGenieOneEvalRetest(BODY), stub: false, body: BODY },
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

describe.skipIf(contract == null)("wi_ux2_18 a client function for every api 1.21 route (AC-WI-UX2-18.8)", () => {
  it("wi_ux2_18 the route table names exactly the contract's WI-UX2 operations", () => {
    expect(Object.keys(ROUTES).sort()).toEqual(ux2Operations.map(({ op }) => op.operationId).sort())
  })

  for (const { path, method, op } of ux2Operations) {
    const route = ROUTES[op.operationId]

    it(`wi_ux2_18 ${op.operationId} calls ${method.toUpperCase()} ${path} and returns the 200 body`, async () => {
      const example = Object.values(op.responses["200"].content ?? {})[0]?.example ?? {}
      const fetchMock = stubFetch(200, example)
      const result = await route.call()
      const [url, init] = fetchMock.mock.calls[0]
      expect(url).toBe(path.replace("{run_id}", RUN_ID).replace("{recommendation_id}", RECOMMENDATION_ID))
      expect((init?.method ?? "GET").toLowerCase()).toBe(method)
      if (route.body !== undefined) expect(JSON.parse(String(init?.body))).toEqual(route.body)
      expect(result).toEqual(route.stub ? { built: true, data: example } : example)
    })

    it(`wi_ux2_18 ${op.operationId} has a 501 exactly when it is still a WI-UX2-19 stub`, async () => {
      expect("501" in op.responses).toBe(route.stub)
      if (!route.stub) return
      stubFetch(501, { detail: "Not built yet" })
      await expect(route.call()).resolves.toEqual({ built: false, detail: "Not built yet" })
    })

    const thrown = Object.keys(op.responses).filter((code) => code !== "200" && code !== "501")
    it.each(thrown)(`wi_ux2_18 ${op.operationId} throws ApiError for %s`, async (code) => {
      stubFetch(Number(code), { detail: "nope" })
      const error = await route.call().catch((e: unknown) => e)
      expect(error).toBeInstanceOf(ApiError)
      expect((error as ApiError).status).toBe(Number(code))
    })
  }
})

describe("wi_ux2_18 getRunChanges' query (AC-WI-UX2-18.4)", () => {
  it("wi_ux2_18 no with means the baseline; with is URL-encoded", async () => {
    const fetchMock = stubFetch(200, {})
    await getGenieOneEvalRunChanges(RUN_ID)
    await getGenieOneEvalRunChanges(RUN_ID, "x&y")
    expect(fetchMock.mock.calls.map(([url]) => url)).toEqual([
      `/api/genie-one-eval/runs/${RUN_ID}/changes`,
      `/api/genie-one-eval/runs/${RUN_ID}/changes?with=x%26y`,
    ])
  })
})
