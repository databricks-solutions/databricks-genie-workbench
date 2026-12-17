import { afterEach, describe, expect, it, vi } from "vitest"
import { loadContract } from "../../test-support/g1e-contract"
import {
  ApiError,
  compareGenieOneEvalRuns,
  downloadGenieOneEvalRecommendationArtifact,
  getGenieOneEvalRunQuestion,
  getGenieOneEvalRunReport,
  getGenieOneEvalRunScorecard,
  listGenieOneEvalRunRecommendations,
  listGenieOneEvalRuns,
  type NotBuiltOr,
} from "@/lib/api"
import { isForbidden, isNotFound, isUpstream } from "@/lib/genie-one-eval"

type Operation = {
  operationId: string
  "x-milestone"?: string
  "x-filled-by"?: string
  responses: Record<string, { content?: Record<string, { example?: unknown }> }>
}
// Null where .harness/ is stripped (upstream): the contract-driven suites skip,
// the rest still run. Throws where it is present but broken.
const contract = loadContract<{ paths: Record<string, Record<string, Operation>> }>("api/openapi.yaml")

const operations = Object.entries(contract?.paths ?? {}).flatMap(([path, methods]) =>
  Object.entries(methods)
    .filter(([, op]) => typeof op === "object" && op !== null && "operationId" in op)
    .map(([method, op]) => ({ path, method, op })),
)
// WI-M2-13's routes; api 1.21's routes (-19) are covered in genie-one-eval-ux2-api.test.ts.
const m2Operations = operations.filter(({ op }) => op["x-milestone"] === "M2" && op["x-filled-by"] === "WI-M2-13")

const RUN_ID = "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b"
const WITH_RUN_ID = "0b1c2d3e-4f5a-4b6c-8d7e-9f0a1b2c3d4e"
const QUESTION_ID = "q_net_revenue.1"
const RECOMMENDATION_ID = "92908a6ba721".padEnd(64, "0")

/** One client function per operation, and the query it adds to the contract path. */
const ROUTES: Record<string, { call: () => Promise<NotBuiltOr<unknown>>; query?: string }> = {
  getRunQuestion: { call: () => getGenieOneEvalRunQuestion(RUN_ID, QUESTION_ID) },
  getRunScorecard: { call: () => getGenieOneEvalRunScorecard(RUN_ID) },
  listRunRecommendations: { call: () => listGenieOneEvalRunRecommendations(RUN_ID) },
  getRunReport: { call: () => getGenieOneEvalRunReport(RUN_ID) },
  compareRuns: { call: () => compareGenieOneEvalRuns(RUN_ID, WITH_RUN_ID), query: `?with=${WITH_RUN_ID}` },
  downloadRecommendationArtifact: { call: () => downloadGenieOneEvalRecommendationArtifact(RECOMMENDATION_ID) },
}

function expectedUrl(path: string, query = ""): string {
  return (
    path
      .replace("{run_id}", RUN_ID)
      .replace("{question_id}", QUESTION_ID)
      .replace("{recommendation_id}", RECOMMENDATION_ID) + query
  )
}

function stubFetch(status: number, body: unknown, headers: Record<string, string> = {}) {
  const fetchMock = vi.fn(async (url: string, init?: RequestInit) => {
    void url
    void init
    return {
      ok: status >= 200 && status < 300,
      status,
      statusText: String(status),
      headers: new Headers(headers),
      json: async () => body,
      text: async () => (typeof body === "string" ? body : JSON.stringify(body)),
    }
  })
  vi.stubGlobal("fetch", fetchMock)
  return fetchMock
}

afterEach(() => {
  vi.unstubAllGlobals()
})

describe.skipIf(contract == null)("wi_m2_28 a client function for every M2 route (AC-07)", () => {
  it("wi_m2_28 the route table names exactly the contract's M2 operations", () => {
    expect(Object.keys(ROUTES).sort()).toEqual(m2Operations.map(({ op }) => op.operationId).sort())
    expect(m2Operations).toHaveLength(6)
  })
})

describe.skipIf(contract == null)("wi_m2_28 M2 client functions from the contract (AC-03, AC-04)", () => {
  for (const { path, method, op } of m2Operations) {
    const route = ROUTES[op.operationId]
    const ok = Object.entries(op.responses["200"].content ?? {})[0]

    it(`wi_m2_28 ${op.operationId} calls ${method.toUpperCase()} ${path} and returns the 200 body as built`, async () => {
      const [mediaType, { example }] = ok
      const fetchMock = stubFetch(200, example, { "Content-Type": `${mediaType}; charset=utf-8` })
      const result = await route.call()
      expect(fetchMock).toHaveBeenCalledTimes(1)
      const [url, init] = fetchMock.mock.calls[0]
      expect(url).toBe(expectedUrl(path, route.query))
      expect((init?.method ?? "GET").toLowerCase()).toBe(method)
      expect(result.built).toBe(true)
      if (!result.built) return
      if (op.operationId === "downloadRecommendationArtifact") {
        expect(result.data).toMatchObject({ body: example, media_type: mediaType })
      } else {
        expect(result.data).toEqual(example)
      }
    })

    it(`wi_m2_28 ${op.operationId} returns not built for 501 NotBuilt, without throwing`, async () => {
      expect(op.responses).toHaveProperty("501")
      stubFetch(501, { detail: "Not built yet" })
      await expect(route.call()).resolves.toEqual({ built: false, detail: "Not built yet" })
    })

    const thrown = Object.keys(op.responses).filter((code) => code !== "200" && code !== "501")
    it.each(thrown)(`wi_m2_28 ${op.operationId} throws ApiError for %s`, async (code) => {
      stubFetch(Number(code), { detail: "nope" })
      const error = await route.call().catch((e: unknown) => e)
      expect(error).toBeInstanceOf(ApiError)
      expect((error as ApiError).status).toBe(Number(code))
    })
  }
})

describe("wi_m2_28 M2 client functions (AC-03, AC-04)", () => {
  it("wi_m2_28 every M2 function returns not built for a 501", async () => {
    stubFetch(501, { detail: "Not built yet" })
    for (const route of Object.values(ROUTES)) {
      await expect(route.call()).resolves.toEqual({ built: false, detail: "Not built yet" })
    }
  })

  it("wi_m2_28 the M1 gates still read an M2 route's 403, 404 and 502", async () => {
    stubFetch(403, { detail: "no" })
    expect(isForbidden(await getGenieOneEvalRunScorecard(RUN_ID).catch((e: unknown) => e))).toBe(true)
    stubFetch(404, { detail: "Not Found" })
    expect(isNotFound(await getGenieOneEvalRunScorecard(RUN_ID).catch((e: unknown) => e))).toBe(true)
    stubFetch(502, { detail: "warehouse" })
    expect(isUpstream(await getGenieOneEvalRunScorecard(RUN_ID).catch((e: unknown) => e))).toBe(true)
  })

  it("wi_m2_28 path segments and the compare query are URL-encoded", async () => {
    const fetchMock = stubFetch(501, { detail: "Not built yet" })
    await getGenieOneEvalRunQuestion("a/b", "q 1")
    await compareGenieOneEvalRuns(RUN_ID, "x&y")
    expect(fetchMock.mock.calls.map(([url]) => url)).toEqual([
      "/api/genie-one-eval/runs/a%2Fb/questions/q%201",
      `/api/genie-one-eval/runs/${RUN_ID}/compare?with=x%26y`,
    ])
  })
})

describe("wi_m2_28 artifact download (AC-06)", () => {
  it("wi_m2_28 reads the body as text, the media type and the Content-Disposition filename", async () => {
    stubFetch(200, "# Net revenue\n", {
      "Content-Type": "text/markdown; charset=utf-8",
      "Content-Disposition": 'attachment; filename="page-92908a6ba721.md"',
    })
    await expect(downloadGenieOneEvalRecommendationArtifact(RECOMMENDATION_ID)).resolves.toEqual({
      built: true,
      data: { body: "# Net revenue\n", media_type: "text/markdown", filename: "page-92908a6ba721.md" },
    })
  })

  it("wi_m2_28 a download without Content-Disposition has a null filename", async () => {
    stubFetch(200, "SELECT 1", { "Content-Type": "application/sql" })
    const result = await downloadGenieOneEvalRecommendationArtifact(RECOMMENDATION_ID)
    expect(result).toEqual({ built: true, data: { body: "SELECT 1", media_type: "application/sql", filename: null } })
  })
})

describe("wi_m2_28 listGenieOneEvalRuns question_set_ref (AC-05)", () => {
  it("wi_m2_28 without a question set the URL is the M1 URL", async () => {
    const fetchMock = stubFetch(200, [])
    await listGenieOneEvalRuns()
    await listGenieOneEvalRuns(5)
    expect(fetchMock.mock.calls.map(([url]) => url)).toEqual([
      "/api/genie-one-eval/runs?limit=20",
      "/api/genie-one-eval/runs?limit=5",
    ])
  })

  it("wi_m2_28 a question set adds question_set_ref, encoded", async () => {
    const fetchMock = stubFetch(200, [])
    await listGenieOneEvalRuns(20, "/Volumes/main/g1e/question_sets/finance.yaml")
    expect(fetchMock.mock.calls[0][0]).toBe(
      "/api/genie-one-eval/runs?limit=20&question_set_ref=%2FVolumes%2Fmain%2Fg1e%2Fquestion_sets%2Ffinance.yaml",
    )
  })
})

// api 1.13 (F-073 option (c)): the version 409's example, from the contract.
type Conflict = { content?: Record<string, { "x-example-versions"?: { detail: string } }> }
const compare409 = contract?.paths["/api/genie-one-eval/runs/{run_id}/compare"]?.get?.responses["409"] as Conflict | undefined
const versionsExample = compare409?.content?.["application/json"]?.["x-example-versions"]

describe.skipIf(versionsExample == null)("wi_m2_03 compareRuns' version 409 reaches the view as its detail (api 1.13)", () => {
  it("wi_m2_03 the contract's example is the like-for-like sentence", () => {
    expect(versionsExample!.detail).toMatch(/^These runs used different versions of .+ \(.+ and .+\), so they aren't compared like for like\.$/)
  })

  it("wi_m2_03 the client throws ApiError 409 with the detail as message and body, never not built", async () => {
    stubFetch(409, versionsExample)
    const error = await compareGenieOneEvalRuns(RUN_ID, WITH_RUN_ID).catch((e: unknown) => e)
    expect(error).toBeInstanceOf(ApiError)
    expect((error as ApiError).status).toBe(409)
    expect((error as ApiError).message).toBe(versionsExample!.detail)
    expect((error as ApiError).body).toEqual(versionsExample)
  })
})
