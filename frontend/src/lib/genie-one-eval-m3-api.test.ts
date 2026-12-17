import { afterEach, describe, expect, it, vi } from "vitest"
import { loadContract } from "../../test-support/g1e-contract"
import {
  ApiError,
  createGenieOneEvalScope,
  clearRunMapCache,
  decideGenieOneEvalPattern,
  getGenieOneEvalGenerateRun,
  getGenieOneEvalLatestGenerateRun,
  getGenieOneEvalRunMap,
  getGenieOneEvalRunMatrix,
  getGenieOneEvalRunMemory,
  getGenieOneEvalRunScorecardByLevel,
  getGenieOneEvalScope,
  getGenieOneEvalScopeAccess,
  getGenieOneEvalScopeEstimate,
  getGenieOneEvalScopePlan,
  getGenieOneEvalBriefProposal,
  listGenieOneEvalBenchmarkItems,
  listGenieOneEvalImportedQuestions,
  listGenieOneEvalOwnerEntries,
  listGenieOneEvalPersonaSuggestions,
  listGenieOneEvalScopeAssets,
  listGenieOneEvalScopeBenchmarks,
  listGenieOneEvalScopePatterns,
  listGenieOneEvalScopePersonas,
  listGenieOneEvalScopes,
  planGenieOneEvalScopeFromBrief,
  resolveGenieOneEvalScope,
  saveGenieOneEvalScope,
  saveGenieOneEvalScopePlan,
  scopeErrorOf,
  startGenieOneEvalBriefProposal,
  startGenieOneEvalGenerate,
  upsertGenieOneEvalScopePersona,
  type NotBuiltOr,
} from "@/lib/api"
import { isForbidden, isNotFound, isUpstream } from "@/lib/genie-one-eval"
import type { CreateScopeRequest, PatternDecisionRequest, PersonaUpsertRequest, SavePlanRequest, SaveScopeRequest } from "@/types"

type Operation = {
  operationId: string
  "x-milestone"?: string
  requestBody?: { content: Record<string, { example?: unknown }> }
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
const m3Operations = operations.filter(({ op }) => String(op["x-milestone"] ?? "").startsWith("M3"))
const requestExample = (operationId: string) =>
  Object.values(operations.find(({ op }) => op.operationId === operationId)?.op.requestBody?.content ?? {})[0]?.example

const SCOPE_ID = "finance-revenue"
const RUN_ID = "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b"
const GENERATE_RUN_ID = "5d1c2b3a-4e5f-4a6b-8c7d-9e0f1a2b3c4d"
const PATTERN_ID = "main.demo.mv_revenue:comparison"
const PERSONA_ID = "finance-analyst"
const ENTRY_ID = "5f0c3c9a-8f4e-4a1b-9c2d-1e2f3a4b5c6d"
const PROPOSAL_ID = "3f2b8c1e-6a4d-4e2f-9b7a-1c0d2e3f4a5b"

/** One client function per operation, the query it adds to the contract path, and the body it sends. */
const ROUTES: Record<string, { call: () => Promise<NotBuiltOr<unknown>>; query?: string; body?: () => unknown }> = {
  listScopes: { call: () => listGenieOneEvalScopes() },
  createScope: { call: () => createGenieOneEvalScope(requestExample("createScope") as CreateScopeRequest), body: () => requestExample("createScope") },
  listScopeAssets: { call: () => listGenieOneEvalScopeAssets({ kind: "metric_view", q: "rev", limit: 50 }), query: "?kind=metric_view&q=rev&limit=50" },
  getScope: { call: () => getGenieOneEvalScope(SCOPE_ID, 2), query: "?version=2" },
  saveScope: { call: () => saveGenieOneEvalScope(SCOPE_ID, requestExample("saveScope") as SaveScopeRequest), body: () => requestExample("saveScope") },
  resolveScope: { call: () => resolveGenieOneEvalScope(SCOPE_ID) },
  getScopeAccess: { call: () => getGenieOneEvalScopeAccess(SCOPE_ID) },
  getScopePlan: { call: () => getGenieOneEvalScopePlan(SCOPE_ID) },
  saveScopePlan: { call: () => saveGenieOneEvalScopePlan(SCOPE_ID, requestExample("saveScopePlan") as SavePlanRequest), body: () => requestExample("saveScopePlan") },
  planFromBrief: {
    call: () => planGenieOneEvalScopeFromBrief(SCOPE_ID, (requestExample("planFromBrief") as { brief: string }).brief),
    body: () => requestExample("planFromBrief"),
  },
  // api 1.212: the brief proposed in the background, and its poll
  proposePlanFromBrief: {
    call: () => startGenieOneEvalBriefProposal(SCOPE_ID, (requestExample("proposePlanFromBrief") as { brief: string }).brief),
    body: () => requestExample("proposePlanFromBrief"),
  },
  getBriefProposal: { call: () => getGenieOneEvalBriefProposal(SCOPE_ID, PROPOSAL_ID) },
  getScopeEstimate: { call: () => getGenieOneEvalScopeEstimate(SCOPE_ID, 2), query: "?plan_version=2" },
  startGenerate: { call: () => startGenieOneEvalGenerate(SCOPE_ID, 2), body: () => requestExample("startGenerate") },
  getGenerateRun: { call: () => getGenieOneEvalGenerateRun(SCOPE_ID, GENERATE_RUN_ID) },
  getLatestGenerateRun: { call: () => getGenieOneEvalLatestGenerateRun(SCOPE_ID) },
  listScopeBenchmarks: { call: () => listGenieOneEvalScopeBenchmarks(SCOPE_ID) },
  listBenchmarkItems: { call: () => listGenieOneEvalBenchmarkItems(SCOPE_ID, 1, true), query: "?holdout=true" },
  listImportedQuestions: { call: () => listGenieOneEvalImportedQuestions(SCOPE_ID, 1) },
  listScopePatterns: { call: () => listGenieOneEvalScopePatterns(SCOPE_ID, 1), query: "?benchmark_version=1" },
  decidePattern: {
    call: () => decideGenieOneEvalPattern(SCOPE_ID, PATTERN_ID, requestExample("decidePattern") as PatternDecisionRequest),
    body: () => requestExample("decidePattern"),
  },
  getRunScorecardByLevel: { call: () => getGenieOneEvalRunScorecardByLevel(RUN_ID) },
  listScopePersonas: { call: () => listGenieOneEvalScopePersonas(SCOPE_ID) },
  upsertScopePersona: {
    call: () => upsertGenieOneEvalScopePersona(SCOPE_ID, PERSONA_ID, requestExample("upsertScopePersona") as PersonaUpsertRequest),
    body: () => requestExample("upsertScopePersona"),
  },
  listPersonaSuggestions: { call: () => listGenieOneEvalPersonaSuggestions(SCOPE_ID) },
  getRunMatrix: { call: () => getGenieOneEvalRunMatrix(RUN_ID) },
  getRunMemory: { call: () => getGenieOneEvalRunMemory(RUN_ID) },
  // api 1.70: the Owners read; 1.156: its add and end routes are retired
  listScopeOwnerEntries: { call: () => listGenieOneEvalOwnerEntries() },
  // M3b: getRunMap (api 1.77): the run scope by default
  getRunMap: { call: () => getGenieOneEvalRunMap(RUN_ID), query: "?scope=run" },
}

function expectedUrl(path: string, query = ""): string {
  return (
    path
      .replace("{scope_id}", SCOPE_ID)
      .replace("{run_id}", RUN_ID)
      .replace("{generate_run_id}", GENERATE_RUN_ID)
      .replace("{benchmark_version}", "1")
      .replace("{pattern_id}", encodeURIComponent(PATTERN_ID))
      .replace("{persona_id}", PERSONA_ID)
      .replace("{entry_id}", ENTRY_ID)
      .replace("{proposal_id}", PROPOSAL_ID) + query
  )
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
  clearRunMapCache()  // A finished map is kept per run; each case here reads afresh
})

describe.skipIf(contract == null)("wi_m3g_01 every api 1.15 M3 operation has a typed client call (AC-04)", () => {
  it("wi_m3g_01 the route table names exactly the contract's M3 operations", () => {
    expect(Object.keys(ROUTES).sort()).toEqual(m3Operations.map(({ op }) => op.operationId).sort())
    expect(m3Operations).toHaveLength(29) // api 1.212: proposePlanFromBrief and getBriefProposal; api 1.37: getLatestGenerateRun; 1.38: listImportedQuestions; 1.41: getScopeAccess; 1.70: the three owner entry routes; 1.77 (M3b): getRunMap; 1.156: the owner entries' add and end retired
  })

  for (const { path, method, op } of m3Operations) {
    const route = ROUTES[op.operationId]
    const okCode = Object.keys(op.responses).find((code) => code.startsWith("2"))!
    const example = Object.values(op.responses[okCode].content ?? {})[0]?.example

    it(`wi_m3g_01 ${op.operationId} calls ${method.toUpperCase()} ${path} and returns the ${okCode} body as built`, async () => {
      const fetchMock = stubFetch(Number(okCode), example)
      const result = await route.call()
      expect(fetchMock).toHaveBeenCalledTimes(1)
      const [url, init] = fetchMock.mock.calls[0]
      expect(url).toBe(expectedUrl(path, route.query))
      expect((init?.method ?? "GET").toLowerCase()).toBe(method)
      if (route.body) expect(JSON.parse(String(init?.body))).toEqual(route.body())
      else expect(init?.body).toBeUndefined()
      expect(result).toEqual({ built: true, data: example })
    })

    it(`wi_m3g_01 ${op.operationId} returns not built for 501 NotBuilt, without throwing`, async () => {
      expect(op.responses).toHaveProperty("501")
      stubFetch(501, { detail: "Not built yet" })
      // Caught, so a call that throws fails on the assertion, not on the rejection.
      expect(await route.call().catch((e: unknown) => e)).toEqual({ built: false, detail: "Not built yet" })
    })

    const thrown = Object.keys(op.responses).filter((code) => !code.startsWith("2") && code !== "501")
    it.each(thrown)(`wi_m3g_01 ${op.operationId} throws ApiError for %s`, async (code) => {
      stubFetch(Number(code), { detail: "nope" })
      const error = await route.call().catch((e: unknown) => e)
      expect(error).toBeInstanceOf(ApiError)
      expect((error as ApiError).status).toBe(Number(code))
    })
  }
})

describe("wi_m3g_01 M3 client calls (AC-04)", () => {
  it("wi_m3g_01 the M1 gates still read an M3 route's 403, 404 and 502", async () => {
    stubFetch(403, { detail: "no" })
    expect(isForbidden(await listGenieOneEvalScopes().catch((e: unknown) => e))).toBe(true)
    stubFetch(404, { detail: "Not Found" })
    expect(isNotFound(await getGenieOneEvalScope(SCOPE_ID).catch((e: unknown) => e))).toBe(true)
    stubFetch(502, { detail: "warehouse" })
    expect(isUpstream(await resolveGenieOneEvalScope(SCOPE_ID).catch((e: unknown) => e))).toBe(true)
  })

  it("wi_m3g_01 path segments and queries are URL-encoded, and unset query values are left out", async () => {
    const fetchMock = stubFetch(501, { detail: "Not built yet" })
    await getGenieOneEvalScope("a/b")
    await listGenieOneEvalScopeAssets({ q: "net & gross" })
    await listGenieOneEvalScopeAssets()
    await getGenieOneEvalScopeEstimate(SCOPE_ID)
    await listGenieOneEvalBenchmarkItems(SCOPE_ID, 3, false)
    await decideGenieOneEvalPattern(SCOPE_ID, "a b:top_n", { decision: "approve" })
    expect(fetchMock.mock.calls.map(([url]) => url)).toEqual([
      "/api/genie-one-eval/scopes/a%2Fb",
      "/api/genie-one-eval/scopes/assets?q=net+%26+gross",
      "/api/genie-one-eval/scopes/assets",
      `/api/genie-one-eval/scopes/${SCOPE_ID}/estimate`,
      `/api/genie-one-eval/scopes/${SCOPE_ID}/benchmarks/3/items?holdout=false`,
      `/api/genie-one-eval/scopes/${SCOPE_ID}/patterns/a%20b%3Atop_n/decision`,
    ])
  })

  it("wi_m3g_01 generate sends only the plan version it's given", async () => {
    const fetchMock = stubFetch(501, { detail: "Not built yet" })
    await startGenieOneEvalGenerate(SCOPE_ID, 7)
    expect(JSON.parse(String(fetchMock.mock.calls[0][1]?.body))).toEqual({ plan_version: 7 })
  })
})

describe("wi_m3g_01 scopeErrorOf reads a scope route's 409 and 422 (AC-04, AC-13)", () => {
  const thrown = async (status: number, body: unknown) => {
    stubFetch(status, body)
    return createGenieOneEvalScope({ scope_id: SCOPE_ID, definition: { name: "x", domains: [], assets: [] } }).catch((e: unknown) => e)
  }

  it("wi_m3g_01 copies the code and its typed fields", async () => {
    const error = await thrown(409, {
      detail: "This plan's estimate is over the scope's cost cap", code: "over_cost_cap",
      asks: 2400, model_calls: 3100, cost_cap: { asks: 2000, model_calls: 5000 },
    })
    expect(scopeErrorOf(error)).toEqual({
      detail: "This plan's estimate is over the scope's cost cap", code: "over_cost_cap", field: null, count: null, cap: null,
      asset: null, cell_id: null, asks: 2400, model_calls: 3100, cost_cap: { asks: 2000, model_calls: 5000 },
    })
  })

  it("wi_m3g_01 a field of the wrong type reads as null, and nothing else is copied", async () => {
    const error = await thrown(422, { detail: "x", code: "scope_too_large", count: "731", cap: -1, extra: "<b>hi</b>", asset: 5 })
    const read = scopeErrorOf(error)
    expect(read).toMatchObject({ code: "scope_too_large", count: null, cap: null, asset: null })
    expect(read).not.toHaveProperty("extra")
  })

  it.each([
    ["a FastAPI 422 without a code", 422, { detail: [{ loc: ["body", "scope_id"], msg: "bad" }] }],
    ["an unknown code", 409, { detail: "x", code: "scope_on_fire" }],
    ["an inherited property name as the code", 409, { detail: "x", code: "constructor" }],
    ["a body that isn't an object", 409, ["over_cost_cap"]],
    ["a 403", 403, { detail: "x", code: "over_cost_cap" }],
    ["a 502", 502, { detail: "x", code: "scope_too_large" }],
  ])("wi_m3g_01 reads null for %s", async (_label, status, body) => {
    expect(scopeErrorOf(await thrown(status, body))).toBeNull()
  })

  it("wi_m3g_01 reads null for an error that isn't an ApiError", () => {
    expect(scopeErrorOf(new Error("x"))).toBeNull()
    expect(scopeErrorOf(null)).toBeNull()
  })

  it("wi_m3g_01 reads 1.17's semantics_missing with its asset, and brief_invalid", async () => {
    expect(scopeErrorOf(await thrown(409, { detail: "x", code: "semantics_missing", asset: "main.demo.mv_revenue" })))
      .toMatchObject({ code: "semantics_missing", asset: "main.demo.mv_revenue" })
    expect(scopeErrorOf(await thrown(422, { detail: "brief: not a plan", code: "brief_invalid" }))).toMatchObject({ code: "brief_invalid" })
  })

  it("wi_m3g_01 reads 1.17's cell_id_invalid with its cell_id, and generate_running", async () => {
    expect(scopeErrorOf(await thrown(422, { detail: "c-0123456789abcdef stale", code: "cell_id_invalid", cell_id: "c-0123456789abcdef" })))
      .toMatchObject({ code: "cell_id_invalid", cell_id: "c-0123456789abcdef" })
    expect(scopeErrorOf(await thrown(409, { detail: "x", code: "generate_running" }))).toMatchObject({ code: "generate_running" })
  })

  it("wi_m3g_01 reads 1.18's user_timezone_missing with its field", async () => {
    expect(scopeErrorOf(await thrown(422, { detail: "x", code: "user_timezone_missing", field: "definition.user_timezone" })))
      .toMatchObject({ code: "user_timezone_missing", field: "definition.user_timezone" })
  })
})

// The contract file itself, not a list copied from it: a code the contract adds
// and scopeErrorOf doesn't know would read as null and lose its copy.
const scopeErrorCodes = loadContract<{ components: { schemas: { ScopeErrorResponse: { properties: { code: { enum: string[] } } } } } }>(
  "api/openapi.yaml",
)?.components.schemas.ScopeErrorResponse.properties.code.enum

describe.skipIf(contract == null)("wi_m3g_01 scopeErrorOf knows every code the contract lists (api 1.18)", () => {
  it("wi_m3g_01 the contract lists the codes, 1.17's and 1.18's among them", () => {
    expect(scopeErrorCodes).toEqual(expect.arrayContaining(["brief_invalid", "semantics_missing", "cell_id_invalid", "generate_running", "user_timezone_missing"]))
  })

  it.each(scopeErrorCodes ?? [])("wi_m3g_01 scopeErrorOf reads the contract's code %s", async (code) => {
    stubFetch(409, { detail: "x", code })
    const error = await createGenieOneEvalScope({ scope_id: SCOPE_ID, definition: { name: "x", domains: [], assets: [] } }).catch((e: unknown) => e)
    expect(scopeErrorOf(error)?.code).toBe(code)
  })
})
