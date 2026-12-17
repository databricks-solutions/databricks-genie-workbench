/** The client's listRuns scope_id (api 1.73) and the scope page's Overview and Runs routes. */
import { afterEach, describe, expect, it, vi } from "vitest"
import { listGenieOneEvalRuns } from "@/lib/api"
import { buildAppRouteUrl, parseAppRoute } from "@/lib/navigation"

afterEach(() => vi.unstubAllGlobals())

function stubFetch(body: unknown) {
  const fetchMock = vi.fn(async (url: string) => {
    void url
    return {
      ok: true, status: 200, statusText: "200", headers: new Headers(),
      json: async () => body, text: async () => JSON.stringify(body),
    }
  })
  vi.stubGlobal("fetch", fetchMock)
  return fetchMock
}

describe("wi_ux2_27 GET /runs by scope (AC-WI-UX2-27.2)", () => {
  it("wi_ux2_27 a scope adds scope_id, encoded, beside question_set_ref", async () => {
    const fetchMock = stubFetch([])
    await listGenieOneEvalRuns(100, undefined, "synthetic scope")
    await listGenieOneEvalRuns(20, "main.g1e.benchmark_v1", "synthetic-scope")
    expect(fetchMock.mock.calls.map(([url]) => url)).toEqual([
      "/api/genie-one-eval/runs?limit=100&scope_id=synthetic+scope",
      "/api/genie-one-eval/runs?limit=20&question_set_ref=main.g1e.benchmark_v1&scope_id=synthetic-scope",
    ])
  })

  it("wi_ux2_27 without a scope, the query is as before", async () => {
    const fetchMock = stubFetch([])
    await listGenieOneEvalRuns(5)
    expect(fetchMock.mock.calls[0][0]).toBe("/api/genie-one-eval/runs?limit=5")
  })
})

describe("wi_ux2_27 the scope page's Overview and Runs in the URL (AC-WI-UX2-27.3, 27.4)", () => {
  const here = "https://app.example.com/?view=genie-one-eval"

  it("wi_ux2_27 (BH-1) a scope's Overview and Runs links open its benchmark's Overview and Runs", () => {
    // The lead's BH-1 brief: old links keep working, on the benchmark's page.
    for (const scopeStep of ["overview", "runs"] as const) {
      const route = { view: "genie-one-eval" as const, scopeId: "synthetic-scope", scopeStep }
      expect(parseAppRoute(new URL(buildAppRouteUrl(route, here), here).search))
        .toEqual({ view: "genie-one-eval", benchmarkId: "synthetic_scope", benchmarkTab: scopeStep })
    }
  })
})
