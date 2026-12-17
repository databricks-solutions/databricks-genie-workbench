// @vitest-environment jsdom
/**
 * Genie One Eval's first reads start with the page, from
 * index.html, instead of after the app's script has downloaded: one request per URL, taken by as
 * many of the client's reads as the screen makes of it, each with its own body, while it is fresh.
 */
import { readFileSync } from "node:fs"
import { resolve } from "node:path"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import {
  ApiError,
  getGenieOneEvalConfig,
  getGenieOneEvalRun,
  getGenieOneEvalRunReport,
  getGenieOneEvalRunScorecard,
  isWarehouseStarting,
  listBenchmarks,
  listGenieOneEvalQuestionSets,
  listGenieOneEvalRunRecommendations,
  listGenieOneEvalRuns,
} from "@/lib/api"

const html = readFileSync(resolve(__dirname, "../index.html"), "utf8")
const early = /<script id="g1e-early">([\s\S]*?)<\/script>/.exec(html)
const E = "/api/genie-one-eval"

const fetchMock = vi.fn()
type Reads = Record<string, { at: number; response: Promise<Response>; left: number }>
const reads = () => (window as unknown as { __g1eEarly?: Reads }).__g1eEarly
const takers = () => Object.entries(reads()!).flatMap(([url, read]) => Array(read.left).fill(url)).sort()

function boot(search: string) {
  window.history.replaceState({}, "", `/${search}`)
  new Function(early![1])()
}

beforeEach(() => {
  fetchMock.mockReset()
  fetchMock.mockImplementation(async () => new Response(JSON.stringify({ ok: true }), { status: 200 }))
  vi.stubGlobal("fetch", fetchMock)
})
afterEach(() => {
  vi.unstubAllGlobals()
  vi.restoreAllMocks()
  delete (window as unknown as { __g1eEarly?: Reads }).__g1eEarly
  window.history.replaceState({}, "", "/")
})

describe("wi_ux2_10 early reads", () => {
  it("start in the head, before the app's script and its stylesheet", () => {
    expect(early).not.toBeNull()
    const head = html.slice(0, html.indexOf("</head>"))
    expect(head).toContain('<script id="g1e-early">')
    expect(early!.index).toBeLessThan(html.indexOf('<script type="module"'))
    expect(head.slice(0, early!.index)).not.toMatch(/<link rel="stylesheet"/)
  })

  it.each([
    ["?view=genie-one-eval&run= r 1 &tab=overview",
      [`${E}/config`, `${E}/runs/r%201`, `${E}/runs/r%201/scorecard`, `${E}/runs/r%201/recommendations?include_review=true`]],
    ["?view=genie-one-eval&run=r1",
      [`${E}/config`, `${E}/runs/r1`, `${E}/runs/r1/scorecard`, `${E}/runs/r1/recommendations?include_review=true`]],
    ["?view=genie-one-eval&run=r1&tab=nonsense",
      [`${E}/config`, `${E}/runs/r1`, `${E}/runs/r1/scorecard`, `${E}/runs/r1/recommendations?include_review=true`]],
    ["?view=genie-one-eval&run=r1&tab=questions", [`${E}/config`, `${E}/runs/r1`]],
    ["?view=genie-one-eval&run=r1&tab=pathmap", [`${E}/config`, `${E}/runs/r1`]],
    ["?view=genie-one-eval&run=r1&tab=report",
      [`${E}/config`, `${E}/runs/r1`, `${E}/runs/r1/report`, `${E}/runs/r1/recommendations?include_review=true`]],
    ["?view=genie-one-eval&run=r1&tab=recommendations",
      [`${E}/config`, `${E}/question-sets`, `${E}/runs/r1`, `${E}/runs/r1/recommendations?include_review=true`, `${E}/runs?per_set=true`]],
    ["?view=genie-one-eval&run=r1&tab=fixes",
      [`${E}/config`, `${E}/question-sets`, `${E}/runs/r1`, `${E}/runs/r1/recommendations?include_review=true`, `${E}/runs?per_set=true`]],
    ["?view=genie-one-eval&set=s1&tab=runs", [`${E}/config`, `${E}/benchmarks?runs=false`, `${E}/question-sets`, `${E}/runs?per_set=true`]],
    ["?view=genie-one-eval&benchmark=b1&tab=runs", [`${E}/config`, `${E}/benchmarks?runs=false`]],
    ["?view=genie-one-eval&scope=sc1&step=overview", [`${E}/config`, `${E}/benchmarks?runs=false`]],
    // The home page is Benchmarks: its first paint, never the two lists it doesn't read.
    ["?view=genie-one-eval", [`${E}/config`, `${E}/benchmarks?runs=false`]],
    ["?view=genie-one-eval&scopes=1", [`${E}/config`, `${E}/benchmarks?runs=false`]],
    ["?view=genie-one-eval&tab=how", [`${E}/config`]],
    ["?view=genie-one-eval&setup=1", [`${E}/config`]],
    ["?view=genie-one-eval&scope=sc1", [`${E}/config`]],
    ["?view=genie-one-eval&new_scope=1", [`${E}/config`]],
  ])("%s starts the screen's reads that need nothing read first", (search, urls) => {
    boot(search)

    expect(takers()).toEqual([...urls].sort())
    expect(fetchMock.mock.calls.map(([url]) => url).sort()).toEqual([...new Set(urls)].sort())
  })

  it("starts nothing on another view", () => {
    for (const search of ["", "?view=spaces", "?view=genie-one-evaluation&run=r1"]) {
      boot(search)
      expect(reads()).toBeUndefined()
    }
    expect(fetchMock).not.toHaveBeenCalled()
  })

  it("is taken by the client's own read of each URL, once", async () => {
    boot("?view=genie-one-eval&run=r 1&tab=overview")
    const started = fetchMock.mock.calls.length

    await getGenieOneEvalConfig()
    await getGenieOneEvalRun("r 1")
    await getGenieOneEvalRunScorecard("r 1")
    await listGenieOneEvalRunRecommendations("r 1", undefined, { includeReview: true })
    expect(fetchMock).toHaveBeenCalledTimes(started)
    expect(Object.keys(reads()!)).toEqual([])

    await getGenieOneEvalRun("r 1")
    expect(fetchMock).toHaveBeenCalledTimes(started + 1)
  })

  it("is one request, taken by each of the screen's reads of it with its own body", async () => {
    let n = 0
    fetchMock.mockImplementation(async () => new Response(JSON.stringify({ n: n++ }), { status: 200 }))
    boot("?view=genie-one-eval&run=r1&tab=recommendations")
    const started = fetchMock.mock.calls.length
    const at = fetchMock.mock.calls.findIndex(([url]) => url === `${E}/question-sets`)

    // Exercise the response-cloning contract independently of today's number of consumers.
    reads()![`${E}/question-sets`].left = 2
    const taken = await Promise.all([listGenieOneEvalQuestionSets(), listGenieOneEvalQuestionSets()])
    expect(taken).toEqual([{ n: at }, { n: at }])
    expect(fetchMock).toHaveBeenCalledTimes(started)
    expect(reads()![`${E}/question-sets`]).toBeUndefined()

    await listGenieOneEvalQuestionSets()
    expect(fetchMock).toHaveBeenCalledTimes(started + 1)
  })

  it("gives a later taker its own body after an earlier one has read its own", async () => {
    boot("?view=genie-one-eval&run=r1&tab=recommendations")
    reads()![`${E}/question-sets`].left = 2

    expect(await listGenieOneEvalQuestionSets()).toEqual({ ok: true })
    expect(await listGenieOneEvalQuestionSets()).toEqual({ ok: true })
  })

  it("is taken by the report's read", async () => {
    boot("?view=genie-one-eval&run=r1&tab=report")
    const started = fetchMock.mock.calls.length

    await getGenieOneEvalRunReport("r1")

    expect(fetchMock).toHaveBeenCalledTimes(started)
  })

  it("is taken by the runs list the set screens read", async () => {
    boot("?view=genie-one-eval&set=s1")
    const started = fetchMock.mock.calls.length

    await listGenieOneEvalRuns(undefined, undefined, undefined, true)
    await listBenchmarks("first_paint")

    expect(fetchMock).toHaveBeenCalledTimes(started)
  })

  it("p1_13 is taken by the home's first paint, and a warehouse_starting 503 reaches it with its Retry-After", async () => {
    fetchMock.mockImplementation(async (url: string) => url.endsWith("/benchmarks?runs=false")
      ? new Response(JSON.stringify({ detail: "The SQL warehouse is starting.", code: "warehouse_starting" }),
        { status: 503, headers: { "Retry-After": "7" } })
      : new Response(JSON.stringify({ ok: true }), { status: 200 }))
    boot("?view=genie-one-eval")
    const started = fetchMock.mock.calls.length

    const error = await listBenchmarks("first_paint").catch((e: unknown) => e)

    expect(fetchMock).toHaveBeenCalledTimes(started)
    expect(isWarehouseStarting(error)).toBe(7)
    expect(isWarehouseStarting(new ApiError("Request timed out. Please try again.", 408))).toBeNull()
    expect(isWarehouseStarting(new ApiError("Unavailable", 503, null, { detail: "Drafts need Lakebase" }))).toBeNull()
  })

  it("isn't taken once it is over 10 seconds old", async () => {
    const now = vi.spyOn(performance, "now").mockReturnValue(1_000)
    boot("?view=genie-one-eval&run=r1")
    const started = fetchMock.mock.calls.length
    now.mockReturnValue(11_001)

    await getGenieOneEvalRun("r1")

    expect(fetchMock).toHaveBeenCalledTimes(started + 1)
    expect(reads()![`${E}/runs/r1`]).toBeUndefined()
  })

  it("fails as the client's own read would", async () => {
    fetchMock.mockImplementation(async () => new Response(JSON.stringify({ detail: "no access" }), { status: 403 }))
    boot("?view=genie-one-eval&run=r1")

    const error = await getGenieOneEvalRun("r1").catch((e: unknown) => e)

    expect(error).toBeInstanceOf(ApiError)
    expect((error as ApiError).status).toBe(403)
  })

  it("is read again when the early request itself failed", async () => {
    fetchMock.mockRejectedValueOnce(new TypeError("network"))
    boot("?view=genie-one-eval&setup=1")
    const started = fetchMock.mock.calls.length

    await getGenieOneEvalConfig()

    expect(fetchMock).toHaveBeenCalledTimes(started + 1)
  })

  it("leaves writes alone", async () => {
    boot("?view=genie-one-eval&run=r1")
    const started = fetchMock.mock.calls.length
    const { cancelGenieOneEvalRun } = await import("@/lib/api")

    await cancelGenieOneEvalRun("r1").catch(() => {})

    expect(fetchMock).toHaveBeenCalledTimes(started + 1)
    expect(fetchMock.mock.calls.at(-1)![1]).toMatchObject({ method: "POST" })
  })
})
