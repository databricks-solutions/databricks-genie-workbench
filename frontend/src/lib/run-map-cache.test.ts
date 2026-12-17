/**
 * one shared read of a run's map per run and scope. Every view of the map (the
 * Path map tab, the question workspace's map, the question panel's mini map) calls getGenieOneEvalRunMap; a finished
 * map (grade stores it once) is fetched once and shared, while a running map, a failure and a 501 are read again.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { clearRunMapCache, getGenieOneEvalRunMap } from "./api"

const RUN = "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b"
const map = (status: "ready" | "running") => ({ schema_version: 1, run_id: RUN, scope: "run", status, reason: null, graph: null, questions: [] })

function stub(...replies: [number, unknown][]) {
  const queue = [...replies]
  const fetchMock = vi.fn(async () => {
    const [status, body] = queue.length > 1 ? queue.shift()! : queue[0]
    return {
      ok: status >= 200 && status < 300, status, statusText: String(status),
      headers: new Headers({ "Content-Type": "application/json" }), json: async () => body, text: async () => JSON.stringify(body),
    }
  })
  vi.stubGlobal("fetch", fetchMock)
  return fetchMock
}

beforeEach(() => clearRunMapCache())
afterEach(() => {
  vi.unstubAllGlobals()
  clearRunMapCache()
})

describe("M4 one shared run-map read per run", () => {
  it("a finished map is fetched once and shared, even by calls made at the same time", async () => {
    const fetchMock = stub([200, map("ready")])
    const [a, b] = await Promise.all([getGenieOneEvalRunMap(RUN), getGenieOneEvalRunMap(RUN)])
    const c = await getGenieOneEvalRunMap(RUN, "run")
    expect(fetchMock).toHaveBeenCalledTimes(1)
    expect(a).toEqual({ built: true, data: map("ready") })
    expect(b).toEqual(a)
    expect(c).toEqual(a)
  })

  it("the run's map and its estate are two reads", async () => {
    const fetchMock = stub([200, map("ready")])
    await getGenieOneEvalRunMap(RUN, "run")
    await getGenieOneEvalRunMap(RUN, "estate")
    expect(fetchMock).toHaveBeenCalledTimes(2)
  })

  it("a running map, a failure and a 501 are read again, never kept", async () => {
    const fetchMock = stub([200, map("running")], [502, { detail: "warehouse" }], [501, { detail: "Not built yet" }], [200, map("ready")])
    expect((await getGenieOneEvalRunMap(RUN)).built).toBe(true)
    await expect(getGenieOneEvalRunMap(RUN)).rejects.toMatchObject({ status: 502 })
    expect(await getGenieOneEvalRunMap(RUN)).toEqual({ built: false, detail: "Not built yet" })
    expect(await getGenieOneEvalRunMap(RUN)).toEqual({ built: true, data: map("ready") })
    await getGenieOneEvalRunMap(RUN)
    expect(fetchMock).toHaveBeenCalledTimes(4)
  })
})
