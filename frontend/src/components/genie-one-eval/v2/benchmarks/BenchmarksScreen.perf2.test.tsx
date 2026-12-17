// @vitest-environment jsdom
/**
 * The Benchmarks home's first load once showed "Couldn't load the benchmarks. Request timed out."
 * Its one read waited on every run statement through a cold SQL warehouse inside the client's 30 s. Now the first paint
 * is the list alone (runs=false); the cards fill in when the list's runs answer (PERF-1's pattern); GET /scopes waits for
 * the first paint; and a starting warehouse is its own state, read again until it runs.
 */
import { act } from "react"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { ApiError } from "@/lib/api"
import type { Benchmark, ScopeSummaryRun } from "@/types"
import { SCOPE_SUMMARY_EXAMPLE } from "../../fixtures-m3"
import { clickEl, deferred, flush, q, qa, render, setUp, tearDown } from "../../scope/test-dom"
import { resetMeForTests } from "../shell/useMe"
import { viewStorageKey } from "../shell/view-toggle"
import { CARD_RUNS_FAILED_TEXT, RUNS_BANNER_FAILED_TEXT, WAREHOUSE_STARTING_TEXT } from "./benchmarks-view"

const api = vi.hoisted(() => ({ listBenchmarks: vi.fn(), listGenieOneEvalScopes: vi.fn(), getCurrentUser: vi.fn() }))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { BenchmarksScreen } from "./BenchmarksScreen"

const ME = "member@example.com"
const LATEST: ScopeSummaryRun = {
  run_id: "r-1", status: "succeeded", started_at: "2026-12-05T09:00:00Z", finished_at: "2026-12-05T09:10:00Z", triggered_by: ME,
  headline: { value: 0.85, evaluable: 20, total: 20 }, certified: null, defined: null, change_pts: null, fixes_waiting: 2,
}
const LEAN: Benchmark = {
  benchmark_id: "finance_checks", name: "finance checks", owner: ME, source: "authored", origin: "chat", scope_id: null,
  latest_version: 2, created_at: "2026-12-04T10:00:00Z", saved_at: "2026-12-04T11:00:00Z", origin_counts: { chat: 2, csv: 0, generated: 0 },
}
const FULL: Benchmark = { ...LEAN, latest_run: LATEST }
const starting = (retryAfterS: number | null = 5) =>
  new ApiError("The SQL warehouse is starting.", 503, null, { detail: "The SQL warehouse is starting.", code: "warehouse_starting" }, retryAfterS)

const stored = new Map<string, string>()
const props = () => ({ onForbidden: vi.fn(), onOpenBenchmark: vi.fn(), onOpenChat: vi.fn(), onNewScope: vi.fn(), onContinueDraft: vi.fn() })
const reads = () => api.listBenchmarks.mock.calls.map(([read]) => read)
const result = () => q("g1e-benchmarks-result")

beforeEach(() => {
  vi.clearAllMocks()
  setUp()
  stored.clear()
  vi.stubGlobal("localStorage", {
    getItem: (key: string) => stored.get(key) ?? null,
    setItem: (key: string, value: string) => { stored.set(key, String(value)) },
    removeItem: (key: string) => { stored.delete(key) },
  })
  resetMeForTests()
  api.getCurrentUser.mockResolvedValue({ email: ME, is_admin: false, groups: [], auth_source: "obo" })
  api.listGenieOneEvalScopes.mockResolvedValue({ built: true, data: [{ ...SCOPE_SUMMARY_EXAMPLE, scope_id: "s-1", benchmark_version: null }] })
})
afterEach(async () => {
  await tearDown()
  vi.useRealTimers()
  vi.unstubAllGlobals()
})

describe("P1-13 the first paint is the list alone; the runs fill the cards in", () => {
  it("p1_13 the cards show when the list answers, each with its own loading line, and fill in when the runs answer", async () => {
    const runs = deferred<Benchmark[]>()
    api.listBenchmarks.mockImplementation((read?: string) => read === "first_paint" ? Promise.resolve([LEAN]) : runs.promise)
    await render(<BenchmarksScreen {...props()} />)
    expect(reads()).toEqual(["first_paint", "runs"])
    expect(q("g1e-benchmarks")?.dataset.state).toBe("ready")
    expect(qa("g1e-benchmarks-row")).toHaveLength(1)
    expect(result()?.dataset.state).toBe("loading")
    expect(result()?.getAttribute("aria-busy")).toBe("true")
    expect(q("g1e-benchmarks-run")?.textContent).toBe("Run")  // Run opens the benchmark; it needs no run read
    expect(q("g1e-benchmarks-fixes")).toBeNull()

    await act(async () => runs.resolve([FULL]))
    await flush()
    expect(result()?.dataset.state).toBeUndefined()
    expect(result()?.textContent).toContain("85%")
    expect(q("g1e-benchmarks-fixes")?.textContent).toBe("2 fixes waiting")
  })

  it("p1_13 the list's rows wait for the runs too: the result and fixes cells", async () => {
    stored.set(viewStorageKey("benchmarks", ME), "list")
    api.listBenchmarks.mockImplementation((read?: string) => read === "first_paint" ? Promise.resolve([LEAN]) : new Promise(() => {}))
    await render(<BenchmarksScreen {...props()} />)
    expect(q("g1e-benchmarks")?.dataset.view).toBe("list")
    expect(result()?.dataset.state).toBe("loading")
    expect(q("g1e-benchmarks-fixes")?.textContent).toBe("…")
  })

  it("p1_13 a failed runs read is one line above the cards with its own retry; the cards stay", async () => {
    api.listBenchmarks.mockImplementation((read?: string) => read === "first_paint"
      ? Promise.resolve([LEAN]) : Promise.reject(new ApiError("Request timed out. Please try again.", 408)))
    await render(<BenchmarksScreen {...props()} />)
    expect(q("g1e-benchmarks-runs-error")?.textContent).toContain(RUNS_BANNER_FAILED_TEXT)
    expect(q("g1e-benchmarks-error")).toBeNull()
    expect(result()?.textContent).toBe(CARD_RUNS_FAILED_TEXT)

    api.listBenchmarks.mockImplementation(() => Promise.resolve([FULL]))
    await clickEl(q("g1e-benchmarks-runs-error")!.querySelector("button")!)
    expect(reads()).toEqual(["first_paint", "runs", "runs"])
    expect(q("g1e-benchmarks-runs-error")).toBeNull()
    expect(result()?.textContent).toContain("85%")
  })

  it("p1_13 GET /scopes waits for the first paint, so a cold warehouse serves the list first", async () => {
    const first = deferred<Benchmark[]>()
    api.listBenchmarks.mockImplementation((read?: string) => read === "first_paint" ? first.promise : Promise.resolve([FULL]))
    await render(<BenchmarksScreen {...props()} />)
    expect(q("g1e-benchmarks")?.dataset.state).toBe("loading")
    expect(api.listGenieOneEvalScopes).not.toHaveBeenCalled()
    expect(reads()).toEqual(["first_paint"])

    await act(async () => first.resolve([LEAN]))
    await flush()
    expect(api.listGenieOneEvalScopes).toHaveBeenCalledTimes(1)
    expect(q("g1e-benchmarks-draft")).not.toBeNull()
  })
})

describe("P1-13 a starting SQL warehouse is its own state, never a timeout", () => {
  it("p1_13 a 503 warehouse_starting says the warehouse is starting and reads again after its Retry-After, until it runs", async () => {
    vi.useFakeTimers()
    let answer: "starting" | "ready" = "starting"
    api.listBenchmarks.mockImplementation((read?: string) =>
      read === "first_paint" && answer === "starting" ? Promise.reject(starting(3)) : Promise.resolve([FULL]))
    await render(<BenchmarksScreen {...props()} />)
    expect(q("g1e-benchmarks")?.dataset.state).toBe("warehouse-starting")
    expect(q("g1e-benchmarks-warehouse-starting")?.textContent).toContain(WAREHOUSE_STARTING_TEXT)
    expect(q("g1e-benchmarks-error")).toBeNull()
    expect(reads()).toEqual(["first_paint"])

    await act(async () => { vi.advanceTimersByTime(2_999) })
    expect(reads()).toEqual(["first_paint"])
    await act(async () => { vi.advanceTimersByTime(1) })
    await flush()
    expect(reads()).toEqual(["first_paint", "first_paint"])
    // Still starting: the state holds through the read again, never a flash of the plain loading skeleton.
    expect(q("g1e-benchmarks")?.dataset.state).toBe("warehouse-starting")

    answer = "ready"
    await act(async () => { vi.advanceTimersByTime(3_000) })
    await flush()
    expect(q("g1e-benchmarks")?.dataset.state).toBe("ready")
    expect(q("g1e-benchmarks-warehouse-starting")).toBeNull()
    expect(reads()).toEqual(["first_paint", "first_paint", "first_paint", "runs"])
  })

  it("p1_13 while a read again is out, the starting state stays", async () => {
    vi.useFakeTimers()
    const again = deferred<Benchmark[]>()
    api.listBenchmarks.mockImplementationOnce(() => Promise.reject(starting(null))).mockImplementation((read?: string) =>
      read === "first_paint" ? again.promise : Promise.resolve([FULL]))
    await render(<BenchmarksScreen {...props()} />)
    await act(async () => { vi.advanceTimersByTime(5_000) })  // no Retry-After: 5 s
    await flush()
    expect(reads()).toEqual(["first_paint", "first_paint"])
    expect(q("g1e-benchmarks")?.dataset.state).toBe("warehouse-starting")
    await act(async () => again.resolve([LEAN]))
    await flush()
    expect(q("g1e-benchmarks")?.dataset.state).toBe("ready")
  })

  it("p1_13 any other failure of the first read is the load error with Try again, and is not read again by itself", async () => {
    vi.useFakeTimers()
    api.listBenchmarks.mockRejectedValue(new ApiError("Unavailable", 503, null, { detail: "Drafts need Lakebase" }))
    await render(<BenchmarksScreen {...props()} />)
    expect(q("g1e-benchmarks-error")).not.toBeNull()
    expect(q("g1e-benchmarks-warehouse-starting")).toBeNull()
    await act(async () => { vi.advanceTimersByTime(60_000) })
    expect(api.listBenchmarks).toHaveBeenCalledTimes(1)
  })
})
