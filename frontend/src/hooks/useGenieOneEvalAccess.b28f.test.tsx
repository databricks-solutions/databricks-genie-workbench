// @vitest-environment jsdom
// Lane B28f (the header tab shows when /availability fails, since the page renders
// its error and retry; and an earlier /config answer never replaces a later one. Synthetic data only.
import { act, useEffect } from "react"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { deferred, flush, render, setUp, tearDown } from "@/components/genie-one-eval/scope/test-dom"
import type { GenieOneEvalConfig } from "@/types"
import { evalTabVisible, useGenieOneEvalAccess, type GenieOneEvalAccess } from "./useGenieOneEvalAccess"

const api = vi.hoisted(() => ({ getGenieOneEvalAvailability: vi.fn(), getGenieOneEvalConfig: vi.fn() }))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

const config = (admin: boolean) =>
  ({ enabled: true, configured: true, can_start: true, caller_is_admin: admin, grants: [] }) as unknown as GenieOneEvalConfig

let latest: GenieOneEvalAccess | null = null
function Probe() {
  const value = useGenieOneEvalAccess()
  useEffect(() => { latest = value })
  return null
}

beforeEach(() => {
  vi.clearAllMocks()
  latest = null
  api.getGenieOneEvalAvailability.mockResolvedValue({ enabled: true, configured: true })
  setUp()
})
afterEach(async () => {
  await tearDown()
})

describe("S12: the header tab", () => {
  it("shows when ready and when /availability failed (the page shows its error and retry), never when off or forbidden", () => {
    expect(evalTabVisible("ready")).toBe(true)
    expect(evalTabVisible("error")).toBe(true)
    expect(evalTabVisible("off")).toBe(false)
    expect(evalTabVisible("forbidden")).toBe(false)
    expect(evalTabVisible("loading")).toBe(false)
  })
})

describe("S14: overlapping /config loads", () => {
  it("the first load answering after Check again's never replaces the newer config", async () => {
    const first = deferred<GenieOneEvalConfig>()
    const second = deferred<GenieOneEvalConfig>()
    api.getGenieOneEvalConfig.mockReturnValueOnce(first.promise).mockReturnValueOnce(second.promise)
    await render(<Probe />)
    let recheck: Promise<void> | undefined
    await act(async () => { recheck = latest!.recheck(true) })
    await act(async () => { second.resolve(config(true)) })
    await act(async () => { await recheck })
    expect(latest!.config?.caller_is_admin).toBe(true)
    await act(async () => { first.resolve(config(false)) })
    await flush()
    expect(latest!.config?.caller_is_admin).toBe(true) // the stale answer is dropped
  })
})
