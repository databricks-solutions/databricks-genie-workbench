// @vitest-environment jsdom
// Lane B28k (S1 a run-recorded row never counts as a blocking requirement in
// the header (the backend's missing_required counts source config only); S8 one list of first steps;
// S13 /config read once per session, bounded, rechecked on demand; S18 Setup's Back goes where it was opened from in
// the app, or Home. Synthetic data only.
import { act, useEffect } from "react"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { CONFIG_EXAMPLE, MISSING_REQUIRED_GRANT, config } from "@/components/genie-one-eval/fixtures"
import { flush, render, setUp, tearDown } from "@/components/genie-one-eval/scope/test-dom"
import type { GenieOneEvalConfig, GrantStatus } from "@/types"
import { FIRST_RUN_STEPS, firstRunText } from "./genie-one-eval-first-run"
import { setupIndicatorOf } from "./genie-one-eval-v2"
import { setupBackTarget } from "./navigation"

const api = vi.hoisted(() => ({ getGenieOneEvalAvailability: vi.fn(), getGenieOneEvalConfig: vi.fn() }))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { CONFIG_SESSION_TTL_MS, resetConfigSessionForTests, useGenieOneEvalAccess, type GenieOneEvalAccess } from "@/hooks/useGenieOneEvalAccess"

const MCP_MISSING: GrantStatus = {
  ...MISSING_REQUIRED_GRANT, id: "eval_identity.genie_one_mcp.access", object: "Genie One MCP", source: "run",
  recorded_run_id: "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b", recorded_at: "2026-10-29T10:00:00Z",
}

describe("S1: a run-recorded row never blocks in the header (AC-WI-M1-24.3)", () => {
  it("a missing run-recorded required row is one to look at, never a required count, while runs can start", () => {
    const indicator = setupIndicatorOf(config({ grants: [CONFIG_EXAMPLE.grants[0], MCP_MISSING], can_start: true }))
    expect(indicator.kind).not.toBe("required")
    expect(indicator).toEqual({ kind: "optional", count: 1 })
  })

  it("a missing source-config required row still is a required count, as the backend's", () => {
    expect(setupIndicatorOf(config({ grants: [MISSING_REQUIRED_GRANT, MCP_MISSING], can_start: false })))
      .toEqual({ kind: "required", count: 1 })
  })
})

describe("S8: one list of first steps", () => {
  it("Home's steps and Setup's banner read the one list", () => {
    expect(FIRST_RUN_STEPS).toHaveLength(3)
    for (const step of FIRST_RUN_STEPS) expect(firstRunText()).toContain(step.toLowerCase())
  })
})

describe("S18: Setup's Back", () => {
  it("goes where Setup was opened from in the app, else Home", () => {
    const from = { view: "genie-one-eval" as const, runId: "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b" }
    expect(setupBackTarget(from)).toEqual(from)
    expect(setupBackTarget(null)).toEqual({ view: "genie-one-eval" })
  })
})

let latest: GenieOneEvalAccess | null = null
function Probe() {
  const value = useGenieOneEvalAccess()
  useEffect(() => { latest = value })
  return null
}

describe("S13: /config once per session, bounded", () => {
  beforeEach(() => {
    vi.clearAllMocks()
    resetConfigSessionForTests()
    api.getGenieOneEvalAvailability.mockResolvedValue({ enabled: true, configured: true })
    api.getGenieOneEvalConfig.mockResolvedValue(CONFIG_EXAMPLE as GenieOneEvalConfig)
    setUp()
  })
  afterEach(async () => {
    await tearDown()
    vi.useRealTimers()
  })

  it("a second page load in the session reads no /config, and shows the one already read", async () => {
    await render(<Probe />)
    await flush()
    expect(api.getGenieOneEvalConfig).toHaveBeenCalledTimes(1)
    await tearDown(); setUp()
    await render(<Probe />)
    await flush()
    expect(api.getGenieOneEvalConfig).toHaveBeenCalledTimes(1)
    expect(latest?.config).toEqual(CONFIG_EXAMPLE)
  })

  it("Check again reads it, on demand, past the session copy", async () => {
    await render(<Probe />)
    await flush()
    await act(async () => { await latest!.recheck(true) })
    expect(api.getGenieOneEvalConfig).toHaveBeenLastCalledWith(true)
    expect(api.getGenieOneEvalConfig).toHaveBeenCalledTimes(2)
  })

  it("past the bound the session copy is read again", async () => {
    vi.useFakeTimers({ toFake: ["Date"] })
    await render(<Probe />)
    await flush()
    await tearDown(); setUp()
    vi.setSystemTime(Date.now() + CONFIG_SESSION_TTL_MS + 1)
    await render(<Probe />)
    await flush()
    expect(api.getGenieOneEvalConfig).toHaveBeenCalledTimes(2)
  })
})
