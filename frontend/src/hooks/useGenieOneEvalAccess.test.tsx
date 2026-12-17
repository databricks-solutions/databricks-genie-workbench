// @vitest-environment jsdom
import { act, useEffect } from "react"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { apiError, deferred, flush, render, setUp, tearDown } from "@/components/genie-one-eval/scope/test-dom"
import type { GenieOneEvalConfig } from "@/types"
import { useGenieOneEvalAccess, type GenieOneEvalAccess } from "./useGenieOneEvalAccess"

const api = vi.hoisted(() => ({ getGenieOneEvalAvailability: vi.fn(), getGenieOneEvalConfig: vi.fn() }))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

const CONFIG = { enabled: true, configured: true, can_start: true, caller_is_admin: false, grants: [] } as unknown as GenieOneEvalConfig

let latest: GenieOneEvalAccess | null = null
function Probe() {
  const value = useGenieOneEvalAccess()
  useEffect(() => { latest = value })
  return null
}
const access = (): GenieOneEvalAccess => {
  expect(latest).not.toBeNull()
  return latest!
}

beforeEach(() => {
  vi.clearAllMocks()
  latest = null
  api.getGenieOneEvalAvailability.mockResolvedValue({ enabled: true, configured: true })
  api.getGenieOneEvalConfig.mockResolvedValue(CONFIG)
  setUp()
})
afterEach(async () => {
  await tearDown()
})

describe("W2: the tab's state comes from GET /availability, the checklist from GET /config on its own", () => {
  it("never stores or restores an affirmative Advisor capability across viewer loads", async () => {
    api.getGenieOneEvalConfig.mockResolvedValueOnce({ ...CONFIG, advisor_enabled: true })
    await render(<Probe />)
    expect(access().config?.advisor_enabled).toBe(true)
    expect(sessionStorage.getItem("g1e-config-session") ?? "").not.toContain('"advisor_enabled":true')
    await tearDown(); setUp()
    sessionStorage.setItem("g1e-config-session", JSON.stringify({
      at: Date.now(), config: { ...CONFIG, advisor_enabled: true },
    }))
    await render(<Probe />)
    expect(access().config?.advisor_enabled).not.toBe(true)
    expect(api.getGenieOneEvalConfig).toHaveBeenCalledTimes(2)
  })

  it("W2 the state is ready as soon as /availability answers, and /config is read after it without blocking", async () => {
    const config = deferred<GenieOneEvalConfig>()
    api.getGenieOneEvalConfig.mockReturnValue(config.promise)
    await render(<Probe />)
    expect(access().state).toBe("ready")
    expect(access().config).toBeNull()
    expect(access().error).toBeNull()
    expect(api.getGenieOneEvalConfig).toHaveBeenCalledWith(false)
    await act(async () => { config.resolve(CONFIG) })
    await flush()
    expect(access().config).toBe(CONFIG)
  })

  it("W2 /config isn't requested unless /availability says ready: 404 is off, 403 is forbidden, enabled false is off", async () => {
    api.getGenieOneEvalAvailability.mockRejectedValue(apiError(404, null, "no"))
    await render(<Probe />)
    expect(access().state).toBe("off")
    expect(api.getGenieOneEvalConfig).not.toHaveBeenCalled()
    await tearDown(); setUp()

    api.getGenieOneEvalAvailability.mockRejectedValue(apiError(403, null, "no"))
    await render(<Probe />)
    expect(access().state).toBe("forbidden")
    expect(api.getGenieOneEvalConfig).not.toHaveBeenCalled()
    await tearDown(); setUp()

    api.getGenieOneEvalAvailability.mockResolvedValue({ enabled: false, configured: false })
    await render(<Probe />)
    expect(access().state).toBe("off")
    expect(api.getGenieOneEvalConfig).not.toHaveBeenCalled()
  })

  it("W2 any other /availability failure is error, with the message and no checklist read", async () => {
    api.getGenieOneEvalAvailability.mockRejectedValue(apiError(500, null, "boom"))
    await render(<Probe />)
    expect(access().state).toBe("error")
    expect(access().error).toBeTruthy()
    expect(api.getGenieOneEvalConfig).not.toHaveBeenCalled()
  })

  it("W2 a /config failure leaves the tab ready, the checklist null with its error, and Try again reads /config fresh", async () => {
    api.getGenieOneEvalConfig.mockRejectedValueOnce(apiError(500, null, "config boom"))
    await render(<Probe />)
    expect(access().state).toBe("ready")
    expect(access().config).toBeNull()
    expect(access().error).toBeTruthy()

    api.getGenieOneEvalConfig.mockResolvedValueOnce(CONFIG)
    await act(async () => { await access().recheck() })
    await flush()
    expect(api.getGenieOneEvalConfig).toHaveBeenLastCalledWith(true)
    expect(access().config).toBe(CONFIG)
    expect(access().error).toBeNull()
    expect(access().checking).toBe(false)
  })

  it("W2 recheck refreshes /config with refresh while the tab is ready, and keeps the last config while it checks", async () => {
    await render(<Probe />)
    expect(access().config).toBe(CONFIG)
    const next = deferred<GenieOneEvalConfig>()
    api.getGenieOneEvalConfig.mockReturnValueOnce(next.promise)
    let pending: Promise<void> = Promise.resolve()
    await act(async () => { pending = access().recheck(true) })
    await flush()
    expect(api.getGenieOneEvalConfig).toHaveBeenLastCalledWith(true)
    expect(access().checking).toBe(true)
    expect(access().config).toBe(CONFIG)
    await act(async () => { next.resolve(CONFIG) })
    await act(async () => { await pending })
    expect(access().checking).toBe(false)
  })
})
