import { afterEach, describe, expect, it, vi } from "vitest"
import { UNLISTED_KINDS_HEADER, listGenieOneEvalScopeAssets } from "./api"

function stubFetch(headers: Record<string, string>) {
  vi.stubGlobal("fetch", vi.fn(async () => ({
    ok: true,
    status: 200,
    statusText: "200",
    headers: new Headers({ "Content-Type": "application/json", ...headers }),
    json: async () => [{ kind: "table", ref: "main.demo.orders", name: "orders" }],
    text: async () => "[]",
  })))
}

afterEach(() => {
  vi.unstubAllGlobals()
})

describe("wi_m3g_19 listScopeAssets reads the kinds it couldn't list (api 1.34)", () => {
  it("wi_m3g_19 the header's kinds come back beside the options", async () => {
    stubFetch({ [UNLISTED_KINDS_HEADER]: "genie_agent, dashboard" })
    const reply = await listGenieOneEvalScopeAssets()
    expect(reply).toEqual({ built: true, data: [{ kind: "table", ref: "main.demo.orders", name: "orders" }], unlisted: ["genie_agent", "dashboard"] })
  })

  it("wi_m3g_19 with no header, the reply is the options alone", async () => {
    stubFetch({})
    expect(await listGenieOneEvalScopeAssets()).toEqual({ built: true, data: [{ kind: "table", ref: "main.demo.orders", name: "orders" }] })
  })

  it("wi_m3g_19 under is sent to the server for the catalog tree (api 1.36), and absent when unset", async () => {
    stubFetch({})
    await listGenieOneEvalScopeAssets({ under: "main.demo", kind: "metric_view" })
    const url = (fetch as unknown as { mock: { calls: [string][] } }).mock.calls[0][0]
    expect(url).toContain("under=main.demo")
    expect(url).toContain("kind=metric_view")

    await listGenieOneEvalScopeAssets()
    const plain = (fetch as unknown as { mock: { calls: [string][] } }).mock.calls[1][0]
    expect(plain).not.toContain("under=")
  })
})
