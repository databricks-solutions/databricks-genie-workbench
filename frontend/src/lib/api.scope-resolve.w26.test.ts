/**
 * the Plan step's Re-check ran past 20 s, then the old check stayed on
 * screen while the server's resolve went on and stored the new one. POST .../resolve waits on the whole resolve, and
 * the client (and the Apps proxy) give up on a request at 30 s, so the reply was lost. A resolve whose reply is lost
 * now reads the scope again until it holds a resolution newer than the one on screen. Synthetic data only.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { ApiError, RESOLVE_REREAD_MS, RESOLVE_WAIT_MS, resolveGenieOneEvalScope } from "@/lib/api"

const SCOPE_ID = "finance-revenue"
const SCOPE = `/api/genie-one-eval/scopes/${SCOPE_ID}`
const OLD_AT = "2026-12-12T06:59:00Z"
const NEW_AT = "2026-12-12T07:00:09Z"

const scopeAt = (resolvedAt: string, questions: number) => ({
  scope_id: SCOPE_ID,
  version: 1,
  definition: { scope_id: SCOPE_ID, version: 1 },
  resolution: { scope_id: SCOPE_ID, scope_version: 1, resolved_at: resolvedAt, error: null, assets: [] },
  readiness: { scope_id: SCOPE_ID, scope_version: 1, scope_check: { planner_version: 9, forecast: { questions } } },
  plan: null,
})

type Answer = [number, unknown] | "hang"

/** The resolve's POST answers `post`; each GET of the scope answers the next of `reads` (the last repeats). "hang" is a
 * request that answers only after 31 s, or never once the client gives up on it. */
function server(post: Answer, ...reads: Answer[]) {
  const calls: string[] = []
  let read = 0
  vi.stubGlobal("fetch", vi.fn((url: string, init?: RequestInit) => {
    const method = init?.method ?? "GET"
    calls.push(`${method} ${url}`)
    const answer = method === "POST" ? post : reads[Math.min(read++, reads.length - 1)]
    const reply = (status: number, body: unknown) => ({
      ok: status >= 200 && status < 300, status, statusText: String(status),
      headers: new Headers({ "Content-Type": "application/json" }),
      json: async () => body, text: async () => JSON.stringify(body),
    })
    if (answer !== "hang") return Promise.resolve(reply(...answer))
    return new Promise((resolve, reject) => {
      const late = setTimeout(() => resolve(reply(200, { scope_id: SCOPE_ID, version: 1 })), 31_000)
      init?.signal?.addEventListener("abort", () => {
        clearTimeout(late)
        reject(new DOMException("Aborted", "AbortError"))
      })
    })
  }))
  return calls
}

async function settle<T>(promise: Promise<T>): Promise<T | unknown> {
  const caught = promise.catch((e: unknown) => e)
  await vi.runAllTimersAsync()
  return caught
}

beforeEach(() => { vi.useFakeTimers() })
afterEach(() => {
  vi.useRealTimers()
  vi.unstubAllGlobals()
})

describe("w26 a resolve whose reply is lost reads the scope again for the new check", () => {
  it("w26 the root cause: a resolve answering after 30 s is given up on at 30 s (408), its reply lost", async () => {
    server("hang")
    const result = await settle(resolveGenieOneEvalScope(SCOPE_ID))
    expect(result).toBeInstanceOf(ApiError)
    expect((result as ApiError).status).toBe(408)
  })

  it("w26 after a lost reply the scope is read until its resolution is newer than the one shown, and that is the reply", async () => {
    const calls = server("hang", [200, scopeAt(OLD_AT, 28)], [200, scopeAt(OLD_AT, 28)], [200, scopeAt(NEW_AT, 8)])
    const result = await settle(resolveGenieOneEvalScope(SCOPE_ID, { resolvedAt: OLD_AT }))
    const fresh = scopeAt(NEW_AT, 8)
    expect(result).toEqual({ built: true, data: { scope_id: SCOPE_ID, version: 1, resolution: fresh.resolution, readiness: fresh.readiness } })
    expect(calls).toEqual([`POST ${SCOPE}/resolve`, `GET ${SCOPE}`, `GET ${SCOPE}`, `GET ${SCOPE}`])
  })

  it("w26 a scope that had no resolution: any stored resolution is the new one", async () => {
    server([504, { detail: "Gateway Timeout" }], [200, scopeAt(NEW_AT, 8)])
    const result = await settle(resolveGenieOneEvalScope(SCOPE_ID, { resolvedAt: null }))
    expect(result).toMatchObject({ built: true, data: { resolution: { resolved_at: NEW_AT } } })
  })

  it("a blank date or older stored check is not evidence the latest check finished", async () => {
    const calls = server([504, {}], [200, scopeAt("", 0)], [200, scopeAt("2026-11-01T00:00:00Z", 10)], [200, scopeAt(NEW_AT, 8)])
    const result = await settle(resolveGenieOneEvalScope(SCOPE_ID, { resolvedAt: OLD_AT }))
    expect(result).toMatchObject({ built: true, data: { resolution: { resolved_at: NEW_AT } } })
    expect(calls).toEqual([`POST ${SCOPE}/resolve`, `GET ${SCOPE}`, `GET ${SCOPE}`, `GET ${SCOPE}`])
  })

  it("stops reading for a lost reply when the owner leaves, without repeating the resolve", async () => {
    const calls = server([504, {}], [200, scopeAt(OLD_AT, 28)], [200, scopeAt(NEW_AT, 8)])
    const result = await settle(resolveGenieOneEvalScope(SCOPE_ID, { resolvedAt: OLD_AT, isCurrent: () => calls.length < 2 }))
    expect((result as ApiError).status).toBe(504)
    expect(calls).toEqual([`POST ${SCOPE}/resolve`, `GET ${SCOPE}`])
  })

  it("w26 the proxy's own 502 is a lost reply too; the resolve's own 502 is its failure, thrown at once with no re-read", async () => {
    server([502, { detail: "Bad Gateway" }], [200, scopeAt(NEW_AT, 8)])
    expect(await settle(resolveGenieOneEvalScope(SCOPE_ID, { resolvedAt: OLD_AT }))).toMatchObject({ built: true })

    const calls = server([502, { detail: "Resolving the scope failed: PermissionDenied" }], [200, scopeAt(NEW_AT, 8)])
    const failed = await settle(resolveGenieOneEvalScope(SCOPE_ID, { resolvedAt: OLD_AT }))
    expect((failed as ApiError).status).toBe(502)
    expect(calls).toEqual([`POST ${SCOPE}/resolve`])
  })

  it("w26 a refusal (409) is never a lost reply: thrown at once with no re-read",async () => {
    const calls = server([409, { detail: "A generate run reads this version", code: "generate_running" }])
    expect(((await settle(resolveGenieOneEvalScope(SCOPE_ID, { resolvedAt: OLD_AT }))) as ApiError).status).toBe(409)
    expect(calls).toEqual([`POST ${SCOPE}/resolve`])
  })

  it("w26 a scope that never holds a newer resolution: the lost reply's error, once the wait is over", async () => {
    const calls = server("hang", [200, scopeAt(OLD_AT, 28)])
    const started = Date.now()
    const result = await settle(resolveGenieOneEvalScope(SCOPE_ID, { resolvedAt: OLD_AT }))
    expect((result as ApiError).status).toBe(408)
    expect(Date.now() - started).toBeGreaterThanOrEqual(RESOLVE_WAIT_MS)
    expect(Date.now() - started).toBeLessThan(RESOLVE_WAIT_MS + RESOLVE_REREAD_MS + 30_000)
    expect(calls.filter((c) => c.startsWith("GET")).length).toBeGreaterThan(1)
  })
})
