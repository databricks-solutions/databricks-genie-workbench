// @vitest-environment jsdom
/**
 * Benchmarks is the one place. It opens as Cards with a List toggle remembered per person
 * (the shared toggle); a scope is only the input of one way to make a benchmark, so what it held shows on its
 * benchmark's card, and a scope saved but not generated yet is a card of its own, Not generated yet, with Continue.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { Benchmark, ScopeSummary } from "@/types"
import { SCOPE_SUMMARY_EXAMPLE } from "../../fixtures-m3"
import { click, q, qa, render, setUp, tearDown } from "../../scope/test-dom"
import { resetMeForTests } from "../shell/useMe"
import { viewStorageKey } from "../shell/view-toggle"
import { DRAFTS_LOAD_ERROR_TEXT, NOT_GENERATED_TEXT } from "./benchmarks-view"

const api = vi.hoisted(() => ({ listBenchmarks: vi.fn(), listGenieOneEvalScopes: vi.fn(), getCurrentUser: vi.fn() }))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { BenchmarksScreen } from "./BenchmarksScreen"

const ME = "member@example.com"
const AUTHORED: Benchmark = {
  benchmark_id: "finance_checks", name: "finance checks", owner: ME, source: "authored", origin: "chat", scope_id: null,
  latest_version: 2, created_at: "2026-12-04T10:00:00Z", saved_at: "2026-12-04T11:00:00Z", origin_counts: { chat: 2, csv: 1, generated: 0 },
}
const GENERATED: Benchmark = {
  benchmark_id: "retail_sales", name: "Retail sales", owner: ME, source: "generated", origin: "generated", scope_id: "retail-sales",
  latest_version: 3, created_at: "2026-11-05T09:52:00Z", saved_at: "2026-11-05T09:52:00Z", origin_counts: { chat: 0, csv: 0, generated: 24 },
}
const RETAIL: ScopeSummary = {
  ...SCOPE_SUMMARY_EXAMPLE, scope_id: "retail-sales", version: 4, benchmark_version: 3, name: "Retail sales", resolved: true,
  asset_counts: { scope_version: 4, table: 14, view: 3, metric_view: 2, genie_agent: 0, dashboard: 0 },
  scope_check: { verdict: "thin", refusal: null, questions: 12, held_out: 2 }, latest_run: null, active: null,
}
const DRAFT: ScopeSummary = {
  ...SCOPE_SUMMARY_EXAMPLE, scope_id: "ops-costs", version: 1, benchmark_version: null, plan_version: null, name: "Ops costs",
  resolved: true, asset_counts: { scope_version: 1, table: 5, view: 0, metric_view: 1, genie_agent: 0, dashboard: 0 },
  scope_check: { verdict: "adequate", refusal: null, questions: 30, held_out: 5 }, latest_run: null, active: null,
}

const stored = new Map<string, string>()
const props = () => ({ onForbidden: vi.fn(), onOpenBenchmark: vi.fn(), onOpenChat: vi.fn(), onNewScope: vi.fn(), onContinueDraft: vi.fn() })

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
  api.listBenchmarks.mockResolvedValue([AUTHORED, GENERATED])
  api.listGenieOneEvalScopes.mockResolvedValue({ built: true, data: [RETAIL, DRAFT] })
})
afterEach(async () => {
  await tearDown()
  vi.unstubAllGlobals()
})

const card = (id: string) => qa("g1e-benchmarks-row").find((r) => r.dataset.benchmarkId === id)!
const inCard = (id: string, testId: string) => q(testId, card(id))

describe("UI-2 Benchmarks opens as Cards, with a List toggle remembered per person", () => {
  it("ui2 cards are the default: each benchmark is a card with what its table row showed, and no table", async () => {
    await render(<BenchmarksScreen {...props()} />)
    expect(q("g1e-benchmarks")?.dataset.view).toBe("cards")
    expect(q("g1e-benchmarks-view-cards")?.getAttribute("aria-pressed")).toBe("true")
    expect(q("g1e-benchmarks-view-list")?.getAttribute("aria-pressed")).toBe("false")
    expect(document.querySelector("table")).toBeNull()
    expect(qa("g1e-benchmark-card")).toHaveLength(3)  // two benchmarks and one not generated yet
    expect(inCard("finance_checks", "g1e-benchmarks-open")?.textContent).toBe("finance checks")
    expect(inCard("finance_checks", "g1e-benchmarks-origin")?.textContent).toContain("Written in Chat")
    expect(inCard("finance_checks", "g1e-benchmarks-origins")?.textContent).toBe("2 from Chat · 1 from CSV")
    expect(inCard("finance_checks", "g1e-benchmarks-version")?.textContent).toBe("2")
    expect(inCard("finance_checks", "g1e-benchmarks-saved")?.textContent).not.toBe("")
    expect(inCard("finance_checks", "g1e-benchmarks-result")?.textContent).toBe("No run yet")
    expect(inCard("finance_checks", "g1e-benchmarks-run")?.textContent).toBe("Run")
  })

  it("ui2 the List is the table, and the pick is remembered for the person under the Benchmarks list's own key", async () => {
    await render(<BenchmarksScreen {...props()} />)
    await click("g1e-benchmarks-view-list")
    expect(q("g1e-benchmarks")?.dataset.view).toBe("list")
    expect(document.querySelector("table")).not.toBeNull()
    expect(stored.get(viewStorageKey("benchmarks", ME))).toBe("list")
    // The Scopes list's key is its own: this pick never touches it.
    expect(stored.has(viewStorageKey("scopes", ME))).toBe(false)
    await tearDown()
    setUp()
    await render(<BenchmarksScreen {...props()} />)
    expect(q("g1e-benchmarks")?.dataset.view).toBe("list")
    await click("g1e-benchmarks-view-cards")
    expect(stored.get(viewStorageKey("benchmarks", ME))).toBe("cards")
    expect(q("g1e-benchmarks")?.dataset.view).toBe("cards")
  })

  it("ui2 another person's pick isn't this person's: they open on Cards", async () => {
    stored.set(viewStorageKey("benchmarks", "someone.else@example.com"), "list")
    await render(<BenchmarksScreen {...props()} />)
    expect(q("g1e-benchmarks")?.dataset.view).toBe("cards")
  })
})

describe("UI-2 a scope is the input of a benchmark, not a place", () => {
  it("ui2 a generated benchmark's source line says what its scope held: Thin, its figures and its assets", async () => {
    await render(<BenchmarksScreen {...props()} />)
    expect(inCard("retail_sales", "g1e-benchmarks-origin")?.textContent).toContain("Generated from Retail sales")
    expect(inCard("retail_sales", "g1e-benchmarks-covers-status")?.textContent).toContain("Thin")
    expect(inCard("retail_sales", "g1e-benchmarks-covers-detail")?.textContent).toBe("12 questions, 2 held out")
    expect(inCard("retail_sales", "g1e-benchmarks-covers-holds")?.textContent).toContain("14 tables")
    // An authored benchmark has no scope, so no covers line.
    expect(inCard("finance_checks", "g1e-benchmarks-covers")).toBeNull()
  })

  it("ui2 a scope saved but not generated yet is a card, Not generated yet, and Continue opens the wizard on it", async () => {
    const p = props()
    await render(<BenchmarksScreen {...p} />)
    const drafts = qa("g1e-benchmarks-draft")
    expect(drafts.map((d) => d.dataset.scopeId)).toEqual(["ops-costs"])  // retail-sales has its benchmark: no draft
    expect(q("g1e-benchmarks-draft-name", drafts[0])?.textContent).toBe("Ops costs")
    expect(q("g1e-benchmarks-draft-state", drafts[0])?.textContent).toContain(NOT_GENERATED_TEXT)
    expect(q("g1e-benchmarks-continue", drafts[0])?.getAttribute("aria-label")).toBe("Continue Ops costs")
    expect(q("g1e-benchmarks-covers-status", drafts[0])?.textContent).toContain("Ready")
    await click("g1e-benchmarks-continue", drafts[0])
    // Resolved, no plan saved: it resumes at Access.
    expect(p.onContinueDraft).toHaveBeenCalledWith("ops-costs", "access")
    // In the List too.
    await click("g1e-benchmarks-view-list")
    const row = qa("g1e-benchmarks-draft")[0]
    expect(row.tagName).toBe("TR")
    expect(q("g1e-benchmarks-draft-state", row)?.textContent).toContain(NOT_GENERATED_TEXT)
    expect(q("g1e-benchmarks-continue", row)?.textContent).toBe("Continue")
    await click("g1e-benchmarks-continue", row)
    expect(p.onContinueDraft).toHaveBeenCalledTimes(2)
    expect(p.onContinueDraft).toHaveBeenLastCalledWith("ops-costs", "access")
  })

  it.each(["cards", "list"])("ui2 %s: an active draft offers one way back to generation, without idle status or placeholders", async (view) => {
    const active: ScopeSummary = {
      ...DRAFT, scope_id: "net-sales", name: "Net sales", plan_version: 1, asset_counts: undefined,
      active: { kind: "generate", run_id: "g-1", started_at: "2026-12-05T11:00:00Z" },
    }
    api.listGenieOneEvalScopes.mockResolvedValue({ built: true, data: [
      DRAFT, active, { ...active, scope_id: "returns", name: "Returns", asset_counts: DRAFT.asset_counts },
    ] })
    const p = props()
    await render(<BenchmarksScreen {...p} />)
    if (view === "list") await click("g1e-benchmarks-view-list")
    const drafts = qa("g1e-benchmarks-draft")
    expect(drafts.map((d) => d.dataset.scopeId)).toEqual(["ops-costs", "net-sales", "returns"])
    const [idle, sales, returns] = drafts
    expect(sales.tagName).toBe(view === "list" ? "TR" : "LI")
    expect(q("g1e-benchmarks-draft-name", sales)?.textContent).toBe("Net sales")
    for (const draft of [sales, returns]) {
      expect(q("g1e-benchmarks-draft-state", draft)?.textContent).toContain("Generating questions")
      expect(draft.textContent?.match(/Generating/g)).toHaveLength(1)
      expect(draft.textContent).not.toMatch(/Not generated yet|Not read yet|Continue|Ready|None yet|No run yet|—/)
      expect([...draft.querySelectorAll("button")].map((b) => b.textContent)).toEqual(["See progress"])
      expect(q("g1e-benchmarks-continue", draft)?.dataset.step).toBe("review")
    }
    expect(q("g1e-benchmarks-continue", sales)?.getAttribute("aria-label")).toBe("See progress for Net sales")
    expect(q("g1e-benchmarks-covers-holds", returns)?.textContent).toContain("5 tables")
    expect(q("g1e-benchmarks-continue", idle)?.textContent).toBe("Continue")
    await click("g1e-benchmarks-continue", sales)
    expect(p.onContinueDraft).toHaveBeenCalledExactlyOnceWith("net-sales", "review")
    expect(p.onOpenBenchmark).not.toHaveBeenCalled()
    expect(api.listGenieOneEvalScopes).toHaveBeenCalledOnce()
  })

  it("ui2 with only a scope not generated yet, Benchmarks shows its card, not the empty state", async () => {
    api.listBenchmarks.mockResolvedValue([])
    await render(<BenchmarksScreen {...props()} />)
    expect(q("g1e-benchmarks-empty")).toBeNull()
    expect(qa("g1e-benchmarks-draft")).toHaveLength(1)
    expect(q("g1e-benchmarks-new-generate")).not.toBeNull()
  })

  it("ui2 a failed scopes read keeps every benchmark and says what it couldn't read, with a retry", async () => {
    api.listGenieOneEvalScopes.mockRejectedValueOnce(new Error("boom"))
    const p = props()
    await render(<BenchmarksScreen {...p} />)
    expect(qa("g1e-benchmarks-row")).toHaveLength(2)
    expect(q("g1e-benchmarks-drafts-error")?.textContent).toContain(DRAFTS_LOAD_ERROR_TEXT)
    expect(p.onForbidden).not.toHaveBeenCalled()
    await click("g1e-benchmarks-drafts-retry")
    expect(q("g1e-benchmarks-drafts-error")).toBeNull()
    expect(qa("g1e-benchmarks-draft")).toHaveLength(1)
  })
})
