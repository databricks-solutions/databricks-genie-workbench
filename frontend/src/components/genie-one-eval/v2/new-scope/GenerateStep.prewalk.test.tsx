// @vitest-environment jsdom
/**
 * Pre-walk review section 4, the generate step's P2s: one message when every question was set aside
 * The band never shows another version's review counts, its totals are labelled, and every
 * stop code reads in words. Synthetic data only.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { ApiError } from "@/lib/api"
import { NO_BENCHMARK_TO_REVIEW_TEXT } from "@/lib/genie-one-eval-review"
import type { GenerateRun, GenerateSummary } from "@/types"
import { patternList } from "../../fixtures-m3"
import { q, render, setUp, tearDown, text } from "../../scope/test-dom"
import { UNKNOWN_STOP_TEXT, keptText, stopReasonOf } from "../benchmark/generate-view"

const api = vi.hoisted(() => ({ getGenieOneEvalLatestGenerateRun: vi.fn(), listGenieOneEvalScopePatterns: vi.fn() }))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { EVERY_SET_ASIDE_REVIEW_TEXT, NOTHING_GENERATED_REVIEW_TEXT, GenerateStep } from "./GenerateStep"

const SCOPE = "scope-1"
const summary = (qualified: number) => ({
  schema_version: 1, status: "succeeded", qualified, holdout_count: Math.min(qualified, 1), carried: { count: 0, strength_split: {} },
  strength_split: qualified > 0 ? { governed: 2, corroborated: qualified - 2 } : {}, excluded_by_reason: { "duplicate:duplicate_of": 2 },
}) as unknown as GenerateSummary
const run = (over: Partial<GenerateRun> = {}): GenerateRun => ({
  generate_run_id: "gr", scope_id: SCOPE, scope_version: 4, plan_version: 3, benchmark_version: 3, status: "succeeded", phase: "publish",
  triggered_by: "someone", job_run_id: null, started_at: "2026-11-15T10:00:00Z", finished_at: "2026-11-15T10:05:00Z", error: null,
  summary: summary(5), progress: null, job_run_url: null, ...over,
}) as GenerateRun
const handlers = () => ({ scopeId: SCOPE, onForbidden: vi.fn(), onBack: vi.fn(), onContinue: vi.fn(), onOpenBenchmark: vi.fn() })

beforeEach(() => {
  vi.clearAllMocks()
  setUp()
  api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: patternList([], 3) })
})
afterEach(async () => {
  await tearDown()
})

describe("pre-walk 4.6 to 4.11", () => {
  it("4.6 a first generate that set every question aside says so once: the review doesn't add 'No benchmark to review yet'", async () => {
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: run({ summary: summary(0), benchmark_version: null }) })
    api.listGenieOneEvalScopePatterns.mockRejectedValue(new ApiError("No benchmark", 404))
    await render(<GenerateStep {...handlers()} />)
    expect(q("g1e-generate-band")?.dataset.state).toBe("none_checked")
    expect(text("g1e-review-not-found")).toBe(EVERY_SET_ASIDE_REVIEW_TEXT)
    expect(document.body.textContent).not.toContain(NO_BENCHMARK_TO_REVIEW_TEXT)
  })

  it("4.6 with no run behind it, a 404 says nothing is generated yet (pre-walk review 2 A13)", async () => {
    api.getGenieOneEvalLatestGenerateRun.mockRejectedValue(new ApiError("No generate run", 404))
    api.listGenieOneEvalScopePatterns.mockRejectedValue(new ApiError("No benchmark", 404))
    await render(<GenerateStep {...handlers()} />)
    expect(text("g1e-review-not-found")).toBe(NOTHING_GENERATED_REVIEW_TEXT)
  })

  it("4.9 the done band never shows the counts of another version's review", async () => {
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: run() })
    const old = { ready: 40, needsApproval: 2, setAside: 1, rejected: 0, benchmarkVersion: 2 }
    await render(<GenerateStep {...handlers()} reviewSections={old} />)
    expect(text("g1e-generate-band-text")).toBe(keptText(5))
    await render(<GenerateStep {...handlers()} reviewSections={{ ...old, ready: 5, benchmarkVersion: 3 }} />)
    // The scope and version match, but the review contains seven rows vs five kept.
    expect(text("g1e-generate-band-text")).toBe(keptText(5))
    await render(<GenerateStep {...handlers()} reviewSections={{ ...old, ready: 3, benchmarkVersion: 3 }} />)
    // Set aside is the run's own count, of which the review lists 1.
    expect(text("g1e-generate-band-text")).toBe("3 ready · 2 need approval · 2 set aside (1 listed)")
  })

  it("4.10 the done band's Certified-or-Defined line says it counts the kept questions", async () => {
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: run() })
    await render(<GenerateStep {...handlers()} />)
    expect(text("g1e-generate-band-strong")).toBe("2 of 5 kept (40%) are Certified or Defined · 1 held out to check fixes fairly")
  })

  it("4.11 scope_empty and semantics_missing read in words, never 'something went wrong'", () => {
    for (const code of ["scope_empty", "semantics_missing"]) {
      const words = stopReasonOf({ status: "failed", error: `plan: ${code} PlanRefused`, progress: null })
      expect(words).not.toBe(UNKNOWN_STOP_TEXT)
    }
    expect(stopReasonOf({ status: "failed", error: "plan: scope_empty PlanRefused", progress: null })).toBe("the scope has no domain or asset to ask about")
    expect(stopReasonOf({ status: "failed", error: "plan: semantics_missing PlanRefused", progress: null })).toBe("an asset's columns couldn't be read")
  })
})
