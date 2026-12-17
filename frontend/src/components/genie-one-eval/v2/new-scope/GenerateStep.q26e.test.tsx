// @vitest-environment jsdom
/**
 * Pre-walk review 2, the generate step's P2s: before any generate run the review points to the Plan,
 * where Generate starts; a generate-run read that fails says so with Try again, never nothing.
 * Synthetic data only.
 */
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { ApiError } from "@/lib/api"
import { NO_BENCHMARK_TO_REVIEW_TEXT } from "@/lib/genie-one-eval-review"
import { click, q, render, setUp, tearDown, text } from "../../scope/test-dom"
import { GENERATE_READ_ERROR_TEXT } from "../benchmark/generate-view"

const api = vi.hoisted(() => ({ getGenieOneEvalLatestGenerateRun: vi.fn(), listGenieOneEvalScopePatterns: vi.fn() }))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { NOTHING_GENERATED_REVIEW_TEXT, GenerateStep } from "./GenerateStep"

const handlers = () => ({ scopeId: "scope-1", onForbidden: vi.fn(), onBack: vi.fn(), onContinue: vi.fn(), onOpenBenchmark: vi.fn() })

beforeEach(() => {
  vi.clearAllMocks()
  setUp()
  api.listGenieOneEvalScopePatterns.mockRejectedValue(new ApiError("No benchmark", 404))
})
afterEach(async () => {
  await tearDown()
})

describe("pre-walk review 2: A13 and A14", () => {
  it("A13 before any generate run, the review says nothing is generated yet and points back to the Plan", async () => {
    api.getGenieOneEvalLatestGenerateRun.mockRejectedValue(new ApiError("No generate run", 404))
    const h = handlers()
    await render(<GenerateStep {...h} />)
    expect(text("g1e-review-not-found")).toBe(NOTHING_GENERATED_REVIEW_TEXT)
    expect(document.body.textContent).not.toContain(NO_BENCHMARK_TO_REVIEW_TEXT)
    await click("g1e-review-back")
    expect(h.onBack).toHaveBeenCalledOnce()
  })

  it("A14 a generate-run read that fails says so, and Try again reads it again", async () => {
    api.getGenieOneEvalLatestGenerateRun.mockRejectedValueOnce(new ApiError("The warehouse didn't answer.", 502))
    api.getGenieOneEvalLatestGenerateRun.mockRejectedValueOnce(new ApiError("No generate run", 404))
    await render(<GenerateStep {...handlers()} />)
    expect(text("g1e-generate-band-error")).toContain(GENERATE_READ_ERROR_TEXT)
    await click("g1e-generate-band-retry")
    expect(api.getGenieOneEvalLatestGenerateRun).toHaveBeenCalledTimes(2)
    expect(q("g1e-generate-band-error")).toBeNull()
  })
})
