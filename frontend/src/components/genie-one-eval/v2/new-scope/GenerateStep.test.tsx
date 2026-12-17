// @vitest-environment jsdom
/**
 * New scope's step 4: the job run is linked by its URL, never its number, and a
 * done run's "Why" opens the set-aside reasons in place with the Benchmark linked, its home.
 */
import { act } from "react"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { ApiError } from "@/lib/api"
import { GENERATE_POLL_MS } from "../benchmark/GenerateBand"
import type { GenerateRun, GenerateSummary } from "@/types"
import { PATTERN_CARD_EXAMPLE, patternList } from "../../fixtures-m3"
import { REVIEW_INTRO_TEXT } from "@/lib/genie-one-eval-review"
import { TermScope } from "../shell/Term"
import { click, deferred, isDisabled, q, qa, render, setUp, tearDown, text } from "../../scope/test-dom"

const api = vi.hoisted(() => ({
  getGenieOneEvalLatestGenerateRun: vi.fn(), listGenieOneEvalScopePatterns: vi.fn(),
  listGenieOneEvalScopeBenchmarks: vi.fn(), decideGenieOneEvalPattern: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { GenerateStep } from "./GenerateStep"

const SCOPE = "scope-1"
const JOB_RUN_URL = "https://workspace.example.test/jobs/run-page"

const SUMMARY = {
  schema_version: 1, status: "succeeded", qualified: 3, holdout_count: 0, carried: { count: 0, strength_split: {} },
  strength_split: { governed: 2, corroborated: 1 }, excluded_by_reason: { "duplicate:duplicate_of": 2 },
} as unknown as GenerateSummary

function run(status: GenerateRun["status"], over: Partial<GenerateRun> = {}): GenerateRun {
  return {
    generate_run_id: "gr", scope_id: SCOPE, scope_version: 4, plan_version: 3, benchmark_version: 3, status, phase: "qualify",
    triggered_by: "someone", job_run_id: null, started_at: "2026-11-15T10:00:00Z", finished_at: null, error: null, summary: null,
    progress: { schema_version: 1, planned: 10, generated: 4, ready: 3, set_aside: 1, seconds_left: 130, stop_reason: null, updated_at: "2026-11-15T10:01:00Z" },
    job_run_url: JOB_RUN_URL,
    ...over,
  } as GenerateRun
}

const handlers = () => ({ scopeId: SCOPE, onForbidden: vi.fn(), onBack: vi.fn(), onContinue: vi.fn(), onOpenBenchmark: vi.fn() })
const version = { scope_id: SCOPE, scope_version: 4, plan_version: 3, benchmark_version: 3, generate_run_id: "gr", item_count: 3 }

beforeEach(() => {
  vi.resetAllMocks()
  setUp()
  api.listGenieOneEvalScopeBenchmarks.mockResolvedValue({ built: true, data: [version] })
  api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: { ...patternList([], 3), scope_id: SCOPE } })
})
afterEach(async () => {
  await tearDown()
  vi.useRealTimers()
})

describe("GenerateStep (AC-WI-UX2-11.34, 11.35)", () => {
  it("reviews the corrected version explicitly selected in Questions, not the previous generation", async () => {
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: run("succeeded", { summary: SUMMARY }) })
    api.listGenieOneEvalScopeBenchmarks.mockResolvedValue({ built: true, data: [
      { scope_id: SCOPE, benchmark_version: 3, item_count: 3 }, { scope_id: SCOPE, benchmark_version: 4, item_count: 3 },
    ] })
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: { ...patternList([PATTERN_CARD_EXAMPLE], 4), scope_id: SCOPE } })
    await render(<GenerateStep {...handlers()} savedVersion={4} />)
    expect(api.listGenieOneEvalScopePatterns).toHaveBeenCalledExactlyOnceWith(SCOPE, 4)
    expect(text("g1e-review-version")).toBe("Version 4")
    expect(text("g1e-review-continue")).toBe("Continue with 3 ready")
    expect(q("g1e-generate-band")).toBeNull()
  })

  it("doesn't expose an old saved review while a different generation is running or after a new version", async () => {
    vi.useFakeTimers()
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValueOnce({ built: true, data: run("running") })
      .mockResolvedValue({ built: true, data: run("succeeded", { summary: SUMMARY }) })
    api.listGenieOneEvalScopeBenchmarks.mockResolvedValue({ built: true, data: [{ scope_id: SCOPE, benchmark_version: 3, item_count: 3 }] })
    await render(<GenerateStep {...handlers()} savedVersion={2} />)
    expect(api.listGenieOneEvalScopePatterns).not.toHaveBeenCalled()
    await act(async () => vi.advanceTimersByTimeAsync(GENERATE_POLL_MS))
    expect(api.listGenieOneEvalScopePatterns).not.toHaveBeenCalled()
    expect(text("g1e-saved-review-changed")).toContain("v2")
    expect(q("g1e-review-continue")).toBeNull()
  })

  it.each(["status", "version list"])("a newer publication in the %s alone blocks an old saved review", async (newer) => {
    const props = handlers()
    const next = { ...version, benchmark_version: 4, generate_run_id: "newer" }
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: run("succeeded", {
      summary: SUMMARY, benchmark_version: newer === "status" ? 4 : 3,
    }) })
    api.listGenieOneEvalScopeBenchmarks.mockResolvedValue({ built: true, data: newer === "status" ? [version] : [version, next] })
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: { ...patternList([PATTERN_CARD_EXAMPLE], 3), scope_id: SCOPE } })
    await render(<GenerateStep {...props} savedVersion={3} />)
    expect(api.listGenieOneEvalScopePatterns).not.toHaveBeenCalled()
    expect(text("g1e-saved-review-changed")).toContain("v3")
    expect(q("g1e-review-continue")).toBeNull()
    expect(q("g1e-review-card")).toBeNull()
    if (newer === "status") {
      expect(text("g1e-saved-review-changed")).toContain("v4")
      expect(q("g1e-saved-review-retry")).toBeNull()
      expect(api.listGenieOneEvalScopeBenchmarks).not.toHaveBeenCalled()
    }
    const open = [...q("g1e-saved-review-changed")!.querySelectorAll("button")].find((button) => button.textContent === "View latest questions")
    await act(async () => open!.click())
    expect(props.onOpenBenchmark).toHaveBeenCalledWith()
  })

  it.each(["partial", "succeeded"] as const)("requires the %s version’s full kept count before any decisions", async (status) => {
    const ready = { ...PATTERN_CARD_EXAMPLE, item_count: 1 }
    const waiting = { ...ready, pattern_id: "returns.net:lookup", section: "needs_approval", approval_reasons: ["inferred"] }
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: run(status, { summary: { ...SUMMARY, status } }) })
    const patterns = (count: number) => ({ built: true, data: { ...patternList([ready, { ...waiting, item_count: count }], 3), scope_id: SCOPE } })
    api.listGenieOneEvalScopePatterns.mockResolvedValueOnce(patterns(1)).mockResolvedValueOnce(patterns(2))
    const onReviewSections = vi.fn()
    await render(<GenerateStep {...handlers()} onReviewSections={onReviewSections} />)
    expect(q("g1e-review-card-approve")?.hasAttribute("disabled")).toBe(true)
    expect(q("g1e-review-continue")).toBeNull()
    expect(onReviewSections).toHaveBeenLastCalledWith(null)
    expect(text("g1e-review-card-unreadable")).toContain("don’t match")
    await click("g1e-review-reload")
    expect(q("g1e-review-card-approve")?.hasAttribute("disabled")).toBe(false)
    expect(text("g1e-review-continue")).toBe("Continue with 1 ready")
    expect(onReviewSections).toHaveBeenLastCalledWith({ ready: 1, needsApproval: 2, rejected: 0, setAside: 0, benchmarkVersion: 3 })
  })

  it.each([
    [null, 1, version], [undefined, 2, version], [null, 2, { ...version, item_count: 2 }],
    [null, 3, { ...version, item_count: 4 }], [null, 3, { ...version, generate_run_id: "another" }],
    [null, 3, { ...version, scope_version: 3 }], [undefined, 3, { ...version, plan_version: 1 }],
    [undefined, 3, { ...version, item_count: -1 }], [null, 3, null],
  ] as const)("unknown carry (%s), %i on screen, saved row %j: only a reconciled review can act", async (carried, n, row) => {
    const waiting = { ...PATTERN_CARD_EXAMPLE, item_count: 1, section: "needs_approval", approval_reasons: ["inferred"] }
    const ready = { ...PATTERN_CARD_EXAMPLE, item_count: n - 1, pattern_id: "sales.returns:lookup" }
    const patterns = n === 1 ? [waiting] : [waiting, ready]
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: run("succeeded", { summary: { ...SUMMARY, carried } }) })
    api.listGenieOneEvalScopeBenchmarks.mockResolvedValueOnce({ built: true, data: [row] })
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: { ...patternList(patterns, 3), scope_id: SCOPE } })
    const onReviewSections = vi.fn()
    await render(<GenerateStep {...handlers()} onReviewSections={onReviewSections} />)
    expect(text("g1e-generate-band-text")).toBe("Question count unavailable")
    expect(q("g1e-review-continue")).toBeNull()
    expect(onReviewSections).toHaveBeenLastCalledWith(null)
    for (const id of ["g1e-review-card-approve", "g1e-review-card-reject"]) {
      expect(q(id) == null || isDisabled(id)).toBe(true)
    }
    expect(api.listGenieOneEvalScopeBenchmarks).toHaveBeenCalledExactlyOnceWith(SCOPE)
    expect(api.decideGenieOneEvalPattern).not.toHaveBeenCalled()
  })

  it("retries a missing legacy count, accepts extra carried questions only with the exact total", async () => {
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: run("partial", { summary: { ...SUMMARY, carried: null } }) })
    api.listGenieOneEvalScopeBenchmarks.mockRejectedValueOnce(new Error("offline"))
      .mockResolvedValue({ built: true, data: [{ ...version, item_count: 4 }] })
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: { ...patternList([{ ...PATTERN_CARD_EXAMPLE, item_count: 4 }], 3), scope_id: SCOPE } })
    await render(<GenerateStep {...handlers()} />)
    expect(q("g1e-review-continue")).toBeNull()
    await click("g1e-saved-review-retry")
    expect(text("g1e-review-continue")).toBe("Continue with 4 ready")
    expect(text("g1e-generate-partial-counts")).toBe("Question count unavailable")
  })

  it("a partial generation's other exits also wait for the decision or its readback", async () => {
    const receipt = deferred<unknown>()
    const props = handlers()
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: run("partial", { summary: { ...SUMMARY, status: "partial" } }) })
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: {
      ...patternList([{ ...PATTERN_CARD_EXAMPLE, section: "needs_approval", approval_reasons: ["inferred"] }], 3), scope_id: SCOPE,
    } })
    api.decideGenieOneEvalPattern.mockReturnValue(receipt.promise)
    await render(<GenerateStep {...props} />)
    await click("g1e-generate-band-why-toggle")
    await click("g1e-review-card-approve")
    const checkLocked = async () => {
      for (const id of ["g1e-generate-band-retry", "g1e-generate-band-benchmark", "g1e-review-back", "g1e-review-inspect"]) {
        expect(isDisabled(id), id).toBe(true)
        await click(id)
      }
      expect(props.onBack).not.toHaveBeenCalled()
      expect(props.onOpenBenchmark).not.toHaveBeenCalled()
      expect(api.decideGenieOneEvalPattern).toHaveBeenCalledOnce()
    }
    await checkLocked()
    await act(async () => receipt.reject(new TypeError("connection reset")))
    await checkLocked()
    const readback = deferred<unknown>()
    api.listGenieOneEvalScopePatterns.mockReturnValueOnce(readback.promise)
    await click("g1e-review-card-reload")
    expect(isDisabled("g1e-review-back")).toBe(true)
    expect(isDisabled("g1e-generate-band-retry")).toBe(true)
    await act(async () => readback.resolve({ built: true, data: { ...patternList([], 3), scope_id: SCOPE } }))
    expect(isDisabled("g1e-generate-band-benchmark")).toBe(true)
    expect(isDisabled("g1e-review-back")).toBe(true)
    expect(isDisabled("g1e-review-reload")).toBe(false)
    await click("g1e-review-reload")
    expect(isDisabled("g1e-generate-band-benchmark")).toBe(false)
    expect(isDisabled("g1e-generate-band-retry")).toBe(false)
    expect(api.listGenieOneEvalScopeBenchmarks).not.toHaveBeenCalled()
  })

  it.each([{ generated: 11, ready: 10 }, { generated: 3, ready: 3 }])("never displays inconsistent progress %s", async (counts) => {
    const progress = { ...run("running").progress!, ...counts }
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: run("running", { progress }) })
    await render(<GenerateStep {...handlers()} />)
    expect(text("g1e-generate-band-text")).toBe("Creating questions…")
    expect(q("g1e-generate-band-bar")?.hasAttribute("aria-valuenow")).toBe(false)
  })

  it.each([null, undefined])("no fresh questions does not mean all were set aside with unknown carry (%s)", async (carried) => {
    const summary = { ...SUMMARY, carried, qualified: 0, strength_split: {} }
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: run("succeeded", { summary }) })
    await render(<GenerateStep {...handlers()} />)
    expect(text("g1e-generate-band-text")).toBe("Question count unavailable")
    expect(api.listGenieOneEvalScopePatterns).toHaveBeenCalledWith(SCOPE, 3)
  })

  it.each([
    run("running"), run("failed", { benchmark_version: null }), run("cancelled", { benchmark_version: null }),
    run("succeeded", { benchmark_version: null }), run("succeeded", { scope_id: "some-other-scope" }),
  ])("never exposes a previous benchmark's decisions for an unfinished or unbound result: %s", async (attempt) => {
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: attempt })
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: {
      ...patternList([{ ...PATTERN_CARD_EXAMPLE, section: "needs_approval" }], 2), scope_id: SCOPE,
    } })
    await render(<GenerateStep {...handlers()} />)
    expect(api.listGenieOneEvalScopePatterns).not.toHaveBeenCalled()
    expect(q("g1e-review-card-approve")).toBeNull()
    expect(q("g1e-review-continue")).toBeNull()
    expect(q("g1e-review-skip")).toBeNull()
    expect(q("g1e-review-back")).not.toBeNull()
  })

  it("requests exactly the written version and refuses a reply for a different one", async () => {
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: run("succeeded", { summary: SUMMARY }) })
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: { ...patternList([PATTERN_CARD_EXAMPLE], 4), scope_id: SCOPE } })
    await render(<GenerateStep {...handlers()} />)
    expect(api.listGenieOneEvalScopePatterns).toHaveBeenCalledWith(SCOPE, 3)
    expect(q("g1e-review-error")).not.toBeNull()
    expect(q("g1e-review-card")).toBeNull()
    expect(q("g1e-review-skip")).toBeNull()
  })

  it("stops when access is denied after a transient delay and doesn't keep an old ETA", async () => {
    vi.useFakeTimers()
    const props = handlers()
    api.getGenieOneEvalLatestGenerateRun
      .mockResolvedValueOnce({ built: true, data: run("running") })
      .mockRejectedValueOnce(new TypeError("offline"))
      .mockRejectedValueOnce(new ApiError("Denied", 403))
    await render(<GenerateStep {...props} />)
    await act(async () => vi.advanceTimersByTimeAsync(GENERATE_POLL_MS))
    expect(text("g1e-generate-band-text")).toContain("Last confirmed: Generating 4 of 10")
    expect(text("g1e-generate-band-text")).not.toContain("min left")
    await act(async () => vi.advanceTimersByTimeAsync(GENERATE_POLL_MS * 5))
    expect(props.onForbidden).toHaveBeenCalledOnce()
    expect(api.getGenieOneEvalLatestGenerateRun).toHaveBeenCalledTimes(3)
    expect(api.listGenieOneEvalScopePatterns).not.toHaveBeenCalled()
    expect(q("g1e-generate-band-bar")).toBeNull()
  })

  it("doesn't switch generation attempts silently, even when the previous run is successful", async () => {
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: run("succeeded") })
    await render(<GenerateStep {...handlers()} attemptId="another-attempt" />)
    expect(text("g1e-generate-band-error")).toContain("another generation")
    await click("g1e-generate-band-retry")
    expect(api.listGenieOneEvalScopePatterns).not.toHaveBeenCalled()
    expect(q("g1e-review-continue")).toBeNull()
  })

  it("allows a capped partial version but never falls back to an older version after a cap", async () => {
    const progress = { ...run("running").progress!, stop_reason: "model_call_cap" }
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: run("partial", { progress }) })
    await render(<GenerateStep {...handlers()} />)
    expect(text("g1e-generate-band-text")).toContain("model-call cap")
    expect(api.listGenieOneEvalScopePatterns).toHaveBeenCalledWith(SCOPE, 3)
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: run("partial", { progress, benchmark_version: null }) })
    await render(<GenerateStep key="second-attempt" {...handlers()} />)
    expect(api.listGenieOneEvalScopePatterns).toHaveBeenCalledTimes(1)
    expect(text("g1e-generate-band-text")).toContain("No version was confirmed")
    expect(q("g1e-review-continue")).toBeNull()
  })

  it("identifies a partial version even when the job didn't reach its cap", async () => {
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: run("partial", { summary: SUMMARY }) })
    await render(<GenerateStep {...handlers()} />)
    expect(text("g1e-generate-band-text")).toContain("Only part of the plan was completed")
    expect(text("g1e-generate-band-retry")).toBe("Adjust the plan")
    expect(api.listGenieOneEvalScopePatterns).toHaveBeenCalledWith(SCOPE, 3)
  })

  it("doesn't promise a kept version on a malformed success", async () => {
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: run("succeeded", { benchmark_version: 0, summary: SUMMARY }) })
    await render(<GenerateStep {...handlers()} />)
    expect(q("g1e-generate-band")?.dataset.state).not.toBe("done")
    expect(text("g1e-review-not-found")).toContain("no confirmed version")
    expect(api.listGenieOneEvalScopePatterns).not.toHaveBeenCalled()
  })

  it("wi_ux2_11_34 a running run is linked by its job run URL, and its number never shows", async () => {
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: run("running", { job_run_id: "job-run-7" }) })
    await render(<GenerateStep {...handlers()} />)
    const link = q("g1e-generate-band-job-run") as HTMLAnchorElement
    expect([link.getAttribute("href"), link.textContent, link.getAttribute("target")]).toEqual([JOB_RUN_URL, "Open the job run ↗", "_blank"])
    expect(q("g1e-generate-band")?.textContent).not.toContain("job-run-7")
  })

  it("wi_ux2_11_34 a run with no job run URL shows no link", async () => {
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: run("running", { job_run_url: null }) })
    await render(<GenerateStep {...handlers()} />)
    expect(q("g1e-generate-band")?.dataset.state).toBe("generating")
    expect(q("g1e-generate-band-job-run")).toBeNull()
  })

  it("wi_ux2_11_35 Why opens the reasons in place, and the Benchmark link opens the Benchmark", async () => {
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: run("succeeded", { summary: SUMMARY }) })
    const props = handlers()
    await render(<GenerateStep {...props} />)
    expect(q("g1e-generate-band")?.dataset.state).toBe("done")
    expect(text("g1e-generate-band-set-aside")).toBe("2 set aside")  // One count, never "more"
    expect(q("g1e-generate-band-why")).toBeNull()
    await click("g1e-generate-band-why-toggle")
    expect(qa("g1e-generate-band-why").map((ul) => ul.textContent)).toEqual(["2 duplicate"])
    await click("g1e-generate-band-benchmark")
    expect(props.onOpenBenchmark).toHaveBeenCalledTimes(1)
    expect(text("g1e-generate-band-job-run")).toBe("Open the job run ↗")
  })

  it("wi_ux2_11_35 without a Benchmark handler the Why reasons show no Benchmark link", async () => {
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: run("succeeded", { summary: SUMMARY }) })
    await render(<GenerateStep {...handlers()} onOpenBenchmark={undefined} />)
    await click("g1e-generate-band-why-toggle")
    expect(q("g1e-generate-band-benchmark")).toBeNull()
  })
})

describe("GenerateStep's review explains itself (AC-WI-UX2-11.36, 11.38; smoke R1)", () => {
  it("wi_ux2_11_38 the review says why to look and what approving does, and its terms are the glossary's", async () => {
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: run("succeeded", { summary: SUMMARY, progress: null }) })
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: { ...patternList([{ ...PATTERN_CARD_EXAMPLE, section: "needs_approval", approval_reasons: ["inferred"] }], 3), scope_id: SCOPE } })
    await render(<TermScope><GenerateStep {...handlers()} /></TermScope>)
    for (let i = 0; i < 4; i++) await act(async () => { await Promise.resolve() })
    await click("g1e-review-card-toggle")
    for (let i = 0; i < 4; i++) await act(async () => { await Promise.resolve() })
    // Exclude inline tooltip content and compare the complete visible message.
    const intro = q("g1e-review-intro")!.cloneNode(true) as HTMLElement
    intro.querySelectorAll("[data-term]").forEach((node) => node.remove())
    expect(intro.textContent).toBe(REVIEW_INTRO_TEXT)
    expect(q("g1e-review-intro")?.querySelectorAll('[data-term="pattern"]')).toHaveLength(1)
    expect(q("g1e-review-card-right-answer-heading")?.querySelectorAll('[data-term="answer_inventory"]')).toHaveLength(1)
  })
})

describe("GenerateStep: a run stopped before it generated anything (AC-WI-UX2-11.37; review P2-3)", () => {
  it("wi_ux2_11_37 the stopped banner links the job run even with nothing kept, and says nothing was kept", async () => {
    api.getGenieOneEvalLatestGenerateRun.mockResolvedValue({ built: true, data: run("failed", {
      benchmark_version: null, error: "phrase: endpoint_unavailable TimeoutError",
      progress: { schema_version: 1, planned: 10, generated: 0, ready: 0, set_aside: 0, seconds_left: null, stop_reason: null, updated_at: "2026-11-15T10:01:00Z" },
    }) })
    await render(<GenerateStep {...handlers()} />)
    expect(q("g1e-generate-band")?.dataset.state).toBe("stopped")
    expect((q("g1e-generate-band-job-run") as HTMLAnchorElement | null)?.getAttribute("href")).toBe(JOB_RUN_URL)
    expect(q("g1e-generate-band-kept")).toBeNull()
    expect(q("g1e-generate-band-retry")).not.toBeNull()
  })
})

