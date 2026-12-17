// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { UPSTREAM_TITLE } from "@/lib/genie-one-eval"
import {
  NOTHING_TO_REVIEW_TEXT,
  NO_BENCHMARK_TO_REVIEW_TEXT,
  NOT_REVIEWED_TEXT,
  WAITING_NOT_REVIEWED_TEXT,
  PATTERNS_LOAD_ERROR_TEXT,
  REVIEW_NOT_BUILT_TEXT,
  UNREADABLE_PATTERN_TEXT,
  moreReviewPatternsText,
} from "@/lib/genie-one-eval-review"
import { CORROBORATED_CARD, PATTERN_CARD_EXAMPLE, SCOPE_ID, patternDecision, patternList } from "../fixtures-m3"
import { apiError, click, clickEl, deferred, q, qa, render, setUp, tearDown, text } from "../scope/test-dom"

const api = vi.hoisted(() => ({ listGenieOneEvalScopePatterns: vi.fn(), decideGenieOneEvalPattern: vi.fn() }))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { primaries } from "../v2/quality-rules"
import { NOTHING_READY_TEXT, ReviewByPattern } from "./ReviewByPattern"

// api 1.63: a card the backend sends to Needs your approval (Inferred), and the cards of the Ready section.
const NEEDS = { ...CORROBORATED_CARD, section: "needs_approval" as const, approval_reasons: ["inferred"] }
const NEEDS_EXAMPLE = { ...PATTERN_CARD_EXAMPLE, section: "needs_approval" as const, approval_reasons: ["inferred"] }
const props = () => ({ scopeId: SCOPE_ID, onSkip: vi.fn(), onContinue: vi.fn(), onBack: vi.fn(), onForbidden: vi.fn() })
const ids = () => qa("g1e-review-card").map((card) => card.dataset.patternId)

beforeEach(() => {
  // A failed acknowledgement must not leave a queued reload for the next scope.
  api.listGenieOneEvalScopePatterns.mockReset()
  api.decideGenieOneEvalPattern.mockReset()
  setUp()
})
afterEach(async () => {
  await tearDown()
})

describe("Version-specific member review", () => {
  const mixed = { ...NEEDS, item_count: 6, waiting_count: 2, approval_blocked: false }

  it("counts only waiting members and reconciles a partly hidden group after approval", async () => {
    const version = (card: typeof mixed) => ({ built: true, data: { ...patternList([card]), benchmark_version: 7 } })
    api.listGenieOneEvalScopePatterns.mockResolvedValueOnce(version(mixed))
      .mockResolvedValueOnce(version({ ...mixed, waiting_count: 1, approval_blocked: true }))
    api.decideGenieOneEvalPattern.mockResolvedValue({
      built: true, data: patternDecision({ pattern_id: mixed.pattern_id, decision: "approve", reason: null }),
    })
    const onSections = vi.fn()
    await render(<ReviewByPattern {...props()} onSections={onSections} expectedCount={6} />)
    expect(text("g1e-review-continue")).toBe("Continue with 4 ready")
    expect(text("g1e-review-approval-heading")).toContain("2 questions")
    expect(text("g1e-review-skip-note")).toMatch(/^2 questions/)
    expect(text("g1e-review-card-decision")).toContain("4 ready")
    expect(text("g1e-review-card-approve")).not.toContain("6 questions")
    await click("g1e-review-card-approve")
    expect(api.decideGenieOneEvalPattern).toHaveBeenCalledWith(SCOPE_ID, mixed.pattern_id, {
      decision: "approve", reason: null, benchmark_version: 7,
    })
    expect(api.listGenieOneEvalScopePatterns).toHaveBeenCalledTimes(2)
    expect(text("g1e-review-continue")).toBe("Continue with 5 ready")
    expect(onSections).toHaveBeenLastCalledWith(expect.objectContaining({ ready: 5, needsApproval: 1 }))
    expect(text("g1e-review-card-blocked")).toMatch(/no reviewable example/i)
    expect(q("g1e-review-card-approve")?.hasAttribute("disabled")).toBe(true)
    await click("g1e-review-card-approve")
    expect(api.decideGenieOneEvalPattern).toHaveBeenCalledTimes(1)
  })

  it.each([-1, 7, 0, 1.5, null, "2"])("refuses an inconsistent waiting count: %s", async (waiting_count) => {
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: { ...patternList(), patterns: [{ ...mixed, waiting_count }] } })
    await render(<ReviewByPattern {...props()} />)
    expect(q("g1e-review-continue")).toBeNull()
    expect(q("g1e-review-card-approve")).toBeNull()
    expect(text("g1e-review-card-unreadable")).toContain("unavailable")
  })

  it("requires a fresh read when the server refuses a stale approval", async () => {
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: patternList([mixed]) })
    api.decideGenieOneEvalPattern.mockRejectedValue(apiError(409))
    await render(<ReviewByPattern {...props()} />)
    await click("g1e-review-card-approve")
    expect(text("g1e-review-card-failed")).toMatch(/reload/i)
    expect(q("g1e-review-card-approve")?.hasAttribute("disabled")).toBe(true)
    expect(q("g1e-review-card-reload")).not.toBeNull()
  })
})

// Lane M24h (3 L3-24): one rule: a pattern waiting for approval is left out of every run until approved. The
// step says so in its heading, on each waiting card and beside Skip review, never "auto-qualified" for a waiting one.
describe("M24h the review step says that waiting questions stay out of every run", () => {
  it("M24h with 6 questions waiting, the heading, the card and Skip say runs leave them out", async () => {
    const waiting = { ...CORROBORATED_CARD, section: "needs_approval" as const, approval_reasons: ["inferred"] }
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: patternList([PATTERN_CARD_EXAMPLE, waiting]) })
    await render(<ReviewByPattern {...props()} benchmarkVersion={1} />)
    expect(text("g1e-review-heading")).toMatch(/^Review: 1 pattern waits for your approval/)
    expect(text("g1e-review-skip-note")).toBe("6 questions waiting for approval won’t be asked.")
    expect(document.body.textContent).not.toMatch(/Skipping leaves every question auto-qualified/)
    const waitingCard = qa("g1e-review-card").find((c) => c.dataset.patternId === waiting.pattern_id)!
    expect(q("g1e-review-card-decision", waitingCard)!.textContent).toBe(WAITING_NOT_REVIEWED_TEXT)
  })

  it("M24h with nothing waiting, review stays optional and Skip changes nothing", async () => {
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: patternList() })
    await render(<ReviewByPattern {...props()} benchmarkVersion={1} />)
    expect(text("g1e-review-heading")).toMatch(/^Review \(optional\)/)
    expect(text("g1e-review-skip-note")).toBe("You’ll confirm before running.")
  })
})

describe("ReviewByPattern (WI-M3G-17.1, ux-spec Step 4)", () => {
  it("wi_m3g_17 one card per pattern, in the Ready section, with Skip review and Continue with the Ready count", async () => {
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: patternList() })
    const p = props()
    await render(<ReviewByPattern {...p} benchmarkVersion={1} />)
    expect(api.listGenieOneEvalScopePatterns).toHaveBeenCalledWith(SCOPE_ID, 1)
    expect(text("g1e-review-ready-heading")).toBe("Ready to run · 9 questions")
    expect(ids()).toEqual([PATTERN_CARD_EXAMPLE.pattern_id, CORROBORATED_CARD.pattern_id])
    expect(qa("g1e-review-card-decision").map((el) => el.textContent)).toEqual([NOT_REVIEWED_TEXT, NOT_REVIEWED_TEXT])
    await click("g1e-review-skip")
    expect(p.onSkip).toHaveBeenCalledOnce()
    expect(api.decideGenieOneEvalPattern).not.toHaveBeenCalled()
    await click("g1e-review-continue")
    expect(p.onContinue).toHaveBeenCalledOnce()
    await click("g1e-review-back")
    expect(p.onBack).toHaveBeenCalledOnce()
  })

  it("wi_ux2_11_36 the Ready patterns past the first two sit under one disclosure, collapsed by default", async () => {
    const certified = (n: number) => ({ ...PATTERN_CARD_EXAMPLE, pattern_id: `revenue.net_revenue_${n}:lookup` })
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: patternList([certified(1), CORROBORATED_CARD, certified(2)]) })
    await render(<ReviewByPattern {...props()} />)
    const toggle = q("g1e-review-more-toggle")!
    expect(toggle.textContent).toBe(moreReviewPatternsText(1, 3))
    expect(toggle.getAttribute("aria-expanded")).toBe("false")
    expect(ids()).toEqual([certified(1).pattern_id, CORROBORATED_CARD.pattern_id])
    await click("g1e-review-more-toggle")
    expect(toggle.getAttribute("aria-expanded")).toBe("true")
    expect(ids()).toEqual([certified(1).pattern_id, CORROBORATED_CARD.pattern_id, certified(2).pattern_id])
    await click("g1e-review-more-toggle")
    expect(ids()).toEqual([certified(1).pattern_id, CORROBORATED_CARD.pattern_id])
  })

  it("wi_ux2_11_36 one Ready pattern has no fold", async () => {
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: patternList([PATTERN_CARD_EXAMPLE]) })
    await render(<ReviewByPattern {...props()} />)
    expect(q("g1e-review-more-toggle")).toBeNull()
    expect(ids()).toEqual([PATTERN_CARD_EXAMPLE.pattern_id])
  })

  it("wi_ux2_10 one filled button: Continue with the Ready count, and a Ready card has no Approve or Reject", async () => {
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: patternList() })
    await render(<ReviewByPattern {...props()} benchmarkVersion={1} />)
    expect(primaries(document.body)).toEqual(["Continue with 9 ready"])
    expect(qa("g1e-review-card-reject")).toHaveLength(0)
    expect(qa("g1e-review-card-approve")).toHaveLength(0)
  })

  it("wi_m3g_17 loading shows a skeleton, and Skip review is already there", async () => {
    api.listGenieOneEvalScopePatterns.mockReturnValue(new Promise(() => {}))
    await render(<ReviewByPattern {...props()} />)
    expect(api.listGenieOneEvalScopePatterns).toHaveBeenCalledWith(SCOPE_ID, undefined)
    expect(q("g1e-review")!.dataset.state).toBe("loading")
    expect(text("g1e-review-skip")).toBe("Skip review")
    expect(q("g1e-review-continue")).toBeNull()
  })

  it("wi_m3g_17 each load failure has its own state, never upstream text, and Skip review stays", async () => {
    const cases: [unknown, () => void][] = [
      [apiError(404, null, "no such secret"), () => expect(text("g1e-review-not-found")).toBe(NO_BENCHMARK_TO_REVIEW_TEXT)],
      [apiError(502, { detail: "Listing the patterns failed: RuntimeError" }, "upstream secret detail"), () => {
        expect(q("g1e-review-upstream")!.textContent).toContain(UPSTREAM_TITLE)
        expect(text("g1e-review-upstream-detail")).toBe(PATTERNS_LOAD_ERROR_TEXT)
      }],
      [apiError(500, null, "boom secret"), () => expect(q("g1e-review-error")!.textContent).toContain(PATTERNS_LOAD_ERROR_TEXT)],
      [new TypeError("network secret"), () => expect(q("g1e-review-error")).not.toBeNull()],
    ]
    for (const [error, check] of cases) {
      api.listGenieOneEvalScopePatterns.mockRejectedValueOnce(error)
      await render(<ReviewByPattern {...props()} />)
      check()
      expect(document.body.textContent).not.toMatch(/secret|RuntimeError/)
      expect(text("g1e-review-skip")).toBe("Skip review")
      expect(q("g1e-review-continue")).toBeNull()
      await tearDown(); setUp()
    }
  })

  it("wi_m3g_17 a 403 goes to the shared no-access state, and a 501 says review isn't built", async () => {
    api.listGenieOneEvalScopePatterns.mockRejectedValueOnce(apiError(403))
    const p = props()
    await render(<ReviewByPattern {...p} />)
    expect(p.onForbidden).toHaveBeenCalledOnce()
    expect(q("g1e-review")!.dataset.state).toBe("forbidden")
    await tearDown(); setUp()
    api.listGenieOneEvalScopePatterns.mockResolvedValueOnce({ built: false })
    await render(<ReviewByPattern {...props()} />)
    expect(text("g1e-review-not-built")).toBe(REVIEW_NOT_BUILT_TEXT)
    expect(text("g1e-review-skip")).toBe("Skip review")
  })

  it("wi_m3g_17 Try again reads the patterns again", async () => {
    api.listGenieOneEvalScopePatterns.mockRejectedValueOnce(apiError(500)).mockResolvedValueOnce({ built: true, data: patternList() })
    await render(<ReviewByPattern {...props()} />)
    await click("g1e-review-retry")
    expect(qa("g1e-review-card")).toHaveLength(2)
    expect(api.listGenieOneEvalScopePatterns).toHaveBeenCalledTimes(2)
  })

  it("wi_m3g_17 no patterns is the empty state; pre-walk 4.8: no Continue with 0, and Skip review stays", async () => {
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: patternList([]) })
    await render(<ReviewByPattern {...props()} />)
    expect(text("g1e-review-empty")).toBe(NOTHING_TO_REVIEW_TEXT)
    expect(q("g1e-review-continue")).toBeNull()
    expect(text("g1e-review-nothing-ready")).toBe(NOTHING_READY_TEXT)
    expect(q("g1e-review-skip")).not.toBeNull()
  })

  it.each([
    ["another scope", { ...patternList(), scope_id: "other" }, undefined],
    ["another version", patternList(undefined, 2), 1],
    ["a pattern twice", patternList([PATTERN_CARD_EXAMPLE, { ...PATTERN_CARD_EXAMPLE, question: "Another?" }]), undefined],
    ["no list", { scope_id: SCOPE_ID, benchmark_version: 1 }, undefined],
  ])("wi_m3g_17 a reply for %s is refused whole", async (_label, data, version) => {
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data })
    await render(<ReviewByPattern {...props()} benchmarkVersion={version} />)
    expect(qa("g1e-review-card")).toHaveLength(0)
    expect(q("g1e-review-error")?.textContent).toContain(PATTERNS_LOAD_ERROR_TEXT)
  })

  it("wi_m3g_17 a malformed card reads as unreadable and can't be decided", async () => {
    api.listGenieOneEvalScopePatterns.mockResolvedValue({
      built: true,
      data: patternList([
        { ...PATTERN_CARD_EXAMPLE, item_count: 0 },
        { ...CORROBORATED_CARD, decision: patternDecision({ pattern_id: PATTERN_CARD_EXAMPLE.pattern_id }) },
        null,
        PATTERN_CARD_EXAMPLE.pattern_id,
        { ...NEEDS, pattern_id: "orders.refunds:lookup" },
      ]),
    })
    await render(<ReviewByPattern {...props()} />)
    expect(ids()).toEqual(["orders.refunds:lookup"])
    expect(text("g1e-review-card-unreadable")).toBe("Couldn't read 4 patterns. Ready count unavailable.")
    expect(q("g1e-review-continue")).toBeNull()
    expect(q("g1e-review-skip-note")).toBeNull()
    expect(qa("g1e-review-card-approve")).toHaveLength(1)
    expect(q("g1e-review-card-approve")?.hasAttribute("disabled")).toBe(true)
    expect(q("g1e-review-card-reject")?.hasAttribute("disabled")).toBe(true)
    expect(q("g1e-review-skip")?.hasAttribute("disabled")).toBe(true)
    expect(text("g1e-review-approval-heading")).toBe("Needs your approval · 6 questions")
  })

  it("never presents a subtotal as the ready count when one response is unreadable", async () => {
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: patternList([PATTERN_CARD_EXAMPLE, null]) })
    const onSections = vi.fn()
    await render(<ReviewByPattern {...props()} onSections={onSections} />)
    expect(text("g1e-review-card-unreadable")).toContain(UNREADABLE_PATTERN_TEXT)
    expect(onSections).toHaveBeenLastCalledWith(null)
    expect(q("g1e-review-continue")).toBeNull()
  })

  it("labels withheld examples, never using a missing preview to infer that no ground truth exists", async () => {
    const visible = { ...NEEDS, key_preview: null, restatement: "", expected_inventory: [] }
    api.listGenieOneEvalScopePatterns.mockResolvedValue({
      built: true, data: { ...patternList([visible]), viewer_is_owner: false },
    })
    await render(<ReviewByPattern {...props()} />)
    expect(text("g1e-review-card-expected")).toContain("Hidden")
    expect(q("g1e-review-card-approve")?.hasAttribute("disabled")).toBe(true)
    expect(q("g1e-review-card-means")).toBeNull()
    await click("g1e-review-card-toggle")
    expect(q("g1e-review-card-key")).toBeNull()
    expect(q("g1e-review-card-sql-toggle")).toBeNull()
  })

  it.each([false, null, "false"])("refuses a contradictory or invalid preview visibility flag: %s", async (viewer_is_owner) => {
    api.listGenieOneEvalScopePatterns.mockResolvedValue({
      built: true, data: { ...patternList([NEEDS_EXAMPLE]), viewer_is_owner },
    })
    await render(<ReviewByPattern {...props()} />)
    expect(q("g1e-review-error")).not.toBeNull()
    expect(q("g1e-review-card")).toBeNull()
  })

  it("wi_m3g_17 an unconfirmed decision's Reload reads the stored decisions again", async () => {
    api.listGenieOneEvalScopePatterns
      .mockResolvedValueOnce({ built: true, data: patternList([NEEDS_EXAMPLE]) })
      .mockResolvedValueOnce({ built: true, data: patternList([{ ...NEEDS_EXAMPLE, decision: patternDecision({ decision: "approve", reason: null }) }]) })
    api.decideGenieOneEvalPattern.mockResolvedValue({ built: true, data: patternDecision({ decision: "reject", reason: null }) })
    await render(<ReviewByPattern {...props()} />)
    await click("g1e-review-card-approve")
    expect(q("g1e-review-card-reload")).not.toBeNull()
    await click("g1e-review-card-reload")
    expect(api.listGenieOneEvalScopePatterns).toHaveBeenCalledTimes(2)
    expect(text("g1e-review-card-decision")).toMatch(/^Approved by <user> · /)
    expect(q("g1e-review-card-failed")).toBeNull()
  })

  it("wi_m3g_17 a stale reply for another scope never replaces the newer one", async () => {
    const first = deferred<unknown>()
    const second = deferred<unknown>()
    api.listGenieOneEvalScopePatterns.mockReturnValueOnce(first.promise).mockReturnValueOnce(second.promise)
    const p = props()
    await render(<ReviewByPattern {...p} scopeId="ops" />)
    await render(<ReviewByPattern {...p} />)
    second.resolve({ built: true, data: patternList([CORROBORATED_CARD]) })
    await render(<ReviewByPattern {...p} />)
    first.resolve({ built: true, data: { ...patternList([{ ...CORROBORATED_CARD, pattern_id: "stale.card:aggregation" }]), scope_id: "ops" } })
    await render(<ReviewByPattern {...p} />)
    expect(ids()).toEqual([CORROBORATED_CARD.pattern_id])
  })

  it("wi_m3g_17 deciding one card leaves the others as stored", async () => {
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: patternList([NEEDS, NEEDS_EXAMPLE]) })
    api.decideGenieOneEvalPattern.mockResolvedValue({
      built: true, data: patternDecision({ pattern_id: CORROBORATED_CARD.pattern_id, decision: "approve", reason: null }),
    })
    await render(<ReviewByPattern {...props()} />)
    const [first] = qa("g1e-review-card")
    await clickEl(q("g1e-review-card-approve", first)!)
    expect(api.decideGenieOneEvalPattern).toHaveBeenCalledWith(SCOPE_ID, CORROBORATED_CARD.pattern_id,
      { decision: "approve", reason: null, benchmark_version: 1 })
    // Pre-walk 4.1: the approved card moves to Ready; the other stays as stored.
    const cardOf = (id: string) => qa("g1e-review-card").find((c) => c.dataset.patternId === id)!
    expect(q("g1e-review-card-decision", cardOf(CORROBORATED_CARD.pattern_id))!.textContent).toMatch(/^Approved by <user> · /)
    // An undecided card waiting for approval says runs leave it out.
    expect(q("g1e-review-card-decision", cardOf(PATTERN_CARD_EXAMPLE.pattern_id))!.textContent).toBe(WAITING_NOT_REVIEWED_TEXT)
  })
})
