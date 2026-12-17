// @vitest-environment jsdom
/**
 * Pre-walk review section 4: a decision moves its card without a reload, the review names the
 * version it shows, and Continue is never "Continue with 0". Synthetic data only.
 */
import { act } from "react"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { ReviewSections } from "@/lib/genie-one-eval-review"
import { CORROBORATED_CARD, PATTERN_CARD_EXAMPLE, SCOPE_ID, patternDecision } from "../fixtures-m3"
import { click, clickEl, deferred, q, qa, render, setUp, tearDown, text } from "../scope/test-dom"

const api = vi.hoisted(() => ({ listGenieOneEvalScopePatterns: vi.fn(), decideGenieOneEvalPattern: vi.fn() }))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { NOTHING_READY_TEXT, ReviewByPattern } from "./ReviewByPattern"

const READY = { ...PATTERN_CARD_EXAMPLE, section: "ready", approval_reasons: [], item_count: 3 }
const NEEDS = { ...CORROBORATED_CARD, pattern_id: "orders.order_count:top_n", section: "needs_approval", approval_reasons: ["inferred"], item_count: 6 }
const list = (patterns: unknown[], version = 4) => ({ scope_id: SCOPE_ID, benchmark_version: version, patterns, set_aside: [] })
const props = () => ({ scopeId: SCOPE_ID, onSkip: vi.fn(), onContinue: vi.fn(), onBack: vi.fn(), onForbidden: vi.fn() })
const idsIn = (testId: string) => qa("g1e-review-card", q(testId) ?? document.createElement("div")).map((c) => c.dataset.patternId)

beforeEach(() => {
  vi.clearAllMocks()
  setUp()
})
afterEach(async () => {
  await tearDown()
})

describe("4.1 and 4.2: a decision moves its card, and the counts follow, without a reload", () => {
  it("puts exceptions first, announces the saved group and moves focus to the next decision then the summary", async () => {
    const second = { ...NEEDS, pattern_id: "orders.net_sales:comparison", question: "How much did we sell?" }
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: list([READY, NEEDS, second]) })
    api.decideGenieOneEvalPattern.mockImplementation((_scope, id) => Promise.resolve({
      built: true, data: patternDecision({ pattern_id: id, decision: "approve", reason: null }),
    }))
    await render(<ReviewByPattern {...props()} />)
    expect(qa("g1e-review-card")[0].dataset.patternId).toBe(NEEDS.pattern_id)
    expect(text("g1e-review-card-approve")).toMatch(/Approve.*6 questions/)
    const status = q("g1e-review-saved")!
    expect(status.getAttribute("role")).toBe("status")
    await click("g1e-review-card-approve")
    expect(status.isConnected).toBe(true)
    expect(status.textContent).toMatch(/Approved.*6 questions/)
    expect(document.activeElement?.closest("article")?.dataset.patternId).toBe(second.pattern_id)
    await click("g1e-review-card-approve")
    expect(document.activeElement).toBe(q("g1e-review-heading"))
    expect(text("g1e-review-continue")).toBe("Continue with 15 ready")
  })

  it("waits for confirmation before leaving, even if the reviewer double clicks", async () => {
    const saving = deferred<unknown>()
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: list([NEEDS, READY]) })
    api.decideGenieOneEvalPattern.mockReturnValue(saving.promise)
    const p = props()
    await render(<ReviewByPattern {...p} />)
    const approve = q("g1e-review-card-approve")!
    await act(async () => { approve.click(); approve.click() })
    expect(api.decideGenieOneEvalPattern).toHaveBeenCalledTimes(1)
    expect(approve.getAttribute("aria-busy")).toBe("true")
    expect(text("g1e-review-saved")).not.toMatch(/Approved/)
    await click("g1e-review-continue")
    expect(p.onContinue).not.toHaveBeenCalled()
    await act(async () => saving.resolve({ built: true, data: patternDecision({ pattern_id: "wrong:lookup" }) }))
    expect(q("g1e-review-card-reload")).not.toBeNull()
    expect(text("g1e-review-saved")).not.toMatch(/Approved/)
    await click("g1e-review-continue")
    expect(p.onContinue).not.toHaveBeenCalled()
  })

  it("states the irreversible scope of rejection before confirming, with a safe way back", async () => {
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: list([NEEDS]) })
    await render(<ReviewByPattern {...props()} />)
    await click("g1e-review-card-reject")
    expect(text("g1e-review-card-reject-form")).toMatch(/6 questions.*can.t undo/i)
    expect(q("g1e-review-card-approve")?.hasAttribute("disabled")).toBe(true)
    await click("g1e-review-card-reject-cancel")
    expect(api.decideGenieOneEvalPattern).not.toHaveBeenCalled()
    expect(document.activeElement).toBe(q("g1e-review-card-reject"))
  })

  it("an approved card leaves Needs your approval for Ready, and Continue counts it", async () => {
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: list([READY, NEEDS]) })
    api.decideGenieOneEvalPattern.mockResolvedValue({ built: true, data: patternDecision({ pattern_id: NEEDS.pattern_id, decision: "approve", reason: null }) })
    const sections: ReviewSections[] = []
    await render(<ReviewByPattern {...props()} onSections={(s) => { if (s) sections.push(s) }} />)
    expect(text("g1e-review-continue")).toBe("Continue with 3 ready")
    await clickEl(q("g1e-review-card-approve", q("g1e-review-approval")!)!)
    expect(api.listGenieOneEvalScopePatterns).toHaveBeenCalledTimes(1)  // no reload
    expect(q("g1e-review-approval")).toBeNull()
    expect(idsIn("g1e-review-ready")).toEqual([READY.pattern_id, NEEDS.pattern_id])
    expect(text("g1e-review-ready-heading")).toBe("Ready to run · 9 questions")
    expect(text("g1e-review-continue")).toBe("Continue with 9 ready")
    expect(sections.at(-1)).toMatchObject({ ready: 9, needsApproval: 0 })
  })

  it("a rejected card leaves Needs your approval for Rejected by you, with no Approve left to press", async () => {
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: list([READY, NEEDS]) })
    api.decideGenieOneEvalPattern.mockResolvedValue({ built: true, data: patternDecision({ pattern_id: NEEDS.pattern_id, decision: "reject", reason: null }) })
    const sections: ReviewSections[] = []
    await render(<ReviewByPattern {...props()} onSections={(s) => { if (s) sections.push(s) }} />)
    await click("g1e-review-card-reject")
    await click("g1e-review-card-reject-confirm")
    expect(api.listGenieOneEvalScopePatterns).toHaveBeenCalledTimes(1)
    expect(q("g1e-review-approval")).toBeNull()
    expect(qa("g1e-review-rejected-item")).toHaveLength(1)
    expect(qa("g1e-review-card-approve")).toHaveLength(0)
    expect(text("g1e-review-continue")).toBe("Continue with 3 ready")
    expect(sections.at(-1)).toMatchObject({ ready: 3, needsApproval: 0, rejected: 6 })
  })
})

describe("4.7 and 4.8", () => {
  it("4.7 the review names the version it shows", async () => {
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: list([READY], 4) })
    await render(<ReviewByPattern {...props()} />)
    expect(text("g1e-review-version")).toBe("Version 4")
  })

  it("4.8 with nothing Ready there's no Continue with 0: it says nothing is ready, and Skip review stays", async () => {
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: list([NEEDS]) })
    const p = props()
    await render(<ReviewByPattern {...p} />)
    expect(q("g1e-review-continue")).toBeNull()
    expect((q("g1e-review-continue-none") as HTMLButtonElement).disabled).toBe(true)
    expect(text("g1e-review-nothing-ready")).toBe(NOTHING_READY_TEXT)
    expect(q("g1e-review-skip")).not.toBeNull()
  })
})
