// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { CORROBORATED_CARD, PATTERN_CARD_EXAMPLE, patternDecision } from "../fixtures-m3"
import { click, render, setUp, tearDown, text } from "../scope/test-dom"
import { ReviewStart } from "./ReviewStart"

beforeEach(() => {
  setUp()
})
afterEach(async () => {
  await tearDown()
})

describe("ReviewStart (ux-spec Scope: Benchmark)", () => {
  it("wi_m3g_17 the line counts the undecided patterns the backend sends to approval, and starts review", async () => {
    const onStartReview = vi.fn()
    // Not scored is Ready (no Inferred reason, no flagged check): the backend's section, not the key's word, counts.
    const draft = { ...CORROBORATED_CARD, pattern_id: "orders.refunds:lookup", key_strength: "draft" as const }
    const needs = { ...CORROBORATED_CARD, section: "needs_approval" as const, approval_reasons: ["inferred"] }
    const decided = { ...CORROBORATED_CARD, pattern_id: "orders.margin:top_n", decision: patternDecision({ pattern_id: "orders.margin:top_n" }) }
    await render(<ReviewStart cards={[PATTERN_CARD_EXAMPLE, needs, draft, decided]} onStartReview={onStartReview} />)
    expect(text("g1e-review-start-line")).toBe("Review by pattern · 1 pattern waits for your approval; runs leave its questions out")
    expect(text("g1e-review-start-button")).toBe("Start review")
    await click("g1e-review-start-button")
    expect(onStartReview).toHaveBeenCalledOnce()
  })

  it("wi_m3g_17 with nothing to look at, review stays open", async () => {
    await render(<ReviewStart cards={[PATTERN_CARD_EXAMPLE]} onStartReview={vi.fn()} />)
    expect(text("g1e-review-start-line")).toBe("Review by pattern (optional) · nothing waits for approval")
    expect(text("g1e-review-start-button")).toBe("Start review")
  })
})
