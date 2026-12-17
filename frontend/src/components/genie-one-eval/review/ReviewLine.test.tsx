// @vitest-environment jsdom
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { ApiError } from "@/lib/api"
import { CORROBORATED_CARD, PATTERN_CARD_EXAMPLE, SCOPE_ID, patternDecision, patternList } from "../fixtures-m3"
import { click, q, render, setUp, tearDown, text } from "../scope/test-dom"

const api = vi.hoisted(() => ({ listGenieOneEvalScopePatterns: vi.fn() }))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { ReviewLine } from "./ReviewLine"
import { useReviewPatterns } from "./useReviewPatterns"

const built = <T,>(data: T) => ({ built: true as const, data })
const onForbidden = vi.fn()

function VersionLine({ count = 9, onStartReview = vi.fn() }: { count?: number; onStartReview?: () => void }) {
  const { list } = useReviewPatterns(SCOPE_ID, 1, count, onForbidden)
  return <ReviewLine cards={list?.patterns ?? null} onStartReview={onStartReview} />
}

beforeEach(() => {
  vi.clearAllMocks()
  // api 1.63: the corroborated card is the backend's Needs your approval (Inferred); the governed one is Ready.
  api.listGenieOneEvalScopePatterns.mockResolvedValue(built(patternList([PATTERN_CARD_EXAMPLE, { ...CORROBORATED_CARD, section: "needs_approval", approval_reasons: ["inferred"] }])))
  setUp()
})
afterEach(async () => {
  await tearDown()
})

describe("ReviewLine (F-093; ux-spec Scope: Benchmark)", () => {
  it("wi_m3g_17 reads the current version's patterns once, and Start review opens the review", async () => {
    const onStartReview = vi.fn()
    await render(<VersionLine onStartReview={onStartReview} />)
    expect(api.listGenieOneEvalScopePatterns.mock.calls).toEqual([[SCOPE_ID, 1]])
    // The corroborated card needs approval and is undecided; the governed one is Ready.
    expect(text("g1e-review-start-line")).toBe("Review by pattern · 1 pattern waits for your approval; runs leave its questions out")
    await click("g1e-review-start-button")
    expect(onStartReview).toHaveBeenCalledOnce()
  })

  it("wi_m3g_17 a decided pattern no longer needs a look", async () => {
    const decided = { ...CORROBORATED_CARD, decision: patternDecision({ pattern_id: CORROBORATED_CARD.pattern_id, decision: "approve" }) }
    api.listGenieOneEvalScopePatterns.mockResolvedValue(built(patternList([PATTERN_CARD_EXAMPLE, decided])))
    await render(<VersionLine />)
    expect(text("g1e-review-start-line")).toBe("Review by pattern (optional) · nothing waits for approval")
  })

  it("reports only the questions held back in a mixed pattern", async () => {
    api.listGenieOneEvalScopePatterns.mockResolvedValue(built(patternList([PATTERN_CARD_EXAMPLE, {
      ...CORROBORATED_CARD, section: "needs_approval", waiting_count: 2, approval_blocked: true,
    }])))
    await render(<VersionLine />)
    expect(text("g1e-review-start-line")).toBe("Review by pattern · 7 ready · 2 questions waiting for approval")
  })

  it.each([
    ["no benchmark yet (404)", () => api.listGenieOneEvalScopePatterns.mockRejectedValue(new ApiError("Not Found", 404))],
    ["not built", () => api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: false, detail: "Not built yet" })],
    ["a failed read", () => api.listGenieOneEvalScopePatterns.mockRejectedValue(new ApiError("<b>boom</b>", 502))],
    ["a list for another scope", () => api.listGenieOneEvalScopePatterns.mockResolvedValue(built({ ...patternList(), scope_id: "other" }))],
    ["a version with no patterns", () => api.listGenieOneEvalScopePatterns.mockResolvedValue(built(patternList([])))],
    ["only unreadable cards", () => api.listGenieOneEvalScopePatterns.mockResolvedValue(built(patternList([{ pattern_id: "x" }])))],
    ["an unreadable sibling with a plausible count", () => api.listGenieOneEvalScopePatterns.mockResolvedValue(built(patternList([
      PATTERN_CARD_EXAMPLE, { ...CORROBORATED_CARD, question: "" },
    ])))],
  ])("wi_m3g_17 %s shows no review line, never 'nothing needs a look'", async (_name, arrange) => {
    arrange()
    await render(<VersionLine count={_name === "a version with no patterns" ? 0 : 9} />)
    expect(q("g1e-review-start")).toBeNull()
    expect(document.body.textContent).not.toContain("nothing needs a look")
    expect(document.body.textContent).not.toContain("boom")
  })
})
