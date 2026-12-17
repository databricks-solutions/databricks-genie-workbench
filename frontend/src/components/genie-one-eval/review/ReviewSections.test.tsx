// @vitest-environment jsdom
// api 1.63: three sections, the card's words, the filters, and Continue with N.
import { act } from "react"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { setAsideReasonText } from "../plan/plan-view"
import { CORROBORATED_CARD, PATTERN_CARD_EXAMPLE, SCOPE_ID, patternDecision } from "../fixtures-m3"
import { click, q, qa, render, setUp, tearDown, text } from "../scope/test-dom"

const api = vi.hoisted(() => ({ listGenieOneEvalScopePatterns: vi.fn(), decideGenieOneEvalPattern: vi.fn() }))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { ReviewByPattern } from "./ReviewByPattern"

const PASS = ["deterministic", "non_empty", "row_cap", "literal_values", "round_trip", "degenerate_key", "quality", "duplicate", "leaks_context"]
  .map((check) => ({ check, outcome: "pass", reason: null }))
// Ready: one asset, every check passed (Defined in the fixture).
const READY = { ...PATTERN_CARD_EXAMPLE, section: "ready", approval_reasons: [], checks: PASS, domains: ["finance"], cross_asset: false }
// Needs your approval: Inferred, two assets' worth of the shape the mock shows.
const NEEDS = {
  ...CORROBORATED_CARD, pattern_id: "orders.order_count:top_n", section: "needs_approval", approval_reasons: ["inferred"],
  checks: PASS, domains: [], cross_asset: false,
}
// Ready and cross-asset: two domains, three objects.
const CROSS = {
  ...PATTERN_CARD_EXAMPLE, pattern_id: "regions.revenue_shipments:comparison", section: "ready", approval_reasons: [],
  expected_path: [{ kind: "metric_view", ref: "main.demo.mv_revenue" }, { kind: "table", ref: "main.demo.fct_shipments" }, { kind: "table", ref: "main.demo.dim_region" }],
  checks: PASS, domains: ["finance", "supply"], cross_asset: true, item_count: 2,
}
// Rejected by the caller: listed under Rejected by you, never Ready.
const REJECTED = {
  ...PATTERN_CARD_EXAMPLE, pattern_id: "regions.group:lookup", section: "ready", approval_reasons: [],
  decision: patternDecision({ pattern_id: "regions.group:lookup", decision: "reject", reason: "Not ours" }), item_count: 1,
}
const SET_ASIDE = [{ item_id: "g-0000000000000003", question: "Top 5 regions by revenue in Q3?", reason: "round_trip:key_not_reproduced", assets: [{ kind: "metric_view" as const, ref: "main.demo.mv_revenue" }], cross_asset: false }]

const list = (patterns: unknown[], set_aside: unknown[] = SET_ASIDE) => ({ scope_id: SCOPE_ID, benchmark_version: 1, patterns, set_aside })
const props = () => ({ scopeId: SCOPE_ID, onSkip: vi.fn(), onContinue: vi.fn(), onBack: vi.fn(), onForbidden: vi.fn() })
const ids = () => qa("g1e-review-card").map((card) => card.dataset.patternId)

beforeEach(() => {
  vi.clearAllMocks()
  setUp()
})
afterEach(async () => {
  await tearDown()
})

describe("ReviewByPattern sections (api 1.63, the approved review mock)", () => {
  it("three sections in order, each with its questions count; the approval card has Approve and Reject", async () => {
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: list([READY, NEEDS, REJECTED]) })
    await render(<ReviewByPattern {...props()} benchmarkVersion={1} />)
    expect(text("g1e-review-ready-heading")).toBe("Ready to run · 3 questions")
    expect(text("g1e-review-approval-heading")).toBe("Needs your approval · 6 questions")
    expect(text("g1e-review-set-aside-heading")).toBe("Set aside · 1 question listed · 1 rejected")
    expect(ids()).toEqual([NEEDS.pattern_id, READY.pattern_id])
    expect((q("g1e-review-ready") as HTMLDetailsElement).open).toBe(false)
    expect((q("g1e-review-set-aside") as HTMLDetailsElement).open).toBe(false)
    expect(qa("g1e-review-card-approve").map((el) => el.closest("[data-pattern-id]")?.getAttribute("data-pattern-id"))).toEqual([NEEDS.pattern_id])
    expect(qa("g1e-review-card-reject")).toHaveLength(1)
  })

  it("a card the backend keeps Ready is never offered Approve, even when it has reasons", async () => {
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: list([{ ...NEEDS, section: "ready", decision: patternDecision({ pattern_id: NEEDS.pattern_id, decision: "approve", reason: null }) }]) })
    await render(<ReviewByPattern {...props()} />)
    expect(qa("g1e-review-card-approve")).toHaveLength(0)
    expect(q("g1e-review-approval-heading")).toBeNull()
  })

  it("Continue reads Continue with the Ready count, and the approval questions are not in it", async () => {
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: list([READY, NEEDS, REJECTED]) })
    await render(<ReviewByPattern {...props()} />)
    expect(text("g1e-review-continue")).toBe("Continue with 3 ready")
  })

  it("a long queue mounts a short batch without losing questions, filtering, or full counts", async () => {
    const many = Array.from({ length: 37 }, (_, i) => ({ ...NEEDS, pattern_id: `orders.metric_${i}:top_n` }))
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: list([READY, ...many]) })
    await render(<ReviewByPattern {...props()} />)
    expect(qa("g1e-review-card-approve")).toHaveLength(5)
    expect(text("g1e-review-approval-heading")).toContain("222 questions")
    expect(text("g1e-review-continue")).toBe("Continue with 3 ready")
    await click("g1e-review-pending-more")
    expect(qa("g1e-review-card-approve")).toHaveLength(10)
    expect(document.activeElement?.getAttribute("data-pattern-id")).toBe(many[5].pattern_id)
    for (let i = 0; i < 6; i++) await click("g1e-review-pending-more")
    expect(ids()).toEqual([...many.map((card) => card.pattern_id), READY.pattern_id])
    expect(q("g1e-review-pending-more")).toBeNull()
    expect(api.listGenieOneEvalScopePatterns).toHaveBeenCalledTimes(1)
    expect(api.decideGenieOneEvalPattern).not.toHaveBeenCalled()
  })

  it("does not present a readable subset as 'All' or offer to continue on a partial read", async () => {
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: list([READY, { ...NEEDS, item_count: null }]) })
    await render(<ReviewByPattern {...props()} />)
    expect(text("g1e-review-filter-all")).toBe("Readable only · 3")
    expect(q("g1e-review-continue")).toBeNull()
    expect(text("g1e-review-card-unreadable")).toMatch(/Ready count unavailable/)
  })

  it("warns about related patterns before a decision and re-reads both groups after it", async () => {
    const other = { ...NEEDS, pattern_id: `mv_${NEEDS.pattern_id}`, item_count: 2 }
    const decision = patternDecision({ pattern_id: NEEDS.pattern_id, decision: "approve", reason: null })
    const approved = [NEEDS, other].map((item) => ({ ...item, decision, section: "ready" }))
    api.listGenieOneEvalScopePatterns.mockResolvedValueOnce({ built: true, data: list([NEEDS, other]) })
      .mockResolvedValueOnce({ built: true, data: list(approved) })
    api.decideGenieOneEvalPattern.mockResolvedValue({ built: true, data: decision })
    await render(<ReviewByPattern {...props()} benchmarkVersion={1} />)
    expect(text("g1e-review-card-related")).toContain("2 other questions")
    await click("g1e-review-card-approve")
    expect(api.listGenieOneEvalScopePatterns).toHaveBeenCalledTimes(2)
    expect(api.listGenieOneEvalScopePatterns).toHaveBeenLastCalledWith(SCOPE_ID, 1)
    expect(q("g1e-review-approval")).toBeNull()
    expect(text("g1e-review-saved")).toBe("Approved pattern. Matching groups refreshed.")
    expect(text("g1e-review-continue")).toBe("Continue with 8 ready")
  })

  it("the rejected card names no presumed reviewer and has a reason and no Undo (the decision API has none)", async () => {
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: list([READY, REJECTED]) })
    await render(<ReviewByPattern {...props()} />)
    expect(text("g1e-review-rejected-heading")).toBe("Rejected patterns · 1 pattern")
    expect(q("g1e-review-rejected")!.textContent).toContain("Not ours")
    expect(q("g1e-review-rejected")!.textContent).not.toMatch(/undo/i)
  })

  it("a set-aside question shows its reason in the set-aside words, and the assets it reads", async () => {
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: list([READY]) })
    await render(<ReviewByPattern {...props()} />)
    const row = q("g1e-review-set-aside-item")!
    expect(row.textContent).toContain("Top 5 regions by revenue in Q3?")
    expect(q("g1e-review-set-aside-reason", row)!.textContent).toBe(setAsideReasonText("round_trip:key_not_reproduced"))
    expect(q("g1e-review-set-aside-uses", row)!.textContent).toContain("mv_revenue")
  })

  it("api 1.66: a set-aside question over a Genie Agent names it in words, never its ID (the walk of 37a50b622)", async () => {
    const agent = "0123456789abcdef0123456789abcdef"
    const aside = [{ ...SET_ASIDE[0], assets: [{ kind: "genie_agent" as const, ref: agent }] }]
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: list([READY], aside) })
    await render(<ReviewByPattern {...props()} />)
    const uses = q("g1e-review-set-aside-uses")!.textContent!
    expect(uses).not.toContain(agent)
    expect(uses).toMatch(/Genie Agent/i)
  })
})

describe("ReviewByPattern filters (api 1.63)", () => {
  it("All, Single asset and Cross-asset filter the cards; the counts are questions", async () => {
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: list([READY, CROSS, NEEDS]) })
    await render(<ReviewByPattern {...props()} />)
    expect(q("g1e-review-filters")!.hidden).toBe(true)
    await click("g1e-review-filter-toggle")
    expect(q("g1e-review-filters")!.hidden).toBe(false)
    expect(text("g1e-review-filter-all")).toBe("All 11")
    expect(text("g1e-review-filter-single")).toBe("Single asset 9")
    expect(text("g1e-review-filter-cross")).toBe("Cross-asset 2")
    await click("g1e-review-filter-cross")
    expect(ids()).toEqual([CROSS.pattern_id])
    await click("g1e-review-filter-toggle")
    expect(text("g1e-review-filter-toggle")).toContain("Filters active")
    expect(text("g1e-review-hidden")).toMatch(/6 questions waiting.*Clear filters/)
    expect(text("g1e-review-continue")).toBe("Continue with 5 ready")
    await click("g1e-review-filter-toggle")
    await click("g1e-review-filter-single")
    expect(ids()).toEqual([NEEDS.pattern_id, READY.pattern_id])
    await click("g1e-review-filter-all")
    expect(ids()).toEqual([NEEDS.pattern_id, READY.pattern_id, CROSS.pattern_id])
  })

  // NIGHT-1 item 4 (lane-ui3b-notes): the per-asset chips are one dropdown, "Any asset" first, each asset in its chip's words.
  const assetSelect = () => q("g1e-review-asset-filter") as HTMLSelectElement | null
  async function chooseAsset(value: string) {
    await act(async () => {
      assetSelect()!.value = value
      assetSelect()!.dispatchEvent(new Event("change", { bubbles: true }))
    })
  }

  it("NIGHT-1 the asset filter is one dropdown, Any asset first, in place of the chip group", async () => {
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: list([READY, CROSS, NEEDS]) })
    await render(<ReviewByPattern {...props()} />)
    expect(q("g1e-review-asset-filters")).toBeNull()
    expect(assetSelect()?.tagName).toBe("SELECT")
    expect(assetSelect()?.getAttribute("aria-label")).toBe("Filter by asset")
    const options = [...assetSelect()!.options]
    expect(options[0].value).toBe("")
    expect(options[0].textContent).toBe("Any asset")
    expect(assetSelect()!.value).toBe("")
  })

  it("an asset chosen keeps the cards whose path names that asset; Any asset brings them all back", async () => {
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: list([READY, CROSS, NEEDS]) })
    await render(<ReviewByPattern {...props()} />)
    await chooseAsset("main.demo.dim_region")
    expect(ids()).toEqual([CROSS.pattern_id])
    await chooseAsset("")
    expect(ids()).toEqual([NEEDS.pattern_id, READY.pattern_id, CROSS.pattern_id])
    await chooseAsset("main.demo.dim_region")
    await click("g1e-review-filter-all")
    expect(assetSelect()?.value).toBe("")
    expect(q("g1e-review-hidden")).toBeNull()
    expect(ids()).toEqual([NEEDS.pattern_id, READY.pattern_id, CROSS.pattern_id])
  })

  it("walk item 3: a Genie Agent with no name reads 'Genie Agent' on its card chip and its filter option, never twice or its ID", async () => {
    const agent = "0123456789abcdef0123456789abcdef"
    const card = { ...READY, expected_path: [{ kind: "genie_agent" as const, ref: agent }] }
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: list([card]) })
    await render(<ReviewByPattern {...props()} />)
    await click("g1e-review-card-toggle")
    expect(qa("g1e-review-card-asset").map((el) => el.textContent)).toEqual(["Genie Agent"])
    expect([...assetSelect()!.options].find((o) => o.value === agent)?.textContent).toBe("Genie Agent")
    expect(document.body.textContent).not.toContain(agent)
  })
})

describe("ReviewByPattern card words (api 1.63)", () => {
  it("a cross-asset card names its objects and its domains; Why it's good lists the passed checks in words", async () => {
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: list([CROSS]) })
    await render(<ReviewByPattern {...props()} />)
    const card = q("g1e-review-card")!
    await click("g1e-review-card-toggle")
    expect(q("g1e-review-card-objects", card)!.textContent).toBe("3 objects: 2 tables, 1 metric view")
    expect(q("g1e-review-card-domains", card)!.textContent).toBe("Cross-asset · 2 domains")
    const good = q("g1e-review-card-why-good", card)!.textContent ?? ""
    expect(good).toContain("Asked back a second way, it returned the same answer (round trip)")
    expect(good).toContain("Doesn't give the answer away")
  })

  it("Why it needs you says why an Inferred card waits for approval", async () => {
    api.listGenieOneEvalScopePatterns.mockResolvedValue({ built: true, data: list([NEEDS]) })
    await render(<ReviewByPattern {...props()} />)
    expect(q("g1e-review-card-why-needs")!.textContent).toBe("What to check: The calculation or source needs confirmation.")
  })
})
