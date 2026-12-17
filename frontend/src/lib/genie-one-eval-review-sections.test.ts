// api 1.63: a card's section, its checks in words, its objects, its domains, the filters, and the set aside.
import { describe, expect, it } from "vitest"
import {
  CORROBORATED_CARD,
  PATTERN_CARD_EXAMPLE,
  SCOPE_ID,
  patternDecision,
  patternList,
} from "@/components/genie-one-eval/fixtures-m3"
import {
  adoptPatternList,
  approvalReasonWords,
  assetRefsOf,
  crossAssetText,
  groupBySection,
  isPatternCard,
  isSetAsideQuestion,
  needsALook,
  objectsText,
  passedCheckWords,
  readyQuestions,
  reviewFilterMatches,
} from "@/lib/genie-one-eval-review"
import type { PatternCard, PatternCheck } from "@/types"

const NEEDS: PatternCard = { ...CORROBORATED_CARD, section: "needs_approval", approval_reasons: ["inferred"] }
const READY: PatternCard = { ...PATTERN_CARD_EXAMPLE, section: "ready", approval_reasons: [] }
const REJECTED: PatternCard = {
  ...PATTERN_CARD_EXAMPLE, pattern_id: "regions.group:lookup", section: "ready", approval_reasons: [],
  decision: patternDecision({ pattern_id: "regions.group:lookup", decision: "reject", reason: "Not ours" }),
}
const ALL_PASS: PatternCheck[] = [
  "deterministic", "non_empty", "row_cap", "literal_values", "round_trip", "degenerate_key", "quality", "duplicate", "leaks_context",
].map((check) => ({ check, outcome: "pass", reason: null }) as PatternCheck)

describe("api 1.63 the section is the backend's, never re-derived", () => {
  it("groups by the backend's section; a rejected card sits with the rejected, whatever its section", () => {
    const groups = groupBySection([READY, NEEDS, REJECTED])
    expect(groups.ready.map((c) => c.pattern_id)).toEqual([READY.pattern_id])
    expect(groups.needsApproval.map((c) => c.pattern_id)).toEqual([NEEDS.pattern_id])
    expect(groups.rejected.map((c) => c.pattern_id)).toEqual([REJECTED.pattern_id])
  })

  it("an absent section (a pre-1.63 backend) reads as Ready, as the contract says", () => {
    const groups = groupBySection([{ ...PATTERN_CARD_EXAMPLE, section: undefined }])
    expect(groups.ready).toHaveLength(1)
    expect(groups.needsApproval).toHaveLength(0)
  })

  it("the benchmark's line counts the backend's needs-approval cards, not the key strength", () => {
    expect(needsALook([NEEDS, READY, { ...CORROBORATED_CARD, section: "ready" }])).toBe(1)
    expect(needsALook([{ ...CORROBORATED_CARD, section: "ready" }])).toBe(0)
  })

  it("Continue counts the Ready questions only: the rejected and the approval ones are not counted", () => {
    expect(readyQuestions([READY, NEEDS, REJECTED])).toBe(READY.item_count)
    expect(readyQuestions([])).toBe(0)
  })

  it("Continue counts an approved card: the backend moves it to Ready once decided, so its questions run", () => {
    // Prepare asks an approved pattern's items; the backend's section is ready after approve, so N includes them.
    const approved: PatternCard = {
      ...NEEDS, section: "ready",
      decision: patternDecision({ pattern_id: NEEDS.pattern_id, decision: "approve", reason: null }),
    }
    expect(readyQuestions([READY, approved])).toBe(READY.item_count + NEEDS.item_count)
    expect(readyQuestions([NEEDS])).toBe(0)
  })
})

describe("api 1.63 the card's words", () => {
  it("the passed checks read in words, in the contract's order, and a failed or not-run check doesn't", () => {
    const checks = [...ALL_PASS.slice(0, 8), { check: "leaks_context", outcome: "not_run", reason: "routing_item" } as PatternCheck]
    const words = passedCheckWords({ ...READY, checks })
    expect(words).toHaveLength(8)
    expect(words[0]).toBe("Ran twice, the same answer")
    expect(words[4]).toBe("Asked back a second way, it returned the same answer (round trip)")
    expect(passedCheckWords({ ...READY, checks: [] })).toEqual([])
  })

  it("an inferred card says why it needs approval, from the glossary's explanation", () => {
    const words = approvalReasonWords(NEEDS)
    expect(words).toHaveLength(1)
    expect(words[0]).toBe("The calculation or source needs confirmation.")
  })

  it("a repaired check names the original issue without promising the repair is correct", () => {
    const words = approvalReasonWords({ ...READY, approval_reasons: ["repaired:round_trip"] })
    expect(words).toEqual(["Asked back a second way, it gave a different answer before repair. Check the revised example."])
  })

  it("the objects count names each kind, tables before metric views", () => {
    expect(objectsText([
      { kind: "metric_view", ref: "main.demo.mv_revenue" },
      { kind: "table", ref: "main.demo.dim_customer" },
      { kind: "table", ref: "main.demo.fct_shipments" },
    ])).toBe("3 objects: 2 tables, 1 metric view")
    expect(objectsText([{ kind: "metric_view", ref: "main.demo.mv_revenue" }])).toBe("1 object: 1 metric view")
  })

  it("cross-asset names its domains from two up, and not for one", () => {
    expect(crossAssetText(["finance", "sales"])).toBe("Cross-asset · 2 domains")
    expect(crossAssetText(["finance"])).toBeNull()
    expect(crossAssetText([])).toBeNull()
  })
})

describe("api 1.63 the filters", () => {
  it("single and cross-asset follow the backend's flag; an asset filter keeps the cards whose path names it", () => {
    const single = { ...READY, cross_asset: false }
    const cross = { ...NEEDS, cross_asset: true }
    expect(reviewFilterMatches(single, { shape: "single", asset: null })).toBe(true)
    expect(reviewFilterMatches(cross, { shape: "single", asset: null })).toBe(false)
    expect(reviewFilterMatches(cross, { shape: "cross", asset: null })).toBe(true)
    expect(reviewFilterMatches(single, { shape: "all", asset: CORROBORATED_CARD.expected_path[0].ref })).toBe(false)
    expect(reviewFilterMatches(single, { shape: "all", asset: PATTERN_CARD_EXAMPLE.expected_path[0].ref })).toBe(true)
  })

  it("the asset chips are the distinct refs of every card, sorted", () => {
    expect(assetRefsOf([READY, NEEDS, READY]).map((a) => a.ref)).toEqual(["main.demo.mv_revenue", "main.demo.orders"])
  })
})

describe("api 1.63 the set aside and the list", () => {
  it("a set-aside entry must carry its item, question, reason and refs, each of its type", () => {
    const entry = { item_id: "g-0000000000000003", question: "Which?", reason: "round_trip:key_not_reproduced", assets: [{ kind: "table", ref: "main.demo.orders" }], cross_asset: false }
    expect(isSetAsideQuestion(entry)).toBe(true)
    expect(isSetAsideQuestion({ ...entry, reason: "" })).toBe(false)
    expect(isSetAsideQuestion({ ...entry, assets: ["main.demo.orders"] })).toBe(false)  // api 1.66: each with its kind
    expect(isSetAsideQuestion({ ...entry, cross_asset: undefined })).toBe(false)
  })

  it("a list whose set aside holds a malformed entry is refused whole", () => {
    const good = patternList([READY])
    expect(adoptPatternList({ ...good, set_aside: [] }, SCOPE_ID)).toBe(true)
    expect(adoptPatternList({ ...good, set_aside: [{ item_id: "g-1" }] }, SCOPE_ID)).toBe(false)
  })

  it("a card whose section or reasons are off the contract is unreadable, never Ready", () => {
    expect(isPatternCard({ ...READY, section: "maybe" }, SCOPE_ID)).toBe(false)
    expect(isPatternCard({ ...READY, approval_reasons: ["surprise"] }, SCOPE_ID)).toBe(false)
    expect(isPatternCard({ ...READY, cross_asset: "yes" }, SCOPE_ID)).toBe(false)
    expect(isPatternCard(READY, SCOPE_ID)).toBe(true)
  })
})
