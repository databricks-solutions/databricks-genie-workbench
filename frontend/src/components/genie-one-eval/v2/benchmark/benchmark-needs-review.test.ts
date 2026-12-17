/**
 * The Benchmark's "Needs review" chip and its "Review by pattern" line read one source, the backend's
 * approval rule (api 1.63 PatternCard.section and decision), so they never disagree.
 */
import { describe, expect, it } from "vitest"
import type { BenchmarkItem, KeyStrength, PatternCard, PatternDecision } from "@/types"
import { needsALook, waitingPatternsOf } from "@/lib/genie-one-eval-review"
import { figuresOf, matchesFilter } from "./benchmark-view"

const SCOPE = "finance-sales"
const WAITS = "revenue.net:lookup"
const READY = "revenue.net:aggregation"

let seq = 0
function item(strength: KeyStrength, patternId: string): BenchmarkItem {
  seq += 1
  return {
    item_id: `item${seq}`, scope_id: SCOPE, scope_version: 2, benchmark_version: 1,
    question: `Question ${seq}?`, restatement: `Means ${seq}`,
    item_kind: "keyed", expect: "answer", turns: [], personas: {},
    golden_route: { asset_refs: [{ kind: "table", ref: "main.sales.orders" }] } as unknown as BenchmarkItem["golden_route"],
    key_strength: strength, provenance: { schema_version: 1, origin: "generated", source: null },
    pattern_id: patternId, qualification: { state: "qualified", reasons: [] } as unknown as BenchmarkItem["qualification"],
    holdout: false, review: "auto_qualified", retired_reason: null,
  } as BenchmarkItem
}

function card(patternId: string, over: Partial<PatternCard> = {}): PatternCard {
  return {
    pattern_id: patternId, question: "Q?", restatement: "Means", key_preview: null, expected_path: [], item_count: 1,
    key_strength: "governed", decision: null, section: "ready", ...over,
  }
}
const decided = (patternId: string, value: "approve" | "reject"): PatternDecision =>
  ({ scope_id: SCOPE, pattern_id: patternId, decision: value, reason: null, decided_by: "Ana", decided_at: "2026-11-05T10:00:00Z" })

const chip = (items: BenchmarkItem[], waiting: ReadonlySet<string>) => figuresOf(items, 0, waiting).needsReview

describe("lane Q10 the Needs review chip reads the review's approval rule", () => {
  it("lane Q10 a Not scored or Inferred question whose pattern the rule calls Ready needs no review", () => {
    const items = [item("draft", READY), item("corroborated", READY)]
    const cards = [card(READY)]
    expect(needsALook(cards)).toBe(0)
    expect(chip(items, waitingPatternsOf(cards))).toBe(0)
  })

  it("lane Q10 a question of a waiting pattern needs review, whatever its own level", () => {
    const items = [item("governed", WAITS), item("governed", WAITS), item("governed", READY)]
    const cards = [card(WAITS, { section: "needs_approval", approval_reasons: ["repaired:round_trip"] }), card(READY)]
    const waiting = waitingPatternsOf(cards)
    expect(needsALook(cards)).toBeGreaterThan(0)
    expect(chip(items, waiting)).toBe(2)
    expect(items.filter((i) => matchesFilter(i, "needs_review", waiting)).map((i) => i.pattern_id)).toEqual([WAITS, WAITS])
  })

  it("lane Q10 a decided pattern stops waiting, rejected as much as approved, and a decision made on this screen counts", () => {
    const items = [item("corroborated", WAITS)]
    for (const value of ["approve", "reject"] as const) {
      const cards = [card(WAITS, { section: "needs_approval", decision: decided(WAITS, value) })]
      expect(needsALook(cards)).toBe(0)
      expect(chip(items, waitingPatternsOf(cards))).toBe(0)
    }
    const open = [card(WAITS, { section: "needs_approval" })]
    expect(chip(items, waitingPatternsOf(open))).toBe(1)
    expect(chip(items, waitingPatternsOf(open, { [WAITS]: decided(WAITS, "reject") }))).toBe(0)
  })

  it("lane Q10 with no pattern list read, nothing needs review: the chip never guesses", () => {
    expect(chip([item("corroborated", WAITS), item("draft", WAITS)], waitingPatternsOf([]))).toBe(0)
    expect(figuresOf([item("corroborated", WAITS)]).needsReview).toBe(0)
  })
})
