import { describe, expect, it } from "vitest"
import { loadContract } from "../../test-support/g1e-contract"
import {
  CORROBORATED_CARD,
  PATTERN_CARD_EXAMPLE,
  SCOPE_ID,
  patternDecision,
  patternList,
} from "@/components/genie-one-eval/fixtures-m3"
import {
  NOT_REVIEWED_TEXT,
  adoptDecision,
  adoptPatternList,
  cellText,
  decisionText,
  SHOW_KEY_TEXT,
  inventoryLineText,
  isDecisionOf,
  moreReviewPatternsText,
  isPatternCard,
  isSetAsideQuestion,
  needsALook,
  setAsideReasonWords,
  patternTitleText,
  reviewHeadingText,
  skipReviewNoteText,
  startReviewLineText,
  whyKeyText,
} from "@/lib/genie-one-eval-review"
import type { PatternCard } from "@/types"

const PATTERN = PATTERN_CARD_EXAMPLE.pattern_id
const card = (overrides: Record<string, unknown> = {}) => ({ ...PATTERN_CARD_EXAMPLE, ...overrides })

describe("wi_m3g_17 copy", () => {
  it("wi_m3g_17 the benchmark screen's line counts the patterns that need a look", () => {
    // A waiting pattern's questions are left out of runs, so review isn't optional while any waits.
    expect(startReviewLineText(1)).toBe("Review by pattern · 1 pattern waits for your approval; runs leave its questions out")
  })

  it("wi_m3g_17 a pattern's title is in words: its measure, its asset and its shape, never a folded id (the 2026-11-16 walk)", () => {
    const mv = [{ kind: "metric_view" as const, ref: "main.demo.mv_revenue" }]
    const table = [{ kind: "table" as const, ref: "main.demo.carrier" }]
    const agentId = "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6"
    const agent = [{ kind: "genie_agent" as const, ref: agentId }]
    expect(patternTitleText("revenue.net_revenue:comparison", mv)).toBe("Net revenue (mv_revenue) · Comparison")
    expect(patternTitleText("carrier.count___:aggregation", table)).toBe("Row count (carrier) · Aggregation")
    expect(patternTitleText("carrier.lookup:lookup", table)).toBe("Lookup on carrier")
    expect(patternTitleText(`agent.${agentId}.net_revenue:top_n`, agent)).toBe("Net revenue (via a Genie Agent) · Top N")
    expect(patternTitleText(`agent.${agentId}.lookup:lookup`, agent)).toBe("Lookup via a Genie Agent")
    // With no path the concept still names the asset, and an agent's ID still never shows.
    expect(patternTitleText("orders.count:time_filter")).toBe("Row count (orders) · Time filter")
    expect(patternTitleText(`agent.${agentId}.lookup:lookup`)).toBe("Lookup via a Genie Agent")
    expect(patternTitleText("no-shape")).toBe("no-shape")
  })

  it("wi_m3g_17 a decision reads as stored, and none is auto-qualified, never approved", () => {
    expect(decisionText(null)).toBe(NOT_REVIEWED_TEXT)
    expect(decisionText({ decision: "approve", decided_by: "a@example.com" })).toBe("Approved by a@example.com")
    expect(decisionText({ decision: "reject", decided_by: "a@example.com" })).toBe("Rejected by a@example.com")
    expect(decisionText({ decision: "edit", decided_by: "a@example.com" })).toBe("Marked for edit by a@example.com")
  })

  it("wi_m3g_17 a key value is text", () => {
    expect([cellText("EMEA"), cellText(1.5), cellText(null), cellText(true), cellText([1])]).toEqual(["EMEA", "1.5", "null", "true", "[1]"])
  })
})

describe("wi_m3g_17 fail closed", () => {
  it("wi_m3g_17 the contract's card and list are adopted", () => {
    expect(isPatternCard(PATTERN_CARD_EXAMPLE, SCOPE_ID)).toBe(true)
    expect(isPatternCard(CORROBORATED_CARD, SCOPE_ID)).toBe(true)
    expect(adoptPatternList(patternList(), SCOPE_ID)).toBe(true)
    expect(adoptPatternList(patternList(), SCOPE_ID, 1)).toBe(true)
    expect(adoptPatternList(patternList([]), SCOPE_ID)).toBe(true)
  })

  it.each([["revenue", "mv_revenue"], ["mv_revenue", "revenue"]])(
    "reads the backend's historical decision for %s under %s, but never as a write confirmation", (current, previous) => {
      const pattern_id = `${current}.net_revenue:comparison`
      const decision = patternDecision({ decision: "reject", pattern_id: `${previous}.net_revenue:comparison` })
      expect(isPatternCard(card({ pattern_id, decision }), SCOPE_ID)).toBe(true)
      expect(isPatternCard(card({ pattern_id, decision: { ...decision, pattern_id: `${previous}.net_revenue:lookup` } }), SCOPE_ID)).toBe(false)
      expect(isPatternCard(card({ pattern_id, decision: { ...decision, scope_id: "other" } }), SCOPE_ID)).toBe(false)
      expect(adoptDecision(decision, SCOPE_ID, pattern_id, { decision: "reject", reason: decision.reason })).toBe(false)
    },
  )

  it("wi_m3g_17 a list for another scope or version, without cards, or with a pattern twice is refused whole", () => {
    expect(adoptPatternList({ ...patternList(), scope_id: "other" }, SCOPE_ID)).toBe(false)
    expect(adoptPatternList(patternList(undefined, 2), SCOPE_ID, 1)).toBe(false)
    expect(adoptPatternList({ ...patternList(), benchmark_version: 0 }, SCOPE_ID)).toBe(false)
    expect(adoptPatternList({ ...patternList(), benchmark_version: "1" }, SCOPE_ID)).toBe(false)
    expect(adoptPatternList({ ...patternList(), patterns: null }, SCOPE_ID)).toBe(false)
    expect(adoptPatternList(patternList([PATTERN_CARD_EXAMPLE, card({ question: "Another?" })]), SCOPE_ID)).toBe(false)
    expect(adoptPatternList(null, SCOPE_ID)).toBe(false)
    expect(adoptPatternList([], SCOPE_ID)).toBe(false)
  })

  it.each([
    ["a pattern_id off the pattern", { pattern_id: "revenue.net_revenue:pivot" }],
    ["an empty question", { question: "" }],
    ["no restatement", { restatement: undefined }],
    ["no items", { item_count: 0 }],
    ["a fractional count", { item_count: 1.5 }],
    ["an unknown key strength", { key_strength: "certain" }],
    ["a path that isn't a list", { expected_path: "main.demo.mv_revenue" }],
    ["a path step without a ref", { expected_path: [{ kind: "table" }] }],
    ["a key without rows", { key_preview: { ...PATTERN_CARD_EXAMPLE.key_preview, rows_sample: null } }],
    ["a key row of the wrong width", { key_preview: { ...PATTERN_CARD_EXAMPLE.key_preview, rows_sample: [["EMEA"]] } }],
    ["a decision of another pattern", { decision: patternDecision({ pattern_id: CORROBORATED_CARD.pattern_id }) }],
    ["a decision of another scope", { decision: patternDecision({ scope_id: "other" }) }],
    ["an unknown decision", { decision: patternDecision({ decision: "maybe" as never }) }],
    ["a decision with no decider", { decision: patternDecision({ decided_by: "" }) }],
    ["a decision with no time", { decision: patternDecision({ decided_at: "yesterday" }) }],
  ])("wi_m3g_17 a card with %s can't be decided", (_label, overrides) => {
    expect(isPatternCard(card(overrides), SCOPE_ID)).toBe(false)
  })

  it("wi_m3g_17 a decision reply is adopted only with exactly the decision and reason sent", () => {
    const sent = { decision: "reject" as const, reason: "Fiscal quarters aren't how this team reads revenue" }
    expect(adoptDecision(patternDecision(), SCOPE_ID, PATTERN, sent)).toBe(true)
    expect(adoptDecision(patternDecision({ decision: "approve" }), SCOPE_ID, PATTERN, sent)).toBe(false)
    expect(adoptDecision(patternDecision({ reason: null }), SCOPE_ID, PATTERN, sent)).toBe(false)
    expect(adoptDecision(patternDecision({ pattern_id: CORROBORATED_CARD.pattern_id }), SCOPE_ID, PATTERN, sent)).toBe(false)
    expect(adoptDecision(patternDecision({ scope_id: "other" }), SCOPE_ID, PATTERN, sent)).toBe(false)
    expect(adoptDecision(patternDecision({ decided_by: "" }), SCOPE_ID, PATTERN, sent)).toBe(false)
    expect(adoptDecision(undefined, SCOPE_ID, PATTERN, sent)).toBe(false)
    const approve = { decision: "approve" as const, reason: null }
    expect(adoptDecision(patternDecision({ decision: "approve", reason: null }), SCOPE_ID, PATTERN, approve)).toBe(true)
    expect(adoptDecision(patternDecision({ decision: "approve", reason: null }), SCOPE_ID, PATTERN, { decision: "approve" })).toBe(true)
    expect(isDecisionOf(patternDecision(), SCOPE_ID, PATTERN)).toBe(true)
  })
})

describe("wi_m3g_17 suggestion (api 1.63: the backend's section)", () => {
  const decided: PatternCard = { ...CORROBORATED_CARD, pattern_id: "orders.order_count:top_n", decision: patternDecision({ pattern_id: "orders.order_count:top_n", decision: "approve", reason: null }) }
  const needs: PatternCard = { ...CORROBORATED_CARD, pattern_id: "orders.margin:top_n", section: "needs_approval", approval_reasons: ["inferred"] }
  const draft: PatternCard = { ...CORROBORATED_CARD, pattern_id: "orders.refunds:lookup", key_strength: "draft", item_count: 2 }

  it("wi_m3g_17 a card needs a look when the backend sends it to approval and it is undecided; the key's word is not read", () => {
    expect(needsALook([PATTERN_CARD_EXAMPLE, CORROBORATED_CARD, needs, decided, draft])).toBe(1)
    expect(needsALook([{ ...needs, decision: patternDecision({ pattern_id: needs.pattern_id, decision: "approve", reason: null }) }])).toBe(0)
    expect(needsALook([PATTERN_CARD_EXAMPLE])).toBe(0)
  })
})

const contract = loadContract<{
  paths: Record<string, Record<string, { requestBody?: { content: Record<string, { example: unknown }> }; responses: Record<string, { content?: Record<string, { example?: unknown }> }> }>>
  components: { parameters: Record<string, { schema: { pattern: string } }> }
}>("api/openapi.yaml")

describe.skipIf(contract == null)("wi_m3g_17 the fixtures and checks match the contract file", () => {
  const paths = contract?.paths ?? {}
  const example = (path: string, method: string) => paths[`/api/genie-one-eval${path}`][method].responses["200"].content!["application/json"].example

  it("wi_m3g_17 the card fixture is listScopePatterns' example, and it's adopted", () => {
    const list = example("/scopes/{scope_id}/patterns", "get") as { patterns: unknown[] }
    expect(list.patterns[0]).toEqual(PATTERN_CARD_EXAMPLE)
    expect(adoptPatternList(list, SCOPE_ID)).toBe(true)
  })

  it("wi_m3g_17 decidePattern's example reply confirms its example request", () => {
    const op = paths["/api/genie-one-eval/scopes/{scope_id}/patterns/{pattern_id}/decision"].put
    const request = op.requestBody!.content["application/json"].example as { decision: "reject"; reason: string }
    expect(adoptDecision(example("/scopes/{scope_id}/patterns/{pattern_id}/decision", "put"), SCOPE_ID, PATTERN, request)).toBe(true)
  })

  it("wi_m3g_17 the pattern_id check is the contract's PatternId", () => {
    const pattern = contract!.components.parameters.PatternId.schema.pattern
    for (const id of ["a:lookup", "revenue.net_revenue:comparison", "x:pivot", "A:lookup", ":lookup", `${"a".repeat(201)}:top_n`]) {
      expect(isPatternCard(card({ pattern_id: id }), SCOPE_ID), id).toBe(new RegExp(pattern).test(id))
    }
  })
})

describe("wi_m3g_17 f141 cards in the levels read as cards in the old words", () => {
  it("wi_m3g_17 f141 the level word alone never decides the section; the backend's section does", () => {
    const of = (key_strength: string, section?: "ready" | "needs_approval") => card({ key_strength, decision: null, section }) as PatternCard
    for (const strength of ["certified", "defined", "inferred"]) expect(isPatternCard(of(strength), SCOPE_ID), strength).toBe(true)
    expect(needsALook([of("inferred", "needs_approval")])).toBe(1)
    expect(needsALook([of("inferred", "ready")])).toBe(0)
    expect(needsALook([of("corroborated", "ready")])).toBe(0)
  })
})

const LINE = { kind: "fact", ref: null, asset_kind: null, columns: [], row_count: null, sql: null, measure: null, group_by: [], time_grain: null, behaviour: null }

describe("wi_ux2_11_36 what a right answer uses (api 1.56)", () => {
  it("wi_ux2_11_36 each line reads in words; an agent is named by its kind; SQL is only the query's", () => {
    expect(inventoryLineText({ ...LINE, kind: "fact", columns: ["region", "net_revenue"], row_count: 1 })).toEqual(
      { label: "Facts", text: "region, net_revenue · 1 row", sql: null })
    expect(inventoryLineText({ ...LINE, kind: "fact", columns: ["region"], row_count: 8 }).text).toBe("region · 8 rows")
    expect(inventoryLineText({ ...LINE, kind: "read", ref: "main.demo.fct_orders", asset_kind: "table" }).text).toBe("fct_orders · Table")
    expect(inventoryLineText({ ...LINE, kind: "query", measure: "net_revenue", group_by: ["region"], time_grain: "quarter", sql: "SELECT 1" }))
      .toEqual({ label: "Query", text: "net_revenue by region · per quarter", sql: "SELECT 1" })
    expect(inventoryLineText({ ...LINE, kind: "query", measure: null, sql: null }).text).toBe("a query")
    expect(inventoryLineText({ ...LINE, kind: "agent", ref: "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6", asset_kind: "genie_agent" }))
      .toEqual({ label: "Handed to", text: "a Genie Agent", sql: null })
    expect(inventoryLineText({ ...LINE, kind: "behaviour", behaviour: "clarify" }).text).toBe("asks which the user means first")
  })

  it("wi_ux2_11_36 an Inferred card says why, from the glossary's explanation; the other levels say nothing", () => {
    expect(whyKeyText("inferred")).toBe(
      "Why Inferred: The calculation or source needs confirmation. Shown apart from the headline.")
    expect(whyKeyText("corroborated")).toBe(whyKeyText("inferred"))
    expect(whyKeyText("certified")).toBeNull()
    expect(whyKeyText("draft")).toBeNull()
  })

  it("wi_ux2_11_36 a card whose inventory has a line off the contract is unreadable; an absent inventory still reads", () => {
    expect(isPatternCard(card({ expected_inventory: [LINE, { ...LINE, kind: "read", ref: "t", asset_kind: "genie_agent" }] }), SCOPE_ID)).toBe(true)
    expect(isPatternCard(card({ expected_inventory: [{ ...LINE, kind: "sql" }] }), SCOPE_ID)).toBe(false)
    expect(isPatternCard(card({ expected_inventory: [{ ...LINE, row_count: -1 }] }), SCOPE_ID)).toBe(false)
    expect(isPatternCard(card({ expected_inventory: [{ ...LINE, columns: [1] }] }), SCOPE_ID)).toBe(false)
    expect(isPatternCard(card({ expected_inventory: [{ ...LINE, time_grain: "fortnight" }] }), SCOPE_ID)).toBe(false)
    expect(isPatternCard(card({ expected_inventory: [{ ...LINE, behaviour: "maybe" }] }), SCOPE_ID)).toBe(false)
    expect(isPatternCard(card({ expected_inventory: "fact" }), SCOPE_ID)).toBe(false)
    const { expected_inventory: _absent, ...older } = PATTERN_CARD_EXAMPLE  // eslint-disable-line @typescript-eslint/no-unused-vars
    expect(isPatternCard(older, SCOPE_ID)).toBe(true)
  })

  it("wi_ux2_11_36 the folded rest says how many patterns there are, and a card's button says what it reveals", () => {
    expect(moreReviewPatternsText(1, 3)).toBe("Show 1 more pattern (3 questions)")
    expect(moreReviewPatternsText(3, 1)).toBe("Show 3 more patterns (1 question)")
    expect(SHOW_KEY_TEXT).toBe("See ground truth")
  })
})

// api 1.59: a check with no line of its own reads by its name, a rubric rule by its own text, never an ID.
describe("wi_ux2_21 a check row in words", () => {
  const line = (ref: string, values: string[] = []) => ({ kind: "check" as const, ref, asset_kind: null, columns: [], row_count: null, sql: null, measure: null, group_by: [], time_grain: null, behaviour: null, values })
  it("wi_ux2_21 a check reads by its name, a rubric rule by its text", async () => {
    const { inventoryLineText } = await import("./genie-one-eval-review")
    expect(inventoryLineText(line("groundedness"))).toEqual({ label: "Check", text: "Groundedness", sql: null })
    expect(inventoryLineText(line("rubric:r-0a1b2c3d4e5f", ["must state the fiscal period"]))).toEqual({ label: "Rule", text: "must state the fiscal period", sql: null })
    expect(inventoryLineText(line("rubric:r-0a1b2c3d4e5f")).text).not.toContain("r-0a1b")
  })
})

// api 1.59, 1.60: the inventory's own reason codes read in words, never as codes.
describe("wi_ux2_21 the inventory's reasons in words", () => {
  it("wi_ux2_21 no_check and shown_only have words", async () => {
    const { reasonText } = await import("./genie-one-eval")
    for (const code of ["no_check", "shown_only"]) expect(reasonText(code), code).not.toBe(code)
  })
})

// Lane M24h (3 L3-24): one rule (package/benchmark.yaml approval): a pattern that waits for approval is left
// out of every run until approved. The page says so wherever it speaks of review, never "auto-qualified" for it.
describe("M24h review says what a run does with a waiting pattern", () => {
  it("M24h a waiting card reads as waiting and left out of runs; a ready one as auto-qualified", () => {
    expect(decisionText(null, true)).toBe("Left out until approved.")
    expect(decisionText(null, false)).toBe(NOT_REVIEWED_TEXT)
    expect(decisionText(null, true)).not.toMatch(/auto-qualified/)
  })

  it("M24h skipping says how many questions stay out of every run", () => {
    expect(skipReviewNoteText(5)).toBe("5 questions waiting for approval won’t be asked.")
    expect(skipReviewNoteText(1)).toBe("1 question waiting for approval won’t be asked.")
    expect(skipReviewNoteText(0)).toBe("You’ll confirm before running.")
  })

  it("M24h review is optional only when nothing waits", () => {
    expect(reviewHeadingText(0)).toBe("Review (optional)")
    expect(reviewHeadingText(2)).toBe("Review: 2 patterns wait for your approval")
    expect(startReviewLineText(3)).toBe("Review by pattern · 3 patterns wait for your approval; runs leave their questions out")
    expect(startReviewLineText(0)).toBe("Review by pattern (optional) · nothing waits for approval")
  })

  // Lane M24h (3 L3-25): a pattern named by its measure and grouping, never a folded path.
  it("M24h a pattern whose measure folded a whole path is named by its key's measure and grouping", () => {
    const slug = "commercial_financials.dev_demo_dataset.commercial_gold.commercial_financials.passenger_revenue_usd_000s_per_catalog:aggregation"
    const path = [{ kind: "table" as const, ref: "dev.commercial_gold.commercial_financials" }]
    const columns = [{ name: "fare_class", type_text: "STRING" }, { name: "passenger_revenue_usd_000s", type_text: "DOUBLE" }]
    expect(patternTitleText(slug, path, columns)).toBe("Passenger revenue usd 000s by fare class (commercial_financials) · Aggregation")
  })

  it("M24h a clean measure keeps its name and gains its grouping from the key", () => {
    const mv = [{ kind: "metric_view" as const, ref: "main.demo.mv_revenue" }]
    const columns = [{ name: "region", type_text: "STRING" }, { name: "net_revenue", type_text: "DOUBLE" }]
    expect(patternTitleText("revenue.net_revenue:comparison", mv, columns)).toBe("Net revenue by region (mv_revenue) · Comparison")
    expect(patternTitleText("revenue.net_revenue:comparison", mv)).toBe("Net revenue (mv_revenue) · Comparison")
  })
})

// api 1.210: a set-aside question whose check couldn't decide says why, in words from its closed word
describe("set aside: the undecidable word", () => {
  const item = { item_id: "g-1", question: "Q?", reason: "round_trip:undecidable", assets: [], cross_asset: false }

  it("reads with or without the word", () => {
    expect(isSetAsideQuestion(item)).toBe(true)
    expect(isSetAsideQuestion({ ...item, undecidable: "no_metadata" })).toBe(true)
    expect(isSetAsideQuestion({ ...item, undecidable: 3 })).toBe(false)
  })

  it("names the word beside the reason, and only for an undecidable reason", () => {
    expect(setAsideReasonWords("round_trip:undecidable", "no_metadata")).toBe("couldn't be double-checked (no metadata)")
    expect(setAsideReasonWords("round_trip:undecidable")).toBe("couldn't be double-checked")
    expect(setAsideReasonWords("quality:judged_ambiguous", "no_metadata")).toBe("read more than one way")
  })
})
