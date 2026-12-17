// @vitest-environment jsdom
import { act } from "react"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { formatAbsolute } from "@/lib/genie-one-eval"
import {
  DECISION_FAILED_TEXT,
  DECISION_NOT_FOUND_TEXT,
  DECISION_SAVED_TEXT,
  DECISION_UNCONFIRMED_TEXT,
  WAITING_NOT_REVIEWED_TEXT,
  REVIEW_NOT_BUILT_TEXT,
} from "@/lib/genie-one-eval-review"
import type { PatternCard } from "@/types"
import { CORROBORATED_CARD, PATTERN_CARD_EXAMPLE, SCOPE_ID, patternDecision } from "../fixtures-m3"
import { apiError, click, deferred, flush, isDisabled, q, qa, render, setUp, tearDown, text } from "../scope/test-dom"
import { OLD_WORDS, screenText } from "../v2/quality-rules"

const api = vi.hoisted(() => ({ decideGenieOneEvalPattern: vi.fn() }))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { ReviewCard } from "./ReviewCard"

const PATTERN = PATTERN_CARD_EXAMPLE.pattern_id
const REASON = "Fiscal quarters aren't how this team reads revenue"
const AT = "2026-11-05T10:15:00Z"
// api 1.63: Approve and Reject are offered on a card the backend sent to Needs your approval.
const NEEDS_CARD: PatternCard = { ...PATTERN_CARD_EXAMPLE, section: "needs_approval", approval_reasons: ["inferred"] }
const props = (card: PatternCard = NEEDS_CARD) => ({ scopeId: SCOPE_ID, benchmarkVersion: 4, card, onForbidden: vi.fn(), onReload: vi.fn() })

async function typeReason(value: string) {
  const el = q("g1e-review-card-reason-input") as HTMLTextAreaElement
  Object.getOwnPropertyDescriptor(HTMLTextAreaElement.prototype, "value")!.set!.call(el, value)
  await act(async () => { el.dispatchEvent(new Event("input", { bubbles: true })) })
  await flush()
}

const approved = () => ({ built: true, data: patternDecision({ decision: "approve", reason: null }) })
const rejected = (reason: string | null = REASON) => ({ built: true, data: patternDecision({ decision: "reject", reason }) })

beforeEach(() => {
  vi.clearAllMocks()
  setUp()
})
afterEach(async () => {
  await tearDown()
})

// Lane M24h (3 L3-27): a card shows what differs. Every check passing is one folded line, never nine.
describe("M24h a card whose every check passed folds them into one line", () => {
  const NAMES = ["deterministic", "non_empty", "row_cap", "literal_values", "round_trip", "degenerate_key", "quality", "duplicate", "leaks_context"] as const
  it("M24h nine passed checks read as one folded line that opens to the nine", async () => {
    const card = { ...NEEDS_CARD, checks: NAMES.map((check) => ({ check, outcome: "pass" as const, reason: null })) }
    await render(<ReviewCard {...props(card)} />)
    expect(q("g1e-review-card-why-good")).toBeNull()
    expect(q("g1e-review-card-toggle")?.getAttribute("aria-expanded")).toBe("false")
    await click("g1e-review-card-toggle")
    expect(text("g1e-review-card-why-good")).toContain("Checks passed by this example · 9 of 9")
    expect(q("g1e-review-card-why-good")?.querySelectorAll("li")).toHaveLength(9)
  })

  it("M24h a card with a check that didn't pass lists the passed ones as before", async () => {
    const card = { ...NEEDS_CARD, checks: [...NAMES.slice(0, 8).map((check) => ({ check, outcome: "pass" as const, reason: null })),
      { check: "leaks_context" as const, outcome: "not_run" as const, reason: "routing_item" }] }
    await render(<ReviewCard {...props(card)} />)
    await click("g1e-review-card-toggle")
    expect(text("g1e-review-card-why-good")).toContain("8 of 9")
    expect(q("g1e-review-card-why-good")?.querySelectorAll("li")).toHaveLength(8)
  })
})

describe("ReviewCard (WI-M3G-17.1, 17.2)", () => {
  it("puts the supplied meaning beside the number before approval, without inferring units or repeating it in details", async () => {
    const preview = NEEDS_CARD.key_preview!
    const key_preview = { ...preview, columns: [preview.columns[2]], row_count: 1, rows_sample: [["4200000"]] }
    await render(<ReviewCard {...props({ ...NEEDS_CARD, question: "What were net sales?", restatement: "Sales less refunds", key_preview })} />)
    expect(text("g1e-review-card-expected")).toBe("Expected at generation: 4,200,000")
    expect(text("g1e-review-card-means")).toBe("Means: Sales less refunds")
    expect(q("g1e-review-card-key")).toBeNull()
    await click("g1e-review-card-toggle")
    expect(qa("g1e-review-card-means")).toHaveLength(1)
    expect(text("g1e-review-card-detail")).not.toContain("Sales less refunds")
  })

  it("wi_ux2_11_36 a card leads with the question, its scope and an explicitly partial ground truth preview", async () => {
    await render(<ReviewCard {...props()} />)
    expect(text("g1e-review-card-example")).toBe("Example from 3 questions in this version")
    expect(text("g1e-review-card-strength")).toBe("✓ Certified")
    expect(q("g1e-review-card-suggested")).toBeNull()
    expect(text("g1e-review-card-question")).toBe("“How did net revenue by region compare between Q3 and Q2 this fiscal year?”")
    expect(text("g1e-review-card-expected")).toBe("Expected at generation: 8 rows")
    expect(text("g1e-review-card-toggle")).toBe("See ground truth")
    expect(q("g1e-review-card-toggle")!.getAttribute("aria-expanded")).toBe("false")
    expect(q("g1e-review-card-key")).toBeNull()
    expect(q("g1e-review-card-key-row")).toBeNull()
    await click("g1e-review-card-toggle")
    expect(text("g1e-review-card-title")).toBe("Net revenue by region and fiscal quarter (mv_revenue) · Comparison · 3 questions")
    expect(text("g1e-review-card-means")).toBe("Means: Net revenue, mv_revenue.net_revenue, fiscal Q3 2026 vs Q2, by region")
    expect(q("g1e-review-card-key")?.querySelector("caption")?.textContent).toContain("values can change")
    expect(q("g1e-review-card-approve")!.compareDocumentPosition(q("g1e-review-card-reject")!) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
    expect(q("g1e-review-card-toggle")!.getAttribute("aria-expanded")).toBe("true")
    expect([...q("g1e-review-card-key")!.querySelectorAll("th")].map((th) => th.textContent)).toEqual(["region", "fiscal_quarter", "net_revenue"])
    expect(qa("g1e-review-card-key-row").map((row) => row.textContent)).toEqual(["EMEA2026-Q21.20", "EMEA2026-Q31.31"])
    expect(text("g1e-review-card-key-more")).toBe("First 2 of 8 rows")
    expect(q("g1e-review-card-why")).toBeNull()  // Certified: no Why line
    expect(q("g1e-review-card")?.textContent).not.toContain("main.demo")
    expect(text("g1e-review-card-decision")).toBe(WAITING_NOT_REVIEWED_TEXT)  // Props is a waiting card
    await click("g1e-review-card-toggle")
    expect(q("g1e-review-card-toggle")!.getAttribute("aria-expanded")).toBe("false")
    expect(q("g1e-review-card-key")).toBeNull()
  })

  it("wi_ux2_11_36 a card with nothing to reveal has no toggle", async () => {
    await render(<ReviewCard {...props({ ...NEEDS_CARD, key_preview: null, expected_inventory: [], restatement: "", expected_path: [], checks: [] })} />)
    expect(q("g1e-review-card-toggle")).toBeNull()
    expect(text("g1e-review-card-expected")).toBe("No calculated answer to preview")
  })

  it.each([[0, "0"], [null, "No value (null)"], [4200000, "4,200,000"], ["4200000.00", "4,200,000.00"],
    ["004200", "004200"], ["987654321.00000001", "987,654,321.00000001"]])("distinguishes zero, null and a scalar without rounding at generation: %s", async (value, label) => {
    const preview = NEEDS_CARD.key_preview!
    const key_preview = { ...preview, columns: [preview.columns[2]], row_count: 1, rows_sample: [[value]] }
    await render(<ReviewCard {...props({ ...NEEDS_CARD, key_preview })} />)
    expect(text("g1e-review-card-expected")).toBe(`Expected at generation: ${label}`)
    expect(q("g1e-review-card-key")).toBeNull()
    await click("g1e-review-card-toggle")
    expect(text("g1e-review-card-key-row")).toBe(String(value))
    expect(q("g1e-review-card-key")?.querySelector("table")?.classList.contains("w-full")).toBe(true)
  })

  it("never reformats a code or account number stored as text", async () => {
    const key_preview = { ...NEEDS_CARD.key_preview!, columns: [{ name: "code", type_text: "STRING" }], row_count: 1, rows_sample: [["4200000"]] }
    await render(<ReviewCard {...props({ ...NEEDS_CARD, key_preview })} />)
    expect(text("g1e-review-card-expected")).toBe("Expected at generation: 4200000")
  })

  it("wi_ux2_11_36 a decided card shows its decided state and stays folded", async () => {
    await render(<ReviewCard {...props({ ...NEEDS_CARD, decision: patternDecision() })} />)
    expect(text("g1e-review-card-decision")).toBe(`Rejected by <user> · ${formatAbsolute(AT)}`)
    expect(q("g1e-review-card-key")).toBeNull()
    expect(q("g1e-review-card-toggle")!.getAttribute("aria-expanded")).toBe("false")
  })

  it("wi_ux2_11_36 a card shows what a right answer uses, one line per expected line, its SQL only behind Show SQL", async () => {
    const SQL = "SELECT region, MEASURE(net_revenue) AS net_revenue FROM main.demo.mv_revenue GROUP BY region"
    const inventory = PATTERN_CARD_EXAMPLE.expected_inventory!.map((line) => (line.kind === "query" ? { ...line, sql: SQL } : line))
    await render(<ReviewCard {...props({ ...NEEDS_CARD, expected_inventory: inventory })} />)
    await click("g1e-review-card-toggle")
    expect(text("g1e-review-card-right-answer-heading")).toBe("What a right answer uses")
    const lines = qa("g1e-review-card-line").map((li) => [li.dataset.kind, li.children[0].textContent, li.children[1].firstChild?.textContent])
    expect(lines).toEqual([
      ["fact", "Facts", "region, fiscal_quarter, net_revenue · 8 rows"],
      ["read", "Reads", "mv_revenue · Metric view"],
      ["query", "Query", "net_revenue by region · per quarter"],
      ["behaviour", "Behaviour", "answers; doesn't need to ask"],
    ])
    expect(q("g1e-review-card-sql")).toBeNull()
    await act(async () => click("g1e-review-card-sql-toggle"))
    expect(text("g1e-review-card-sql")).toBe(SQL)
    expect(qa("g1e-review-card-sql-toggle")[0].textContent).toBe("Hide SQL")
  })

  it("wi_ux2_11_36 a card with no expected inventory shows no right-answer block", async () => {
    await render(<ReviewCard {...props({ ...NEEDS_CARD, expected_inventory: [] })} />)
    await click("g1e-review-card-toggle")
    expect(q("g1e-review-card-right-answer")).toBeNull()
  })

  it("wi_m3g_17 a hand-off card is titled in words and never shows its Genie Agent's ID (the 2026-11-16 walk)", async () => {
    const agentId = "a1b2c3d4e5f6a7b8c9d0e1f2a3b4c5d6"
    await render(<ReviewCard {...props({
      ...PATTERN_CARD_EXAMPLE, pattern_id: `agent.${agentId}.lookup:lookup`, key_strength: "routing",
      expected_path: [{ kind: "genie_agent", ref: agentId }],
      // The inventory carries the ID too (an agent line): the card must still show words, never the ID.
      expected_inventory: [
        { kind: "agent", ref: agentId, asset_kind: "genie_agent", columns: [], row_count: null, sql: null, measure: null, group_by: [], time_grain: null, behaviour: null },
        { kind: "behaviour", ref: null, asset_kind: null, columns: [], row_count: null, sql: null, measure: null, group_by: [], time_grain: null, behaviour: "answer" },
      ],
    })} />)
    await click("g1e-review-card-toggle")
    expect(text("g1e-review-card-title")).toBe("Lookup via a Genie Agent · 3 questions")
    expect(q("g1e-review-card-right-answer")).not.toBeNull()
    expect(q("g1e-review-card")?.textContent).not.toContain(agentId)
  })

  it("wi_ux2_22 the card's level uses the Benchmark's marker and ground truth explanation", async () => {
    await render(<ReviewCard {...props({ ...CORROBORATED_CARD, expected_path: [] })} />)
    const level = q("g1e-review-card-strength")!
    expect(level.querySelector('[data-testid="g1e-level-marker"]')?.getAttribute("data-level")).toBe("inferred")
    expect(level.textContent).toBe("◇ Inferred")
    expect(q("g1e-review-card-detail")).toBeNull()
    expect(q("g1e-level-explainer-open")?.parentElement).toBe(level.parentElement)
    await click("g1e-review-card-toggle")
    expect(q("g1e-review-card-detail")?.querySelector('[data-testid="g1e-level-explainer-open"]')).toBeNull()
    await click("g1e-level-explainer-open")
    expect(q("g1e-level-explainer")!.querySelector("h2")!.textContent).toBe("What is this based on?")
    expect(OLD_WORDS.test(screenText(document.body))).toBe(false)
  })

  it("wi_m3g_17 a keyless corroborated card needs approval, says it has no key, and says why it is Inferred", async () => {
    await render(<ReviewCard {...props({ ...CORROBORATED_CARD, expected_path: [], section: "needs_approval", approval_reasons: ["inferred"] })} />)
    await click("g1e-review-card-toggle")
    expect(text("g1e-review-card-why-needs")).toBe("What to check: The calculation or source needs confirmation.")
    expect(text("g1e-review-card-means")).toBe("Means: Order count, orders, last calendar month, by region")
    expect(text("g1e-review-card-expected")).toBe("No calculated answer to preview")
    expect(q("g1e-review-card-key")).toBeNull()
    expect(q("g1e-review-card-right-answer")).toBeNull()  // no expected_inventory from an older backend
    expect(text("g1e-review-card-why")).toBe(
      "Why Inferred: The calculation or source needs confirmation. Shown apart from the headline.")
  })

  it("wi_m3g_17 approve sends the decision and shows the stored record", async () => {
    const reply = deferred<unknown>()
    api.decideGenieOneEvalPattern.mockReturnValue(reply.promise)
    await render(<ReviewCard {...props()} />)
    await click("g1e-review-card-approve")
    expect(api.decideGenieOneEvalPattern).toHaveBeenCalledWith(SCOPE_ID, PATTERN, { decision: "approve", reason: null, benchmark_version: 4 })
    expect(text("g1e-review-card-approve")).toBe("Approving…")
    expect([isDisabled("g1e-review-card-approve"), isDisabled("g1e-review-card-reject")]).toEqual([true, true])
    expect(text("g1e-review-card-decision")).toBe(WAITING_NOT_REVIEWED_TEXT)  // nothing assumed while in flight
    reply.resolve(approved())
    await flush()
    expect(text("g1e-review-card-decision")).toBe(`Approved by <user> · ${formatAbsolute(AT)}`)
    expect(text("g1e-review-card-saved")).toBe(DECISION_SAVED_TEXT)
    expect(isDisabled("g1e-review-card-approve")).toBe(true)
    expect(isDisabled("g1e-review-card-reject")).toBe(false)
  })

  it("wi_m3g_17 reject takes an optional reason and shows it was rejected for good", async () => {
    api.decideGenieOneEvalPattern.mockResolvedValue(rejected())
    await render(<ReviewCard {...props()} />)
    expect(q("g1e-review-card-reject-form")).toBeNull()
    await click("g1e-review-card-reject")
    expect((q("g1e-review-card-reason-input") as HTMLTextAreaElement).maxLength).toBe(2000)
    await typeReason(`  ${REASON}  `)
    expect(text("g1e-review-card-reason-count")).toBe(`${REASON.length + 4} / 2000`)
    expect(api.decideGenieOneEvalPattern).not.toHaveBeenCalled()
    await click("g1e-review-card-reject-confirm")
    expect(api.decideGenieOneEvalPattern).toHaveBeenCalledWith(SCOPE_ID, PATTERN, { decision: "reject", reason: REASON })
    expect(text("g1e-review-card-decision")).toBe(`Rejected by <user> · ${formatAbsolute(AT)}`)
    expect(text("g1e-review-card-rejected-note")).toBe("New runs skip this pattern. The next generation retires its questions.")
    expect(text("g1e-review-card-reason")).toBe(REASON)
    expect(q("g1e-review-card-reject-form")).toBeNull()
  })

  it("wi_m3g_17 a blank reason is sent as none, and cancel sends nothing", async () => {
    api.decideGenieOneEvalPattern.mockResolvedValue(rejected(null))
    await render(<ReviewCard {...props()} />)
    await click("g1e-review-card-reject")
    await click("g1e-review-card-reject-cancel")
    expect(q("g1e-review-card-reject-form")).toBeNull()
    expect(api.decideGenieOneEvalPattern).not.toHaveBeenCalled()
    await click("g1e-review-card-reject")
    await typeReason("   ")
    await click("g1e-review-card-reject-confirm")
    expect(api.decideGenieOneEvalPattern).toHaveBeenCalledWith(SCOPE_ID, PATTERN, { decision: "reject", reason: null })
    expect(q("g1e-review-card-reason")).toBeNull()
  })

  it("wi_m3g_17 a card's decision starts from its stored record only", async () => {
    await render(<ReviewCard {...props({ ...NEEDS_CARD, decision: patternDecision() })} />)
    expect(text("g1e-review-card-decision")).toBe(`Rejected by <user> · ${formatAbsolute(AT)}`)
    expect(text("g1e-review-card-reason")).toBe(REASON)
    await tearDown(); setUp()
    await render(<ReviewCard {...props({ ...NEEDS_CARD, decision: patternDecision({ decision: "edit", reason: null }) })} />)
    expect(text("g1e-review-card-decision")).toBe(`Marked for edit by <user> · ${formatAbsolute(AT)}`)
    expect(q("g1e-review-card-rejected-note")).toBeNull()
  })

  it.each([
    ["another decision", { built: true, data: patternDecision({ decision: "reject", reason: null }) }],
    ["another pattern", { built: true, data: patternDecision({ decision: "approve", reason: null, pattern_id: CORROBORATED_CARD.pattern_id }) }],
    ["another scope", { built: true, data: patternDecision({ decision: "approve", reason: null, scope_id: "other" }) }],
    ["a reason never sent", { built: true, data: patternDecision({ decision: "approve" }) }],
    ["no decider", { built: true, data: patternDecision({ decision: "approve", reason: null, decided_by: "" }) }],
    ["no body", { built: true, data: null }],
  ])("wi_m3g_17 a reply with %s doesn't confirm the decision: nothing shown as decided and no re-send", async (_label, reply) => {
    api.decideGenieOneEvalPattern.mockResolvedValue(reply)
    const p = props()
    await render(<ReviewCard {...p} />)
    await click("g1e-review-card-approve")
    expect(text("g1e-review-card-decision")).toBe(WAITING_NOT_REVIEWED_TEXT)
    expect(q("g1e-review-card-saved")).toBeNull()
    expect(q("g1e-review-card-failed")!.textContent).toContain(DECISION_UNCONFIRMED_TEXT)
    expect([isDisabled("g1e-review-card-approve"), isDisabled("g1e-review-card-reject")]).toEqual([true, true])
    await click("g1e-review-card-reload")
    expect(p.onReload).toHaveBeenCalledOnce()
    expect(api.decideGenieOneEvalPattern).toHaveBeenCalledOnce()
  })

  it("wi_m3g_17 a failed decision keeps the stored one and never shows upstream text", async () => {
    const cases: [unknown, string, boolean][] = [
      [apiError(502, { detail: "Saving the decision failed: RuntimeError" }, "upstream secret detail"), DECISION_UNCONFIRMED_TEXT, true],
      [apiError(500, null, "boom detail"), DECISION_UNCONFIRMED_TEXT, true],
      [apiError(400, null, "boom detail"), DECISION_FAILED_TEXT, false],
      [apiError(404), DECISION_NOT_FOUND_TEXT, false],
      [new TypeError("network down detail"), DECISION_UNCONFIRMED_TEXT, true],
    ]
    for (const [error, shown, closed] of cases) {
      api.decideGenieOneEvalPattern.mockRejectedValueOnce(error)
      // Pre-walk 4.2: a stored approve can still be rejected (a rejected one can't be approved again).
      await render(<ReviewCard {...props({ ...NEEDS_CARD, decision: patternDecision({ decision: "approve", reason: null }) })} />)
      await click("g1e-review-card-reject")
      await click("g1e-review-card-reject-confirm")
      expect(q("g1e-review-card-failed")?.querySelector("p")?.textContent).toBe(shown)
      expect(!!q("g1e-review-card-reload")).toBe(closed)
      expect(text("g1e-review-card-decision")).toBe(`Approved by <user> · ${formatAbsolute(AT)}`)
      expect(isDisabled("g1e-review-card-reject-confirm")).toBe(closed)
      expect(document.body.textContent).not.toMatch(/secret detail|boom detail|network down detail|RuntimeError/)
      await tearDown(); setUp()
    }
  })

  it("pre-walk 4.2: once a pattern is rejected, its Approve is off, stored or just decided", async () => {
    await render(<ReviewCard {...props({ ...NEEDS_CARD, decision: patternDecision() })} />)
    expect(isDisabled("g1e-review-card-approve")).toBe(true)
    await tearDown(); setUp()
    api.decideGenieOneEvalPattern.mockResolvedValue(rejected(null))
    await render(<ReviewCard {...props()} />)
    expect(isDisabled("g1e-review-card-approve")).toBe(false)
    await click("g1e-review-card-reject")
    await click("g1e-review-card-reject-confirm")
    expect(isDisabled("g1e-review-card-approve")).toBe(true)
  })

  it("wi_m3g_17 a 403 on a decision goes to the shared no-access state", async () => {
    api.decideGenieOneEvalPattern.mockRejectedValue(apiError(403))
    const p = props()
    await render(<ReviewCard {...p} />)
    await click("g1e-review-card-approve")
    expect(p.onForbidden).toHaveBeenCalledOnce()
    expect(text("g1e-review-card-decision")).toBe(WAITING_NOT_REVIEWED_TEXT)
  })

  it("wi_m3g_17 a 501 says review isn't built and closes the buttons", async () => {
    api.decideGenieOneEvalPattern.mockResolvedValue({ built: false })
    await render(<ReviewCard {...props()} />)
    await click("g1e-review-card-approve")
    expect(text("g1e-review-card-failed")).toBe(REVIEW_NOT_BUILT_TEXT)
    expect(isDisabled("g1e-review-card-approve")).toBe(true)
  })

  it("wi_m3g_17 a reply after the card is gone changes nothing", async () => {
    const reply = deferred<unknown>()
    api.decideGenieOneEvalPattern.mockReturnValue(reply.promise)
    const errors = vi.spyOn(console, "error").mockImplementation(() => {})
    await render(<ReviewCard {...props()} />)
    await click("g1e-review-card-approve")
    await tearDown(); setUp()
    reply.resolve(approved())
    await flush()
    expect(errors).not.toHaveBeenCalled()
    errors.mockRestore()
  })

  it("wi_m3g_17 a card's upstream text renders as text and wraps", async () => {
    const odd = "<img src=x onerror=alert(1)>" + "y".repeat(200)
    const inventory = PATTERN_CARD_EXAMPLE.expected_inventory!.map((line) => (line.kind === "read" ? { ...line, ref: odd } : line))
    await render(<ReviewCard {...props({ ...NEEDS_CARD, question: odd, restatement: odd, expected_inventory: inventory })} />)
    await click("g1e-review-card-toggle")
    for (const el of [q("g1e-review-card-question")!, q("g1e-review-card-means")!, qa("g1e-review-card-line")[1].children[1] as HTMLElement]) {
      expect(el.textContent).toContain(odd)
      expect(el.querySelector("img")).toBeNull()
      expect(el.className.split(" ")).toEqual(expect.arrayContaining(["min-w-0", "wrap-anywhere"]))
    }
  })
})
