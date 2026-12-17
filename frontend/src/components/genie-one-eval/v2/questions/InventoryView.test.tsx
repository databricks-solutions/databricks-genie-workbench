// @vitest-environment jsdom
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it } from "vitest"
import type { InventoryLine, InventoryRow } from "@/types"
import { INVENTORY_NOT_RECORDED_TEXT, InventoryView } from "./InventoryView"

const line = (over: Partial<InventoryLine>): InventoryLine => ({
  kind: "read", ref: null, asset_kind: null, columns: [], row_count: null, sql: null, measure: null, group_by: [],
  time_grain: null, behaviour: null, values: [], ...over,
})

const row = (over: Partial<InventoryRow>): InventoryRow => ({
  group: "looked", kind: "read", expected: null, observed: null, grade: "matched", check_id: null, reason: null,
  uncalibrated: false, ...over,
})

const EXPECTED_QUERY = line({ kind: "query", sql: "SELECT net FROM main.finance.mv_revenue", measure: "net revenue", group_by: ["quarter"], time_grain: "quarter" })
const OBSERVED_QUERY = line({ kind: "query", sql: "SELECT amount FROM main.finance.fct_invoices_v1" })

const ROWS: InventoryRow[] = [
  row({ group: "said", kind: "fact", expected: line({ kind: "fact", columns: ["region", "net"], row_count: 2 }),
    observed: line({ kind: "fact", columns: ["region", "net"], row_count: 2, values: ["3.9%"] }), grade: "missing",
    check_id: "rows_match", reason: "rows_differ" }),
  row({ group: "said", kind: "behaviour", expected: line({ kind: "behaviour", behaviour: "answer" }),
    observed: line({ kind: "behaviour", behaviour: "answer" }), grade: "matched", check_id: "understood", uncalibrated: true }),
  row({ group: "looked", kind: "read", expected: line({ ref: "mv_revenue", asset_kind: "metric_view" }),
    observed: line({ ref: "mv_revenue", asset_kind: "metric_view" }), grade: "matched", check_id: "citation_match" }),
  row({ group: "looked", kind: "read", observed: line({ ref: "fct_invoices_v1", asset_kind: "table" }), grade: "extra",
    check_id: "deprecated_cited", reason: "deprecated_cited" }),
  row({ group: "looked", kind: "snippet", observed: line({ kind: "snippet", ref: "snip-1" }), grade: "not_checked",
    reason: "shown_only" }),
  row({ group: "did", kind: "query", expected: EXPECTED_QUERY, observed: OBSERVED_QUERY, grade: "missing",
    check_id: "rows_match", reason: "rows_differ" }),
]

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

async function render(rows: InventoryRow[], state: "right" | "wrong" | "not_evaluable" | "not_asked" = "wrong") {
  await act(async () => root.render(<InventoryView rows={rows} state={state} />))
}
const q = (testId: string) => host.querySelector(`[data-testid="${testId}"]`)
const qa = (testId: string) => [...host.querySelectorAll(`[data-testid="${testId}"]`)]
const click = (el: Element | null) => act(async () => (el as HTMLElement).click())

describe("wi_ux2_21 the answer inventory (AC-WI-UX2-21.2)", () => {
  it("wi_ux2_21 each line shows what was expected, what Genie One did, its grade and the check behind it, grouped said, looked, did", async () => {
    await render(ROWS)

    expect(qa("g1e-inventory-group").map((g) => g.textContent)).toEqual(["What it said", "Where it looked", "What it did"])
    const [fact] = qa("g1e-inventory-line")
    expect(fact.getAttribute("data-grade")).toBe("missing")
    expect(fact.querySelector("[data-testid='g1e-inventory-grade']")?.getAttribute("aria-label")).toBe("Missing or wrong")
    expect(fact.querySelector("[data-testid='g1e-inventory-checked-by']")?.textContent).toContain("Answer")
    expect(fact.querySelector("[data-testid='g1e-inventory-expected']")?.textContent).toContain("region, net")
    expect(fact.querySelector("[data-testid='g1e-inventory-observed']")?.textContent).toContain("3.9%")
  })

  it("wi_ux2_21 the summary counts the grades: matched, missing or wrong, extra, not checked", async () => {
    await render(ROWS)

    expect(q("g1e-inventory-summary")?.textContent).toBe("✓ 2 matched✕ 2 missing or wrong+ 1 extra? 1 not checked")
  })

  it("labels a cited agent separately from an observed handoff, without changing the recorded grades", async () => {
    const agent = line({ kind: "agent", asset_kind: "genie_agent", ref: "finance" })
    const expected = row({ group: "did", kind: "agent", expected: agent })
    await render([
      { ...expected, observed: { ...agent, observed_by: "citation" }, grade: "not_checked" },
      { ...expected, observed: { ...agent, observed_by: "handoff" }, check_id: "route_match" },
      { ...expected, grade: "missing" },
    ])
    const rows = qa("g1e-inventory-line")
    expect(rows.map((r) => r.querySelector("th")?.textContent)).toEqual(["Cited agent", "Handed to", "Handed to"])
    expect(rows.map((r) => r.getAttribute("data-grade"))).toEqual(["not_checked", "matched", "missing"])
    expect(rows[2].querySelector("[data-testid='g1e-inventory-observed']")?.textContent).toBe("no handoff recorded")
  })

  it("wi_ux2_21 an empty inventory renders nothing", async () => {
    await render([])

    expect(q("g1e-inventory")).toBeNull()
  })
})

describe("wi_ux2_21 the overall checks (api 1.59)", () => {
  const CHECK = (ref: string, values: string[] = []) => line({ kind: "check", ref, values })
  const OVERALL: InventoryRow[] = [
    row({ group: "overall", kind: "check", expected: null, observed: CHECK("consistency"), grade: "matched", check_id: "consistency" }),
    row({ group: "overall", kind: "check", expected: null, observed: CHECK("rubric:r-0123456789ab", ["Names the period"]),
      grade: "missing", check_id: "rubric:r-0123456789ab", reason: "rule_not_met", uncalibrated: true }),
    row({ group: "overall", kind: "check", expected: null, observed: CHECK("freshness"), grade: "not_checked",
      check_id: "freshness", reason: "no_signal" }),
  ]

  it("wi_ux2_21 an overall check is its own row under Other checks, graded from its outcome, its rubric rule in words", async () => {
    await render([...ROWS, ...OVERALL])

    expect(qa("g1e-inventory-group").map((g) => g.textContent)).toEqual(["What it said", "Where it looked", "What it did", "Other checks"])
    const overall = qa("g1e-inventory-line").filter((r) => r.getAttribute("data-kind") === "check")
    expect(overall.map((r) => r.getAttribute("data-grade"))).toEqual(["matched", "missing", "not_checked"])
    expect(overall[1].textContent).toContain("Names the period")
    expect(overall[1].textContent).toContain("Rule")
    // JUDGE-1 (api 1.195): an older row's uncalibrated flag shows no pill; the rule's verdict stands on its own
    expect(overall[1].querySelector("[data-testid='g1e-inventory-uncalibrated']")).toBeNull()
    expect(overall[2].querySelector("[data-testid='g1e-inventory-checked-by']")?.textContent).toContain("Freshness")
  })

  it("wi_ux2_21 the folded right answer counts an overall check among the lines it matched", async () => {
    await render([...ROWS.filter((r) => r.grade === "matched"), OVERALL[0]], "right")

    expect(q("g1e-inventory-folded")?.textContent).toContain("3 of 3 lines matched")
  })
})

describe("wi_ux2_21 snippets and hidden assets (AC-WI-UX2-21.4, 21.5)", () => {
  it("wi_ux2_21 a snippet is shown as returned, graded not checked and never as a source", async () => {
    await render(ROWS)

    const snippet = qa("g1e-inventory-line").find((r) => r.getAttribute("data-kind") === "snippet")
    expect(snippet?.getAttribute("data-grade")).toBe("not_checked")
    expect(snippet?.querySelector("[data-testid='g1e-inventory-grade']")?.getAttribute("aria-label")).toBe("Not checked")
    expect(snippet?.querySelector("[data-testid='g1e-inventory-checked-by']")?.textContent).toBe("shown as returned, not graded")
  })

  it("wi_ux2_21 an asset the viewer can't read: its line and grade show, its names and values don't", async () => {
    await render([row({ group: "looked", kind: "read", observed: line({ ref: "fct_refunds", asset_kind: "table" }),
      grade: "extra", check_id: "deprecated_cited", reason: "no_access:grant-7" })])

    const hidden = q("g1e-inventory-line")
    // The generic term and why, never "Hidden" alone and never the name.
    expect(hidden?.querySelector("[data-testid='g1e-inventory-observed']")?.textContent).toBe("an asset · No read access")
    expect(hidden?.textContent).not.toContain("fct_refunds")
    expect(hidden?.querySelector("[data-testid='g1e-inventory-grade']")?.getAttribute("aria-label")).toBe("Extra")
  })
})

describe("wi_ux2_21 folded and not evaluable (AC-WI-UX2-21.5)", () => {
  it("wi_ux2_21 a right answer folds to n of n lines matched, and a button opens the lines", async () => {
    const right = ROWS.filter((r) => r.grade !== "missing" && r.grade !== "extra" && r.grade !== "not_checked")
    await render(right, "right")

    expect(q("g1e-inventory-folded")?.textContent).toContain("2 of 2 lines matched")
    expect(q("g1e-inventory-table")).toBeNull()

    await click(q("g1e-inventory-open"))

    expect(q("g1e-inventory-table")).not.toBeNull()
    expect(q("g1e-inventory-open")?.textContent).toBe("Hide what the answer used")
  })

  it("wi_ux2_21 a not-evaluable question shows the expected side alone, without grades", async () => {
    await render(ROWS, "not_evaluable")

    expect(qa("g1e-inventory-expected").length).toBeGreaterThan(0)
    expect(qa("g1e-inventory-observed")).toHaveLength(0)
    expect(qa("g1e-inventory-grade")).toHaveLength(0)
    expect(host.textContent).not.toContain("Genie One")
  })
})

describe("wi_ux2_21 no calibration pill, and SQL (JUDGE-1, AC-WI-UX2-21.2)", () => {
  it("judge1 an AI-judge grade carries no calibration pill, even where an older reply flags it", async () => {
    await render(ROWS)

    expect(qa("g1e-inventory-uncalibrated")).toHaveLength(0)
    expect(host.textContent?.toLowerCase()).not.toContain("calibrat")
  })

  it("wi_ux2_21 a query's SQL is only shown behind Show SQL", async () => {
    await render(ROWS)

    expect(host.textContent).not.toContain("SELECT net FROM")
    await click(qa("g1e-inventory-sql-toggle")[0])
    expect(host.textContent).toContain("SELECT net FROM main.finance.mv_revenue")
  })

  it("pre-walk review 2 M13: an answer with no inventory says it wasn't recorded, as the workspace does; an unasked one shows nothing", async () => {
    await render([], "wrong")
    expect(q("g1e-inventory-unrecorded")).not.toBeNull()
    expect(q("g1e-inventory-unrecorded")?.textContent).toBe(INVENTORY_NOT_RECORDED_TEXT)
    await render([], "not_asked")
    expect(q("g1e-inventory-unrecorded")).toBeNull()
    expect(q("g1e-inventory")).toBeNull()
  })
})

describe("lane Q26i (walk 3 W3-3): the overall checks the rows made unnecessary say so", () => {
  const NOT_NEEDED = "Not needed: the reference query's rows decided this answer"
  const overall = (check_id: string) => row({ group: "overall", kind: "check", expected: null, observed: null,
    grade: "not_checked", check_id, reason: "no_expected_facts" })
  const checkedBy = (id: string) => qa("g1e-inventory-line").find((l) => l.textContent?.includes(id === "correctness" ? "Correctness" : "Context sufficiency"))
    ?.querySelector("[data-testid='g1e-inventory-checked-by']")?.textContent

  it("Correctness and Context sufficiency read Not needed beside a decided row check", async () => {
    await render([ROWS[0], overall("correctness"), overall("context_sufficiency")])
    expect(checkedBy("correctness")).toBe(`Correctness · ${NOT_NEEDED}`)
    expect(checkedBy("context_sufficiency")).toBe(`Context sufficiency · ${NOT_NEEDED}`)
  })

  it("with no decided row check, Correctness says the question has no expected facts", async () => {
    await render([row({ ...ROWS[0], grade: "not_checked", reason: "no_sql_reference_empty" }), overall("correctness")])
    expect(checkedBy("correctness")).toBe("Correctness · The question has no expected facts to check against.")
  })
})
