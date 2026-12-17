import { describe, expect, it } from "vitest"
import type { BenchmarkItem, RouteAssetRef } from "@/types"
import { figuresOf, versionDiffOf } from "./benchmark-view"

const SCOPE = "finance-sales"
const AGENT_A = "01f0aaaabbbbccccddddeeeeffff0000"
const AGENT_B = "01f0aaaabbbbccccddddeeeeffff1111"
const DASHBOARD = "01f0aaaabbbbccccddddeeeeffff2222"

let seq = 0
function keyed(refs: RouteAssetRef[]): BenchmarkItem {
  seq += 1
  return {
    item_id: `item${seq}`, scope_id: SCOPE, scope_version: 2, benchmark_version: 1,
    question: `Question ${seq}?`, restatement: `Means ${seq}`,
    item_kind: "keyed", expect: "answer", turns: [], personas: {},
    golden_route: { asset_refs: refs } as unknown as BenchmarkItem["golden_route"],
    key_strength: "governed", provenance: { schema_version: 1, origin: "generated", source: null },
    pattern_id: "revenue.net:aggregation", qualification: { state: "qualified", reasons: [] } as unknown as BenchmarkItem["qualification"],
    holdout: false, review: "auto_qualified", retired_reason: null,
  } as BenchmarkItem
}

const labelsOf = (items: BenchmarkItem[]) => figuresOf(items).coverage.rows.map((r) => ({ key: r.key, label: r.label, code: r.code }))

describe("Compare uses definitions, not refreshed values or review metadata", () => {
  const sources: RouteAssetRef[] = [{ kind: "table", ref: "sales" }, { kind: "table", ref: "refunds" }]
  const base = keyed(sources)
  const route = { ...base.golden_route!, kind: "table_sql" as const, sql: "SELECT gross",
    measure: "Gross", group_by: ["region", "year"], accepted_sources: sources,
    filters: [{ dimension: "year", op: "in" as const, values: ["2025", "2026"] }] }
  const correction = { expected_answer: "Gross", expected_facts: ["1", "2"], expected_sources: null,
    corrected_by: "Ana", corrected_at: "2026-11-01" }
  const before = { ...base, golden_route: route, correction }

  it("returns an unknown count, never an empty change list, for withheld definitions", () => {
    const comparison = versionDiffOf([before], [{ ...before, restatement: "" }], true)
    expect(comparison.changed).toBeNull()
    expect(comparison.fields.size).toBe(0)
  })

  it.each<[string, Partial<BenchmarkItem>]>([
    ["measure", { golden_route: { ...route, measure: "Net" } }],
    ["source", { golden_route: { ...route, accepted_sources: [sources[0]] } }],
    ["filter", { golden_route: { ...route, filters: [{ ...route.filters[0], values: ["2026"] }] } }],
    ["meaning", { restatement: "Sales after refunds" }],
    ["expected response", { expect: "partial" }],
    ["persona", { personas: { east: { expect: "refusal" } } }],
    ["facts", { correction: { ...correction, expected_facts: ["3"] } }],
    ["explicitly cleared sources", { correction: { ...correction, expected_sources: [] } }],
  ])("identifies a change to %s in either direction", (_label, edit) => {
    const after = { ...before, ...edit }
    expect(versionDiffOf([before], [after]).changed).toEqual([after])
    expect(versionDiffOf([after], [before]).changed).toEqual([before])
  })

  it("ignores refreshed previews, reviewer stamps and reordering within sets", () => {
    const after = { ...before, benchmark_version: 2, review: "reviewed" as const,
      qualification: { ...before.qualification, key_at_generate: {
        columns: [], row_count: 1, rows_sample: [[555]], rows_hash: "fresh", executed_at: "now",
      } },
      golden_route: { ...route, asset_refs: [...sources].reverse(), group_by: [...route.group_by].reverse(),
        filters: [{ ...route.filters[0], values: ["2026", "2025"] }] },
      correction: { ...correction, expected_facts: ["2", "1"], corrected_by: "Ben", corrected_at: "2026-12-02" } }
    expect(versionDiffOf([before], [after]).changed).toEqual([])
  })
})

describe("coverage row labels (AC-WI-UX2-13.16, B2)", () => {
  it("a table or metric view reads by its name, never its three-part path", () => {
    const rows = labelsOf([
      keyed([{ kind: "table", ref: "main.sales.orders" }]),
      keyed([{ kind: "metric_view", ref: "main.finance.mv_revenue" }]),
    ])
    expect(rows.map((r) => r.label).sort()).toEqual(["mv_revenue", "orders"])
    expect(rows.every((r) => r.code)).toBe(true)
  })

  it("a Genie Agent reads as the Plan names it, numbered when several, never by its ID", () => {
    const rows = labelsOf([
      keyed([{ kind: "genie_agent", ref: AGENT_A }]),
      keyed([{ kind: "genie_agent", ref: AGENT_B }]),
    ])
    expect(rows.map((r) => r.label)).toEqual(["Via a Genie Agent (1 of 2)", "Via a Genie Agent (2 of 2)"])
    expect(rows.some((r) => r.code)).toBe(false)
  })

  it("an agent is named when a question's other ref reads it, not only when its first ref does", () => {
    const rows = labelsOf([
      keyed([{ kind: "table", ref: "main.sales.orders" }, { kind: "genie_agent", ref: AGENT_A }]),
      keyed([{ kind: "genie_agent", ref: AGENT_A }]),
    ])
    expect(rows.find((r) => r.key === AGENT_A)?.label).toBe("Via a Genie Agent")
  })

  it("a dashboard reads in words by its kind, never its ID", () => {
    const rows = labelsOf([keyed([{ kind: "dashboard", ref: DASHBOARD }])])
    expect(rows).toEqual([{ key: DASHBOARD, label: "A dashboard", code: false }])
  })

  it("a ref kind that can't be named reads in words by kind, never raw", () => {
    const rows = labelsOf([keyed([{ kind: "space", ref: "opaque-ref-7" } as unknown as RouteAssetRef])])
    expect(rows).toEqual([{ key: "opaque-ref-7", label: "An asset", code: false }])
  })
})
