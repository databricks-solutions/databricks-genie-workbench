import { describe, expect, it } from "vitest"
import type { PlanCell } from "@/types"
import { PLAN_CELLS, costEstimate } from "../fixtures-m3"
import { glossaryEntry } from "@/lib/genie-one-eval-glossary"
import { questionShapeText } from "@/lib/genie-one-eval-scope"
import { displayProblems } from "@/lib/genie-one-eval-display"
import {
  GENERATING_NOW_TEXT, GRID_EXPLAINER_TEXT, SEE_PROGRESS_TEXT, SHAPE_ORDER, VALUES_UNREAD_REASON_TEXT,
  alsoKindsOf, columnTotalsOf, coverageGapText, coverageLineText, coverageOf, forecastOf, gridOf, gridTotalOf, isGridCell, limitText,
  modelCallsSentence, planTotalOf, plannedTopicsOf, rowTotalsOf, slotKey, splitCount, valuesUnreadText, withSplitTotal,
} from "./plan-view"
import { isActiveGenerateRun } from "./usePlanRun"

/** A cell with the given count and use weight; the rest is the fixture's. */
const cell = (over: Partial<PlanCell> & { count: number; use?: number }): PlanCell => {
  const { count, use = 0.1, ...rest } = over
  return { ...PLAN_CELLS[0], cell_id: `c-${Math.random()}`, target_count: count, weight: { ...PLAN_CELLS[0].weight, use }, ...rest }
}
const sum = (xs: readonly number[]) => xs.reduce((a, b) => a + b, 0)

describe("G4 ground truth forecast", () => {
  const distribution = (cells: PlanCell[]) => forecastOf(cells).map(({ word, count }) => [word, count])
  it.each([[5, 5], [9, 1], [6, 6]])("shows %i Defined and %i Inferred, independently of order", (d, i) => {
    const cells = [cell({ count: d, forecast_strength: "defined" }), cell({ count: i, forecast_strength: "inferred" })]
    expect(distribution(cells)).toEqual([["defined", d], ["inferred", i]])
    expect(distribution([...cells].reverse())).toEqual([["defined", d], ["inferred", i]])
  })

  it("combines stored aliases, counts a cross choice once and never treats a behavior check as weak ground truth", () => {
    const cells = [
      cell({ count: 1, forecast_strength: "trusted" }), cell({ count: 2, forecast_strength: "certified" }),
      cell({ count: 3, forecast_strength: "governed" }), cell({ count: 4, forecast_strength: "corroborated" }),
      cell({ count: 5, route_type: "cross_asset", forecast_strength: "inferred", cross: { second: "a.b.c", shared: "name" } }),
      cell({ count: 6, route_type: "agent_handoff", forecast_strength: "routing" }), cell({ count: 7, forecast_strength: "draft" }),
      cell({ count: 8, forecast_strength: null as unknown as PlanCell["forecast_strength"] }),
      cell({ count: 0, forecast_strength: "defined" }),
      ...(["out_of_scope", "ambiguous", "follow_up", "persona"] as const).map((route_type) => cell({ count: 9, route_type })),
    ]
    expect(distribution(cells)).toEqual([["certified", 6], ["inferred", 9], ["handoff", 6], ["not_scored", 7], [null, 8]])
    expect(distribution(cells.map((c) => ({ ...c, target_count: 0 })))).toEqual([])
  })

  it("preserves every selected unit through slot splits, including zero and odd totals", () => {
    const cells = [cell({ count: 1, forecast_strength: "defined" }), cell({ count: 1, forecast_strength: "inferred" })]
    for (let n = 0; n <= 50; n++) {
      const split = withSplitTotal(cells, [0, 1], n)
      const parts = forecastOf(split)
      expect(parts.map(({ count }) => count)).toEqual([Math.ceil(n / 2), Math.floor(n / 2)].filter(Boolean))
      expect(sum(parts.map(({ count }) => count!))).toBe(n)
      expect(gridTotalOf(split)).toBe(n)
    }
  })

  it("never gives an unread target a zero or partial quantity, even for a single level", () => {
    const unread = cell({ count: null as unknown as number, forecast_strength: "defined" })
    const selected = cell({ count: 6, forecast_strength: "defined" })
    expect(distribution([unread])).toEqual([["defined", null]])
    expect(distribution([unread, selected])).toEqual([["defined", null]])
    expect(planTotalOf([unread, selected])).toBeNull()
  })

  it("only uses distinct, selected combinations; no invented aggregation, SQL, filter values, seed text or IDs", () => {
    const revenue = cell({ count: 2 })
    const cells = [
      cell({ count: 0, measure: "margin" }), cell({ count: 3, measure: "ignore_me", route_type: "follow_up" }),
      cell({ count: 2, measure: "SUM(gross)", group_by: ["raw"] }),
      cell({ count: 2, measure: "main.demo.private" }), cell({ count: 3, measure: PLAN_CELLS[1].asset_ref }),
      revenue, { ...revenue, cell_id: "another" },
      cell({ count: 4, measure: "freight", shape: "aggregation", time_grain: null, group_by: ["ship_mode"] }),
    ]
    expect(plannedTopicsOf(cells)).toEqual(["Net revenue by region (quarterly comparison)", "Freight by ship mode"])
    expect(plannedTopicsOf([...cells, ...["tax", "sold", "returns"].map((measure) => cell({ count: 1, measure }))])).toHaveLength(3)
    expect(plannedTopicsOf([])).toEqual([])
  })

  it("can name an actual lookup without a measure and only describes ratios for a ratio cell", () => {
    const lookup = cell({ count: 1, asset_ref: "a.b.sales_orders", measure: null, group_by: [], shape: "lookup", time_grain: null })
    const grouped = cell({
      count: 1, shape: "aggregation", route_type: "cross_asset", time_grain: null,
      cross: { kind: "grouped_by", second: "a.b.locations", shared: "city" },
    })
    const ratio = { ...grouped, cross: { second: "a.b.items", shared: "region", second_measure: "order" } }
    expect(plannedTopicsOf([lookup, grouped, ratio])).toEqual([
      "Sales orders (lookup)", "Net revenue by region", "Net revenue per order by region",
    ])
  })

  it("distinguishes an explicitly unset cap from one the screen did not read", () => {
    expect(limitText({ asks: null, model_calls: 500 }, costEstimate())).toBe("Limits: 60 asks (no limit set) · up to 244 of 500 model calls.")
    expect(limitText(null, null)).toBe("Limits: asks (limit unknown) · model calls (limit unknown).")
    expect(limitText({ asks: 2000, model_calls: null }, null)).toBe("Limits: 2000 asks · model calls (no limit set).")
  })

  it("never substitutes zero for an unknown repeat, persona count or repair limit", () => {
    const line = modelCallsSentence(costEstimate({
      repeats: NaN, personas: NaN, model_calls: { ...costEstimate().model_calls, repair: undefined },
    }))
    expect(line).toContain("Not counted")
    expect(line).not.toMatch(/at most 94|up to 0|0 repeats|0 personas|×/)
  })
})

describe("splitCount: a slot's total across its cells (AC-WI-UX2-11.28)", () => {
  it("the parts always sum to the total exactly", () => {
    const shapes = [[4, 3], [1, 1, 1], [0, 0, 0], [7], [2, 9, 0, 5], [0, 4]]
    for (const counts of shapes) {
      for (let total = 0; total <= 40; total++) {
        const parts = splitCount(counts.map((n) => cell({ count: n })), total)
        expect(sum(parts), `${counts} → ${total}`).toBe(total)
        expect(parts.every((p) => Number.isInteger(p) && p >= 0)).toBe(true)
      }
    }
  })

  it("is proportional to the current counts, largest remainder first", () => {
    // 10 over 4 and 3: 5.71 and 4.29 floor to 5 and 4; the spare question goes to the larger remainder.
    expect(splitCount([cell({ count: 4 }), cell({ count: 3 })], 10)).toEqual([6, 4])
    // An exact share needs no remainder: the counts are kept as they were.
    expect(splitCount([cell({ count: 4 }), cell({ count: 3 })], 7)).toEqual([4, 3])
  })

  it("breaks equal remainders by cell order", () => {
    expect(splitCount([cell({ count: 1 }), cell({ count: 1 })], 1)).toEqual([1, 0])
    expect(splitCount([cell({ count: 1 }), cell({ count: 1 }), cell({ count: 1 })], 2)).toEqual([1, 1, 0])
  })

  it("is deterministic and never changes its cells", () => {
    const cells = [cell({ count: 2, cell_id: "a" }), cell({ count: 5, cell_id: "b" }), cell({ count: 1, cell_id: "c" })]
    const before = JSON.stringify(cells)
    const first = splitCount(cells, 9)
    expect(splitCount(cells, 9)).toEqual(first)
    expect(JSON.stringify(cells)).toBe(before)
  })

  it("with every count 0, splits by weight.use, the heavier first on a tie, then cell order", () => {
    // 1 : 3 of 4 is exact: 1 and 3.
    expect(splitCount([cell({ count: 0, use: 1 }), cell({ count: 0, use: 3 })], 4)).toEqual([1, 3])
    // 1 : 3 of 2 is 0.5 and 1.5: the remainder goes to the heavier weight, not the earlier cell.
    expect(splitCount([cell({ count: 0, use: 1 }), cell({ count: 0, use: 3 })], 2)).toEqual([0, 2])
  })

  it("with every count and weight 0, splits evenly, the spare to the earlier cells", () => {
    expect(splitCount([cell({ count: 0, use: 0 }), cell({ count: 0, use: 0 }), cell({ count: 0, use: 0 })], 4)).toEqual([2, 1, 1])
  })

  it("a single cell takes the whole total, and a total of 0 zeroes every cell", () => {
    expect(splitCount([cell({ count: 7 })], 3)).toEqual([3])
    expect(splitCount([cell({ count: 0 })], 0)).toEqual([0])
    expect(splitCount([cell({ count: 4 }), cell({ count: 3 })], 0)).toEqual([0, 0])
  })

  it("no cells, no parts", () => {
    expect(splitCount([], 5)).toEqual([])
  })
})

describe("withSplitTotal: a slot's edit lands on its own cells only", () => {
  it("replaces the counts at the given indexes and leaves every other cell as it was", () => {
    const cells = [cell({ count: 4, cell_id: "a" }), cell({ count: 9, cell_id: "x" }), cell({ count: 2, cell_id: "b" })]
    const next = withSplitTotal(cells, [0, 2], 9)
    expect(next.map((c) => [c.cell_id, c.target_count])).toEqual([["a", 6], ["x", 9], ["b", 3]])
    expect(cells[0].target_count).toBe(4)
  })
})

describe("gridOf: the grid holds answer-keyed cells, one slot per asset and shape (AC-WI-UX2-11.28)", () => {
  const oos = (asset: string) => cell({ count: 2, asset_ref: asset, route_type: "out_of_scope" })

  it("keeps the answer routes in the grid and the Also routes out of it", () => {
    expect(isGridCell(cell({ count: 1, route_type: "table_sql" }))).toBe(true)
    expect(isGridCell(cell({ count: 1, route_type: "cross_asset" }))).toBe(true)
    expect(isGridCell(oos("main.demo.a"))).toBe(false)
    expect(isGridCell(cell({ count: 1, route_type: "follow_up" }))).toBe(false)
    expect(isGridCell(cell({ count: 1, route_type: "persona" }))).toBe(false)
    expect(isGridCell(cell({ count: 1, route_type: "ambiguous" }))).toBe(false)
  })

  it("a slot holds every cell of its asset and shape, and an asset with only Also cells has no row", () => {
    const cells = [
      cell({ count: 4, asset_ref: "main.demo.a", shape: "lookup", route_type: "metric_view" }),
      oos("main.demo.only_oos"),
      cell({ count: 2, asset_ref: "main.demo.a", shape: "lookup", route_type: "table_sql" }),
      cell({ count: 5, asset_ref: "main.demo.b", shape: "top_n", route_type: "table_sql" }),
    ]
    const grid = gridOf(cells)
    expect(grid.rows).toEqual(["main.demo.a", "main.demo.b"])
    expect(grid.slots.get(slotKey("main.demo.a", "lookup"))).toEqual([0, 2])
    expect(grid.slots.has(slotKey("main.demo.only_oos", "lookup"))).toBe(false)
    expect(rowTotalsOf(grid, cells).get("main.demo.a")).toBe(6)
    expect(columnTotalsOf(grid, cells).get("lookup")).toBe(6)
    expect(columnTotalsOf(grid, cells).get("top_n")).toBe(5)
  })

  it("a cell whose route the contract doesn't name stays in the grid, locked, never dropped", () => {
    const cells = [cell({ count: 3, route_type: "sql_v2" as PlanCell["route_type"] })]
    expect(isGridCell(cells[0])).toBe(true)
    expect(gridOf(cells).rows).toEqual([cells[0].asset_ref])
  })
})

describe("alsoKindsOf: the Also line's kinds, each over all its cells (AC-WI-UX2-11.30)", () => {
  it("counts out-of-scope, ambiguous and follow-up conversations, each over every cell of its route", () => {
    const cells = [
      cell({ count: 4, asset_ref: "main.demo.a", route_type: "out_of_scope" }),
      cell({ count: 1, asset_ref: "main.demo.b", route_type: "out_of_scope" }),
      cell({ count: 3, route_type: "ambiguous" }),
      cell({ count: 2, route_type: "follow_up" }),
      cell({ count: 9, route_type: "metric_view" }),
    ]
    const kinds = alsoKindsOf(cells)
    expect(kinds.map((k) => [k.route, k.label, k.total])).toEqual([
      ["out_of_scope", "out-of-scope", 5],
      ["ambiguous", "ambiguous", 3],
      ["follow_up", "follow-up conversations", 2],
    ])
    expect(kinds[0].indexes).toEqual([0, 1])
  })

  it("an Also kind with no cells is still listed at 0, so the line always reads the three counts", () => {
    expect(alsoKindsOf([]).map((k) => [k.route, k.total, k.indexes])).toEqual([
      ["out_of_scope", 0, []], ["ambiguous", 0, []], ["follow_up", 0, []],
    ])
  })

  it("persona is listed only when the plan holds a persona cell", () => {
    expect(alsoKindsOf([cell({ count: 1, route_type: "persona" })]).map((k) => k.route)).toContain("persona")
    expect(alsoKindsOf([]).map((k) => k.route)).not.toContain("persona")
  })
})

describe("the grid's Total is its own columns' sum; the plan's size counts every question", () => {
  it("wi_ux2_11 with Also questions, Total equals the sum of the shape columns, and the plan total adds the Also line", () => {
    const cells = [cell({ count: 3, route_type: "table_sql" }), cell({ count: 2, route_type: "metric_view" }), cell({ count: 2, route_type: "out_of_scope" }), cell({ count: 4, route_type: "follow_up" })]
    const grid = gridOf(cells)
    const columnSum = [...columnTotalsOf(grid, cells).values()].reduce((a, b) => a + b, 0)
    expect(gridTotalOf(cells)).toBe(columnSum)
    expect(gridTotalOf(cells)).toBe(5)
    expect(planTotalOf(cells)).toBe(5 + cells.filter((c) => !isGridCell(c)).reduce((a, c) => a + c.target_count, 0))
  })
})


describe("the grid's explainer and shape headings (AC-WI-UX2-11.28)", () => {
  it("the explainer says what each number is and what the total does", () => {
    expect(GRID_EXPLAINER_TEXT).toBe("Each number is how many questions we'll write about that asset, of that kind. Change any number to steer the benchmark; the total sets its size.")
  })

  it("each shape heading is the glossary term its ⓘ explains, so the two can't drift apart", () => {
    for (const shape of SHAPE_ORDER) expect(glossaryEntry(`shape_${shape}`)?.term, shape).toBe(questionShapeText(shape))
  })
})

describe("a generate run in flight holds Generate off (AC-WI-UX2-11.32)", () => {
  it("queued and running are in flight; finished, failed and cancelled are not, and no run is none", () => {
    expect(isActiveGenerateRun({ status: "queued" })).toBe(true)
    expect(isActiveGenerateRun({ status: "running" })).toBe(true)
    for (const status of ["succeeded", "partial", "failed", "cancelled"] as const) expect(isActiveGenerateRun({ status }), status).toBe(false)
    expect(isActiveGenerateRun(null)).toBe(false)
  })

  it("the buttons' words are one home", () => {
    expect([GENERATING_NOW_TEXT, SEE_PROGRESS_TEXT]).toEqual(["Generating now", "See progress"])
  })
})

describe("coverage: the assets the benchmark tests (AC-WI-UX2-11.28)", () => {
  /** An asset's cell with `count` questions; an Also route when `route` is given. */
  const asset = (ref: string, count: number, route?: string) => cell({ count, asset_ref: ref, ...(route ? { route_type: route } : {}) })
  const line = (cells: PlanCell[]) => coverageLineText(coverageOf(cells))

  it("every asset with questions is covered", () => {
    const cells = [asset("a", 2), asset("b", 1)]
    expect(coverageOf(cells)).toEqual({ covered: 2, total: 2 })
    expect(line(cells)).toBe("Covers all 2 assets in this plan.")
    expect(coverageGapText([], true, false)).toBeNull()
  })

  it("no asset with questions covers none, and the line says what that means", () => {
    const cells = [asset("a", 0), asset("b", 0)]
    expect(coverageOf(cells)).toEqual({ covered: 0, total: 2 })
    expect(line(cells)).toBe("Covers 0 of 2 assets in this plan.")
    expect(coverageGapText(["a", "b"], true, true)).toBe("No questions for a, b. Open Adjust coverage and select Show them to raise a count.")
  })

  it("a zero-total asset is not covered, though its cells exist", () => {
    const cells = [asset("a", 2), asset("b", 0)]
    expect(coverageOf(cells)).toEqual({ covered: 1, total: 2 })
    expect(line(cells)).toBe("Covers 1 of 2 assets in this plan.")
    expect(coverageGapText(["b"], false, true)).toBe("No questions for b. Open Adjust coverage to raise a count.")
  })

  it("an asset only in All other assets counts like any other, and the line names Show them only while that control is there", () => {
    // Nine assets: the grid itemises eight, so the ninth (zero) is only in All other assets.
    const cells = Array.from({ length: 9 }, (_, i) => asset(`t${i}`, i < 8 ? 5 : 0))
    expect(coverageOf(cells)).toEqual({ covered: 8, total: 9 })
    expect(line(cells)).toBe("Covers 8 of 9 assets in this plan.")
    expect(coverageGapText(["t8"], true, true)).toBe("No questions for t8. Open Adjust coverage and select Show them to raise a count.")
    expect(coverageGapText(["t8"], false, true)).toBe("No questions for t8. Open Adjust coverage to raise a count.")
    expect(coverageGapText(["t8"], false, false)).toBe("No questions for t8. Open Adjust coverage to see the read-only counts.")
  })

  it("Also-line cells are out of coverage: an asset with only an Also route is not a grid row", () => {
    const cells = [asset("a", 2), asset("b", 5, "out_of_scope")]
    expect(coverageOf(cells)).toEqual({ covered: 1, total: 1 })
    expect(line(cells)).toBe("Covers 1 asset in this plan.")
  })

  it("does not describe a cross-asset combination as a third asset", () => {
    const cells = [asset("a", 2), asset("b", 3), cell({ count: 1, asset_ref: "a", route_type: "cross_asset", cross: { second: "b", shared: "region" } })]
    expect(line(cells)).toBe("Covers all 3 rows in this plan, including combinations.")
  })

  it("with no grid rows there is no coverage line", () => {
    expect(line([])).toBeNull()
    expect(line([asset("b", 5, "persona")])).toBeNull()
  })
})

describe("wi_m3g_29 valuesUnreadText: the assets the values read didn't read (api 1.72, AC-WI-M3G-29.7)", () => {
  const kinds: Record<string, string> = { "main.demo.orders": "table", "main.demo.mv_revenue": "metric_view" }
  const kindOf = (ref: string) => kinds[ref]

  it("wi_m3g_29 names each asset by its display name and why it has no filtered questions, never its path", () => {
    const text = valuesUnreadText([
      { asset_ref: "main.demo.orders", reason: "timed_out" },
      { asset_ref: "main.demo.mv_revenue", reason: "read_failed" },
    ], kindOf)
    expect(text).toBe(
      `No filtered questions for orders (${VALUES_UNREAD_REASON_TEXT.timed_out}) and mv_revenue (${VALUES_UNREAD_REASON_TEXT.read_failed}).`)
    expect(displayProblems(text!)).toEqual([])
    expect(text).not.toContain("main.demo")
  })

  it("wi_m3g_29 an asset the resolution doesn't know is named by its kind in words, never its raw ID", () => {
    const text = valuesUnreadText([{ asset_ref: "feedfacecafe0001feedfacecafe0001", reason: "timed_out" }], kindOf)
    expect(text).toBe(`No filtered questions for an asset (${VALUES_UNREAD_REASON_TEXT.timed_out}).`)
    expect(displayProblems(text!)).toEqual([])
  })

  it("wi_m3g_29 no line when every asset was read, or the list isn't one", () => {
    for (const unread of [undefined, null, [], "timed_out", [{ reason: "timed_out" }]]) {
      expect(valuesUnreadText(unread, kindOf), String(unread)).toBeNull()
    }
  })
})
