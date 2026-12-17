/** A cross_asset cell is its own row in the Plan grid, with its join, its key level and its words; totals stay right. */
import { describe, expect, it } from "vitest"
import type { PlanCell } from "@/types"
import { CROSS_ROW_SEP, crossLineOf, forecastOf, gridOf, isCrossRow, rowOf, rowTotalsOf } from "./plan-view"

const cell = (over: Partial<PlanCell> & { cell_id: string }): PlanCell => ({
  shape: "aggregate", route_type: "table_sql", measure: "count", group_by: [], filters: [], time_grain: null,
  target_count: 2, forecast_strength: "certified", cross: null, weight: { use: 1 }, seeds: [],
  asset_ref: "main.twin.carrier", ...over,
} as unknown as PlanCell)

const CROSS = cell({
  cell_id: "c-cross", asset_ref: "main.twin_operations_gold.carrier", route_type: "cross_asset", target_count: 3,
  forecast_strength: "inferred", forecast_reason: "join_name_match",
  cross: { second: "main.twin_commercial_gold.carrier_financials", second_measure: "revenue", shared: "carrier_name" },
})
const OWN = cell({ cell_id: "c-own", target_count: 5 })
const CELLS = [OWN, CROSS]

describe("W33 a cross cell has its own row", () => {
  it("the cross cell's row is its asset and its second, and the carrier row keeps only its own cells", () => {
    expect(rowOf(CROSS)).toBe(`main.twin_operations_gold.carrier${CROSS_ROW_SEP}main.twin_commercial_gold.carrier_financials`)
    expect(rowOf(OWN)).toBe("main.twin.carrier")
    const grid = gridOf(CELLS)
    expect(grid.rows).toEqual(["main.twin.carrier", rowOf(CROSS)])
    expect(isCrossRow(grid.rows[1]!)).toBe(true)
    expect(isCrossRow(grid.rows[0]!)).toBe(false)
  })

  it("each row's total is its own count, and the total of all rows is unchanged", () => {
    const grid = gridOf(CELLS)
    const totals = rowTotalsOf(grid, CELLS)
    expect(totals.get("main.twin.carrier")).toBe(5)
    expect(totals.get(rowOf(CROSS))).toBe(3)
    expect([...totals.values()].reduce((a, b) => a + b, 0)).toBe(8)
  })

  it("the cross row reads its two names and the join, from its cell", () => {
    expect(crossLineOf(rowOf(CROSS), CROSS.cross)).toEqual({
      name: "carrier × carrier_financials",
      sub: "Joined on carrier_name · across carrier and carrier_financials",
    })
  })

  it("the cross row has its own key level and the cross forecast's words", () => {
    expect(forecastOf([CROSS])).toMatchObject([{ word: "inferred", count: 3, reasons: ["join_name_match"] }])
    expect(forecastOf([OWN])).toMatchObject([{ word: "certified", count: 5, reasons: [] }])
  })

  it("a cross row with no cross block reads its two names, without a join", () => {
    expect(crossLineOf(`a.b.one${CROSS_ROW_SEP}a.b.two`, null).sub).toBe("Across one and two")
  })
})
