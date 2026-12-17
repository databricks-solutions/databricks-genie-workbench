/**
 * W6 (anotes 2026-11-21, decisions 2 and 3; the approved Plan mock): every Inferred cell says why and
 * what raises it; the Ground truth column shows reasons under each level marker; a legend sets the asset badge
 * apart from the answer levels. The words are in one copy module.
 */
import { describe, expect, it } from "vitest"
import type { PlanCell } from "@/types"
import { PLAN_CELLS } from "../fixtures-m3"
import { LEGEND_BADGE, LEGEND_LEVEL, forecastReasonText } from "./forecast-reason-copy"
import { forecastOf } from "./plan-view"

const cell = (over: Partial<PlanCell>): PlanCell => ({ ...PLAN_CELLS[0], ...over })

describe("W6 the reason sentences (the mock's words)", () => {
  it.each([
    ["certified_metric_view", "MEASURE() over a certified metric view"],
    ["owner_definition", "An owner's definition of the measure"],
    ["uncertified_metric_view", "An owner's metric view that isn't certified. Certify it in Unity Catalog to make it Certified"],
    ["no_owner_definition", "No owner definition of what it measures. Add one to make it Defined"],
    ["certification_unknown", "Its certification couldn't be read, so nothing vouches for it yet"],
    ["deprecated_asset", "Deprecated in Unity Catalog, so nothing vouches for it. Use a current asset to make it Defined"],
    ["handoff", "A hand-off check: it checks the hand-off to the Genie Agent, not its answer"],
    ["join_backed", "An owner or the catalog defines how these assets connect"],
    ["join_name_match", "Only the column names match. Define the relationship to make it Defined"],
  ] as const)("%s reads as its sentence", (code, sentence) => {
    expect(forecastReasonText(code)).toBe(sentence)
  })

  it("no reason is no line, and an unknown code shows its code, never a guess", () => {
    expect(forecastReasonText(null)).toBeNull()
    expect(forecastReasonText(undefined)).toBeNull()
    expect(forecastReasonText("a_new_reason")).toBe("a_new_reason")
  })

  it("the legend sets the asset badge apart from the answer levels", () => {
    expect(LEGEND_BADGE.term).toBe("✓ Certified in Unity Catalog")
    expect(LEGEND_BADGE.text).toBe("On an asset: its owner marked the data as certified in Unity Catalog, and Genie One prefers it. On its own it never sets a question's level.")
    expect(LEGEND_LEVEL.term).toBe("Certified · Defined · Inferred")
    expect(LEGEND_LEVEL.text).toBe("Ground truth forecast: a certified metric view, an owner’s definition or an inference. Generation still has to check each question.")
  })
})

describe("W6 the row's reason follows its key", () => {
  it("leads with the largest cell's reason at each level, retains other reasons, and ignores unselected ones", () => {
    const cells = [
      cell({ forecast_strength: "inferred", forecast_reason: "no_owner_definition", target_count: 2 }),
      cell({ cell_id: "c-2", forecast_strength: "inferred", forecast_reason: "certification_unknown", target_count: 5 }),
      cell({ cell_id: "c-3", forecast_strength: "governed", forecast_reason: "certified_metric_view", target_count: 1 }),
      cell({ cell_id: "c-4", forecast_strength: "inferred", forecast_reason: "deprecated_asset", target_count: 0 }),
      cell({ cell_id: "c-5", forecast_strength: "corroborated", forecast_reason: "no_owner_definition", target_count: 1 }),
    ]
    expect(forecastOf(cells).map(({ word, reasons }) => [word, reasons])).toEqual([
      ["certified", ["certified_metric_view"]], ["inferred", ["certification_unknown", "no_owner_definition"]],
    ])
  })

  it("shows no reason when no cell at the level carries one (a plan saved before 1.24)", () => {
    expect(forecastOf([cell({ forecast_strength: "governed", forecast_reason: null })])[0].reasons).toEqual([])
  })
})
