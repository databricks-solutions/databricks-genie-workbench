/**
 * G13 (benchmark 1.57 excluded_detail): the generate band says what the app can't read, in words, from the summary's
 * closed fields. The route's share of a class is split by its detail; the total is unchanged.
 */
import { describe, expect, it } from "vitest"
import type { BenchmarkVersionInfo, GenerateExcludedDetail } from "@/types"
import { setAsideDetailText, setAsideReasonsOf } from "./benchmark-view"

const version = (summary: Record<string, unknown>) => ({ summary: summary as unknown as BenchmarkVersionInfo["summary"] })

describe("setAsideDetailText", () => {
  it("names the securable the app can't read and the grant it needs", () => {
    const d: GenerateExcludedDetail = { reason: "route_error:SqlError", condition: "INSUFFICIENT_PERMISSIONS", sqlstate: "42501",
      privilege: "USE CATALOG", securable_kind: "catalog", securable_name: "main_x", count: 19 }
    expect(setAsideDetailText(d)).toBe("The app can't read catalog main_x: grant USE CATALOG")
  })

  it("names the field a view lacks", () => {
    const d: GenerateExcludedDetail = { reason: "route_error:RouteRefused", field: "carrier_alliance", count: 9 }
    expect(setAsideDetailText(d)).toContain("the view lacks carrier_alliance")
  })

  // api 1.210: an undecidable check names why it couldn't decide, in words from its closed word
  it("names an undecidable check's word", () => {
    const d: GenerateExcludedDetail = { reason: "round_trip:undecidable", undecidable: "no_metadata", count: 12 }
    expect(setAsideDetailText(d)).toBe("couldn't be double-checked (no metadata)")
  })

  it("leaves out a word that isn't one closed code", () => {
    const d: GenerateExcludedDetail = { reason: "round_trip:undecidable", undecidable: "Table X: not found", count: 1 }
    expect(setAsideDetailText(d)).toBe("couldn't be double-checked")
  })
})

describe("setAsideReasonsOf with excluded_detail", () => {
  const sample = version({
    schema_version: 1, status: "succeeded", planned: 30, qualified: 0,
    excluded_by_reason: { "route_error:SqlError": 19, "route_error:RouteRefused": 9, not_built: 2 },
    excluded_detail: [
      { reason: "route_error:SqlError", condition: "INSUFFICIENT_PERMISSIONS", privilege: "USE CATALOG",
        securable_kind: "catalog", securable_name: "main_x", count: 19 },
      { reason: "route_error:RouteRefused", field: "carrier_alliance", count: 9 },
    ],
  })

  it("says each share in words and keeps the total", () => {
    const got = setAsideReasonsOf(sample, [])
    expect(got.total).toBe(30)
    const texts = got.reasons.map((r) => [r.text, r.count])
    expect(texts).toContainEqual(["The app can't read catalog main_x: grant USE CATALOG", 19])
    expect(texts.some(([t, n]) => String(t).includes("the view lacks carrier_alliance") && n === 9)).toBe(true)
  })

  it("keeps the class count for a route error with no detail", () => {
    const got = setAsideReasonsOf(version({ schema_version: 1, status: "succeeded", planned: 5, qualified: 0,
      excluded_by_reason: { "route_error:SqlError": 5 } }), [])
    expect(got.total).toBe(5)
  })
})
