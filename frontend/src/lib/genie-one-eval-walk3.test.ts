/**
 * Walk 3, the words: the glossary has no calibration entry (JUDGE-1, after L3-3); the Benchmarks list counts its
 * questions by origin in words; a result cell's number reads as a number; the identity's line doesn't
 * repeat the glossary inline. Behaviour only.
 */
import { describe, expect, it } from "vitest"
import { originCountsText } from "@/components/genie-one-eval/v2/benchmarks/benchmarks-view"
import { cellText } from "./genie-one-eval-questions"
import { glossaryEntry } from "./genie-one-eval-glossary"

describe("JUDGE-1 the glossary says nothing of calibration", () => {
  it("judge1 no Uncalibrated or Agreement entry; Grounded says its verdict counts", () => {
    expect(glossaryEntry("uncalibrated")).toBeUndefined()
    expect(glossaryEntry("agreement")).toBeUndefined()
    const e = glossaryEntry("grounded")!.explanation
    expect(e.toLowerCase()).not.toContain("calibrat")
    expect(e).toMatch(/counts/)
  })
})

describe("L3-50 the Benchmarks list's Questions column", () => {
  it("L3-50 each origin's count reads as questions from it, never \"1 Chat\"", () => {
    expect(originCountsText({ chat: 1, csv: 0, generated: 0, corrected: 0 })).toBe("1 from Chat")
    expect(originCountsText({ chat: 2, csv: 14, generated: 0, corrected: 0 })).toBe("2 from Chat · 14 from CSV")
    expect(originCountsText({ chat: 0, csv: 0, generated: 12, corrected: 0 })).toBe("12 generated")
  })
})

describe("L3-21 a result cell's number", () => {
  it("L3-21 a float's binary tail is rounded and grouped; a whole number, a year among them, is left as it is", () => {
    expect(cellText(5686949.720000001)).toBe("5,686,949.72")
    expect(cellText(0.1 + 0.2)).toBe("0.3")
    expect(cellText(2020)).toBe("2020")
    expect(cellText(-12.5)).toBe("-12.5")
    expect([cellText("EMEA"), cellText(null), cellText(true), cellText([1])]).toEqual(["EMEA", "null", "true", "[1]"])
  })

  it("L3-21 a number sent as a string reads as one (run 5bfde345 sends every value as a string); a year stays a year", () => {
    // Query_results[0] = {columns: ["yr", "passenger_revenue_usd_000s"], rows: [["2015", "5686949.720000001"], …]}.
    expect(cellText("5686949.720000001", "passenger_revenue_usd_000s")).toBe("5,686,949.72")
    expect(cellText("-12.50")).toBe("-12.5")
    expect(cellText("2015", "yr")).toBe("2015")
    expect(cellText("2015.0", "fiscal_year")).toBe("2015.0")  // a year column's value is never reformatted
    expect(cellText("2015")).toBe("2015")  // a whole number, as written
    expect([cellText("1.2.3"), cellText(" 4.5"), cellText("4.5e3"), cellText("P-1.2")]).toEqual(["1.2.3", " 4.5", "4.5e3", "P-1.2"])
  })
})
