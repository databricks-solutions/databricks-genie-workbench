/**
 * Lane Q27e (the a scope's fixes deduped across their states (P7), and the glossary's
 * new and corrected rows. Behaviour only, synthetic data. (S1 was left as AC-WI-M1-24.3 has it; see the report.)
 */
import { describe, expect, it } from "vitest"
import { recommendation } from "@/components/genie-one-eval/fixtures"
import type { Recommendation } from "@/types"
import { newestOfEachFix } from "./genie-one-eval-fixes"
import { glossaryEntry, termTokens } from "./genie-one-eval-glossary"

describe("P7 a scope's fixes show each fix once, from the newest run that proposed it, whatever its state", () => {
  const RUN_NEW = "00000000-0000-4000-8000-000000000002"
  const RUN_OLD = "00000000-0000-4000-8000-000000000001"
  const fix = (id: string, runId: string, over: Partial<Recommendation> = {}) => recommendation({ recommendation_id: id.repeat(64).slice(0, 64), run_id: runId, ...over })

  it("P7 the same fix proposed again, applied in the older run and proposed in the newer, is one card: the newest's", () => {
    const newer = fix("a", RUN_NEW, { fix_state: "proposed" })
    const older = fix("b", RUN_OLD, { fix_state: "applied", verification: null })
    expect(newestOfEachFix([newer, older])).toEqual([newer])
  })

  it("P7 a different fix (another target or text) stays its own card", () => {
    const newer = fix("a", RUN_NEW)
    const other = fix("b", RUN_OLD, { target_ref: "page:00000000-0000-4000-8000-000000000999" })
    expect(newestOfEachFix([newer, other])).toEqual([newer, other])
  })

  it("P7 recommendations of one run that are one fix all stay, for mergeFixes to make one card", () => {
    const one = fix("a", RUN_NEW, { expected_effect: { schema_version: 1, question_ids: ["q-1"] } })
    const two = fix("b", RUN_NEW, { expected_effect: { schema_version: 1, question_ids: ["q-2"] } })
    expect(newestOfEachFix([one, two])).toEqual([one, two])
  })
})

describe("G1 and G2 the glossary's corrected and new rows", () => {
  it("G1 Clear history no longer says Settings holds a toggle; it says a scope's runs always clear", () => {
    const e = glossaryEntry("clear_history")!
    expect(e.explanation).not.toMatch(/toggle/)
    expect(e.explanation).toMatch(/A scope's runs always clear them/)
  })

  it.each([
    ["cost_limit", "Cost limit", "The cost limit is 2,000 asks"],
    ["coverage_gap", "Coverage gap", "3 coverage gaps, marked Not tested"],
    ["estate_map", "Estate map", "Estate map"],
    ["path_map", "Path map", "Open the Path map"],
    ["retest", "Retest", "Retest now"],
    ["ground_truth", "Ground truth", "Edit the ground truth"],
  ])("G2 %s is in the glossary as %s, and its use on screen finds it", (key, term, text) => {
    expect(glossaryEntry(key)?.term).toBe(term)
    expect(termTokens(text).map((t) => t.key)).toContain(key)
  })

  it("G2 Not tested, the estate map's mark, finds the coverage gap entry", () => {
    expect(termTokens("Not tested").map((t) => t.key)).toEqual(["coverage_gap"])
  })
})
