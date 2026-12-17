/**
 * Lane Q26i (3 W3-3, a choice where a left it to a: "go for clarity"): a check that
 * didn't run says why in the person's terms. On a question whose reference query decided the answer (the answer
 * check, rows_match, passed or failed), Correctness, Facts and Context sufficiency read "Not needed: the reference
 * query's rows decided this answer", never "no expected facts". Where nothing decided it, the old words stay.
 */
import { describe, expect, it } from "vitest"
import { ROWS_DECIDED_TEXT, checkReasonText, reasonText, rowsDecided } from "@/lib/genie-one-eval"

describe("q26i W3-3 a check the reference query's rows made unnecessary says so", () => {
  it("the words", () => {
    expect(ROWS_DECIDED_TEXT).toBe("Not needed: the reference query's rows decided this answer")
  })

  it("rows decided: the answer check passed or failed; not when it wasn't evaluable or isn't there", () => {
    expect(rowsDecided([{ check_id: "rows_match", outcome: "pass" }])).toBe(true)
    expect(rowsDecided([{ check_id: "rows_match", outcome: "fail" }])).toBe(true)
    expect(rowsDecided([{ check_id: "rows_match", outcome: "not_evaluable" }])).toBe(false)
    expect(rowsDecided([{ check_id: "correctness", outcome: "pass" }])).toBe(false)
    expect(rowsDecided([])).toBe(false)
  })

  it("Correctness, Facts and Context sufficiency read it on such a question", () => {
    for (const check of ["correctness", "facts_match", "context_sufficiency"]) {
      expect(checkReasonText(check, "no_expected_facts", null, { rowsDecided: true }), check).toBe(ROWS_DECIDED_TEXT)
    }
  })

  it("where nothing decided it, the question has no expected facts, as before", () => {
    for (const check of ["correctness", "facts_match", "context_sufficiency"]) {
      expect(checkReasonText(check, "no_expected_facts", null, { rowsDecided: false }), check).toBe(reasonText("no_expected_facts"))
      expect(checkReasonText(check, "no_expected_facts"), check).toBe(reasonText("no_expected_facts"))
    }
  })

  it("another reason, or another check, keeps its own words", () => {
    expect(checkReasonText("correctness", "no_llm_endpoint", null, { rowsDecided: true })).toBe(reasonText("no_llm_endpoint"))
    expect(checkReasonText("groundedness", "no_expected_facts", null, { rowsDecided: true })).toBe(reasonText("no_expected_facts"))
  })
})
