/**
 * The drawer's derived label and its facts evidence reader against
 * package/diagnosis.yaml 1.4.
 * Every list here comes from the contract: its categories, its confidence
 * enum, its label_rule and its pinned evidence keys. A missing or older
 * contract fails.
 */
import { describe, expect, it } from "vitest"
import { loadContract } from "../../test-support/g1e-contract"
import { MISSING_VALUES_KEY, diagnosisLabel, missingFactValues } from "@/lib/genie-one-eval"
import { CATEGORY, STEP_LABEL } from "@/lib/genie-one-eval-v2"
import type { Diagnosis } from "@/types"

interface DiagnosisContract {
  version: string
  label_rule: { likely_when: Record<string, unknown>; otherwise: unknown }
  categories: { id: string }[]
  check_ids: { id: string; evidence?: Record<string, Record<string, unknown>> }[]
  schema: { properties: { confidence: { enum: string[] } } }
}

const contract = loadContract<DiagnosisContract>("package/diagnosis.yaml")

describe.skipIf(contract == null)("wi_m2_22 the drawer against package/diagnosis.yaml 1.4", () => {
  const c = contract!

  it("wi_m2_22 the contract is diagnosis 1.4 or later at major 1", () => {
    const [major, minor] = String(c.version).split(".").map(Number)
    expect(major).toBe(1)
    expect(minor).toBeGreaterThanOrEqual(4)
  })

  it("wi_m2_22 label_rule has exactly the conditions diagnosisLabel implements (Q-01)", () => {
    // A new condition in the rule must fail here, not be silently ignored.
    expect(Object.keys(c.label_rule.likely_when).sort()).toEqual(["category_not_in", "confidence"])
    expect(c.label_rule.otherwise).toBe("Possible")
  })

  it("wi_m2_22 diagnosisLabel follows label_rule for every category and confidence in the contract (Q-01)", () => {
    const rule = c.label_rule.likely_when as { confidence: string; category_not_in: string[] }
    const confidences = c.schema.properties.confidence.enum
    expect(confidences.length).toBeGreaterThan(0)
    expect(c.categories.length).toBeGreaterThan(0)
    for (const category of c.categories.map((x) => x.id)) {
      for (const confidence of confidences) {
        const expected = confidence === rule.confidence && !rule.category_not_in.includes(category) ? "Likely" : c.label_rule.otherwise
        expect(diagnosisLabel({ confidence: confidence as Diagnosis["confidence"], category }), `${category}/${confidence}`).toBe(expected)
      }
    }
  })

  it("wi_ux2_04 the causes' category labels and steps are the contract's, for every category", () => {
    const cats = c.categories as { id: string; label: string; step: number | null }[]
    expect(Object.keys(CATEGORY).sort()).toEqual(cats.map((x) => x.id).sort())
    for (const x of cats) expect(CATEGORY[x.id], x.id).toEqual({ label: x.label, step: x.step })
  })

  it("q26i W3-1 the steps' labels are the contract's steps list, the one label map", () => {
    const steps = (c as unknown as { steps?: { step: number; label: string }[] }).steps
    expect(steps, "package/diagnosis.yaml steps").toBeTruthy()
    expect(Object.fromEntries(steps!.map((s) => [s.step, s.label]))).toEqual({ ...STEP_LABEL })
    // Every category's step is one of the steps (or null).
    for (const x of c.categories as { id: string; step: number | null }[]) {
      if (x.step != null) expect(steps!.map((s) => s.step), x.id).toContain(x.step)
    }
  })

  it("wi_m2_22 missingFactValues reads the key the contract pins for expected_value_missing (Q-02)", () => {
    const facts = c.check_ids.find((x) => x.id === "facts_match")
    const pinned = facts?.evidence?.expected_value_missing
    expect(pinned, "facts_match evidence.expected_value_missing").toBeDefined()
    expect(Object.keys(pinned!)).toContain(MISSING_VALUES_KEY)
    // Built from the contract's own keys: the missing values are read, the other keys aren't.
    const evidence = Object.fromEntries(Object.keys(pinned!).map((key) => [key, [`${key}-value`]]))
    expect(missingFactValues(evidence)).toEqual([`${MISSING_VALUES_KEY}-value`])
  })
})
