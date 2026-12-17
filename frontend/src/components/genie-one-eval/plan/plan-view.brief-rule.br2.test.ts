import { describe, expect, it } from "vitest"
import { loadContract } from "../../../../test-support/g1e-contract"
import { BRIEF_INVALID_TEXT } from "@/lib/genie-one-eval-scope"
import type { BriefFailure, BriefFailureCode, BriefRule } from "@/types"
import { BRIEF_RULES, BRIEF_RULE_TEXT, briefProposalFailureOf } from "./plan-view"

/**
 * a refused brief says which rule failed, from BriefFailure.rule (a fixed code), in
 * the screen's own words; never the server's detail, which may hold the model's text.
 */
const SECRET = "model text: Zanzibar-7"
const failure = (code: BriefFailureCode, rule: BriefRule | null, asset: string | null = null): BriefFailure =>
  ({ code, detail: SECRET, asset, cell_id: null, rule })
const textOf = (f: BriefFailure) => {
  const shown = briefProposalFailureOf(f.code, f)
  if (shown.kind !== "text") throw new Error(`expected text, got ${shown.kind}`)
  return shown
}

describe("br2 a refused brief says which rule failed", () => {
  it("br2 the proposal naming an asset the scope doesn't hold says so, whatever it named", () => {
    const shown = textOf(failure("asset_outside_scope", "answer_names_outside_asset", "Payroll"))
    expect(shown.text).toBe("Couldn't turn that brief into a plan. The proposal named an asset this scope doesn't hold. Reword it, or edit the default plan.")
    expect(shown.text).not.toContain("Payroll")
  })

  it("br2 a brief naming an outside asset keeps naming it, as before", () => {
    expect(textOf(failure("asset_outside_scope", "brief_names_outside_asset", "main.hr.salaries")).text).toBe("main.hr.salaries isn't in this scope.")
    expect(textOf(failure("asset_outside_scope", null, "main.hr.salaries")).text).toBe("main.hr.salaries isn't in this scope.")
  })

  it.each([
    ["measure", "The proposal named a measure its asset doesn't have."],
    ["cross_asset", "The proposal asked for a question across two assets, which only the default plan adds."],
    ["answer_not_json", "The model's answer wasn't a plan."],
    ["no_questions", "The proposal would ask no questions."],
  ] as const)("br2 brief_invalid with rule %s reads its words", (rule, words) => {
    const shown = textOf(failure("brief_invalid", rule))
    expect(shown.text).toBe(`Couldn't turn that brief into a plan. ${words} Reword it, or edit the default plan.`)
    expect(shown.code).toBe("brief_invalid")
  })

  it("br2 brief_invalid with no rule reads the old copy", () => {
    expect(textOf(failure("brief_invalid", null)).text).toBe(BRIEF_INVALID_TEXT)
  })

  it.each(BRIEF_RULES)("br2 %s has plain words of its own, never the detail", (rule) => {
    const words = BRIEF_RULE_TEXT[rule]
    expect(words).toMatch(/^[A-Z].*\.$/)
    expect(words).not.toMatch(/_/)  // no code shows
    expect(textOf(failure("brief_invalid", rule)).text).not.toContain(SECRET)
  })

  it("br2 a rule outside the list reads the old copy", () => {
    expect(textOf(failure("brief_invalid", "no_such_rule" as BriefRule)).text).toBe(BRIEF_INVALID_TEXT)
  })
})

const contract = loadContract<{
  components: { schemas: { BriefFailure: { properties: { rule: { oneOf: { enum?: string[] }[] } } } } }
}>("api/openapi.yaml")
const scope = loadContract<{ brief_rules: string[] }>("package/scope.yaml")

describe.skipIf(contract == null || scope == null)("br2 the rules are the contract's", () => {
  it("br2 BRIEF_RULES is BriefFailure.rule's enum and scope's brief_rules, in order", () => {
    expect([...BRIEF_RULES]).toEqual(contract?.components.schemas.BriefFailure.properties.rule.oneOf[0].enum)
    expect([...BRIEF_RULES]).toEqual(scope?.brief_rules)
  })
})
