/** A fix's text says "this question" or "these 2 questions", never "these 1 question". */
import { describe, expect, it } from "vitest"
import { retestAsksText } from "@/lib/genie-one-eval-fixes"
import { theQuestionsText, theseQuestionsText } from "@/lib/genie-one-eval-v2"
import type { RetestPlan } from "@/lib/genie-one-eval-fixes"

describe("W22 the question count in a fix's sentence", () => {
  it("one question reads as the question, several as the count", () => {
    expect(theseQuestionsText(1)).toBe("this question")
    expect(theseQuestionsText(2)).toBe("these 2 questions")
    expect(theQuestionsText(1)).toBe("the question")
    expect(theQuestionsText(3)).toBe("the 3 questions")
  })

  it("the retest's sentence with one fix question reads Re-asks the question, never the 1 question", () => {
    const plan = { fixes: [{}], fixQuestions: 1, guardQuestions: null } as unknown as RetestPlan
    expect(retestAsksText(plan)).toBe("Re-asks the question this fix should change. This set has no must-never-break run yet, so no other questions are asked.")
    expect(retestAsksText(plan)).not.toContain("1 question")
  })

  it("with a guard set, both counts read in the same words", () => {
    const plan = { fixes: [{}, {}], fixQuestions: 1, guardQuestions: 2 } as unknown as RetestPlan
    expect(retestAsksText(plan)).toBe("Re-asks the question these fixes should change, plus the 2 questions that must never break, so a regression elsewhere shows up too.")
  })
})
