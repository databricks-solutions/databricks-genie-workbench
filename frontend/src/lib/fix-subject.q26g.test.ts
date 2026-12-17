/**
 * Lane Q26g (3 L3-14): a fix stored before the engine stopped naming questions as subjects (or a Benchmark fix,
 * whose subject is its own item) never shows the question's ID as its title or the asset an owner is missing for.
 */
import { describe, expect, it } from "vitest"
import { assetsText, recommendationTitle } from "./genie-one-eval"

describe("L3-14 a question is never a fix's subject by its ID", () => {
  it("the title names the question in words", () => {
    const title = recommendationTitle({ category: "conflicting_definitions", action: "consolidate_pages", target_ref: "question:g-3aeb9fe8f1173c01" })
    expect(title).not.toContain("g-3aeb9fe8f1173c01")
    expect(title).toBe("Consolidate the Pages behind this question")
  })

  it("the owner warning counts questions, never shows their IDs", () => {
    expect(assetsText(["question:g-3aeb9fe8f1173c01"])).toBe("this question")
    expect(assetsText(["question:g-1", "question:g-2"])).toBe("these 2 questions")
  })
})
