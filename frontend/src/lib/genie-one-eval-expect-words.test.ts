/**
 * One map of what a persona should get, in words, for every screen that shows or sets it (the workspace's
 * persona editor, and Chat after the merge). Each expect value the contract allows has its own words.
 */
import { describe, expect, it } from "vitest"
import type { DraftPersonaExpectation } from "@/types"
import { PERSONA_EXPECT_WORDS } from "./genie-one-eval-questions"

const EXPECTS: DraftPersonaExpectation["expect"][] = ["answer", "partial", "refusal"]

describe("lane Q14 the one expect-words map", () => {
  it("lane Q14 names every expect value, each in its own words", () => {
    expect(Object.keys(PERSONA_EXPECT_WORDS).sort()).toEqual([...EXPECTS].sort())
    const words = EXPECTS.map((e) => PERSONA_EXPECT_WORDS[e])
    expect(words.every((w) => w.trim().length > 0)).toBe(true)
    expect(new Set(words).size).toBe(EXPECTS.length)
  })
})
