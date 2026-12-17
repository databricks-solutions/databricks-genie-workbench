/**
 * W6 (anotes 2026-11-21, decision 2 and the mocks' choice 4): "Certified in Unity Catalog" is an asset's
 * badge, its own glossary entry, and never matched by the answer level Certified's pattern.
 */
import { describe, expect, it } from "vitest"
import { ACT_AS_PLAIN } from "./genie-one-eval-asking"
import { GLOSSARY, glossaryEntry, nameFor, termTokens } from "./genie-one-eval-glossary"

const BADGE = "Certified in Unity Catalog"

describe("ground truth terminology", () => {
  it("AR-1: the picker and help agree that the person must belong to the asking group", () => {
    for (const words of [ACT_AS_PLAIN, glossaryEntry("evaluation_identity")!.explanation]) {
      expect(words).toContain("you belong to")
      expect(words).not.toContain("without joining")
    }
  })

  it.each([
    ["Ground truth", "ground_truth", "Ground truth"],
    ["ground-truth", "ground_truth", "Ground truth"],
    ["Expected answers", "answer_key", "Expected answer"],
    ["answer key", "answer_key", "Expected answer"],
    ["Answer keys", "answer_key", "Expected answer"],
    ["ANSWER-KEY", "answer_key", "Expected answer"],
    ["Ground truth level", "key_strength", "Ground truth level"],
    ["Answer-key levels", "key_strength", "Ground truth level"],
    ["Key strength", "key_strength", "Ground truth level"],
  ])("finds %s, but labels its info icon with the current term", (search, key, term) => {
    expect(termTokens(search)).toEqual([{ key, index: 0, text: search }])
    const entry = glossaryEntry(key)!
    expect(entry.term).toBe(term)
    expect(nameFor(entry, search)).toBe(term)
  })

  it("keeps the old names for matching only and distinguishes expectations from a score", () => {
    for (const e of GLOSSARY) {
      expect([e.term, ...e.names, e.explanation].join(" "), e.key).not.toMatch(/\b(?:answer[ -]keys?|key strength|(?:Certified|Defined|Inferred) keys?)\b/i)
    }
    expect(termTokens("catalog keys and SQL keys")).toEqual([])
    expect(glossaryEntry("ground_truth")?.explanation).toContain("What the benchmark expects")
    expect(glossaryEntry("answer_key")?.explanation).toContain("calculation")
    expect(glossaryEntry("key_strength")?.explanation).toContain("doesn't guarantee")
    expect(glossaryEntry("held_rotation")?.explanation).toContain("Saving corrections")
    expect(glossaryEntry("pattern")?.explanation).toContain("doesn't confirm the calculation")
  })
})

describe("W6 the asset badge is its own glossary entry", () => {
  it("is in the one glossary, with the mock's explanation", () => {
    const entry = glossaryEntry("certified_in_unity_catalog")
    expect(entry?.term).toBe(BADGE)
    expect(entry?.explanation).toBe(
      "An owner marked the asset as certified in Unity Catalog, and Genie One prefers it. On its own it never sets a question's level",
    )
  })

  it("sits right after the answer level Certified, as the spec's table does", () => {
    const keys = GLOSSARY.map((e) => e.key)
    expect(keys[keys.indexOf("certified") + 1]).toBe("certified_in_unity_catalog")
  })

  it("its pattern finds the badge in screen text", () => {
    expect(termTokens(`✓ ${BADGE}`).map((t) => t.key)).toEqual(["certified_in_unity_catalog"])
  })
})

describe("W6 the answer level Certified never matches the badge", () => {
  const certified = glossaryEntry("certified")!

  it("does not match 'Certified in Unity Catalog' anywhere in the text", () => {
    expect(certified.pattern.test(BADGE)).toBe(false)
    expect(certified.pattern.test(`On a table: ${BADGE}`)).toBe(false)
  })

  it("still matches the level in its own words", () => {
    expect(certified.pattern.test("Certified")).toBe(true)
    expect(certified.pattern.test("Certified key")).toBe(true)
    expect(certified.pattern.test("Certified or Defined")).toBe(true)
  })

  it("a sentence with both words gives the badge and the level, each once", () => {
    const keys = termTokens(`${BADGE} · Certified answer key`).map((t) => t.key)
    expect(keys).toEqual(["certified_in_unity_catalog", "certified", "answer_key"])
  })
})
