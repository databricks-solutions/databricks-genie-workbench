/**
 * Lane Q26g (3 L3-16): a consolidation's fields are named for what each holds: the cited source's definition,
 * the expected source's, and the one definition every source should share. A fix stored before the engine named them
 * (two "<definition>" cells) reads the same way, by place: cited, then expected.
 */
import { describe, expect, it } from "vitest"
import { needsPersonText, slotsOf } from "./genie-one-eval-fixes"

const labels = (text: string) => slotsOf(text, "text/markdown").map((s) => s.label)

describe("L3-16 the consolidation's fields", () => {
  it("names each field for what it holds", () => {
    const text = "| Cited | Expected |\n|---|---|\n| <cited source definition> | <expected source definition> |\n\n"
      + "**Consolidated definition:** <one definition for every source above>\n"
    expect(labels(text)).toEqual(["cited source's definition", "expected source's definition", "definition every source should share"])
    expect(needsPersonText(slotsOf(text, "text/markdown"))).not.toMatch(/\(2\)/)
  })

  it("an older fix's two definition cells read as the cited and the expected source's, never '(2)'", () => {
    const text = "| Cited | Expected |\n|---|---|\n| <definition> | <definition> |\n"
    expect(labels(text)).toEqual(["cited source's definition", "expected source's definition"])
  })
})
