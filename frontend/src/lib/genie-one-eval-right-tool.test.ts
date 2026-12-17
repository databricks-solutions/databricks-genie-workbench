// The right_tool check shows in words, never as its ID, and apart from the sources check it sits beside.
import { describe, expect, it } from "vitest"
import { checkLabel } from "./genie-one-eval"

describe("lane M11 the right_tool check's label", () => {
  it("names the check in words, apart from Sources", () => {
    const label = checkLabel("right_tool")
    expect(label).not.toBe("right_tool")
    expect(label).not.toMatch(/_/)
    expect(label).not.toBe(checkLabel("citation_match"))
  })
})
