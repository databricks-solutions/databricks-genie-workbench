// A catalog.schema.name reference reads as its short name in the Questions table's Cited column; the full
// reference is the hover. Synthetic names only.
import { describe, expect, it } from "vitest"
import { shortReference } from "./genie-one-eval-display"

describe("W18: a cited reference reads as its short name", () => {
  it("shows the last part of a catalog.schema.name reference", () => {
    expect(shortReference("main.finance.mv_revenue")).toBe("mv_revenue")
    expect(shortReference("`main`.`finance`.`fct_refunds`")).toBe("fct_refunds")
  })

  it("leaves any other label as it is", () => {
    expect(shortReference("Airline Flight Operations")).toBe("Airline Flight Operations")
    expect(shortReference("Node.js")).toBe("Node.js")
  })
})
