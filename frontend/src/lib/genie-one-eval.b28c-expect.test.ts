// Lane B28c (diagnosis 1.16): an out-of-scope or ambiguous question's own checks and reasons read in words.
import { describe, expect, it } from "vitest"
import { checkLabel, reasonText } from "./genie-one-eval"

describe("wi_m3g_07 out-of-scope and ambiguous questions on a run", () => {
  it("both checks have a label", () => {
    expect(checkLabel("data_unavailable")).toBe("Says the data isn't available")
    expect(checkLabel("intent_clarify")).toBe("Asks what's meant")
  })

  it.each(["expect_no_data", "expect_clarify", "number_stated", "availability_unstated", "no_answer"])(
    "the reason %s has plain words", (code) => {
      expect(reasonText(code)).not.toBe(code)
    })
})
