// Lane B28i (a3; api 1.146 NotUsedCheck.why runs_trace_as_app): the evaluation identity's
// trace-tables row is never a setup gap, because a run writes its traces as the app's service principal.
import { describe, expect, it } from "vitest"
import { notUsedText } from "./genie-one-eval-setup"

describe("L3-46: who writes a run's traces", () => {
  it("runs_trace_as_app says why, in words, and points at the row that matters", () => {
    const text = notUsedText("runs_trace_as_app")
    expect(text).toBe(
      "Not used: evaluation runs write their traces as the app's service principal, so the app's trace tables row is the one that counts.")
    expect(text).not.toContain("runs_trace_as_app")
  })
})
