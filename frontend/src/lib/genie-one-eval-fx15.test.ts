import { describe, expect, it } from "vitest"
import { fixCounts, retestAllLabel } from "./genie-one-eval-v2"
import type { FixState } from "./genie-one-eval-fixes"

describe("FX-15 W56: a retested fix short of evidence has its own count, never under To retest", () => {
  it("counts applied fixes under awaiting-to-retest and not-enough-evidence fixes on their own", () => {
    const states: FixState[] = ["proposed", "applied", "not_enough_evidence", "not_enough_evidence", "verified"]
    const counts = fixCounts(states)
    expect(counts.notEnough).toBe(2)
    expect(counts.awaiting).toBe(3) // the batch label still counts both kinds
    expect(counts.awaiting - counts.notEnough).toBe(1) // the "To retest" figure: applied only
    expect(counts.verified).toBe(1)
  })

  it("the batch retest label keeps counting both, as before", () => {
    expect(retestAllLabel(fixCounts(["applied", "not_enough_evidence"]))).toBe("Retest applied fixes (2)")
  })
})
