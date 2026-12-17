import { describe, expect, it } from "vitest"
import { retestVerdictText, retestWillAskText } from "./genie-one-eval-fixes"
import type { RetestPlanView } from "@/types"

const view = (over: Partial<RetestPlanView> = {}): RetestPlanView => ({
  recommendation_ids: ["rec-1"], question_ids: ["q1", "q2", "q3"], before_run_id: "run-1", must_never_break_run_id: null,
  control: { count: 2 }, held_out: { count: 1 }, decisive: { fix: 3, control: 2 }, can_verdict: true, verdict_reason: null, reachable: ["verified", "no_effect", "regressed"],
  ...over,
})

describe("FX-16 (W52): the retest says exactly what it asks, from the plan's own counts", () => {
  it("names the fix's questions, the control that failed before, and the held-out line", () => {
    expect(retestWillAskText(view(), null)).toBe(
      "Re-asks the 3 questions this fix targets, 2 control questions that failed before and the fix doesn't touch, "
      + "and 1 held-out question. No must-never-break run is included.")
  })

  it("says so when there is no control or no held-out question, and names the must-never-break questions", () => {
    expect(retestWillAskText(view({ control: { count: 0 }, held_out: { count: 0 }, must_never_break_run_id: "guard" }), 7)).toBe(
      "Re-asks the 3 questions this fix targets, no control questions, "
      + "and no held-out question. Plus the 7 questions that must never break, so a regression elsewhere shows up too.")
  })

  it("R6 doesn't turn an unread must-never-break run into an absent one", () => {
    expect(retestWillAskText(view({ must_never_break_run_id: "guard" }), null))
      .toContain("Must-never-break questions are included, but the count is unavailable.")
  })

  it("a single control or held-out question is singular", () => {
    expect(retestWillAskText(view({ control: { count: 1 }, held_out: { count: 1 } }), null)).toContain("1 control question")
  })
})

describe("FX-16 (W52, extended): when the retest can't give a verdict, the dialog says so in words", () => {
  it("says nothing when the plan can give a verdict", () => {
    expect(retestVerdictText(view())).toBeNull()
  })

  it("explains why Inferred questions don't count and never promises that approval changes their level", () => {
    expect(retestVerdictText(view({ can_verdict: false, verdict_reason: "fix_all_inferred", decisive: { fix: 0, control: 0 }, reachable: [] })))
      .toBe("This retest can't give a verdict: all 3 of the fix's questions are Inferred, so they don't decide the verdict. "
        + "An owner's definition can help future questions qualify as Defined.")
  })

  it("names the count that falls short of the floor", () => {
    expect(retestVerdictText(view({ can_verdict: false, verdict_reason: "control_below_min_read", decisive: { fix: 4, control: 1 },
      reachable: ["no_effect", "regressed"] })))
      .toBe("This retest can't verify the fix: only 1 control question would count, and each group needs 4. "
        + "It can still show No effect or Worse. An owner's definition can help future questions qualify as Defined.")
    expect(retestVerdictText(view({ can_verdict: false, verdict_reason: "fix_below_min_read", decisive: { fix: 2, control: 4 },
      reachable: ["no_effect"] })))
      .toContain("only 2 of the fix's questions would count, and each group needs 4. It can still show No effect.")
  })

  it("a missing before run has no measure sentence", () => {
    expect(retestVerdictText(view({ can_verdict: false, verdict_reason: "no_before_run", reachable: [] })))
      .toBe("This retest can't give a verdict: the run before the fix wasn't found.")
  })
})

describe("W68 (api 1.188): the dialog's claim is the engine's reachable, so it never contradicts the verdict", () => {
  it("one counted fix question can't verify the fix, but No effect is reachable, as the walk's retest recorded", () => {
    const text = retestVerdictText(view({ can_verdict: false, verdict_reason: "fix_below_min_read", decisive: { fix: 1, control: 1 },
      reachable: ["no_effect"] }))
    expect(text).toMatch(/^This retest can't verify the fix: /)
    expect(text).not.toContain("can't give a verdict")
    expect(text).toContain("It can still show No effect.")
  })

  it("all Inferred with a must-never-break run: only Worse is reachable", () => {
    expect(retestVerdictText(view({ can_verdict: false, verdict_reason: "fix_all_inferred", decisive: { fix: 0, control: 0 },
      reachable: ["regressed"] }))).toContain("It can still show Worse (a must-never-break question breaking).")
  })
})
