import { describe, expect, it } from "vitest"
import { PLANNER_CHANGED_TEXT, PLAN_NEEDS_RECHECK_TEXT, planRecheckText } from "@/lib/genie-one-eval-scope"
import { SET_ASIDE_REASON_TEXT } from "@/components/genie-one-eval/plan/plan-view"

// GQ-5 D1 (api 1.191): the Plan step and Settings say why a plan needs a recheck, from the plan's recheck_reason.
describe("GQ-5 a plan's recheck in words", () => {
  it("names a planner change apart from a scope change", () => {
    expect(planRecheckText({ needs_recheck: true, recheck_reason: "planner_changed" })).toBe(PLANNER_CHANGED_TEXT)
    expect(PLANNER_CHANGED_TEXT).toMatch(/planner changed/)
    expect(planRecheckText({ needs_recheck: true, recheck_reason: "resolution_changed" })).toBe(PLAN_NEEDS_RECHECK_TEXT)
  })

  it("a plan stored before the reason reads as a scope change, and no recheck reads as none", () => {
    expect(planRecheckText({ needs_recheck: true })).toBe(PLAN_NEEDS_RECHECK_TEXT)
    expect(planRecheckText({ needs_recheck: false })).toBeNull()
    expect(planRecheckText(null)).toBeNull()
  })
})

// GQ-5 D2 (benchmark 1.60): a total count across the asset is set aside saying why.
describe("GQ-5 the count of everything's words", () => {
  it("says why the question was set aside", () => {
    expect(SET_ASIDE_REASON_TEXT["degenerate_key:count_of_everything"]).toBe(
      "a total count of everything, with nothing broken down or filtered")
  })
})
