/**
 * Continue resumes at the step the person left off, derived from what the saved scope
 * holds (resumeStepOf), one test per resume point.
 */
import { describe, expect, it } from "vitest"
import { resumeStepOf } from "./wizard-steps"

const NOTHING = { resolved: false, plan_version: null, scope_check: null, active: null }

describe("UI-2b resumeStepOf: where a scope not generated yet resumes", () => {
  it("ui2b a draft with nothing done opens step 1, Choose", () => {
    expect(resumeStepOf(NOTHING)).toBe("scope")
  })

  it("ui2b a resolved scope its check says Can't plan opens Choose, where it's fixed", () => {
    expect(resumeStepOf({ ...NOTHING, resolved: true, scope_check: { verdict: "not_plannable" } })).toBe("scope")
  })

  it("ui2b a resolved scope with no plan opens Access, the first step not known to be done", () => {
    expect(resumeStepOf({ ...NOTHING, resolved: true, scope_check: { verdict: "adequate" } })).toBe("access")
    expect(resumeStepOf({ ...NOTHING, resolved: true, scope_check: { verdict: "thin" } })).toBe("access")  // Thin still plans
  })

  it("ui2b a scope with a plan saved opens Plan, where Generate starts", () => {
    expect(resumeStepOf({ ...NOTHING, resolved: true, scope_check: { verdict: "adequate" }, plan_version: 2 })).toBe("plan")
  })

  it("ui2b a scope generating opens Generate, where its progress shows", () => {
    expect(resumeStepOf({ ...NOTHING, resolved: true, plan_version: 2, active: { kind: "generate" } })).toBe("review")
  })
})
