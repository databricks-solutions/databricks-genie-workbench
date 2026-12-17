/**
 * Lane Q26i (3 W3-1, a choice): a step names where on the path the answer went wrong, as a stage,
 * never what went right. One label map (package/diagnosis.yaml steps), read by every screen that names a step: the
 * question panel's "Where it went wrong", Fixes' cause line and filters, and the path map's stages.
 */
import { describe, expect, it } from "vitest"
import { STEP_LABEL, stageLabel } from "@/lib/genie-one-eval-v2"
import { stepText } from "@/lib/genie-one-eval-fixes"
import { STAGE_LABEL, TEXT_STEP, stepTitle } from "@/components/genie-one-eval/v2/pathmap/pathmap-copy"

describe("q26i W3-1 step names as stages", () => {
  it("names the six steps as stages", () => {
    expect({ ...STEP_LABEL }).toEqual({
      1: "Understanding the question",
      2: "Finding the sources",
      3: "Routing",
      4: "Querying",
      5: "Answering",
      6: "Keeping track",
    })
  })

  it("Fixes' cause line reads the stage beside the cause", () => {
    expect(stepText({ category: "conflicting_definitions", evidence: {} })).toBe("Finding the sources")
    expect(stepText({ category: "wrong_agent", evidence: {} })).toBe("Routing")
  })

  it("the path's stages read the same map", () => {
    expect(stageLabel("understood")).toBe(STEP_LABEL[1])
    expect(stageLabel("found_sources")).toBe(STEP_LABEL[2])
    expect(stageLabel("routed")).toBe(STEP_LABEL[3])
    expect(stageLabel("queried")).toBe(STEP_LABEL[4])
    expect(stageLabel("answered")).toBe(STEP_LABEL[5])
    expect(stageLabel("question")).toBe("Question")
    for (const stage of ["question", "understood", "found_sources", "routed", "queried", "answered"] as const) {
      expect(STAGE_LABEL[stage], stage).toBe(stageLabel(stage))
      expect(TEXT_STEP[stage], stage).toBe(stageLabel(stage))
    }
    expect(stepTitle(3, 6, "found_sources")).toBe("Step 3 of 6 · Finding the sources")
  })

  it("no label claims what went right", () => {
    const all = [...Object.values(STEP_LABEL), ...Object.values(STAGE_LABEL)]
    for (const word of ["Understood", "Found", "Routed", "Queried", "Answered", "Kept", "Chose", "Ran", "supported"]) {
      expect(all.filter((l) => l.includes(word)), word).toEqual([])
    }
  })
})
