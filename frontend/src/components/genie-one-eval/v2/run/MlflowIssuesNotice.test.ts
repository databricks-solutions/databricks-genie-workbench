import { describe, expect, it } from "vitest"
import { mlflowNotices } from "./mlflow-notices"

describe("mlflowNotices (G2: the run page names an MLflow issue in plain words)", () => {
  it("says the judges couldn't read the answers when their traces never reached the trace store", () => {
    expect(mlflowNotices([{ step: "grade.trace_rebuild", reason: "not_landed", count: 14 }])).toEqual([
      "AI judges couldn't read 14 answers: their traces never reached the trace store. Check the trace-store row in Setup.",
    ])
  })

  it("says the traces came back different when they landed with other evidence, whatever the parts", () => {
    const [note] = mlflowNotices([{ step: "grade.trace_rebuild", reason: "not_in_sync:answer+reads", count: 1 }])
    expect(note).toContain("AI judges couldn't read 1 answer")
    expect(note).toContain("came back different")
  })

  it("counts the results that have no judge feedback", () => {
    expect(mlflowNotices([{ step: "grade.feedback_missing", reason: null, count: 214 }])).toEqual([
      "214 results have no AI judge feedback in MLflow.",
    ])
  })

  it("shows nothing for a step or reason it doesn't name, never its raw text", () => {
    expect(mlflowNotices([{ step: "prepare.snapshot", reason: "missing", count: null }])).toEqual([])
    expect(mlflowNotices([])).toEqual([])
  })
})
