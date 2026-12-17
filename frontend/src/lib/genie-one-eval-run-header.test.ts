// The run header's time and version read as a person would write them. Behaviour only.
import { describe, expect, it } from "vitest"
import { elapsedText } from "./genie-one-eval-progress"
import { versionText } from "./genie-one-eval-v2"

const START = "2026-11-06T14:02:00Z"
const after = (minutes: number) => Date.parse(START) + minutes * 60_000

describe("lane Q9: the run header", () => {
  it("counts a long run in hours, and a very long one in days, never thousands of minutes", () => {
    expect(elapsedText(START, after(125))).not.toMatch(/\b\d{3,} min\b/)
    expect(elapsedText(START, after(40815))).not.toMatch(/\d{3,}/)
    expect(elapsedText(START, after(40815))).toMatch(/day/)
    expect(elapsedText(START, after(6))).toMatch(/6 min/)
  })

  it("never writes a version's v twice", () => {
    const run = { question_set_name: "Finance + Sales", benchmark_version: null }
    expect(versionText({ ...run, question_set_version: "v3" })).not.toMatch(/v\s*v/)
    expect(versionText({ ...run, question_set_version: "0123456789abcdef" })).toMatch(/^v /)
  })
})
