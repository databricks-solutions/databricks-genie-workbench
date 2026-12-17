import { readFileSync } from "node:fs"
import { dirname, join } from "node:path"
import { fileURLToPath } from "node:url"
import { describe, expect, it } from "vitest"
import { COST_REASON_TEXT, costReasonOf, costReasonsOf } from "@/lib/genie-one-eval"

// report/cost.py's constants that aren't reasons: statuses, the draft marker and a cost_json key.
const NOT_REASONS = new Set(["pending", "joined", "not_evaluable", "draft", "asking_window"])

function engineReasons(): string[] {
  const here = dirname(fileURLToPath(import.meta.url))
  const source = readFileSync(join(here, "../../../packages/genie-one-eval/src/genie_one_eval/report/cost.py"), "utf8")
  return [...source.matchAll(/^[A-Z_]+ = "([a-z_]+)"/gm)].map((m) => m[1]).filter((code) => !NOT_REASONS.has(code))
}

describe("wi_m2_12 every cost reason the engine writes reads in words (D4, uc 1.22)", () => {
  it("wi_m2_12 report/cost.py's reasons each have a phrase", () => {
    const reasons = engineReasons()
    expect(reasons).toContain("runs_read_failed")
    expect(reasons.filter((code) => !Object.hasOwn(COST_REASON_TEXT, code))).toEqual([])
  })

  it("wi_m2_12 a run with no asking window, or other runs unread, reads its reason, never the code", () => {
    expect(costReasonsOf("genie:run_window_unknown")?.map((r) => r.text)).toEqual(["the run's asking hours weren't recorded"])
    expect(costReasonsOf("job_compute:billing_not_landed, genie:runs_read_failed")?.map((r) => r.text)).toEqual([
      "not joined at publish, never re-read", "the other runs couldn't be read, so sharing an hour can't be ruled out"])
    expect(costReasonOf("run_not_finished")?.text).toBe("the run hasn't finished")
  })
})
