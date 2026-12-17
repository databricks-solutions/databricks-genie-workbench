// Lane B28d (the one figure per run, one rounding, and the by-level card's words.
import { describe, expect, it } from "vitest"
import type { LevelAccuracy, RunHeadline, RunSummary } from "@/types"
import { arrowPoints, pointsBetween } from "./genie-one-eval-v2"
import { runAccuracyPct } from "@/components/genie-one-eval/v2/results/run-accuracy"
import { levelSplitText, noHeadlineText } from "@/components/genie-one-eval/v2/results/level-headline-text"

const head = (right: number, evaluable: number, over: Partial<RunHeadline> = {}): RunHeadline => ({
  right, evaluable, total: evaluable, value: right / evaluable, reason: null, not_evaluable: 0,
  not_evaluable_by_reason: {}, partial: false, consistent: null, consistency_evaluable: 0, ...over,
})

describe("3.7: one rule for a change, the shown percentages' difference (G-JDG-09)", () => {
  it("62.5% against 38.4% is 63% and 38%, so ▲ 25 on every screen", () => {
    expect(pointsBetween(0.625, 0.384)).toBe(25)
  })

  it("the headline arrow is against the baseline's figure, by that rule", () => {
    const vs = { comparable: true, versions_differ: false, evaluable_in_both: 10 } as RunSummary["vs_baseline"]
    const run = { headline: head(5, 8), vs_baseline: vs, retest_of: null } as unknown as RunSummary
    expect(arrowPoints(run, { headline: head(38, 99) })).toBe(pointsBetween(5 / 8, 38 / 99))
  })

  it("the scope list's change reads the same", async () => {
    const { resultParts } = await import("@/components/genie-one-eval/scope/scopes-list-view")
    const row = { latest_run: { headline: { value: 0.625, evaluable: 8, total: 8 }, certified: null, defined: null,
      change_pts: 24.1 } } as never
    expect(resultParts(row)?.changeText).toBe("▲ 25 pts vs baseline")
  })
})

describe("3.1: a benchmark run's figure is its headline with levels", () => {
  it("reads the headline, with no by-level read", () => {
    const run = { run_id: "r", benchmark_version: 1, headline: head(2, 4, { levels: ["certified", "defined"] }) } as RunSummary
    expect(runAccuracyPct(run)).toBe(50)
  })
})

describe("3.5 and 3.8: the by-level card's words", () => {
  it("a failed or cancelled run says so", () => {
    expect(noHeadlineText({ ready: false, status: "failed" })).toMatch(/failed/)
    expect(noHeadlineText({ ready: false, status: "cancelled" })).toMatch(/cancelled/)
    expect(noHeadlineText({ ready: false, status: "running" })).toBe("Grading isn't finished.")
  })

  it("Certified and Defined each show their own count", () => {
    const row = (level: LevelAccuracy["level"], value: number, evaluable: number) =>
      ({ level, value, evaluable, total: evaluable, interval: null }) as LevelAccuracy
    expect(levelSplitText([row("certified", 0.75, 4), row("defined", 0, 0)])).toBe("Certified 3 of 4")
    expect(levelSplitText([row("certified", 1, 2), row("defined", 0.5, 2)])).toBe("Certified 2 of 2 · Defined 1 of 2")
  })
})
