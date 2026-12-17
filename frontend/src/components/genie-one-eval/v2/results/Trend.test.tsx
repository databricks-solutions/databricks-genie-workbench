// @vitest-environment jsdom
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it } from "vitest"
import type { HeadlineAccuracy, RunHeadline, RunSummary } from "@/types"
import { runSummary } from "../../fixtures"
import { AccuracyTrendCard, Sparkline, TrendChart } from "./Trend"

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

const headline = (right: number, evaluable: number): RunHeadline => ({
  right, evaluable, total: 40, value: right / evaluable, reason: null, not_evaluable: 40 - evaluable,
  not_evaluable_by_reason: {}, partial: false, consistent: null, consistency_evaluable: 0,
})
const run = (id: string, day: number, right: number): RunSummary =>
  runSummary({ run_id: id, started_at: `2026-11-0${day}T10:00:00Z`, headline: headline(right, 37) })

const level = (value: number): HeadlineAccuracy => ({ levels: ["certified", "defined"], value, evaluable: 4, total: 4, interval: null, indicative: false })
const benchmarkRun = (id: string, day: number, right: number): RunSummary => ({ ...run(id, day, right), benchmark_version: 1 })

describe("wi_m3g_18 a benchmark run's trend point is its by-level headline, never the blend (gap 10)", () => {
  it("names only the levels that count for benchmark runs, not for other runs", async () => {
    for (const shown of [benchmarkRun("b", 1, 20), run("r", 2, 18)]) {
      await act(async () => root.render(<AccuracyTrendCard runs={[shown]} shown={shown} baselineId={null}
        history={{ figures: new Map(), pending: false, unavailable: false }} />))
      expect(host.querySelector("[data-testid='g1e-trend-title']")?.textContent)
        .toBe(shown.benchmark_version == null ? "Answer accuracy over time" : "Answer accuracy over time (Certified + Defined questions)")
    }
  })

  it("wi_m3g_18 the sparkline plots each benchmark run's by-level value, not its blended headline", async () => {
    const levels = new Map([["r-1", level(0.5)], ["r-2", level(0.75)]])
    await act(async () => root.render(<Sparkline runs={[benchmarkRun("r-1", 1, 20), benchmarkRun("r-2", 3, 26)]} levels={levels} />))
    expect(host.querySelector("[data-testid='g1e-sparkline']")?.getAttribute("aria-label"))
      .toBe("Answer accuracy over the last 2 comparable runs: 50%, 75%")
  })

  it("wi_m3g_18 a benchmark run whose by-level figure isn't known is left out, never shown as its blend", async () => {
    const levels = new Map([["r-1", level(0.5)]])
    await act(async () => root.render(<Sparkline runs={[benchmarkRun("r-1", 1, 20), benchmarkRun("r-2", 3, 26)]} levels={levels} />))
    expect(host.querySelector("[data-testid='g1e-sparkline']")).toBeNull()
  })

  it("wi_m3g_18 the trend chart's points are the by-level figures too", async () => {
    const levels = new Map([["r-1", level(0.5)], ["r-2", level(0.75)]])
    await act(async () => root.render(<TrendChart runs={[benchmarkRun("r-1", 1, 20), benchmarkRun("r-2", 3, 26)]} baselineId={null} levels={levels} />))
    expect(host.querySelectorAll("[data-testid='g1e-trend-point']")).toHaveLength(2)
    expect(host.querySelector("[data-testid='g1e-trend']")?.textContent).toContain("Answer accuracy over 2 comparable runs")
  })
})

describe("wi_ux2_03 the sparkline (AC-WI-UX2-03.1)", () => {
  it("wi_ux2_03 one run is no trend: nothing is drawn", async () => {
    await act(async () => root.render(<Sparkline runs={[run("r-1", 1, 20)]} />))
    expect(host.querySelector("[data-testid='g1e-sparkline']")).toBeNull()
  })

  it("wi_ux2_03 two or more runs draw a line whose label reads each percentage, oldest first", async () => {
    await act(async () => root.render(<Sparkline runs={[run("r-1", 1, 20), run("r-2", 3, 26)]} />))
    expect(host.querySelector("[data-testid='g1e-sparkline']")?.getAttribute("aria-label"))
      .toBe("Answer accuracy over the last 2 comparable runs: 54%, 70%")
  })
})

describe("wi_ux2_08 the trend chart (AC-WI-UX2-08.1)", () => {
  it("wi_ux2_08 a dot per run, the baseline as ★, and a caption naming the span", async () => {
    await act(async () => root.render(<TrendChart runs={[run("r-1", 1, 20), run("r-2", 3, 26), run("r-3", 5, 30)]} baselineId="r-1" />))
    expect(host.querySelectorAll("[data-testid='g1e-trend-point']")).toHaveLength(2)
    expect(host.querySelectorAll("[data-testid='g1e-trend-baseline']")).toHaveLength(1)
    expect(host.querySelector("#g1e-trend-caption")?.textContent).toMatch(/^Answer accuracy over 3 comparable runs, .+ to .+\. ★ marks the baseline\./)
  })

  it("wi_ux2_08 a baseline outside the plotted runs draws no ★", async () => {
    await act(async () => root.render(<TrendChart runs={[run("r-2", 3, 26), run("r-3", 5, 30)]} baselineId="r-1" />))
    expect(host.querySelectorAll("[data-testid='g1e-trend-baseline']")).toHaveLength(0)
    expect(host.querySelectorAll("[data-testid='g1e-trend-point']")).toHaveLength(2)
  })
})

describe("wi_ux2_10 the trend chart matches the frame (AC-WI-UX2-10.5: gridlines and dates)", () => {
  const labels = (selector: string) => [...host.querySelectorAll(selector)].map((el) => el.textContent)

  it("wi_ux2_10 a labelled gridline every 10 points spans the plotted range", async () => {
    // 54%, 70%, 81%: padded by 5 and rounded out to tens, 40% to 90%.
    await act(async () => root.render(<TrendChart runs={[run("r-1", 1, 20), run("r-2", 3, 26), run("r-3", 5, 30)]} baselineId={null} />))
    expect(labels("[data-testid='g1e-trend-grid-label']")).toEqual(["40%", "50%", "60%", "70%", "80%", "90%"])
    expect(host.querySelectorAll("[data-testid='g1e-trend-grid'] line")).toHaveLength(6)
  })

  it("wi_ux2_10 each run has its date under it, and a second run on one day its time", async () => {
    const sameDay = runSummary({ run_id: "r-4", started_at: "2026-11-05T15:30:00Z", headline: headline(31, 37) })
    await act(async () => root.render(<TrendChart runs={[run("r-1", 1, 20), run("r-3", 5, 30), sameDay]} baselineId={null} />))
    const dates = labels("[data-testid='g1e-trend-date']")
    expect(dates).toHaveLength(3)
    expect(dates[0]).toMatch(/^\d{1,2} Nov$/)
    expect(dates[1]).toMatch(/^\d{1,2} Nov$/)
    expect(dates[2]).toMatch(/^\d{2}:\d{2}$/)
  })

  it("wi_ux2_10 the baseline keeps its dot, with the ★ above it, and the chart fills its card", async () => {
    await act(async () => root.render(<TrendChart runs={[run("r-1", 1, 20), run("r-2", 3, 26)]} baselineId="r-1" />))
    const star = host.querySelector("[data-testid='g1e-trend-baseline']")!
    const dot = host.querySelector("[data-testid='g1e-trend-baseline-point']")!
    expect(Number(star.getAttribute("y"))).toBeLessThan(Number(dot.getAttribute("cy")))
    expect(host.querySelector("svg")!.getAttribute("class")).not.toMatch(/max-w-/)
  })
})

describe("L3-12 one comparable run is a line, not a chart (walk 3)", () => {
  it("L3-12 a single run says its figure in a line and draws no axis", async () => {
    const levels = new Map([["r-1", level(1)]])
    await act(async () => root.render(<TrendChart runs={[benchmarkRun("r-1", 1, 20)]} baselineId={null} levels={levels} />))
    expect(host.querySelector("svg")).toBeNull()
    expect(host.querySelector('[data-testid="g1e-trend-one"]')?.textContent).toMatch(/^One comparable run so far: 100%, .+\. The trend draws once there are two\.$/)
  })

  it("L3-12 two runs still draw the chart", async () => {
    const levels = new Map([["r-1", level(0.5)], ["r-2", level(0.75)]])
    await act(async () => root.render(<TrendChart runs={[benchmarkRun("r-1", 1, 20), benchmarkRun("r-2", 3, 26)]} baselineId={null} levels={levels} />))
    expect(host.querySelector("svg")).not.toBeNull()
    expect(host.querySelector('[data-testid="g1e-trend-one"]')).toBeNull()
  })
})
