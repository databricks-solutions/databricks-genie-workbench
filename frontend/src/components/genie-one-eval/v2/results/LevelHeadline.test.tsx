// @vitest-environment jsdom
import { act } from "react"
import type { ReactNode } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { LevelAccuracy, LevelScorecard } from "@/types"
import { LevelHeadline } from "./LevelHeadline"
import type { Load } from "./useLoad"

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

async function render(node: ReactNode) {
  await act(async () => root.render(node))
}
const q = (testId: string) => host.querySelector(`[data-testid="${testId}"]`)
const qa = (testId: string) => [...host.querySelectorAll(`[data-testid="${testId}"]`)]
const text = (testId: string) => q(testId)?.textContent ?? null
const ready = (data: LevelScorecard): Load<LevelScorecard> => ({ status: "ready", data })
const noop = () => {}

const row = (level: LevelAccuracy["level"], value: number | null, evaluable: number, total: number,
  interval: LevelAccuracy["interval"] = null): LevelAccuracy => ({ level, value, evaluable, total, interval })

/** A run whose headline is 6 of 7 Certified or Defined right, with Inferred and the Hand-off check beside it. */
function card(over: Partial<LevelScorecard> = {}): LevelScorecard {
  return {
    run_id: "11111111-1111-4111-8111-111111111111", status: "succeeded", ready: true, scope_id: "finance-revenue",
    scope_version: 3, benchmark_version: 1,
    headline: { levels: ["certified", "defined"], value: 6 / 7, evaluable: 7, total: 8, interval: { low: 0.4902, high: 0.9433 }, indicative: false },
    by_level: [
      row("certified", 0.8, 5, 5, { low: 0.376, high: 0.964 }),
      row("defined", 1, 2, 2, { low: 0.342, high: 1 }),
      row("inferred", 0.5, 2, 2, { low: 0.095, high: 0.905 }),
      row("handoff_check", 0.75, 4, 4, { low: 0.301, high: 0.954 }),
      row("not_scored", null, 0, 1),
    ],
    held_out: { by_level: [row("certified", 0.667, 3, 3, { low: 0.208, high: 0.939 })], too_few: true },
    contaminated: { count: 0, asset_refs: [] },
    route_and_relay: null, answer_quality: null, safety: null, coverage: null, judge_trust: [],
    review: { auto_qualified: 21, reviewed: 3 },
    ...over,
  }
}

describe("the benchmark run's headline by level", () => {
  it("wi_ux2_20 the headline reads N of M Certified or Defined right, and never a blended percentage", async () => {
    await render(<LevelHeadline load={ready(card())} onRetry={noop} />)

    expect(text("g1e-level-headline-count")).toBe("6 of 7 Certified or Defined right")
    expect(text("g1e-level-headline-count")).not.toContain("%")
    expect(text("g1e-level-headline-interval")).toBe("95% interval 49% to 94%")
  })

  it("wi_ux2_20 Inferred is its own figure, never counted into the headline", async () => {
    await render(<LevelHeadline load={ready(card())} onRetry={noop} />)

    expect(text("g1e-level-headline-count")).toBe("6 of 7 Certified or Defined right")
    const apart = qa("g1e-level-apart")
    expect(apart.map((el) => el.getAttribute("data-level"))).toEqual(["inferred", "handoff_check"])
    expect(apart[0].querySelector('[data-testid="g1e-level-marker"]')?.getAttribute("data-level")).toBe("inferred")
    expect(apart[0].textContent).toContain("Inferred")
    expect(apart[0].textContent).toContain("1 of 2 right")
  })

  it("wi_m3g_18 the Hand-off check is a separate figure beside the headline, under its own name", async () => {
    await render(<LevelHeadline load={ready(card())} onRetry={noop} />)

    const handoff = qa("g1e-level-apart").find((el) => el.getAttribute("data-level") === "handoff_check")!
    expect(handoff.querySelector('[data-testid="g1e-level-marker"]')?.getAttribute("data-level")).toBe("handoff")
    expect(handoff.textContent).toContain("Hand-off check")
    expect(handoff.textContent).toContain("3 of 4 right")
    expect(handoff.textContent).toContain("95% interval 30% to 95%")
  })

  it("wi_m3g_18 an indicative headline reads Indicative: N questions", async () => {
    await render(<LevelHeadline load={ready(card({
      headline: { levels: ["certified", "defined"], value: 6 / 7, evaluable: 7, total: 8, interval: { low: 0.4, high: 0.9 }, indicative: true },
    }))} onRetry={noop} />)

    expect(text("g1e-level-headline-indicative")).toBe("Indicative: 7 questions")
  })

  it("wi_m3g_18 a headline at the floor is not indicative", async () => {
    await render(<LevelHeadline load={ready(card())} onRetry={noop} />)

    expect(q("g1e-level-headline-indicative")).toBeNull()
  })

  it("wi_m3g_18 held-out under the floor reads Too few held out to check fixes (N), never a percentage", async () => {
    await render(<LevelHeadline load={ready(card())} onRetry={noop} />)

    // Walk 3: they were asked, and how they did is said, apart from the headline and never as a percentage.
    expect(text("g1e-held-out-too-few")).toBe("Held out, never used to choose fixes: 2 of 3 right. Too few held out to check fixes (3).")
    expect(text("g1e-held-out-too-few")).not.toContain("%")
    expect(q("g1e-held-out")).toBeNull()
  })

  it("L3-40 a held-out question none of which could be checked says so, under the floor too", async () => {
    await render(<LevelHeadline load={ready(card({ held_out: { by_level: [row("certified", null, 0, 1, null)], too_few: true } }))} onRetry={noop} />)
    expect(text("g1e-held-out-too-few")).toBe("Held out, never used to choose fixes: none could be checked. Too few held out to check fixes (1).")
  })

  it("wi_m3g_18 held-out at the floor is shown as a count apart from the headline", async () => {
    await render(<LevelHeadline load={ready(card({
      held_out: { by_level: [row("certified", 0.6, 5, 5, null), row("defined", 1, 2, 2, null)], too_few: false },
    }))} onRetry={noop} />)

    expect(q("g1e-held-out-too-few")).toBeNull()
    expect(text("g1e-held-out")).toBe("Held out, never used to choose fixes: 5 of 7 Certified or Defined right")
    expect(text("g1e-level-headline-count")).toBe("6 of 7 Certified or Defined right")
  })

  it("wi_m3g_18 nothing evaluable reads as no question checked, never as 0 of 0", async () => {
    await render(<LevelHeadline load={ready(card({
      headline: { levels: ["certified", "defined"], value: null, evaluable: 0, total: 8, interval: null, indicative: true },
    }))} onRetry={noop} />)

    expect(text("g1e-level-headline-none")).toBe("No Certified or Defined question could be checked.")
    expect(q("g1e-level-headline-count")).toBeNull()
  })

  it("wi_m3g_18 an unfinished run says grading isn't finished and lists nothing", async () => {
    await render(<LevelHeadline load={ready(card({ ready: false, status: "running", headline: null, by_level: [], held_out: { by_level: [], too_few: true } }))} onRetry={noop} />)

    expect(text("g1e-level-headline-none")).toBe("Grading isn't finished.")
    expect(qa("g1e-level-apart")).toHaveLength(0)
  })

  // JUDGE-1 (api 1.195): no judge-trust line, even where an older reply carries judge_trust.
  it("judge1 no judge-trust line shows and no calibration word, whatever judge_trust holds", async () => {
    const judges = [
      { judge: "correctness", status: "calibrated" as const, kappa: 0.82, pairs: 30, reason: null },
      { judge: "groundedness", status: "uncalibrated" as const, kappa: null, pairs: 12, reason: "fewer_than_30_pairs" },
    ]
    await render(<LevelHeadline load={ready(card({ judge_trust: judges }))} onRetry={noop} />)

    expect(q("g1e-level-judges")).toBeNull()
    expect(qa("g1e-level-judge")).toHaveLength(0)
    expect(host.textContent?.toLowerCase()).not.toContain("calibrat")
    expect(host.textContent).not.toMatch(/of the 30/)
    expect(text("g1e-level-headline-count")).toBe("6 of 7 Certified or Defined right")
  })

  it("wi_m3g_18 W73 the off-route count opens exactly the questions it counts (api 1.190 off_route_ids) (AC-WI-M3G-18.2)", async () => {
    // The walk on dev: "1 off-route" opened route:off_route, which keeps every question whose route check says
    // off_route, right or wrong. The count is right answers by another route; the link opens those IDs.
    const onOpenQuestions = vi.fn()
    const routeAndRelay = { route_match: { value: 0.6, evaluable: 5, total: 5 }, relay: { value: 1, evaluable: 5, total: 5 },
      off_route: 2, off_route_ids: ["q-03", "q-11"] }
    await render(<LevelHeadline load={ready(card({ route_and_relay: routeAndRelay }))} onRetry={noop} onOpenQuestions={onOpenQuestions} />)

    expect(text("g1e-level-off-route")).toBe("2 off-route")
    await act(async () => (q("g1e-level-off-route") as HTMLButtonElement).click())
    expect(onOpenQuestions).toHaveBeenCalledWith({ label: "Off-route, otherwise right", questionIds: ["q-03", "q-11"] })
  })

  it("wi_m3g_18 contaminated questions are counted with their asset refs, never their text", async () => {
    await render(<LevelHeadline load={ready(card({ contaminated: { count: 1, asset_refs: ["main.demo.mv_revenue"] } }))} onRetry={noop} />)

    expect(text("g1e-level-contaminated")).toBe("1 not scored: found in an asset's current context (main.demo.mv_revenue)")
  })

  it("wi_m3g_18 the same ground truth explainer link appears on every level figure's screen", async () => {
    await render(<LevelHeadline load={ready(card())} onRetry={noop} />)

    expect(text("g1e-level-explainer-open")).toBe("What is this based on?")
  })

  it("wi_m3g_18 a level figure that failed to load says so and offers a retry, with no count", async () => {
    await render(<LevelHeadline load={{ status: "error", error: new Error("boom") }} onRetry={noop} />)

    expect(q("g1e-level-headline-error")).not.toBeNull()
    expect(q("g1e-level-headline-count")).toBeNull()
  })

  it("wi_m3g_18 a backend without the by-level scorecard says so", async () => {
    await render(<LevelHeadline load={{ status: "not_built" }} onRetry={noop} />)

    expect(text("g1e-level-headline-not-built")).toBe("This version of the backend doesn't report answer accuracy by level.")
  })
})
