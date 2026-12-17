// @vitest-environment jsdom
/**
 * Walk 3: the result blocks' words agree with each other.
 * - L3-40: Answer accuracy keeps held-out answers separate from the headline and the suggestions.
 * - L3-10, as JUDGE-1 amends it: How answers were made shows the groundedness figure with no calibration words.
 * - L3-2: How answers were made names its base, every question asked, when the headline counts fewer.
 * Synthetic data only.
 */
import { act } from "react"
import type { ReactNode } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it } from "vitest"
import type { LevelScorecard, RunHeadline, Scorecard } from "@/types"
import { HIDDEN_RECOMMENDATION, RECOMMENDATION_EXAMPLE, SCORECARD_EXAMPLE } from "../../fixtures"
import { AnswersCard, CausesBlock } from "./blocks"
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

const render = async (node: ReactNode) => act(async () => root.render(node))
const text = (id: string) => host.querySelector(`[data-testid="${id}"]`)?.textContent ?? null
const noop = () => {}
const ready = <T,>(data: T): Load<T> => ({ status: "ready", data })

describe("L3-40 the headline all right and a held-out question wrong", () => {
  it("R1 overlapping proposals can concern a correct answer", async () => {
    const load = ready([RECOMMENDATION_EXAMPLE, { ...HIDDEN_RECOMMENDATION, evidence: RECOMMENDATION_EXAMPLE.evidence }])
    await render(<CausesBlock load={load} onOpen={noop} onRetry={noop} />)
    expect(text("g1e-causes")).toContain("Suggested changes for this run")
    expect(text("g1e-causes")).toContain("more than one")
    expect(text("g1e-causes")).not.toContain("wrong")
  })
  it("L3-40 says no headline question was wrong, and that the held-out one was asked and how it did", async () => {
    const card = levels({ held_out: { too_few: true, by_level: [{ level: "certified", value: 0, evaluable: 1, total: 1, interval: null }] } })
    await render(<LevelHeadline load={ready(card)} onRetry={noop} />)
    expect(text("g1e-level-headline-count")).toBe("1 of 1 Certified or Defined right")
    expect(text("g1e-held-out-too-few")).toContain("0 of 1 right")
  })

  it("L3-40 with no held-out question, nothing more is said", async () => {
    await render(<CausesBlock load={ready([])} onOpen={noop} onRetry={noop} />)
    expect(text("g1e-causes-none")).not.toContain("wrong")
    expect(text("g1e-causes-held-out")).toBeNull()
  })
})

const headline = (over: Partial<RunHeadline> = {}): RunHeadline => ({
  right: 1, evaluable: 1, total: 2, value: 1, reason: null, not_evaluable: 0, not_evaluable_by_reason: {}, partial: false,
  consistent: 0, consistency_evaluable: 2, ...over,
})
const levels = (over: Partial<LevelScorecard> = {}): LevelScorecard => ({
  run_id: "11111111-1111-4111-8111-111111111111", status: "succeeded", ready: true, scope_id: "s", scope_version: 1, benchmark_version: 1,
  headline: { levels: ["certified", "defined"], value: 1, evaluable: 1, total: 1, interval: null, indicative: true },
  by_level: [], held_out: { by_level: [], too_few: true }, contaminated: { count: 0, asset_refs: [] }, route_and_relay: null,
  answer_quality: { certified_source_share: { value: 0, evaluable: 2, total: 2 }, groundedness: { value: null, evaluable: 0, total: 2 },
    consistency: { value: 0, evaluable: 2, total: 2 } },
  judge_trust: [{ judge: "groundedness", status: "uncalibrated", kappa: null, pairs: 0, reason: "not_run" }],
  review: { auto_qualified: 2, reviewed: 0 },
  ...over,
} as LevelScorecard)
const SCORECARD = ready<Scorecard>({ ...SCORECARD_EXAMPLE, ready: true })

describe("L3-10 and L3-2 How answers were made", () => {
  // JUDGE-1 (api 1.195): the groundedness figure is its verdicts', with no calibration state
  // beside it, whatever an older reply's judge_trust says.
  it("judge1 the groundedness judge shows its figure and no calibration words", async () => {
    const quality = { certified_source_share: { value: 0, evaluable: 2, total: 2 }, groundedness: { value: 0.75, evaluable: 4, total: 4 },
      consistency: { value: 0, evaluable: 2, total: 2 } }
    await render(<AnswersCard title="How answers were made" headline={headline()} load={SCORECARD}
      levels={levels({ answer_quality: quality, judge_trust: [{ judge: "groundedness", status: "uncalibrated", kappa: null, pairs: 12, reason: "fewer_than_30_pairs" }] })}
      withFixConfidence={false} onOpenMeasure={noop} onRetry={noop} />)
    const row = text("g1e-answers-grounded") ?? ""
    expect(row).toBe("Grounded in its sources75% (3 of 4 evaluable)")  // the Row's label, then its value
    expect(row.toLowerCase()).not.toContain("calibrat")
    expect(row).not.toMatch(/pairs so far/)
  })

  it("judge1 a groundedness judge with nothing evaluable says so, never that it didn't run", async () => {
    await render(<AnswersCard title="How answers were made" headline={headline()} load={SCORECARD} levels={levels()} withFixConfidence={false} onOpenMeasure={noop} onRetry={noop} />)
    expect(text("g1e-answers-grounded")).toBe("Grounded in its sourcesNo questions could be checked")
  })

  it("L3-2 when the headline counts fewer questions than these rows, the card says what each counts", async () => {
    await render(<AnswersCard title="How answers were made" headline={headline()} load={SCORECARD} levels={levels()} withFixConfidence={false} onOpenMeasure={noop} onRetry={noop} />)
    expect(text("g1e-answers-base")).toBe("These rows count every question asked (2), held-out ones included; the headline counts the 1 Certified or Defined question not held out.")
  })

  it("L3-2 when both count the same questions, nothing more is said", async () => {
    await render(<AnswersCard title="How answers were made" headline={headline({ evaluable: 2, consistency_evaluable: 2 })} load={SCORECARD}
      levels={levels({ headline: { levels: ["certified", "defined"], value: 1, evaluable: 2, total: 2, interval: null, indicative: true } })}
      withFixConfidence={false} onOpenMeasure={noop} onRetry={noop} />)
    expect(text("g1e-answers-base")).toBeNull()
  })
})
