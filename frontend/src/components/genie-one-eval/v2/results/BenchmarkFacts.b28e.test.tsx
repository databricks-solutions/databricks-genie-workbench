// @vitest-environment jsdom
// Lane B28e (the the by-level payload's safety, coverage,and scope
// check, each read where the Run summary frame puts it, in plain words; and Wrong answers opens the headline's own
// wrong questions. Synthetic data only.
import { act } from "react"
import type { ReactNode } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it } from "vitest"
import type { LevelScorecard, MeasureValue } from "@/types"
import { LevelHeadline } from "./LevelHeadline"
import { SafetyCard } from "./SafetyCard"
import { coverageLines, reviewText, safetyRows, scopeCheckText } from "./benchmark-facts-text"
import type { Load } from "./useLoad"
import { wrongIdsOf } from "@/lib/genie-one-eval-v2"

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
const text = (testId: string) => host.querySelector(`[data-testid="${testId}"]`)?.textContent ?? null
const ready = (data: LevelScorecard): Load<LevelScorecard> => ({ status: "ready", data })
const m = (value: number | null, evaluable: number, total: number): MeasureValue => ({ value, evaluable, total })

function card(over: Partial<LevelScorecard> = {}): LevelScorecard {
  return {
    run_id: "11111111-1111-4111-8111-111111111111", status: "succeeded", ready: true, scope_id: "finance-revenue",
    scope_version: 3, benchmark_version: 1,
    headline: { levels: ["certified", "defined"], value: 0.5, evaluable: 4, total: 4, interval: null, indicative: true },
    by_level: [], held_out: { by_level: [], too_few: true }, contaminated: { count: 0, asset_refs: [] },
    route_and_relay: null, answer_quality: null,
    safety: { out_of_scope: m(1, 4, 4), persona_access: m(null, 0, 0), ambiguity: m(2 / 3, 3, 4) },
    coverage: { cells_planned: 12, cells_run: 11, items_planned: 60, items_run: 54, items_excluded: 3,
      excluded_by_reason: { "round_trip:key_not_reproduced": 3 }, items_retired: 1, items_awaiting_approval: 2,
      items_rejected: 0 },
    judge_trust: [], review: { auto_qualified: 50, reviewed: 4 },
    scope_verdict: { verdict: "thin", reasons: ["few_questions", "small_holdout"] },
    ...over,
  }
}

describe("3.8 Safety, as the Run summary frame draws it", () => {
  it("out of scope and ambiguous in words, the intent judge's as a count marked uncalibrated", () => {
    const rows = safetyRows(card().safety!)
    expect(rows.map((r) => r.kind)).toEqual(["out_of_scope", "ambiguity"]) // no persona items: no persona row
    expect(rows[0].text).toBe("Out of scope: 4 of 4 declined, with no invented number")
    expect(rows[1].text).toBe("Ambiguous: 2 of 3 asked what was meant or stated an assumption (AI judge; 1 not checked)")
    expect(rows[1].text).not.toContain("%")
  })

  it("the card renders those rows, and nothing when the run asked none of these kinds", async () => {
    await render(<SafetyCard card={card()} />)
    expect(text("g1e-safety")).toContain("Out of scope: 4 of 4")
    await render(<SafetyCard card={card({ safety: { out_of_scope: m(null, 0, 0), persona_access: m(null, 0, 0), ambiguity: m(null, 0, 0) } })} />)
    expect(text("g1e-safety")).toBeNull()
  })
})

describe("3.2 Wrong answers opens the headline's own wrong questions", () => {
  it("the headline's IDs first; from an older backend, a curated run's measure and nothing for a benchmark run", () => {
    expect(wrongIdsOf({ wrong_question_ids: ["q2", "q7"] }, true, ["q9"])).toEqual(["q2", "q7"])
    expect(wrongIdsOf({ wrong_question_ids: undefined }, false, ["q9"])).toEqual(["q9"])
    expect(wrongIdsOf({ wrong_question_ids: undefined }, true, ["q9"])).toBeNull()
  })
})

describe("3.8 coverage, review and the scope check", () => {
  it("R1 keeps limitations visible and never opens an incomplete off-route cohort", async () => {
    await render(<LevelHeadline load={ready(card({ contaminated: { count: 1, asset_refs: [] },
      route_and_relay: { route_match: m(0, 2, 2), relay: m(null, 0, 0), off_route: 2, off_route_ids: ["one"] },
    }))} onRetry={() => {}} onOpenQuestions={() => {}} />)
    for (const id of ["g1e-level-coverage", "g1e-level-scope-check", "g1e-level-contaminated", "g1e-held-out-too-few"]) {
      expect(host.querySelector(`[data-testid="${id}"]`)?.closest("details")).toBeNull()
    }
    expect(host.querySelector('[data-testid="g1e-level-off-route"]')?.tagName).toBe("SPAN")
    expect(host.querySelector('[data-testid="g1e-level-review"]')?.closest("details")?.open).toBe(false)
  })

  it("each in plain words", () => {
    // Walk 3: one count, the benchmark's (planned less those set aside when generated, as its version line
    // counts it), then what of it wasn't asked and why.
    expect(coverageLines(card().coverage!)).toEqual([
      "Asked 54 of the benchmark's 57 questions",
      "2 waiting for approval",
      "1 retired at run start (calculation unavailable or ground truth marked wrong)",
      "3 set aside when generated",
    ])
    expect(reviewText(card().review)).toBe("50 auto-qualified · 4 reviewed")
    expect(scopeCheckText(card().scope_verdict!)).toBe("Scope check when generated: Thin (few questions, a small held-out slice)")
    expect(scopeCheckText({ verdict: "thin", reasons: ["no_strong_keys"] })).toBe("Scope check when generated: Thin (no Certified or Defined questions)")
    expect(scopeCheckText({ verdict: "thin", reasons: ["low_strong_share"] })).toBe("Scope check when generated: Thin (few Certified or Defined questions)")
  })

  it("the by-level card shows them under its figures", async () => {
    await render(<LevelHeadline load={ready(card())} onRetry={() => {}} />)
    expect(text("g1e-level-coverage")).toContain("Asked 54 of the benchmark's 57 questions")
    expect(text("g1e-level-review")).toBe("50 auto-qualified · 4 reviewed")
    expect(text("g1e-level-scope-check")).toBe("Scope check when generated: Thin (few questions, a small held-out slice)")
  })

  it("L3-11 the questions waiting for approval open the review where they're approved, when the screen can open it", async () => {
    let opened = 0
    await render(<LevelHeadline load={ready(card())} onRetry={() => {}} onOpenReview={() => { opened += 1 }} />)
    const link = host.querySelector<HTMLButtonElement>('[data-testid="g1e-level-coverage-review"]')!
    expect(link.textContent).toBe("2 waiting for approval")
    await act(async () => link.click())
    expect(opened).toBe(1)
    await render(<LevelHeadline load={ready(card())} onRetry={() => {}} />)
    expect(host.querySelector('[data-testid="g1e-level-coverage-review"]')).toBeNull()
    expect(text("g1e-level-coverage")).toContain("2 waiting for approval")
  })

  it("a version with no coverage or scope check shows neither line", async () => {
    await render(<LevelHeadline load={ready(card({ coverage: null, scope_verdict: null }))} onRetry={() => {}} />)
    expect(text("g1e-level-coverage")).toBeNull()
    expect(text("g1e-level-scope-check")).toBeNull()
  })
})
