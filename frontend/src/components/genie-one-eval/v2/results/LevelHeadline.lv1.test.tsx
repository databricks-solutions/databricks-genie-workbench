// @vitest-environment jsdom
/**
 * a generated benchmark whose questions are all Not scored (draft: no
 * answer key) read "No Certified or Defined question could be checked" and, on the Inferred and Hand-off lines, "No
 * question could be checked", though nothing was there to check. Each line now says what it holds: a level with no
 * questions says so in its own words, a level whose questions couldn't be checked says how many, and the Not scored
 * questions have their own line. Synthetic data only.
 */
import { act } from "react"
import type { ReactNode } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it } from "vitest"
import type { LevelAccuracy, LevelScorecard } from "@/types"
import { LevelHeadline } from "./LevelHeadline"
import { apartText, noHeadlineText, notScoredText } from "./level-headline-text"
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

const row = (level: LevelAccuracy["level"], value: number | null, evaluable: number, total: number): LevelAccuracy =>
  ({ level, value, evaluable, total, interval: null })

/** The sandbox run's shape: every question Not scored, no other level holds one. */
function allDraft(over: Partial<LevelScorecard> = {}): LevelScorecard {
  return {
    run_id: "11111111-1111-4111-8111-111111111111", status: "succeeded", ready: true, scope_id: "orders",
    scope_version: 2, benchmark_version: 3,
    headline: { levels: ["certified", "defined"], value: null, evaluable: 0, total: 0, interval: null, indicative: true },
    by_level: [row("certified", null, 0, 0), row("defined", null, 0, 0), row("inferred", null, 0, 0),
      row("handoff_check", null, 0, 0), row("not_scored", null, 0, 18)],
    held_out: { by_level: [], too_few: true },
    contaminated: { count: 0, asset_refs: [] },
    route_and_relay: null, answer_quality: null, safety: null, coverage: null, judge_trust: [],
    review: { auto_qualified: 18, reviewed: 0 },
    ...over,
  }
}

const apartLine = (level: string) => qa("g1e-level-apart").find((el) => el.getAttribute("data-level") === level)!

describe("lv1 every level line says what it holds", () => {
  it("lv1 a benchmark with no Certified or Defined question says so, never that one couldn't be checked", async () => {
    await render(<LevelHeadline load={ready(allDraft())} onRetry={noop} />)

    expect(text("g1e-level-headline-none")).toBe("No Certified or Defined questions in this benchmark.")
  })

  it("lv1 an empty level says it has no questions; never 'No question could be checked'", async () => {
    await render(<LevelHeadline load={ready(allDraft())} onRetry={noop} />)

    expect(apartLine("inferred").querySelector('[data-testid="g1e-level-apart-count"]')?.textContent)
      .toBe("No Inferred questions in this benchmark")
    expect(apartLine("handoff_check").querySelector('[data-testid="g1e-level-apart-count"]')?.textContent)
      .toBe("No Hand-off checks in this benchmark")
    expect(host.textContent).not.toContain("No question could be checked")
  })

  it("lv1 counts Not scored separately without guessing why the answers weren't checked", async () => {
    await render(<LevelHeadline load={ready(allDraft())} onRetry={noop} />)

    const line = q("g1e-level-not-scored")!
    expect(line.querySelector('[data-testid="g1e-level-marker"]')?.getAttribute("data-level")).toBe("not_scored")
    expect(text("g1e-level-not-scored-count")).toBe(
      "18 not scored: these answers weren't checked and don't count toward accuracy")
    expect(line.textContent).not.toMatch(/answer[ -]key|two AI models|SQL/i)
    // never one of the figures beside the headline
    expect(qa("g1e-level-apart").map((el) => el.getAttribute("data-level"))).toEqual(["inferred", "handoff_check"])
  })

  it("lv1 a level whose questions couldn't be checked says how many", async () => {
    await render(<LevelHeadline load={ready(allDraft({
      by_level: [row("certified", null, 0, 0), row("defined", null, 0, 0), row("inferred", null, 0, 4),
        row("handoff_check", null, 0, 0), row("not_scored", null, 0, 0)],
    }))} onRetry={noop} />)

    expect(apartLine("inferred").querySelector('[data-testid="g1e-level-apart-count"]')?.textContent)
      .toBe("None of 4 could be checked")
    expect(q("g1e-level-not-scored")).toBeNull()
  })

  it("lv1 the words: the headline keeps 'could be checked' when Certified or Defined questions were asked", () => {
    const asked = [row("certified", null, 0, 3), row("defined", null, 0, 0)]
    expect(noHeadlineText({ ready: true, status: "succeeded", by_level: asked }))
      .toBe("No Certified or Defined question could be checked.")
    expect(noHeadlineText({ ready: true, status: "succeeded", by_level: [] }))
      .toBe("No Certified or Defined question could be checked.")
    expect(apartText(row("inferred", 0.5, 4, 5))).toBe("2 of 4 right")
    expect(notScoredText(row("not_scored", null, 0, 1))).toBe(
      "1 not scored: this answer wasn't checked and doesn't count toward accuracy")
    expect(notScoredText(row("not_scored", null, 0, 0))).toBeNull()
  })
})
