// @vitest-environment jsdom
import { act } from "react"
import type { ReactNode } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { ApiError } from "@/lib/api"
import type { ChangeSummary, Measure, Recommendation, RunHeadline, Scorecard } from "@/types"
import { HIDDEN_RECOMMENDATION, RECOMMENDATION_EXAMPLE, SCORECARD_EXAMPLE, recommendation, scorecard } from "../../fixtures"
import { AnswersCard, CausesBlock, ChangesCard, FixesWaitingCard, HeadlineCard, NotMeasured } from "./blocks"
import type { Load } from "./useLoad"
import { exactIds } from "./cohorts"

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
const ready = <T,>(data: T): Load<T> => ({ status: "ready", data })
const measure = (id: Measure["id"]) => SCORECARD_EXAMPLE.measures.find((m) => m.id === id)!
const withMeasures = (...measures: Measure[]): Scorecard => scorecard({ measures })

const HEADLINE: RunHeadline = {
  right: 26, evaluable: 37, total: 40, value: 26 / 37, reason: null, not_evaluable: 3,
  not_evaluable_by_reason: { reference_no_access: 2, not_graded: 1 }, partial: false, consistent: 30, consistency_evaluable: 37,
}
const NOTHING: RunHeadline = {
  ...HEADLINE, right: null, evaluable: 0, value: null, reason: "nothing_evaluable", not_evaluable: 40,
  not_evaluable_by_reason: { not_graded: 40 }, consistent: null, consistency_evaluable: 0,
}

async function renderAnswers(load: Load<Scorecard>, opts: { headline?: RunHeadline; fix?: boolean; onOpen?: (m: Measure) => void; onRetry?: () => void } = {}) {
  const onOpen = opts.onOpen ?? vi.fn()
  await render(
    <AnswersCard title="Answer quality" headline={opts.headline ?? HEADLINE} load={load} withFixConfidence={opts.fix ?? true} onOpenMeasure={onOpen} onRetry={opts.onRetry ?? vi.fn()} />,
  )
  return onOpen
}

// Ported from ScorecardTiles.test.tsx (WI-UX2-04 retired the tiles): the
// measures beside accuracy keep the tiles' figure, coverage and open rules.
describe("wi_m2_14 Answer quality's measure rows (WI-M2-14, AC-01, AC-02, AC-WI-UX2-04.4)", () => {
  it("wi_m2_14 each computed measure shows its percentage with its coverage beside it (copy rules; G-JDG-09)", async () => {
    await renderAnswers(ready(SCORECARD_EXAMPLE))
    // Walk W21: a measure's fraction is the questions that passed of the evaluable ones, as Consistency's beside it.
    expect(q("g1e-answers-source-quality")?.textContent).toBe("Source quality57% (20 of 35 evaluable)")
    expect(text("g1e-answers-consistent")).toBe("Consistent across repeats81% (30 of 37 evaluable)")
  })

  it("walk W21: 0% Source quality over one evaluable question reads 0 of 1, never 1 of 1 beside 0%", async () => {
    await renderAnswers(ready(withMeasures({ ...measure("source_quality"), value: 0, evaluable: 1, total: 1, failed_question_ids: ["q-1"] })))
    expect(q("g1e-answers-source-quality")?.textContent).toBe("Source quality0% (0 of 1 evaluable)")
  })

  it("wi_m2_14 fix confidence counts misses: 67% over of 12 misses (architect copy ruling)", async () => {
    await renderAnswers(ready(SCORECARD_EXAMPLE))
    expect(q("g1e-answers-fix-confidence")?.textContent).toBe("Fix confidence67% (of 12 misses)")
  })

  it("wi_m2_14 fix confidence with 1 miss says of 1 miss", async () => {
    await renderAnswers(ready(withMeasures({ ...measure("fix_confidence"), value: 1, evaluable: 1, total: 1 })))
    expect(q("g1e-answers-fix-confidence")?.textContent).toBe("Fix confidence100% (of 1 miss)")
  })

  it("wi_m2_14 fix confidence with no misses says No misses, with no number, and isn't a button", async () => {
    for (const status of ["computed", "no_evaluable"] as const) {
      await renderAnswers(ready(withMeasures({ ...measure("fix_confidence"), status, value: null, evaluable: 0, total: 0, failed_question_ids: [] })))
      expect(q("g1e-answers-fix-confidence")?.textContent, status).toBe("Fix confidenceNo misses")
      expect(q("g1e-answers-fix-confidence-open"), status).toBeNull()
    }
  })

  it("wi_m2_14 a measure with 0 evaluable says No evaluable questions and shows no number (AC-WI-M2-14.2)", async () => {
    await renderAnswers(ready(withMeasures({ ...measure("source_quality"), value: 0, evaluable: 0 })))
    expect(q("g1e-answers-source-quality")?.textContent).toBe("Source qualityNo evaluable questions")
    expect(q("g1e-answers-source-quality-open")).toBeNull()
  })

  it("wi_m2_14 consistency with nothing evaluable shows no number, never 0%", async () => {
    await renderAnswers(ready(SCORECARD_EXAMPLE), { headline: NOTHING })
    expect(text("g1e-answers-consistent")).toBe("Consistent across repeatsNo questions could be checked")
  })

  it("wi_m2_14 a measure with failed questions opens them; one with none isn't a button (AC-WI-M2-14.3)", async () => {
    const onOpen = await renderAnswers(ready(SCORECARD_EXAMPLE))
    expect(q("g1e-answers-source-quality-open")?.getAttribute("aria-label")).toContain("failed")
    await act(async () => (q("g1e-answers-source-quality-open") as HTMLButtonElement).click())
    expect(onOpen).toHaveBeenCalledExactlyOnceWith(measure("source_quality"))
    await renderAnswers(ready(withMeasures({ ...measure("source_quality"), failed_question_ids: [] })))
    expect(q("g1e-answers-source-quality")?.querySelector("button")).toBeNull()
  })

  it("R1 leaves the measure unlinked for invalid question IDs", async () => {
    await renderAnswers(ready(withMeasures({ ...measure("source_quality"), failed_question_ids: ["q1", "q1"] })))
    expect(q("g1e-answers-source-quality-open")).toBeNull()
  })

  it("wi_m2_14 the set's Overview leaves fix confidence out", async () => {
    await renderAnswers(ready(SCORECARD_EXAMPLE), { fix: false })
    expect(q("g1e-answers-fix-confidence")).toBeNull()
    expect(q("g1e-answers-source-quality")).not.toBeNull()
  })

  it("judge1 no uncalibrated line and no AI checks line, even for an older reply's count (api 1.195)", async () => {
    await renderAnswers(ready(scorecard({ uncalibrated_questions: 2 })))
    expect(q("g1e-answers-ai")).toBeNull()
    expect(q("g1e-answers-uncalibrated")).toBeNull()
  })

  it("wi_m2_14 loading shows a skeleton and no number (ux-spec Run detail, Loading)", async () => {
    await renderAnswers({ status: "loading" })
    expect(q("g1e-answers-loading")).not.toBeNull()
    expect(q("g1e-answers-source-quality")).toBeNull()
  })

  it("wi_m2_14 a scorecard that isn't ready says results are pending, with no measure rows", async () => {
    await renderAnswers(ready(scorecard({ ready: false, measures: [] })))
    expect(text("g1e-answers-pending")).toBe("Results appear when grading finishes")
    expect(q("g1e-answers-ai")).toBeNull()
  })

  it("wi_m2_14 not built, a failure with Try again, and a 502 each show their own state (AC-07)", async () => {
    await renderAnswers({ status: "not_built" })
    expect(text("g1e-answers-not-built")).toBe("The scorecard isn't in this version yet.")
    const onRetry = vi.fn()
    await renderAnswers({ status: "error", error: new ApiError("Not found", 404) }, { onRetry })
    expect(text("g1e-answers-error")).toBe("Couldn't load the scorecard. Not foundTry again")
    await act(async () => (q("g1e-answers-retry") as HTMLButtonElement).click())
    expect(onRetry).toHaveBeenCalledOnce()
    await renderAnswers({ status: "error", error: new ApiError("Databricks API error", 502) })
    expect(q("g1e-answers-upstream")).not.toBeNull()
    expect(q("g1e-answers-error")).toBeNull()
  })

  it("wi_ux2_10 the card's list holds only term rows in every state; its notes sit after it (axe definition-list)", async () => {
    const states: [string, Load<Scorecard>][] = [
      ["older reply", ready(scorecard({ uncalibrated_questions: 2 }))], ["pending", ready(scorecard({ ready: false, measures: [] }))],
      ["loading", { status: "loading" }], ["not built", { status: "not_built" }],
    ]
    for (const [name, load] of states) {
      await renderAnswers(load)
      const children = [...q("g1e-answers")!.querySelector("dl")!.children]
      const rows = children.map((c) => `${c.tagName}>${[...c.children].map((k) => k.tagName).join("+")}`)
      expect(new Set(rows), name).toEqual(new Set(["DIV>DT+DD"]))
    }
    // JUDGE-1 (api 1.195): even an older reply's count shows no "kept out of every percentage" line
    await renderAnswers(states[0][1])
    expect(q("g1e-answers-uncalibrated")).toBeNull()
    expect(q("g1e-answers")!.textContent?.toLowerCase()).not.toContain("calibrat")
  })
})

describe("wi_m2_14 what wasn't measured (AC-WI-M2-14.2, AC-WI-UX2-04.4)", () => {
  it("wi_m2_14 measures not run are named in words, with no number, then what M2 never measures", async () => {
    await render(<NotMeasured load={ready(SCORECARD_EXAMPLE)} />)
    expect(text("g1e-not-measured")).toBe("Not measured in this run: conversation quality, context readiness, from certified sources, judge agreement, safety.")
    expect(text("g1e-not-measured")).not.toMatch(/\d/)
  })

  it("wi_ux2_02 what M2 never measures is listed even when every scorecard measure ran (the UX v2 preamble)", async () => {
    await render(<NotMeasured load={ready(withMeasures(measure("answer_accuracy")))} />)
    expect(text("g1e-not-measured")).toBe("Not measured in this run: from certified sources, judge agreement, safety.")
  })

  it("wi_m2_14 nothing when the scorecard isn't ready, or it hasn't loaded", async () => {
    await render(<NotMeasured load={ready(scorecard({ ready: false }))} />)
    expect(q("g1e-not-measured")).toBeNull()
    await render(<NotMeasured load={{ status: "loading" }} />)
    expect(q("g1e-not-measured")).toBeNull()
  })
})

async function renderCauses(recs: Recommendation[] | Load<Recommendation[]>) {
  const onOpen = vi.fn()
  const load = Array.isArray(recs) ? ready(recs) : recs
  await render(<CausesBlock load={load} onOpen={onOpen} onRetry={vi.fn()} />)
  return { onOpen }
}

// Ported from MissesByLayer.test.tsx (WI-UX2-04 replaced layers with causes).
describe("wi_ux2_04 where it goes wrong (AC-WI-UX2-04.2, WI-M2-14 AC-03)", () => {
  it("wi_ux2_04 one row per cause, ranked by questions affected, each with its count and owner", async () => {
    const extra = recommendation({ recommendation_id: "r-2", evidence: { ...RECOMMENDATION_EXAMPLE.evidence, question_ids: ["q-a", "q-b"] } })
    await renderCauses([HIDDEN_RECOMMENDATION, RECOMMENDATION_EXAMPLE, extra])
    const rows = qa("g1e-causes-row")
    expect(rows.map((r) => r.getAttribute("data-category"))).toEqual(["conflicting_definitions", "hidden_from_identity"])
    expect(qa("g1e-causes-count").map((c) => c.textContent)).toEqual(["3 questions", "1 question"])
    for (const owner of qa("g1e-causes-owner")) expect(owner.textContent).toMatch(/^Owner: \S/)
    expect(q("g1e-causes-unplaced")).toBeNull()
  })

  it("wi_ux2_04 a cause row opens its questions (AC-WI-M2-14.3)", async () => {
    const { onOpen } = await renderCauses([RECOMMENDATION_EXAMPLE])
    await act(async () => (q("g1e-causes-row") as HTMLButtonElement).click())
    expect(onOpen).toHaveBeenCalledExactlyOnceWith(expect.objectContaining({ category: "conflicting_definitions", questionIds: ["q-net-revenue-last-q"] }))
  })

  it("wi_ux2_04 R1 a published count needs a complete, unique membership list", () => {
    expect(exactIds(["q-07", "q-19"], 2)).toBe(true)
    expect(exactIds(["q-07", "q-19"], 3)).toBe(false)
    expect(exactIds(["q-07", "q-07"], 2)).toBe(false)
    expect(exactIds(["q-07", ""], 2)).toBe(false)
    expect(exactIds(undefined, 1)).toBe(false)
  })

  it("wi_ux2_04 an empty suggestion list never asserts anything about answer accuracy or diagnoses", async () => {
    await renderCauses([])
    expect(text("g1e-causes-none")).toBe("No suggested changes were returned for this run.")
    expect(q("g1e-causes-wrong")).toBeNull()
    expect(q("g1e-causes")?.textContent).not.toMatch(/\d/)
  })

  it("wi_ux2_04 a cause whose evidence lists no question is left out, never shown as 0 questions", async () => {
    await renderCauses([recommendation({ evidence: { ...RECOMMENDATION_EXAMPLE.evidence, question_ids: [] } })])
    expect(qa("g1e-causes-row")).toHaveLength(0)
    expect(text("g1e-causes")).toContain("questions behind these suggestions aren't available")
    expect(q("g1e-causes-none")).toBeNull()
  })

  it("wi_ux2_04 the recommendations fetch's states show in the block", async () => {
    await renderCauses({ status: "loading" })
    expect(q("g1e-causes-loading")).not.toBeNull()
    await renderCauses({ status: "not_built" })
    expect(text("g1e-causes-not-built")).toBe("Suggested changes aren't available in this version.")
    await renderCauses({ status: "error", error: new ApiError("Request timed out", 504) })
    expect(text("g1e-causes-error")).toContain("Couldn't load suggested changes.")
  })
})

describe("wi_ux2_04 the headline (AC-WI-UX2-04.1, ADR-030)", () => {
  it("wi_ux2_04 the percentage, its count and the not-evaluable count, with the reasons behind Why", async () => {
    await render(<HeadlineCard headline={HEADLINE} points={null} />)
    expect(text("g1e-headline-pct")).toBe("70%")
    expect(text("g1e-headline-count")).toBe("26 of 37 right")
    expect(text("g1e-headline-not-evaluable")).toBe("3 not checked · Why")
    expect(q("g1e-headline-reasons")).toBeNull()
    await act(async () => (q("g1e-headline-why") as HTMLButtonElement).click())
    expect(qa("g1e-headline-reasons")[0].querySelectorAll("li")).toHaveLength(2)
    expect(q("g1e-headline-why")?.getAttribute("aria-controls")).toBe(q("g1e-headline-reasons")?.id)
    expect(q("g1e-headline-arrow")).toBeNull()
  })

  it("wi_ux2_04 nothing evaluable says so with the reason and shows no number, never 0%", async () => {
    await render(<HeadlineCard headline={NOTHING} points={null} />)
    expect(text("g1e-headline-none")).toMatch(/^No questions could be checked/)
    expect(q("g1e-headline-pct")).toBeNull()
    expect(q("g1e-headline")?.textContent).not.toContain("%")
  })

  it("wi_ux2_04 the arrow shows only with points, and carries its sign in the text", async () => {
    await render(<HeadlineCard headline={HEADLINE} points={-6} />)
    expect(text("g1e-headline-arrow")).toBe("▼ 6 pts")
    await render(<HeadlineCard headline={HEADLINE} points={3} />)
    expect(text("g1e-headline-arrow")).toBe("▲ 3 pts")
  })

  it("wi_ux2_04 a partial run's headline is tagged partial, and the tag explains itself", async () => {
    await render(<HeadlineCard headline={{ ...HEADLINE, partial: true }} points={null} />)
    expect(text("g1e-partial-tag")).toBe("partial: Some repeats errored. The figure covers what was answered.")
    expect(q("g1e-partial-tag")?.getAttribute("title")).toBe("Some repeats errored. The figure covers what was answered.")
  })
})

const VS: ChangeSummary = {
  with_run_id: "r-base", comparable: true, reason: null, versions_differ: false, shared_questions: 37,
  evaluable_in_both: 35, improved: 2, regressed: 0, unchanged: 33, delta_pts: 6,
}

describe("wi_ux2_04 changes since the baseline (AC-WI-UX2-04.3)", () => {
  it("wi_ux2_04 the counts over the questions evaluable in both; a count above 0 opens its questions, 0 doesn't", async () => {
    const onOpen = vi.fn()
    await render(<ChangesCard title="Changes from the baseline" vs={VS} baseline={null} onOpen={onOpen} />)
    expect(text("g1e-changes-of")).toBe("Of the 35 checked in both:")
    expect(q("g1e-changes-regressed")?.tagName).toBe("SPAN")
    expect(text("g1e-changes-unchanged")).toBe("– 33 unchanged")
    await act(async () => (q("g1e-changes-improved") as HTMLButtonElement).click())
    expect(onOpen).toHaveBeenCalledExactlyOnceWith("improved")
  })

  it("wi_ux2_04 the unchanged count opens its questions too", async () => {
    const onOpen = vi.fn()
    await render(<ChangesCard title="Changes" vs={VS} baseline={null} onOpen={onOpen} />)
    await act(async () => (q("g1e-changes-unchanged") as HTMLButtonElement).click())
    expect(onOpen).toHaveBeenCalledExactlyOnceWith("unchanged")
  })

  it("wi_ux2_04 comparable with nothing evaluable in both says so, never 0 regressed and 0 improved", async () => {
    const vs = { ...VS, evaluable_in_both: 0, improved: 0, regressed: 0, unchanged: 0, delta_pts: null }
    await render(<ChangesCard title="Changes" vs={vs} baseline={null} onOpen={vi.fn()} />)
    expect(text("g1e-changes-none")).toBe("No question was evaluable in both runs, so nothing can be compared.")
    expect(q("g1e-changes-of")).toBeNull()
  })

  it("wi_ux2_04 versions that differ say how many questions both share", async () => {
    await render(<ChangesCard title="Changes" vs={{ ...VS, versions_differ: true, shared_questions: 30 }} baseline={null} onOpen={vi.fn()} />)
    expect(text("g1e-changes-versions-differ")).toContain("Comparing the 30 questions both share.")
  })

  it.each([
    ["no_baseline", null, "There's no baseline yet, so there's nothing to compare with."],
    ["is_baseline", "first_run", "This is the first run, so it's now the baseline. The next run shows changes."],
    ["is_baseline", "person", "This run is the baseline. Later runs are measured against it."],
    ["other_identity", null, "Not comparable with the baseline (another identity). Compare like for like from Runs."],
    ["a_reason_from_later", null, "Not comparable with the baseline (a_reason_from_later). Compare like for like from Runs."],
  ] as const)("wi_ux2_04 not comparable (%s, %s) says why, with no counts", async (reason, chosenBy, expected) => {
    const vs = { ...VS, comparable: false, reason, evaluable_in_both: null, improved: null, regressed: null, unchanged: null, delta_pts: null } as unknown as ChangeSummary
    const baseline = chosenBy == null ? null : { run_id: "r-base", chosen_by: chosenBy, set_by: null, set_at: null }
    await render(<ChangesCard title="Changes" vs={vs} baseline={baseline} onOpen={vi.fn()} />)
    expect(text("g1e-changes-none")).toBe(expected)
    expect(q("g1e-changes-of")).toBeNull()
  })
})

describe("wi_ux2_04 fixes waiting (AC-WI-UX2-04.5, openapi 1.21 fixes_waiting)", () => {
  it("wi_ux2_04 the proposed fixes by owner role, most first; Open fixes opens them", async () => {
    const onOpen = vi.fn()
    await render(<FixesWaitingCard waiting={{ agent_author: 1, curator: 3, platform_admin: 0 }} onOpen={onOpen} />)
    expect(qa("g1e-fixes-waiting-row")).toHaveLength(2)
    expect(qa("g1e-fixes-waiting-row")[0].textContent).toMatch(/3$/)
    await act(async () => (q("g1e-fixes-waiting-open") as HTMLButtonElement).click())
    expect(onOpen).toHaveBeenCalledOnce()
  })

  it("wi_ux2_04 none waiting says so, with no 0 and no button", async () => {
    await render(<FixesWaitingCard waiting={{ curator: 0 }} onOpen={vi.fn()} />)
    expect(text("g1e-fixes-waiting-none")).toBe("No fixes waiting.")
    expect(q("g1e-fixes-waiting-open")).toBeNull()
    expect(q("g1e-fixes-waiting")?.textContent).not.toMatch(/\d/)
  })
})
