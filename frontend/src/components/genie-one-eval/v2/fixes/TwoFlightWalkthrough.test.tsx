// @vitest-environment jsdom
/**
 * Section 8 (P1) regression tests:
 * - Overview and Fixes agree on review counts (2 on Overview, 2 on Fixes — never 1 vs 2)
 *   in a SINGLE recommendations request with includeReview=true (zero waterfall).
 * - Unknown / restricted review counts never fall back to incorrect-answer counts (`wrong`) or 0.
 * - Full two-flight walkthrough intent:
 *   Headline: "0 suggested fixes · 2 questions need review"
 *   Q1 (Investigate): matching numbers did not establish correctness + missing expected citation
 *     + Compare answer + Review sources + Why no fix?
 *   Q2 (Improve benchmark): missing ground truth + failed supporting-claims check
 *     + Review ground truth (primary safe action) + Why no fix?
 * - Meaningful question labels shown instead of opaque IDs.
 * - Review findings NEVER acquire Mark applied or Retest privileges.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { QuestionFilter } from "@/components/genie-one-eval/QuestionTable"
import type { RunRecommendations, RunReview, RunSummary } from "@/types"

const apiMock = vi.hoisted(() => ({
  getGenieOneEvalRunScorecard: vi.fn(),
  getGenieOneEvalRunScorecardByLevel: vi.fn(),
  listGenieOneEvalRunRecommendations: vi.fn(),
  listGenieOneEvalOwnerEntries: vi.fn(),
}))

vi.mock("@/lib/api", async (importOriginal) => ({
  ...(await importOriginal<typeof import("@/lib/api")>()),
  getGenieOneEvalRunScorecard: apiMock.getGenieOneEvalRunScorecard,
  getGenieOneEvalRunScorecardByLevel: apiMock.getGenieOneEvalRunScorecardByLevel,
  listGenieOneEvalRunRecommendations: apiMock.listGenieOneEvalRunRecommendations,
  listGenieOneEvalOwnerEntries: apiMock.listGenieOneEvalOwnerEntries,
}))

import { RunResults } from "../results/RunResults"
import { Fixes } from "./Fixes"

const RUN_ID = "11111111-2222-4333-8444-555555555555"
const Q1_ID = "q_flight_y1"
const Q2_ID = "q_flight_y2"
const Q1_LABEL = "How many flights departed in Year 1?"
const Q2_LABEL = "What was total Year 2 flight revenue?"

const TWO_FLIGHT_REVIEW: RunReview = {
  state: "complete",
  clean_confirmed: false,
  question_count: 2,
  incomplete_count: 0,
  items: [
    {
      question_id: Q1_ID,
      question_label: Q1_LABEL,
      primary: "investigate",
      reasons: [
        { direction: "investigate", code: "check_answer_difference", check_id: "correctness", asker_ref: "base" },
        { direction: "investigate", code: "compare_sources", check_id: "citation_match", asker_ref: "base", answer_passed: false },
      ],
    },
    {
      question_id: Q2_ID,
      question_label: Q2_LABEL,
      primary: "improve_benchmark",
      reasons: [
        { direction: "improve_benchmark", code: "add_expectation", check_id: "facts_match", asker_ref: "base" },
        { direction: "investigate", code: "verify_claims", check_id: "groundedness", asker_ref: "base" },
      ],
    },
  ],
}

const TWO_FLIGHT_RUN: RunSummary = {
  run_id: RUN_ID,
  question_set_ref: "bench_flights_v1",
  question_set_name: "Flights benchmark",
  status: "succeeded",
  started_at: "2026-12-14T10:00:00Z",
  finished_at: "2026-12-14T10:02:00Z",
  triggered_by: "reviewer@example.com",
  repeats: 1,
  questions_total: 2,
  asks_completed: 2,
  asks_failed: 0,
  eval_identity: "group",
  eval_principal_name: "Flights Analysts",
  headline: {
    right: 0,
    evaluable: 1,
    total: 2,
    value: 0,
    reason: null,
    not_evaluable: 1,
    not_evaluable_by_reason: { no_expected_answer: 1 },
    consistent: 1,
    consistency_evaluable: 1,
    partial: false,
    wrong_question_ids: [Q1_ID],
  },
  fixes_waiting: { curator: 0 },
}

const TWO_FLIGHT_RECS: RunRecommendations = {
  run_id: RUN_ID,
  status: "succeeded",
  ready: true,
  groups: [],
  review: TWO_FLIGHT_REVIEW,
}

let host: HTMLDivElement
let root: Root

beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
  apiMock.getGenieOneEvalRunScorecard.mockReset()
  apiMock.getGenieOneEvalRunScorecardByLevel.mockReset()
  apiMock.listGenieOneEvalRunRecommendations.mockReset()
  apiMock.listGenieOneEvalOwnerEntries.mockReset()

  apiMock.getGenieOneEvalRunScorecard.mockResolvedValue({
    built: true,
    data: { run_id: RUN_ID, status: "succeeded", ready: true, measures: [] },
  })
  apiMock.listGenieOneEvalOwnerEntries.mockResolvedValue({ built: true, data: { domains: [] } })
})

afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

describe("Section 8: Overview/Fixes review parity & two-flight walkthrough", () => {
  it("Overview requests includeReview=true in one call and shows 2 questions needing review (not 1 from wrong count)", async () => {
    apiMock.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: true, data: TWO_FLIGHT_RECS })

    await act(async () => {
      root.render(
        <RunResults
          run={TWO_FLIGHT_RUN}
          baseline={null}
          onForbidden={() => {}}
          onOpenAnswers={() => {}}
          onOpenQuestions={() => {}}
          onOpenFixes={() => {}}
        />,
      )
    })

    // Exactly ONE request with includeReview: true — zero per-question waterfall!
    expect(apiMock.listGenieOneEvalRunRecommendations).toHaveBeenCalledTimes(1)
    expect(apiMock.listGenieOneEvalRunRecommendations).toHaveBeenCalledWith(RUN_ID, undefined, { includeReview: true })

    // Overview MUST match Fixes (2 questions, NEVER 1 from incorrect-answer fallback!)
    expect(host.querySelector("[data-testid='g1e-causes-review-note']")?.textContent).toContain("2 questions still need review.")
    expect(host.querySelector("[data-testid='g1e-causes-review-note']")?.textContent).not.toContain("1 question")
    expect(host.querySelector("[data-testid='g1e-fixes-waiting-review-note']")?.textContent).toContain("2 questions still need review.")
  })

  it("Overview never falls back to incorrect-answer count when review is restricted (null) or absent", async () => {
    apiMock.listGenieOneEvalRunRecommendations.mockResolvedValue({
      built: true,
      data: {
        run_id: RUN_ID,
        status: "succeeded",
        ready: true,
        groups: [],
        review: {
          state: "partial",
          clean_confirmed: false,
          question_count: null,
          incomplete_count: null,
          items: [TWO_FLIGHT_REVIEW.items[0]],
        },
      },
    })

    await act(async () => {
      root.render(
        <RunResults
          run={TWO_FLIGHT_RUN}
          baseline={null}
          onForbidden={() => {}}
          onOpenAnswers={() => {}}
          onOpenQuestions={() => {}}
          onOpenFixes={() => {}}
        />,
      )
    })

    // Unknown total must NEVER fabricate "1 question" from wrong count or "0"
    const note = host.querySelector("[data-testid='g1e-causes-review-note']")?.textContent ?? ""
    expect(note).toContain("Some questions still need review.")
    expect(note).not.toContain("1 question")
    expect(note).not.toContain("0 question")
  })

  it("implements the full two-flight walkthrough with meaningful labels, Q1/Q2 actions, Why no fix?, and zero fix privileges", async () => {
    const opened: Array<{ runId: string; filter?: QuestionFilter }> = []
    apiMock.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: true, data: TWO_FLIGHT_RECS })

    await act(async () => {
      root.render(
        <Fixes
          run={TWO_FLIGHT_RUN}
          runs={[TWO_FLIGHT_RUN]}
          groups={[]}
          onOpenQuestions={(runId, filter) => opened.push({ runId, filter })}
          onRunsChanged={() => {}}
          onForbidden={() => {}}
        />,
      )
    })

    // Headline matches exact spec: "0 suggested fixes · 2 questions need review"
    expect(host.querySelector("[data-testid='g1e-fixes-summary']")?.textContent).toBe(
      "0 suggested fixes · 2 questions need review",
    )

    const items = [...host.querySelectorAll<HTMLElement>("[data-testid='g1e-review-item']")]
    expect(items).toHaveLength(2)

    // Q1 — Investigate, meaningful label (not opaque ID!), matching-numbers & citation explanation
    const q1 = items[0]
    expect(q1.querySelector("[data-testid='g1e-review-direction']")?.textContent).toBe("Investigate")
    expect(q1.querySelector("[data-testid='g1e-review-question-id']")?.textContent).toBe(Q1_LABEL)
    expect(q1.textContent).not.toContain(Q1_ID)
    expect(q1.textContent).toContain("matching numbers alone did not establish correctness")
    expect(q1.textContent).toContain("expected citation was missing")
    expect(q1.textContent).toContain("What we saw")
    expect(q1.textContent).toContain("What we couldn't confirm:")

    // Q1 actions: Compare answer, Review sources, Why no fix?
    const q1Compare = q1.querySelector<HTMLButtonElement>("[data-testid='g1e-review-open']")!
    const q1Sources = q1.querySelector<HTMLButtonElement>("[data-testid='g1e-review-action-sources']")!
    const q1Why = q1.querySelector<HTMLButtonElement>("[data-testid='g1e-review-why-no-fix']")!
    expect(q1Compare.textContent).toBe("Compare answer")
    expect(q1Sources.textContent).toBe("Review sources")
    expect(q1Why.textContent).toBe("Why no fix?")

    await act(async () => q1Why.click())
    expect(q1.querySelector("[data-testid='g1e-review-why-no-fix-body']")?.textContent).toContain(
      "No specific Genie One change is supported",
    )
    await act(async () => q1Sources.click())
    expect(opened[0]).toEqual({
      runId: RUN_ID,
      filter: expect.objectContaining({ questionIds: [Q1_ID], openQuestion: true, focusSection: "sources" }),
    })

    // Q2 — Improve benchmark, meaningful label, missing ground truth + supporting claims check
    const q2 = items[1]
    expect(q2.querySelector("[data-testid='g1e-review-direction']")?.textContent).toBe("Improve benchmark")
    expect(q2.querySelector("[data-testid='g1e-review-question-id']")?.textContent).toBe(Q2_LABEL)
    expect(q2.textContent).not.toContain(Q2_ID)
    expect(q2.textContent).toContain("No saved expected answer or expected facts")
    expect(q2.textContent).toContain("supporting-claims check failed")

    // Q2 primary obvious safe action: Review ground truth + Why no fix?
    const q2Gt = q2.querySelector<HTMLButtonElement>("[data-testid='g1e-review-open']")!
    expect(q2Gt.textContent).toBe("Review ground truth")
    await act(async () => q2Gt.click())
    expect(opened[1]).toEqual({
      runId: RUN_ID,
      filter: expect.objectContaining({ questionIds: [Q2_ID], openQuestion: true, focusSection: "ground_truth" }),
    })

    // Review items NEVER acquire Mark applied or Retest privileges!
    expect(host.textContent).not.toContain("Mark applied")
    expect(host.textContent).not.toContain("Retest")
  })
})
