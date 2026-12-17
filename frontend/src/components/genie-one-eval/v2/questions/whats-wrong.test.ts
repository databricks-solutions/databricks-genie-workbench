/**
 * CV1 problem D (a dev run, question q1): the question view's "What's wrong?" said nothing about the
 * question: three fixed choice cards. It now says, in plain words, which checks failed and why, per turn for a
 * conversation, and shows nothing when nothing failed.
 */
import { describe, expect, it } from "vitest"
import type { CheckOutcome, ConversationTurn, QuestionDetail } from "@/types"
import { whatsWrongLines } from "./whats-wrong"

const check = (check_id: string, outcome: CheckOutcome["outcome"], reason: string | null = null): CheckOutcome =>
  ({ check_id, outcome, reason, object: null })

const SOUTHWEST = { kind: "agent" as const, ref: "00000000000040008000000000000a01", name: "Southwest Airlines Flight Operations (twin)" }

function turn(n: number, checks: CheckOutcome[], expected = [SOUTHWEST]): ConversationTurn {
  return {
    turn: n, question: `Question ${n}`, outcome: checks.some((c) => c.outcome === "fail") ? "fail" : "pass", checks,
    repeats: [], ground_truth: null, expected_sources: expected, saved_grade: null,
  }
}

const conversation = (turns: ConversationTurn[]) =>
  ({ checks: [check("conversation", "fail", "wrong_turn")], turns, sources: null }) as unknown as Pick<QuestionDetail, "checks" | "turns" | "sources">

describe("What's wrong? (CV1 D)", () => {
  it("names the failed turn but never assumes every expected source was missing", () => {
    const lines = whatsWrongLines(conversation([
      turn(1, [check("citation_match", "fail", "expected_source_not_cited"), check("correctness", "fail"), check("consistency", "pass")]),
    ]))
    expect(lines).toEqual([
      "Turn 1: an expected source didn't match; the AI review found a difference from the expected answer.",
    ])
  })

  it("names each turn that failed, and skips a turn with only passing or not-evaluable checks", () => {
    const lines = whatsWrongLines(conversation([
      turn(1, [check("correctness", "pass"), check("facts_match", "not_evaluable", "no_expected_facts")]),
      turn(2, [check("correctness", "fail")]),
    ]))
    expect(lines).toEqual(["Turn 2: the AI review found a difference from the expected answer."])
  })

  it("says a failed check's own words when it has no sentence of its own, with its reason in words", () => {
    const lines = whatsWrongLines({
      checks: [check("consistency", "fail", "headline_values_differ")], turns: null, sources: null,
    } as unknown as Pick<QuestionDetail, "checks" | "turns" | "sources">)
    expect(lines).toEqual(["The repeats gave different headline numbers."])
  })

  it("names only sources on the selected repeat's missing list", () => {
    const other = { ...SOUTHWEST, ref: "other", name: "Other" }
    const expected = [other, SOUTHWEST].map((s) => ({ ...s, label: null }))
    const first = { repeat: 1, outcome: "fail" as const, expected, missing: [expected[0]], cited: [expected[1]], extra: [] }
    const second = { ...first, repeat: 2, outcome: "pass" as const, missing: [], cited: expected }
    const detail = { checks: [check("citation_match", "fail")], sources: {
      ...first, answer_status: "checked" as const, per_repeat: [first, second],
    } }
    expect(whatsWrongLines(detail, 1)).toEqual(["No match for the expected source (Genie Agent: Other)."])
    expect(whatsWrongLines(detail, 2)).toEqual([])
  })

  it("does not name a missing source without a missing list", () => {
    const lines = whatsWrongLines({
      checks: [check("citation_match", "fail", "expected_source_not_cited")], turns: null,
      sources: { expected: [SOUTHWEST] },
    } as unknown as Pick<QuestionDetail, "checks" | "turns" | "sources">)
    expect(lines).toEqual(["An expected source didn't match."])
  })

  it("shows nothing when nothing failed", () => {
    expect(whatsWrongLines({ checks: [check("correctness", "pass"), check("facts_match", "not_evaluable")], turns: null, sources: null } as unknown as Pick<QuestionDetail, "checks" | "turns" | "sources">)).toEqual([])
    expect(whatsWrongLines(conversation([turn(1, [check("correctness", "pass")])]))).toEqual([])
  })

  it("Task 4: differentiates passed answer with confirmed missing citation as 'Answer passed · Expected source not cited'", () => {
    const expected = [{ ...SOUTHWEST, label: null }]
    const detail = {
      answer_outcome: "pass" as const,
      checks: [check("correctness", "pass"), check("citation_match", "fail", "expected_source_not_cited")],
      turns: null,
      sources: {
        repeat: 1, outcome: "fail" as const, answer_status: "checked" as const,
        expected, missing: expected, cited: [], extra: [],
        per_repeat: [{ repeat: 1, outcome: "fail" as const, expected, missing: expected, cited: [], extra: [] }],
      },
    }
    const lines = whatsWrongLines(detail, 1)
    expect(lines).toHaveLength(1)
    expect(lines[0]).toContain("Answer passed · Expected source not cited")
    expect(lines[0]).not.toContain("Different source used")
  })
})
