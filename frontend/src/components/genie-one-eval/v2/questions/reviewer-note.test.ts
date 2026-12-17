import { describe, expect, it } from "vitest"
import type { CheckScore, ObservationView, QuestionDetail } from "@/types"
import { displaySafeAiReviewerNote, reviewerNoteGateForTests } from "./reviewer-note"

const baseDetail: Pick<QuestionDetail, "run_id" | "question_id" | "redaction" | "persona"> = {
  run_id: "run-one",
  question_id: "question-one",
  redaction: null,
  persona: "default",
}

const baseObs: Pick<ObservationView, "repeat" | "status" | "trace_id" | "trace_status"> = {
  repeat: 1,
  status: "completed",
  trace_id: "tr-1",
  trace_status: "ok",
}

const binding = { detail: baseDetail, observation: baseObs }
const clearance = {
  runId: "run-one", questionId: "question-one", asker: "default", turn: null,
  repeat: 1, traceId: "tr-1", checkId: "correctness",
  text: "The answer reported 10 scheduled flights instead of 8 operated flights.",
}

function aiScore(overrides: Partial<CheckScore> = {}): CheckScore {
  return {
    check_id: "correctness",
    repeat: 1,
    outcome: "fail",
    reason: null,
    grader_kind: "ai",
    grader_ref: "correctness@4",
    probability: null,
    evidence: {
      verdict: "fail",
      prompt: "correctness@4",
      rationale: "The answer reported 10 scheduled flights instead of 8 operated flights.",
    },
    trace_id: "tr-1",
    ...overrides,
  }
}

describe("displaySafeAiReviewerNote (Task 4 fail-closed disclosure gate)", () => {
  it.each(["correctness", "groundedness", "context_sufficiency"])("does not treat %s provenance as disclosure approval", (check_id) => {
    const prompt = `${check_id}@4`
    const score = aiScore({ check_id, grader_ref: prompt, evidence: {
      verdict: "fail", prompt, rationale: "The reviewer mentioned an unpublished total.",
    } })
    expect(displaySafeAiReviewerNote(score, { detail: baseDetail, observation: baseObs })).toBeNull()
  })

  it("ignores permission and display text asserted by the score or its evidence", () => {
    const claims = { disclosure_approved: true, display_safe: true, reviewerNote: "Unreviewed text.", clearance }
    const score = { ...aiScore(), ...claims, evidence: { ...aiScore().evidence, ...claims } }
    const forgedBinding = { ...binding, clearance }
    expect(displaySafeAiReviewerNote(score, forgedBinding)).toBeNull()
  })

  it.each([
    [null, "tr-1"], ["tr-1", null], [null, null], ["", ""], ["   ", "   "],
  ])("withholds notes with missing or blank traces (score %j, observation %j)", (scoreTrace, observationTrace) => {
    const score = aiScore({ trace_id: scoreTrace })
    const observation = { ...baseObs, trace_id: observationTrace }
    expect(displaySafeAiReviewerNote(score, { detail: baseDetail, observation })).toBeNull()
    const cleared = reviewerNoteGateForTests!([{ ...clearance, traceId: scoreTrace ?? "tr-1" }])
    expect(cleared(score, { detail: baseDetail, observation })).toBeNull()
  })

  it.each([
    { runId: "run-two" }, { questionId: "question-two" }, { asker: "analyst" }, { turn: 1 },
    { repeat: 2 }, { traceId: "tr-2" }, { checkId: "groundedness" }, { text: `${clearance.text} ` },
  ])("refuses separate clearance for a different binding or different original text: %j", (other) => {
    const cleared = reviewerNoteGateForTests!([{ ...clearance, ...other }])
    expect(cleared(aiScore(), binding)).toBeNull()
  })

  it("returns bounded inert text for a bound failed AI check with explicit provenance", () => {
    const cleared = reviewerNoteGateForTests!([clearance])
    const note = cleared(aiScore(), binding)
    expect(note).toBe("The answer reported 10 scheduled flights instead of 8 operated flights.")
    expect(displaySafeAiReviewerNote(aiScore(), binding)).toBeNull()
  })

  it("supports groundedness and context_sufficiency, rejects non-AI or passing checks", () => {
    const cleared = reviewerNoteGateForTests!([
      clearance,
      { ...clearance, checkId: "groundedness", text: "The claim of access limits is not in the cited table." },
      { ...clearance, checkId: "context_sufficiency", text: "The cited context omits the comparison period." },
    ])
    expect(cleared(
      aiScore({ check_id: "groundedness", grader_ref: "groundedness@3", evidence: { verdict: "no", prompt: "groundedness@3", rationale: "The claim of access limits is not in the cited table." } }),
      binding,
    )).toBe("The claim of access limits is not in the cited table.")
    expect(cleared(
      aiScore({ check_id: "context_sufficiency", grader_ref: "context_sufficiency@2", evidence: { verdict: "fail", prompt: "context_sufficiency@2", rationale: "The cited context omits the comparison period." } }),
      binding,
    )).toBe("The cited context omits the comparison period.")
    expect(cleared(aiScore({ outcome: "pass" }), binding)).toBeNull()
    expect(cleared(aiScore({ grader_kind: "exact" }), binding)).toBeNull()
    expect(cleared(aiScore({ grader_kind: "exact", check_id: "rows_match" }), binding)).toBeNull()
  })

  it("fails closed on redacted questions, mismatched repeat/trace/turn/asker, or unfinished observation", () => {
    const cleared = reviewerNoteGateForTests!([clearance])
    const redaction = { reason: "cites_unreadable_asset" as const, owner_check_incomplete: false }
    expect(cleared(aiScore(), { ...binding, detail: { ...baseDetail, redaction } })).toBeNull()
    // Also keep the malformed wire values from the original regression cases.
    const malformed = { redaction: "hidden", status: "errored" } as unknown as Pick<QuestionDetail, "redaction"> & Pick<ObservationView, "status">
    expect(cleared(aiScore(), { ...binding, detail: { ...baseDetail, redaction: malformed.redaction } })).toBeNull()
    expect(cleared(aiScore(), { ...binding, observation: { ...baseObs, status: malformed.status } })).toBeNull()
    expect(cleared(aiScore({ repeat: 2 }), binding)).toBeNull()
    expect(cleared(aiScore({ repeat: 0 }), binding)).toBeNull()
    expect(cleared(aiScore({ trace_id: "tr-other" }), binding)).toBeNull()
    expect(cleared(aiScore(), { ...binding, observation: { ...baseObs, trace_id: "tr-other" } })).toBeNull()
    expect(cleared(aiScore(), { ...binding, observation: { ...baseObs, trace_status: "failed" } })).toBeNull()
    expect(cleared(aiScore(), { ...binding, observation: { ...baseObs, status: "error" } })).toBeNull()
    expect(cleared(aiScore(), { ...binding, observation: { ...baseObs, persona: "analyst" } })).toBeNull()
    expect(cleared(aiScore(), { ...binding, observation: { ...baseObs, turn: 2 } })).toBeNull()
    const turn = reviewerNoteGateForTests!([{ ...clearance, turn: 1, text: "Mismatch on turn 2." }])
    expect(turn(
      aiScore({ evidence: { verdict: "fail", prompt: "correctness@4", turn: 2, rationale: "Mismatch on turn 2." } }),
      { detail: baseDetail, observation: { ...baseObs, turn: 1 }, turn: 1 },
    )).toBeNull()
    const baseOnly = reviewerNoteGateForTests!([{ ...clearance, text: "Analyst saw different total." }])
    expect(baseOnly(
      aiScore({ evidence: { verdict: "fail", prompt: "correctness@4", asker_ref: "persona:analyst", rationale: "Analyst saw different total." } }),
      binding,
    )).toBeNull()
  })

  it("only accepts the cleared persona and selected turn when all coordinates agree", () => {
    const cleared = reviewerNoteGateForTests!([{ ...clearance, asker: "analyst", turn: 2 }])
    const selected = {
      detail: { ...baseDetail, persona: "analyst" },
      observation: { ...baseObs, persona: "analyst", turn: 2 },
      turn: 2,
    }
    const evidence = { ...aiScore().evidence, asker_ref: "persona:analyst", turn: 2 }
    expect(cleared(aiScore({ evidence }), selected)).toBe(clearance.text)
    expect(cleared(aiScore({ evidence }), { ...selected, turn: 1 })).toBeNull()
    expect(cleared(aiScore({ evidence: { ...evidence, asker: "base" } }), selected)).toBeNull()
  })

  it("requires explicit provenance — a nonempty rationale alone is not clearance", () => {
    const cleared = reviewerNoteGateForTests!([
      { ...clearance, text: "Only a rationale string without verdict or prompt." },
      { ...clearance, text: "Wrong prompt for correctness." },
    ])
    expect(cleared(
      aiScore({ grader_ref: null, evidence: { rationale: "Only a rationale string without verdict or prompt." } }),
      binding,
    )).toBeNull()
    expect(cleared(
      aiScore({ evidence: { verdict: "fail", prompt: "groundedness@3", rationale: "Wrong prompt for correctness." } }),
      binding,
    )).toBeNull()
  })

  it("rejects links, Markdown links, HTML, SQL, paths, emails, secrets, UUIDs, and bounds length", () => {
    const unsafe = [
      "See https://example.com/trace for details.",
      "Open [the trace](https://example.com) now.",
      "Check <script>alert(1)</script> output.",
      "Ran SELECT count(*) FROM main.fin.orders.",
      "Read /Workspace/Users/alice/notes.md.",
      "Contact owner@example.com for access.",
      "Token dapi1234567890abcdef leaked.",
      "Trace 00000000-0000-4000-8000-000000000001 failed.",
      "Contains ```sql\nSELECT 1\n```.",
    ]
    for (const rationale of unsafe) {
      const cleared = reviewerNoteGateForTests!([{ ...clearance, text: rationale }])
      expect(
        cleared(
          aiScore({ evidence: { verdict: "fail", prompt: "correctness@4", rationale } }),
          binding,
        ),
        rationale,
      ).toBeNull()
    }
    const long = "A".repeat(400)
    const cleared = reviewerNoteGateForTests!([{ ...clearance, text: long }])
    const bounded = cleared(
      aiScore({ evidence: { verdict: "fail", prompt: "correctness@4", rationale: long } }),
      binding,
    )
    expect(bounded).not.toBeNull()
    expect(bounded!.length).toBeLessThanOrEqual(320)
    expect(bounded!.endsWith("…")).toBe(true)
  })
})
