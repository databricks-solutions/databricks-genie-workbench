/**
 * CV1 problem D: the question view's "What's wrong?", in plain words, from the checks that failed (the question's own, or
 * each turn's for a conversation). A check's words are its own sentence where one reads better than its code; a reason
 * the sentence doesn't need is not repeated. Concise check lines stay here; any display-safe AI reviewer note from
 * `repeats[].scores` is gated and disclosed separately in `CheckEvidence` under "AI reviewer note (not verified)".
 */
import { DRAWER_CHECK_LABEL, reasonText } from "@/lib/genie-one-eval"
import { answerBasisCheck } from "@/lib/genie-one-eval-questions"
import type { CheckOutcome, QuestionDetail, SourceItem } from "@/types"
import { normalizeAsker } from "./reviewer-note"
import { repeatSourcesOf, sourceWords } from "./source-words"

export { answerBasisCheck, calculationMatched, resultLabel } from "@/lib/genie-one-eval-questions"

export type WrongDetail = Pick<QuestionDetail, "checks" | "turns" | "sources" | "answer_outcome">

/** An absent field can mean an older reader or unreadable evidence. Only the pinned finding proves absence. */
export function confirmedMissingExpectation(detail: QuestionDetail): boolean {
  if (detail.redaction || detail.access_blocked || detail.publication?.source === "unavailable"
    || detail.turns?.length || detail.reference || detail.answer_outcome != null
    || detail.ground_truth?.expected_answer || detail.ground_truth?.expected_facts?.length) return false
  return detail.review_findings?.some((reason) =>
    reason.code === "add_expectation" && reason.direction === "improve_benchmark"
    && reason.asker_ref === normalizeAsker(detail.persona) && reason.turn == null && reason.repeat == null
  ) === true
}

/** A check-specific skip reason is not a diagnosis of the benchmark as a whole. */
export function answerReason(detail: QuestionDetail, fallback?: string | null): string | null {
  const code = detail.not_evaluable_reason ?? fallback ?? null
  if (code == null || ["no_expected_answer", "no_expected_facts", "no_ground_truth", "no_reference"].includes(code)) {
    return confirmedMissingExpectation(detail) ? "no_ground_truth" : null
  }
  return code
}

export function sourceReviewLabel(detail: QuestionDetail, outcome?: string) {
  return detail.review_step === "review_sources" && outcome === "fail" ? "Review sources" : "View sources"
}

/** The expectation is not evidence of a miss. Only name sources the server actually listed as missing. */
function sentence(check: CheckOutcome, missing: readonly SourceItem[], answerPassed = false): string {
  switch (check.check_id) {
    case "citation_match": {
      const confirmedMissing = missing.length > 0 || check.reason === "expected_source_not_cited"
      if (answerPassed && confirmedMissing) {
        return missing.length === 0
          ? "answer passed · Expected source not cited"
          : `answer passed · Expected source not cited (${missing.map(sourceWords).join(", ")})`
      }
      return missing.length === 0
        ? "an expected source didn't match"
        : `no match for the expected source${missing.length > 1 ? "s" : ""} (${missing.map(sourceWords).join(", ")})`
    }
    case "correctness":
      return "the AI review found a difference from the expected answer"
    case "facts_match":
      return check.reason === "access_leak" ? "the answer included a fact outside this group's access" : "the answer missed an expected fact"
    case "rows_match":
      return "its rows don't match the reference query"
    case "groundedness":
      return "the answer's claims aren't supported by the sources it cited"
    case "consistency":
      return check.reason === "headline_values_differ"
        ? "the repeats gave different headline numbers"
        : "the consistency check failed"
    default: {
      const label = DRAWER_CHECK_LABEL[check.check_id] ?? check.check_id
      const why = reasonText(check.reason)
      return why ? `${label} failed: ${why.charAt(0).toLowerCase()}${why.slice(1)}` : `${label} failed`
    }
  }
}

const capitalise = (text: string) => text.charAt(0).toUpperCase() + text.slice(1)

export function failureSentence(check: CheckOutcome, missing: readonly SourceItem[] = [], answerPassed = false) {
  return `${capitalise(sentence(check, missing, answerPassed))}.`
}

/** One line per failed turn (named "Turn n") for a conversation, else one line per failed check. [] when nothing failed. */
export function whatsWrongLines(detail: WrongDetail, repeat?: number): string[] {
  const failed = (checks: readonly CheckOutcome[]) => checks.filter((c) => c.outcome === "fail" && c.check_id !== "conversation")
  if (detail.turns && detail.turns.length > 0) {
    return detail.turns.flatMap((t) => {
      const parts = failed(t.checks).map((c) => sentence(c, t.sources?.missing ?? []))
      return parts.length === 0 ? [] : [`Turn ${t.turn}: ${parts.join("; ")}.`]
    })
  }
  const listed = repeat == null ? detail.sources : repeatSourcesOf(detail.sources, repeat)
  const explained = answerBasisCheck(detail)
  const answerPassed = detail.answer_outcome === "pass"
  return failed(detail.checks)
    .filter((c) => c !== explained)
    .filter((c) => c.check_id !== "citation_match" || repeat == null || listed == null || listed.outcome === "fail")
    .map((c) => failureSentence(c, listed?.missing, answerPassed))
}
