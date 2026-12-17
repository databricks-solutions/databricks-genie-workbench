/**
 * Pure copy helpers for Genie One Eval `RunReview` items (Tasks 4, 6 & §8).
 * Closed 12-code vocabulary — never renders raw judge text, SQL, or guesses unknown codes.
 */
import type { ReviewDirection, ReviewItem, ReviewReason, RunReview } from "@/types"

const DIRECTION_LABEL: Readonly<Record<ReviewDirection, string>> = {
  improve_benchmark: "Improve benchmark",
  investigate: "Investigate",
}

const KNOWN_CODES = new Set<string>([
  "add_expectation",
  "review_expectation",
  "clarify_question",
  "check_answer_difference",
  "check_definition",
  "check_headline_mismatch",
  "compare_sources",
  "verify_claims",
  "check_calculation",
  "judge_disagreement",
  "saved_grade_difference",
  "review_failed_check",
])

/** Plain-language label for a single closed `ReviewReason` code (never raw judge text). */
export function reviewReasonLabel(reason: ReviewReason): string {
  switch (reason.code) {
    case "add_expectation":
      return "No expected answer or facts saved"
    case "review_expectation":
      return "Review expected answer or reference"
    case "clarify_question":
      return "Clarify question wording or definition"
    case "check_answer_difference":
      return "Answer differed from expected answer"
    case "check_definition":
      return "Check definition or included measure"
    case "check_headline_mismatch":
      return "Headline figure differed from calculation"
    case "compare_sources":
      return reason.answer_passed === true
        ? "Answer passed · Expected source not cited"
        : "Expected source not cited"
    case "verify_claims":
      return "Supporting claims not verified by cited sources"
    case "check_calculation":
      return "Calculation differed from reference"
    case "judge_disagreement":
      return "AI reviews disagreed across attempts"
    case "saved_grade_difference":
      return "Result differed from saved benchmark grade"
    case "review_failed_check":
      return "Check failed — review evidence"
    default:
      return "Review check evidence"
  }
}

/**
 * Plain-language detail for "What we saw" — strictly derived from the closed reason code
 * and structured metadata (`check_id`, `answer_passed`), never raw judge prose.
 */
export function reviewReasonDetail(reason: ReviewReason): string | null {
  switch (reason.code) {
    case "add_expectation":
      return "No saved expected answer or expected facts were recorded to check this answer against."
    case "review_expectation":
      return "The saved benchmark expectation or reference may be out of date or disputed."
    case "clarify_question":
      return "The question wording or definition may leave room for multiple interpretations."
    case "check_answer_difference":
      return "The answer check still found a difference from the expected answer — matching numbers alone did not establish correctness."
    case "check_definition":
      return "The measure or definition used in the answer appears to differ from the expected one."
    case "check_headline_mismatch":
      return "The headline figure reported in prose did not match the underlying calculation."
    case "compare_sources":
      return reason.answer_passed === true
        ? "The answer passed, but an expected citation was missing from the sources."
        : "An expected citation was missing from the sources returned for this answer."
    case "verify_claims":
      return "The supporting-claims check failed — statements in the response were not confirmed by the cited sources."
    case "check_calculation":
      return "The calculated result differed from the reference query."
    case "judge_disagreement":
      return "Separate AI reviews reached different conclusions across attempts."
    case "saved_grade_difference":
      return "This run's check outcome differed from your previously saved benchmark grade."
    case "review_failed_check":
      return "A check failed without enough structured evidence to place a specific fix."
    default:
      return null
  }
}

/** Plain-language summary of "What we couldn't confirm" for one visible review item. */
export function reviewUnconfirmedSummary(item: ReviewItem): string {
  const codes = new Set(item.reasons.map((r) => r.code))
  if (codes.has("add_expectation") && codes.has("verify_claims")) {
    return "Couldn't confirm whether the answer is correct (missing ground truth) or whether every supporting claim is backed by cited sources."
  }
  if (codes.has("add_expectation")) {
    return "Couldn't confirm whether the answer is right because this question has no saved expected answer or expected facts yet."
  }
  if (codes.has("check_answer_difference") && codes.has("compare_sources")) {
    return "Couldn't confirm correctness from matching numbers alone, or confirm that the expected source was used."
  }
  if (codes.has("check_answer_difference")) {
    return "Couldn't confirm that the answer matches the expected definition or conclusion from matching numbers alone."
  }
  if (codes.has("compare_sources")) {
    return "Couldn't confirm that Genie One relied on the expected source because the expected citation was missing."
  }
  if (codes.has("verify_claims")) {
    return "Couldn't confirm that the response's supporting claims are backed by the sources it cited."
  }
  if (codes.has("review_expectation") || codes.has("clarify_question")) {
    return "Couldn't confirm whether the gap is in Genie One or in the saved benchmark expectation."
  }
  return "Couldn't confirm a single responsible change from this run's recorded checks alone."
}

/**
 * Plain-language disclosure for "Why no fix?" — strictly derived from closed reason codes,
 * never manufacturing `no_rule`, speculative owners, or Genie One changes.
 */
export function whyNoFixExplanation(item: ReviewItem): string {
  const codes = new Set(item.reasons.map((r) => r.code))
  if (codes.has("add_expectation")) {
    return "No specific Genie One change is supported because no expected answer or expected facts were saved for this question. Even though supporting claims also need review, add and confirm ground truth first — missing ground truth does not establish an access or configuration defect."
  }
  if (item.primary === "improve_benchmark") {
    return "No specific Genie One change is supported because the benchmark question or saved expectation needs confirmation before recommending changes to Genie One."
  }
  if (codes.has("check_answer_difference") && codes.has("compare_sources")) {
    return "No specific Genie One change is supported from this run's evidence alone: matching numbers did not confirm correctness and an expected source wasn't cited, which isn't enough to pinpoint a safe single-asset edit. Compare the answer and review its sources first."
  }
  if (codes.has("compare_sources")) {
    return "No specific Genie One change is supported yet because a missing expected citation alone does not prove which Genie One asset needs to change. Review the cited and expected sources first."
  }
  if (codes.has("verify_claims")) {
    return "No specific Genie One change is supported because failed supporting-claims checks do not identify a single safe Genie One or permission change without reviewing the answer and sources."
  }
  return "No specific Genie One change is supported from this run's recorded checks alone. Review the saved answer and checks to decide whether Genie One or the benchmark should change."
}

export interface ReviewActionDescriptor {
  kind: "answer" | "sources" | "ground_truth" | "turn"
  label: string
  focusSection: "answer" | "sources" | "ground_truth"
  primary?: boolean
  turn?: number
  repeat?: number
}

/**
 * Safe next-step actions for a review item — strictly inspection & ground-truth paths,
 * NEVER acquiring `Mark applied` or `Retest` privileges.
 */
export function reviewNextActions(item: ReviewItem): ReviewActionDescriptor[] {
  const known = item.reasons.filter((r) => isKnownReviewCode(r.code))
  if (known.length === 0) return []

  const first = known[0]
  const turn = first?.turn != null && first.turn > 0 ? first.turn : undefined
  const repeat = first?.repeat != null && first.repeat > 0 ? first.repeat : undefined
  if (turn != null) {
    return [{ kind: "turn", label: `Review turn ${turn}`, focusSection: "answer", primary: true, turn, repeat }]
  }

  const codes = new Set(known.map((r) => r.code))
  const actions: ReviewActionDescriptor[] = []
  if (codes.has("add_expectation") || codes.has("review_expectation")) {
    actions.push({ kind: "ground_truth", label: "Review ground truth", focusSection: "ground_truth", primary: true, repeat })
    actions.push({ kind: "answer", label: "Compare answer", focusSection: "answer", repeat })
    if (codes.has("compare_sources")) {
      actions.push({ kind: "sources", label: "Review sources", focusSection: "sources", repeat })
    }
    return actions
  }

  actions.push({ kind: "answer", label: "Compare answer", focusSection: "answer", primary: true, repeat })
  if (codes.has("compare_sources")) {
    actions.push({ kind: "sources", label: "Review sources", focusSection: "sources", repeat })
  }
  return actions
}

export function isKnownReviewCode(code: string): boolean {
  return KNOWN_CODES.has(code)
}

export function reviewDirectionLabel(direction: ReviewDirection): string {
  return DIRECTION_LABEL[direction] ?? "Review"
}

/** Optional run-scoped qualifier pills for a reason (never guesses unbound attempts/personas). */
export function reasonQualifiers(reason: ReviewReason): string[] {
  const parts: string[] = []
  if (reason.turn != null && reason.turn > 0) parts.push(`Turn ${reason.turn}`)
  if (reason.repeat != null && reason.repeat > 0) parts.push(`Try ${reason.repeat}`)
  if (reason.asker_ref && reason.asker_ref !== "base") {
    parts.push(`Persona: ${reason.asker_ref.replace(/^persona:/, "")}`)
  }
  return parts
}

/** Compact separate-count summary: never sums suggested fixes and review items into one number. */
export function fixesAndReviewSummary(fixCount: number, review: RunReview | null | undefined): string {
  const fixPart = `${fixCount} suggested ${fixCount === 1 ? "fix" : "fixes"}`
  if (!review) return fixPart
  if (review.question_count != null) {
    const n = review.question_count
    const reviewPart = n === 0
      ? "0 questions need review"
      : `${n} ${n === 1 ? "question needs" : "questions need"} review`
    return `${fixPart} · ${reviewPart}`
  }
  if (review.items.length > 0) return `${fixPart} · Questions need review`
  if (review.state === "unavailable") return `${fixPart} · Review details unavailable`
  return `${fixPart} · Partial review`
}
