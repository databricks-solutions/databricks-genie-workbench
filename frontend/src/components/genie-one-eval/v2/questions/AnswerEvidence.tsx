import { useId, useState, type ReactNode } from "react"
import { Button } from "@/components/ui/button"
import { cn } from "@/lib/utils"
import { ANSWER_CHECK, GROUND_TRUTH_LABELS, KEY_WRONG_TEXT, decidingScore, referenceFigure, referenceReviewText, rowsText, wrongSentence } from "@/lib/genie-one-eval-questions"
import type { ObservationView, QuestionDetail } from "@/types"
import { ANSWER_BLOCKS, Markdown } from "../Markdown"
import { RADIUS, TYPE } from "../shell/visual-tokens"
import { answerBasisCheck, calculationMatched, confirmedMissingExpectation, failureSentence } from "./whats-wrong"
import { expectedSourcesBlock } from "./source-words"

export interface FixNavigation {
  onOpenFix: (id: string) => void
  onOpenFixes?: (ids: readonly string[]) => void
}

/** Relationships belong to the question, never to whichever repeat happens to be selected. */
export function RelatedFixes({ detail, testId, onOpenFix, onOpenFixes }: FixNavigation & {
  detail: QuestionDetail; testId: string
}) {
  const ids = [...new Set(detail.recommendation_ids?.filter((id) => id.trim()))]
  if (detail.redaction) return <span className="text-secondary">Suggested changes are hidden for this question.</span>
  if (!ids.length && detail.review_step && detail.review_step !== "none") return null
  if (!ids.length) return detail.diagnosis || detail.answer_outcome === "fail"
    ? <span className="text-secondary">No suggested fix linked to this question.</span> : null
  if (ids.length > 1 && !onOpenFixes) return <span className="text-secondary">{ids.length} related fixes. See this run’s Fixes.</span>
  return (
    <Button size="sm" variant="outline" data-testid={testId}
      onClick={() => ids.length === 1 ? onOpenFix(ids[0]) : onOpenFixes?.(ids)}>
      {ids.length === 1 ? "Review suggested fix" : `Review ${ids.length} related fixes`}
    </Button>
  )
}

/** Describe the published checks, never reverse-engineer a verdict from the personal grade or the overall outcome. */
export function AnswerBasis({ detail }: { detail: QuestionDetail }) {
  const check = answerBasisCheck(detail)
  if (!check) return null
  if (check.check_id === ANSWER_CHECK) {
    if (check.outcome === "pass") return "The results matched the reference."
    if (check.reason === "rows_differ" && (detail.review_step === "clarify_question" || detail.review_step === "review_expectation")) {
      return "The calculation differed from the ground truth."
    }
    const score = decidingScore(detail.repeats)
    return wrongSentence(score?.outcome === "fail" ? score : null, check)
  }
  if (check.outcome === "fail") return failureSentence(check)
  return check.check_id === "facts_match" ? "The answer included the expected facts." : "AI compared the answer with the expected answer."
}

/** A check can disagree without the actual answer having changed. */
export function AttemptSummary({ detail, testId }: { detail: QuestionDetail; testId: string }) {
  if (detail.repeats.length < 2 || detail.turns) return null
  const differences: string[] = []
  const complete = detail.repeats.every((r) => r.status === "completed" && r.final_answer?.trim())
    && new Set(detail.repeats.map((r) => r.repeat)).size === detail.repeats.length
  for (const [id, label] of [[ANSWER_CHECK, "Row checks"], ["correctness", "AI reviews"], ["facts_match", "Fact checks"]]) {
    const checks = detail.repeats.flatMap((r) => r.scores.filter((s) =>
      s.check_id === id && s.repeat === r.repeat && (s.outcome === "pass" || s.outcome === "fail")))
    if (new Set(checks.map((s) => s.outcome)).size < 2) continue
    if (id === "correctness" && complete && checks.length === detail.repeats.length
      && new Set(checks.map((s) => s.repeat)).size === checks.length
      && checks.every((s) => s.grader_kind === "ai" && s.grader_ref && s.grader_ref === checks[0].grader_ref)
      && detail.repeats.every((r) => r.final_answer === detail.repeats[0].final_answer)) {
      differences.push("The reviews disagree on the same answer text.")
    }
    const words = checks.map((s) => `Try ${s.repeat} ${s.outcome === "pass" ? "passed" : "failed"}`)
    differences.push(`${label} differed: ${words.join(", ")}.`)
  }
  if (!differences.length && !detail.inconsistent) return null
  return <p className={cn(TYPE.small, "text-warning-foreground")} data-testid={testId}>
    {differences.length ? differences.join(" ") : !complete ? "We couldn’t compare these attempts."
      : new Set(detail.repeats.map((r) => r.final_answer)).size > 1 ? "The answers differed. Compare the attempts."
        : "The answer text was the same. Compare the sources and checks."}
  </p>
}

export function RepeatPicker({ detail, selected, onSelect, prefix }: {
  detail: QuestionDetail; selected: number | null; onSelect: (repeat: number) => void; prefix: string
}) {
  if (detail.repeats.length < 2) return null
  return (
    <div className={cn("flex flex-wrap items-center gap-1", TYPE.small)} role="group" aria-label="Repeat">
      <span className="mr-1 text-secondary">Compare attempts</span>
      {detail.repeats.map((r) => {
        // 2026-12-22: a tab names only what decides the verdict. A missed route does (diagnosis 1.32); the source
        // check doesn't, so its miss stays in "How we checked" instead of beside the verdict.
        const offRoute = r.scores.some((s) => s.check_id === "route_match" && s.repeat === r.repeat && s.outcome === "fail")
        return <button key={r.repeat} type="button" aria-pressed={selected === r.repeat} onClick={() => onSelect(r.repeat)}
          className={cn("border border-default px-2 py-1", RADIUS.control, selected === r.repeat ? "bg-elevated font-medium text-primary" : "text-secondary")}
          data-testid={`${prefix}-repeat-${r.repeat}`}>
          Try {r.repeat}{r.status !== "completed" ? " · unfinished" : offRoute ? " · wrong route" : ""}
        </button>
      })}
    </div>
  )
}

/** A suggestion spans the question. If a different attempt disputes the reference, name that attempt explicitly. */
function reviewNotice(detail: QuestionDetail, observation: ObservationView) {
  if (detail.redaction) return null
  const current = observation.status === "completed" && referenceReviewText(observation)
  if (current || !detail.recommendation_ids?.length) return current
  for (const other of detail.repeats) {
    if (other.repeat === observation.repeat || other.status !== "completed") continue
    const review = referenceReviewText(other)
    if (review) return `Try ${other.repeat}: ${review}`
  }
  return null
}

/** A review step gives direction, not permission. The source comparison has its own disclosure. */
function reviewPrompt(detail: QuestionDetail, observation: ObservationView, notice: string | null | false) {
  if (detail.redaction || observation.status !== "completed") return null
  if (detail.review_step === "review_sources") return null
  if (calculationMatched(detail)) {
    return <><strong>Check the final figure.</strong> A matching calculation doesn’t confirm what the answer says.</>
  }
  switch (detail.review_step) {
    case "clarify_question": return <><strong>Clarify the question.</strong> Specify the definition, period and scope you mean.</>
    case "review_expectation": return <><strong>Review ground truth</strong> with the benchmark owner before changing Genie One.</>
    case "investigate_answer":
      if (detail.recommendation_ids?.length && !notice) return null
      if (detail.access_blocked) return null
      if (answerBasisCheck(detail)?.check_id === ANSWER_CHECK) {
        return <><strong>Check the calculation.</strong> Compare the measure, filters and dates on both sides.</>
      }
      if (confirmedMissingExpectation(detail)) {
        return <><strong>Review ground truth.</strong> Confirm the expected answer with the benchmark owner. Check the sources for the supporting claims.</>
      }
      if (detail.ground_truth?.expected_facts?.length) return "Review the answer against the expected facts and supporting sources."
      return detail.ground_truth?.expected_answer
        ? "Compare the two answers and check the supporting sources."
        : "Check the sources for the claims in this answer."
    default: return notice ? "Review ground truth before acting on a suggested fix." : null
  }
}

/** Keep short answers level. Give Markdown tables and long prose the entire reading width. */
export function AnswerPair({ detail, observation, prefix, linked }: {
  detail: QuestionDetail; observation: ObservationView; prefix: string; linked?: boolean
}) {
  const expected = detail.ground_truth?.expected_answer
  const facts = detail.ground_truth?.expected_facts ?? []
  const result = detail.reference?.result
  const scalar = referenceFigure(detail)
  const reference = scalar ?? (result ? `Reference query · ${rowsText(result.row_count)}`
    : detail.reference ? "The reference result wasn't kept."
    : confirmedMissingExpectation(detail) ? "No expected answer recorded." : "Expected answer unavailable for this question.")
  const comparedRows = answerBasisCheck(detail)?.check_id === ANSWER_CHECK
  const review = reviewNotice(detail, observation)
  const prompt = reviewPrompt(detail, observation, review)
  const actual = observation.final_answer
  const wide = [expected, actual].some((text) => text && (text.length > 550 || /\|.*\|/.test(text)))
  // A conversation's sources block reads one turn; it would name that turn's, so it isn't shown here.
  const route = detail.sources?.turn == null ? expectedSourcesBlock(detail.sources?.expected) : null
  return (
    <div className={cn("@container min-w-0", linked && "ring-2 ring-accent")}
      data-testid="g1e-answer-pair" data-review-target={linked ? "answer" : undefined}>
      <div className={cn("grid gap-3 [overflow-wrap:anywhere]", !wide && "@lg:grid-cols-2")}>
        <div className={cn("min-w-0 space-y-2 bg-elevated p-3", RADIUS.control)}>
          <h2 className={TYPE.h4}>{expected || !facts.length ? GROUND_TRUTH_LABELS.answer : GROUND_TRUTH_LABELS.facts}</h2>
          {expected ? <Markdown text={expected} collapseAfter={ANSWER_BLOCKS} testId={`${prefix}-expected-answer`} />
            : !facts.length && <p className={scalar != null ? "tabular-nums" : "text-secondary"}>{reference}</p>}
          {facts.length > 0 && (
            <div className={cn(expected && "border-t border-default pt-2")} data-testid={`${prefix}-expected-facts`}>
              {expected && <h3 className={cn(TYPE.h4, "mb-1")}>{GROUND_TRUTH_LABELS.facts}</h3>}
              <ul className="list-disc pl-4">{facts.map((fact, i) => <li key={i}>{fact}</li>)}</ul>
            </div>
          )}
          {route && (
            <div className="border-t border-default pt-2" data-testid={`${prefix}-expected-sources`}>
              <h3 className={cn(TYPE.h4, "mb-1")}>{route.title}</h3>
              <ul className="list-disc pl-4">{route.items.map((item) => <li key={item}>{item}</li>)}</ul>
              {route.note && <p className={cn("mt-1 text-secondary", TYPE.small)}>{route.note}</p>}
            </div>
          )}
          {comparedRows && (expected || facts.length > 0) && (
            <div className={cn("space-y-1 border-t border-default pt-2", TYPE.small)}>
              <p className="font-medium tabular-nums">At run time: {detail.reference ? reference : "Calculation result unavailable."}</p>
              <p className="text-secondary">The calculation decided the answer score. The saved answer and facts didn't override it.</p>
            </div>
          )}
        </div>
        <div className={cn("min-w-0 space-y-1 border border-default p-3", RADIUS.control)}>
          <h2 className={TYPE.h4}>Genie One's answer{detail.repeats.length > 1 && ` · Try ${observation.repeat}`}</h2>
          {observation.status !== "completed" && <p className="text-secondary">This attempt didn't finish and wasn't graded.</p>}
          {actual ? <Markdown text={actual} testId={`${prefix}-answered-text`} citations={observation.citations}
            readableNumbers collapseAfter={ANSWER_BLOCKS} /> : observation.status === "completed" && <p className="text-secondary">No answer text was recorded.</p>}
        </div>
      </div>
      {prompt && (
        <p className={cn("mt-2 border-l-2 border-warning pl-3 text-primary", TYPE.small)} data-testid="g1e-reference-review">
          {review && !(prefix === "g1e-panel" && review === KEY_WRONG_TEXT && detail.answer_outcome === "fail") && `${review} `}
          {prompt}
        </p>
      )}
    </div>
  )
}

/** Unlike a closed <details>, do not mount an expensive reader or renderer until requested. */
export function OnDemand({ title, testId, children }: { title: string; testId: string; children: ReactNode }) {
  const [open, setOpen] = useState(false)
  const id = useId()
  return (
    <div className="min-w-0 border-t border-default">
      <button type="button" data-testid={testId} aria-expanded={open} aria-controls={id} onClick={() => setOpen(!open)}
        className="flex w-full items-center gap-2 py-2 text-left font-medium text-primary">
        <span aria-hidden>{open ? "▾" : "▸"}</span>{title}
      </button>
      <div id={id} hidden={!open}>{open && children}</div>
    </div>
  )
}
