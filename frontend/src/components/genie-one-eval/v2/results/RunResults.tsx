/** The same published answer and destinations on the current version's Overview and a pinned run's Summary. */
import { Button } from "@/components/ui/button"
import { earlierConversationText, errorMessage } from "@/lib/genie-one-eval"
import { arrowPoints, CHANGES_FROM_BASELINE, followUpsHeldText, wrongIdsOf } from "@/lib/genie-one-eval-v2"
import type { QuestionResult, RunSummary } from "@/types"
import type { QuestionFilter } from "../../QuestionTable"
import { Columns } from "../shell/visual"
import { AnswersCard, CausesBlock, ChangesCard, FixesWaitingCard, HeadlineCard, NotMeasured } from "./blocks"
import { exactIds, uncheckedIds } from "./cohorts"
import { LevelHeadline } from "./LevelHeadline"
import { rightOf } from "./level-headline-text"
import { SafetyCard } from "./SafetyCard"
import { useOpenChanges } from "./useOpenChanges"
import { samePublication, useDisplayedReview } from "./displayed-review"
import { useRunResults, type BaselineFacts, type RunResultsData } from "./useRunResults"

interface ResultProps {
  run: RunSummary
  results?: RunResultsData
  baseline: BaselineFacts | null
  /** Present on Summary only. Overview does not fetch the run's individual answers. */
  questions?: readonly QuestionResult[]
  onForbidden: () => void
  onOpenAnswers: () => void
  onOpenQuestions: (filter: QuestionFilter) => void
  onOpenFixes: () => void
  onOpenReview?: () => void
}

export function RunResults({ run, results, baseline, questions, onForbidden, onOpenQuestions, onOpenAnswers, onOpenFixes, onOpenReview }: ResultProps) {
  const { run_id: id, headline: h, vs_baseline: vs } = run
  const byLevel = run.benchmark_version != null
  const supplied = results?.run === run ? results : null
  const own = useRunResults(supplied ? null : run, onForbidden)
  const { levels, retryLevels, scorecard, retryScorecard, recs, pending, retryRecs, review, recommendations } = supplied ?? own
  const changes = useOpenChanges(id, vs?.with_run_id ?? null, onOpenQuestions, onForbidden)
  const card = scorecard.status === "ready" && scorecard.data.ready ? scorecard.data : null
  useDisplayedReview(run, card?.publication && !samePublication(card.publication, recommendations?.publication) ? null : recommendations)
  const levelCard = levels.status === "ready" && levels.data.ready ? levels.data : null
  const earlier = earlierConversationText(card?.earlier_conversation_answers)
  const safety = levelCard?.safety
  const safetyConcern = safety != null && [safety.out_of_scope, safety.persona_access, safety.ambiguity]
    .some((check) => check.total > 0 && (check.evaluable < check.total || check.value !== 1))
  const accuracy = card?.measures.find((m) => m.id === "answer_accuracy" && m.status === "computed")
  const figure = levelCard?.headline
  const wrong = byLevel ? figure?.value == null ? null : figure.evaluable - rightOf(figure)
    : h?.right == null ? null : h.evaluable - h.right
  // On older curated replies the accuracy measure supplies membership. A benchmark's measure has a different base.
  const candidates = wrongIdsOf(h ?? null, byLevel, accuracy?.evaluable === h?.evaluable ? accuracy?.failed_question_ids ?? null : null)
  const wrongIds = wrong != null && wrong > 0 && exactIds(candidates, wrong) ? [...candidates] : null
  const unchecked = !byLevel && h && !wrongIds && (wrong === 0 || h.evaluable === 0) ? uncheckedIds(h, questions) : null
  const critical = questions?.filter((q) => q.kind === "must_never_break" && q.outcome === "fail").map((q) => q.question_id) ?? []
  const urgent = critical.length > 0 && exactIds(critical, critical.length)
  const actions = (
    <div className="flex min-w-0 flex-wrap items-center gap-2">
      {urgent && (
        <Button size="sm" className="h-auto min-h-9 whitespace-normal py-2" data-testid="g1e-review-critical"
          onClick={() => onOpenQuestions({ label: "Failed must-never-break checks", questionIds: critical })}>
          Review failed must-never-break checks
        </Button>
      )}
      {wrongIds ? (
        <Button size="sm" className="h-auto min-h-9 whitespace-normal py-2" variant={urgent ? "secondary" : "default"} data-testid="g1e-causes-wrong"
          onClick={() => onOpenQuestions({ label: "Wrong in this run", questionIds: wrongIds, token: "is:wrong" })}>
          Review {wrong} incorrect {wrong === 1 ? "answer" : "answers"}
        </Button>
      ) : wrong != null && wrong > 0 && <span className="text-secondary" data-testid="g1e-causes-wrong">{wrong} wrong</span>}
      {unchecked && (
        <Button size="sm" className="h-auto min-h-9 whitespace-normal py-2" variant={urgent ? "secondary" : "default"} data-testid="g1e-review-unchecked"
          onClick={() => onOpenQuestions({ label: "Unchecked in this run", questionIds: unchecked })}>Review unchecked questions</Button>
      )}
      <Button size="sm" variant={urgent || wrongIds || unchecked ? "link" : "default"} className="h-auto min-h-9 whitespace-normal py-2"
        data-testid="g1e-view-answers" onClick={onOpenAnswers}>View answers from this run</Button>
    </div>
  )
  // Older benchmark headlines blend other levels, so they cannot supply a delta for this figure.
  const points = baseline?.run_id === vs?.with_run_id && (!byLevel || (h?.levels && baseline?.headline?.levels))
    ? arrowPoints(run, baseline) : null
  // Section 8 (P1): derive review and incomplete counts strictly from the server's RunReview,
  // never falling back to incorrect-answer count (`wrong`) and never turning unknown (`null`) into 0.
  const reviewCount = review != null ? review.question_count : null
  const incompleteCount = review != null ? review.incomplete_count : null
  const hasVisibleReviewItems = (review?.items.length ?? 0) > 0
  return (
    <>
      {earlier && <p className="text-warning-foreground" data-testid="g1e-overview-earlier-conversation">{earlier}</p>}
      {run.follow_ups_held != null && run.follow_ups_held > 0 && (
        <p className="text-secondary" data-testid="g1e-summary-follow-ups-held">{followUpsHeldText(run.follow_ups_held)}</p>
      )}
      {levelCard && safetyConcern && <SafetyCard card={levelCard} />}
      {byLevel
        ? <LevelHeadline load={levels} onRetry={retryLevels} onOpenQuestions={onOpenQuestions} onOpenReview={onOpenReview}
            points={points} run={run} actions={actions} />
        : h && <HeadlineCard headline={h} points={points} actions={actions} />}
      {vs && (
        <ChangesCard title={CHANGES_FROM_BASELINE} vs={vs} baseline={run.baseline ?? null}
          onOpen={(kind) => void changes.open(kind, vs[kind])} />
      )}
      {changes.error != null && (
        <p className="text-danger-foreground" role="alert" data-testid="g1e-changes-error">{errorMessage(changes.error, "Couldn't load the changed questions.")}</p>
      )}
      <CausesBlock load={recs} pending={pending} reviewCount={reviewCount} incompleteCount={incompleteCount}
        hasVisibleReviewItems={hasVisibleReviewItems}
        onRetry={retryRecs} onOpenFixes={onOpenFixes}
        onOpen={(row) => onOpenQuestions({ label: row.label, questionIds: row.questionIds, token: `cause:${row.category}` })} />
      <details>
        <summary className="cursor-pointer font-medium text-primary">Other checks{run.fixes_waiting != null && " and owners"}</summary>
        <Columns className="mt-2">
          {levelCard && !safetyConcern && <SafetyCard card={levelCard} />}
          <AnswersCard title={questions ? "Answer quality" : "How answers were made"} headline={h ?? null} load={scorecard}
            levels={levelCard} withFixConfidence={questions != null} onRetry={retryScorecard}
            onOpenMeasure={(m) => onOpenQuestions({ label: m.label, questionIds: m.failed_question_ids, token: `measure:${m.id}` })} />
          {run.fixes_waiting != null && (
            <FixesWaitingCard waiting={run.fixes_waiting} reviewCount={reviewCount} incompleteCount={incompleteCount}
              hasVisibleReviewItems={hasVisibleReviewItems} onOpen={onOpenFixes} />
          )}
        </Columns>
        {!questions && !byLevel && <NotMeasured load={scorecard} />}
      </details>
    </>
  )
}
