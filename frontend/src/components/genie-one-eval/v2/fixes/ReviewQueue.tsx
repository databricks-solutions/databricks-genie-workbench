/**
 * Review queue for Genie One Eval Fixes (Tasks 4 & §8): surfaces permission-filtered
 * `RunReview` items from `GET /runs/{run_id}/recommendations?include_review=true`
 * cleanly apart from executable suggested fixes (`Recommendation`).
 *
 * Strict invariants:
 * - Review items never enter `flatRecommendations`, `mergeFixes`, `fixCounts`,
 *   `awaitingFixes`, retest batch selection, or downloadable fix lists.
 * - Review items NEVER acquire Mark applied or Retest privileges.
 * - No raw judge rationale, SQL, target, owner, or action payload is shown here.
 * - Unknown reason codes fall back to a generic label with no inferred link.
 * - Never infer hidden counts or claim a run is clean without `clean_confirmed === true`.
 */
import { useContext, useLayoutEffect, useRef, useState } from "react"
import { Button } from "@/components/ui/button"
import { cn } from "@/lib/utils"
import type { QuestionFilter } from "@/components/genie-one-eval/QuestionTable"
import type { ReviewItem, RunReview } from "@/types"
import { Card } from "../shell/visual"
import { RADIUS, TYPE } from "../shell/visual-tokens"
import { ReviewReturn } from "./review-return"
import {
  isKnownReviewCode,
  reasonQualifiers,
  reviewDirectionLabel,
  reviewNextActions,
  reviewReasonDetail,
  reviewReasonLabel,
  reviewUnconfirmedSummary,
  whyNoFixExplanation,
  type ReviewActionDescriptor,
} from "./review-copy"

const INITIAL_VISIBLE = 5

export interface ReviewQueueProps {
  runId: string
  review: RunReview
  /** Mixed state ("Also worth checking") vs review-only state ("Questions needing review"). */
  heading: string
  onOpenQuestion?: (runId: string, filter: QuestionFilter) => void
}

export function ReviewQueue({ runId, review, heading, onOpenQuestion }: ReviewQueueProps) {
  const items = review.items
  const route = useContext(ReviewReturn)
  const saved = route?.saved?.runId === runId && route.saved.href === window.location.href ? route.saved : null
  const [expanded, setExpanded] = useState(() => !!saved && (saved.expanded ||
    items.findIndex((q) => q.question_id === saved.questionId) >= INITIAL_VISIBLE))
  const [whyOpen, setWhyOpen] = useState<ReadonlySet<string>>(() =>
    new Set(items.filter((q) => saved?.whyOpen.has(q.question_id)).map((q) => q.question_id)))
  const queue = useRef<HTMLElement>(null)
  useLayoutEffect(() => {
    if (!saved) return
    route?.remember(null)
    // Only restore controls that the fresh, authorized response still offers.
    const item = items.find((q) => q.question_id === saved.questionId)
    if (!item || !reviewNextActions(item).some((action) => action.kind === saved.action)) return
    requestAnimationFrame(() => {
      const active = document.activeElement
      if (active && active !== document.body && !active.matches("h1")) return
      const card = Array.from(queue.current?.querySelectorAll<HTMLElement>("[data-question-id]") ?? [])
        .find((el) => el.dataset.questionId === saved.questionId)
      const target = card?.querySelector<HTMLButtonElement>(`button[data-action="${saved.action}"]`)
      if (!target?.isConnected || target.closest("[inert], [hidden]")) return
      const panel = target.closest<HTMLElement>('[role="tabpanel"]')
      if (panel && saved.panelTop != null) panel.scrollTop = saved.panelTop
      window.scrollTo(0, saved.scrollY)
      target.focus({ preventScroll: true })
      const { top, bottom } = target.getBoundingClientRect()
      const bounds = panel?.getBoundingClientRect()
      if (top < Math.max(0, bounds?.top ?? 0) || bottom > Math.min(window.innerHeight, bounds?.bottom ?? Infinity)) {
        target.scrollIntoView({ block: "center" })
      }
    })
  }, [items, route, saved])
  if (items.length === 0) return null

  const visible = expanded ? items : items.slice(0, INITIAL_VISIBLE)
  const remaining = items.length - visible.length
  const totalKnown = review.question_count != null && review.question_count >= items.length

  const toggleWhy = (questionId: string) => {
    setWhyOpen((prev) => {
      const next = new Set(prev)
      if (next.has(questionId)) next.delete(questionId)
      else next.add(questionId)
      return next
    })
  }

  const openItemWithAction = (item: ReviewItem, action: ReviewActionDescriptor) => {
    if (!onOpenQuestion) return
    route?.remember({
      href: window.location.href, runId, questionId: item.question_id, action: action.kind,
      scrollY: window.scrollY, panelTop: queue.current?.closest('[role="tabpanel"]')?.scrollTop, expanded, whyOpen,
    })
    const primaryReason = item.reasons[0]
    const label = primaryReason ? reviewReasonLabel(primaryReason) : reviewDirectionLabel(item.primary)
    onOpenQuestion(runId, {
      label,
      questionIds: [item.question_id],
      openQuestion: true,
      focusSection: action.focusSection,
      ...(action.turn != null ? { turn: action.turn } : {}),
      ...(action.repeat != null ? { repeat: action.repeat } : {}),
    })
  }

  return (
    <section ref={queue} className="space-y-2" aria-labelledby="g1e-review-queue-heading" data-testid="g1e-review-queue">
      <div className="flex flex-wrap items-baseline justify-between gap-2">
        <h2 id="g1e-review-queue-heading" className="font-semibold text-primary">
          {heading}
          {review.question_count != null && (
            <span className="ml-1.5 font-normal text-secondary">· {review.question_count}</span>
          )}
        </h2>
        {review.derived_legacy && (
          <span className={cn("text-muted", TYPE.small)} data-testid="g1e-review-legacy-note">
            Derived from this run&apos;s saved checks
          </span>
        )}
      </div>
      <p className={cn("text-muted", TYPE.small)}>
        These items need human review before changing Genie One or the benchmark. They aren&apos;t suggested fixes.
      </p>
      <ul className="space-y-2">
        {visible.map((item, index) => {
          const allUnknown = item.reasons.length > 0 && item.reasons.every((r) => !isKnownReviewCode(r.code))
          // A label omitted by the review may be held out even if another surface has it.
          const title = item.question_label || `Review question ${index + 1}`
          const actions = reviewNextActions(item)
          const whyExpanded = whyOpen.has(item.question_id)
          const whyId = `g1e-why-no-fix-${item.question_id}`
          return (
            <li key={item.question_id}>
              <Card
                className="space-y-2.5 p-3.5 [overflow-wrap:anywhere]"
                data-testid="g1e-review-item"
                data-question-id={item.question_id}
                data-direction={item.primary}
              >
                <div className="flex flex-wrap items-start justify-between gap-2">
                  <div className="min-w-0 flex-1 space-y-1">
                    <div className="flex flex-wrap items-center gap-2">
                      <span
                        className={cn(
                          "inline-flex items-center border px-2 py-0.5 font-medium",
                          RADIUS.round,
                          TYPE.small,
                          item.primary === "improve_benchmark"
                            ? "border-info bg-info/10 text-info-foreground"
                            : "border-warning bg-warning/10 text-warning-foreground",
                        )}
                        data-testid="g1e-review-direction"
                      >
                        {reviewDirectionLabel(item.primary)}
                      </span>
                      <span className="font-medium text-primary" data-testid="g1e-review-question-id">
                        {title}
                      </span>
                    </div>
                  </div>
                </div>

                <div className="space-y-1.5">
                  <p className={cn("font-medium text-secondary", TYPE.small)}>What we saw</p>
                  <ul className={cn("space-y-1 text-secondary", TYPE.small)} data-testid="g1e-review-reasons">
                    {item.reasons.map((reason, idx) => {
                      const qualifiers = reasonQualifiers(reason)
                      const detail = reviewReasonDetail(reason)
                      return (
                        <li
                          key={`${reason.code}:${reason.check_id ?? ""}:${reason.asker_ref ?? ""}:${reason.repeat ?? ""}:${reason.turn ?? ""}:${idx}`}
                          data-testid="g1e-review-reason"
                          data-code={reason.code}
                        >
                          <span className="font-medium text-primary">{reviewReasonLabel(reason)}</span>
                          {qualifiers.length > 0 && (
                            <span className="ml-1.5 text-muted">· {qualifiers.join(" · ")}</span>
                          )}
                          {detail && <p className="text-secondary">{detail}</p>}
                        </li>
                      )
                    })}
                  </ul>
                  {!allUnknown && (
                    <p className={cn("text-secondary", TYPE.small)} data-testid="g1e-review-unconfirmed">
                      <strong className="font-medium text-primary">What we couldn&apos;t confirm:</strong>{" "}
                      {reviewUnconfirmedSummary(item)}
                    </p>
                  )}
                </div>

                {!allUnknown && (
                  <div className="space-y-2 border-t border-default/60 pt-2">
                    <div className="flex flex-wrap items-center gap-2">
                      {onOpenQuestion && actions.map((action, idx) => (
                        <Button
                          key={`${action.kind}:${action.label}`}
                          size="sm"
                          variant={idx === 0 && action.kind === "ground_truth" ? "default" : "outline"}
                          onClick={() => openItemWithAction(item, action)}
                          data-testid={idx === 0 ? "g1e-review-open" : `g1e-review-action-${action.kind}`}
                          data-action={action.kind}
                        >
                          {action.label}
                        </Button>
                      ))}
                      <Button
                        size="sm"
                        variant="ghost"
                        aria-expanded={whyExpanded}
                        aria-controls={whyId}
                        onClick={() => toggleWhy(item.question_id)}
                        data-testid="g1e-review-why-no-fix"
                      >
                        Why no fix?
                      </Button>
                    </div>
                    {whyExpanded && (
                      <p
                        id={whyId}
                        className={cn("border border-default bg-elevated/50 p-2.5 text-secondary", RADIUS.control, TYPE.small)}
                        data-testid="g1e-review-why-no-fix-body"
                      >
                        <strong className="font-medium text-primary">Why no specific change is supported:</strong>{" "}
                        {whyNoFixExplanation(item)}
                      </p>
                    )}
                  </div>
                )}
              </Card>
            </li>
          )
        })}
      </ul>
      {items.length > INITIAL_VISIBLE && (
        <div>
          <Button
            size="sm"
            variant="ghost"
            onClick={() => setExpanded((prev) => !prev)}
            data-testid="g1e-review-toggle-all"
          >
            {expanded
              ? "Show fewer"
              : totalKnown
                ? `Show all ${review.question_count}`
                : `Show ${remaining} more`}
          </Button>
        </div>
      )}
    </section>
  )
}

/**
 * Coverage/incomplete/unavailable status banner for `RunReview`.
 * - Fully checked runs (`state === "complete"`) never render an incomplete banner, even with findings.
 * - Retains visible findings alongside partial coverage without revealing hidden counts.
 */
export function ReviewCoverageBanner({ review, onRetry }: { review: RunReview; onRetry?: () => void }) {
  if (review.state === "complete") return null

  if (review.state === "unavailable") {
    return (
      <div
        className={cn("flex flex-wrap items-center justify-between gap-2 border border-warning bg-warning/10 p-3 text-warning-foreground", RADIUS.control, TYPE.small)}
        role="status"
        data-testid="g1e-review-unavailable"
      >
        <span>Review details are unavailable for this run. Suggested fixes and saved answers remain below.</span>
        {onRetry && (
          <Button size="sm" variant="ghost" onClick={onRetry} data-testid="g1e-review-retry">Try again</Button>
        )}
      </div>
    )
  }

  // state === "partial"
  const incomplete = review.incomplete_count
  const hasIncomplete = incomplete != null && incomplete > 0
  const message = hasIncomplete
    ? `Partial review: ${incomplete} ${incomplete === 1 ? "question had" : "questions had"} an incomplete or errored attempt (retryable). Visible findings stay below.`
    : incomplete === null
      ? "Partial review: some questions couldn't be included under your current access. Counts reflect only what is visible to you."
      : "Partial review: not every check finished for this run. Visible findings stay below."

  return (
    <div
      className={cn("flex flex-wrap items-center justify-between gap-2 border border-warning bg-warning/10 p-3 text-warning-foreground", RADIUS.control, TYPE.small)}
      role="status"
      data-testid="g1e-review-partial"
      data-incomplete-count={incomplete != null ? String(incomplete) : "unknown"}
    >
      <span>{message}</span>
      {hasIncomplete && onRetry && (
        <Button size="sm" variant="ghost" onClick={onRetry} data-testid="g1e-review-retry">Refresh</Button>
      )}
    </div>
  )
}
