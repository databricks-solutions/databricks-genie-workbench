import { Button } from "@/components/ui/button"
import { START_REVIEW_TEXT, needsALook, questionsText, startReviewLineText } from "@/lib/genie-one-eval-review"
import type { PatternCard } from "@/types"
import { memberSections } from "./member-review"

export interface ReviewStartProps {
  /** The version's readable cards (checked with `isPatternCard`). */
  cards: readonly PatternCard[]
  onStartReview: () => void
}

/** A mixed pattern has ready questions too. Only legacy cards describe whole-pattern decisions. */
export function ReviewStart({ cards, onStartReview }: ReviewStartProps) {
  const { ready, needsApproval } = memberSections(cards, [])
  const line = needsApproval && cards.some((card) => card.waiting_count !== undefined)
    ? `Review by pattern · ${ready} ready · ${questionsText(needsApproval)} waiting for approval`
    : startReviewLineText(needsALook(cards))
  return (
    <div className="flex flex-wrap items-center justify-between gap-2" data-testid="g1e-review-start">
      <span className="text-primary" data-testid="g1e-review-start-line">{line}</span>
      <Button variant="secondary" onClick={onStartReview} data-testid="g1e-review-start-button">{START_REVIEW_TEXT}</Button>
    </div>
  )
}
