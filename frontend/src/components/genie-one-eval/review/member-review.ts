import { groupBySection, isPatternCard, reviewSectionsOf } from "@/lib/genie-one-eval-review"
import type { PatternCard, SetAsideQuestion } from "@/types"

/** A legacy card has a whole-pattern section. A newer card must have consistent member counts. */
export function isReviewCard(card: unknown, scopeId: string): card is PatternCard {
  if (!isPatternCard(card, scopeId)) return false
  const { waiting_count: count, approval_blocked: blocked } = card
  const pending = card.section === "needs_approval" && card.decision?.decision !== "reject"
  if (blocked !== undefined && (typeof blocked !== "boolean" || (blocked && !pending))) return false
  return count === undefined || (Number.isSafeInteger(count) && count >= 0 && count <= card.item_count && (count > 0) === pending)
}

export function waitingQuestionsIn(pending: readonly PatternCard[]) {
  return pending.reduce((n, card) => n + (card.waiting_count ?? card.item_count), 0)
}

/** Mixed patterns stay under Needs approval, but their eligible siblings still count towards Run. */
export function memberSections(cards: readonly PatternCard[], aside: readonly SetAsideQuestion[]) {
  const totals = reviewSectionsOf(cards, aside)
  const needsApproval = waitingQuestionsIn(groupBySection(cards).needsApproval)
  return { ...totals, ready: totals.ready + totals.needsApproval - needsApproval, needsApproval }
}
