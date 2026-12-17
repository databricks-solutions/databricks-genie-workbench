import { Card } from "../v2/shell/visual"
import type { PatternCard } from "@/types"
import { ReviewStart } from "./ReviewStart"

export interface ReviewLineProps {
  cards: readonly PatternCard[] | null
  onStartReview: () => void
}

/**
 * The same validated cards as the Needs review filter, including decisions just made in the panel.
 * No second "latest" read: that could silently describe a different version.
 */
export function ReviewLine({ cards, onStartReview }: ReviewLineProps) {
  if (cards == null || cards.length === 0) return null
  return <Card className="p-4"><ReviewStart cards={cards} onStartReview={onStartReview} /></Card>
}
