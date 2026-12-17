import type { QuestionFilter } from "../../QuestionTable"

export type RunDestination = {
  filter?: QuestionFilter
  tab?: "questions" | "recommendations"
  recommendationIds?: readonly string[]
}

// The URL can signal that a selection was lost, but never carries its IDs or label.
// In particular, an ordinary is:wrong bookmark follows personal reviews, not a published count.
export function resultSelection(filter: QuestionFilter) {
  return { marker: `selection:${crypto.randomUUID()}`, filter }
}

export type ResultSelection = ReturnType<typeof resultSelection>
