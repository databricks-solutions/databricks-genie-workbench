import { createContext, useState } from "react"
import type { ReviewActionDescriptor } from "./review-copy"

// Benchmark and Chat detours remount the queue. Keep the opener in its
// originating screen or chat session, never in a URL or browser storage.
interface ReviewOpener {
  href: string
  runId: string
  questionId: string
  action: ReviewActionDescriptor["kind"]
  scrollY: number
  panelTop?: number
  expanded: boolean
  whyOpen: ReadonlySet<string>
}

export const ReviewReturn = createContext<ReturnType<typeof useReviewReturn> | null>(null)

export function useReviewReturn(runId?: string) {
  const [saved, remember] = useState<ReviewOpener | null>(null)
  if (saved && saved.runId !== runId && saved.href !== window.location.href) remember(null)
  return { saved, remember }
}
