import { createContext, useContext, useLayoutEffect } from "react"
import { flatRecommendations } from "@/lib/genie-one-eval-v2"
import type { PublicationInfo, RunRecommendations, RunSummary } from "@/types"

export function publishedId(info?: PublicationInfo | null) {
  return info?.source === "published" && info.policy_version?.trim() && info.publication_id?.trim()
    ? info.publication_id : null
}

export function samePublication(a?: PublicationInfo | null, b?: PublicationInfo | null) {
  return publishedId(a) != null && publishedId(a) === publishedId(b) && a?.policy_version === b?.policy_version
}

export function reviewableRun(run: RunSummary) {
  return (run.status === "succeeded" || run.status === "partial") && run.eval_identity === "group"
    && run.questions_total != null && Number.isSafeInteger(run.questions_total) && run.questions_total >= 0
    && !!run.eval_principal?.trim() && !!run.eval_principal_name?.trim()
}

/** Partial coverage is explainable. Withheld counts are not evidence of an empty queue. */
export function reviewableResult(run: RunSummary, result: RunRecommendations) {
  const review = result.review
  return result.ready === true && result.run_id === run.run_id && result.status === run.status
    && !!review && !review.derived_legacy && (review.state === "complete" || review.state === "partial")
    && Array.isArray(review.items) && review.question_count === review.items.length
    && review.incomplete_count != null && Number.isSafeInteger(review.incomplete_count) && review.incomplete_count >= 0
}

export type DisplayedReview = {
  run: RunSummary
  publicationId: string
  policyVersion: string
  isPartial: boolean
  hasFixes: boolean | null
  hasReviewItems: boolean
}
export const DisplayedReviewContext = createContext<((value: DisplayedReview | null) => void) | null>(null)

/** Pass the visible panel's existing read to the benchmark header. No run-list inference or second read. */
export function useDisplayedReview(run: RunSummary | null, result?: RunRecommendations | null) {
  const show = useContext(DisplayedReviewContext)
  useLayoutEffect(() => {
    if (!show) return
    const id = publishedId(result?.publication)
    if (!run || !reviewableRun(run) || !id || !result?.publication?.policy_version || !result.review
      || !reviewableResult(run, result)) {
      show(null)
      return
    }
    const complete = result.review.state === "complete" && !result.review.holdout_present
    show({
      run, publicationId: id, policyVersion: result.publication.policy_version, isPartial: result.review.state === "partial",
      hasFixes: complete && Array.isArray(result.groups) ? flatRecommendations(result).length > 0 : null,
      hasReviewItems: result.review.items.length > 0,
    })
    return () => show(null)
  }, [run, result, show])
}
