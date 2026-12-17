import { useEffect, useState } from "react"
import { Button } from "@/components/ui/button"
import { Card } from "@/components/ui/card"
import { Skeleton } from "@/components/ui/skeleton"
import { listGenieOneEvalRunRecommendations } from "@/lib/api"
import {
  RECOMMENDATIONS_NOT_BUILT_TEXT,
  RECOMMENDATIONS_PENDING_TEXT,
  errorMessage,
  isForbidden,
  isUpstream,
  leverLabel,
  ownerText,
} from "@/lib/genie-one-eval"
import type { RunRecommendations } from "@/types"
import { RecommendationCard } from "./RecommendationCard"
import { UpstreamError } from "./UpstreamError"
import { ReviewCoverageBanner, ReviewQueue } from "./v2/fixes/ReviewQueue"

export const NO_RECOMMENDATIONS_TEXT = "No recommendations. Every miss is either explained or not evaluable."

export const PARTIAL_RECOMMENDATIONS_TEXT = "Repeats that errored weren't diagnosed, so they have no recommendations."

interface RecommendationsTabProps {
  runId: string
  /** Some repeats errored: the cards render with a note that those weren't diagnosed. */
  partial: boolean
  onForbidden: () => void
}

type Load =
  | { state: "loading" }
  | { state: "failed"; error: unknown }
  | { state: "not-built" }
  | { state: "loaded"; data: RunRecommendations }

/**
 * The Recommendations tab: cards grouped by owner, then lever, in
 * the order `GET /runs/{run_id}/recommendations` gives them.
 */
export function RecommendationsTab({ runId, partial, onForbidden }: RecommendationsTabProps) {
  const [load, setLoad] = useState<Load>({ state: "loading" })

  // Try again bumps this; state is set only in the promise callbacks
  // (react-hooks/set-state-in-effect), and a stale answer is dropped.
  const [attempt, setAttempt] = useState(0)
  useEffect(() => {
    let live = true
    listGenieOneEvalRunRecommendations(runId).then(
      (result) => { if (live) setLoad(result.built ? { state: "loaded", data: result.data } : { state: "not-built" }) },
      (error: unknown) => {
        if (!live) return
        if (isForbidden(error)) onForbidden()
        setLoad({ state: "failed", error })
      },
    )
    return () => { live = false }
  }, [runId, attempt, onForbidden])

  const retry = () => {
    setLoad({ state: "loading" })
    setAttempt((n) => n + 1)
  }

  if (load.state === "loading") {
    return (
      <div className="space-y-3" data-testid="g1e-recs-loading" aria-busy="true">
        {[0, 1, 2].map((i) => <Skeleton key={i} className="h-28 w-full" data-testid="g1e-recs-loading-card" />)}
      </div>
    )
  }
  if (load.state === "not-built") {
    return <p className="text-sm text-secondary" data-testid="g1e-recs-not-built">{RECOMMENDATIONS_NOT_BUILT_TEXT}</p>
  }
  if (load.state === "failed") {
    if (isUpstream(load.error)) {
      return <UpstreamError detail={errorMessage(load.error, "")} onRetry={retry} testId="g1e-recs-upstream" />
    }
    return (
      <Card className="p-5" data-testid="g1e-recs-error" role="alert">
        <p className="text-sm font-medium text-primary">Couldn't load the recommendations.</p>
        <p className="mt-1 text-xs text-muted">{errorMessage(load.error, "")}</p>
        <Button variant="secondary" size="sm" className="mt-3" onClick={retry} data-testid="g1e-recs-retry">
          Try again
        </Button>
      </Card>
    )
  }

  const { data } = load
  if (!data.ready) return <p className="text-sm text-secondary" data-testid="g1e-recs-pending">{RECOMMENDATIONS_PENDING_TEXT}</p>
  const count = data.groups.reduce((n, g) => n + g.levers.reduce((m, l) => m + l.recommendations.length, 0), 0)
  const review = data.review ?? null
  const hasReviewItems = (review?.items.length ?? 0) > 0
  const reviewIncomplete = review != null && (review.state !== "complete" || (review.incomplete_count ?? 0) > 0)
  if (count === 0) {
    if (hasReviewItems || reviewIncomplete) {
      return (
        <div className="space-y-4" data-testid="g1e-recs-review-only">
          {partial && <p className="text-sm text-warning-foreground" role="status" data-testid="g1e-recs-partial">{PARTIAL_RECOMMENDATIONS_TEXT}</p>}
          {review && <ReviewCoverageBanner review={review} />}
          {review && hasReviewItems && <ReviewQueue runId={runId} review={review} heading="Questions to review" />}
        </div>
      )
    }
    return <p className="text-sm text-secondary" data-testid="g1e-recs-empty">{NO_RECOMMENDATIONS_TEXT}</p>
  }

  return (
    <div className="space-y-6" data-testid="g1e-recs">
      {partial && <p className="text-sm text-warning-foreground" role="status" data-testid="g1e-recs-partial">{PARTIAL_RECOMMENDATIONS_TEXT}</p>}
      <p className="text-sm text-secondary">
        “Fixes” counts the questions a suggestion targets. Likely and Possible describe the evidence, not the chance of success.
      </p>
      {data.groups.map((group) => (
        <section key={`${group.owner_role}|${group.owner_ref}`} data-testid="g1e-recs-owner" data-owner-ref={group.owner_ref}>
          <h3 className="text-base font-semibold text-primary" data-testid="g1e-recs-owner-title">{ownerText(group.owner_role, group.owner_ref)}</h3>
          {group.levers.map((lever) => (
            <div key={lever.lever} className="mt-2 space-y-2" data-testid="g1e-recs-lever" data-lever={lever.lever}>
              <h4 className="text-sm font-medium text-secondary" data-testid="g1e-recs-lever-title">{leverLabel(lever.lever)}</h4>
              {lever.recommendations.map((rec) => (
                <RecommendationCard key={rec.recommendation_id} rec={rec} onForbidden={onForbidden} />
              ))}
            </div>
          ))}
        </section>
      ))}
      {review && <ReviewCoverageBanner review={review} />}
      {review && hasReviewItems && <ReviewQueue runId={runId} review={review} heading="Also worth checking" />}
    </div>
  )
}
