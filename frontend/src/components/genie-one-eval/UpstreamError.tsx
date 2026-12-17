import { CloudOff } from "lucide-react"
import { Button } from "@/components/ui/button"
import { UPSTREAM_TITLE } from "@/lib/genie-one-eval"

interface UpstreamErrorProps {
  /** `detail` of the 502 `ErrorResponse`. */
  detail: string
  /** Shown under the detail, e.g. that a retry is safe. */
  note?: string
  onRetry?: () => void
  retryLabel?: string
  retrying?: boolean
  /** The retry isn't allowed right now (e.g. setup no longer lets a run start). */
  retryDisabled?: boolean
  testId?: string
}

/**
 * The shared Upstream state: a route answered 502 because a Databricks call
 * it depends on failed (openapi 1.1, `components.responses.Upstream`).
 */
export function UpstreamError({
  detail, note, onRetry, retryLabel = "Try again", retrying = false, retryDisabled = false, testId = "g1e-upstream",
}: UpstreamErrorProps) {
  return (
    <div className="flex items-start gap-3 rounded-lg border border-danger bg-danger/5 p-3" role="alert" data-testid={testId}>
      <CloudOff className="mt-0.5 h-4 w-4 flex-shrink-0 text-danger" aria-hidden />
      <div className="min-w-0 flex-1">
        <p className="text-sm font-medium text-primary">{UPSTREAM_TITLE}</p>
        <p className="mt-0.5 text-sm text-secondary" data-testid={`${testId}-detail`}>{detail}</p>
        {note && <p className="mt-1 text-xs text-muted">{note}</p>}
      </div>
      {onRetry && (
        <Button variant="secondary" size="sm" onClick={onRetry} disabled={retrying || retryDisabled} data-testid={`${testId}-retry`}>
          {retrying ? "Trying..." : retryLabel}
        </Button>
      )}
    </div>
  )
}
