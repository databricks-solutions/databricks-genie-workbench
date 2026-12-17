import { CheckCircle2, Circle, Loader2, XCircle } from "lucide-react"
import { Card } from "@/components/ui/card"
import { Progress } from "@/components/ui/progress"
import { PHASES } from "@/lib/genie-one-eval"
import type { PhaseRunStatus, RunProgress } from "@/types"
import { safeHref } from "@/lib/safe-href"  // A stored link opens only an http(s) page

interface RunProgressPanelProps {
  progress: RunProgress
  /** True after the second failed poll in a row. */
  stale: boolean
  /** Seconds since the last successful poll. */
  updatedSecondsAgo: number | null
}

function PhaseIcon({ status }: { status: PhaseRunStatus }) {
  if (status === "succeeded") return <CheckCircle2 className="h-4 w-4 text-success" aria-hidden />
  if (status === "running") return <Loader2 className="h-4 w-4 animate-spin text-accent" aria-hidden />
  if (status === "failed" || status === "cancelled") return <XCircle className="h-4 w-4 text-danger" aria-hidden />
  return <Circle className="h-4 w-4 text-muted" aria-hidden />
}

/**
 * Phase stepper (prepare → ask → grade → publish) and ask counts, in a polite
 * live region that announces the phase, not every count tick.
 */
export function RunProgressPanel({ progress, stale, updatedSecondsAgo }: RunProgressPanelProps) {
  const byName = new Map(progress.phases.map((p) => [p.name, p]))
  const total = progress.asks_total ?? 0
  const pct = total > 0 ? Math.round((progress.asks_done / total) * 100) : 0
  const ofQuestions = progress.questions_total != null ? ` of ${progress.questions_total} questions` : ""

  return (
    <Card className="p-5" data-testid="g1e-detail-progress">
      <p className="sr-only" aria-live="polite" data-testid="g1e-detail-progress-live">
        {progress.phase ? `Phase: ${progress.phase}` : `Status: ${progress.status}`}
      </p>
      <ol className="flex flex-wrap items-center gap-2" aria-label="Run phases">
        {PHASES.map((name, i) => {
          const status = byName.get(name)?.status ?? "pending"
          return (
            <li key={name} className="flex items-center gap-2" data-testid={`g1e-detail-phase-${name}`} data-status={status}>
              {i > 0 && <span className="h-px w-6 bg-[var(--border-color)]" aria-hidden />}
              <PhaseIcon status={status} />
              <span className={`text-sm ${status === "running" ? "font-semibold text-primary" : "text-secondary"}`}>{name}</span>
              <span className="sr-only">({status})</span>
            </li>
          )
        })}
      </ol>
      <div className="mt-4 flex flex-wrap items-center justify-between gap-2 text-sm">
        <span className="text-primary" data-testid="g1e-detail-progress-counts">
          Asked {progress.asks_done} of {progress.asks_total ?? "?"} · Graded {progress.graded}{ofQuestions} · Errored {progress.asks_failed}
        </span>
        <span className="text-xs text-muted" data-testid="g1e-detail-progress-updated">
          {stale
            ? "Lost contact, retrying"
            : updatedSecondsAgo != null ? `Updated ${updatedSecondsAgo} s ago` : null}
        </span>
      </div>
      <div className="mt-2 flex items-center gap-3">
        <Progress value={pct} className="flex-1" aria-label="Asks done" />
        <span className="w-10 text-right text-xs text-muted">{pct}%</span>
      </div>
      {progress.job_run_url && (
        <a
          href={safeHref(progress.job_run_url) ?? undefined}
          target="_blank"
          rel="noopener noreferrer"
          className="mt-3 inline-block text-sm text-accent underline-offset-4 hover:underline"
          data-testid="g1e-detail-job-run"
        >
          Job run (opens new tab)
        </a>
      )}
    </Card>
  )
}
