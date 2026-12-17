/**
 * Run in progress (ux-spec Screen 4): five stages, the asks in one
 * unit, the time left once 10 are done, and the live list with answered and
 * graded ticks, never a verdict. A polite live region announces the stage, not
 * every count.
 */
import { Progress } from "@/components/ui/progress"
import {
  LEAVE_TEXT,
  RESULTS_AFTER_TEXT,
  WAITING_TEXT,
  askCounts,
  elapsedText,
  liveAskText,
  progressStages,
  timeLeftText,
} from "@/lib/genie-one-eval-progress"
import type { StageState } from "@/lib/genie-one-eval-progress"
import type { RunProgress, RunSummary } from "@/types"
import { Card } from "../shell/visual"

const STAGE_ICON: Readonly<Record<StageState, string>> = {
  done: "✓",
  current: "◐",
  waiting: "○",
  failed: "✕",
  stopped: "–",
  skipped: "–",
  unknown: "?",
}

const HEADING: Readonly<Record<string, string>> = {
  prepare: "Preparing",
  ask: "Asking Genie One",
  grade: "Checking answers",
  publish: "Writing the report",
}

/** Nothing has started: no phase under way and nothing asked. */
function isWaiting(p: RunProgress): boolean {
  return p.status === "queued" || (p.phase == null && p.asks_done === 0 && p.phases.every((ph) => ph.status === "pending"))
}

export function RunInProgress({ progress, run, now, stale, updatedSecondsAgo }: {
  progress: RunProgress
  run: Pick<RunSummary, "started_at" | "repeats">
  now: number
  /** True after the second failed poll in a row. */
  stale: boolean
  /** Seconds since the last successful poll. */
  updatedSecondsAgo: number | null
}) {
  const stages = progressStages(progress)
  const current = stages.find((s) => s.state === "current")
  const waiting = isWaiting(progress)
  const counts = askCounts(progress)
  const grading = progress.phase === "grade"
  const left = timeLeftText(progress, now)
  const elapsed = elapsedText(run.started_at, now)
  const pct = counts.total ? Math.round((counts.done / counts.total) * 100) : 0
  const recent = progress.recent ?? []

  return (
    <Card className="p-5" data-testid="g1e-progress" data-state={waiting ? "waiting" : progress.phase ?? "unknown"}>
      <p className="sr-only" aria-live="polite" data-testid="g1e-progress-live">
        {waiting ? WAITING_TEXT : current ? `Stage: ${current.label}` : "Running"}
      </p>
      <ol className="flex flex-wrap items-start gap-x-2 gap-y-3" aria-label="Run stages">
        {stages.map((s, i) => (
          <li key={s.key} className="flex items-start gap-2" data-testid={`g1e-stage-${s.key}`} data-state={s.state}>
            {i > 0 && <span className="mt-2.5 h-px w-6 bg-[var(--border-color)]" aria-hidden />}
            <span className="flex flex-col">
              <span className={s.state === "current" ? "font-semibold text-primary" : "text-secondary"}>
                <span aria-hidden>{STAGE_ICON[s.state]} </span>{s.label}
                <span className="sr-only"> ({s.state})</span>
              </span>
              {s.note && <span className="text-muted" data-testid={`g1e-stage-${s.key}-note`}>{s.note}</span>}
            </span>
          </li>
        ))}
      </ol>

      {waiting ? (
        <p className="mt-4 text-secondary" data-testid="g1e-progress-waiting">{WAITING_TEXT}</p>
      ) : (
        <div className="mt-4 space-y-2">
          <div className="flex flex-wrap items-baseline justify-between gap-2">
            <p className="font-medium text-primary" data-testid="g1e-progress-heading">{HEADING[progress.phase ?? ""] ?? "Running"}</p>
            {elapsed && <span className="text-muted" data-testid="g1e-progress-elapsed">{elapsed}</span>}
          </div>
          {grading ? (
            <p className="text-primary" data-testid="g1e-progress-grading">
              Checking {progress.questions_total ?? "the"} questions · {progress.graded} graded{left ? ` · ${left}` : ""}
            </p>
          ) : (
            <>
              <div className="flex items-center gap-3">
                <Progress value={pct} className="flex-1" aria-label="Asks done" />
                <span className="text-primary" data-testid="g1e-progress-asks">
                  {counts.total != null ? `${counts.done} of ${counts.total} asks` : `${counts.done} asks`}
                </span>
                {left && <span className="text-muted" data-testid="g1e-progress-left">{left}</span>}
              </div>
              <p className="text-secondary" data-testid="g1e-progress-counts">
                ✓ {counts.answered} answered · ✕ {counts.failed} failed
              </p>
            </>
          )}
          {recent.length > 0 && (
            <div>
              <p className="text-muted">Live, as answers come in</p>
              <ul className="mt-1 divide-y divide-[var(--border-color)]" data-testid="g1e-progress-recent">
                {recent.map((a) => {
                  const row = liveAskText(a, run.repeats)
                  return (
                    <li key={`${a.question_id}|${a.repeat}`} className="flex items-baseline justify-between gap-3 py-1" data-testid="g1e-progress-ask" data-status={a.status} data-graded={a.graded || undefined}>
                      <span className="min-w-0 truncate text-primary"><span aria-hidden>{row.icon} </span>{a.question}</span>
                      <span className="shrink-0 text-muted">{row.text}</span>
                    </li>
                  )
                })}
              </ul>
            </div>
          )}
        </div>
      )}

      <div className="mt-4 space-y-1 text-muted">
        <p data-testid="g1e-progress-leave">{LEAVE_TEXT}</p>
        <div className="flex flex-wrap items-baseline justify-between gap-2">
          <span>{RESULTS_AFTER_TEXT}</span>
          <span className="flex items-baseline gap-3">
            {/* CV1 F: the run's one primary "Job run" link is the page header's; this card doesn't repeat it. */}
            <span data-testid="g1e-progress-updated">
              {stale ? "Lost contact, retrying" : updatedSecondsAgo != null ? `Updated ${updatedSecondsAgo} s ago` : null}
            </span>
          </span>
        </div>
      </div>
    </Card>
  )
}
