/**
 * A run's Summary tab (ux-spec Screen 5): the set Overview's
 * blocks pinned to one run, with its questions and persona results. Loaded lazily
 * by the run screen once the run has finished.
 */
import { Button } from "@/components/ui/button"
import { NO_RESULTS_PUBLISHED_TEXT } from "@/lib/genie-one-eval"
import { NO_HEADLINE_TEXT } from "@/lib/genie-one-eval-headline-text"
import { isRetest, retestText, runLabel } from "@/lib/genie-one-eval-v2"
import type { EvalTab } from "@/lib/navigation"
import type { RunDetail, RunSummary as RunSummaryData } from "@/types"
import type { GrantLinks, QuestionFilter } from "../../QuestionTable"
import { RunResults } from "../results/RunResults"
import { useBaselineRun, usePersonaMatrix } from "../results/useRunResults"
import { TermText } from "../shell/Term"
import { RetestSummary } from "./RetestSummary"
import { PersonaMatrixCard } from "./PersonaMatrix"
import { runHasPersonas } from "./persona-matrix-view"
import { Card } from "../shell/visual"
import { MlflowIssuesNotice } from "./MlflowIssuesNotice"

interface RunSummaryProps extends GrantLinks {
  detail: RunDetail
  onForbidden: () => void
  onOpenQuestions: (filter: QuestionFilter) => void
  onOpenTab: (tab: EvalTab) => void
  /** Opens a run; with a tab, on it (a retest's fix opens on the before run's Fixes). */
  onOpenRun?: (runId: string, open?: { tab?: "recommendations"; recommendationIds?: readonly string[] }) => void
}

export function RunSummary({ detail, onForbidden, onOpenQuestions, onOpenTab, onOpenRun }: RunSummaryProps) {
  const { run } = detail
  const h = run.headline ?? null
  const baseline = useBaselineRun(isRetest(run) ? null : run, [], onForbidden, detail.baseline_run)
  // the matrix shows only for a run that asked as personas; a base-only run reads none.
  const personas = !isRetest(run) && runHasPersonas(run.personas)
  const [matrix, retryMatrix] = usePersonaMatrix(personas ? run.run_id : null, onForbidden)

  if (isRetest(run)) {
    // Walk 3: a retest's Summary is what it found: the run before its fixes, each fix's verdict, its questions.
    return (
      <div className="space-y-4" data-testid="g1e-summary">
        <p className="text-secondary" data-testid="g1e-summary-retest">
          {run.retest_of?.length ? retestText(run.retest_of.length) : "Retest"}: this checks selected questions, not the full benchmark.
        </p>
        <RetestSummary detail={detail} onForbidden={onForbidden} onOpenRun={onOpenRun} onOpenTab={onOpenTab} onOpenQuestions={onOpenQuestions} />
      </div>
    )
  }
  if (h == null && run.benchmark_version == null) {
    // Prepare writes the run's questions before it clears history and asks, so a run that stopped there has
    // question rows with nothing asked. It published results only when a question has a repeat or a check.
    const published = run.status === "failed"
      ? detail.questions.some((question) => question.repeats.length > 0 || question.checks.length > 0)
      : detail.questions.length > 0
    return (
      <Card className="flex flex-wrap items-center gap-3 p-5" data-testid="g1e-summary-none">
        <p className="text-secondary">
          {run.status === "failed"
            ? published ? "This run failed, so it has no headline. The question results it published are under Questions." : NO_RESULTS_PUBLISHED_TEXT
            : NO_HEADLINE_TEXT}
        </p>
        {published && (
          <Button variant="secondary" size="sm" onClick={() => onOpenTab("questions")} data-testid="g1e-summary-open-questions">Open Questions</Button>
        )}
      </Card>
    )
  }

  const base = baseline.status === "ready" ? baseline.data : null
  return (
    <div className="space-y-3" data-testid="g1e-summary">
      <MlflowIssuesNotice issues={detail.mlflow_issues} />
      <ComparedWith run={run} baseline={base} onOpenRun={onOpenRun} />
      <RunResults run={run} questions={detail.questions} baseline={base} onForbidden={onForbidden}
        onOpenQuestions={onOpenQuestions} onOpenAnswers={() => onOpenTab("questions")} onOpenFixes={() => onOpenTab("recommendations")} />
      {personas && <PersonaMatrixCard load={matrix} onRetry={retryMatrix} />}
    </div>
  )
}

function ComparedWith({ run, baseline, onOpenRun }: { run: RunSummaryData; baseline: Pick<RunSummaryData, "started_at"> | null; onOpenRun?: (runId: string) => void }) {
  const b = run.baseline
  if (b == null) return null
  if (b.run_id === run.run_id) return <p className="text-secondary" data-testid="g1e-compared-with">This run is the baseline.</p>
  const label = baseline != null ? runLabel(baseline.started_at).replace(/^Run/, "run") : "the baseline run"
  const how = b.chosen_by === "person" && b.set_by ? `set by ${b.set_by}` : "the set's first run"
  return (
    <p className="text-secondary" data-testid="g1e-compared-with">
      Compared with:{" "}
      {onOpenRun ? (
        <button type="button" className="text-accent underline-offset-4 hover:underline" onClick={() => onOpenRun(b.run_id)} data-testid="g1e-compared-with-open">{label}</button>
      ) : label}
      {" "}<TermText>{`(baseline, ${how})`}</TermText>
    </p>
  )
}
