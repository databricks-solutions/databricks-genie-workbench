/**
 * New scope, step 5 (ux-spec Screen 2, "Run"): the scope, its assets, its questions (held out),
 * repeats, who Genie One answers as, the run's time, and Finish without running. Run benchmark is the primary
 * It starts the run on the latest version and opens it; the Benchmark stays a step away.
 */
import { Button } from "@/components/ui/button"
import { Skeleton } from "@/components/ui/skeleton"
import { getGenieOneEvalScope, listGenieOneEvalScopeBenchmarks } from "@/lib/api"
import { errorMessage } from "@/lib/genie-one-eval"
import { SCOPES_NOT_BUILT_TEXT, estimatedCostText, estimatedMinutesOf, runTimeText } from "@/lib/genie-one-eval-scope"
import { reviewCountsMatch, type ReviewSections } from "@/lib/genie-one-eval-review"
import { cn } from "@/lib/utils"
import type { GenieOneEvalAccess } from "@/hooks/useGenieOneEvalAccess"
import { ScopesDeadEnd } from "../../scope/ScopesDeadEnd"
import { newestFirst } from "../benchmark/benchmark-view"
import { useLoad } from "../results/useLoad"
import { RunBenchmarkButton } from "../scope-page/run-benchmark"
import { repeatsOf, useRunBenchmark, useScopeRuns, useVersionEstimate } from "../scope-page/useRunBenchmark"
import { Card } from "../shell/visual"
import { TYPE } from "../shell/visual-tokens"
import { answersAsText, runSummaryText } from "./run-step-view"

export const NOTHING_GENERATED_TEXT = "Nothing generated yet. Go back to Plan and generate."
/** the scope and its benchmark are already saved, so this only leaves the wizard. */
export const FINISH_WITHOUT_RUNNING_TEXT = "Finish without running"
export const RESULTS_WHERE_TEXT = "Find results in Benchmarks."
export const NO_RUN_TIME_TEXT = "Run time not yet available."

export interface RunStepProps {
  access: GenieOneEvalAccess
  scopeId: string
  reviewed?: ReviewSections | null
  onForbidden: () => void
  onOpenBenchmark: (version?: number) => void
  /** A started run opens, as from Home; so does a run of the scope already going. */
  onOpenRun: (runId: string) => void
  onOpenSetup: () => void
  /** Finish without running: the scope and its benchmark are already saved, so this leaves the wizard. */
  onSaveWithoutRunning: () => void
  /** Nothing generated yet: the way on is the Plan, where Generate is. */
  onOpenPlan: () => void
  onOpenPersonas: () => void
  /** A 501's way on: back to Benchmarks. */
  onBackToBenchmarks: () => void
}

export function RunStep({ access, scopeId, reviewed, onForbidden, onOpenBenchmark, onOpenRun, onOpenSetup, onSaveWithoutRunning, onOpenPlan, onOpenPersonas, onBackToBenchmarks }: RunStepProps) {
  const [load, retry] = useLoad(`run-step:${scopeId}`, () => listGenieOneEvalScopeBenchmarks(scopeId), onForbidden)
  const versions = load.status === "ready" && Array.isArray(load.data) && load.data.every((v) =>
    v?.scope_id === scopeId && Number.isSafeInteger(v.benchmark_version) && v.benchmark_version > 0 &&
    Number.isSafeInteger(v.scope_version) && v.scope_version > 0 && typeof v.dataset_ref === "string" && v.dataset_ref.trim() !== "")
    ? newestFirst(load.data) : null
  const latest = versions?.[0]
  const changed = reviewed && latest && (reviewed.benchmarkVersion !== latest.benchmark_version ||
    !Number.isSafeInteger(latest.item_count) || !reviewCountsMatch(reviewed, latest.item_count) || reviewed.ready < 1)
  // The scope as the benchmark was generated from it, and the estimate for its plan. Either one unread leaves its
  // parts out; neither blocks the step.
  const [scopeLoad] = useLoad(
    latest == null || changed ? null : `run-step-scope:${scopeId}:${latest.scope_version}`,
    () => getGenieOneEvalScope(scopeId, latest!.scope_version),
    onForbidden,
  )
  const { estimate, readingPlan } = useVersionEstimate(scopeId, changed ? null : latest ?? null, onForbidden)
  const [runsLoad, retryRuns] = useScopeRuns(scopeId, onForbidden)
  const run = useRunBenchmark({
    access,
    version: changed ? null : latest ?? null,
    runs: runsLoad.status === "ready" ? runsLoad.data : null,
    repeats: repeatsOf(estimate),
    readingPlan,
    onOpenRun,
    onForbidden,
    onRunsChanged: retryRuns,
  })
  if (load.status === "loading") return <Skeleton className="h-32 w-full" data-testid="g1e-run-step-loading" />
  if (load.status === "not_built") {
    return <Card><ScopesDeadEnd text={SCOPES_NOT_BUILT_TEXT} onBackToBenchmarks={onBackToBenchmarks} testId="g1e-run-step-not-built" /></Card>
  }
  if (load.status === "error" || !versions || (latest && versions[1]?.benchmark_version === latest.benchmark_version)) {
    return (
      <Card className="flex flex-wrap items-center gap-3" data-testid="g1e-run-step-error">
        <p role="alert" className="text-primary">Couldn't load the benchmark. {load.status === "error" ? errorMessage(load.error, "") : "The version couldn’t be confirmed."}</p>
        <Button variant="secondary" size="sm" onClick={retry}>Try again</Button>
      </Card>
    )
  }
  const scope = scopeLoad.status === "ready" && scopeLoad.data?.scope_id === scopeId && scopeLoad.data.version === latest?.scope_version ? scopeLoad.data : null
  const time = runTimeText(estimatedMinutesOf(estimate))
  // The estimate combines generation and rubric calls. It is not the price of this run.
  const price = estimate?.estimated_cost
  const finish = <Button variant="link" className="h-auto px-0" disabled={run.starting} onClick={onSaveWithoutRunning} data-testid="g1e-run-step-save-without-running">{FINISH_WITHOUT_RUNNING_TEXT}</Button>
  const open = latest && <Button variant="secondary" disabled={run.starting} onClick={() => onOpenBenchmark(latest.benchmark_version)} data-testid="g1e-run-step-open">Open the benchmark</Button>
  if (changed) {
    return (
      <Card className="space-y-3">
        <p role="alert" data-testid="g1e-run-step-changed">
          {reviewed.benchmarkVersion !== latest.benchmark_version
            ? `You reviewed v${reviewed.benchmarkVersion}. The latest version is v${latest.benchmark_version}. Check its questions before running.`
            : `We couldn’t confirm the question counts for v${latest.benchmark_version}. Go back to Review before running.`}
        </p>
        <div className="flex flex-wrap justify-between gap-3">{finish}{open}</div>
      </Card>
    )
  }
  return (
    <Card className="min-w-0 space-y-4 wrap-anywhere" data-testid="g1e-run-step">
      {latest == null ? (
        <>
          <div className="flex flex-wrap items-center gap-3" data-testid="g1e-run-step-nothing-state">
            <p className="text-secondary" data-testid="g1e-run-step-nothing">{NOTHING_GENERATED_TEXT}</p>
            <Button size="sm" onClick={onOpenPlan} data-testid="g1e-run-step-plan">Open the plan</Button>
          </div>
          {finish}
        </>
      ) : (
        <>
          <div className="space-y-2">
            <p className={cn("text-secondary", TYPE.small)} data-testid="g1e-run-step-version">Benchmark v{latest.benchmark_version}, from scope version {latest.scope_version}</p>
            <p className="font-semibold tabular-nums text-primary" data-testid="g1e-run-step-summary">{runSummaryText(latest, scope, estimate)}</p>
            <p className="tabular-nums text-secondary" data-testid="g1e-run-step-eligibility">
              {reviewed ? `At review: ${reviewed.ready} ready · ${reviewed.needsApproval} waiting${reviewed.rejected ? ` · ${reviewed.rejected} rejected` : ""}. `
                : "This is the total in the version. Ready count unavailable. "}
              New runs skip waiting and rejected questions.
            </p>
            <p className={cn("text-secondary", TYPE.small)}>
              <span data-testid="g1e-run-step-time">
                {readingPlan ? "Checking run time and repeats…" : `${time ?? NO_RUN_TIME_TEXT} ${RESULTS_WHERE_TEXT}`}
                {!readingPlan && repeatsOf(estimate) == null && " Default repeats apply."}
              </span>{" "}
              {!readingPlan && <span data-testid="g1e-run-step-price">
                Run cost unavailable.
                {price?.amount != null && Number.isFinite(price.amount) && price.amount >= 0 &&
                  ` Whole plan: ${estimatedCostText(price)}${price.unit ? "" : " (unit unavailable)"}.`}
              </span>}
            </p>
          </div>
          {runsLoad.status === "error" && (
            <div role="alert" className="flex flex-wrap items-center gap-2">
              Couldn’t check for a run in progress.
              <Button variant="secondary" size="sm" onClick={retryRuns}>Check again</Button>
            </div>
          )}
          <RunBenchmarkButton run={run} onOpenRun={onOpenRun} onOpenSetup={onOpenSetup} testId="g1e-run-step-run"
            confirm={{ finish, open, personas: answersAsText(scope), onOpenPersonas }} />
        </>
      )}
    </Card>
  )
}
