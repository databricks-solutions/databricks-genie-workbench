/**
 * A scope's Run benchmark: POST /runs with a benchmark version's `dataset_ref` as
 * `question_set_ref` (api 1.15), through Home's and the set page's start (`useStartRun`), then the run opens. New
 * scope's Run step, the Benchmark and the scope page's Overview and Runs share it (`RunBenchmarkButton`). While a run
 * of the scope is going the action reads as running; a refusal shows its reason in words.
 */
import { getGenieOneEvalScopeEstimate, listGenieOneEvalRuns } from "@/lib/api"
import { confirmationLost, isTerminalStatus, isUpstream } from "@/lib/genie-one-eval"
import { anotherRunGoing } from "@/lib/genie-one-eval-progress"
import type { GenieOneEvalAccess } from "@/hooks/useGenieOneEvalAccess"
import type { BenchmarkVersionInfo, CostEstimate, RunSummary } from "@/types"
import { useAskingGroup } from "../../useAskingGroup"
import { RUNS_LIMIT, runBlockedText, startErrorText, useStartRun } from "../home/useSets"
import { built, useLoad } from "../results/useLoad"
import type { Load } from "../results/useLoad"

const NO_FORBIDDEN = () => {}

/** The scope runs' read: never not_built, since GET /runs is always built (`built`). */
export type ScopeRunsLoad = Exclude<Load<RunSummary[]>, { status: "not_built" }>

/** Unknown rows cannot establish that no run is active, even after an uncertain start. */
function readableRuns(runs: readonly RunSummary[] | null, scopeId?: string): runs is readonly RunSummary[] {
  return Array.isArray(runs) && runs.every((row) =>
    typeof row?.run_id === "string" && row.run_id.trim() !== "" &&
    (scopeId == null || row.scope_id === scopeId) &&
    (row.status === "queued" || row.status === "running" || isTerminalStatus(row.status)))
}

/** The scope's runs (api 1.73 `scope_id`), newest first, over every benchmark version. */
export function useScopeRuns(scopeId: string, onForbidden: () => void): [ScopeRunsLoad, () => void] {
  const [load, retry] = useLoad(`scope-runs:${scopeId}`, () => built(listGenieOneEvalRuns(RUNS_LIMIT, undefined, scopeId)), onForbidden)
  if (load.status === "ready" && !readableRuns(load.data, scopeId)) {
    return [{ status: "error", error: new Error("Couldn’t confirm this scope’s runs.") }, retry]
  }
  // The pre-walk review 3.13: `built` never answers not_built, so the type says so and no screen keeps a dead branch
  return [load as ScopeRunsLoad, retry]
}

/** Estimate and launch must describe the same saved plan. With no estimate the server supplies its default repeats. */
export function useVersionEstimate(scopeId: string, version: BenchmarkVersionInfo | null, onForbidden = NO_FORBIDDEN) {
  const planVersion = version?.plan_version ?? null
  const enabled = version?.scope_id === scopeId && planVersion != null && Number.isSafeInteger(planVersion) && planVersion > 0
  const [load] = useLoad(
    enabled ? `run-step-estimate:${scopeId}:${version.scope_version}:${planVersion}` : null,
    () => getGenieOneEvalScopeEstimate(scopeId, planVersion!),
    onForbidden,
  )
  const estimate = enabled && load.status === "ready" && load.data?.scope_id === scopeId &&
    load.data.scope_version === version.scope_version && load.data.plan_version === planVersion ? load.data : null
  return { estimate, readingPlan: enabled && load.status === "loading" }
}

/** The repeats an estimate's plan asks for; undefined (the server's default) when unread. */
export function repeatsOf(estimate: CostEstimate | null): number | undefined {
  const repeats = estimate?.repeats
  return typeof repeats === "number" && Number.isSafeInteger(repeats) && repeats >= 1 ? repeats : undefined
}

/** What a press runs: a benchmark version's dataset (a generated version, or ADR-112's authored one). */
export type RunnableVersion = Pick<BenchmarkVersionInfo, "dataset_ref">

export interface RunBenchmark {
  /** The version a press runs; null when there's nothing to run. */
  version: RunnableVersion | null
  /** The scope's run going now, if any: the action reads as running. */
  going: RunSummary | null
  /** Why setup stops a run, in words; null when it doesn't. */
  blocked: string | null
  starting: boolean
  /** X2 (pre-walk review 2): the runs aren't read yet, or the read failed, so whether one is going is unknown. */
  checking: boolean
  readingPlan: boolean
  /** A decision may affect every sibling, even after closing the panel that submitted it. */
  holdForReview?: boolean
  /** The last refusal, in words. */
  error: string | null
  /** L2b (step 2): the last refusal's error object, so a refusal's run block can show beside its words; null when none. */
  errorDetail?: unknown
  start: () => void
  /** All launch actions render and submit this same picker state. */
  group: ReturnType<typeof useAskingGroup>
}

/** Whether a press starts a run now. */
export const canStartBenchmark = (run: RunBenchmark) =>
  run.version != null && run.going == null && run.blocked == null && !run.starting && !run.checking
  && !run.readingPlan && !run.holdForReview && run.group.confirmed != null

export function useRunBenchmark({ access, version, runs, repeats, readingPlan = false, onOpenRun, onForbidden, onRunsChanged, pickerKey, holdForReview }: {
  access: GenieOneEvalAccess
  version: RunnableVersion | null
  /** The scope's runs, for whether one is going; null while they're read, or when the read failed (Run waits). */
  runs: readonly RunSummary[] | null
  repeats?: number
  readingPlan?: boolean
  /** A started run opens, as it does from Home and the set page. */
  onOpenRun: (runId: string) => void
  onForbidden: () => void
  /** A 502 may have left a failed run row: the scope's runs are read again. */
  onRunsChanged?: () => void
  /** The launch action can outlive a tab's asking-group picker. */
  pickerKey?: string
  holdForReview?: boolean
}): RunBenchmark {
  const { starting, startError, start } = useStartRun(access, onOpenRun, onForbidden, onRunsChanged)
  const group = useAskingGroup({ questionSetRef: version?.dataset_ref ?? null }, pickerKey)
  const known = readableRuns(runs)
  const going = known ? anotherRunGoing(runs) : null
  // A scope run is now known to be active, but we can't infer it was our POST. Keep explicit refusals.
  const reconciled = going != null && startError != null && confirmationLost(startError.error) && !isUpstream(startError.error)
  const run: RunBenchmark = {
    version,
    group,
    going,
    blocked: runBlockedText(access),
    starting,
    checking: !known,
    readingPlan,
    holdForReview,
    error: startError == null || reconciled ? null : startErrorText(startError),
    errorDetail: startError?.error ?? null,
    start: () => {
      if (version && group.confirmed && canStartBenchmark(run)) void start(version.dataset_ref, repeats, true, group.confirmed)
    },
  }
  return run
}
