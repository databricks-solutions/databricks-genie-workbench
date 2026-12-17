/**
 * A scope's Overview and Runs tabs (ux-spec Screens 3 and 12; frames 03-overview and 12-runs): the question
 * set page's Overview and Runs over the scope's runs (GET /runs?scope_id, api 1.73, every benchmark version), and Run
 * benchmark in the header on the latest version. With no run, or none finished, each tab says so and offers the run.
 * Its Fixes and Map tabs (a2) over the same runs: every finished run's fixes (the Fixes list's
 * scope mode, frame 10-fixes), and the scope's estate map from its newest finished run that has one.
 */
import { Suspense, lazy, useEffect, useMemo, useState, type ComponentProps, type ReactNode } from "react"
import { Button } from "@/components/ui/button"
import { Skeleton } from "@/components/ui/skeleton"
import { getGenieOneEvalScope, listGenieOneEvalScopeBenchmarks } from "@/lib/api"
import { errorMessage, isUpstream } from "@/lib/genie-one-eval"
import { estimatedMinutesOf, noRunStartedText, runTimeText } from "@/lib/genie-one-eval-scope"
import { answeredAsText, latestFullRunOf, shownRunOf, trendRuns } from "@/lib/genie-one-eval-v2"
import type { SetGroup } from "@/lib/genie-one-eval-v2"
import type { GenieOneEvalAccess } from "@/hooks/useGenieOneEvalAccess"
import { useRunProgress } from "@/hooks/useRunProgress"
import type { BenchmarkVersionInfo, RunSummary, Scope } from "@/types"
import { UpstreamError } from "../../UpstreamError"
import { newestFirst } from "../benchmark/benchmark-view"
import { scopeFixRuns } from "@/lib/genie-one-eval-fixes"
import { FixesForScope } from "../fixes/FixesForScope"
import { useLoad } from "../results/useLoad"
import { useRunResults } from "../results/useRunResults"
import { RunsTab } from "../set/RunsTab"
import { useBaselineChange } from "../set/useBaselineChange"
import { SetOverview, type SetPageProps } from "../set/SetPage"
import { Card, Columns, PageHead } from "../shell/visual"
import { RunBenchmarkButton } from "./run-benchmark"
import { canStartBenchmark, repeatsOf, useRunBenchmark, useScopeRuns, useVersionEstimate } from "./useRunBenchmark"

export const NO_RESULTS_TITLE = "No results yet"
export const NO_RUN_FINISHED_TEXT = "No run of this scope has finished yet."
export const SCOPE_RUNS_ERROR_TEXT = "Couldn't load this scope's runs."

export type ScopeResultsTab = "overview" | "runs" | "fixes" | "map"

const TITLE: Readonly<Record<Exclude<ScopeResultsTab, "overview">, string>> = { runs: "Runs", fixes: "Fixes", map: "Map" }

// the estate map's chunk loads only when its tab opens.
const ScopeEstateMapView = lazy(() => import("../pathmap/EstateMapView").then((m) => ({ default: m.ScopeEstateMapView })))

export interface ScopeResultsProps {
  access: GenieOneEvalAccess
  scopeId: string
  /** The scope's name, null until read. */
  scopeName: string | null
  tab: ScopeResultsTab
  /** The page head's heading level: 2 when a benchmark's page above it already has the h1 (walk: one h1 per screen). */
  headingLevel?: 1 | 2
  /** Opens a run; with a filter, on its Questions; with a tab, on that tab. */
  onOpenRun: SetPageProps["onOpenRun"]
  onForbidden: () => void
  onOpenSetup: () => void
  /** Walk 3: the scope's review, where the questions waiting for approval are approved. */
  onOpenReview?: (version: number) => void
  /** Section 9 (Task 6A.5): reports the exact displayed run for the current version on Overview, else null. */
  onShownRun?: (run: RunSummary | null) => void
}

const plural = (n: number, one: string) => `${n} ${one}${n === 1 ? "" : "s"}`

/**
 * Frame 03-overview's subtitle: "2 domains · 41 assets · benchmark v3 (60 questions)", from the scope version the
 * benchmark was generated from; a count unread is left out, and so is a domain count of none (a scope of assets).
 */
function scopeLineText(scope: Scope | null, latest: BenchmarkVersionInfo): string {
  const domains = Array.isArray(scope?.definition?.domains) ? scope.definition.domains.length : 0
  const assets = Array.isArray(scope?.resolution?.assets) ? scope.resolution.assets.length : null
  return [
    ...(domains > 0 ? [plural(domains, "domain")] : []),
    ...(assets == null ? [] : [plural(assets, "asset")]),
    `benchmark v${latest.benchmark_version} (${plural(latest.item_count, "question")})`,
  ].join(" · ")
}

/**
 * Frame 03-overview's "Genie One answered as g1e-finance-eval": the latest run's identity by its display name (api
 * 1.75), else its category words; nothing when no run says. Never the application ID.
 */
function answeredAsPart(runs: readonly RunSummary[]): ReactNode {
  const run = shownRunOf(runs) ?? latestFullRunOf(runs)
  // Walk 3: the one helper's words, as the run header and the retest dialog say it.
  const words = run == null ? null : answeredAsText(run.eval_identity, run.eval_principal_name)
  return words == null ? null : ` · ${words}`
}

export function ScopeResults({ access, scopeId, scopeName, tab, onOpenRun, onForbidden, onOpenSetup, onOpenReview, onShownRun, headingLevel }: ScopeResultsProps) {
  const [runsLoad, retryRuns] = useScopeRuns(scopeId, onForbidden)
  const [versionsLoad, retryVersions] = useLoad(`benchmarks:${scopeId}`, () => listGenieOneEvalScopeBenchmarks(scopeId), onForbidden)
  const latest = versionsLoad.status === "ready" && Array.isArray(versionsLoad.data)
    ? newestFirst(versionsLoad.data).find((v) => v.scope_id === scopeId) ?? null : null
  // The scope as the latest benchmark was generated from it, for the subtitle's counts; unread leaves them out.
  const [scopeLoad] = useLoad(
    latest == null ? null : `scope-results-scope:${scopeId}:${latest.scope_version}`,
    () => getGenieOneEvalScope(scopeId, latest!.scope_version),
    onForbidden,
  )
  const scope = scopeLoad.status === "ready" && scopeLoad.data?.scope_id === scopeId ? scopeLoad.data : null
  // The Run step's estimate: the plan's repeats, and the run's time for the empty state.
  const { estimate, readingPlan } = useVersionEstimate(scopeId, latest)
  const repeats = repeatsOf(estimate)
  const time = runTimeText(estimatedMinutesOf(estimate))
  const runs: RunSummary[] = runsLoad.status === "ready" && Array.isArray(runsLoad.data) ? runsLoad.data : []
  // Runs and scope fixes span versions. Only the saved version can supply the Overview's score and asking group.
  const currentRuns = latest == null ? [] : runs.filter((r) => r.scope_id === scopeId && r.benchmark_version === latest.benchmark_version)
  const shown = tab === "overview" && versionsLoad.status === "ready" && latest != null ? shownRunOf(currentRuns) : null
  useEffect(() => {
    onShownRun?.(shown)
  }, [shown, onShownRun])
  const hasResult = shown != null
  const openRun = (runId: string) => onOpenRun(runId)
  const run = useRunBenchmark({ access, version: latest, runs: runsLoad.status === "ready" && Array.isArray(runsLoad.data) ? runs : null,
    repeats, readingPlan, onOpenRun: openRun, onForbidden, onRunsChanged: retryRuns, pickerKey: `${tab}:${hasResult}:${latest?.benchmark_version}` })
  // Overview has its running band; on Runs a terminal transition must invalidate the same snapshot.
  useRunProgress(run.going?.run_id ?? "", tab === "runs" && run.going != null, retryRuns)
  const button = (testId: string, variant?: "secondary") => (
    <RunBenchmarkButton run={run} onOpenRun={openRun} onOpenSetup={onOpenSetup} variant={variant} testId={testId} />
  )

  const subtitle = tab === "overview" && latest != null ? <>{scopeLineText(scope, latest)}{answeredAsPart(currentRuns)}</> : undefined
  const action = hasResult ? (
    <details className="min-w-0">
      <summary className="cursor-pointer font-medium text-accent">Run again</summary>
      <div className="mt-2">{button("g1e-scope-run", "secondary")}</div>
    </details>
  ) : button("g1e-scope-run")
  const head = headingLevel === 2 && tab === "overview" ? (
    <div className="flex flex-wrap items-start justify-between gap-2">
      <p className="wrap-anywhere text-secondary" data-testid="g1e-scope-line">{subtitle}</p>
      {action}
    </div>
  ) : (
    <PageHead
      title={tab === "overview" ? scopeName ?? "Overview" : TITLE[tab]}
      titleTestId="g1e-scope-title"
      subtitle={subtitle}
      subtitleTestId="g1e-scope-line"
      headingLevel={headingLevel}
      actions={action}
    />
  )
  if (runsLoad.status === "loading") {
    return (
      <div className="space-y-4" data-testid="g1e-scope-results" data-state="loading">
        {head}
        <p className="text-secondary" role="status">Loading benchmark runs…</p>
        <div aria-busy="true"><Columns><Skeleton className="h-36 w-full" /><Skeleton className="h-36 w-full" /></Columns></div>
      </div>
    )
  }
  const waiting = tab === "overview" && versionsLoad.status === "loading"
  const versionFallback = waiting ? (
    <>
      <p className="text-secondary" role="status">Checking the current benchmark version…</p>
      <div aria-busy="true"><Columns><Skeleton className="h-36 w-full" /><Skeleton className="h-36 w-full" /></Columns></div>
    </>
  ) : versionsLoad.status !== "ready" || !Array.isArray(versionsLoad.data) ? (
    <Card className="flex flex-wrap items-center gap-2 text-secondary" data-testid="g1e-versions-unavailable">
      Couldn't check the current benchmark version.
      <Button variant="secondary" size="sm" onClick={retryVersions}>Try again</Button>
    </Card>
  ) : null
  if (runsLoad.status === "error") {
    return (
      <div className="space-y-4" data-testid="g1e-scope-results" data-state="error">
        {head}
        {isUpstream(runsLoad.error)
          ? <UpstreamError detail={SCOPE_RUNS_ERROR_TEXT} onRetry={retryRuns} testId="g1e-scope-runs-upstream" />
          : (
            <Card className="flex flex-wrap items-center gap-3 p-5" data-testid="g1e-scope-runs-error">
              <p className="text-secondary">{SCOPE_RUNS_ERROR_TEXT} {errorMessage(runsLoad.error, "")}</p>
              <Button variant="secondary" size="sm" onClick={retryRuns}>Try again</Button>
            </Card>
          )}
      </div>
    )
  }
  const group: SetGroup = { key: `scope:${scopeId}`, name: scopeName ?? "this scope", current: null, versions: [], runs }
  const text = runs.length === 0 ? noRunStartedText(group.name)
    : tab === "overview" && shownRunOf(runs) != null ? "No finished run for this version." : NO_RUN_FINISHED_TEXT
  const empty = <NoResults text={time == null ? text : `${text} ${time}`}>{headingLevel !== 2 && button("g1e-scope-no-results-run", "secondary")}</NoResults>
  const finished = scopeFixRuns(runs)
  return (
    <div className="space-y-4" data-testid="g1e-scope-results" data-state={waiting ? "loading" : "ready"}>
      {head}
      {(tab === "fixes" || tab === "map") && finished.length === 0
        ? empty
        : tab === "fixes"
        ? <>
            <p className="text-secondary">Suggested changes across benchmark runs</p>
            <FixesForScope scopeRuns={finished} onOpenQuestions={(runId, filter) => onOpenRun(runId, filter ? { filter } : undefined)} onRunsChanged={retryRuns} onForbidden={onForbidden} />
          </>
        : tab === "map"
        ? <Suspense fallback={<Skeleton className="h-72 w-full" />}><ScopeEstateMapView scopeId={scopeId} runs={finished} onOpenQuestions={(runId, filter) => onOpenRun(runId, { filter })} /></Suspense>
        : (
          <ScoreTabs
            tab={tab}
            versionFallback={versionFallback}
            group={group}
            currentRuns={currentRuns}
            currentVersion={latest?.benchmark_version}
            onOpenRun={onOpenRun}
            onForbidden={onForbidden}
            onRun={run.start}
            canRun={canStartBenchmark(run)}
            onRunEnded={retryRuns}
            empty={empty}
            starting={run.starting}
            onOpenReview={onOpenReview && latest ? () => onOpenReview(latest.benchmark_version) : undefined}
          />
        )}
    </div>
  )
}

/** A reload unmounts this generation. Switching tabs keeps the reads and pending baseline write, not the comparison UI. */
function ScoreTabs({ tab, versionFallback, ...overview }: ComponentProps<typeof SetOverview> & {
  tab: "overview" | "runs"; versionFallback: ReactNode
}) {
  const { group, currentRuns, onForbidden, onRunEnded, onOpenRun, empty } = overview
  const eligible = tab === "overview" && !versionFallback
  const [opened, setOpened] = useState(eligible)
  if (!opened && eligible) setOpened(true)
  const shown = shownRunOf(currentRuns)
  const history = useMemo(() => tab === "runs" ? group.runs : trendRuns(currentRuns, shown), [tab, group.runs, currentRuns, shown])
  const results = useRunResults(opened ? shown : null, onForbidden, history)
  const baseline = useBaselineChange(onRunEnded, onForbidden)
  if (tab === "runs") {
    return <RunsTab group={group} onOpenRun={onOpenRun} onForbidden={onForbidden} onBaselineSet={onRunEnded}
      history={results.history} baselineChange={baseline} empty={empty} versionHeading="Benchmark" />
  }
  return (
    <>
      {baseline.runId && <p role="status" className="text-secondary">Setting the baseline…</p>}
      {baseline.error && <p role="alert" className="text-danger-foreground">{baseline.error}</p>}
      {versionFallback ?? <SetOverview {...overview} results={results} />}
    </>
  )
}

/** Why there's no result yet, and the run to start: secondary, the header's Run benchmark being the primary. */
function NoResults({ text, children }: { text: string; children: ReactNode }) {
  return (
    <Card className="flex flex-col items-center gap-3 p-5 text-center" data-testid="g1e-scope-no-results">
      <div>
        <h2 className="font-semibold text-primary" data-testid="g1e-scope-no-results-title">{NO_RESULTS_TITLE}</h2>
        <p className="text-secondary">{text}</p>
      </div>
      {children}
    </Card>
  )
}
