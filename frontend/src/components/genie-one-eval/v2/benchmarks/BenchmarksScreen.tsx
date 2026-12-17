/**
 * The Benchmarks screen (the UI path's home for the core asset), a client of the existing routes:
 * the list (GET /benchmarks): each benchmark's source, its latest version's questions by origin, the version and when
 * it was saved; each opens its view, and a CSV goes into a benchmark here.
 * Benchmarks is the one place. It opens as Cards, with a List toggle remembered per
 * person (the shared toggle, v2/shell/view-toggle). New benchmark offers three ways: generate from a scope (the
 * primary, straight into the wizard), write in Chat (the Write in Chat tab) and upload a CSV. A scope is only the input
 * of the first way: what it held shows on its benchmark's card as its source line, and a scope saved but not generated
 * yet is a card of its own, with Continue or, during generation, See progress (GET /scopes, joined here; no new field).
 * A benchmark's view is its own module (`BenchmarkView.tsx`), loaded lazily at its boundary, so this module
 * imports only what the list draws.
 * Loading, empty and error states use the shared components and visual tokens.
 * P1-13 (PERF-1's pattern): the first paint is the list alone (GET /benchmarks?runs=false);
 * each card shows its own loading line until the list's runs answer (GET /benchmarks), and a failed runs read is one
 * line above the cards with its own retry. GET /scopes waits for the first paint too. While the SQL warehouse starts,
 * the first read explains the wait and automatically checks again.
 */
import { lazy, Suspense, useState } from "react"
import { Button } from "@/components/ui/button"
import { Skeleton } from "@/components/ui/skeleton"
import { listBenchmarks } from "@/lib/api"
import { stopTextOf } from "@/lib/genie-one-eval-progress"
import { cn } from "@/lib/utils"
import type { Benchmark, ScopeSummary } from "@/types"
import { RelativeTime } from "../../RelativeTime"
import { built, useLoad } from "../results/useLoad"
import { Card, CardGrid, DataTable, PageHead, StatusPill } from "../shell/visual"
import { TYPE } from "../shell/visual-tokens"
import { useRememberedView } from "../shell/view-toggle"
import { ViewToggle } from "../shell/ViewToggle"
import {
  BENCHMARKS_TITLE, BENCHMARKS_VIEW_LIST, CARD_RUNS_FAILED_TEXT, CARD_RUNS_LOADING_LABEL, CONTINUE_TEXT, DRAFTS_LOAD_ERROR_TEXT,
  DRAFTS_PENDING_TEXT,
  DRAFT_SOURCE_TEXT, GENERATE_FROM_SCOPE_TEXT, NEW_BENCHMARK_TEXT, NO_BENCHMARKS_TEXT, NOT_GENERATED_TEXT, NOT_RECORDED_TEXT,
  RUNS_BANNER_FAILED_TEXT, UPLOAD_CSV_TEXT, WAREHOUSE_STARTING_DETAIL_TEXT, WAREHOUSE_STARTING_TEXT, WRITE_IN_CHAT_TEXT,
  fixesWaitingCellText, originCountsText, versionsText,
} from "./benchmarks-view"
import { useWarehouseWait } from "./warehouse-wait"
import { BenchmarkTitle, OriginPill } from "./benchmark-card-parts"
import { BenchmarksLoadError as LoadError } from "./BenchmarksLoadError"
import { ScopeHolds } from "../../scope/ScopeHolds"
import { NO_RUN_TEXT, STATUS_DISPLAY, reachText, runResultParts, scopeName, scopeStatus, statusDetail } from "../../scope/scopes-list-view"
import { TrendSparkline } from "../results/Trend"
import { draftsOf, scopeOfBenchmark, useScopeSources } from "./scope-sources"
import { ScopeCovers } from "./ScopeCovers"
import { resumeStepOf, type WizardStep } from "../new-scope/wizard-steps"

const RUN_TEXT = "Run"
const NO_RESULT_TEXT = "No result yet"

// The CSV panel opens only on Upload a CSV, so its module (and Chat's report and words) loads then.
const CsvImport = lazy(() => import("./CsvImport").then((m) => ({ default: m.CsvImport })))

export interface BenchmarksScreenProps {
  onForbidden: () => void
  /** A plain entry can still resolve to remembered Chat. Keep the list usable meanwhile. */
  deferEnrichment?: boolean
  /**
   * A benchmark's page; lane B6: a generated one's too. Walk 3 L3-50: Run opens it at its latest version, where Run
   * benchmark is (BH-1 phase 1: every benchmark's page is its one home, a generated one's included).
   */
  onOpenBenchmark: (benchmarkId: string, version?: number) => void
  /** New benchmark's ways in: the Write in Chat tab, and the generate wizard (from a scope); a CSV goes in here. */
  onOpenChat?: () => void
  onNewScope?: () => void
  /**
   * Continue on a benchmark not generated yet: the wizard, on the scope it was saved as; UI-2b: at the step it
   * resumes at (resumeStepOf, from what the scope holds).
   */
  onContinueDraft?: (scopeId: string, step: WizardStep) => void
  /** The page's heading: Home's is "Genie One Eval" (the heading names the page). */
  title?: string
}

/** The list: one card (or row) per benchmark, newest first, as GET /benchmarks (the one reader) returns it: BH-1's Home. */
export function BenchmarksScreen({ onForbidden, onOpenBenchmark, onOpenChat, onNewScope, onContinueDraft, title = BENCHMARKS_TITLE, deferEnrichment }: BenchmarksScreenProps) {
  // A round is one read of the list and then its runs; a CSV saved starts a new one.
  const [round, setRound] = useState(0)
  const [load, retryFirst] = useLoad(`benchmarks:${round}`, () => built(listBenchmarks("first_paint")), onForbidden)
  const starting = useWarehouseWait(load, retryFirst)
  const painted = load.status === "ready"
  const enrich = painted && !deferEnrichment
  const [runsLoad, retryRuns] = useLoad(enrich ? `benchmarks-runs:${round}` : null, () => built(listBenchmarks("runs")), onForbidden)
  const [scopesLoad, retryScopes] = useScopeSources(enrich ? "benchmarks-scopes" : null)
  const [view, chooseView] = useRememberedView(BENCHMARKS_VIEW_LIST)
  // A CSV goes into a benchmark here, through B2's draft route (CsvImport).
  const [importing, setImporting] = useState(false)
  if (starting) return <WarehouseStarting title={title} />
  if (load.status === "loading") {
    return (
      <div className="space-y-4" data-testid="g1e-benchmarks" data-state="loading" aria-busy="true">
        <PageHead title={title} />
        <Skeleton className="h-48 w-full" />
      </div>
    )
  }
  if (load.status !== "ready" || !Array.isArray(load.data)) {
    return <LoadError error={load.status === "error" ? load.error : null} onRetry={retryFirst} />
  }
  const retry = () => setRound((n) => n + 1)
  // The cards' runs: the full list once it answers (the same benchmarks, their runs filled in); until then the first.
  const withRuns = runsLoad.status === "ready" && Array.isArray(runsLoad.data) ? runsLoad.data : null
  const runs: RunsState = withRuns != null || runsLoad.status === "not_built" ? "ready" : runsLoad.status === "error" ? "failed" : "loading"
  const list = withRuns ?? load.data
  const scopeRows = scopesLoad.status === "ready" ? scopesLoad.data : []
  const drafts = draftsOf(scopeRows, list)
  // SU-1 (home): while the scopes read is on, the scopes not generated yet hold their place, one placeholder, so the
  // list doesn't gain cards a few seconds after its benchmarks.
  const draftsPending = painted && scopesLoad.status === "loading"
  const any = list.length > 0 || drafts.length > 0
  // Every benchmark opens here.
  const open = (b: Benchmark) => onOpenBenchmark(b.benchmark_id)
  // Walk 3 L3-50: Run goes where the benchmark already runs (its page's Run benchmark), never a second start.
  const runIn = (b: Benchmark): (() => void) | null => {
    if (b.latest_version == null) return null
    const v = b.latest_version
    return () => onOpenBenchmark(b.benchmark_id, v)
  }
  const cont = onContinueDraft
  const rowProps = { open, runIn, runs }
  return (
    <div className="space-y-4" data-testid="g1e-benchmarks" data-state={any ? "ready" : "empty"} data-view={any ? view : undefined}>
      <PageHead title={title} actions={any && !importing ? (
        // New benchmark offers three ways: generate from a scope (the primary), write in Chat, or upload a CSV.
        <div className="flex flex-wrap items-center gap-2" role="group" aria-label={NEW_BENCHMARK_TEXT} data-testid="g1e-benchmarks-new">
          <span className={cn("text-secondary", TYPE.small)}>{NEW_BENCHMARK_TEXT}:</span>
          <Button size="sm" onClick={onNewScope} disabled={onNewScope == null} data-testid="g1e-benchmarks-new-generate">{GENERATE_FROM_SCOPE_TEXT}</Button>
          {/* UI-2: one feature, two ways in: this opens the Write in Chat tab. */}
          <Button size="sm" variant="secondary" onClick={onOpenChat} disabled={onOpenChat == null} data-testid="g1e-benchmarks-new-chat">{WRITE_IN_CHAT_TEXT}</Button>
          <Button size="sm" variant="secondary" onClick={() => setImporting(true)} data-testid="g1e-benchmarks-upload-csv">
            {UPLOAD_CSV_TEXT}
          </Button>
        </div>
      ) : null} />
      {importing && (
        <Suspense fallback={<Skeleton className="h-32 w-full" data-testid="g1e-benchmarks-csv-loading" />}>
          <CsvImport benchmarks={list} onClose={() => setImporting(false)}
            onSaved={(id) => { setImporting(false); retry(); onOpenBenchmark(id) }} />
        </Suspense>
      )}
      {runs === "failed" && list.length > 0 && (
        <Card className="flex flex-wrap items-center gap-3" role="alert" data-testid="g1e-benchmarks-runs-error">
          <p className="text-secondary">{RUNS_BANNER_FAILED_TEXT}</p>
          <Button variant="secondary" size="sm" onClick={retryRuns}>Try again</Button>
        </Card>
      )}
      {scopesLoad.status === "error" && (
        <p className={cn("flex flex-wrap items-center gap-2 text-secondary", TYPE.small)} data-testid="g1e-benchmarks-drafts-error">
          {DRAFTS_LOAD_ERROR_TEXT}
          <Button variant="link" size="sm" className="h-auto px-0" onClick={retryScopes} data-testid="g1e-benchmarks-drafts-retry">Try again</Button>
        </p>
      )}
      {!any ? (
        <Card className="space-y-3 text-secondary" data-testid="g1e-benchmarks-empty">
          <p>{NO_BENCHMARKS_TEXT}</p>
          <div className="flex flex-wrap gap-2">
            <Button size="sm" onClick={onNewScope} disabled={onNewScope == null} data-testid="g1e-benchmarks-empty-scope">{GENERATE_FROM_SCOPE_TEXT}</Button>
            <Button size="sm" variant="secondary" onClick={onOpenChat} disabled={onOpenChat == null} data-testid="g1e-benchmarks-empty-chat">{WRITE_IN_CHAT_TEXT}</Button>
            <Button size="sm" variant="secondary" onClick={() => setImporting(true)} data-testid="g1e-benchmarks-empty-csv">{UPLOAD_CSV_TEXT}</Button>
          </div>
        </Card>
      ) : (
        <>
          <div className="flex justify-end" data-testid="g1e-benchmarks-toolbar">
            <ViewToggle view={view} onChoose={chooseView} testIdPrefix="g1e-benchmarks" />
          </div>
          {view === "cards" ? (
            <CardGrid list aria-label={BENCHMARKS_TITLE} data-testid="g1e-benchmarks-cards">
              {list.map((b) => <BenchmarkCard key={b.benchmark_id} benchmark={b} scope={scopeOfBenchmark(scopeRows, b)} {...rowProps} />)}
              {drafts.map((row) => <DraftCard key={row.scope_id} row={row} onContinue={cont} />)}
              {draftsPending && <DraftsPending />}
            </CardGrid>
          ) : (
            <DataTable aria-label={BENCHMARKS_TITLE}>
              <thead>
                <tr>
                  <th scope="col" className="text-left">Benchmark</th>
                  <th scope="col" className="text-left">Source</th>
                  <th scope="col" className="text-left">Questions</th>
                  <th scope="col" className="text-right">Latest version</th>
                  <th scope="col" className="text-left">Saved</th>
                  <th scope="col" className="text-left">Result</th>
                  <th scope="col" className="text-left">Fixes</th>
                  <th scope="col"><span className="sr-only">Run</span></th>
                </tr>
              </thead>
              <tbody>
                {list.map((b) => <BenchmarkRow key={b.benchmark_id} benchmark={b} scope={scopeOfBenchmark(scopeRows, b)} {...rowProps} />)}
                {drafts.map((row) => <DraftRow key={row.scope_id} row={row} onContinue={cont} />)}
                {draftsPending && (
                  <tr data-testid="g1e-benchmarks-drafts-pending" role="status" aria-busy="true">
                    <td colSpan={8} className={cn("text-secondary", TYPE.small)}>{DRAFTS_PENDING_TEXT}</td>
                  </tr>
                )}
              </tbody>
            </DataTable>
          )}
        </>
      )}
    </div>
  )
}

/** The cards' runs: still loading, failed to load, or in (PERF-1's RunsState). */
type RunsState = "loading" | "failed" | "ready"

interface RowProps {
  benchmark: Benchmark
  scope: ScopeSummary | null
  open: (b: Benchmark) => void
  runIn: (b: Benchmark) => (() => void) | null
  runs: RunsState
}

/** The first read while the SQL warehouse starts: its own state, read again until it runs (useWarehouseWait). */
function WarehouseStarting({ title }: { title: string }) {
  return (
    <div className="space-y-4" data-testid="g1e-benchmarks" data-state="warehouse-starting" aria-busy="true">
      <PageHead title={title} />
      <Card className="space-y-1" role="status" data-testid="g1e-benchmarks-warehouse-starting">
        <p className="font-medium text-primary">{WAREHOUSE_STARTING_TEXT}</p>
        <p className={cn("text-secondary", TYPE.small)}>{WAREHOUSE_STARTING_DETAIL_TEXT}</p>
      </Card>
    </div>
  )
}

/** A card's result while its runs load, or when they couldn't be (the list itself is already shown). */
function RunsPending({ runs }: { runs: Exclude<RunsState, "ready"> }) {
  if (runs === "failed") {
    return <p className={cn("text-secondary", TYPE.small)} data-testid="g1e-benchmarks-result" data-state="runs_failed">{CARD_RUNS_FAILED_TEXT}</p>
  }
  return (
    <div className="space-y-2" role="status" aria-busy="true" aria-label={CARD_RUNS_LOADING_LABEL}
      data-testid="g1e-benchmarks-result" data-state="loading">
      <Skeleton className="h-4 w-24" />
      <Skeleton className="h-7 w-40" />
    </div>
  )
}

function RunButton({ benchmark: b, runIn }: Pick<RowProps, "benchmark" | "runIn">) {
  const run = runIn(b)
  return (
    <Button size="sm" variant="secondary" onClick={run ?? undefined} disabled={run == null}
      aria-label={`Run ${b.name}`} data-testid="g1e-benchmarks-run">
      {RUN_TEXT}
    </Button>
  )
}

/** SU-1 (a): the title wraps at word boundaries (benchmark-card-parts). */
function NameButton({ benchmark: b, open }: Pick<RowProps, "benchmark" | "open">) {
  return <BenchmarkTitle name={b.name} onOpen={() => open(b)} />
}

/** BH-1 phase 1: where its questions came from, as Home labels it. SU-1 (a): a card's pill truncates, its title is the full text; the list's wraps. */
function Origin({ benchmark: b, wrap = false }: { benchmark: Benchmark; wrap?: boolean }) {
  return <OriginPill benchmark={b} wrap={wrap} />
}

/** A benchmark as a card, the Scopes cards' language: name and source on top, the result large, the facts below. */
function BenchmarkCard({ benchmark: b, scope, open, runIn, runs }: RowProps) {
  return (
    <li data-testid="g1e-benchmarks-row" data-source={b.source} data-benchmark-id={b.benchmark_id}>
      <Card className="flex h-full flex-col gap-2" data-testid="g1e-benchmark-card">
        <div className="min-w-0">
          <NameButton benchmark={b} open={open} />
          <div className={cn("break-words text-muted", TYPE.small)}>{b.owner}</div>
        </div>
        {/* UI-2: its source line; a generated one's says what its scope held. */}
        <div className="space-y-1.5" data-testid="g1e-benchmarks-origin">
          <Origin benchmark={b} />
          {scope && <ScopeCovers row={scope} testId="g1e-benchmarks-covers" />}
        </div>
        {runs === "ready" ? <LatestResult benchmark={b} large /> : <RunsPending runs={runs} />}
        <p className={cn("text-secondary", TYPE.small)} data-testid="g1e-benchmarks-origins">{originCountsText(b.origin_counts)}</p>
        <div className={cn("mt-auto flex flex-wrap items-end justify-between gap-2 text-muted", TYPE.small)}>
          <div className="space-y-0.5">
            <p>Latest version <span className="tabular-nums text-primary" data-testid="g1e-benchmarks-version">{versionsText(b.latest_version)}</span>
              {" · "}saved <span data-testid="g1e-benchmarks-saved">{b.saved_at ? <RelativeTime iso={b.saved_at} /> : NOT_RECORDED_TEXT}</span></p>
            {(b.latest_run?.fixes_waiting ?? 0) > 0 && <p className="text-secondary" data-testid="g1e-benchmarks-fixes">{fixesWaitingCellText(b.latest_run?.fixes_waiting)}</p>}
          </div>
          <RunButton benchmark={b} runIn={runIn} />
        </div>
      </Card>
    </li>
  )
}

function BenchmarkRow({ benchmark: b, scope, open, runIn, runs }: RowProps) {
  return (
    <tr data-testid="g1e-benchmarks-row" data-source={b.source} data-benchmark-id={b.benchmark_id}>
      {/* Lane Q18: at 600 wide the name and owner keep a readable column; an email breaks at its @ or dots. */}
      <th scope="row" className="min-w-[11rem] text-left font-normal">
        <NameButton benchmark={b} open={open} />
        <div className={cn("break-words text-muted", TYPE.small)}>{b.owner}</div>
      </th>
      <td data-testid="g1e-benchmarks-origin" className="min-w-[8rem] space-y-1">
        <Origin benchmark={b} wrap />
        {scope && <ScopeCovers row={scope} testId="g1e-benchmarks-covers" />}
      </td>
      <td className="text-secondary" data-testid="g1e-benchmarks-origins">{originCountsText(b.origin_counts)}</td>
      <td className="text-right tabular-nums" data-testid="g1e-benchmarks-version">{versionsText(b.latest_version)}</td>
      <td className="text-secondary" data-testid="g1e-benchmarks-saved">
        {b.saved_at ? <RelativeTime iso={b.saved_at} /> : NOT_RECORDED_TEXT}
      </td>
      <td>{runs === "ready" ? <LatestResult benchmark={b} /> : <RunsPending runs={runs} />}</td>
      {/* P1-13: until the runs answer, the fixes they count wait too. */}
      <td className="text-secondary" data-testid="g1e-benchmarks-fixes">{runs === "ready" ? fixesWaitingCellText(b.latest_run?.fixes_waiting) : "…"}</td>
      <td className="text-right"><RunButton benchmark={b} runIn={runIn} /></td>
    </tr>
  )
}

interface DraftProps {
  row: ScopeSummary
  onContinue?: (scopeId: string, step: WizardStep) => void
}

/** Cards and List resume the same draft. During generation keep known assets, not a second status or a fallback. */
function draftParts({ row, onContinue }: DraftProps) {
  const generating = scopeStatus(row) === "generating"
  const step = resumeStepOf(row)
  const label = generating ? "See progress" : CONTINUE_TEXT
  const status = generating
    ? <StatusPill {...STATUS_DISPLAY.generating} word={statusDetail(row)} data-testid="g1e-benchmarks-draft-state" />
    : <StatusPill tone="neutral" icon="○" word={NOT_GENERATED_TEXT} data-testid="g1e-benchmarks-draft-state" />
  const coverage = generating
    ? row.asset_counts != null && <ScopeHolds row={row} testId="g1e-benchmarks-covers-holds" />
    : <ScopeCovers row={row} testId="g1e-benchmarks-covers" />
  const action = (
    <Button size="sm" variant="secondary" onClick={onContinue ? () => onContinue(row.scope_id, step) : undefined}
      disabled={onContinue == null} aria-label={`${label}${generating ? " for" : ""} ${scopeName(row)}`}
      data-testid="g1e-benchmarks-continue" data-step={step}>
      {label}
    </Button>
  )
  return { generating, status, coverage, action }
}

/** SU-1 (home): the placeholder card while the scopes not generated yet are read (DRAFTS_PENDING_TEXT). */
function DraftsPending() {
  return (
    <li data-testid="g1e-benchmarks-drafts-pending" role="status" aria-busy="true">
      <Card className="space-y-2">
        <p className={cn("text-secondary", TYPE.small)}>{DRAFTS_PENDING_TEXT}</p>
        <Skeleton className="h-4 w-24" />
        <Skeleton className="h-7 w-40" />
      </Card>
    </li>
  )
}

function DraftCard(props: DraftProps) {
  const { row } = props
  const { generating, status, coverage, action } = draftParts(props)
  const reach = reachText(row)
  return (
    <li data-testid="g1e-benchmarks-draft" data-scope-id={row.scope_id}>
      <Card className="flex h-full flex-col gap-2" data-testid="g1e-benchmark-card" data-state={generating ? "generating" : "not-generated"}>
        <div className={cn("flex items-start justify-between gap-2", generating && "flex-wrap")}>
          <p className="min-w-0 wrap-anywhere font-medium text-primary" data-testid="g1e-benchmarks-draft-name">{scopeName(row)}</p>
          {status}
        </div>
        <div className="space-y-1.5" data-testid="g1e-benchmarks-origin">
          <p className={cn("text-secondary", TYPE.small)}>{DRAFT_SOURCE_TEXT} <RelativeTime iso={row.created_at} /></p>
          {reach && <p className={cn("wrap-anywhere text-muted", TYPE.small)}>{reach}</p>}
          {coverage}
        </div>
        <div className="mt-auto flex justify-end">{action}</div>
      </Card>
    </li>
  )
}

function DraftRow(props: DraftProps) {
  const { row } = props
  const { generating, status, coverage, action } = draftParts(props)
  return (
    <tr data-testid="g1e-benchmarks-draft" data-scope-id={row.scope_id}>
      <th scope="row" className="min-w-[11rem] text-left font-normal">
        <span className="wrap-anywhere font-medium text-primary" data-testid="g1e-benchmarks-draft-name">{scopeName(row)}</span>
      </th>
      <td data-testid="g1e-benchmarks-origin" className="min-w-[8rem] space-y-1">
        {status}
        {coverage}
      </td>
      <td className="text-secondary">{!generating && NOT_RECORDED_TEXT}</td>
      <td className="text-right tabular-nums">{!generating && versionsText(null)}</td>
      <td className="text-secondary"><RelativeTime iso={row.created_at} /></td>
      <td className={cn("text-secondary", TYPE.small)}>{!generating && NO_RUN_TEXT}</td>
      <td className="text-secondary">{!generating && NOT_RECORDED_TEXT}</td>
      <td className="text-right">{action}</td>
    </tr>
  )
}

/** Walk 3 L3-50: the latest version's newest run's headline, in the Scopes list's parts (runResultParts). */
function LatestResult({ benchmark, large = false }: { benchmark: Benchmark; large?: boolean }) {
  const run = benchmark.latest_run
  const parts = runResultParts(run)
  const leftOut = run?.headline ? Math.max(0, run.headline.total - run.headline.evaluable) : 0
  const earlier = benchmark.earlier_run
  if (run == null && earlier != null) {
    // Walk 3 L3-56: only the latest version hasn't run; when an earlier one last did is said, never "No run yet".
    return (
      <p className={cn("text-secondary", TYPE.small)} data-testid="g1e-benchmarks-result">
        {`This version hasn't run; v${earlier.version} last ran `}<RelativeTime iso={earlier.started_at} />
      </p>
    )
  }
  if (parts == null) {
    // a stopped run says why in the run page's words, through its one
    // function (stopTextOf); the list reads no counts, so the words name none.
    const stop = run ? stopTextOf({ status: run.status, error: run.error ?? null, asks_done: null, asks_total: null, graded: null }, null) : null
    return (
      <p className={cn("text-secondary", TYPE.small)} data-testid="g1e-benchmarks-result">
        {stop ? stop.title : run ? NO_RESULT_TEXT : NO_RUN_TEXT}
      </p>
    )
  }
  const tone = parts.changeTone === "up" ? "text-success-foreground" : parts.changeTone === "down" ? "text-danger-foreground" : "text-secondary"
  return (
    <div className="space-y-0.5" data-testid="g1e-benchmarks-result">
      <p className="flex flex-wrap items-baseline gap-x-2">
        <span className={cn("tabular-nums text-primary", large ? TYPE.figure2 : "font-medium")}>{parts.percent}</span>
        <span className={cn("text-secondary tabular-nums", TYPE.small)}>{parts.ofText}</span>
        {/* BH-1 phase 1 (the human's honesty signals): what the figure left out, beside it. */}
        {leftOut > 0 && <span className={cn("text-secondary tabular-nums", TYPE.small)} data-testid="g1e-benchmarks-not-evaluable">{`${leftOut} not evaluable`}</span>}
      </p>
      {parts.changeText && <p className={cn("tabular-nums", tone, TYPE.small)}>{parts.changeText}</p>}
      {/* BH-1 phase 1: its trend, the series its Overview plots (Benchmark.trend). */}
      <TrendSparkline values={(benchmark.trend ?? []).map((p) => p.value)} />
      {/* Lane Q27k: an authored benchmark's result is over every version; walk 3 L3-56 still says its latest hasn't run. */}
      {earlier != null && (
        <p className={cn("text-muted", TYPE.small)} data-testid="g1e-benchmarks-latest-not-run">
          {`This version hasn't run; v${earlier.version} last ran `}<RelativeTime iso={earlier.started_at} />
        </p>
      )}
    </div>
  )
}
