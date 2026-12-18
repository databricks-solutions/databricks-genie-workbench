/**
 * BH-1 phase 1 (a BH-1 brief, approved by a): a benchmark's page is its one
 * home, whatever its questions came from. It reads the benchmark through the one reader (GET /benchmarks) and hosts the
 * screens that already did each job, so what moved here works as it did:
 * - Overview, Runs and Fixes: a generated benchmark's are its scope's results (ScopeResults); any other's are the set
 *   page's (SetPage) over the ref its latest version runs as.
 * - Questions: a generated benchmark's is the scope's Benchmark view, review and approval included (BenchmarkScreen);
 *   an authored one's its versions, questions and ground truth (BenchmarkView); an imported set's says it is the file.
 * - Coverage, only with a scope: the scope's map of its assets, what's covered and the gaps, with the way to the scope.
 * - Settings: repeats, the personas that ask it and the run cost limit (BenchmarkSettings).
 * Run benchmark stays where those screens draw it. Add questions offers Generate, Chat and a CSV.
 */
import { lazy, Suspense, useEffect, useImperativeHandle, useRef, useState, type KeyboardEvent, type Ref } from "react"
import { Button } from "@/components/ui/button"
import { Skeleton } from "@/components/ui/skeleton"
import type { GenieOneEvalAccess } from "@/hooks/useGenieOneEvalAccess"
import { listBenchmarkVersionItems, listBenchmarkVersions, listBenchmarks } from "@/lib/api"
import { BACK_TO_SCOPES_TEXT } from "@/lib/genie-one-eval-scope"
import { scopeBenchmarkId, type BenchmarkTab, type ScopeStep, type ScopeTab } from "@/lib/navigation"
import { cn } from "@/lib/utils"
import { groupOfRef, runBenchmarkVersion, runLabel, shownRunOf, type SetGroup } from "@/lib/genie-one-eval-v2"
import type { Benchmark, BenchmarkVersionEntry, QuestionSetInfo, RunSummary } from "@/types"
import { BenchmarkScreen } from "../benchmark/BenchmarkScreen"
import { BenchmarksLoadError } from "../benchmarks/BenchmarksLoadError"
import { BenchmarkView } from "../benchmarks/BenchmarkView"
import type { BenchmarkChatEntry } from "../../chat/benchmark-entry"
import { useWarehouseWait } from "../benchmarks/warehouse-wait"
import {
  COVERS_LOAD_ERROR_TEXT, EDIT_WHAT_IT_COVERS_TEXT, GENERATE_NEW_VERSION_TEXT, WHAT_IT_COVERS_TEXT, coverVersionText,
  WAREHOUSE_STARTING_DETAIL_TEXT, WAREHOUSE_STARTING_TEXT,
} from "../benchmarks/benchmarks-view"
import { draftsOf, scopeOfBenchmark, useScopeSources } from "../benchmarks/scope-sources"
import { ScopeCovers } from "../benchmarks/ScopeCovers"
import { resumeStepOf, type WizardStep } from "../new-scope/wizard-steps"
import type { WizardGuard } from "../new-scope/NewScopeWizard"
import { PENDING_DECISION_TEXT, useLeaveWarning } from "../new-scope/useLeaveWarning"
import { reachText } from "../../scope/scopes-list-view"
import { useSets } from "../home/useSets"
import { built, useLoad, type Load } from "../results/useLoad"
import { DisplayedReviewContext, type DisplayedReview } from "../results/displayed-review"
import { ScopeResults } from "../scope-page/ScopeResults"
import { SetPage, type SetPageProps } from "../set/SetPage"
import { currentSetRuns } from "../set/current-runs"
import { Card, PageHead } from "../shell/visual"
import { TYPE, tabClass } from "../shell/visual-tokens"
import { BenchmarkSettings } from "./BenchmarkSettings"
import type { AssistantReturn } from "./useRunAssistant"
import {
  ADD_QUESTIONS_TEXT, BENCHMARK_NOT_FOUND_TEXT, BENCHMARK_TAB_LABEL, GENERATE_TEXT, IMPORTED_QUESTIONS_TEXT,
  NO_VERSION_YET_TEXT, OPEN_SCOPE_TEXT, UPLOAD_CSV_TEXT, WRITE_IN_CHAT_TEXT, benchmarkOfRef, originText, tabsOf,
} from "./benchmark-page-view"

// The CSV panel loads only when Add questions' Upload a CSV opens it (lane B18's rule for the Benchmarks screen).
const CsvImport = lazy(() => import("../benchmarks/CsvImport").then((m) => ({ default: m.CsvImport })))
// Task 6A.5: RunAssistant loads lazily ONLY when opened on a finished shown run (zero probes on first paint).
const RunAssistant = lazy(() => import("./RunAssistant").then((m) => ({ default: m.RunAssistant })))

type OpenRun = SetPageProps["onOpenRun"]

export interface BenchmarkReviewReturn {
  key: string
  benchmarkId: string
  publicationId: string
  tab: BenchmarkTab
  runId: string
  scrollY: number
  ticket: AssistantReturn
}

export interface BenchmarkPageProps {
  leaveGuard?: Ref<WizardGuard>
  benchmarkLoad?: [Load<Benchmark[]>, () => void]
  access: GenieOneEvalAccess
  /** The benchmark's key (`?benchmark=`), or an old link's set ref (`?set=`) that names it. */
  benchmarkId?: string
  setRef?: string
  tab: BenchmarkTab
  /** The version Questions opens at (`&version=`), including generated and corrected questions. */
  version?: number
  onTabChange: (tab: BenchmarkTab) => void
  onOpenRun: OpenRun
  onOpenSetup: () => void
  onForbidden: () => void
  /** A scope's step: the Plan (Generate), the review, or the scope's own page. */
  onOpenScopeStep: (scopeId: string, step: ScopeStep, version?: number) => void
  /** Benchmarks, the one place, from a dead end here (a scope screen's "Back to Benchmarks"). */
  onBackToBenchmarks: () => void
  /**
   * An old scope link to a scope not generated yet names no benchmark: it goes to the wizard on that scope instead,
   * at the step it resumes at (resumeStepOf), replacing this entry in the history so Back never returns here.
   * Absent: the not-found state.
   */
  onOpenDraft?: (scopeId: string, step: WizardStep) => void
  /** Another benchmark's page (an old `?set=` link of one of its versions, a CSV saved into one). */
  onOpenBenchmark: (benchmarkId: string, version?: number) => void
  onNewScope?: () => void
  onOpenChat?: (entry?: BenchmarkChatEntry) => void
  /** The benchmark, once read, for the breadcrumb. */
  onLoaded?: (benchmark: Benchmark | null) => void
  /** The run its Overview shows (the set page's shown run), for the header's evaluation identity, as the set page had. */
  onShownRun?: (run: RunSummary | null) => void
  /** Run again from a run: the set page's launch panel opens on arrival, as it did. */
  launch?: boolean
  /** Section 9 (Task 6A.5): explicit independent Advisor enablement flag; defaults to false (zero dead buttons). */
  advisorEnabled?: boolean
  returningReview?: BenchmarkReviewReturn
  onReviewLink?: (value: BenchmarkReviewReturn | undefined) => void
}

export function BenchmarkPage(props: BenchmarkPageProps) {
  const { benchmarkId, setRef, onForbidden, onOpenBenchmark, onLoaded, onOpenDraft, onBackToBenchmarks } = props
  // The page needs each benchmark's identity, not its runs, so it reads the list's first paint: the header and
  // the tabs show when that answers, and no tab reads the list again (each takes this one's, see Page).
  const local = useLoad(props.benchmarkLoad ? null : "benchmarks", () => built(listBenchmarks("first_paint")), onForbidden)
  const [load, retry] = props.benchmarkLoad ?? local
  const [savedFrom, setSavedFrom] = useState<Benchmark | null>(null)
  const starting = useWarehouseWait(load, retry)
  const list = load.status === "ready" && Array.isArray(load.data) ? load.data : null
  const resolved = list == null ? undefined
    : benchmarkId != null ? (list.find((b) => b.benchmark_id === benchmarkId) ?? null)
      : setRef != null ? benchmarkOfRef(list, setRef) : null
  const redirect = resolved != null && "open" in resolved ? resolved.open : null
  const benchmark = resolved == null ? resolved : "shown" in resolved ? resolved.shown : "open" in resolved ? undefined : resolved
  // CSV returns the ID only. A stale list can still agree with stale versions, so require the saved benchmark to advance.
  const awaitingVersion = savedFrom != null && savedFrom.benchmark_id === benchmarkId
    && (benchmark?.latest_version == null || benchmark.latest_version <= (savedFrom.latest_version ?? 0))
  // A key the reader doesn't list may be a scope not generated yet (an old ?scope=…&step=overview link).
  const draftKey = !awaitingVersion && benchmark === null && benchmarkId != null && onOpenDraft != null ? `draft-of:${benchmarkId}` : null
  const [scopesLoad] = useScopeSources(draftKey)
  const draft = draftKey != null && scopesLoad.status === "ready"
    ? draftsOf(scopesLoad.data, list ?? []).find((r) => scopeBenchmarkId(r.scope_id) === benchmarkId) ?? null : null
  const draftPending = draftKey != null && scopesLoad.status === "loading"
  // An old ?set= link of a version opens that benchmark's own page.
  useEffect(() => { if (redirect) onOpenBenchmark(redirect) }, [redirect, onOpenBenchmark])
  // Where a draft resumes has one source, resumeStepOf, as Benchmarks' Continue.
  useEffect(() => { if (draft && onOpenDraft) onOpenDraft(draft.scope_id, resumeStepOf(draft)) }, [draft, onOpenDraft])
  useEffect(() => {
    if (awaitingVersion) onLoaded?.(null)
    else if (benchmark !== undefined) onLoaded?.(benchmark)
  }, [benchmark, awaitingVersion, onLoaded])
  // An old ?set= link shows its set at once, as it did, and becomes its benchmark's page once the reader names one.
  if (setRef != null && redirect == null && benchmark == null) return <SetOnly {...props} setRef={setRef} />
  if (load.status === "loading" || starting || redirect != null || draftPending || draft != null) {
    return (
      <div className="space-y-4" data-testid="g1e-benchmark-page" data-state={starting ? "warehouse-starting" : "loading"}>
        <div role="status" className="text-secondary">
          {starting ? <><p className="font-medium text-primary">{WAREHOUSE_STARTING_TEXT}</p>
            <p>{WAREHOUSE_STARTING_DETAIL_TEXT}</p></> : "Opening benchmark…"}
        </div>
        <div aria-busy="true" className="space-y-4">
          <Skeleton className="h-8 w-1/3" />
          <Skeleton className="h-48 w-full" />
        </div>
      </div>
    )
  }
  if (list == null) return <BenchmarksLoadError error={load.status === "error" ? load.error : null} onRetry={retry} />
  if (awaitingVersion) {
    return (
      <Card className="flex flex-wrap items-center gap-3 text-secondary" data-testid="g1e-version-refresh">
        <p role="status">Your CSV was saved. The new version isn't available yet.</p>
        <Button variant="secondary" size="sm" onClick={retry}>Reload benchmark</Button>
      </Card>
    )
  }
  if (benchmark == null) {
    return (
      <Card className="flex flex-wrap items-center gap-3 p-5 text-secondary" data-testid="g1e-benchmark-page-not-found">
        <p>{BENCHMARK_NOT_FOUND_TEXT}</p>
        <Button variant="link" className="h-auto px-0" onClick={onBackToBenchmarks} data-testid="g1e-benchmark-page-not-found-back">{BACK_TO_SCOPES_TEXT}</Button>
      </Card>
    )
  }
  const onSaved = (id: string) => {
    if (id === benchmark.benchmark_id) {
      props.onShownRun?.(null)
      setSavedFrom(benchmark)
      retry()
    }
    onOpenBenchmark(id)
  }
  return <Page {...props} benchmark={benchmark} benchmarks={list} onReload={retry} onSaved={onSaved} />
}

function Page({ benchmark: b, benchmarks, access, tab, version, onTabChange, onOpenRun, onOpenSetup, onForbidden, onOpenScopeStep, leaveGuard,
  onBackToBenchmarks, onSaved, onNewScope, onOpenChat, onShownRun, onReload, advisorEnabled = false, returningReview, onReviewLink }: BenchmarkPageProps & {
    benchmark: Benchmark; benchmarks: readonly Benchmark[]; onReload: () => void; onSaved: (id: string) => void
  }) {
  const tabs = tabsOf(b)
  const active: BenchmarkTab = tabs.includes(tab) ? tab : "overview"
  const [importing, setImporting] = useState(false)
  const [displayed, setDisplayed] = useState<DisplayedReview | null>(null)
  const [returning, setReturning] = useState(() => returningReview?.benchmarkId === b.benchmark_id && returningReview.tab === active
    ? returningReview : undefined)
  // The page has taken ownership. A later ordinary visit must not restore this ticket.
  useEffect(() => {
    if (returning && returning === returningReview) onReviewLink?.(undefined)
  }, [returning, returningReview, onReviewLink])
  const [assistantOpenKey, setAssistantOpenKey] = useState<string | null>(returning?.key ?? null)
  const [mountedKey, setMountedKey] = useState<string | null>(returning?.key ?? null)
  const assistantTrigger = useRef<HTMLButtonElement>(null)
  const finishedShownRun = displayed?.run
  const scopeId = b.scope_id
  const showReview = advisorEnabled && (active === "overview" || active === "fixes")
  // Imported files have one registry version, not a generated dataset version.
  const shownVersion = b.source === "imported" ? 1 : finishedShownRun && runBenchmarkVersion(finishedShownRun)
  const canAskAboutRun = showReview && finishedShownRun != null && (scopeId == null || finishedShownRun.scope_id === scopeId)
    && (b.source === "imported" ? finishedShownRun.question_set_ref === b.question_set_ref && !finishedShownRun.benchmark_id
      && finishedShownRun.benchmark_version == null : finishedShownRun.benchmark_id === b.benchmark_id)
    && shownVersion != null && (active !== "overview" || shownVersion === (version ?? b.latest_version))
  const currentAssistantKey = canAskAboutRun ? JSON.stringify([active, b.benchmark_id, shownVersion, finishedShownRun.run_id,
    finishedShownRun.eval_principal, displayed?.publicationId, displayed?.policyVersion]) : null
  const assistantOpen = canAskAboutRun && currentAssistantKey != null && assistantOpenKey === currentAssistantKey
  const resumeReview = returning && returning.key === currentAssistantKey ? returning : undefined
  if (mountedKey && (!showReview || (currentAssistantKey && currentAssistantKey !== mountedKey))) {
    setAssistantOpenKey(null)
    setMountedKey(null)
    setReturning(undefined)
  }
  useEffect(() => {
    if (!resumeReview) return
    const frame = requestAnimationFrame(() => window.scrollTo(0, resumeReview.scrollY))
    return () => cancelAnimationFrame(frame)
  }, [resumeReview])
  const [reviewLocked, setReviewLocked] = useState(false)
  const pending = active === "questions" && scopeId != null && reviewLocked
  const warning = pending ? `${PENDING_DECISION_TEXT} Leave anyway?` : null
  useLeaveWarning(warning)
  useImperativeHandle(leaveGuard, () => (leave) => {
    if (!warning || window.confirm(warning)) leave()
  }, [warning])
  const generate = scopeId != null ? () => onOpenScopeStep(scopeId, "plan") : onNewScope
  const addInChat = () => {
    if (b.source === "authored" && b.latest_version != null) {
      onOpenChat?.({ benchmarkId: b.benchmark_id, version: b.latest_version, name: b.name })
    } else onOpenChat?.()
  }
  return (
    <div className="g1e-review-host min-w-0" data-testid="g1e-benchmark-page" data-state="ready" data-source={b.source}>
      <div className="min-w-0 space-y-3">
      <PageHead title={b.name} subtitle={(
        <>
          <span data-testid="g1e-benchmark-page-origin">{originText(b)}</span>
          {active === "overview" && b.latest_version != null && <>
            {" · "}<button type="button" className="text-accent underline-offset-4 hover:underline"
              onClick={() => onTabChange("questions")} data-testid="g1e-review-benchmark">Review benchmark questions</button>
          </>}
        </>
      )} actions={(
        <div className="flex flex-wrap items-center gap-2">
          {canAskAboutRun && (
            <Button
              size="sm"
              variant="secondary"
              ref={assistantTrigger}
              onClick={() => {
                setMountedKey(currentAssistantKey)
                setAssistantOpenKey(currentAssistantKey)
              }}
              data-testid="g1e-benchmark-ask-about-run"
            >
              Ask about this run
            </Button>
          )}
          <details className="min-w-0">
            <summary className="cursor-pointer font-medium text-accent">{ADD_QUESTIONS_TEXT}</summary>
            <div className="mt-2 flex flex-wrap gap-2" role="group" aria-label={ADD_QUESTIONS_TEXT}>
              <Button size="sm" variant="secondary" onClick={generate} disabled={pending || generate == null} data-testid="g1e-benchmark-page-add-generate">{GENERATE_TEXT}</Button>
              <Button size="sm" variant="secondary" onClick={addInChat} disabled={pending || onOpenChat == null} data-testid="g1e-benchmark-page-add-chat">{WRITE_IN_CHAT_TEXT}</Button>
              <Button size="sm" variant="secondary" disabled={pending} onClick={() => setImporting(true)} data-testid="g1e-benchmark-page-add-csv">{UPLOAD_CSV_TEXT}</Button>
            </div>
          </details>
        </div>
      )} />
      {importing && (
        <fieldset className="min-w-0" disabled={pending}>
          <Suspense fallback={<Skeleton className="h-32 w-full" />}>
            <CsvImport benchmarks={benchmarks.filter((x) => x.source === "authored")} onClose={() => setImporting(false)}
              onSaved={(id) => { setImporting(false); onSaved(id) }} />
          </Suspense>
        </fieldset>
      )}
      <Tabs tabs={tabs} active={active} onSelect={onTabChange} locked={pending} />
      <DisplayedReviewContext value={showReview ? setDisplayed : null}>
      <div role="tabpanel" aria-labelledby={`g1e-benchmark-tab-${active}`} data-testid={`g1e-benchmark-panel-${active}`}>
        {scopeId != null ? (
          <ScopePanels key={JSON.stringify([b.benchmark_id, scopeId, b.latest_version, active === "runs" ? "overview" : active])}
            onReviewLock={setReviewLocked}
            onShownRun={onShownRun}
            tab={active} scopeId={scopeId} name={b.name} version={version} access={access} onOpenRun={onOpenRun} onOpenSetup={onOpenSetup}
            onForbidden={onForbidden} onOpenScopeStep={onOpenScopeStep} onBackToBenchmarks={onBackToBenchmarks} />
        ) : active === "questions" ? (
          b.source === "imported"
            ? <Card className="space-y-1 p-4 text-secondary" data-testid="g1e-benchmark-page-imported"><p>{IMPORTED_QUESTIONS_TEXT}</p><p className={cn("wrap-anywhere text-muted", TYPE.small)}>{b.question_set_ref}</p></Card>
            : <BenchmarkView access={access} benchmarkId={b.benchmark_id} version={version ?? b.latest_version ?? undefined} onForbidden={onForbidden} benchmarks={benchmarks}
                onOpenRun={(id) => onOpenRun(id)} onOpenSetup={onOpenSetup} onOpenChat={onOpenChat} headingLevel={2} />
        ) : active === "settings" ? (
          <BenchmarkSettings access={access} scopeId={null} onForbidden={onForbidden} />
        ) : b.question_set_ref == null ? (
          <Card className="p-4 text-secondary" data-testid="g1e-benchmark-page-no-version">{NO_VERSION_YET_TEXT}</Card>
        ) : (
          <SetPanels setRef={b.question_set_ref} benchmarkId={b.source === "authored" ? b.benchmark_id : undefined}
            benchmarkVersion={b.source === "authored" ? b.latest_version : null} benchmarkName={b.name} tab={active as ScopeTab} access={access} hosted
            onTabChange={(t) => onTabChange(t)} onOpenRun={onOpenRun} onForbidden={onForbidden} onOpenSetup={onOpenSetup}
            onShownRun={onShownRun} onReload={onReload} />
        )}
        {scopeId != null && (active === "overview" || active === "runs") && (
          <WhatItCovers key={scopeId} visible={active === "overview"} scopeId={scopeId} benchmarkVersion={b.latest_version} onOpenScopeStep={onOpenScopeStep} />
        )}
      </div>
      </DisplayedReviewContext>
      </div>
      {canAskAboutRun && displayed && mountedKey === currentAssistantKey && (
        <Suspense fallback={null}>
          <RunAssistant
            key={currentAssistantKey}
            open={assistantOpen}
            context={{
              runId: finishedShownRun.run_id,
              publicationId: displayed.publicationId,
              hasFixes: displayed.hasFixes,
              hasReviewItems: displayed.hasReviewItems,
              benchmarkId: b.benchmark_id,
              benchmarkName: b.name,
              benchmarkVersion: shownVersion,
              runLabel: runLabel(finishedShownRun.started_at),
              askingGroupName: finishedShownRun.eval_principal_name ?? null,
              isPartial: finishedShownRun.status === "partial" || displayed.isPartial,
              fixCoverageUnknown: !displayed.isPartial && displayed.hasFixes == null,
            }}
            initialReturn={resumeReview?.ticket}
            saveReturn={ticket => {
              if (currentAssistantKey) onReviewLink?.({ key: currentAssistantKey, benchmarkId: b.benchmark_id,
                publicationId: displayed.publicationId, tab: active, runId: finishedShownRun.run_id, scrollY: window.scrollY, ticket })
            }}
            returnFocusTo={assistantTrigger}
            onClose={() => { setAssistantOpenKey(null); setReturning(undefined) }}
            onOpenDestination={(dest) => {
              setAssistantOpenKey(null)
              if (dest.kind === "suggestion" && dest.recommendation_id) {
                onOpenRun(finishedShownRun.run_id, { tab: "recommendations", recommendationIds: [dest.recommendation_id] })
              } else if (dest.question_id) {
                onOpenRun(finishedShownRun.run_id, {
                  tab: "questions",
                  filter: {
                    label: dest.label,
                    questionIds: [dest.question_id],
                    openQuestion: true,
                    focusSection: dest.kind === "sources" ? "sources" : dest.kind === "ground_truth" ? "ground_truth" : "answer",
                    repeat: dest.repeat_num ?? undefined,
                    turn: dest.turn_num ?? undefined,
                  },
                })
              }
            }}
          />
        </Suspense>
      )}
    </div>
  )
}

/**
 * An old `?set=<ref>` link to a set the reader names no benchmark for (a set only its runs know, an evaluation dataset an
 * earlier version wrote, or a reader that couldn't answer): the set page, as it was, with its Overview, Runs and Fixes.
 */
function SetOnly({ setRef, tab, access, onTabChange, onOpenRun, onForbidden, onOpenSetup, onShownRun, launch }: BenchmarkPageProps & { setRef: string }) {
  const setTab: ScopeTab = tab === "runs" || tab === "fixes" ? tab : "overview"
  return (
    <div data-testid="g1e-benchmark-page" data-state="set">
      <SetPanels setRef={setRef} tab={setTab} access={access} onTabChange={(t) => onTabChange(t)} onOpenRun={onOpenRun}
        onForbidden={onForbidden} onOpenSetup={onOpenSetup} onShownRun={onShownRun} launch={launch} />
    </div>
  )
}

/**
 * What a generated benchmark covers, the scope it was generated from: the scope check's
 * word (Ready, Thin…) with its questions and held out, its assets, its version, and Generate a new version. Read from
 * GET /scopes (the benchmark's scope_id); nothing is added to the benchmark's own read.
 */
function WhatItCovers({ scopeId, benchmarkVersion, onOpenScopeStep, visible }: {
  scopeId: string
  benchmarkVersion: number | null
  onOpenScopeStep: (scopeId: string, step: ScopeStep) => void
  visible: boolean
}) {
  const [opened, setOpened] = useState(visible)
  if (visible && !opened) setOpened(true)
  const [load, retry] = useScopeSources(opened ? `covers:${scopeId}` : null)
  if (!visible) return null
  if (load.status === "loading") return <Skeleton className="mb-4 h-24 w-full" data-testid="g1e-benchmark-covers-loading" />
  if (load.status === "not_built") return null
  if (load.status === "error") {
    return (
      <Card className={cn("mb-4 flex flex-wrap items-center gap-2 text-secondary", TYPE.small)} data-testid="g1e-benchmark-covers-error">
        {COVERS_LOAD_ERROR_TEXT}
        <Button variant="link" size="sm" className="h-auto px-0" onClick={retry} data-testid="g1e-benchmark-covers-retry">Try again</Button>
      </Card>
    )
  }
  const row = scopeOfBenchmark(load.data, { scope_id: scopeId })
  if (row == null) return null
  return (
    <Card className="mt-4 space-y-3" data-testid="g1e-benchmark-covers" aria-labelledby="g1e-benchmark-covers-title">
      <div className="flex flex-wrap items-start justify-between gap-2">
        <h2 id="g1e-benchmark-covers-title" className={cn("text-primary", TYPE.h2)}>{WHAT_IT_COVERS_TEXT}</h2>
        <div className="flex flex-wrap gap-2">
          <Button size="sm" variant="secondary" onClick={() => onOpenScopeStep(scopeId, "scope")} data-testid="g1e-benchmark-covers-edit">{EDIT_WHAT_IT_COVERS_TEXT}</Button>
          <Button size="sm" variant="secondary" onClick={() => onOpenScopeStep(scopeId, "plan")} data-testid="g1e-benchmark-covers-generate">{GENERATE_NEW_VERSION_TEXT}</Button>
        </div>
      </div>
      {reachText(row) && <p className={cn("wrap-anywhere text-secondary", TYPE.small)} data-testid="g1e-benchmark-covers-reach">{reachText(row)}</p>}
      <ScopeCovers row={row} testId="g1e-benchmark-covers-scope" />
      <p className={cn("text-muted", TYPE.small)} data-testid="g1e-benchmark-covers-versions">
        {coverVersionText(row.version)}{benchmarkVersion != null && ` · benchmark version ${benchmarkVersion}`}
      </p>
    </Card>
  )
}

function ScopePanels({ tab, scopeId, name, version, access, onOpenRun, onOpenSetup, onForbidden, onOpenScopeStep, onBackToBenchmarks, onReviewLock, onShownRun }: {
  onReviewLock: (locked: boolean) => void
  onShownRun?: (run: RunSummary | null) => void
  tab: BenchmarkTab
  scopeId: string
  name: string
  version?: number
  access: GenieOneEvalAccess
  onOpenRun: OpenRun
  onOpenSetup: () => void
  onForbidden: () => void
  onOpenScopeStep: BenchmarkPageProps["onOpenScopeStep"]
  onBackToBenchmarks: () => void
}) {
  const review = (v: number) => onOpenScopeStep(scopeId, "review", v)
  if (tab === "questions") {
    return (
      <BenchmarkScreen key={scopeId} version={version} access={access} scopeId={scopeId} onForbidden={onForbidden} onOpenRun={(id) => onOpenRun(id)}
        onReviewLock={onReviewLock}
        onOpenSetup={onOpenSetup} onOpenPlan={() => onOpenScopeStep(scopeId, "plan")} onStartReview={review} onBackToBenchmarks={onBackToBenchmarks}
        onOpenFix={(id, recommendationIds) => onOpenRun(id, { tab: "recommendations", recommendationIds })} headingLevel={2} />
    )
  }
  if (tab === "settings") return <BenchmarkSettings access={access} scopeId={scopeId} onForbidden={onForbidden} />
  const results = (
    <ScopeResults access={access} scopeId={scopeId} scopeName={name} tab={tab === "coverage" ? "map" : tab as "overview" | "runs" | "fixes"}
      onOpenRun={onOpenRun} onForbidden={onForbidden} onOpenSetup={onOpenSetup}
      onOpenReview={review} onShownRun={onShownRun} headingLevel={2} />
  )
  if (tab !== "coverage") return results
  return (
    <div className="space-y-3">
      <div className="flex justify-end">
        <Button size="sm" variant="ghost" onClick={() => onOpenScopeStep(scopeId, "settings")} data-testid="g1e-benchmark-page-open-scope">{OPEN_SCOPE_TEXT}</Button>
      </div>
      {results}
    </div>
  )
}

/**
 * A benchmark's own saved versions (the versions route the Questions tab reads), as the set
 * page's group. A saved benchmark no run has used yet is in no run-used group, so its page reads its versions, not the
 * groups: its items and Run are there before any run. Its runs are the runs of its versions' datasets. Null while the
 * versions load, or when the benchmark has none (the run-used groups stand).
 */
function ownSetGroup(benchmarkId: string, name: string, versions: readonly BenchmarkVersionEntry[],
  runs: readonly RunSummary[], itemCount: number | null): SetGroup | null {
  if (versions.length === 0) return null
  const newest = [...versions].sort((a, b) => b.version - a.version)
  const infos: QuestionSetInfo[] = newest.map((v, i) => ({
    ref: v.dataset_ref, name: `${name} · v${v.version}`, scope: null, kind: null,
    question_count: i === 0 && itemCount != null ? itemCount : v.item_count, version: null, error: null, source: "dataset",
  }))
  const refs = new Set(infos.map((v) => v.ref))
  return { key: benchmarkId, name, current: infos[0], versions: infos, runs: runs.filter((r) => refs.has(r.question_set_ref ?? "")) }
}

/** The benchmark's own versions and the newest one's item count, read as the Questions tab reads them. */
function useOwnSetGroup(benchmarkId: string | null, name: string, runs: readonly RunSummary[], onForbidden: () => void) {
  const [versions] = useLoad(benchmarkId ? `set-page-versions:${benchmarkId}` : null,
    () => built(listBenchmarkVersions(benchmarkId!)), onForbidden)
  const list = versions.status === "ready" && Array.isArray(versions.data) ? versions.data : null
  const newest = list == null || list.length === 0 ? null : list.reduce((a, b) => (b.version > a.version ? b : a))
  const [items] = useLoad(newest ? `set-page-items:${benchmarkId}:${newest.version}` : null,
    () => built(listBenchmarkVersionItems(benchmarkId!, newest!.version)), onForbidden)
  const count = items.status === "ready" && Array.isArray(items.data) ? items.data.length : null
  return {
    loading: benchmarkId != null && versions.status === "loading",
    group: benchmarkId && list ? ownSetGroup(benchmarkId, name, list, runs, count) : null,
    versions: list, newest,
  }
}

/** A benchmark with no scope: its Overview, Runs and Fixes are the set page's, over the ref its latest version runs as. */
function SetPanels({ setRef, benchmarkId, benchmarkVersion, benchmarkName, tab, access, onTabChange, onOpenRun, onForbidden, onOpenSetup, onShownRun, onReload, launch, hosted = false }: {
  setRef: string
  /** The benchmark whose own versions the page reads; its name titles them. */
  benchmarkId?: string
  benchmarkVersion?: number | null
  benchmarkName?: string
  /** CV1 E: under a benchmark's page, which holds the heading and the tabs (the set shows no tabs or heading of its own). */
  hosted?: boolean
  tab: ScopeTab
  access: GenieOneEvalAccess
  onTabChange: (tab: ScopeTab) => void
  onOpenRun: OpenRun
  onForbidden: () => void
  onOpenSetup: () => void
  onShownRun?: (run: RunSummary | null) => void
  onReload?: () => void
  launch?: boolean
}) {
  const runsData = useSets(onForbidden)
  const own = useOwnSetGroup(benchmarkId ?? null, benchmarkName ?? "", runsData.runs, onForbidden)
  const data = { ...runsData, loading: runsData.loading || own.loading, groups: own.group ? [own.group] : runsData.groups }
  // The set page's header showed its shown run's evaluation identity (by name); the page's header keeps it.
  const unavailable = benchmarkId != null && !own.loading && (own.newest?.dataset_ref !== setRef
    || own.newest.version !== benchmarkVersion || own.newest.benchmark_id !== benchmarkId)
  const group = data.loading || unavailable ? null : groupOfRef(data.groups, setRef)
  const shown = group == null ? null : shownRunOf(currentSetRuns(group, setRef, hosted))
  useEffect(() => { onShownRun?.(shown) }, [shown, onShownRun])
  if (unavailable) {
    return (
      <Card className="flex flex-wrap items-center gap-3 text-secondary">
        Couldn't confirm the current benchmark version.
        <Button variant="secondary" size="sm" onClick={onReload}>Reload benchmark</Button>
      </Card>
    )
  }
  return <SetPage access={access} data={data} setRef={setRef} tab={tab} onTabChange={onTabChange} onOpenRun={onOpenRun}
    currentVersion={benchmarkVersion} versions={own.versions}
    onForbidden={onForbidden} onOpenSetup={onOpenSetup} launch={launch} headingLevel={2} hosted={hosted} />
}

/** The tab row: the current tab is the one tab stop; arrow keys, Home and End move between them (WAI-ARIA tabs). */
function Tabs({ tabs, active, onSelect, locked }: { tabs: readonly BenchmarkTab[]; active: BenchmarkTab; onSelect: (tab: BenchmarkTab) => void; locked?: boolean }) {
  const buttons = useRef(new Map<BenchmarkTab, HTMLButtonElement>())
  const onKeyDown = (event: KeyboardEvent<HTMLButtonElement>) => {
    const at = tabs.indexOf(active)
    const n = tabs.length
    const to = event.key === "ArrowRight" ? (at + 1) % n : event.key === "ArrowLeft" ? (at - 1 + n) % n
      : event.key === "Home" ? 0 : event.key === "End" ? n - 1 : null
    if (to == null) return
    event.preventDefault()
    if (locked) return
    buttons.current.get(tabs[to])?.focus()
    onSelect(tabs[to])
  }
  return (
    <div role="tablist" aria-label="Benchmark views" className="flex flex-wrap gap-1 border-b border-default" data-testid="g1e-benchmark-tabs">
      {tabs.map((t) => (
        <button key={t} ref={(el) => { if (el) buttons.current.set(t, el); else buttons.current.delete(t) }} type="button" role="tab"
          id={`g1e-benchmark-tab-${t}`} aria-selected={active === t} tabIndex={active === t ? 0 : -1} className={tabClass(active === t)}
          disabled={locked && active !== t} onClick={() => { if (!locked) onSelect(t) }} onKeyDown={onKeyDown} data-testid={`g1e-benchmark-tab-${t}`}>
          {BENCHMARK_TAB_LABEL[t]}
        </button>
      ))}
    </div>
  )
}
