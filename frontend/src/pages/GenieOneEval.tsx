/**
 * Genie One Eval (UX v2): Home, a question set's page, a run, and Setup
 * and access; F-092's scope screens beside them. Screens, states and copy
 * follow the UX spec in docs/docs/platform/genie-one-eval/ux-spec.md.
 */
import { lazy, Suspense, useCallback, useEffect, useRef, useState, type ComponentProps, type ComponentType, type RefObject } from "react"
import { ShieldOff } from "lucide-react"
import { Card } from "@/components/ui/card"
import { ActAsRows } from "@/components/genie-one-eval/ActAsRows"
import { DefaultAskingGroupField } from "@/components/genie-one-eval/DefaultAskingGroupField"
import { WhatToGrant } from "@/components/genie-one-eval/WhatToGrant"
import { TraceTableField } from "@/components/genie-one-eval/TraceTableField"
import { resultSelection, type ResultSelection, type RunDestination } from "@/components/genie-one-eval/v2/run/result-selection"
import { ReviewReturn, useReviewReturn } from "@/components/genie-one-eval/v2/fixes/review-return"
import type { RunScreen } from "@/components/genie-one-eval/v2/run/RunScreen"
import { useRunDetail } from "@/components/genie-one-eval/v2/run/useRunDetail"
import { WIZARD_STEPS, isWizardStep, type WizardStep } from "@/components/genie-one-eval/v2/new-scope/wizard-steps"
import type { PlanWiring, WizardGuard } from "@/components/genie-one-eval/v2/new-scope/NewScopeWizard"
import { UpstreamError } from "@/components/genie-one-eval/UpstreamError"
import { PlanStale } from "@/components/genie-one-eval/plan/PlanStale"
import type { UnsavedEdit } from "@/components/genie-one-eval/plan/plan-view"
import { Button } from "@/components/ui/button"
import { Skeleton } from "@/components/ui/skeleton"
import { built, useLoad, usePageModule } from "@/components/genie-one-eval/v2/results/useLoad"
import { getGenieOneEvalScope, listBenchmarks, listGenieOneEvalRuns, listGenieOneEvalScopes, resolveGenieOneEvalScope } from "@/lib/api"
import { SCOPE_RESOLVE_ERROR_TEXT } from "@/components/genie-one-eval/scope/scope-copy"
import { NO_ACCESS_TEXT, isForbidden, isNotFound, isUpstream } from "@/lib/genie-one-eval"
import { SCOPES_NOT_BUILT_TEXT, SCOPE_NOT_FOUND_TEXT, adoptScope, isScopeSummaryRow } from "@/lib/genie-one-eval-scope"
import { Shell } from "@/components/genie-one-eval/v2/shell/Shell"
import { FaceToggle } from "@/components/genie-one-eval/v2/shell/FaceToggle"
import { useFace, type Face } from "@/components/genie-one-eval/v2/shell/face-preference"
import { SCOPE_PAGE_TAB_LABEL } from "@/components/genie-one-eval/v2/shell/scope-tabs"
import type { Crumb } from "@/components/genie-one-eval/v2/shell/Breadcrumb"
import { BENCHMARK_TAB_LABEL } from "@/components/genie-one-eval/v2/benchmark-home/benchmark-page-view"
import type { BenchmarkPageProps } from "@/components/genie-one-eval/v2/benchmark-home/BenchmarkPage"
import type { BenchmarkChatEntry } from "@/components/genie-one-eval/chat/benchmark-entry"
import { BENCHMARKS_TITLE, GENERATE_FROM_SCOPE_TEXT } from "@/components/genie-one-eval/v2/benchmarks/benchmarks-view"
// BH-1 phase 1: Home is the benchmarks list, so it loads with the page (the first paint carries Home).
import { BenchmarksScreen } from "@/components/genie-one-eval/v2/benchmarks/BenchmarksScreen"
import { askingGroupNameOf, benchmarkCrumbLabel, runLabel } from "@/lib/genie-one-eval-v2"
import type { GenieOneEvalAccess } from "@/hooks/useGenieOneEvalAccess"
import { DEFAULT_BENCHMARK_TAB, buildAppRouteUrl, namesScreensRoute, scopeBenchmarkId } from "@/lib/navigation"
import type { AppRoute, BenchmarkTab, EvalQuestionsRoute, EvalTab, ScopeStep, ScopeTab } from "@/lib/navigation"
import type { Benchmark, RunSummary, Scope } from "@/types"

// Each screen past Home loads at its own boundary, so Screens home's first paint carries Home and the scopes list only.
const ScopeSettings = lazy(() => import("@/components/genie-one-eval/v2/scope-page/ScopeSettings").then((m) => ({ default: m.ScopeSettings })))
const NewScopeWizard = lazy(() => import("@/components/genie-one-eval/v2/new-scope/NewScopeWizard").then((m) => ({ default: m.NewScopeWizard })))
const SetupChecklist = lazy(() => import("@/components/genie-one-eval/SetupChecklist").then((m) => ({ default: m.SetupChecklist })))
const PersonasSection = lazy(() => import("@/components/genie-one-eval/personas/PersonasSection").then((m) => ({ default: m.PersonasSection })))

/** A screen's loading state while its module loads: the shell and its crumbs stay. */
function ScreenLoading({ label = "Loading…" }: { label?: string }) {
  return <div role="status" className="space-y-2 text-sm text-secondary" data-testid="g1e-screen-loading">
    {label}<Skeleton className="h-64 w-full" />
  </div>
}

// The selected destination owns its first read while its code downloads. Changing tabs keeps it;
// leaving the destination discards it, so coming back or retrying reads fresh data.
function RunRoute(props: ComponentProps<typeof RunScreen>) {
  const detailState = useRunDetail(props.runId, props.onForbidden)
  const page = usePageModule(() => import("@/components/genie-one-eval/v2/run/RunScreen"))
  return page ? <page.RunScreen {...props} detailState={detailState} /> : <ScreenLoading label="Opening run…" />
}

function BenchmarkRoute(props: BenchmarkPageProps) {
  const benchmarkLoad = useLoad("benchmarks", () => built(listBenchmarks("first_paint")), props.onForbidden)
  const page = usePageModule(() => import("@/components/genie-one-eval/v2/benchmark-home/BenchmarkPage"))
  return page ? <page.BenchmarkPage {...props} benchmarkLoad={benchmarkLoad} /> : <ScreenLoading label="Opening benchmark…" />
}

export function GenieOneEvalNoAccess() {
  return (
    <Card className="mx-auto mt-8 max-w-xl p-8 text-center" data-testid="g1e-no-access">
      <ShieldOff className="mx-auto h-8 w-8 text-muted" aria-hidden />
      <h1 className="mt-3 text-lg font-semibold text-primary">Genie One Eval</h1>
      <p className="mt-2 text-sm text-secondary">{NO_ACCESS_TEXT}</p>
    </Card>
  )
}

interface GenieOneEvalProps {
  access: GenieOneEvalAccess
  /** Share the active wizard's leave prompt with Workbench's header. */
  wizardGuard?: RefObject<WizardGuard | null>
  /** Opens How It Works on its Genie One Eval tab (the header's How it works link). */
  onOpenHowItWorks?: () => void
  runId?: string
  /** A run's tab from the route; Summary when absent. */
  evalTab?: EvalTab
  onEvalTabChange?: (tab: EvalTab) => void
  /** The run's Questions state from the URL. */
  questionsRoute?: EvalQuestionsRoute
  onQuestionsRouteChange?: (next: EvalQuestionsRoute, replace?: boolean) => void
  /** Opens a run, on a tab when given, with Questions filtered by `filters`. */
  onOpenRun: (runId: string, tab?: EvalTab, filters?: string[]) => void
  onBackToRuns: () => void
  /** UX v2: a question set's page (`?set=<ref>&tab=`). */
  questionSet?: string
  scopeTab?: ScopeTab
  onOpenSet?: (ref: string, tab?: ScopeTab) => void
  /** Setup and access, from Home's first visit, a Run button or a missing grant. */
  onOpenSetup?: () => void
  /** An existing scope's ID (any valid one, `new` included) and its step; set only without `runId`. */
  scopeId?: string
  scopeStep?: ScopeStep
  /** The picker for a scope not created yet, a route state of its own. */
  newScope?: boolean
  onOpenScope?: (scopeId: string) => void
  onOpenScopePlan?: (scopeId: string) => void
  /** The optional review by pattern, reached from the Plan. */
  onOpenScopeReview?: (scopeId: string, version?: number) => void
  /** Any step of an existing scope; the Benchmark (UX-v2-13) is reached only through it. */
  onOpenScopeStep?: (scopeId: string, step: ScopeStep) => void
  onNewScope?: () => void
  /**
   * a scope New scope just created, opened in New scope's own history entry, so browser Back
   * leaves the wizard rather than reopening a blank New scope. Absent: Open it, as before. UI-2b: it takes the wizard
   * step to open (Choose when absent), so an old link to a draft opens where resumeStepOf says, in that entry's place.
   */
  onScopeCreated?: (scopeId: string, step?: WizardStep) => void
  /** Setup and access (`?setup=1`): the checklist, opened. */
  setup?: boolean
  /** Bumped by each press of the header's setup indicator. */
  setupRequest?: number
  /** Setup and access's Back, to where the person came from; none shows no Back. */
  onSetupBack?: () => void
  /** The benchmarks list (`?benchmarks=1`), linked from Home. */
  benchmarks?: boolean
  /** An authored benchmark's view (`?benchmark=<id>`). */
  benchmarkId?: string
  /** The version that view opens at (`&version=<n>`); its newest when absent. */
  benchmarkVersion?: number
  onOpenBenchmarks?: () => void
  onOpenBenchmark?: (benchmarkId: string, version?: number) => void
  /** BH-1 phase 1: the benchmark page's tab (`&tab=`), and opening one; Overview when absent. */
  benchmarkTab?: BenchmarkTab
  onOpenBenchmarkTab?: (benchmarkId: string, tab: BenchmarkTab, version?: number) => void
}

function hrefOf(route: AppRoute): string | undefined {
  return typeof window === "undefined" ? undefined : buildAppRouteUrl(route, window.location.href)
}

const HOME_ROUTE: AppRoute = { view: "genie-one-eval" }
/** NIGHT-1: a question's full view crumbs back to its run's Questions list. */
const QUESTIONS_CRUMB = "Questions"
const QUESTION_CRUMB = "Question"

/** A run the Chat face asked Screens to open (Chat request k): the run and how to open it, as Screens' openRunWith takes. */
type PendingOpen = { runId: string; open?: RunDestination }
type ChatReview = { runId: string; selection: ResultSelection }

/** Genie One Eval's Chat face (charter C1): its module loads only once Chat is chosen, so Screens' bundle doesn't grow. */
const ChatFace: ComponentType<ChatFaceMount> = lazy(() => import("@/components/genie-one-eval/chat/index") as Promise<{ default: ComponentType<ChatFaceMount> }>)

/** What the page hands the Chat face: Chat request k's run opener, and benchmark opener (gap 4), which opens
 *  the Benchmarks view at a version, on Screens. Chat draws the link. */
type ChatFaceMount = {
  entry?: BenchmarkChatEntry
  reviewing?: boolean
  onEntryClaimed?: () => void
  onOpenRun?: (runId: string, open?: PendingOpen["open"]) => void
  onOpenBenchmark?: (benchmarkId: string, version?: number) => void
  /** Walk W8 (chat-3aj): Setup and access, opened on Screens, as the header's setup indicator opens it. */
  onOpenSetup?: () => void
}

function leaveWizard(guard: RefObject<WizardGuard | null>, leave: () => void) {
  if (guard.current) guard.current(leave)
  else leave()
}

/** The page: the Chat | Screens toggle in the header, and the chosen face under it. Screens by default. */
export function GenieOneEval(props: GenieOneEvalProps) {
  const [face, chooseStoredFace, faceReady] = useFace()
  const localWizardGuard = useRef<WizardGuard>(null)
  const wizardGuard = props.wizardGuard ?? localWizardGuard
  // W32 + W6: the address decides the face. A URL that names a Screens route shows Screens, whatever face was
  // remembered; a plain ?view=genie-one-eval shows the remembered face. Chat is never on screen under a Screens
  // route's address: choosing Chat there pushes the plain route (the App's own navigation), so Back returns to it.
  const onScreensRoute = namesScreensRoute(props)
  const shown: Face = onScreensRoute ? "screens" : face
  const { onBackToRuns: openPlainRoute } = props
  const chooseFace = useCallback((next: Face) => {
    chooseStoredFace(next)
    if (next === "chat" && onScreensRoute) openPlainRoute()
  }, [chooseStoredFace, onScreensRoute, openPlainRoute])
  // Chat request k: a run the Chat opens is opened by Screens' own run opener, after the page chooses Screens.
  const [openFromChat, setOpenFromChat] = useState<PendingOpen | null>(null)
  // Reviewing one finding is a detour, not a change of the user's preferred face.
  // Keep the draft only for this exact history entry. A pasted marker has no selection.
  const [chatReview, setChatReview] = useState<ChatReview | null>(null)
  const reviewing = chatReview !== null && face === "chat" && props.runId === chatReview.runId &&
    props.evalTab === "questions" && props.questionsRoute?.filters?.includes(chatReview.selection.marker) === true
  if (chatReview && !reviewing) setChatReview(null)
  const { onOpenRun } = props
  const openRunFromChat = useCallback((runId: string, open?: PendingOpen["open"]) => {
    if (open?.filter?.openQuestion && open.filter.questionIds.length === 1) {
      const selection = resultSelection(open.filter)
      setChatReview({ runId, selection })
      onOpenRun(runId, "questions", [selection.marker])
      return
    }
    chooseFace("screens")
    setOpenFromChat({ runId, open })
  }, [chooseFace, onOpenRun])
  const { onOpenBenchmark, onOpenBenchmarkTab } = props
  const [entry, setEntry] = useState<BenchmarkChatEntry>()
  const enterChat = (target?: BenchmarkChatEntry) => {
    setEntry(target)
    chooseFace("chat")
  }
  const openBenchmarkFromChat = useCallback((benchmarkId: string, version?: number) => {
    chooseFace("screens")
    if (onOpenBenchmarkTab) onOpenBenchmarkTab(benchmarkId, "questions", version)
    else onOpenBenchmark?.(benchmarkId, version)
  }, [chooseFace, onOpenBenchmark, onOpenBenchmarkTab])
  const { onOpenSetup } = props
  const openSetupFromChat = useCallback(() => {
    chooseFace("screens")
    onOpenSetup?.()
  }, [chooseFace, onOpenSetup])
  // Walk W8: Setup and access lives on Screens; its address (`?setup=1`) names a Screens route, so it shows Screens.
  const [denied, setDenied] = useState(false)
  const markDenied = useCallback(() => setDenied(true), [])
  // The no-access card carries no toggle: the page refused access, from its config or from a screen's 403.
  if (denied || props.access.state === "forbidden") return <GenieOneEvalNoAccess />
  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-end justify-between gap-2">
        <FaceToggle face={shown} onSelect={(next) => next === shown ? chooseFace(next) : leaveWizard(wizardGuard, () => chooseFace(next))} />
        {/* 2026-12-11: How it works is a tab of the How It Works page, on its Genie One Eval tab. */}
        <a href={buildAppRouteUrl({ view: "how-it-works", howItWorksTab: "genie-one-eval" }, window.location.href)}
          onClick={(e) => { e.preventDefault(); leaveWizard(wizardGuard, () => props.onOpenHowItWorks?.()) }}
          className="pb-2 text-sm font-medium text-accent hover:underline" data-testid="g1e-how-link">
          How it works
        </a>
      </div>
      {(shown === "chat" || reviewing) && (
        <Suspense fallback={<ScreenLoading label="Opening Chat…" />}>
          <ChatFace reviewing={reviewing} entry={entry} onEntryClaimed={() => setEntry(undefined)}
            onOpenRun={openRunFromChat} onOpenBenchmark={openBenchmarkFromChat} onOpenSetup={openSetupFromChat} />
        </Suspense>
      )}
      {shown === "screens" && (
        <GenieOneEvalScreens {...props} initialReview={reviewing ? chatReview : null}
          wizardGuard={wizardGuard} onDenied={markDenied} openOnMount={openFromChat} onOpenedOnMount={() => setOpenFromChat(null)}
          deferEnrichment={!faceReady && !onScreensRoute} onOpenChat={enterChat} />
      )}
    </div>
  )
}

function GenieOneEvalScreens({
  access, runId, evalTab, onEvalTabChange, questionsRoute, onQuestionsRouteChange, onOpenRun, onBackToRuns, questionSet, scopeTab, onOpenSet, onOpenSetup,
  scopeId, scopeStep, newScope = false, onOpenScope, onOpenScopePlan, onOpenScopeReview, onOpenScopeStep, onNewScope, onScopeCreated, setup = false, setupRequest = 0,
  onSetupBack, benchmarkId, benchmarkVersion, onOpenBenchmark, onDenied, openOnMount, onOpenedOnMount, onOpenChat,
  benchmarkTab, onOpenBenchmarkTab, deferEnrichment, wizardGuard, initialReview,
}: GenieOneEvalProps & { onDenied?: () => void; initialReview: ChatReview | null; openOnMount?: PendingOpen | null; onOpenedOnMount?: () => void; onOpenChat?: BenchmarkPageProps["onOpenChat"]; deferEnrichment: boolean; wizardGuard: RefObject<WizardGuard | null> }) {
  const advisorEnabled = access.state === "ready" && !access.checking && access.error == null
    && access.config?.advisor_enabled === true
  const [forbidden, setForbidden] = useState(false)
  const handleForbidden = useCallback(() => {
    setForbidden(true)
    onDenied?.()
  }, [onDenied])
  // The breadcrumb and ground-truth editor can overlap on a direct question
  // visit. Share only this run's pending read, never a settled version or error.
  const pendingList = useRef<Promise<Benchmark[]> | null>(null)
  useEffect(() => () => { pendingList.current = null }, [runId])
  const readRunBenchmarks = useCallback(() => {
    if (pendingList.current) return pendingList.current
    const request = listBenchmarks("first_paint").finally(() => {
      if (pendingList.current === request) pendingList.current = null
    })
    pendingList.current = request
    return request
  }, [])
  const [benchmarksLoad] = useLoad(runId ? "benchmarks" : null, () => built(readRunBenchmarks()), handleForbidden)
  // The benchmark page's name, for its crumb, once the page has read it.
  const [pageBenchmark, setPageBenchmark] = useState<Benchmark | null>(null)
  // The run a benchmark page's Overview shows, for the header's evaluation identity (the set page's, kept).
  const [pageRun, setPageRun] = useState<RunSummary | null>(null)
  // Choose, Access and Plan report their own validated scope to the pills. Only Review needs
  // a separate read for the Run pill. Run itself reads the benchmark's historical scope.
  // An explicitly opened saved version checks the versions list instead, in GenerateStep.
  const reviewId = !runId && scopeStep === "review" && benchmarkVersion == null ? scopeId : null
  const [planLoad] = useLoad(reviewId ? `scope-plan:${reviewId}` : null, () => getGenieOneEvalScope(reviewId!), handleForbidden)
  const planned = reviewId && planLoad.status === "ready" && adoptScope(planLoad.data, reviewId) ? planLoad.data.plan != null : null
  // Setup and access's first-install banner: whether any run exists yet (one run is enough to know).
  const [setupRunsLoad] = useLoad(setup && !runId ? "setup-runs" : null, () => built(listGenieOneEvalRuns(1)), handleForbidden)
  // A followed missing-grant reason: Setup and access opens its checklist on this grant's row.
  const [focusGrantId, setFocusGrantId] = useState<string | null>(null)
  const handleGrantFocused = useCallback(() => setFocusGrantId(null), [])
  const openSetup = onOpenSetup ?? onBackToRuns
  const handleOpenGrant = (grantId: string) => {
    setFocusGrantId(grantId)
    openSetup()
  }
  const [loadedRun, setLoadedRun] = useState<RunSummary | null>(null)
  // Run-specific destinations are local to this viewer, not serialized into links.
  const [destination, setDestination] = useState<{
    runId: string; selection?: ResultSelection; recommendationIds?: readonly string[]
  } | null>(initialReview)
  const [returning, setReturning] = useState<BenchmarkPageProps["returningReview"]>()
  // Only the exact linked run and its originating benchmark may hold this in-memory ticket.
  if (returning && (!advisorEnabled || forbidden || (runId
    ? runId !== returning.runId || destination?.runId !== runId
    : benchmarkId !== returning.benchmarkId || (benchmarkTab ?? DEFAULT_BENCHMARK_TAB) !== returning.tab))) {
    setReturning(undefined)
  }
  const reviewReturn = useReviewReturn(destination?.selection && questionsRoute?.filters?.includes(destination.selection.marker)
    ? runId ?? undefined : undefined)
  // Run again from a run whose set the reader names no benchmark for: the set's launch panel opens on arrival, once.
  const [pendingLaunch, setPendingLaunch] = useState<string | null>(null)

  const openSet = (ref: string, tab?: ScopeTab, launch = false) => {
    setPendingLaunch(launch ? ref : null)
    if (tab === undefined) onOpenSet?.(ref)
    else onOpenSet?.(ref, tab)
  }
  // BH-1 phase 1: a benchmark's page, on a tab.
  const openBenchmarkTab = (id: string, tab: BenchmarkTab, version?: number) =>
    onOpenBenchmarkTab ? onOpenBenchmarkTab(id, tab, version) : onOpenBenchmark?.(id, version)
  const openRun = (id: string, tab?: EvalTab) => {
    setDestination(null)
    if (tab === undefined) onOpenRun(id)
    else onOpenRun(id, tab)
  }
  const openRunWith = (id: string, open?: RunDestination) => {
    if (open?.filter) {
      const selection = resultSelection(open.filter)
      setDestination({ runId: id, selection })
      onOpenRun(id, "questions", [selection.marker])
    } else if (open?.tab === "recommendations" && open.recommendationIds?.length) {
      setDestination({ runId: id, recommendationIds: open.recommendationIds })
      onOpenRun(id, open.tab)
    } else {
      openRun(id, open?.tab)
    }
  }
  // Chat request k: open the run the Chat asked for once, with the same opener Screens' own links use.
  useEffect(() => {
    if (!openOnMount) return
    openRunWith(openOnMount.runId, openOnMount.open)
    onOpenedOnMount?.()
    // eslint-disable-next-line react-hooks/exhaustive-deps -- once per request; openRunWith is rebuilt each render
  }, [openOnMount])

  if (forbidden || access.state === "forbidden") return <GenieOneEvalNoAccess />
  const home: Crumb = { label: "Genie One Eval", href: hrefOf(HOME_ROUTE), onSelect: () => leaveWizard(wizardGuard, onBackToRuns) }
  const routeKey = [runId, evalTab, questionSet, scopeTab, scopeId, scopeStep, newScope, setup, benchmarkId, benchmarkTab, benchmarkVersion].join("|")
  if (runId) {
    const run = loadedRun?.run_id === runId ? loadedRun : null
    const listed = benchmarksLoad.status === "ready" && Array.isArray(benchmarksLoad.data) ? benchmarksLoad.data : []
    const benchmark = run == null ? null
      : listed.find((b) => (run.benchmark_id != null && b.benchmark_id === run.benchmark_id) || b.question_set_ref === run.question_set_ref) ?? null
    // BH-1 phase 1: Genie One Eval › benchmark › Run of <date>; a run the reader lists no benchmark for names its set.
    // The benchmark's name with its version; a benchmark run never shows its dataset's raw name.
    const benchmarked = run != null && (run.benchmark_id != null || run.benchmark_version != null)
    const benchmarkCrumb: Crumb | null = run == null ? null : benchmark != null ? {
      label: benchmarkCrumbLabel({ name: benchmark.name, version: run.benchmark_version, benchmarked: true, setName: run.question_set_name }),
      href: hrefOf({ view: "genie-one-eval", benchmarkId: benchmark.benchmark_id, benchmarkTab: "runs" }),
      onSelect: () => openBenchmarkTab(benchmark.benchmark_id, "runs"),
    } : benchmarked && run.benchmark_id != null ? {
      label: benchmarkCrumbLabel({ version: run.benchmark_version, benchmarked, setName: run.question_set_name }),
      href: hrefOf({ view: "genie-one-eval", benchmarkId: run.benchmark_id, benchmarkTab: "runs" }),
      onSelect: () => openBenchmarkTab(run.benchmark_id!, "runs"),
    } : {
      label: benchmarkCrumbLabel({ version: run.benchmark_version, benchmarked, setName: run.question_set_name }),
      href: hrefOf({ view: "genie-one-eval", questionSet: run.question_set_ref, scopeTab: "runs" }),
      onSelect: () => openSet(run.question_set_ref, "runs"),
    }
    // NIGHT-1 a question's full view names the list it came from, so a person steps back.
    const questionView = questionsRoute?.question != null && questionsRoute.questionPage === true
    const runCrumbs: Crumb[] = run == null ? [] : questionView ? [
      { label: runLabel(run.started_at), href: hrefOf({ view: "genie-one-eval", runId }), onSelect: () => { onQuestionsRouteChange?.({}); onEvalTabChange?.("overview") } },
      { label: QUESTIONS_CRUMB, href: hrefOf({ view: "genie-one-eval", runId, evalTab: "questions" }),
        onSelect: () => onQuestionsRouteChange?.({ filters: questionsRoute?.filters, sort: questionsRoute?.sort }) },
      { label: QUESTION_CRUMB },
    ] : [{ label: runLabel(run.started_at) }]
    const crumbs: Crumb[] = run && benchmarkCrumb ? [home, benchmarkCrumb, ...runCrumbs] : [home, { label: "Run" }]
    return (
      <Shell crumbs={crumbs} evalIdentity={run ? run.eval_identity : undefined} askingGroupName={askingGroupNameOf(run)}
        personas={run ? run.personas : undefined} userTimezone={run ? run.user_timezone : undefined} routeKey={routeKey}>
        <RunRoute
          advisorEnabled={advisorEnabled}
          linkedPublicationId={returning?.runId === runId ? returning.publicationId : undefined}
          linkedFrom={returning?.runId === runId && returning.tab === "overview" ? "Overview" : "Fixes"}
          key={runId}
          runId={runId}
          readBenchmarks={readRunBenchmarks}
          tab={evalTab}
          onTabChange={onEvalTabChange}
          onBack={onBackToRuns}
          onForbidden={handleForbidden}
          grants={access.config?.grants}
          onOpenGrant={handleOpenGrant}
          onRunLoaded={setLoadedRun}
          onOpenRun={openRunWith}
          initialSelection={destination?.runId === runId ? destination.selection : undefined}
          initialFixIds={destination?.runId === runId && evalTab === "recommendations" ? destination.recommendationIds : undefined}
          questionsRoute={questionsRoute}
          onQuestionsRouteChange={onQuestionsRouteChange}
          // BH-1 phase 1: Run again opens its benchmark's page, where Run benchmark is.
          onRunAgain={(run) => (run.benchmark_id ? openBenchmarkTab(run.benchmark_id, "overview") : openSet(run.question_set_ref, undefined, true))}
        />
      </Shell>
    )
  }
  const openScope = onOpenScope ?? (() => undefined)
  const openScopePlan = onOpenScopePlan ?? (() => undefined)
  const openScopeReview = onOpenScopeReview ?? (() => undefined)
  const openScopeStep = onOpenScopeStep ?? (() => undefined)
  const toScopeStep = (id: string, step: ScopeStep, version?: number) => {
    if (step === "review") return version == null ? openScopeReview(id) : openScopeReview(id, version)
    return step === "scope" ? openScope(id) : step === "plan" ? openScopePlan(id) : openScopeStep(id, step)
  }
  // BH-1 phase 1: a benchmark's page, its one home, reached by its key or by an old ?set= link that names it.
  const benchmarkPage = (key: { benchmarkId?: string; setRef?: string }, tab: BenchmarkTab) => {
    const named = pageBenchmark != null && (pageBenchmark.benchmark_id === key.benchmarkId || pageBenchmark.question_set_ref === key.setRef) ? pageBenchmark : null
    const crumbs: Crumb[] = named == null ? [home, { label: BENCHMARKS_TITLE }]
      : [home, { label: named.name, href: hrefOf({ view: "genie-one-eval", benchmarkId: named.benchmark_id, benchmarkTab: DEFAULT_BENCHMARK_TAB }),
        onSelect: () => leaveWizard(wizardGuard, () => openBenchmarkTab(named.benchmark_id, DEFAULT_BENCHMARK_TAB)) }, { label: BENCHMARK_TAB_LABEL[tab] }]
    const shown = named != null && pageRun != null && (pageRun.question_set_ref === named.question_set_ref) ? pageRun : null
    return (
      <Shell crumbs={crumbs} evalIdentity={shown ? shown.eval_identity : undefined} askingGroupName={askingGroupNameOf(shown)}
        personas={shown ? shown.personas : undefined} userTimezone={shown ? shown.user_timezone : undefined} routeKey={routeKey}>
        <ReviewReturn.Provider value={reviewReturn}>
          <BenchmarkRoute key={key.benchmarkId ?? key.setRef} access={access} {...key} tab={tab} version={benchmarkVersion} onShownRun={setPageRun}
            advisorEnabled={advisorEnabled} returningReview={returning} onReviewLink={setReturning}
            leaveGuard={wizardGuard}
            onTabChange={(t) => {
              if (named) openBenchmarkTab(named.benchmark_id, t)
              else if (key.setRef && (t === "overview" || t === "runs" || t === "fixes")) openSet(key.setRef, t)
            }}
            launch={key.setRef != null && pendingLaunch === key.setRef}
            onOpenRun={openRunWith} onOpenSetup={openSetup} onForbidden={handleForbidden}
            onOpenScopeStep={toScopeStep} onBackToBenchmarks={onBackToRuns}
            // An old scope link to a scope not generated yet opens the wizard on it, in this entry's place (A25's replace).
            onOpenDraft={onScopeCreated ?? toScopeStep}
            onOpenBenchmark={(id, version) => openBenchmarkTab(id, DEFAULT_BENCHMARK_TAB, version)} onNewScope={onNewScope} onOpenChat={onOpenChat}
            onLoaded={setPageBenchmark} />
        </ReviewReturn.Provider>
      </Shell>
    )
  }
  if (questionSet) {
    const tab: BenchmarkTab = scopeTab === "runs" || scopeTab === "fixes" ? scopeTab : "overview"
    return benchmarkPage({ setRef: questionSet }, tab)
  }
  // BH-1 phase 1: a scope tab that moved, reached as page state, is its benchmark's tab.
  const moved = scopeId && scopeStep != null ? MOVED_SCOPE_STEPS[scopeStep] : undefined
  if (scopeId && moved) return benchmarkPage({ benchmarkId: scopeBenchmarkId(scopeId) }, moved)
  // An ID is always an existing scope, whatever it is; creating one is only `newScope`.
  if (scopeId || newScope) {
    // A scope is no place of its own, only the input of one way to make a benchmark, so
    // every step of the wizard reads Genie One Eval › Benchmarks › Generate from a scope › <step>, and Benchmarks goes back.
    const benchmarksCrumb: Crumb = { ...home, label: BENCHMARKS_TITLE }
    const crumbs: Crumb[] = scopeId
      ? [home, benchmarksCrumb, { label: GENERATE_FROM_SCOPE_TEXT }, { label: SCOPE_STEP_LABEL[scopeStep ?? "scope"] }]
      : [home, benchmarksCrumb, { label: GENERATE_FROM_SCOPE_TEXT }]
    return (
      <Shell crumbs={crumbs} routeKey={routeKey}>
        <div className="space-y-4" data-testid="g1e-scope-screen">
          {/* Walk 3 (L3-9): the breadcrumb's Genie One Eval is the one way back; no second button beside it. BH-1 phase 1: a
              scope is a library entry: its definition (the wizard), its access check, its Settings and the benchmark it generated. */}
          {scopeId && scopeStep === "settings" && (
            <div className="flex flex-wrap items-center justify-end gap-2" data-testid="g1e-scope-library-links">
              <Button variant="ghost" size="sm" onClick={() => openScope(scopeId)} data-testid="g1e-scope-open-definition">Definition</Button>
              <Button variant="ghost" size="sm" onClick={() => openScopeStep(scopeId, "access")} data-testid="g1e-scope-open-access">Access check</Button>
              <Button variant="ghost" size="sm" onClick={() => openBenchmarkTab(scopeBenchmarkId(scopeId), "questions")} data-testid="g1e-scope-open-benchmark">
                {SCOPE_BENCHMARK_TEXT}
              </Button>
            </div>
          )}
          <Suspense fallback={<ScreenLoading />}>
          {scopeId && scopeStep === "settings" ? (
            <ScopeSettings
              key={scopeId}
              access={access}
              scopeId={scopeId}
              onEditScope={() => openScope(scopeId)}
              onForbidden={handleForbidden}
            />
          ) : (
            <NewScopeWizard
              key={scopeId ?? "(new)"}
              leaveGuard={wizardGuard}
              access={access}
              onOpenRun={(id) => openRun(id)}
              step={scopeStep != null && isWizardStep(scopeStep) ? scopeStep : "scope"}
              scopeId={scopeId ?? null}
              savedVersion={scopeStep === "review" ? benchmarkVersion : undefined}
              // A16 (pre-walk review 2): Generate and Run open from the pills once the scope has a plan.
              planned={planned}
              onForbidden={handleForbidden}
              onOpenStep={toScopeStep}
              onOpenQuestions={scopeId ? (version) => openBenchmarkTab(scopeBenchmarkId(scopeId), "questions", version) : undefined}
              onOpenScope={openScope}
              onCreated={onScopeCreated ?? openScope}
              onCancel={onBackToRuns}
              onOpenSetup={openSetup}
              renderPlan={(id, wiring) => (
                <ScopePlanScreen
                  key={id}
                  scopeId={id}
                  onForbidden={handleForbidden}
                  // A2 (pre-walk review 2): Resolve and the scope check's way back open Choose, where it's saved and resolved.
                  onBackToScope={() => leaveWizard(wizardGuard, () => toScopeStep(id, "scope"))}
                  {...wiring}
                />
              )}
            />
          )}
          </Suspense>
        </div>
      </Shell>
    )
  }
  if (benchmarkId) return benchmarkPage({ benchmarkId }, benchmarkTab ?? DEFAULT_BENCHMARK_TAB)
  // No Scopes screen; the old ?scopes=1 opens Benchmarks (lib/navigation), Home below.
  if (setup) {
    return (
      <Shell crumbs={[home, { label: "Setup and access" }]} routeKey={routeKey}>
        <div className="space-y-4" data-testid="g1e-setup-screen">
          {onSetupBack && (
            <Button variant="ghost" size="sm" onClick={onSetupBack} data-testid="g1e-setup-back">← Back</Button>
          )}
          <h1 className="text-2xl font-bold text-primary">Setup and access</h1>
          <Suspense fallback={<ScreenLoading />}>
          <SetupChecklist
            config={access.config}
            loading={access.state === "loading" || access.checking || (access.config == null && access.error == null && access.state === "ready")}
            error={access.error}
            onRecheck={() => void access.recheck(true)}
            onOpenRun={openRun}
            focusGrantId={focusGrantId}
            onGrantFocused={handleGrantFocused}
            expand
            expandRequest={setupRequest}
            firstRun={setupRunsLoad.status === "ready" && setupRunsLoad.data.length === 0}
          />
          {/* The human's TS-1 (api 1.194): the trace table, set, changed or cleared here; a save re-checks Setup. */}
          {access.config != null && (
            <TraceTableField admin={access.config.caller_is_admin === true} onChanged={() => void access.recheck(true)} />
          )}
          {/* ADR-118 (ID-2 item 6): the Act-as rows for each group in use, two per group, with the manager request as the Fix. */}
          <ActAsRows rows={access.config?.act_as ?? []} />
          {/* SU-1 (b, the human, 2026-12-11): the default asking group, beside the Act as block; an admin changes it here. */}
          {access.config != null && (
            <DefaultAskingGroupField admin={access.config.caller_is_admin === true} onChanged={() => void access.recheck(true)} />
          )}
          {/* SU-1 (c): one section for what to grant: the app's grants, the trace table's, the default group's role steps, and each scope's Access step. */}
          {access.config != null && (
            <WhatToGrant config={access.config} admin={access.config.caller_is_admin === true} />
          )}
          {/* F-098: each scope's personas and their setup status (AC-WI-M3-21.3's "is shown", the human, 2026-11-24). */}
          <PersonasSection admin={access.config?.caller_is_admin} onForbidden={handleForbidden} onNewScope={onNewScope} />{/* pre-walk review 2, S16 */}
          </Suspense>
        </div>
      </Shell>
    )
  }
  // BH-1 phase 1: Home lists benchmarks only, from the one reader, each labelled by where its questions came from.
  return (
    <Shell crumbs={[{ label: "Genie One Eval" }]} routeKey={routeKey}>
      <Suspense fallback={<ScreenLoading />}>
        {/* Pre-walk review 2 B18: the raw handlers, so a page with no way to New scope or Chat disables the button. */}
        <BenchmarksScreen deferEnrichment={deferEnrichment} onForbidden={handleForbidden} onOpenBenchmark={(id, version) => openBenchmarkTab(id, DEFAULT_BENCHMARK_TAB, version)}
          onOpenChat={onOpenChat && (() => onOpenChat())} onNewScope={onNewScope} onContinueDraft={onOpenScope ? toScopeStep : undefined} title="Genie One Eval" />
      </Suspense>
    </Shell>
  )
}

/** BH-1 phase 1: a scope tab that moved, as the benchmark tab it is now (`lib/navigation`'s redirect, for page state). */
const MOVED_SCOPE_STEPS: Readonly<Partial<Record<ScopeStep, BenchmarkTab>>> = {
  overview: "overview", runs: "runs", benchmark: "questions", fixes: "fixes", map: "coverage",
}
const SCOPE_BENCHMARK_TEXT = "Its benchmark"

type ScopeLoad =
  | { kind: "loading" }
  | { kind: "ready"; scope: Scope; lastPlanVersion: number | null; hasBenchmark: boolean }
  | { kind: "not_built" }
  | { kind: "not_found" }
  | { kind: "upstream" }
  | { kind: "error" }

const SCOPE_LOAD_ERROR_TEXT = "Couldn't load the scope."

/**
 * Read the scope and its row in `GET /scopes`, validated as a first load: the ready state, or the failure state any
 * reply or pair that doesn't agree is. "forbidden" is the caller's to handle.
 */
async function readScopeLoad(scopeId: string): Promise<Exclude<ScopeLoad, { kind: "loading" }> | "forbidden"> {
  try {
    const [result, list] = await Promise.all([getGenieOneEvalScope(scopeId), listGenieOneEvalScopes()])
    if (!result.built || !list.built) return { kind: "not_built" }
    const scope = result.data
    if (!adoptScope(scope, scopeId) || !Array.isArray(list.data)) return { kind: "error" }
    const rows = list.data.filter((r) => isScopeSummaryRow(r) && r.scope_id === scopeId)
    const row = rows.length === 1 ? rows[0] : null
    const planVersion = scope.plan?.plan_version ?? null
    // A version saved with a plan holds the scope's latest one, so the row's plan_version must be it.
    const agrees = row != null && row.version === scope.version && (planVersion === null || row.plan_version === planVersion)
    if (!agrees) return { kind: "error" }
    return { kind: "ready", scope, lastPlanVersion: row.plan_version, hasBenchmark: row.benchmark_version != null && row.benchmark_version > 0 }
  } catch (err) {
    if (isForbidden(err)) return "forbidden"
    if (isNotFound(err)) return { kind: "not_found" }
    if (isUpstream(err)) return { kind: "upstream" }
    return { kind: "error" }
  }
}
// the wizard's steps are named once, in WIZARD_STEPS; the crumb reads its pill's name.
const SCOPE_STEP_LABEL: Record<ScopeStep, string> = {
  ...(Object.fromEntries(WIZARD_STEPS.map((s) => [s.step, s.name])) as Record<WizardStep, string>),
  ...SCOPE_PAGE_TAB_LABEL,
}

/**
 * The Plan grid's step: the latest scope version, adopted whole, and its
 * row in `GET /scopes` for the scope's last saved plan_version, so the grid can
 * expect exact identities. The row must agree with the scope (same version, and
 * the same plan_version when that version has a plan); any reply or pair that
 * doesn't is the failure state, and nothing of it reaches the grid.
 */
function ScopePlanScreen({ scopeId, onForbidden, onBackToScope, onPlannedChange, ...gridActions }: PlanWiring & {
  scopeId: string
  onForbidden: () => void
  onBackToScope: () => void
}) {
  const [load, setLoad] = useState<ScopeLoad>({ kind: "loading" })
  // Code can load alongside the scope. The editor and its data reads still wait for both version checks.
  const [editor] = useLoad("plan-editor", () => built(import("@/components/genie-one-eval/plan/PlanGrid")), onForbidden)
  const [attempt, setAttempt] = useState(0)
  /** The stale state: set by "Load the latest", cleared only by a reload that validates as a first load. */
  const [stale, setStale] = useState(false)
  /** The user's unsaved changes, kept across the reload for the fresh grid to offer, never sent. */
  const [carried, setCarried] = useState<UnsavedEdit[]>([])
  const planned = load.kind === "ready" ? load.scope.plan != null : null
  const hasBenchmark = load.kind === "ready" ? load.hasBenchmark : undefined
  useEffect(() => { onPlannedChange(planned, hasBenchmark) }, [planned, hasBenchmark, onPlannedChange])
  useEffect(() => {
    let live = true
    void readScopeLoad(scopeId).then((next) => {
      if (!live) return
      if (next === "forbidden") return onForbidden()
      if (next.kind === "ready") setStale(false)
      setLoad(next)
    })
    return () => { live = false }
  }, [scopeId, attempt, onForbidden])
  const retry = () => {
    setLoad({ kind: "loading" })
    setAttempt((n) => n + 1)
  }
  /**
   * "Load the latest": a full context reload that drops every held version. The scopes list and the scope
   * are read again and validated as a first load, and a fresh grid (keyed by the attempt) reads the plan.
   * Nothing is written.
   */
  const loadLatest = (unsaved: UnsavedEdit[]) => {
    setCarried(unsaved)
    setStale(true)
    retry()
  }
  /**
   * D4 decision 6: Re-check is a full resolve, shown with progress until the new check is read. Walk
   * The step stays on screen throughout. The scope is read again, validated as a first load, without the loading
   * state, and the same grid reads its plan again (`reread`), offering the unsaved edits back, never dropping them. A
   * re-read that doesn't validate is the stale state, as Load the latest's, with the edits kept.
   */
  const [rechecking, setRechecking] = useState(false)
  const [recheckFailed, setRecheckFailed] = useState(false)
  const [reread, setReread] = useState(0)
  const checking = useRef(false)
  useEffect(() => () => { checking.current = false }, [])
  const recheck = async (unsaved: UnsavedEdit[]) => {
    if (checking.current) return
    checking.current = true
    setRechecking(true)
    setRecheckFailed(false)
    try {
      // Walk W26: the resolution on screen, so a resolve whose reply is lost at the 30 s request limit is waited out by
      // reading the scope until it holds a newer one (lib/api), never left showing the old check.
      const shown = load.kind === "ready" ? load.scope.resolution?.resolved_at ?? null : null
      const reply = await resolveGenieOneEvalScope(scopeId, { resolvedAt: shown, isCurrent: () => checking.current })
      if (!checking.current) return
      if (!reply.built) {
        setLoad({ kind: "not_built" })
        return
      }
      const next = await readScopeLoad(scopeId)
      if (!checking.current) return
      if (next === "forbidden") return onForbidden()
      if (next.kind === "ready") {
        setLoad(next)
        setReread((n) => n + 1)
        return
      }
      setCarried(unsaved)
      setStale(true)
      setLoad(next)
    } catch (err) {
      if (!checking.current) return
      if (isForbidden(err)) onForbidden()
      else setRecheckFailed(true)
    } finally {
      if (checking.current) setRechecking(false)
      checking.current = false
    }
  }

  if (load.kind === "loading") return <Skeleton className="h-40 w-full" data-testid="g1e-scope-plan-loading" />
  // A reload that didn't validate stays in the stale state, and "Load the latest" is still the only way out.
  if (stale && load.kind !== "ready") {
    return <Card className="p-4"><PlanStale edits={carried} onLoadLatest={() => loadLatest(carried)} /></Card>
  }
  if (load.kind === "not_built") return <Card className="p-5 text-sm text-secondary" data-testid="g1e-scope-plan-not-built">{SCOPES_NOT_BUILT_TEXT}</Card>
  if (load.kind === "not_found") return <Card className="p-5 text-sm text-secondary" data-testid="g1e-scope-plan-not-found">{SCOPE_NOT_FOUND_TEXT}</Card>
  if (load.kind === "upstream") return <UpstreamError detail={SCOPE_LOAD_ERROR_TEXT} onRetry={retry} testId="g1e-scope-plan-upstream" />
  if (load.kind === "error") {
    return (
      <Card className="p-5" data-testid="g1e-scope-plan-error">
        <p className="text-sm font-medium text-primary">{SCOPE_LOAD_ERROR_TEXT}</p>
        <Button variant="secondary" size="sm" className="mt-3" onClick={retry} data-testid="g1e-scope-plan-retry">Try again</Button>
      </Card>
    )
  }
  if (editor.status === "error") throw editor.error
  if (editor.status !== "ready") return <ScreenLoading label="Opening question plan…" />
  const { scope, lastPlanVersion } = load
  const { PlanGrid } = editor.data
  return (
    <div className="space-y-4">
      {recheckFailed && <p role="alert" className="text-sm text-danger" data-testid="g1e-scope-recheck-error">{SCOPE_RESOLVE_ERROR_TEXT}</p>}
      <PlanGrid
        key={`${scopeId}:${attempt}`}
        onRecheck={recheck}
        rechecking={rechecking}
        reread={reread}
        scopeId={scopeId}
        scopeName={scope.definition.name}
        onLoadLatest={loadLatest}
        carriedEdits={carried}
        scopeVersion={scope.version}
        savedPlanVersion={scope.plan?.plan_version ?? null}
        lastPlanVersion={lastPlanVersion}
        readiness={scope.readiness}
        resolution={scope.resolution}
        costCap={scope.definition.cost_cap ?? null}
        onForbidden={onForbidden}
        onBackToScope={onBackToScope}
        {...gridActions}
      />
    </div>
  )
}