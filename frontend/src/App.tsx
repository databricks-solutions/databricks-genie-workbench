/**
 * App - Genie Workbench root component.
 * Supports six top-level views: SpaceList, SpaceDetail, AdminDashboard, CreateSpace, HowItWorks, GenieOneEval.
 */
import { lazy, Suspense, useCallback, useEffect, useRef, useState, Component } from "react"
import type { ComponentProps, ComponentType, ReactNode, ErrorInfo } from "react"
import { LayoutGrid, BarChart2, BookOpen, FlaskConical } from "lucide-react"
import { ThemeToggle } from "@/components/ThemeToggle"
import { useTheme } from "@/hooks/useTheme"
import { SpaceList } from "@/pages/SpaceList"
import type { GenieOneEval as EvalPage } from "@/pages/GenieOneEval"
import { usePageModule } from "@/components/genie-one-eval/v2/results/useLoad"
import { Skeleton } from "@/components/ui/skeleton"
import { SetupIndicator } from "@/components/genie-one-eval/v2/shell/SetupIndicator"
import { evalTabVisible, useGenieOneEvalAccess } from "@/hooks/useGenieOneEvalAccess"
import { AdminNavDot } from "@/components/update-check/AdminNavDot"
import { UpdateStatusProvider } from "@/components/update-check/UpdateStatusProvider"
import { GenieCodeSetupBanner } from "@/components/GenieCodeSetupBanner"
import { SpaceDetailLoadError } from "@/components/space-access/SpaceAccessChrome"
import { ApiError, getSpaceDetail } from "@/lib/api"
import { onVitePreloadError, reloadOnceForChunkError } from "@/lib/chunk-reload"
import {
  DEFAULT_EVAL_TAB,
  DEFAULT_SCOPE_TAB,
  LIST_ROUTE,
  buildAppRouteUrl,
  isSpaceTab,
  parseAppRoute,
  routesEqual,
  setupBackTarget,
} from "@/lib/navigation"
import type { AppRoute, BenchmarkTab, EvalQuestionsRoute, EvalTab, HowItWorksTab, ScopeStep, ScopeTab, SpaceTab } from "@/lib/navigation"
import { scopeStepRoute } from "@/lib/navigation"
import type { WizardGuard } from "@/components/genie-one-eval/v2/new-scope/NewScopeWizard"
import type { WizardStep } from "@/components/genie-one-eval/v2/new-scope/wizard-steps"

// Each page loads at its own boundary, so the first paint carries only the shell and the list.
const SpaceDetail = lazy(() => import("@/pages/SpaceDetail").then((m) => ({ default: m.SpaceDetail })))
const AdminDashboard = lazy(() => import("@/pages/AdminDashboard").then((m) => ({ default: m.AdminDashboard })))
const HowItWorks = lazy(() => import("@/pages/HowItWorks").then((m) => ({ default: m.HowItWorks })))
const GenieOneEvalNoAccess = lazy(() => import("@/pages/GenieOneEval").then((m) => ({ default: m.GenieOneEvalNoAccess })))
const CreateAgentChat = lazy(() => import("@/components/CreateAgentChat").then((m) => ({ default: m.CreateAgentChat })))

function PageLoading() {
  return <Skeleton className="h-64 w-full" data-testid="page-loading" />
}

function GenieOneEval(props: ComponentProps<typeof EvalPage>) {
  const page = usePageModule(() => import("@/pages/GenieOneEval"))
  return page ? <page.GenieOneEval {...props} /> : <PageLoading />
}

/**
 * One header link (walk W10): its label on one line from lg up; below lg its icon alone, named by `aria-label` and
 * the `title` tooltip, so the header never wraps a label.
 */
function NavButton({ label, icon: Icon, active, onClick, testId, badge }: {
  label: string
  icon: ComponentType<{ className?: string; "aria-hidden"?: boolean }>
  active: boolean
  onClick: () => void
  testId?: string
  /** Shown after the label, at every width (the Admin link's update dot). */
  badge?: ReactNode
}) {
  return (
    <button
      type="button"
      onClick={onClick}
      aria-label={label}
      title={label}
      aria-current={active ? "page" : undefined}
      data-testid={testId}
      className={`flex shrink-0 items-center gap-1.5 whitespace-nowrap px-3 py-1.5 rounded-lg text-sm font-medium transition-colors ${
        active ? "bg-accent/10 text-accent" : "text-muted hover:text-secondary hover:bg-surface-secondary"
      }`}
    >
      <Icon className="w-4 h-4" aria-hidden />
      <span className="hidden lg:inline" data-testid="nav-label">{label}</span>
      {badge}
    </button>
  )
}

class ErrorBoundary extends Component<{ children: ReactNode }, { error: Error | null }> {
  state = { error: null as Error | null }
  static getDerivedStateFromError(error: Error) { return { error } }
  componentDidCatch(error: Error, info: ErrorInfo) {
    console.error("React ErrorBoundary caught:", error, info)
    reloadOnceForChunkError(error) // A stale chunk after a deploy reloads once; any other error is shown
  }
  render() {
    if (this.state.error) {
      return (
        <div style={{ padding: 32, fontFamily: "monospace" }}>
          <h2 style={{ color: "red" }}>Something went wrong</h2>
          <pre style={{ whiteSpace: "pre-wrap", marginTop: 8 }}>{this.state.error.message}</pre>
          <pre style={{ whiteSpace: "pre-wrap", marginTop: 8, fontSize: 12, opacity: 0.7 }}>{this.state.error.stack}</pre>
          <button onClick={() => this.setState({ error: null })} style={{ marginTop: 16, padding: "8px 16px" }}>Try Again</button>
        </div>
      )
    }
    return this.props.children
  }
}

interface DetailState {
  spaceId: string
  displayName: string
  spaceUrl?: string
  autoScan?: boolean
}

interface DetailError {
  spaceId: string
  message: string
  status?: number
}

function initialRoute(): AppRoute {
  return typeof window === "undefined" ? LIST_ROUTE : parseAppRoute(window.location.search)
}

function stringField(value: unknown): string | undefined {
  return typeof value === "string" && value.trim() ? value.trim() : undefined
}

export default function App() {
  return <WorkbenchApp />
}

function WorkbenchApp() {
  useTheme()
  const [rawRoute, setRoute] = useState<AppRoute>(initialRoute)
  const evalAccess = useGenieOneEvalAccess()
  const evalVisible = evalTabVisible(evalAccess.state) // an /availability error shows the tab too
  // Flag off: the view isn't there, so a direct link falls back to the list.
  const evalFallback = rawRoute.view === "genie-one-eval" && evalAccess.state === "off"
  const route = evalFallback ? LIST_ROUTE : rawRoute
  const [detailState, setDetailState] = useState<DetailState | null>(null)
  const [detailError, setDetailError] = useState<DetailError | null>(null)
  const [evalSetupRequest, setEvalSetupRequest] = useState(0)
  const wizardGuard = useRef<WizardGuard>(null)
  // The app page Setup and access was opened from, while Setup is still the page it opened
  const setupOpenedFrom = useRef<AppRoute | null>(null)
  const currentView = route.view
  const routeSpaceId = route.view === "detail" ? route.spaceId : undefined
  const detailReady = Boolean(routeSpaceId && detailState?.spaceId === routeSpaceId)
  const detailErrorShown = detailError && detailError.spaceId === routeSpaceId ? detailError : null
  const detailLoading = currentView === "detail" && !detailReady && !detailErrorShown
  // CreateAgentChat mounts on the first visit to Create, then stays mounted; other pages don't load it.
  const [createMounted, setCreateMounted] = useState(currentView === "create")
  if (currentView === "create" && !createMounted) setCreateMounted(true)

  const navigate = useCallback((nextRoute: AppRoute, replace = false) => {
    if (routesEqual(route, nextRoute)) return
    if (typeof window !== "undefined") {
      const nextUrl = buildAppRouteUrl(nextRoute, window.location.href)
      window.history[replace ? "replaceState" : "pushState"](window.history.state, "", nextUrl)
    }
    setRoute(nextRoute)
  }, [route])

  useEffect(() => {
    const handlePopState = () => setRoute(parseAppRoute(window.location.search))
    window.addEventListener("popstate", handlePopState)
    return () => window.removeEventListener("popstate", handlePopState)
  }, [])

  // Once Setup is left, by any way, where it was opened from no longer applies
  useEffect(() => {
    if (!route.setup) setupOpenedFrom.current = null
  }, [route])

  // A lazy chunk that fails after a deploy reloads the page once (lib/chunk-reload.ts).
  useEffect(() => {
    window.addEventListener("vite:preloadError", onVitePreloadError)
    return () => window.removeEventListener("vite:preloadError", onVitePreloadError)
  }, [])

  useEffect(() => {
    if (!evalFallback || typeof window === "undefined") return
    window.history.replaceState(window.history.state, "", buildAppRouteUrl(LIST_ROUTE, window.location.href))
  }, [evalFallback])

  useEffect(() => {
    if (route.view !== "detail" || !route.spaceId) return
    if (detailState?.spaceId === route.spaceId) return

    const spaceId = route.spaceId
    let cancelled = false
    getSpaceDetail(spaceId)
      .then((detail) => {
        if (cancelled) return
        const title = stringField(detail.space.title)
          ?? stringField(detail.space.display_name)
          ?? spaceId
        setDetailState({
          spaceId,
          displayName: title,
          spaceUrl: stringField(detail.space.space_url),
        })
        setDetailError(null)
      })
      .catch((error) => {
        if (!cancelled) {
          setDetailError({
            spaceId,
            message: error instanceof Error ? error.message : "Failed to load this Agent",
            status: error instanceof ApiError ? error.status : undefined,
          })
        }
      })

    return () => { cancelled = true }
  }, [route, detailState])

  const handleSelectSpace = (spaceId: string, displayName: string, spaceUrl?: string, initialTab?: string, autoScan?: boolean) => {
    const tab = isSpaceTab(initialTab) ? initialTab : "score"
    setDetailState({ spaceId, displayName, spaceUrl, autoScan })
    setDetailError(null)
    navigate({ view: "detail", spaceId, tab })
  }

  const handleBack = () => {
    navigate(LIST_ROUTE)
  }

  // Only wrap header clicks: the wizard already guards its own calls to the same openers.
  const fromHeader = (open: () => void) => {
    if (wizardGuard.current) wizardGuard.current(open)
    else open()
  }

  const handleNavList = () => {
    navigate(LIST_ROUTE)
  }

  const handleNavAdmin = () => {
    navigate({ view: "admin" })
  }

  const handleNavCreate = () => {
    navigate({ view: "create" })
  }

  const handleNavHowItWorks = () => {
    navigate({ view: "how-it-works", howItWorksTab: "agents" })
  }

  // How It Works' two tabs: the route carries the tab, so back and forward move between them.
  const handleHowItWorksTab = (howItWorksTab: HowItWorksTab) => {
    navigate({ view: "how-it-works", howItWorksTab })
  }

  // The header's How it works link in Genie One Eval opens the page's Genie One Eval tab.
  const handleOpenHowItWorksGenieOneEval = () => {
    navigate({ view: "how-it-works", howItWorksTab: "genie-one-eval" })
  }

  const handleNavGenieOneEval = () => {
    navigate({ view: "genie-one-eval" })
  }

  const handleOpenEvalRun = (runId: string, evalTab: EvalTab = DEFAULT_EVAL_TAB, filters?: string[]) => {
    navigate({ view: "genie-one-eval", runId, evalTab, ...(filters?.length ? { filters } : {}) })
  }

  // The Questions tab's URL state: chips and filters, sort, and the open question.
  const handleEvalQuestionsRoute = (next: EvalQuestionsRoute, replace = false) => {
    if (route.view !== "genie-one-eval" || !route.runId) return
    navigate({
      view: "genie-one-eval", runId: route.runId, evalTab: "questions",
      ...(next.filters?.length ? { filters: next.filters } : {}),
      ...(next.sort ? { sort: next.sort } : {}),
      ...(next.question ? { question: next.question } : {}),
      ...(next.question && next.questionPage ? { questionPage: true as const } : {}),
    }, replace)
  }

  const handleOpenEvalSet = (questionSet: string, scopeTab: ScopeTab = DEFAULT_SCOPE_TAB) => {
    navigate({ view: "genie-one-eval", questionSet, scopeTab })
  }

  const handleOpenEvalScope = (scopeId: string) => {
    navigate({ view: "genie-one-eval", scopeId, scopeStep: "scope" })
  }

  const handleOpenEvalScopePlan = (scopeId: string) => {
    navigate({ view: "genie-one-eval", scopeId, scopeStep: "plan" })
  }

  const handleOpenEvalScopeReview = (scopeId: string, benchmarkVersion?: number) => {
    navigate({ view: "genie-one-eval", scopeId, scopeStep: "review", benchmarkVersion })
  }

  // BH-1 phase 1: a scope tab that moved opens its benchmark's tab.
  const handleOpenEvalScopeStep = (scopeId: string, scopeStep: ScopeStep) => {
    navigate(scopeStepRoute(scopeId, scopeStep))
  }

  const handleNewEvalScope = () => {
    navigate({ view: "genie-one-eval", newScope: true })
  }

  // The created scope takes New scope's history entry, so Back never reopens a blank wizard.
  // The same replace opener takes a wizard step, so an old link to a draft opens where it resumes in its place.
  const handleEvalScopeCreated = (scopeId: string, scopeStep: WizardStep = "scope") => {
    navigate({ view: "genie-one-eval", scopeId, scopeStep }, true)
  }

  const handleOpenEvalSetup = () => {
    setEvalSetupRequest((n) => n + 1)
    if (!route.setup) setupOpenedFrom.current = route  // the page, never a history entry
    navigate({ view: "genie-one-eval", setup: true })
  }
  // Setup and access's Back returns to the app page that opened it; a Setup opened by its own URL, or
  // reached again later through the browser's history, goes Home.
  const handleEvalSetupBack = () => {
    const target = setupBackTarget(setupOpenedFrom.current)
    setupOpenedFrom.current = null
    navigate(target)
  }

  // The benchmarks list and an authored benchmark's view.
  // BH-1 phase 1: the benchmarks list is Home.
  const handleOpenEvalBenchmarks = () => {
    navigate({ view: "genie-one-eval" })
  }

  // A version (Chat's link) opens the benchmark's Questions at it; else its Overview.
  const handleOpenEvalBenchmark = (benchmarkId: string, version?: number) => {
    navigate(version
      ? { view: "genie-one-eval", benchmarkId, benchmarkTab: "questions", benchmarkVersion: version }
      : { view: "genie-one-eval", benchmarkId, benchmarkTab: "overview" })
  }

  const handleOpenEvalBenchmarkTab = (benchmarkId: string, benchmarkTab: BenchmarkTab, version?: number) => {
    navigate(version != null && benchmarkTab === "questions"
      ? { view: "genie-one-eval", benchmarkId, benchmarkTab, benchmarkVersion: version }
      : { view: "genie-one-eval", benchmarkId, benchmarkTab })
  }

  // BH-1 phase 1: an old link (a scope tab that moved, the benchmarks list) shows the URL of where it opened.
  // So does the old Scopes screen's (?scopes=1), which opens Benchmarks.
  useEffect(() => {
    if (typeof window === "undefined" || rawRoute.view !== "genie-one-eval") return
    const params = new URLSearchParams(window.location.search)
    const old = (params.has("scope") && rawRoute.benchmarkId != null) || params.get("benchmarks") === "1" || params.get("scopes") === "1"
    if (old) window.history.replaceState(window.history.state, "", buildAppRouteUrl(rawRoute, window.location.href))
  }, [rawRoute])

  // The old How it works tab of Genie One Eval (`?view=genie-one-eval&tab=how`) opens How It Works' tab, and
  // its URL is that tab's own.
  useEffect(() => {
    if (typeof window === "undefined") return
    const params = new URLSearchParams(window.location.search)
    if (params.get("view") === "genie-one-eval" && params.get("tab") === "how" && rawRoute.view === "how-it-works") {
      window.history.replaceState(window.history.state, "", buildAppRouteUrl(rawRoute, window.location.href))
    }
  }, [rawRoute])

  const handleEvalTabChange = (evalTab: EvalTab) => {
    if (route.view !== "genie-one-eval" || !route.runId) return
    // Questions keeps its filters and sort across tabs; the open question closes with the tab.
    navigate({
      view: "genie-one-eval", runId: route.runId, evalTab,
      ...(route.filters?.length ? { filters: route.filters } : {}),
      ...(route.sort ? { sort: route.sort } : {}),
    })
  }

  const handleDetailNavigate = (tab: SpaceTab, runId?: string) => {
    if (route.view !== "detail" || !route.spaceId) return
    navigate({ view: "detail", spaceId: route.spaceId, tab, runId })
  }

  const handleCreated = (spaceId: string, displayName: string, spaceUrl?: string, initialTab?: string) => {
    handleSelectSpace(spaceId, displayName, spaceUrl, initialTab, initialTab === "score")
  }

  return (
    <ErrorBoundary>
    <UpdateStatusProvider>
    <div className={currentView === "create" ? "h-screen flex flex-col bg-background text-primary" : "min-h-screen bg-background text-primary"}>
      {/* Top header */}
      <header className="sticky top-0 z-50 flex-shrink-0 bg-surface/80 backdrop-blur-sm">
        <div className={`max-w-7xl mx-auto px-4 sm:px-6 lg:px-8 h-14 flex items-center justify-between ${
          currentView === "genie-one-eval" ? "max-sm:h-auto max-sm:flex-wrap max-sm:gap-y-1 max-sm:py-1.5" : ""
        }`}>
          {/* Logo + title */}
          <div className="flex items-center gap-3">
            <div className="w-7 h-7 rounded-lg bg-accent flex items-center justify-center flex-shrink-0">
              <svg viewBox="0 0 32 32" className="w-5 h-5">
                <svg x="6" y="6" width="22" height="22" viewBox="0 0 24 24" fill="none" stroke="white" strokeWidth="2" strokeLinecap="round" strokeLinejoin="round">
                  <path d="M14.7 6.3a1 1 0 0 0 0 1.4l1.6 1.6a1 1 0 0 0 1.4 0l3.77-3.77a6 6 0 0 1-7.94 7.94l-6.91 6.91a2.12 2.12 0 0 1-3-3l6.91-6.91a6 6 0 0 1 7.94-7.94l-3.76 3.76z"/>
                </svg>
                <path d="M7 2l1 3 3 1-3 1-1 3-1-3-3-1 3-1z" fill="white"/>
              </svg>
            </div>
            {/* Walk W10: the title and labels never wrap; below lg the nav shows its icons, each with its name. */}
            <span className={`whitespace-nowrap text-base font-display font-bold text-primary ${
              currentView === "genie-one-eval" ? "max-[380px]:sr-only" : ""
            }`}>Genie Workbench</span>
          </div>

          {/* Nav links */}
          <nav className={`flex items-center gap-1 ${
            currentView === "genie-one-eval" ? "max-sm:order-last max-sm:w-full max-sm:justify-around" : ""
          }`} aria-label="Main">
            <NavButton label="Agents" icon={LayoutGrid} active={currentView === "list" || currentView === "detail"} onClick={() => fromHeader(handleNavList)} />
            {evalVisible && (
              <NavButton label="Genie One Eval" icon={FlaskConical} active={currentView === "genie-one-eval"} onClick={() => fromHeader(handleNavGenieOneEval)} testId="g1e-nav" />
            )}
            <NavButton label="Admin" icon={BarChart2} active={currentView === "admin"} onClick={() => fromHeader(handleNavAdmin)} badge={<AdminNavDot />} />
            <NavButton label="How It Works" icon={BookOpen} active={currentView === "how-it-works"} onClick={() => fromHeader(handleNavHowItWorks)} />
          </nav>

          <div className="flex shrink-0 items-center gap-3 whitespace-nowrap">
            {/* /config loads after the tab is ready: no "Setup: ?" until it has answered or failed. */}
            {currentView === "genie-one-eval" && (evalAccess.state === "ready" || evalAccess.state === "error") && (evalAccess.config != null || evalAccess.error != null) && (
              <SetupIndicator config={evalAccess.config} onOpen={() => fromHeader(handleOpenEvalSetup)} />
            )}
            <ThemeToggle />
          </div>
        </div>
        <div className="header-accent-line" />
      </header>

      {/* Main content */}
      <main className={
        currentView === "create"
          ? "max-w-7xl w-full mx-auto px-4 sm:px-6 lg:px-8 py-6 flex-1 min-h-0 flex flex-col"
          : `max-w-7xl mx-auto px-4 sm:px-6 lg:px-8 ${currentView === "genie-one-eval" ? "py-3 sm:py-4" : "py-8"}`
      }>
        <Suspense fallback={<PageLoading />}>
        {currentView === "list" && (
          <SpaceList onSelectSpace={handleSelectSpace} onCreateSpace={handleNavCreate} />
        )}

        {currentView === "detail" && detailLoading && (
          <div className="py-16 text-center text-sm text-muted">Loading Agent...</div>
        )}

        {currentView === "detail" && !detailLoading && detailErrorShown && (
          <SpaceDetailLoadError status={detailErrorShown.status} message={detailErrorShown.message} onBack={handleNavList} />
        )}

        {currentView === "detail" && !detailLoading && !detailErrorShown && detailState && route.view === "detail" && detailState.spaceId === route.spaceId && (
          <SpaceDetail
            spaceId={detailState.spaceId}
            displayName={detailState.displayName}
            spaceUrl={detailState.spaceUrl}
            activeTab={route.tab ?? "score"}
            runId={route.runId}
            autoScan={detailState.autoScan}
            onBack={handleBack}
            onNavigate={handleDetailNavigate}
          />
        )}

        {currentView === "admin" && (
          <AdminDashboard onSelectSpace={handleSelectSpace} />
        )}

        {currentView === "how-it-works" && (
          <HowItWorks tab={route.howItWorksTab ?? "agents"} genieOneEvalVisible={evalVisible} onTabChange={handleHowItWorksTab} />
        )}

        {currentView === "genie-one-eval" && evalAccess.state === "forbidden" && (
          <GenieOneEvalNoAccess />
        )}

        {/* Rendered while /config loads, so its screens read at once; the API is the gate (ADR-015). */}
        {currentView === "genie-one-eval" && evalAccess.state !== "forbidden" && evalAccess.state !== "off" && (
          <GenieOneEval
            access={evalAccess}
            wizardGuard={wizardGuard}
            runId={route.runId}
            evalTab={route.evalTab}
            onEvalTabChange={handleEvalTabChange}
            questionsRoute={{ filters: route.filters, sort: route.sort, question: route.question, questionPage: route.questionPage === true }}
            onQuestionsRouteChange={handleEvalQuestionsRoute}
            onOpenRun={handleOpenEvalRun}
            onBackToRuns={handleNavGenieOneEval}
            questionSet={route.questionSet}
            scopeTab={route.scopeTab}
            onOpenSet={handleOpenEvalSet}
            onOpenSetup={handleOpenEvalSetup}
            scopeId={route.scopeId}
            scopeStep={route.scopeStep}
            newScope={route.newScope === true}
            onOpenScope={handleOpenEvalScope}
            onOpenScopePlan={handleOpenEvalScopePlan}
            onOpenScopeReview={handleOpenEvalScopeReview}
            onOpenScopeStep={handleOpenEvalScopeStep}
            onNewScope={handleNewEvalScope}
            onScopeCreated={handleEvalScopeCreated}
            setup={route.setup === true}
            setupRequest={evalSetupRequest}
            onSetupBack={handleEvalSetupBack}
            benchmarks={route.benchmarks === true}
            benchmarkId={route.benchmarkId}
            benchmarkVersion={route.benchmarkVersion}
            onOpenBenchmarks={handleOpenEvalBenchmarks}
            onOpenBenchmark={handleOpenEvalBenchmark}
            benchmarkTab={route.benchmarkTab}
            onOpenBenchmarkTab={handleOpenEvalBenchmarkTab}
            onOpenHowItWorks={handleOpenHowItWorksGenieOneEval}
          />
        )}
        </Suspense>

        {/* CreateAgentChat stays mounted (hidden when inactive) so SSE streams
            and component state survive navigation to other pages. */}
        <div className={currentView === "create" ? "flex-1 min-h-0 flex flex-col" : "hidden"}>
          <div className="mb-4 flex-shrink-0">
            <h1 className="text-2xl font-bold text-primary">Create Genie Agent</h1>
            <p className="text-muted text-sm mt-1">
              AI-guided creation with live progress tracking — describe what you need and fill in details as you go
            </p>
          </div>
          {currentView === "create" && (
            <div className="mb-4 flex-shrink-0">
              <GenieCodeSetupBanner />
            </div>
          )}
          {createMounted && (
            <Suspense fallback={<PageLoading />}>
              <CreateAgentChat onCreated={handleCreated} />
            </Suspense>
          )}
        </div>
      </main>
    </div>
    </UpdateStatusProvider>
    </ErrorBoundary>
  )
}
