export type AppView = "list" | "detail" | "admin" | "create" | "how-it-works" | "genie-one-eval"
export type SpaceTab = "score" | "model" | "optimize" | "history" | "versions"
/** How It Works' two tabs: the Agents guide, and the Genie One Eval guide (`&tab=genie-one-eval`). */
export type HowItWorksTab = "agents" | "genie-one-eval"
export const HOW_IT_WORKS_TABS: readonly HowItWorksTab[] = ["agents", "genie-one-eval"]
export const DEFAULT_HOW_IT_WORKS_TAB: HowItWorksTab = "agents"
// Run detail tabs in Genie One Eval (ux-spec Run detail); Path map is M3b's (ux-spec Screen 9).
export type EvalTab = "overview" | "questions" | "pathmap" | "recommendations" | "report"

// Genie One Eval scope screens: the Scope picker, its Plan grid, then the optional review by pattern;
// the scope's Benchmark (UX-v2-13); New scope's Access and Run steps (UX-v2-11); the scope's Overview and Runs;
// the scope's Fixes, Map and Settings (a2).
export type ScopeStep = "scope" | "plan" | "review" | "benchmark" | "access" | "run" | "overview" | "runs" | "fixes" | "map" | "settings"
const SCOPE_STEP_SET = new Set<ScopeStep>(["scope", "plan", "review", "benchmark", "access", "run", "overview", "runs", "fixes", "map", "settings"])
// UX v2's scope tabs, where a question set is the scope.
export type ScopeTab = "overview" | "runs" | "fixes"
// BH-1 phase 1 (a BH-1 brief): a benchmark's page is its one home, with these tabs (Coverage only
// for a benchmark with a scope).
export const BENCHMARK_TABS = ["overview", "questions", "runs", "fixes", "coverage", "settings"] as const
export type BenchmarkTab = (typeof BENCHMARK_TABS)[number]
const BENCHMARK_TAB_SET = new Set<string>(BENCHMARK_TABS)
export const DEFAULT_BENCHMARK_TAB: BenchmarkTab = "overview"
// An old scope tab's link (`?scope=<id>&step=`) opens its benchmark's tab; the scope keeps its Settings and the wizard.
const SCOPE_STEP_TO_BENCHMARK_TAB: Readonly<Partial<Record<ScopeStep, BenchmarkTab>>> = {
  overview: "overview", runs: "runs", benchmark: "questions", fixes: "fixes", map: "coverage",
}
/** A scope's generated benchmark's key: the scope's ID with "-" written as "_" (question_set 1.4's scope key). */
export const scopeBenchmarkId = (scopeId: string): string => scopeId.replace(/-/g, "_")

/** BH-1 phase 1: where a scope step opens: a tab that moved is its benchmark's tab; the rest stay on the scope. */
export function scopeStepRoute(scopeId: string, scopeStep: ScopeStep): AppRoute {
  const moved = SCOPE_STEP_TO_BENCHMARK_TAB[scopeStep]
  return moved ? { view: "genie-one-eval", benchmarkId: scopeBenchmarkId(scopeId), benchmarkTab: moved }
    : { view: "genie-one-eval", scopeId, scopeStep }
}

export interface AppRoute {
  view: AppView
  spaceId?: string
  tab?: SpaceTab
  runId?: string
  evalTab?: EvalTab
  /** A run's open question (`?q=`), only with `runId`. */
  question?: string
  /** The open question as a page of its own (`?qpage=1`), only with `question`. */
  questionPage?: true
  /** A run's question filters (`?filter=a,b`, combined with AND), sorted; only with `runId`. */
  filters?: string[]
  /** A run's question sort (`?sort=`), only with `runId`. */
  sort?: string
  /** An existing scope's ID, any valid one (`new` included); never set with `runId` or `newScope`. */
  scopeId?: string
  scopeStep?: ScopeStep
  /** The picker for a scope not created yet (`?new_scope=1`): its own route state, apart from every scope ID. */
  newScope?: true
  /** UX v2: a question set as the scope (`?set=<ref>`), apart from F-092's scope IDs. */
  questionSet?: string
  scopeTab?: ScopeTab
  /** Setup and access (`?setup=1`). */
  setup?: true
  /** The benchmarks list (`?benchmarks=1`). */
  benchmarks?: true
  /** An authored benchmark's view (`?benchmark=<id>`). */
  benchmarkId?: string
  /** the version that view opens at (`&version=<n>`); its newest when absent. */
  benchmarkVersion?: number
  /** BH-1 phase 1: the benchmark page's tab (`&tab=`), only with `benchmarkId`. */
  benchmarkTab?: BenchmarkTab
  /** How It Works' tab (`&tab=`), only with `view: "how-it-works"`; Agents when absent. */
  howItWorksTab?: HowItWorksTab
}

/** A run's Questions state in the URL: its filters (AND), sort, and the open question. */
export interface EvalQuestionsRoute {
  filters?: string[]
  sort?: string
  question?: string
  questionPage?: boolean
}

const APP_QUERY_KEYS = ["view", "space", "tab", "run", "scope", "step", "new_scope", "q", "qpage", "filter", "sort", "set", "setup", "benchmarks", "benchmark", "version", "scopes"] as const
const APP_VIEWS = new Set<AppView>(["list", "detail", "admin", "create", "how-it-works", "genie-one-eval"])
const SPACE_TABS = new Set<SpaceTab>(["score", "model", "optimize", "history", "versions"])
export const EVAL_TABS: readonly EvalTab[] = ["overview", "questions", "pathmap", "recommendations", "report"]
const EVAL_TAB_SET = new Set<EvalTab>(EVAL_TABS)
export const DEFAULT_EVAL_TAB: EvalTab = "overview"
/** The run page's Fixes tab is `recommendations`; a URL that names it `fixes` (the benchmark page's name) opens it too. */
const EVAL_TAB_ALIAS: Readonly<Record<string, EvalTab>> = { fixes: "recommendations" }
/** The run route's tab from a URL's `tab`: its own name, an alias, or the default (Summary). */
export function evalTabOf(raw: string | null): EvalTab {
  if (raw && EVAL_TAB_SET.has(raw as EvalTab)) return raw as EvalTab
  return raw && Object.hasOwn(EVAL_TAB_ALIAS, raw) ? EVAL_TAB_ALIAS[raw] : DEFAULT_EVAL_TAB
}
// A run's tabs read Summary and Fixes (ux-spec Screens 5 and 10); the route keeps `overview` and `recommendations`.
export const EVAL_TAB_LABEL: Readonly<Record<EvalTab, string>> = {
  overview: "Summary",
  questions: "Questions",
  pathmap: "Path map",
  recommendations: "Fixes",
  report: "Report",
}
export const SCOPE_TABS: readonly ScopeTab[] = ["overview", "runs", "fixes"]
/** The set page's tabs. */
export const SET_PAGE_TABS: readonly ScopeTab[] = ["overview", "runs", "fixes"]
const SCOPE_TAB_SET = new Set<ScopeTab>(SCOPE_TABS)
export const DEFAULT_SCOPE_TAB: ScopeTab = "overview"

function filtersOf(raw: string | null): string[] | undefined {
  const list = [...new Set((raw ?? "").split(",").map((f) => f.trim()).filter(Boolean))].sort()
  return list.length ? list : undefined
}

function sameList(a: readonly string[] | undefined, b: readonly string[] | undefined): boolean {
  return (a ?? []).length === (b ?? []).length && (a ?? []).every((x, i) => x === (b ?? [])[i])
}

export const LIST_ROUTE: AppRoute = { view: "list" }

/**
 * Whether a Genie One Eval route names a Screens route (a run, a question set, a scope, a new scope, a benchmark,
 * the benchmarks list, the old scopes link, or Setup). Such a URL opens Screens, whatever face was remembered; How it
 * works (tab=how) and a plain view don't.
 */
export function namesScreensRoute(route: {
  runId?: string | null; scopeId?: string | null; benchmarkId?: string | null; questionSet?: string | null
  newScope?: boolean; setup?: boolean; benchmarks?: boolean
}): boolean {
  return route.runId != null || route.scopeId != null || route.benchmarkId != null || route.questionSet != null
    || route.newScope === true || route.setup === true || route.benchmarks === true
}

export function isSpaceTab(value: string | null | undefined): value is SpaceTab {
  return value != null && SPACE_TABS.has(value as SpaceTab)
}

export function parseAppRoute(search: string): AppRoute {
  const params = new URLSearchParams(search)
  const rawView = params.get("view")
  const spaceId = params.get("space")?.trim()
  const view = rawView && APP_VIEWS.has(rawView as AppView)
    ? rawView as AppView
    : spaceId
      ? "detail"
      : "list"

  if (view === "how-it-works") {
    const rawTab = params.get("tab")
    const howItWorksTab = HOW_IT_WORKS_TABS.includes(rawTab as HowItWorksTab) ? rawTab as HowItWorksTab : DEFAULT_HOW_IT_WORKS_TAB
    return { view, howItWorksTab }
  }

  if (view === "genie-one-eval") {
    // The old How it works tab of Genie One Eval (`?view=genie-one-eval&tab=how`) is How It Works' tab now.
    if (params.get("tab") === "how" && !params.get("run")) return { view: "how-it-works", howItWorksTab: "genie-one-eval" }
    const runId = params.get("run")?.trim() || undefined
    if (!runId) {
      const questionSet = params.get("set")?.trim() || undefined
      if (questionSet) {
        const rawTab = params.get("tab")
        const scopeTab = rawTab && SCOPE_TAB_SET.has(rawTab as ScopeTab) ? rawTab as ScopeTab : DEFAULT_SCOPE_TAB
        return { view, questionSet, scopeTab }
      }
      const scopeId = params.get("scope")?.trim() || undefined
      if (scopeId) {
        const rawStep = params.get("step")
        const scopeStep = rawStep && SCOPE_STEP_SET.has(rawStep as ScopeStep) ? rawStep as ScopeStep : "scope"
        // BH-1 phase 1: the scope tabs that moved open their benchmark's tab.
        const moved = SCOPE_STEP_TO_BENCHMARK_TAB[scopeStep]
        if (moved) return { view, benchmarkId: scopeBenchmarkId(scopeId), benchmarkTab: moved }
        // A scope's saved review can be a correction, not the last Generate job.
        if (scopeStep === "review" && params.has("version")) {
          const version = Number(params.get("version"))
          if (!Number.isSafeInteger(version) || version < 1) return { view, benchmarkId: scopeBenchmarkId(scopeId), benchmarkTab: "questions" }
          return { view, scopeId, scopeStep, benchmarkVersion: version }
        }
        return { view, scopeId, scopeStep }
      }
      // Creating a scope has no ID and nothing to plan yet.
      if (params.get("new_scope") === "1") return { view, newScope: true }
      const benchmarkId = params.get("benchmark")?.trim() || undefined
      if (benchmarkId) {
        const rawTab = params.get("tab")
        const benchmarkTab = rawTab && BENCHMARK_TAB_SET.has(rawTab) ? rawTab as BenchmarkTab : DEFAULT_BENCHMARK_TAB
        const version = Number(params.get("version"))
        return Number.isInteger(version) && version >= 1 ? { view, benchmarkId, benchmarkTab, benchmarkVersion: version } : { view, benchmarkId, benchmarkTab }
      }
      // BH-1 phase 1: the benchmarks list is Home. UI-2: there is no Scopes screen; its old link
      // (`?scopes=1`) opens Benchmarks, on Screens, and the app rewrites the URL to Benchmarks' own.
      if (params.get("scopes") === "1") return { view, benchmarks: true }
      return params.get("setup") === "1" ? { view, setup: true } : { view }
    }
    const evalTab = evalTabOf(params.get("tab"))
    const route: AppRoute = { view, runId, evalTab }
    const question = params.get("q")?.trim() || undefined
    const filters = filtersOf(params.get("filter"))
    const sort = params.get("sort")?.trim() || undefined
    if (question) route.question = question
    if (question && params.get("qpage") === "1") route.questionPage = true
    if (filters) route.filters = filters
    if (sort) route.sort = sort
    return route
  }

  if (view !== "detail" || !spaceId) {
    return { view: view === "detail" ? "list" : view }
  }

  const rawTab = params.get("tab")
  const tab = isSpaceTab(rawTab) ? rawTab : "score"
  const runId = tab === "optimize" ? params.get("run")?.trim() || undefined : undefined
  return { view: "detail", spaceId, tab, runId }
}

export function buildAppRouteUrl(route: AppRoute, currentHref: string): string {
  const url = new URL(currentHref)
  for (const key of APP_QUERY_KEYS) url.searchParams.delete(key)

  if (route.view !== "list") url.searchParams.set("view", route.view)
  if (route.view === "how-it-works") {
    url.searchParams.set("tab", route.howItWorksTab ?? DEFAULT_HOW_IT_WORKS_TAB)
  } else if (route.view === "detail" && route.spaceId) {
    url.searchParams.set("space", route.spaceId)
    url.searchParams.set("tab", route.tab ?? "score")
    if (route.tab === "optimize" && route.runId) {
      url.searchParams.set("run", route.runId)
    }
  }
  if (route.view === "genie-one-eval" && route.runId) {
    url.searchParams.set("run", route.runId)
    url.searchParams.set("tab", route.evalTab ?? DEFAULT_EVAL_TAB)
    if (route.question) url.searchParams.set("q", route.question)
    if (route.question && route.questionPage) url.searchParams.set("qpage", "1")
    const filters = filtersOf((route.filters ?? []).join(","))
    if (filters) url.searchParams.set("filter", filters.join(","))
    if (route.sort) url.searchParams.set("sort", route.sort)
  } else if (route.view === "genie-one-eval" && route.questionSet) {
    url.searchParams.set("set", route.questionSet)
    url.searchParams.set("tab", route.scopeTab ?? DEFAULT_SCOPE_TAB)
  } else if (route.view === "genie-one-eval" && route.scopeId) {
    url.searchParams.set("scope", route.scopeId)
    url.searchParams.set("step", route.scopeStep ?? "scope")
    if (route.scopeStep === "review" && route.benchmarkVersion != null) url.searchParams.set("version", String(route.benchmarkVersion))
  } else if (route.view === "genie-one-eval" && route.newScope) {
    url.searchParams.set("new_scope", "1")
  } else if (route.view === "genie-one-eval" && route.benchmarkId) {
    url.searchParams.set("benchmark", route.benchmarkId)
    url.searchParams.set("tab", route.benchmarkTab ?? DEFAULT_BENCHMARK_TAB)
    if (route.benchmarkVersion != null) url.searchParams.set("version", String(route.benchmarkVersion))
  } else if (route.view === "genie-one-eval" && route.setup) {
    url.searchParams.set("setup", "1")
  }

  return `${url.pathname}${url.search}${url.hash}`
}

/**
 * where Setup's Back goes: the app page Setup was opened from, while Setup is still the page
 * it opened; else Genie One Eval's Home. Never the browser's history, which may hold an unrelated entry.
 */
export function setupBackTarget(openedFrom: AppRoute | null): AppRoute {
  return openedFrom ?? { view: "genie-one-eval" }
}

export function routesEqual(left: AppRoute, right: AppRoute): boolean {
  return left.view === right.view
    && left.spaceId === right.spaceId
    && left.tab === right.tab
    && left.runId === right.runId
    && left.evalTab === right.evalTab
    && left.scopeId === right.scopeId
    && left.scopeStep === right.scopeStep
    && left.newScope === right.newScope
    && left.question === right.question
    && left.questionPage === right.questionPage
    && sameList(left.filters, right.filters)
    && left.sort === right.sort
    && left.questionSet === right.questionSet
    && left.scopeTab === right.scopeTab
    && left.setup === right.setup
    && left.benchmarks === right.benchmarks
    && left.benchmarkId === right.benchmarkId
    && left.benchmarkVersion === right.benchmarkVersion
    && left.benchmarkTab === right.benchmarkTab
    && (left.howItWorksTab ?? DEFAULT_HOW_IT_WORKS_TAB) === (right.howItWorksTab ?? DEFAULT_HOW_IT_WORKS_TAB)
}
