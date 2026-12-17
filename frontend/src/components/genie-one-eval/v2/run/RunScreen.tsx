/**
 * A run (ux-spec Screens 4 and 5): its header, Run in
 * progress while it runs, what a stopped run says, then the tabs. Summary is the set Overview pinned to this
 * run; Questions is the v2 table with its side panel;
 * Recommendations and Report keep their bodies until their v2 screens land.
 * A count or cause opens Questions with its filter in the URL.
 */
import { Suspense, lazy, useCallback, useEffect, useMemo, useRef, useState, type ComponentProps } from "react"
import { AlertTriangle, ArrowLeft } from "lucide-react"
import { Button } from "@/components/ui/button"
import { Skeleton } from "@/components/ui/skeleton"
import { AskingRuns } from "@/components/genie-one-eval/AskingRuns"
import { RunTargetNote } from "@/components/genie-one-eval/RunTargetNote"
import { cn } from "@/lib/utils"
import { safeHref } from "@/lib/safe-href"  // A stored link opens only an http(s) page
import { cancelGenieOneEvalRun, getGenieOneEvalRunProgress, getGenieOneEvalRunQuestion, listGenieOneEvalRunVerdicts, setGenieOneEvalRunAsBaseline } from "@/lib/api"
import { FIXES_PENDING_TEXT, personText } from "@/lib/genie-one-eval-fixes"
import {
  RESULTS_PENDING_TEXT,
  agentNamesOf,
  errorMessage,
  isForbidden,
  isLostContact,
  isNotFound,
  isTerminalStatus,
  isUpstream,
  partialBannerText,
} from "@/lib/genie-one-eval"
import { doneText, stopTextOf } from "@/lib/genie-one-eval-progress"
import { REPORT_WRITING_LINE } from "@/lib/genie-one-eval-report"
import { primaryAskingGroupId } from "@/lib/genie-one-eval-asking"
import { arrowPoints, durationText, isRetest, runLabel, runSizeText, versionText } from "@/lib/genie-one-eval-v2"
import { sortOf, yourVerdicts } from "@/lib/genie-one-eval-questions"
import { built, useLoad, usePageModule } from "../results/useLoad"
import { DisplayedReviewContext, publishedId, reviewableRun, type DisplayedReview } from "../results/displayed-review"
import type { AnswerFocus, QuestionReading } from "../questions/QuestionWorkspace"
import type { RunQuestionWorkspace } from "../questions/RunQuestionWorkspace"
import type { ChangeState } from "@/lib/genie-one-eval-questions"
import { DEFAULT_EVAL_TAB, EVAL_TABS, EVAL_TAB_LABEL } from "@/lib/navigation"
import type { EvalQuestionsRoute, EvalTab } from "@/lib/navigation"
import { useRunProgress } from "@/hooks/useRunProgress"
import type { EvalRunStatus, GrantStatus, RunProgress, RunSummary } from "@/types"
import { useRunDetail } from "./useRunDetail"
import type { QuestionFilter } from "../../QuestionTable"
import { UpstreamError } from "../../UpstreamError"
import { useBaselineRun } from "../results/useRunResults"
import { useMe } from "../shell/useMe"
import { Card, Columns, PageHead, RunStatusPill } from "../shell/visual"
import { RADIUS, TYPE } from "../shell/visual-tokens"
import { MlflowLine } from "./MlflowLine"
import { RunInProgress } from "./RunInProgress"
import { RunTabs } from "./RunTabs"
import { FixesForRun, type AdvisorFixTarget } from "../fixes/FixesForRun"
import { resultSelection, type ResultSelection, type RunDestination } from "./result-selection"

// Tab bodies are lazy (ux-spec "Tabs": React.lazy in Suspense, kept alive by
// RunTabs once opened), so a run still running loads none of them.
const RunSummaryPanel = lazy(() => import("./RunSummary").then((m) => ({ default: m.RunSummary })))
const QuestionsTable = lazy(() => import("../questions/QuestionsTable").then((m) => ({ default: m.QuestionsTable })))
const ReportTab = lazy(() => import("../../ReportTab").then((m) => ({ default: m.ReportTab })))
const QuestionPanel = lazy(() => import("../questions/QuestionPanel").then((m) => ({ default: m.QuestionPanel })))
// Lane M's per-question path map, mounted in the workspace's map slot (its props are the slot's, QuestionPathMapProps).
const QuestionPathMap = lazy(() => import("../pathmap/QuestionPathMap").then((m) => ({ default: m.QuestionPathMap })))
// The Path map and the map code it draws with are their own chunk, requested when the tab opens.
const PathMapTab = lazy(() => import("../pathmap/PathMapTab").then((m) => ({ default: m.PathMapTab })))
// Task 6A.5: contextual RunAssistant loads lazily ONLY when explicitly opened (zero cost while closed).
const RunAssistant = lazy(() => import("../benchmark-home/RunAssistant").then((m) => ({ default: m.RunAssistant })))

const NO_ORDER: readonly string[] = []
const NO_RUNS: readonly RunSummary[] = []

// Load the selected question and its workspace together; keep the editor alive on a detour to Fixes.
function QuestionPage(props: ComponentProps<typeof RunQuestionWorkspace>) {
  const { runId, questionId, onForbidden } = props
  const page = usePageModule(() => import("../questions/RunQuestionWorkspace"))
  // A → B (still loading) → A is a fresh visit. Don't show the first A's
  // evidence or controls while its replacement is being authorized.
  const target = JSON.stringify([questionId, props.linkedAsker, props.initialRepeat, props.initialTurn])
  const [visit, setVisit] = useState({ target, generation: 0 })
  if (visit.target !== target) setVisit({ target, generation: visit.generation + 1 })
  const questionLoad = useLoad(`${runId}:${visit.generation}`, async () => {
    const result = await getGenieOneEvalRunQuestion(runId, questionId)
    if (result.built && (result.data.run_id !== runId || result.data.question_id !== questionId)) {
      throw new Error("The answer doesn't match this question.")
    }
    return result
  }, onForbidden)
  if (!page) return <><p role="status">Opening question…</p><Skeleton className="h-64 w-full" /></>
  return <page.RunQuestionWorkspace {...props} questionLoad={questionLoad} />
}

interface RunScreenProps {
  detailState?: ReturnType<typeof useRunDetail>
  readBenchmarks?: ComponentProps<typeof RunQuestionWorkspace>["readBenchmarks"]
  runId: string
  /** The tab from the route; Summary when absent. */
  tab?: EvalTab
  /** A tab was chosen: the page puts it in the route. */
  onTabChange?: (tab: EvalTab) => void
  onBack: () => void
  /** Any call answered 403: the page shows the no-access state. */
  onForbidden: () => void
  /** `GET /config` grant rows: a missing-grant reason links to its checklist row. */
  grants?: readonly GrantStatus[]
  onOpenGrant?: (grantId: string) => void
  /** The run as last loaded, for the shell's breadcrumb and "Answered as". */
  onRunLoaded?: (run: RunSummary) => void
  /** Another run, on its Questions with `filter` when one is given, or on its Fixes (a retest's fix). */
  onOpenRun?: (runId: string, open?: RunDestination) => void
  initialSelection?: ResultSelection
  initialFixIds?: readonly string[]
  linkedPublicationId?: string
  linkedFrom?: "Overview" | "Fixes"
  /** Questions' URL state; without a handler it is kept in the screen. */
  questionsRoute?: EvalQuestionsRoute
  onQuestionsRouteChange?: (next: EvalQuestionsRoute, replace?: boolean) => void
  /** A stopped run's Run again: the set's launch panel. */
  onRunAgain?: (run: RunSummary) => void
  /** Section 9 (Task 6A.5): explicit independent Advisor enablement flag; defaults to false (zero dead buttons). */
  advisorEnabled?: boolean
}

/**
 * A stopped run's counts, which the poll only reads while it runs: the last
 * poll when it ended here, else one read. Null when that read fails: the
 * stop then names no counts.
 */
function useStoppedCounts(runId: string, stopped: boolean, polled: RunProgress | null): RunProgress | null {
  const [read, setRead] = useState<RunProgress | null>(null)
  const havePolled = polled != null && isTerminalStatus(polled.status)
  useEffect(() => {
    if (!stopped || havePolled) return
    let live = true
    getGenieOneEvalRunProgress(runId).then((p) => { if (live) setRead(p) }, () => { if (live) setRead(null) })
    return () => { live = false }
  }, [runId, stopped, havePolled])
  return havePolled ? polled : read
}

/** The h1's status words: "Finished in 17 min", "Running". */
function statusWords(status: EvalRunStatus, run: RunSummary): string {
  switch (status) {
    case "succeeded": {
      const took = durationText(run.started_at, run.finished_at)
      return took ? `Finished in ${took}` : "Finished"
    }
    case "partial": return "Finished, partial"
    case "failed": return "Failed"
    case "cancelled": return "Cancelled"
    case "running": return "Running"
    case "queued": return "Waiting to start"
  }
}

/** A failed `GET /runs/{run_id}`: the shared Upstream state for a 502, else the load error card. */
function LoadError({ error, loading, onRetry }: { error: unknown; loading: boolean; onRetry: () => void }) {
  if (isUpstream(error)) {
    return <UpstreamError detail={errorMessage(error, "")} onRetry={onRetry} retrying={loading} testId="g1e-detail-upstream" />
  }
  const notFound = isNotFound(error)
  return (
    <Card className="p-5" role="alert" data-testid="g1e-detail-load-error">
      <p className="font-medium text-primary">
        {notFound ? "This run doesn't exist." : "Couldn't load this run."}
      </p>
      {!notFound && <p className={cn("mt-1 text-muted", TYPE.small)}>{errorMessage(error, "")}</p>}
      {!notFound && (
        <Button variant="secondary" size="sm" className="mt-3" onClick={onRetry} disabled={loading} data-testid="g1e-detail-retry">
          Try again
        </Button>
      )}
    </Card>
  )
}

const SUMMARY_SKELETON = (
  <Columns data-testid="g1e-summary-loading" aria-busy="true">
    <Skeleton className="h-36 w-full" />
    <Skeleton className="h-36 w-full" />
  </Columns>
)

export function RunScreen({
  runId, tab: routeTab, onTabChange, onBack, onForbidden, grants, onOpenGrant, onRunLoaded, onOpenRun, initialSelection, initialFixIds,
  questionsRoute, onQuestionsRouteChange, onRunAgain, detailState, readBenchmarks, advisorEnabled = false, linkedPublicationId, linkedFrom,
}: RunScreenProps) {
  const me = useMe()
  const [cancelState, setCancelState] = useState<{ busy: boolean; error: string | null }>({ busy: false, error: null })
  // Set when this screen saw the run going: its end then shows the Done line.
  const [sawRunning, setSawRunning] = useState(false)
  const local = useRunDetail(detailState ? null : runId, onForbidden)
  const { detail, error, loading, load } = detailState ?? local
  const agentNames = useMemo(() => agentNamesOf(detail), [detail])
  const questionLabels = useMemo(
    () => new Map((detail?.questions ?? []).map((q) => [q.question_id, q.question])),
    [detail?.questions],
  )
  const [now, setNow] = useState(() => Date.now())
  const [tab, setTab] = useState<EvalTab>(routeTab ?? DEFAULT_EVAL_TAB)
  const [selection, setSelection] = useState(initialSelection)
  const [fixSelection, setFixSelection] = useState<{ ids: readonly string[]; advisor?: AdvisorFixTarget } | undefined>(
    initialFixIds && { ids: initialFixIds, advisor: linkedPublicationId ? { publicationId: linkedPublicationId, retestRunId: null } : undefined },
  )
  const [returnTo, setReturnTo] = useState<EvalQuestionsRoute | null>(null)
  const fixTrigger = useRef<HTMLElement | null>(null)
  const readQuestionView = useRef<(() => QuestionReading) | null>(null)
  const questionTrigger = useRef<HTMLButtonElement>(null)
  const [reviewTrail, setReviewTrail] = useState<{
    key: string | null
    tab: EvalTab
    questionsRoute: EvalQuestionsRoute
    detour: ResultSelection
    advisor?: { publicationId: string; asker: string }
    scrollY: number
    trigger: HTMLElement | null
  }[]>([])
  const publicationId = publishedId(detail?.publication)
  // Tabs stay mounted. A withheld review in either existing read also rules out Send from the other tabs.
  // Undefined means the tab has never supplied a review; opening Questions alone must not trigger a read.
  const [summaryReview, setSummaryReview] = useState<DisplayedReview | null>()
  const [fixesReview, setFixesReview] = useState<DisplayedReview | null>()
  const assistantKey = advisorEnabled && publicationId && detail?.run.run_id === runId && reviewableRun(detail.run)
    && error == null && !detail.questions.some(question => question.redaction != null)
    && (detail.benchmark_version == null || detail.benchmark_version === detail.run.benchmark_version)
    ? JSON.stringify([runId, publicationId, detail.publication?.policy_version,
      detail.run.benchmark_id, detail.run.benchmark_version, detail.run.eval_principal]) : null
  const canAsk = [summaryReview, fixesReview].every(review => review === undefined ||
    (review != null && review.run === detail?.run && review.publicationId === publicationId
      && review.policyVersion === detail?.publication?.policy_version))
  const [assistant, setAssistant] = useState<{
    open: boolean
    key: string
    question?: AnswerFocus
    fix?: { focusRecommendationId: string; focusRecommendationLabel?: string; retestRunId: string | null }
    origin?: {
      tab: EvalTab
      marker?: string
      question?: string
      view?: QuestionReading
      previousFix?: typeof fixSelection
      scrollY: number
    }
    trigger: HTMLElement
  } | null>(null)
  if (assistant && assistant.key !== assistantKey) setAssistant(null)
  if (reviewTrail.length && reviewTrail[0].key !== assistantKey) setReviewTrail([])
  const [localQuestions, setLocalQuestions] = useState<EvalQuestionsRoute>({})
  const questions = useMemo(() => onQuestionsRouteChange ? questionsRoute ?? {} : localQuestions,
    [onQuestionsRouteChange, questionsRoute, localQuestions])
  const marker = questions.filters?.find((token) => token.startsWith("selection:"))
  const origin = assistant?.origin
  // A review question can itself open Advisor evidence. Browser Back and Forward
  // select the matching visit, including its own authorization and return route.
  const reviewReturn = reviewTrail.find(visit => visit.detour.marker === marker)
  const reviewFilter = reviewReturn?.detour.filter
  const filter = reviewFilter ?? (selection && marker === selection.marker ? selection.filter : null)
  const localReviewPage = reviewFilter != null && questions.questionPage === true && questions.question === reviewFilter.questionIds[0]
  const expiredSelection = marker != null && !filter
  const atOrigin = !expiredSelection && origin?.tab === tab && origin.marker === marker && origin.question === questions.question
  const advisorOpen = assistant != null && assistant.key === assistantKey && assistant.open && canAsk && (!origin || atOrigin)
  const tokens = useMemo(() => questions.filters?.filter((t) => t !== marker) ?? [], [questions.filters, marker])
  const changeQuestions = useCallback((next: EvalQuestionsRoute, replace = false) => {
    if (onQuestionsRouteChange) onQuestionsRouteChange(next, replace)
    else setLocalQuestions(next)
  }, [onQuestionsRouteChange])
  const externalReviewReturn = Boolean(
    initialSelection?.filter.openQuestion &&
    initialSelection.filter.questionIds.length === 1 &&
    marker === initialSelection.marker &&
    questions.question == null,
  )
  // The order J and K step through: the table's, or the selection "Open both" opened.
  const [tableOrder, setTableOrder] = useState<{ order: readonly string[]; changes: ReadonlyMap<string, Exclude<ChangeState, null>> | null }>({ order: NO_ORDER, changes: null })
  const [stepOrder, setStepOrder] = useState<readonly string[] | null>(null)
  const trigger = useRef<HTMLElement | null>(null)
  const [baselineState, setBaselineState] = useState<{ saving: boolean; error: string | null }>({ saving: false, error: null })
  // The question the Path map replays; null replays its default.
  const [mapQuestion, setMapQuestion] = useState<string | null>(null)

  // Apply history's tab and question together. One render with the previous tab and no
  // question would unmount the answer (including unsaved edits) on browser Forward.
  const [previousRouteTab, setPreviousRouteTab] = useState(routeTab)
  if (previousRouteTab !== routeTab) {
    setPreviousRouteTab(routeTab)
    setTab(routeTab ?? DEFAULT_EVAL_TAB)
  }

  const selectTab = useCallback((next: EvalTab) => {
    setTab(next)
    onTabChange?.(next)
  }, [onTabChange])

  const openFixes = useCallback((ids?: readonly string[], advisor?: AdvisorFixTarget) => {
    setFixSelection(ids && { ids, advisor })
    setReturnTo(questions.question && tab === "questions" ? questions : null)
    fixTrigger.current = document.activeElement instanceof HTMLElement ? document.activeElement : null
    selectTab("recommendations")
  }, [questions, tab, selectTab])

  // Preserve the question (including any unsaved expectation) for this detour only.
  // Browser Back and the in-card return link both arrive at the same mounted control.
  const backAtAnswer = returnTo != null && tab === "questions" && questions.question === returnTo.question
  // Forward can supply an empty Questions route one render before the new tab takes effect.
  if (previousRouteTab === routeTab && tab !== "recommendations" && !backAtAnswer && (returnTo != null || fixSelection != null)) {
    setReturnTo(null)
    setFixSelection(undefined)
  }
  useEffect(() => {
    if (backAtAnswer && !advisorOpen) fixTrigger.current?.focus()
    else if (tab !== "recommendations") fixTrigger.current = null
  }, [tab, backAtAnswer, advisorOpen])

  const loadedRun = detail?.run ?? null
  useEffect(() => { if (loadedRun != null) onRunLoaded?.(loadedRun) }, [loadedRun, onRunLoaded])
  const endedHere = sawRunning && (loadedRun?.status === "succeeded" || loadedRun?.status === "partial")
  // The baseline: the panel's "was right in …" once a question opens, and the Done line's change.
  const baselineLoad = useBaselineRun(questions.question || endedHere ? loadedRun : null, NO_RUNS, onForbidden, detail?.baseline_run)

  const openId = tab === "questions" && !expiredSelection
    ? questions.question ?? (externalReviewReturn ? initialSelection!.filter.questionIds[0] : null)
    : null
  // Lane M24d (the your verdicts on this run, read once while the Questions tab shows, so
  // the table and the panel take the one rule (yours decides where you gave one). Unread, the judges' show.
  const [verdictsLoad, retryVerdicts] = useLoad((tab === "questions" || returnTo) && loadedRun != null && isTerminalStatus(loadedRun.status) ? `verdicts:${runId}` : null,
    () => built(listGenieOneEvalRunVerdicts(runId)), onForbidden)
  const [recorded, setRecorded] = useState<Record<string, "right" | "wrong">>({})
  // A saved review belongs to the observation, even after the question is closed and reopened.
  const bulk = verdictsLoad.status === "ready" && verdictsLoad.data.run_id === runId ? verdictsLoad.data : null
  const unread = !bulk && verdictsLoad.status !== "loading"
  const yours = useMemo(() => bulk || Object.keys(recorded).length
    ? yourVerdicts(runId, bulk?.verdicts ?? [], recorded) : null, [runId, bulk, recorded])
  const onVerdictRecorded = useCallback((ref: string, verdict: "right" | "wrong") => {
    setRecorded((prev) => ({ ...prev, [ref]: verdict }))
  }, [])
  const order = stepOrder ?? tableOrder.order
  const onOrder = useCallback((next: readonly string[], changes: ReadonlyMap<string, Exclude<ChangeState, null>> | null) =>
    setTableOrder({ order: next, changes }), [])
  const openInPanel = useCallback((id: string, from: HTMLElement | null, within: readonly string[]) => {
    trigger.current = from
    const sameAsTable = within.length === tableOrder.order.length && within.every((q, i) => q === tableOrder.order[i])
    setStepOrder(sameAsTable ? null : within)
    // NIGHT-1 a row opens its question's full view, a history entry of its own, so Back
    // and the crumb's Questions return to the list; "Open both" (a selection to step through, no row trigger) keeps the panel.
    changeQuestions({ ...questions, question: id, questionPage: from != null })
  }, [changeQuestions, questions, tableOrder.order])
  const step = useCallback((delta: number) => {
    if (openId == null) return
    const at = order.indexOf(openId)
    const next = at < 0 ? null : order[at + delta]
    if (next != null) changeQuestions({ ...questions, question: next }, true)
  }, [openId, order, questions, changeQuestions])
  // RunTabs keeps the queue mounted. Restore its control on either kind of
  // Back, without taking focus from someone who has already moved on.
  const previousReview = useRef<typeof reviewReturn>(undefined)
  useEffect(() => {
    const saved = previousReview.current
    previousReview.current = localReviewPage && tab === "questions" ? reviewReturn : undefined
    if (!saved || saved === reviewReturn || saved.key !== assistantKey || tab !== saved.tab) return
    if (tab === "questions" && (saved.questionsRoute.question !== questions.question ||
      saved.questionsRoute.filters?.find(token => token.startsWith("selection:")) !== marker)) return
    const { trigger: opener, scrollY } = saved
    if (saved.advisor) {
      window.scrollTo?.(0, scrollY)
      return
    }
    const frame = requestAnimationFrame(() => {
      const active = document.activeElement
      if (!opener?.isConnected || opener.closest("[hidden], [inert]")) return
      if (active && active !== document.body && !active.matches("h1")) return
      window.scrollTo(0, scrollY)
      opener.focus({ preventScroll: true })
    })
    return () => cancelAnimationFrame(frame)
  }, [reviewReturn, tab, localReviewPage, assistantKey, questions.question, marker])
  // Focus goes back to the closed question's row (J and K may have moved past the one that opened
  // it, and Open both or a link has none), else the opener, else the search box.
  const closePanel = useCallback(() => {
    setStepOrder(null)
    // The router pushed this exact selection in one step. Two separate route
    // updates would put its temporary filter back on Fixes and lose the sort.
    if (externalReviewReturn || (localReviewPage && onQuestionsRouteChange)) {
      if (typeof window !== "undefined" && window.history.length > 1) {
        window.history.back()
      } else {
        onBack()
      }
      return
    }
    if (reviewReturn && localReviewPage) {
      const saved = reviewReturn
      setReviewTrail(trail => trail.slice(0, trail.indexOf(saved)))
      changeQuestions(saved.questionsRoute)
      selectTab(saved.tab)
      return
    }
    changeQuestions({ filters: questions.filters, sort: questions.sort })
    const closed = openId
    const back = trigger.current
    trigger.current = null
    requestAnimationFrame(() => {
      const row = [...document.querySelectorAll<HTMLElement>("[data-testid='g1e-q-row']")]
        .find((r) => r.getAttribute("data-question-id") === closed)
      const target = row?.querySelector<HTMLElement>("[data-open]")
        ?? (back?.isConnected ? back : null)
        ?? document.querySelector<HTMLElement>("[data-testid='g1e-q-search']")
      target?.focus()
    })
  }, [changeQuestions, externalReviewReturn, localReviewPage, onQuestionsRouteChange, onBack, openId, questions.filters, questions.sort, reviewReturn, selectTab])
  // The Path map's Open the question: Questions with that question in the panel.
  const openQuestion = useCallback((id: string) => {
    trigger.current = null
    setStepOrder(null)
    setTab("questions")
    changeQuestions({ question: id, questionPage: false })
    if (!onQuestionsRouteChange) onTabChange?.("questions")
  }, [changeQuestions, onQuestionsRouteChange, onTabChange])
  // M2 (pre-walk review 2): the panel closes first, so the Path map isn't left behind it.
  const openOnMap = useCallback((id: string) => {
    setStepOrder(null)
    trigger.current = null
    changeQuestions({ filters: questions.filters, sort: questions.sort })
    setMapQuestion(id)
    selectTab("pathmap")
  }, [changeQuestions, questions.filters, questions.sort, selectTab])
  const togglePage = useCallback(() => changeQuestions({ ...questions, questionPage: !questions.questionPage }), [changeQuestions, questions])
  // The workspace's list: the run's questions in the order J and K step through, else the run's own order.
  const workspaceQuestions = useMemo(() => {
    const all = detail?.questions ?? []
    const byId = new Map(all.map((q) => [q.question_id, q]))
    const inOrder = order.flatMap((id) => byId.get(id) ?? [])
    if (inOrder.length > 0) return inOrder
    // a table that reported no match (a filter nothing passes) never widens the workspace to
    // every question: it holds the question it opened. Only a table that hasn't reported yet falls back to the run's.
    if (order !== NO_ORDER) {
      const opened = openId == null ? undefined : byId.get(openId)
      return opened ? [opened] : []
    }
    return all
  }, [detail, order, openId])
  const openInWorkspace = useCallback((id: string) => changeQuestions({ ...questions, question: id, questionPage: true }, false),
    [changeQuestions, questions])
  const onPrev = useCallback(() => step(-1), [step])
  const onNext = useCallback(() => step(1), [step])

  const polling = detail != null && !isTerminalStatus(detail.run.status)
  const { progress, failures, updatedAt, forbidden, error: progressError } = useRunProgress(runId, polling, () => { void load() })
  if (polling && !sawRunning) setSawRunning(true)
  const stopped = loadedRun?.status === "failed" || loadedRun?.status === "cancelled"
  const stoppedCounts = useStoppedCounts(runId, stopped, progress)

  const cancelRun = async () => {
    setCancelState({ busy: true, error: null })
    try {
      await cancelGenieOneEvalRun(runId)
      setCancelState({ busy: false, error: null })
      await load()
    } catch (err) {
      if (isForbidden(err)) return onForbidden()
      setCancelState({ busy: false, error: errorMessage(err, "Couldn't cancel the run.") })
    }
  }

  useEffect(() => { if (forbidden) onForbidden() }, [forbidden, onForbidden])

  useEffect(() => {
    if (!polling) return
    const id = setInterval(() => setNow(Date.now()), 1000)
    return () => clearInterval(id)
  }, [polling])

  const openQuestions = useCallback((next?: QuestionFilter, advisor?: { publicationId: string; asker: string }) => {
    const exact = next && resultSelection(next)
    setStepOrder(null)
    if (next?.openQuestion && next.questionIds.length === 1 && exact) {
      const visit = {
        key: assistantKey,
        tab,
        questionsRoute: questions,
        detour: exact,
        advisor,
        scrollY: typeof window !== "undefined" ? window.scrollY : 0,
        trigger: document.activeElement instanceof HTMLElement ? document.activeElement : null,
      }
      setReviewTrail(trail => reviewReturn ? [...trail.slice(0, trail.indexOf(reviewReturn) + 1), visit] : [visit])
      setTab("questions")
      changeQuestions({ filters: [exact.marker], question: next.questionIds[0], questionPage: true })
      if (!onQuestionsRouteChange) onTabChange?.("questions")
      return
    }
    setSelection(exact)
    setReviewTrail([])
    setTab("questions")
    changeQuestions(exact ? { filters: [exact.marker] } : {})
    if (!onQuestionsRouteChange) onTabChange?.("questions")
  }, [assistantKey, changeQuestions, onQuestionsRouteChange, onTabChange, questions, reviewReturn, tab])
  const openFixQuestions = useCallback((id: string, next?: QuestionFilter) => {
    if (id !== runId) return onOpenRun?.(id, next ? { filter: next } : undefined)
    openQuestions(next)
  }, [runId, onOpenRun, openQuestions])

  const setAsBaseline = async () => {
    setBaselineState({ saving: true, error: null })
    try {
      await setGenieOneEvalRunAsBaseline(runId)
      setBaselineState({ saving: false, error: null })
      await load()
    } catch (err) {
      if (isForbidden(err)) return onForbidden()
      setBaselineState({ saving: false, error: errorMessage(err, "Couldn't set this run as the baseline.") })
    }
  }

  if (detail == null) {
    if (loading) {
      return (
        <div className="space-y-4" data-testid="g1e-detail" data-state="loading" aria-busy="true">
          <Skeleton className="h-8 w-2/3" />
          <Skeleton className="h-4 w-1/3" />
          {SUMMARY_SKELETON}
        </div>
      )
    }
    return (
      <div className="space-y-4" data-testid="g1e-detail" data-state="failed">
        <button type="button" onClick={onBack} className="inline-flex items-center gap-1 text-muted hover:text-primary" data-testid="g1e-detail-back">
          <ArrowLeft className="h-4 w-4" aria-hidden />
          Back
        </button>
        <LoadError error={error} loading={loading} onRetry={() => void load()} />
      </div>
    )
  }

  const { run } = detail
  const linked = localReviewPage ? reviewReturn?.advisor?.publicationId : linkedPublicationId
  if (linked != null && (!assistantKey || publicationId !== linked || error != null)) {
    return (
      <Card className="space-y-2 p-4" data-testid="g1e-linked-result-unavailable">
        <p role="alert">This saved result is no longer available. Go back to check the current review.</p>
        <Button size="sm" onClick={closePanel}>Back to review</Button>
      </Card>
    )
  }
  // Until the stored run is terminal, the latest poll is the fresher status.
  const status = progress && !isTerminalStatus(run.status) ? progress.status : run.status
  const running = !isTerminalStatus(status)
  const finished = status === "succeeded" || status === "partial"
  const runHead = tab === "overview" || running
  const isBaseline = run.baseline?.run_id === run.run_id
  const jobRunUrl = detail.job_run_url ?? progress?.job_run_url ?? null
  // Lane H1b (3 L3-29): a benchmark run names its version as the breadcrumb does, from benchmark_version
  // alone; a run with no version yet shows none, never a dash.
  const headVersion = run.benchmark_version != null ? `benchmark v${run.benchmark_version}`
    : versionText(run) === "–" ? null : versionText(run)
  // A stop reads in words, with the counts when they could be read; never the stored error.
  const stop = stopTextOf({
    status,
    error: detail.error,
    asks_done: stoppedCounts?.asks_done ?? null,
    asks_total: stoppedCounts?.asks_total ?? null,
    graded: stoppedCounts?.graded ?? null,
  }, me)
  const done = endedHere && finished
    ? doneText(run, arrowPoints(run, baselineLoad.status === "ready" ? baselineLoad.data : null))
    : null
  // The panel opens once the run's results are in, from a row or from the URL.
  const away = tab === "recommendations" && returnTo != null
  const panelId = !running && isTerminalStatus(run.status) ? (away ? returnTo.question : openId) : null
  const asPage = away ? returnTo.questionPage === true : (questions.questionPage === true || externalReviewReturn)
  const pageOpen = !away && panelId != null && asPage
  // Each Advisor click starts a fresh visit, even to the same attempt. A Fixes detour keeps the visit and its edits.
  const pageMarker = away ? returnTo.filters?.find(t => t.startsWith("selection:")) : marker
  const pageVisit = away ? reviewTrail.find(visit => visit.detour.marker === pageMarker) : reviewReturn
  const pageSelection = pageVisit?.detour ?? (initialSelection?.marker === pageMarker ? initialSelection : null)
  const pageFilter = pageSelection?.filter ?? filter
  const linkedAsker = pageSelection && pageFilter?.questionIds[0] === panelId
    ? pageVisit ? pageVisit.advisor?.asker : linkedPublicationId ? "base" : undefined
    : undefined
  const askingRuns = detail.asking_runs ?? []
  const persona = run.personas?.find(role => `persona:${role.persona_id}` === assistant?.question?.asker)
  const routine = run.status === "succeeded" && askingRuns.length > 0 && askingRuns.every((r) =>
    r.asking_run_id && r.status === "succeeded" && !r.error && r.history?.status !== "not_cleared")
  const answerContext = {
    runId, stopped: status !== "succeeded", evalIdentity: run.eval_identity,
    askingGroupId: primaryAskingGroupId(askingRuns), askingGroupName: run.eval_principal_name ?? null,
    runPersonas: run.personas, onForbidden, onOpenFixes: openFixes, onOpenFix: (id: string) => openFixes([id]),
  }

  const tableSkeleton = <Skeleton className="h-24 w-full" data-testid="g1e-detail-results-loading" />

  const renderPanel = (panel: EvalTab) => {
    if (running) {
      // Recommendations and Report have their own running text (ux-spec, A-10).
      if (panel === "recommendations") return <p className="text-secondary" data-testid="g1e-detail-recommendations-pending">{FIXES_PENDING_TEXT}</p>
      if (panel === "report") return <p className="text-secondary" data-testid="g1e-detail-report-pending">{REPORT_WRITING_LINE}</p>
      return <p className="text-secondary" data-testid="g1e-detail-results-pending">{RESULTS_PENDING_TEXT}</p>
    }
    // The poll says the run ended, and its results are loading (or failed to:
    // the load error shows above the tabs, on every tab).
    const resultsLoaded = isTerminalStatus(run.status)
    if (panel === "overview") {
      if (!resultsLoaded) return SUMMARY_SKELETON
      return (
        <Suspense fallback={SUMMARY_SKELETON}>
          <DisplayedReviewContext value={advisorEnabled ? setSummaryReview : null}>
            <RunSummaryPanel
              detail={detail}
              onForbidden={onForbidden}
              onOpenQuestions={openQuestions}
              onOpenTab={(next) => next === "questions" ? openQuestions() : selectTab(next)}
              onOpenRun={onOpenRun}
              grants={grants}
              onOpenGrant={onOpenGrant}
            />
          </DisplayedReviewContext>
        </Suspense>
      )
    }
    if (panel === "questions") {
      if (!resultsLoaded) return tableSkeleton
      if (expiredSelection) return (
        <Card className="space-y-2 p-4">
          <p role="status">This selection is no longer available. Reopen the count from the results or view all answers.</p>
          <Button size="sm" data-testid="g1e-show-all-answers" onClick={() => openQuestions()}>View all answers</Button>
        </Card>
      )
      return (
        <Suspense fallback={tableSkeleton}>
          {unread && !pageOpen && (
            <p role="status" className="text-secondary">Couldn't load your reviews. Showing this run's results.{" "}
              <Button size="sm" variant="link" onClick={retryVerdicts}>Try again</Button>
            </p>
          )}
          <QuestionsTable
            detail={detail}
            tokens={tokens}
            sort={sortOf(questions.sort)}
            openId={openId}
            active={tab === "questions" && !questions.questionPage}
            onRouteChange={(next) => changeQuestions({
              ...questions,
              filters: marker ? [marker, ...(next.filters ?? [])] : next.filters,
              sort: next.sort === "attention" ? undefined : next.sort,
            })}
            onOpen={openInPanel}
            onOrder={onOrder}
            idsFilter={filter}
            onClearIdsFilter={() => changeQuestions({ ...questions, filters: tokens })}
            onOpenFixes={openFixes}
            onForbidden={onForbidden}
            grants={grants}
            onOpenGrant={onOpenGrant}
            yours={yours}
          />
        </Suspense>
      )
    }
    const textSkeleton = <Skeleton className="h-40 w-full" data-testid={`g1e-detail-${panel}-loading`} />
    if (!resultsLoaded) return textSkeleton
    if (panel === "pathmap") {
      return (
        <Suspense fallback={<div aria-busy="true"><span className="sr-only">{EVAL_TAB_LABEL.pathmap}</span>{textSkeleton}</div>}>
          <PathMapTab
            runId={runId}
            detail={detail}
            stopped={status !== "succeeded"}
            questionId={mapQuestion}
            onQuestionChange={setMapQuestion}
            onOpenQuestion={openQuestion}
            onOpenFix={() => openFixes()}
            onOpenFixes={openFixes}
            onOpenQuestions={openQuestions}
            onForbidden={onForbidden}
          />
        </Suspense>
      )
    }
    if (panel === "recommendations") {
      const target = tab === "recommendations" ? fixSelection : undefined
      return (
        <DisplayedReviewContext value={advisorEnabled ? setFixesReview : null}>
          <FixesForRun run={run} agentNames={agentNames} onOpenQuestions={openFixQuestions} onForbidden={onForbidden}
            targetIds={target?.ids} advisorTarget={target?.advisor}
            advisorPublication={detail.publication}
            onAskAboutFix={assistantKey && canAsk ? (focusRecommendationId, trigger, retestRunId) => {
              // The card's accessible heading is display-only. Only the typed selection identifies the fix.
              const heading = trigger.closest('[role="article"]')?.getAttribute("aria-labelledby")
              const focusRecommendationLabel = heading ? document.getElementById(heading)?.title : undefined
              setAssistant({ open: true, key: assistantKey, fix: { focusRecommendationId, focusRecommendationLabel, retestRunId }, trigger })
            } : undefined}
            onBackToQuestion={returnTo ? () => {
              setTab("questions")
              changeQuestions(returnTo)
              if (!onQuestionsRouteChange) onTabChange?.("questions")
            } : undefined} />
        </DisplayedReviewContext>
      )
    }
    return (
      <Suspense fallback={textSkeleton}>
        <ReportTab run={run} baselineRun={detail.baseline_run} agentNames={agentNames} onForbidden={onForbidden} />
      </Suspense>
    )
  }

  return (
    <div className="g1e-review-host min-w-0" data-testid="g1e-detail" data-state={running ? "running" : status}>
      <div className="min-w-0 space-y-4">
      <div>
        {/* The frames give Summary (and a run still running) the run's header; every other tab its own. */}
        {runHead ? (
          <PageHead
            title={runLabel(run.started_at)}
            status={<RunStatusPill status={status} word={statusWords(status, run)} data-testid="g1e-run-status" />}
            titleTestId="g1e-detail-title"
            actions={finished ? (
              <>
                {!isBaseline && !isRetest(run) && (
                  <Button variant="secondary" size="sm" onClick={() => void setAsBaseline()} disabled={baselineState.saving} data-testid="g1e-detail-set-baseline">
                    {baselineState.saving ? "Setting…" : "Set as baseline"}
                  </Button>
                )}
                {assistantKey && canAsk && summaryReview && (
                  <Button
                    variant="secondary"
                    size="sm"
                    onClick={(e) => setAssistant({ open: true, key: assistantKey, trigger: e.currentTarget })}
                    data-testid="g1e-ask-about-run"
                  >
                    Ask about this run
                  </Button>
                )}
                <Button variant="secondary" size="sm" onClick={() => selectTab("report")} data-testid="g1e-detail-export">Export</Button>
              </>
            ) : running ? (
              <Button variant="secondary" size="sm" onClick={() => void cancelRun()} disabled={cancelState.busy} data-testid="g1e-detail-cancel">
                {cancelState.busy ? "Cancelling…" : "Cancel run"}
              </Button>
            ) : undefined}
            subtitle={(
              <>
                {headVersion != null && <><span data-testid="g1e-detail-version">{headVersion}</span>{" · "}</>}
                <span data-testid="g1e-detail-size">{runSizeText(run)}</span>
                {" · "}started by {personText(run.triggered_by, me)}
                {jobRunUrl && (
                  <>
                    {" · "}
                    <a href={safeHref(jobRunUrl) ?? undefined} target="_blank" rel="noopener noreferrer" className="text-accent underline underline-offset-4">
                      Job run (opens new tab)
                    </a>
                  </>
                )}
              </>
            )}
            subtitleTestId="g1e-detail-sub"
          />
        ) : !pageOpen ? (
          <PageHead title={EVAL_TAB_LABEL[tab]} titleTestId="g1e-detail-title" />
        ) : null}
        {cancelState.error && <p className="mt-1 text-danger-foreground" role="alert" data-testid="g1e-detail-cancel-error">{cancelState.error}</p>}
        {baselineState.error && <p className="mt-1 text-danger-foreground" role="alert" data-testid="g1e-detail-set-baseline-error">{baselineState.error}</p>}
        <MlflowLine run={run} className="mt-1" />
      </div>

      {stop && (
        <Card
          className={status === "failed" ? "border-danger p-5" : "p-5"}
          data-testid={status === "failed" ? "g1e-detail-failed" : "g1e-detail-cancelled"}
          role={status === "failed" ? "alert" : "status"}
        >
          <p className="font-medium text-primary" data-testid="g1e-stop-title">{stop.title}</p>
          {stop.detail && <p className="mt-1 text-secondary" data-testid="g1e-detail-history-error">{stop.detail}</p>}
          <div className="mt-2 flex flex-wrap items-center gap-3">
            {stop.runAgain && onRunAgain && (
              <Button size="sm" onClick={() => onRunAgain(run)} data-testid="g1e-stop-run-again">Run again</Button>
            )}
            {jobRunUrl && (
              <a href={safeHref(jobRunUrl) ?? undefined} target="_blank" rel="noopener noreferrer" className="text-accent underline-offset-4 hover:underline">
                Open the job run (new tab)
              </a>
            )}
          </div>
        </Card>
      )}

      {done && (
        <p className="text-primary" role="status" data-testid="g1e-run-done">
          {done}
          {tab !== "overview" && (
            <>
              {" · "}
              <button type="button" className="text-accent underline-offset-4 hover:underline" onClick={() => selectTab("overview")} data-testid="g1e-run-done-open">Open results</button>
            </>
          )}
        </p>
      )}

      {!running && detail.asks_failed > 0 && (
        <div className={cn("flex items-start gap-2 border border-warning bg-warning/10 p-3 text-warning-foreground", RADIUS.card)} data-testid="g1e-detail-partial" role="status">
          <AlertTriangle className="mt-0.5 h-4 w-4 flex-shrink-0" aria-hidden />
          <span>{partialBannerText(detail)} Affected questions are marked "repeats errored".</span>
        </div>
      )}
      {/* FD-17 (api 1.183): the run's Genie One target, when it switched to the API after the MCP route refused. */}
      <RunTargetNote target={detail.target} />
      {/* ADR-118 (ID-2 item 5): each asking run, its status, its page link where it's shown, and its error in words. */}
      {routine ? (
        <details className="text-secondary">
          <summary className="cursor-pointer text-accent">Run details</summary>
          <AskingRuns runs={askingRuns} />
        </details>
      ) : <AskingRuns runs={askingRuns} />}

      {running && isUpstream(progressError) && (
        <UpstreamError detail={errorMessage(progressError, "")} note="Retrying automatically." testId="g1e-detail-progress-upstream" />
      )}
      {running && progress && (
        <RunInProgress
          progress={progress}
          run={run}
          now={now}
          stale={isLostContact(failures)}
          updatedSecondsAgo={updatedAt != null ? Math.max(0, Math.round((now - updatedAt) / 1000)) : null}
        />
      )}
      {running && !progress && (
        <Card className="p-5" data-testid="g1e-detail-progress-loading" aria-busy="true">
          {isLostContact(failures)
            ? <p className="text-secondary">Lost contact, retrying</p>
            : <Skeleton className="h-16 w-full" />}
        </Card>
      )}

      {/* A failed GET /runs/{run_id} after the first load, on every tab (review r1 P1). */}
      {error != null && <LoadError error={error} loading={loading} onRetry={() => void load()} />}

      {tab === "recommendations" && fixSelection?.advisor && (origin || linkedPublicationId) && (
        <Button type="button" size="sm" variant="ghost" data-testid="g1e-fix-back-review" onClick={() => {
          if (!origin) {
            if (window.history.length > 1) window.history.back()
            else onBack()
            return
          }
          setFixSelection(origin.previousFix)
          if (origin.tab === "questions" && returnTo) {
            setTab("questions")
            changeQuestions(returnTo)
          } else if (origin.tab !== tab) selectTab(origin.tab)
          if (assistant) setAssistant({ ...assistant, open: true })
          requestAnimationFrame(() => window.scrollTo(0, origin.scrollY))
        }}>Back to {origin ? "review" : linkedFrom ?? "review"}</Button>
      )}
      {/* As a page the panel replaces the tabs; they stay mounted, so the table keeps its state. */}
      <div className={pageOpen ? "hidden" : undefined} data-page-hidden={pageOpen || undefined}>
        <RunTabs
          tabs={EVAL_TABS}
          active={tab}
          onChange={(next) => {
            // A direct tab choice opens the list, not a previous question's suggestion.
            setReturnTo(null)
            setFixSelection(undefined)
            selectTab(next)
          }}
          disabledReason={running ? RESULTS_PENDING_TEXT : null}
          renderPanel={renderPanel}
        />
      </div>

      {panelId && (
        <div hidden={away}>
          {asPage ? (
            <QuestionPage
              key={linkedAsker == null ? runId : `${runId}:${pageMarker}`}
              {...answerContext}
              run={run}
              readBenchmarks={readBenchmarks}
              questionId={panelId}
              questions={workspaceQuestions}
              onOpenQuestion={openInWorkspace}
              onBack={closePanel}
              linkedAsker={linkedAsker}
              backLabel={externalReviewReturn && linkedPublicationId ? `Back to ${linkedFrom ?? "review"}` :
                localReviewPage && reviewReturn?.advisor ? "Back to review" :
                (localReviewPage || externalReviewReturn) ? "Back to Fixes" : undefined}
              initialTurn={pageFilter?.turn ?? null}
              initialRepeat={pageFilter?.repeat ?? null}
              initialSection={pageFilter?.focusSection ?? null}
              runVerdicts={bulk}
              recordedVerdicts={recorded}
              verdictsUnread={unread}
              onRetryVerdicts={retryVerdicts}
              onVerdictRecorded={onVerdictRecorded}
              advisorPublication={detail.publication}
              advisorOpen={advisorOpen}
              advisorOpener={advisorOpen && assistant.question ? { focus: assistant.question, ref: questionTrigger } : undefined}
              readView={assistantKey ? readQuestionView : undefined}
              resumeView={atOrigin ? origin.view : undefined}
              onAskAboutQuestion={assistantKey && canAsk ? (question, trigger) => setAssistant({
                open: true, key: assistantKey, question, trigger,
              }) : undefined}
              pathMap={QuestionPathMap}
            />
          ) : (
            <Suspense fallback={null}>
              <QuestionPanel
                {...answerContext}
                questionId={panelId}
                position={order.includes(panelId) ? { index: order.indexOf(panelId) + 1, total: order.length } : null}
                change={tableOrder.changes?.get(panelId) ?? null}
                baselineLabel={baselineLoad.status === "ready" ? runLabel(baselineLoad.data.started_at).replace(/^Run of/, "the run of") : null}
                page={pageOpen}
                onPrev={onPrev}
                onNext={onNext}
                onClose={closePanel}
                onTogglePage={togglePage}
                scope={run.scope_id != null && run.scope_version != null ? { id: run.scope_id, version: run.scope_version } : null}
                grants={grants}
                onOpenGrant={onOpenGrant}
                onOpenMap={openOnMap}
                mine={yours?.get(panelId) ?? null}
              />
            </Suspense>
          )}
        </div>
      )}
      </div>

      {assistantKey && assistant?.key === assistantKey && (
        <Suspense fallback={null}>
          <RunAssistant
            key={assistantKey}
            open={advisorOpen}
            context={{
              runId: run.run_id,
              publicationId,
              benchmarkId: run.benchmark_id,
              benchmarkName: run.question_set_name,
              benchmarkVersion: run.benchmark_version,
              runLabel: runLabel(run.started_at),
              askingGroupName: persona ? persona.role_group : run.eval_principal_name,
              personaName: persona?.name,
              isPartial: run.status === "partial" || summaryReview?.isPartial || fixesReview?.isPartial,
              fixCoverageUnknown: [summaryReview, fixesReview].some(r => r && !r.isPartial && r.hasFixes == null),
              ...assistant.question,
              ...assistant.fix,
              focusQuestionLabel: assistant.question ? questionLabels.get(assistant.question.focusQuestionId) : null,
            }}
            returnFocusTo={assistant.question ? questionTrigger : assistant.trigger}
            onClearFocus={() => setAssistant({ open: true, key: assistantKey, trigger: assistant.trigger })}
            onClose={() => setAssistant({ ...assistant, open: false })}
            onOpenDestination={(dest, source) => {
              const sameTabFix = tab === "recommendations" && dest.kind === "suggestion"
              setAssistant({ ...assistant, open: !sameTabFix, origin: {
                tab, marker, question: questions.question, view: readQuestionView.current?.(),
                previousFix: fixSelection, scrollY: window.scrollY,
              } })
              if (dest.kind === "suggestion" && dest.recommendation_id) {
                openFixes([dest.recommendation_id], source)
                return
              }
              if (dest.question_id) {
                const focusSection = dest.kind === "sources" ? "sources" : dest.kind === "ground_truth" ? "ground_truth" : "answer"
                openQuestions({
                  label: dest.label,
                  questionIds: [dest.question_id],
                  openQuestion: true,
                  focusSection,
                  repeat: dest.repeat_num ?? undefined,
                  turn: dest.turn_num ?? undefined,
                }, { publicationId: source.publicationId, asker: source.asker })
              }
            }}
          />
        </Suspense>
      )}
    </div>
  )
}
