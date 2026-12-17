/**
 * Fixes (ux-spec Screen 10): one run's fixes, grouped by owner or
 * by cause, with the cumulative pipeline, Mark applied, Retest now, every
 * verdict, and Export list. The run's Fixes tab and the set's Fixes tab show
 * this list, and the scope's Fixes tab its scope mode (every finished
 * run's fixes); benchmark fixes sit apart and never enter the pipeline.
 */
import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from "react"
import type { KeyboardEvent } from "react"
import { Button } from "@/components/ui/button"
import { cn } from "@/lib/utils"
import { listGenieOneEvalOwnerEntries, markGenieOneEvalRecommendationApplied } from "@/lib/api"
import { FIX_WITHHELD_TEXT, NO_AGENT_NAMES, givenAgentNames, plainErrorWords, isForbidden, isWithheldFix, recommendationTitle, saveTextFile, type AgentNames } from "@/lib/genie-one-eval"
import { fixCounts, flatRecommendations, groupOfRef, runLabel } from "@/lib/genie-one-eval-v2"
import type { SetGroup } from "@/lib/genie-one-eval-v2"
import {
  FIXES_PENDING_TEXT,
  MARKED_APPLIED_TEXT,
  PARTIAL_FIXES_TEXT,
  awaitingFixes,
  fixesCsv,
  fixesMarkdown,
  fixQuestionIds,
  fixStateOf,
  groupFixes,
  guardRunOf,
  isBenchmarkFix,
  knownSlotValues,
  liveDomainOwners,
  mergeFixes,
  newestOfEachFix,
  retestBatch,
} from "@/lib/genie-one-eval-fixes"
import type { GroupMode } from "@/lib/genie-one-eval-fixes"
import { useRunProgress } from "@/hooks/useRunProgress"
import type { QuestionFilter } from "@/components/genie-one-eval/QuestionTable"
import type { NotBuiltOr } from "@/lib/api"
import type { FixState, Recommendation, RunRecommendations, RunSummary } from "@/types"
import { Markdown } from "../Markdown"
import { useLoad, type Load } from "../results/useLoad"
import { useDisplayedReview } from "../results/displayed-review"
import { MismatchedRun, runRecommendations } from "./run-recommendations"
import { useMe } from "../shell/useMe"
import { FixCard } from "./FixCard"
import { currentOwner, useFixDestination } from "./FixDestination"
import { Review } from "./Review"
import { ReviewCoverageBanner, ReviewQueue } from "./ReviewQueue"
import { fixesAndReviewSummary } from "./review-copy"
import type { FixCardProps } from "./FixCard"
import { RetestDialog } from "./RetestDialog"
import { Card } from "../shell/visual"
import { RADIUS, TYPE } from "../shell/visual-tokens"

export const FIXES_PRINT_ROOT = "g1e-fixes-print"

const GOING: ReadonlySet<RunSummary["status"]> = new Set(["queued", "running"])

export interface FixesProps {
  /** The run whose fixes these are. */
  run: RunSummary
  targetIds?: readonly string[]
  onBackToQuestion?: () => void
  /** Run-only entry starts its comparison reads in parallel. */
  retestReady?: boolean
  recommendations?: [Load<RunRecommendations>, () => void]
  /** The newest runs, as Home lists them: retests, befores and the must-never-break run. */
  runs: readonly RunSummary[]
  groups: readonly SetGroup[]
  /** The set tab's line naming the run the list comes from; the run tab has none. */
  fromLine?: string
  onOpenQuestions: (runId: string, filter?: QuestionFilter) => void
  /** A retest started: the run lists should reload behind what is shown. */
  onRunsChanged: () => void
  /** Optional (Chat request l): each recommendation Mark applied recorded, once every member of the card has landed. Screens passes none. */
  onMarkedApplied?: (rec: Recommendation) => void
  onForbidden: () => void
  /** Agents and Pages by their cited names (`agentNamesOf`), when the response gives none; one without a name reads "this agent" or "this Page". */
  agentNames?: AgentNames
  /**
   * Scope mode: the scope's finished runs, newest first, `run` the newest of them. The list is all their fixes,
   * each from the newest run that proposed it, each card naming its run; a run still grading is left out until it's done.
   */
  scopeRuns?: readonly RunSummary[]
  /** Task 6A.5: quiet contextual review assistant trigger for one fix proposal (optional). */
  onAskAboutFix?: FixCardProps["onAskAboutFix"]
}

/** A scope's runs' recommendations as one response: the graded runs' groups, newest run first; ready once any is. */
type ScopeRecommendations = RunRecommendations & { unreadRuns?: RunSummary[]; pendingRuns?: RunSummary[] }

async function scopeRecommendations(runs: readonly RunSummary[]): Promise<NotBuiltOr<ScopeRecommendations>> {
  // One run that can't be read leaves the others' fixes listed and is named; only when every run
  // fails does the list fail, with the first run's error. A 403 still goes to the no-access state.
  const settled = await Promise.allSettled(runs.map((r) => runRecommendations(r.run_id)))
  const forbidden = settled.find((s) => s.status === "rejected" && isForbidden(s.reason))
  if (forbidden && forbidden.status === "rejected") throw forbidden.reason
  const replies = settled.flatMap((s) => (s.status === "fulfilled" ? [s.value] : []))
  if (replies.length === 0) throw (settled[0] as PromiseRejectedResult).reason
  const notBuilt = replies.find((r) => !r.built)
  if (notBuilt) return notBuilt
  const unreadRuns = runs.filter((_, i) => settled[i].status === "rejected")
  const pendingRuns = runs.filter((_, i) => {
    const result = settled[i]
    return result.status === "fulfilled" && result.value.built && !result.value.data.ready
  })
  const ready = replies.flatMap((r) => (r.built && r.data.ready ? [r.data] : []))
  const names = Object.assign({}, ...ready.map((r) => r.agent_names ?? {}).reverse()) as Record<string, string>
  return {
    built: true,
    data: {
      run_id: runs[0].run_id, status: runs[0].status, ready: ready.length > 0, groups: ready.flatMap((r) => r.groups),
      ...(ready.some((r) => r.agent_names) ? { agent_names: names } : {}),
      unreadRuns, pendingRuns,
    },
  }
}

/** "Couldn't read the fixes from the run of 1 Nov, 09:30 and the run of …". */
const unreadRunsText = (runs: readonly RunSummary[]) =>
  `Couldn't read the fixes from ${runs.map((r) => runLabel(r.started_at).replace(/^Run of/, "the run of")).join(" and ")}.`

const fromRunText = (run: RunSummary) => `From the ${runLabel(run.started_at).replace(/^Run of/, "run of")}`

/** One card, with its retest's progress polled while the retest runs. */
function CardWithRetest(props: Omit<FixCardProps, "retest"> & { retestRunId: string | null; onRetestEnded: () => void }) {
  const { retestRunId, onRetestEnded, ...rest } = props
  // Lane M24d (the when the retest ends, the fixes and runs are read again, so its verdict
  // shows without a reload.
  const { progress } = useRunProgress(retestRunId ?? "", retestRunId != null, onRetestEnded)
  return <FixCard {...rest} retest={progress ? { done: progress.asks_done, total: progress.asks_total } : null} />
}

// The owners read is a courtesy beside the fixes: its refusal leaves the recorded owners, never the screen.
const NO_OWNER_FORBIDDEN = () => {}

export function Fixes(props: FixesProps) {
  // A question belongs to its source run, even when the scope has since proposed the same change.
  const scoped = !props.targetIds?.length && props.scopeRuns?.length ? props.scopeRuns : undefined
  return <FixList key={scoped ? `scope:${props.run.run_id}` : props.run.run_id} {...props} scopeRuns={scoped}
    fromLine={props.targetIds?.length ? undefined : props.fromLine} />
}

function FixList({ run, runs, groups, fromLine, onOpenQuestions, onRunsChanged, onMarkedApplied, onForbidden, recommendations,
  agentNames: named = NO_AGENT_NAMES, scopeRuns: scoped, targetIds, onBackToQuestion, retestReady = true, onAskAboutFix }: FixesProps) {
  const me = useMe()
  const local = useLoad<ScopeRecommendations>(
    scoped ? `scope-fixes:${scoped.map((r) => r.run_id).join(",")}` : recommendations ? null : `run-fixes:${run.run_id}:review`,
    () => (scoped ? scopeRecommendations(scoped) : runRecommendations(run.run_id, undefined, { includeReview: true })),
    onForbidden,
  )
  const [load, reload]: [Load<ScopeRecommendations>, () => void] = !scoped && recommendations ? recommendations : local
  const [scopeReviewRunId, setScopeReviewRunId] = useState<string>("")
  const selectedScopeRun = scoped?.find((r) => r.run_id === scopeReviewRunId) ?? null
  const [scopeReviewLoad, reloadScopeReview] = useLoad<RunRecommendations>(
    selectedScopeRun ? `scope-review:${selectedScopeRun.run_id}` : null,
    () => runRecommendations(selectedScopeRun!.run_id, undefined, { includeReview: true }),
    onForbidden,
  )
  const displayed = scoped ? scopeReviewLoad : load
  useDisplayedReview(scoped ? selectedScopeRun : run, displayed.status === "ready" ? displayed.data : null)
  const runOf = (rec: Recommendation) => scoped?.find((r) => r.run_id === rec.run_id) ?? run
  const agentNames = useMemo(() => (load.status === "ready" ? givenAgentNames(load.data) : null) ?? named, [load, named])
  const [mode, setMode] = useState<GroupMode>("owner")
  const [marked, setMarked] = useState<Record<string, Recommendation>>({})
  const retry = () => {
    // A fresh read may include a new verification or a permission change.
    setMarked({})
    reload()
  }
  // A second activation can arrive before React disables the button. Other
  // cards stay independent, including when their requests finish out of order.
  const pendingMarks = useRef(new Set<string>())
  const [marking, setMarking] = useState<ReadonlySet<string>>(new Set())
  const currentLoad = useRef<typeof load | null>(null)
  useLayoutEffect(() => {
    currentLoad.current = load
    return () => { currentLoad.current = null }
  }, [load])
  const [markErrors, setMarkErrors] = useState<Record<string, string>>({})
  const [dialog, setDialog] = useState<{ fixes: Recommendation[]; others: number } | null>(null)
  const [toast, setToast] = useState<string | null>(null)
  const [exportOpen, setExportOpen] = useState(false)
  const exportButton = useRef<HTMLButtonElement>(null)
  const exportMenu = useRef<HTMLDivElement>(null)
  // The menu opens on its first item.
  useEffect(() => {
    if (exportOpen) exportMenu.current?.querySelector<HTMLElement>("[role=menuitem]")?.focus()
  }, [exportOpen])
  const onMenuKey = (event: KeyboardEvent<HTMLDivElement>) => {
    const items = [...(exportMenu.current?.querySelectorAll<HTMLElement>("[role=menuitem]") ?? [])]
    const at = items.indexOf(document.activeElement as HTMLElement)
    const to = event.key === "ArrowDown" ? (at + 1) % items.length
      : event.key === "ArrowUp" ? (at - 1 + items.length) % items.length
        : event.key === "Home" ? 0 : event.key === "End" ? items.length - 1 : null
    if (to != null) {
      event.preventDefault()
      items[to]?.focus()
    } else if (event.key === "Escape") {
      event.preventDefault()
      event.stopPropagation()
      setExportOpen(false)
      exportButton.current?.focus()
    } else if (event.key === "Tab") {
      setExportOpen(false)
    }
  }

  const recs = useMemo(() => {
    if (load.status !== "ready") return []
    const flat = flatRecommendations(load.data).map((r) => isWithheldFix(r) ? r : marked[r.recommendation_id] ?? r)
    return scoped ? newestOfEachFix(flat) : flat
  }, [load, marked, scoped])
  const context = useMemo(() => recs.filter((r) => !isBenchmarkFix(r)), [recs])
  // One card per fix (P1 8): the cards count, group and retest as one fix; a card's actions reach its members.
  const merged = useMemo(() => mergeFixes(context), [context])
  const cards = merged.fixes
  const membersOf = (rec: Recommendation) => merged.members.get(rec.recommendation_id) ?? [rec]
  const bench = useMemo(() => recs.filter(isBenchmarkFix), [recs])
  // Lane Q26k (ADR-117 Q1): a domain fix's current owners, read live as you, so a stale record never misleads.
  const hasDomainFix = cards.some((r) => r.target_ref.startsWith("domain:"))
  const [owners] = useLoad(hasDomainFix ? "owners" : null, () => listGenieOneEvalOwnerEntries(), NO_OWNER_FORBIDDEN)
  const live = useMemo(() => liveDomainOwners(owners.status === "ready" ? owners.data.domains : null), [owners])
  const sections = useMemo(() => groupFixes(cards, mode, live), [cards, mode, live])
  const { destination, related } = useFixDestination(load.status === "ready" && load.data.ready,
    targetIds, onBackToQuestion, [...cards, ...bench], merged.members, agentNames, live)
  const counts = fixCounts(cards.map((r) => fixStateOf(r)).filter((s): s is FixState => s != null))
  const canCompare = (rec: Recommendation) => retestReady && !isWithheldFix(rec)
    && membersOf(rec).every((part) => part.applied?.before_run_id === rec.applied?.before_run_id)
  const awaiting = awaitingFixes(cards).filter(canCompare)
  // Keep the largest eligible batch, first on ties, without pooling two source runs.
  const batch = scoped ? scoped.reduce<Recommendation[]>((best, sourceRun) => {
    const next = retestBatch(awaiting.filter((r) => r.run_id === sourceRun.run_id))
    return next.length > best.length ? next : best
  }, []) : retestBatch(awaiting)
  const target = groupOfRef(groups, (dialog ? runOf(dialog.fixes[0]) : run).question_set_ref ?? "")
  const guard = guardRunOf(groups, target)
  const going = useMemo(() => runs.filter((r) => GOING.has(r.status) && (r.retest_of?.length ?? 0) > 0), [runs])
  const goingFor = (id: string) => going.find((r) => r.retest_of?.includes(id))?.run_id ?? null
  const title = scoped ? "Fixes from this scope's runs" : `Fixes from the ${runLabel(run.started_at).replace(/^Run of/, "run of")}`
  const partial = (scoped ?? [run]).some((r) => r.status === "partial")
  const source = fromLine || title

  const markApplied = useCallback(async (rec: Recommendation) => {
    const id = rec.recommendation_id
    if (pendingMarks.current.has(id)) return
    pendingMarks.current.add(id)
    setMarking(new Set(pendingMarks.current))
    const group = merged.members.get(rec.recommendation_id) ?? [rec]
    setMarkErrors((e) => Object.fromEntries(Object.entries(e).filter(([id]) => id !== rec.recommendation_id)))
    const applied: Recommendation[] = []
    try {
      for (const member of group) {
        const next = await markGenieOneEvalRecommendationApplied(member.recommendation_id)
        applied.push(next)
      }
      if (currentLoad.current !== load) return
      setMarked((m) => ({ ...m, ...Object.fromEntries(applied.map((next) => [next.recommendation_id, next])) }))
      for (const next of applied) onMarkedApplied?.(next)
      setToast(MARKED_APPLIED_TEXT)
    } catch (err) {
      if (currentLoad.current !== load) return
      if (isForbidden(err)) return onForbidden()
      const why = plainErrorWords(err, "")
      // Lane M24d (the the card stays whole until every part lands, and a part-failed one says
      // how much did; Mark applied again marks every part once more (each mark is a new record, never a double count).
      setMarkErrors((e) => ({ ...e, [rec.recommendation_id]: applied.length > 0
        ? `Marked ${applied.length} of ${group.length} parts of this fix applied; couldn't mark the rest.${why ? ` ${why}.` : ""} Mark it applied again to finish.`
        : `Couldn't mark it applied. ${why}`.trim() }))
    } finally {
      pendingMarks.current.delete(id)
      setMarking(new Set(pendingMarks.current))
    }
  }, [load, merged, onForbidden, onMarkedApplied])

  const openRetest = (fixes: Recommendation[], others = 0) => setDialog({ fixes, others })
  const started = (_runId: string, label: string) => {
    setDialog(null)
    setToast(`Retest started. Find it in Runs as ${label}.`)
    retry()
    onRunsChanged()
  }
  const exportAs = (kind: "md" | "csv" | "pdf") => {
    setExportOpen(false)
    const listed = [...cards, ...bench]
    if (kind === "md") saveTextFile(fixesMarkdown(title, listed, me, agentNames), "text/markdown", "fixes.md")
    else if (kind === "csv") saveTextFile(fixesCsv(listed, me, agentNames), "text/csv", "fixes.csv")
    else window.print()
  }

  if (load.status === "loading") {
    return <>{related}<div className={cn("h-40 motion-safe:animate-pulse bg-elevated", RADIUS.card)} role="status" aria-label="Loading fixes" data-testid="g1e-fixes-loading" /></>
  }
  if (load.status === "not_built") {
    return <>{related}<Card className="p-6 text-secondary" data-testid="g1e-fixes-not-built">Fixes aren't in this version yet.</Card></>
  }
  if (load.status === "error") {
    return (
      <>{related}<Card className="space-y-3 p-6" role="alert" data-testid="g1e-fixes-error">
        <p className="text-danger-foreground">Couldn't load the fixes. {load.error instanceof MismatchedRun
          ? "The returned suggestions don't match this run." : plainErrorWords(load.error, "")}</p>
        <Button onClick={retry} data-testid="g1e-fixes-retry">Try again</Button>
      </Card></>
    )
  }
  if (!load.data.ready && !scoped) {
    return (
      <>{related}<Card className="p-6 text-secondary" role="status" data-testid="g1e-fixes-pending">
        {FIXES_PENDING_TEXT}.
      </Card></>
    )
  }

  const benchmark = bench.length > 0 && (
    <section className="space-y-2" aria-labelledby="g1e-fixes-bench" data-testid="g1e-fixes-benchmark">
      <h2 id="g1e-fixes-bench" className="font-semibold text-secondary">
        Benchmark corrections · {bench.length}
      </h2>
      <p className={cn("text-muted", TYPE.small)}>The benchmark owner reviews these in the next version. They don't count as changes to Genie One.</p>
      {bench.map((rec) => {
        const { headingRef, targetKey, returnLinks } = destination(rec)
        const ids = fixQuestionIds(rec)
        return (
          <Card key={rec.recommendation_id} className={cn("space-y-2 p-3 [overflow-wrap:anywhere]", targetKey && "ring-2 ring-accent")} data-testid="g1e-fixes-benchmark-item">
            <h3 ref={headingRef} tabIndex={-1} className="scroll-mt-24 font-semibold text-primary">
              {targetKey && "Related suggestion · "}{isWithheldFix(rec) ? "Benchmark correction withheld" : recommendationTitle(rec, agentNames)}
            </h3>
            {returnLinks}
            {scoped && <p>{fromRunText(runOf(rec))}</p>}
            {isWithheldFix(rec) ? <p className="text-secondary" role="status" data-testid="g1e-fix-withheld">{FIX_WITHHELD_TEXT}</p> : (
              <>
                <p>For review · {rec.confidence}</p>
                {ids.length > 0 && <Button size="sm" variant="link" onClick={() => onOpenQuestions(rec.run_id, { label: "Benchmark correction", questionIds: ids })}>
                  View {ids.length === 1 ? "question" : `${ids.length} questions`}
                </Button>}
                <Review key={targetKey} targeted={!!targetKey} label="Review benchmark correction">
                  <Markdown text={rec.proposed_content} headingLevel={4} />
                </Review>
              </>
            )}
          </Card>
        )
      })}
    </section>
  )

  // Lane M24i (the the runs whose fixes couldn't be read, named, with Try again.
  const { unreadRuns: unread = [], pendingRuns: pending = [] } = load.data
  const unreadNote = unread.length > 0 && (
    <p className="flex flex-wrap items-center gap-2 text-secondary" role="status" data-testid="g1e-fixes-unread">
      {unreadRunsText(unread)}
      <Button variant="ghost" size="sm" onClick={retry} data-testid="g1e-fixes-unread-retry">Try again</Button>
    </p>
  )

  const intro = (
    <>
      <p className="text-secondary" data-testid="g1e-fixes-from">{source}</p>
      {unreadNote}
      {pending.length > 0 && (
        <p role="status" className="text-secondary" data-testid="g1e-fixes-pending">
          Suggestions are not ready for: {pending.map((r) => runLabel(r.started_at)).join("; ")}.{" "}
          {!unread.length && <Button variant="ghost" size="sm" onClick={retry}>Check again</Button>}
        </p>
      )}
      {partial && <p className="text-warning-foreground" role="status" data-testid="g1e-fixes-partial">{PARTIAL_FIXES_TEXT}</p>}
      {related}
    </>
  )
  const review = !scoped ? load.data.review ?? null : null
  const scopeReviewBlock = scoped && scoped.length > 0 && (
    <section className="space-y-3 border-t border-default pt-4" aria-labelledby="g1e-scope-review-heading" data-testid="g1e-scope-review">
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="space-y-0.5">
          <h2 id="g1e-scope-review-heading" className="font-semibold text-primary">Review queue for a specific run</h2>
          <p className={cn("text-muted", TYPE.small)}>
            Cross-run suggestions appear above. Choose one finished run to check its question review queue without scanning every run.
          </p>
        </div>
        <label className="flex items-center gap-2">
          <span className="sr-only">Run to inspect</span>
          <select
            className={cn("border border-default bg-surface px-2.5 py-1.5 text-primary", RADIUS.control, TYPE.small)}
            value={scopeReviewRunId}
            onChange={(e) => setScopeReviewRunId(e.target.value)}
            data-testid="g1e-scope-review-select"
          >
            <option value="">Choose a run to inspect…</option>
            {scoped.map((r) => (
              <option key={r.run_id} value={r.run_id}>
                {runLabel(r.started_at)}
              </option>
            ))}
          </select>
        </label>
      </div>
      {selectedScopeRun && (
        scopeReviewLoad.status === "loading" ? (
          <p className={cn("text-secondary", TYPE.small)} role="status" data-testid="g1e-scope-review-loading">
            Loading review details for {runLabel(selectedScopeRun.started_at)}…
          </p>
        ) : scopeReviewLoad.status === "error" ? (
          <Card className="flex flex-wrap items-center justify-between gap-2 p-3" role="alert" data-testid="g1e-scope-review-error">
            <p className="text-danger-foreground">
              Couldn&apos;t load review details. {plainErrorWords(scopeReviewLoad.error, "")}
            </p>
            <Button size="sm" variant="secondary" onClick={reloadScopeReview}>Try again</Button>
          </Card>
        ) : scopeReviewLoad.status === "not_built" ? (
          <p className={cn("text-secondary", TYPE.small)} data-testid="g1e-scope-review-unavailable">
            Review details aren&apos;t available in this version.
          </p>
        ) : scopeReviewLoad.status === "ready" ? (
          (() => {
            const chosen = scopeReviewLoad.data.review ?? null
            if (!chosen) {
              return (
                <p className={cn("text-secondary", TYPE.small)} data-testid="g1e-scope-review-unavailable">
                  Review details unavailable for this run.
                </p>
              )
            }
            const chosenClean = chosen.clean_confirmed && chosen.state === "complete" && chosen.items.length === 0
            const chosenHoldoutClean = !chosen.clean_confirmed && chosen.holdout_present === true && chosen.state === "complete" && chosen.items.length === 0
            return (
              <div className="space-y-3" data-testid="g1e-scope-review-body">
                <ReviewCoverageBanner review={chosen} onRetry={reloadScopeReview} />
                {chosenClean ? (
                  <p className="text-success-foreground" data-testid="g1e-scope-review-clean">
                    No problems found in the checks performed.
                  </p>
                ) : chosenHoldoutClean ? (
                  <p className="text-secondary" data-testid="g1e-scope-review-holdout-clean">
                    No problems found in the visible checks. Held-out questions are evaluated separately.
                  </p>
                ) : chosen.items.length > 0 ? (
                  <ReviewQueue
                    runId={selectedScopeRun.run_id}
                    review={chosen}
                    heading={`Questions to review · ${runLabel(selectedScopeRun.started_at)}`}
                    onOpenQuestion={onOpenQuestions}
                  />
                ) : chosen.state === "complete" ? (
                  <p className={cn("text-secondary", TYPE.small)}>
                    No questions listed for review. Open the run&apos;s answers to inspect checks directly.
                  </p>
                ) : null}
              </div>
            )
          })()
        ) : null
      )}
    </section>
  )

  const summaryBanner = review && (
    <p className={cn("font-medium text-primary", TYPE.small)} data-testid="g1e-fixes-summary">
      {fixesAndReviewSummary(cards.length, review)}
    </p>
  )

  if (recs.length === 0 && (pending.length || unread.length)) {
    return (
      <div className="space-y-4">
        {intro}
        {scopeReviewBlock}
      </div>
    )
  }

  if (context.length === 0) {
    const clean = review != null && review.clean_confirmed && review.state === "complete" && bench.length === 0 && review.items.length === 0
    const holdoutOnlyClean = review != null && !review.clean_confirmed && review.holdout_present === true
      && review.state === "complete" && bench.length === 0 && review.items.length === 0
    const hasReviewItems = review != null && review.items.length > 0
    return (
      <div className="space-y-4">
        {intro}
        {summaryBanner}
        {review && <ReviewCoverageBanner review={review} onRetry={retry} />}
        {clean ? (
          <Card className="space-y-2 p-6 text-center" data-testid="g1e-fixes-clean">
            <h2 className={TYPE.h2}>No problems found in the checks performed.</h2>
            <p className="text-secondary">All planned asks finished and no checks failed.</p>
            <div>
              <Button variant="secondary" onClick={() => onOpenQuestions(run.run_id)} data-testid="g1e-fixes-look">
                View answers from this run
              </Button>
            </div>
          </Card>
        ) : holdoutOnlyClean ? (
          <Card className="space-y-2 p-6 text-center" data-testid="g1e-fixes-holdout-clean">
            <h2 className={TYPE.h2}>No problems found in the visible checks.</h2>
            <p className="text-secondary">Held-out questions are evaluated separately and aren&apos;t included in this summary.</p>
            <div>
              <Button variant="secondary" onClick={() => onOpenQuestions(run.run_id)} data-testid="g1e-fixes-look">
                View answers from this run
              </Button>
            </div>
          </Card>
        ) : hasReviewItems ? (
          <>
            <ReviewQueue
              runId={run.run_id}
              review={review}
              heading="Questions needing review"
              onOpenQuestion={onOpenQuestions}
            />
            {bench.length > 0 && benchmark}
          </>
        ) : (
          <>
            <Card className="space-y-3 p-6 text-center" data-testid="g1e-fixes-none">
              {bench.length ? <h2 className={TYPE.h2}>Review the benchmark corrections below.</h2> : (
                <>
                  <h2 className={TYPE.h2}>No suggested changes were returned for {scoped ? "the runs we could read" : "this run"}.</h2>
                  <p className="text-secondary">
                    {!scoped && !review
                      ? "Review details unavailable for this run. Review the answers and failed checks."
                      : "Review the answers and failed checks."}
                  </p>
                  <Button onClick={() => onOpenQuestions(run.run_id)} data-testid="g1e-fixes-look">
                    {scoped ? "View latest run's answers" : "View answers from this run"}
                  </Button>
                </>
              )}
            </Card>
            {benchmark}
          </>
        )}
        {scopeReviewBlock}
      </div>
    )
  }

  let n = 0
  return (
    <div className="space-y-4" id={FIXES_PRINT_ROOT} data-print-root data-testid="g1e-fixes">
      {intro}
      {summaryBanner}
      {review && <ReviewCoverageBanner review={review} onRetry={retry} />}
      <h2 className="font-semibold text-primary">
        {review && review.items.length > 0 ? "Suggested fixes" : "Changes to Genie One or its context"}
      </h2>
      <div className="flex flex-wrap items-center justify-between gap-2 print:hidden">
        <div className={cn("inline-flex border border-default", RADIUS.control)} role="group" aria-label="Group by">
          {(["owner", "cause"] as const).map((m) => (
            <button
              key={m}
              type="button"
              aria-pressed={mode === m}
              className={`px-3 py-1 ${mode === m ? "bg-elevated font-medium text-primary" : "text-secondary"}`}
              onClick={() => setMode(m)}
              data-testid={`g1e-fixes-group-${m}`}
            >
              {m === "cause" ? "By suggested cause" : "By owner"}
            </button>
          ))}
        </div>
        <div className="relative flex flex-wrap items-center gap-2">
          {batch.length > 0 && (
            <Button variant="secondary" onClick={() => openRetest(batch.flatMap(membersOf),
              // "others" are fixes that compare with another run; one with no run before it isn't one.
              awaiting.filter((f) => f.applied?.before_run_id != null).length - batch.length)} data-testid="g1e-fixes-retest-all">
              Retest applied fixes ({batch.length})
            </Button>
          )}
          <Button ref={exportButton} variant="secondary" aria-haspopup="menu" aria-expanded={exportOpen} onClick={() => setExportOpen((o) => !o)} data-testid="g1e-fixes-export">
            Export list <span aria-hidden="true">▾</span>
          </Button>
          {exportOpen && (
            // Lane Q27f (WAI-ARIA menu button): opens on its first item; arrows, Home and End move; Escape closes and
            // returns to Export; Tab closes and moves on.
            <div ref={exportMenu} role="menu" aria-label="Export list" onKeyDown={onMenuKey}
              className={cn("absolute right-0 top-full z-10 mt-1 w-44 border border-default bg-surface p-1 shadow-lg", RADIUS.control)} data-testid="g1e-fixes-export-menu">
              {([["md", "Markdown"], ["pdf", "PDF (print)"], ["csv", "CSV"]] as const).map(([kind, label]) => (
                <button key={kind} type="button" role="menuitem" tabIndex={-1} className={cn("block w-full px-2 py-1 text-left hover:bg-elevated", RADIUS.control)} onClick={() => exportAs(kind)} data-testid={`g1e-fixes-export-${kind}`}>
                  {label}
                </button>
              ))}
            </div>
          )}
        </div>
      </div>

      <div aria-label="Fix status, cumulative" className="flex flex-wrap items-center gap-2 text-secondary" data-testid="g1e-fixes-pipeline">
        <span>Proposed <strong className="text-primary">{counts.proposed}</strong></span>
        <span aria-hidden className="text-muted">→</span>
        <span>Applied <strong className="text-primary">{counts.applied}</strong></span>
        <span aria-hidden className="text-muted">→</span>
        <span>
          Verified <strong className="text-primary">{counts.verified}</strong>
          {/* Lane M24d (1.15): applied fixes and retested ones short of evidence: each is for a retest. */}
          {" · "}To retest <strong className="text-primary">{counts.awaiting - counts.notEnough}</strong>
          {/* W56 (FX-15): a retested fix short of evidence has its own count, never under To retest. */}
          {" · "}Not enough evidence <strong className="text-primary">{counts.notEnough}</strong>
          {counts.retesting > 0 && <>{" · "}Retesting <strong className="text-primary">{counts.retesting}</strong></>}
          {" · "}No effect <strong className="text-primary">{counts.noEffect}</strong>
          {" · "}Worse <strong className="text-primary">{counts.regressed}</strong>
        </span>
      </div>
      <p className={cn("text-muted", TYPE.small)}>Counts are cumulative. Verified means answers improved, not that the change caused it.</p>

      {toast && (
        <div className={cn("flex items-start gap-2 border border-info bg-info/10 p-3 text-info-foreground print:hidden", RADIUS.control)} role="status" data-testid="g1e-fixes-toast">
          <span aria-hidden>ⓘ</span>
          <span className="flex-1">{toast}</span>
          <button type="button" className={cn("underline", TYPE.small)} onClick={() => setToast(null)}>Dismiss</button>
        </div>
      )}

      {/* Keep cards as keyed siblings: live owner reads and regrouping must not unmount focused cards or edits. */}
      {sections.flatMap((section) => [
        <div key={section.key} data-testid="g1e-fixes-section">
          <h2 className="font-semibold text-secondary [overflow-wrap:anywhere]">{mode === "cause" && "Suggested cause: "}{section.title}</h2>
        </div>,
        ...section.fixes.map((rec) => {
          n += 1
          const from = runOf(rec)
          const props: Omit<FixCardProps, "retest"> = {
            rec, index: n, me, known: knownSlotValues(from), agentNames, members: membersOf(rec),
            ...destination(rec), liveOwner: currentOwner(rec, live), retestReady: canCompare(rec),
            ...(scoped ? { fromRun: fromRunText(from) } : {}),
            marking: marking.has(rec.recommendation_id),
            markError: markErrors[rec.recommendation_id] ?? null,
            onMarkApplied: () => void markApplied(rec),
            onRetest: () => openRetest(membersOf(rec)),
            onOpenQuestions: (ids) => onOpenQuestions(from.run_id, { label: recommendationTitle(rec, agentNames), questionIds: ids }),
            onOpenRetest: (runId, ids) => onOpenQuestions(runId, ids ? { label: "Must-never-break questions that broke", questionIds: ids } : undefined),
            onForbidden,
            onAskAboutFix,
          }
          return fixStateOf(rec) === "retesting"
            ? <CardWithRetest key={rec.recommendation_id} {...props} retestRunId={goingFor(rec.recommendation_id)} onRetestEnded={() => { retry(); onRunsChanged() }} />
            : <FixCard key={rec.recommendation_id} {...props} retest={null} />
        }),
      ])}

      {benchmark}

      {review && review.items.length > 0 && (
        <div className="border-t border-default pt-4" data-testid="g1e-fixes-also-worth-checking">
          <ReviewQueue
            runId={run.run_id}
            review={review}
            heading="Also worth checking"
            onOpenQuestion={onOpenQuestions}
          />
        </div>
      )}

      {scopeReviewBlock}

      {dialog && retestReady && (
        <RetestDialog
          fixes={dialog.fixes}
          othersAwaiting={dialog.others}
          runs={runs}
          guard={guard}
          onClose={() => setDialog(null)}
          onStarted={started}
          onForbidden={onForbidden}
        />
      )}
    </div>
  )
}
