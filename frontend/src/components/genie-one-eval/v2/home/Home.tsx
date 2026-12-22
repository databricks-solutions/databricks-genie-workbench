/**
 * Home (ux-spec Screen 1): a card per question set, the scope in
 * M2, sorted by what needs attention. Each card has one headline, its change
 * from the baseline and a sparkline, fixes waiting by owner role, and the
 * last run's time. Setup lives in the page's setup indicator, not here.
 */
import { useEffect, useState } from "react"
import type { ReactNode } from "react"
import { Button } from "@/components/ui/button"
import { Skeleton } from "@/components/ui/skeleton"
import { TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table"
import { cn } from "@/lib/utils"
import { getGenieOneEvalRun } from "@/lib/api"
import { errorMessage, historyErrorText, isForbidden, isUpstream } from "@/lib/genie-one-eval"
import {
  arrowPoints,
  baselineRunOf,
  changeCounts,
  fixesWaitingText,
  headlineCountText,
  headlinePct,
  latestFullRunOf,
  NOTHING_IN_BOTH_TEXT,
  notComparableText,
  nothingInBoth,
  refOfGroup,
  setStateOf,
  shownRunOf,
  sortGroups,
  trendRuns,
} from "@/lib/genie-one-eval-v2"
import type { HomeSort, SetGroup } from "@/lib/genie-one-eval-v2"
import { NO_HEADLINE_TEXT } from "@/lib/genie-one-eval-headline-text"
import { FIRST_RUN_STEPS } from "@/lib/genie-one-eval-first-run"
import { ANOTHER_RUN_TEXT, anotherRunGoing } from "@/lib/genie-one-eval-progress"
import type { GenieOneEvalAccess } from "@/hooks/useGenieOneEvalAccess"
import { useRunProgress } from "@/hooks/useRunProgress"
import type { RunSummary } from "@/types"
import { RelativeTime } from "../../RelativeTime"
import { UpstreamError } from "../../UpstreamError"
import { ArrowText, PartialTag } from "../results/blocks"
import { Sparkline } from "../results/Trend"
import { StatusBadge } from "../shell/StatusBadge"
import { TermText } from "../shell/Term"
import { runBlockedText, useSets } from "./useSets"
import { Card, CardGrid, DataTable, PageHead } from "../shell/visual"
import { RADIUS, TYPE } from "../shell/visual-tokens"

/** Above this many cards, Home offers a list. */
export const CARDS_LIST_THRESHOLD = 12

interface HomeProps {
  access: GenieOneEvalAccess
  onOpenSet: (ref: string) => void
  /** Run benchmark: the set page with its launch panel open, so a run is confirmed first. */
  onRunSet: (ref: string) => void
  onOpenRun: (runId: string) => void
  onOpenSetup: () => void
  onForbidden: () => void
  /** Scopes sit under the cards. */
  children?: ReactNode
}

export function Home({ access, onOpenSet, onRunSet, onOpenRun, onOpenSetup, onForbidden, children }: HomeProps) {
  const data = useSets(onForbidden)
  const [sort, setSort] = useState<HomeSort>("attention")
  const [query, setQuery] = useState("")
  const [view, setView] = useState<"cards" | "list">("cards")
  const blocked = runBlockedText(access)
  const going = anotherRunGoing(data.runs)
  // A set that fails validation forms no card, and is never hidden.
  const invalid = data.sets.filter((s) => s.error != null)

  const q = query.trim().toLowerCase()
  const groups = sortGroups(data.groups, sort).filter((g) => q === "" || g.name.toLowerCase().includes(q))
  const showToggle = data.groups.length > CARDS_LIST_THRESHOLD
  const asList = showToggle && view === "list"

  // The sets are the first paint; the runs fill the cards in when they answer, each card with its own
  // loading line. A failed runs read is one line above the cards, with its own retry; the sets' error is as before.
  const runs: RunsState = data.runsLoading ? "loading" : data.runsError != null ? "failed" : "ready"
  const runsBanner = runs === "failed" ? <RunsFailed onRetry={data.reloadRuns} /> : null
  const body = data.setsLoading || (data.groups.length === 0 && data.runsLoading) ? (
    <CardGrid data-testid="g1e-home-loading" aria-busy="true">
      {Array.from({ length: 4 }, (_, i) => <Skeleton key={i} className="h-44 w-full" data-testid="g1e-home-card-skeleton" />)}
    </CardGrid>
  ) : data.setsError != null ? (
    isUpstream(data.setsError)
      ? <UpstreamError detail={errorMessage(data.setsError, "")} onRetry={data.reload} testId="g1e-home-upstream" />
      : (
        <Card className="flex flex-wrap items-center gap-3 p-5" role="alert" data-testid="g1e-home-error">
          <p className="text-secondary">Couldn't load your question sets. {errorMessage(data.setsError, "")}</p>
          <Button variant="secondary" size="sm" onClick={data.reload}>Try again</Button>
        </Card>
      )
  ) : data.groups.length === 0 ? (
    runsBanner ?? <FirstVisit blocked={blocked} onOpenSetup={onOpenSetup} />
  ) : groups.length === 0 ? (
    <>
      {runsBanner}
      <p className="text-secondary" data-testid="g1e-home-no-match">No question set matches “{query.trim()}”.</p>
    </>
  ) : asList ? (
    <>
      {runsBanner}
      <SetList groups={groups} runs={runs} onOpenSet={onOpenSet} />
    </>
  ) : (
    <>
      {runsBanner}
      <CardGrid list data-testid="g1e-home-cards">
        {groups.map((g) => (
          <li key={g.key}>
            <SetCard group={g} runs={runs} blocked={blocked} going={going} onOpenSet={onOpenSet} onRunSet={onRunSet} onOpenRun={onOpenRun} onOpenSetup={onOpenSetup} onRunEnded={data.refresh} />
          </li>
        ))}
      </CardGrid>
    </>
  )

  return (
    <div className="space-y-6" data-testid="g1e-home">
      <div>
        <PageHead title="Genie One Eval" />
        <div className="flex flex-wrap items-center justify-between gap-3">
          <h2 className={TYPE.h2}>Your question sets</h2>
          {!data.setsLoading &&data.groups.length > 0 && (
            <div className="flex flex-wrap items-center gap-2">
              <input
                type="search"
                value={query}
                onChange={(e) => setQuery(e.target.value)}
                placeholder="Search question sets…"
                aria-label="Search question sets"
                className={cn("h-8 w-56 border border-default bg-surface px-2 text-primary placeholder:text-muted", RADIUS.control)}
                data-testid="g1e-home-search"
              />
              <label className="flex items-center gap-1 text-secondary">
                Sorted by:
                <select
                  value={sort}
                  onChange={(e) => setSort(e.target.value as HomeSort)}
                  className={cn("h-8 border border-default bg-surface px-1 text-primary", RADIUS.control)}
                  data-testid="g1e-home-sort"
                >
                  <option value="attention">Needs attention</option>
                  <option value="name">Name</option>
                </select>
              </label>
              {showToggle && (
                <div role="group" aria-label="Show as" className="flex" data-testid="g1e-home-view">
                  {(["cards", "list"] as const).map((v) => (
                    <Button key={v} variant={view === v ? "default" : "secondary"} size="sm" aria-pressed={view === v} onClick={() => setView(v)}>
                      {v === "cards" ? "Cards" : "List"}
                    </Button>
                  ))}
                </div>
              )}
            </div>
          )}
        </div>
      </div>
      {body}
      {!data.setsLoading &&invalid.length > 0 && (
        <Card className="p-4" data-testid="g1e-home-invalid">
          <h3 className="font-semibold text-primary">Question sets that can't be read</h3>
          <ul className="mt-1 space-y-0.5 text-secondary">
            {invalid.map((s) => <li key={s.ref} data-testid="g1e-home-invalid-row">{s.name}: {s.error}</li>)}
          </ul>
        </Card>
      )}
      {!data.setsLoading &&data.groups.length > 0 && (
        <p className={cn("text-muted", TYPE.small)}>Accuracy uses each question set's own ground truth. Question sets aren't added together.</p>
      )}
      {children}
    </div>
  )
}

function FirstVisit({ blocked, onOpenSetup }: { blocked: string | null; onOpenSetup: () => void }) {
  return (
    <Card className="p-8 text-center" data-testid="g1e-home-first-visit">
      <p className="mx-auto max-w-xl text-secondary">
        See how well Genie One answers the questions you care about, why it misses, and whether your fixes worked.
      </p>
      <ol className="mx-auto mt-4 flex max-w-xl flex-wrap justify-center gap-6 text-primary" data-testid="g1e-home-first-visit-steps">
        {/* pre-walk review 2, S8: Setup's banner reads the same list */}
        {FIRST_RUN_STEPS.map((step, i) => <li key={step}>{`${"①②③"[i]} ${step}`}</li>)}
      </ol>
      <Button className="mt-5" onClick={onOpenSetup} data-testid="g1e-home-first-visit-action">Open setup</Button>
      <p className={cn("mt-3 text-muted", TYPE.small)}>
        {blocked ?? "A question set is a YAML file in the app's question_sets volume, or an evaluation dataset in its schema."}
      </p>
    </Card>
  )
}

/** The newest run's time, or nothing when the set has never run. */
function LastRun({ runs }: { runs: readonly RunSummary[] }) {
  if (runs.length === 0) return null
  // Walk 3: when it finished, as the scopes list says it; its start only while it hasn't finished.
  return <>Last run <RelativeTime iso={runs[0].finished_at ?? runs[0].started_at} /></>
}

/** The cards' runs: still loading, failed to load, or in. */
type RunsState = "loading" | "failed" | "ready"

function SetCard({ group, runs, blocked, going, onOpenSet, onRunSet, onOpenRun, onOpenSetup, onRunEnded }: {
  group: SetGroup
  runs: RunsState
  blocked: string | null
  going: RunSummary | null
  onOpenSet: (ref: string) => void
  onRunSet: (ref: string) => void
  onOpenRun: (runId: string) => void
  onOpenSetup: () => void
  /** A running run finished: Home reloads, so the card shows its results. */
  onRunEnded: () => void
}) {
  // While the runs are out, nothing they say is known: the card shows its loading line and no run actions.
  const pending = runs !== "ready"
  const state = pending ? null : setStateOf(group.runs)
  // The run the state comes from; a retest's own state doesn't speak for the set.
  const latest = pending ? null : latestFullRunOf(group.runs)
  const shown = pending ? null : shownRunOf(group.runs)
  const h = shown?.headline ?? null
  const pct = h == null ? null : headlinePct(h)
  const points = shown == null ? null : arrowPoints(shown, baselineRunOf(shown, group.runs))
  const counts = changeCounts(shown?.vs_baseline)
  const ref = refOfGroup(group)
  return (
    <Card className="flex h-full flex-col gap-1 p-5" data-testid="g1e-home-card" data-state={state ?? (runs === "loading" ? "loading" : "runs_failed")} data-set-key={group.key}>
      <div className="flex items-start justify-between gap-3">
        {/* The title wraps inside the card; its full name is the tooltip (F-158). The status chip never leaves the header. */}
        <div className="min-w-0 flex-1" data-testid="g1e-home-card-title">
          <button type="button" className={cn("block max-w-full break-words text-left hover:text-accent", TYPE.h3)} title={group.name} onClick={() => onOpenSet(ref)} data-testid="g1e-home-card-open">
            {group.name}
          </button>
        </div>
        {state != null && <StatusBadge status={state} className="shrink-0" />}
      </div>
      {runs === "loading" ? (
        <RunsLoading />
      ) : runs === "failed" ? (
        <p className="text-secondary" data-testid="g1e-home-card-runs-failed">This set's runs couldn't be loaded.</p>
      ) : shown == null ? (
        <p className="text-secondary" data-testid="g1e-home-card-no-results">No results yet</p>
      ) : h == null ? (
        <p className="text-secondary" data-testid="g1e-home-card-no-headline">{NO_HEADLINE_TEXT}</p>
      ) : (
        <>
          <p className={cn("text-muted", TYPE.small)}>Answer accuracy</p>
          <div className="flex flex-wrap items-center gap-3">
            {pct == null
              ? <span className="text-primary" data-testid="g1e-home-card-none">No questions could be checked</span>
              : <span className={cn(TYPE.figure2, "text-primary")} data-testid="g1e-home-card-pct">{pct}%{h.partial && <PartialTag testId="g1e-home-card-partial" />}</span>}
            {points != null && <span className="text-secondary"><ArrowText points={points} testId="g1e-home-card-arrow" /> vs baseline</span>}
            <Sparkline runs={trendRuns(group.runs, shown)} />
          </div>
          {headlineCountText(h) && <p className="text-secondary" data-testid="g1e-home-card-count">{headlineCountText(h)}</p>}
          <p className="text-secondary" data-testid="g1e-home-card-not-evaluable"><TermText>{`${h.not_evaluable} not evaluable`}</TermText></p>
        </>
      )}
      <div data-testid="g1e-home-card-change">
        {state === "running" && latest != null ? (
          <RunningLine run={latest} onOpenRun={onOpenRun} onEnded={onRunEnded} />
        ) : state === "failed" && latest != null ? (
          <FailedLine run={latest} onOpenRun={onOpenRun} />
        ) : counts != null ? (
          <span className="flex gap-4">
            <span className="font-semibold text-danger-foreground">✕ {counts.regressed} regressed</span>
            <span className="font-semibold text-success-foreground">✓ {counts.improved} improved</span>
          </span>
        ) : shown?.vs_baseline != null ? (
          <span className="text-secondary">
            {shown.vs_baseline.reason === "is_baseline"
              ? "This run is the baseline."
              : nothingInBoth(shown.vs_baseline)
                ? NOTHING_IN_BOTH_TEXT
                : `Changes: ${notComparableText(shown.vs_baseline.reason)}`}
          </span>
        ) : null}
      </div>
      {shown?.fixes_waiting != null && (
        <p className="text-secondary" data-testid="g1e-home-card-fixes">
          {fixesWaitingText(shown.fixes_waiting)}
        </p>
      )}
      {!pending && shown == null && group.current != null && (
        <p className="text-secondary">{group.current.question_count != null ? `${group.current.question_count} questions` : "Question count unknown"}</p>
      )}
      <p className={cn("mt-auto pt-1 text-muted", TYPE.small)} data-testid="g1e-home-card-last-run"><LastRun runs={group.runs} /></p>
      {!pending && shown == null && state !== "running" && (
        <RunButton canRun={group.current != null} blocked={blocked} going={going} onRun={() => onRunSet(ref)} onOpenSetup={onOpenSetup} onOpenRun={onOpenRun} />
      )}
    </Card>
  )
}

/** Run benchmark, or why it can't: setup, or a set no longer listed. */
function RunButton({ canRun, blocked, going, onRun, onOpenSetup, onOpenRun }: {
  canRun: boolean
  blocked: string | null
  /** A run already going for the identity: one run at a time (ux-spec "Who acts as whom"). */
  going: RunSummary | null
  onRun: () => void
  onOpenSetup: () => void
  onOpenRun: (runId: string) => void
}) {
  const why = !canRun ? "This question set is no longer listed, so it can't be run." : blocked ?? (going ? ANOTHER_RUN_TEXT : null)
  return (
    <div className="mt-2" data-testid="g1e-home-card-run">
      <Button size="sm" onClick={onRun} disabled={why != null}>Run benchmark</Button>
      {why != null && (
        <p className={cn("mt-1 text-secondary", TYPE.small)} data-testid="g1e-home-card-run-blocked">
          {why}
          {canRun && blocked != null && <> <button type="button" className="text-accent underline-offset-4 hover:underline" onClick={onOpenSetup}>Open setup</button></>}
          {canRun && blocked == null && going && <> <button type="button" className="text-accent underline-offset-4 hover:underline" onClick={() => onOpenRun(going.run_id)} data-testid="g1e-run-going-view">View it</button></>}
        </p>
      )}
    </div>
  )
}

/** A going run's progress line, polled while it runs: Home's card and the Benchmarks screen's version share it. */
export function RunningLine({ run, onOpenRun, onEnded, testId = "g1e-home-card-running" }: {
  run: RunSummary
  onOpenRun: (runId: string) => void
  onEnded: () => void
  testId?: string
}) {
  const { progress } = useRunProgress(run.run_id, true, onEnded)
  const done = progress?.asks_done
  const total = progress?.asks_total ?? (run.questions_total != null ? run.questions_total * run.repeats : null)
  return (
    <span className="text-secondary" data-testid={testId}>
      ◐ Run in progress{done != null && total != null ? ` · asking ${done} of ${total}` : ""} ·{" "}
      <button type="button" className="text-accent underline-offset-4 hover:underline" onClick={() => onOpenRun(run.run_id)}>View run</button>
    </span>
  )
}

/** A failed last run's reason, in place of the change line: the run detail holds the error. */
function FailedLine({ run, onOpenRun }: { run: RunSummary; onOpenRun: (runId: string) => void }) {
  const [reason, setReason] = useState<{ runId: string; text: string | null } | null>(null)
  useEffect(() => {
    let live = true
    getGenieOneEvalRun(run.run_id).then(
      // Only the plain-words reasons; the raw error stays on the run's page.
      (d) => { if (live) setReason({ runId: run.run_id, text: historyErrorText(d.error) }) },
      (err: unknown) => { if (live && !isForbidden(err)) setReason({ runId: run.run_id, text: null }) },
    )
    return () => { live = false }
  }, [run.run_id])
  const text = reason?.runId === run.run_id ? reason.text : null
  return (
    <span className="text-secondary" data-testid="g1e-home-card-failed">
      ✕ Last run failed{text ? `: ${text}` : ""}{" "}
      <button type="button" className="text-accent underline-offset-4 hover:underline" onClick={() => onOpenRun(run.run_id)}>See run</button>
    </span>
  )
}

/** A card's runs while they load: its own loading line. */
function RunsLoading() {
  return (
    <div className="space-y-2" role="status" aria-busy="true" aria-label="Loading this set's runs" data-testid="g1e-home-card-runs-loading">
      <Skeleton className="h-4 w-24" />
      <Skeleton className="h-7 w-40" />
    </div>
  )
}

/** The runs read failed: one line above the cards, with its own retry (the sets stay as they are). */
function RunsFailed({ onRetry }: { onRetry: () => void }) {
  return (
    <Card className="flex flex-wrap items-center gap-3 p-5" role="alert" data-testid="g1e-home-runs-error">
      <p className="text-secondary">Couldn't load the runs behind these cards.</p>
      <Button variant="secondary" size="sm" onClick={onRetry}>Try again</Button>
    </Card>
  )
}

/** The cards' fields as columns, for more than 12 sets. */
function SetList({ groups, runs, onOpenSet }: { groups: readonly SetGroup[]; runs: RunsState; onOpenSet: (ref: string) => void }) {
  return (
    <DataTable data-testid="g1e-home-list">
      <TableHeader>
        <TableRow>
          {["Question set", "Status", "Answer accuracy", "Not evaluable", "Change", "Fixes waiting", "Last run"].map((c) => <TableHead key={c}>{c}</TableHead>)}
        </TableRow>
      </TableHeader>
      <TableBody>
        {groups.map((g) => {
          // Until the runs answer, the run columns wait; the set's name is already known.
          const pending = runs !== "ready"
          const shown = pending ? null : shownRunOf(g.runs)
          const h = shown?.headline ?? null
          const counts = changeCounts(shown?.vs_baseline)
          return (
            <TableRow key={g.key} data-testid="g1e-home-list-row">
              <TableCell>
                <button type="button" className="text-left font-medium text-primary hover:text-accent" onClick={() => onOpenSet(refOfGroup(g))}>{g.name}</button>
              </TableCell>
              <TableCell>{pending ? "…" : <StatusBadge status={setStateOf(g.runs)} />}</TableCell>
              <TableCell>
                {pending ? "…" : h == null ? "–" : headlinePct(h) == null ? "Nothing evaluable" : `${headlinePct(h)}% (${headlineCountText(h)})`}
                {!pending && h?.partial && headlinePct(h) != null && <PartialTag testId="g1e-home-list-partial" />}
              </TableCell>
              <TableCell>{pending ? "…" : h == null ? "–" : h.not_evaluable}</TableCell>
              <TableCell>
                {pending ? "…" : counts != null ? `✕ ${counts.regressed} · ✓ ${counts.improved}` : nothingInBoth(shown?.vs_baseline) ? "Nothing evaluable in both" : "–"}
              </TableCell>
              <TableCell>{pending ? "…" : shown?.fixes_waiting == null ? "–" : fixesWaitingText(shown.fixes_waiting)}</TableCell>
              <TableCell className="text-muted">{pending ? "…" : <LastRun runs={g.runs} />}</TableCell>
            </TableRow>
          )
        })}
      </TableBody>
    </DataTable>
  )
}
