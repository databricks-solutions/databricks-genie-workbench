/**
 * A question set's page, the scope (-08; ux-spec Screens 3
 * and 12): the header with Run benchmark, then Overview (the newest finished
 * run against the baseline), Runs (the trend, every run, compare two) or
 * Fixes (the shown run's).
 */
import { useRef, useState } from "react"
import type { KeyboardEvent, ReactNode } from "react"
import { Button } from "@/components/ui/button"
import { Skeleton } from "@/components/ui/skeleton"
import { cn } from "@/lib/utils"
import { errorMessage, historyErrorText, isUpstream } from "@/lib/genie-one-eval"
import { NO_HEADLINE_TEXT } from "@/lib/genie-one-eval-headline-text"
import { answeredAsText, baselineIdOf, groupOfRef, latestFullRunOf, runLabel, setStateOf, shownRunOf, versionText } from "@/lib/genie-one-eval-v2"
import type { SetGroup } from "@/lib/genie-one-eval-v2"
import { ANOTHER_RUN_TEXT, anotherRunGoing } from "@/lib/genie-one-eval-progress"
import { SET_PAGE_TABS } from "@/lib/navigation"
import type { ScopeTab } from "@/lib/navigation"
import type { GenieOneEvalAccess } from "@/hooks/useGenieOneEvalAccess"
import { useRunProgress } from "@/hooks/useRunProgress"
import { getGenieOneEvalRun } from "@/lib/api"
import type { BenchmarkVersionEntry, RunSummary } from "@/types"
import { RelativeTime } from "../../RelativeTime"
import type { RunDestination } from "../run/result-selection"
import { TermText } from "../shell/Term"
import { RunLaunchPanel } from "../../RunLaunchPanel"
import { UpstreamError } from "../../UpstreamError"
import { RunResults } from "../results/RunResults"
import { useBaselineRun, type RunResultsData } from "../results/useRunResults"
import { useLoad } from "../results/useLoad"
import { Card, Columns, PageHead, RunStatusPill } from "../shell/visual"
import { tabClass, TYPE } from "../shell/visual-tokens"
import { runBlockedText, useStartRun } from "../home/useSets"
import type { SetsState } from "../home/useSets"
import { Fixes } from "../fixes/Fixes"
import { AccuracyTrendCard } from "../results/Trend"
import { RunsTab } from "./RunsTab"
import { useBaselineChange } from "./useBaselineChange"
import { currentSetRuns } from "./current-runs"

const TAB_LABEL: Readonly<Record<ScopeTab, string>> = { overview: "Overview", runs: "Runs", fixes: "Fixes" }

export interface SetPageProps {
  access: GenieOneEvalAccess
  data: SetsState
  setRef: string
  tab: ScopeTab
  onTabChange: (tab: ScopeTab) => void
  /** Opens a run; with a filter, on its Questions; with a tab, on that tab. */
  onOpenRun: (runId: string, open?: RunDestination) => void
  currentVersion?: number | null
  versions?: readonly BenchmarkVersionEntry[] | null
  onForbidden: () => void
  onOpenSetup: () => void
  /** Run benchmark from Home: the launch panel opens on arrival. */
  launch?: boolean
  /** The page head's heading level: 2 under a benchmark's page, which holds the h1 (walk: one h1 per screen). */
  headingLevel?: 1 | 2
  /** CV1 E: hosted in a benchmark's page, which holds the heading and the tabs and drives `tab`. No tab row, no heading. */
  hosted?: boolean
}

export function SetPage({ access, data, setRef, tab, onTabChange, onOpenRun, onForbidden, onOpenSetup, launch = false, headingLevel, hosted = false, currentVersion, versions }: SetPageProps) {
  const group = data.loading ? null : groupOfRef(data.groups, setRef)
  const [launchOpen, setLaunchOpen] = useState(launch)
  const baseline = useBaselineChange(data.reload, onForbidden)
  const { starting, startError, start } = useStartRun(access, (runId) => onOpenRun(runId), onForbidden, data.reload)
  const blocked = runBlockedText(access)
  const checking = access.config == null  // the check hasn't answered: "Checking setup…" or "couldn't be checked"
  const going = anotherRunGoing(data.runs)

  if (data.loading) {
    return (
      <div className="space-y-4" data-testid="g1e-set" data-state="loading" aria-busy="true">
        <Skeleton className="h-8 w-1/3" />
        <Skeleton className="h-4 w-1/2" />
        <Columns><Skeleton className="h-36 w-full" /><Skeleton className="h-36 w-full" /></Columns>
      </div>
    )
  }
  if (data.error != null) {
    return isUpstream(data.error)
      ? <UpstreamError detail={errorMessage(data.error, "")} onRetry={data.reload} testId="g1e-set-upstream" />
      : (
        <Card className="flex flex-wrap items-center gap-3 p-5" data-testid="g1e-set-error">
          <p className="text-secondary">Couldn't load this question set. {errorMessage(data.error, "")}</p>
          <Button variant="secondary" size="sm" onClick={data.reload}>Try again</Button>
        </Card>
      )
  }
  if (group == null) {
    return <Card className="p-5 text-secondary" data-testid="g1e-set-not-found">This question set isn't listed, and no run used it.</Card>
  }

  const current = hosted ? group.versions.find((v) => v.ref === setRef) : group.current
  const version = currentVersion ?? (current?.version && /^v\d+$/.test(current.version) ? Number(current.version.slice(1)) : null)
  const currentRuns = currentSetRuns(group, setRef, hosted)
  const shown = shownRunOf(currentRuns)
  const canLaunch = current != null
  const shownTab: ScopeTab = SET_PAGE_TABS.includes(tab) ? tab : "overview"
  // The Run benchmark action and its reasons: on each tab, standalone or hosted (the one action, one place).
  const runAction = (
    <div className="text-right">
      {/* W49 (FX-15): disabled only while the setup check hasn't answered, with the reason beside it. A known
          refusal (not set up, a grant missing) leaves it enabled: the launch panel says why and links Setup. */}
      <Button size="sm" variant={shownTab === "fixes" || launchOpen || (shownTab === "overview" && shown?.headline != null) ? "secondary" : "default"}
        onClick={() => setLaunchOpen((v) => !v)} disabled={!canLaunch || going != null || checking} aria-expanded={launchOpen} data-testid="g1e-set-run">
        Run benchmark
      </Button>
      {!canLaunch && <p className={cn("mt-1 text-secondary", TYPE.small)}>This question set is no longer listed, so it can't be run.</p>}
      {canLaunch && going == null && checking && !launchOpen && (
        <p className={cn("mt-1 text-secondary", TYPE.small)} role="status" data-testid="g1e-set-run-reason">{blocked}</p>
      )}
      {canLaunch && going != null && (
        <p className={cn("mt-1 text-secondary", TYPE.small)} data-testid="g1e-set-run-going">
          {ANOTHER_RUN_TEXT}{" "}
          <button type="button" className="text-accent underline-offset-4 hover:underline" onClick={() => onOpenRun(going.run_id)}>View it</button>
        </p>
      )}
    </div>
  )
  return (
    <div className="space-y-3" data-testid="g1e-set" data-state={setStateOf(currentRuns)}>
      {/* CV1 E: hosted in a benchmark's page, that page holds the heading and the tabs, so the set shows only its action. */}
      {hosted
        ? <div className="flex flex-wrap items-center justify-between gap-2">
            <p className="text-secondary">
              {version == null ? "Question set" : `Version ${version}`}
              {current?.question_count != null && ` · ${current.question_count} questions`}
            </p>
            {runAction}
          </div>
        : (
          /* The frames title Overview by the set, every other tab by its name; Run benchmark is on each. */
          <PageHead
            title={shownTab === "overview" ? group.name : TAB_LABEL[shownTab]}
            titleTestId="g1e-set-title"
            headingLevel={headingLevel}
            actions={runAction}
            subtitle={shownTab === "overview" ? (
              <>
                Defined by the question set
                {version != null && ` · Version ${version}`}
                {current?.question_count != null && <> · {current.question_count} questions</>}
                {group.versions.length > 1 && <> · {group.versions.length} versions</>}
              </>
            ) : undefined}
            subtitleTestId="g1e-set-scope-line"
          />
        )}

      {launchOpen && current && going == null && (
        <>
          {blocked != null && <p className="text-secondary" data-testid="g1e-set-run-blocked">{blocked}</p>}
          <RunLaunchPanel
            questionSets={[current, ...group.versions.filter((v) => v.ref !== current.ref)]}
            loading={access.config == null && access.error == null && access.state === "ready"}
            loadError={null}
            canStart={access.config?.can_start ?? false}
            starting={starting}
            startError={startError?.error ?? null}
            startErrorText={startError?.text ?? null}
            clearHistoryErrorText={startError?.clearHistoryText ?? null}
            callerIsAdmin={access.config?.caller_is_admin ?? false}
            onRetry={data.reload}
            onStart={(ref, repeats, clearHistory, askingGroup) => void start(ref, repeats, clearHistory, askingGroup)}
            onOpenSetup={onOpenSetup}
          />
        </>
      )}

      {/* Hosted, the page's tabs are the navigation and drive this content (CV1 E): no tab row of its own. */}
      {!hosted && <SetTabs active={shownTab} onChange={onTabChange} />}
      <TabContent hosted={hosted} shownTab={shownTab}>
        {shownTab !== "runs" && baseline.runId && <p role="status" className="text-secondary">Setting the baseline…</p>}
        {shownTab !== "runs" && baseline.error && <p role="alert" className="text-danger-foreground">{baseline.error}</p>}
        {shownTab === "runs"
          ? <RunsTab group={group} onOpenRun={onOpenRun} onForbidden={onForbidden} onBaselineSet={data.reload} baselineChange={baseline} />
          : shownTab === "fixes"
            ? <SetFixes shown={shown} data={data} onOpenRun={onOpenRun} onForbidden={onForbidden} />
            : <SetOverview group={group} currentRuns={currentRuns} currentVersion={version} versions={versions}
                onOpenRun={onOpenRun} onForbidden={onForbidden} onRun={() => setLaunchOpen(true)} canRun={canLaunch && going == null} onRunEnded={data.refresh} />}
      </TabContent>
    </div>
  )
}

/** The tab panel: the set's own (labelled by its own tab) standalone; hosted, a plain block under the page's panel. */
function TabContent({ hosted, shownTab, children }: { hosted: boolean; shownTab: ScopeTab; children: ReactNode }) {
  if (hosted) return <div>{children}</div>
  return <div role="tabpanel" id="g1e-set-panel" aria-labelledby={`g1e-set-tab-${shownTab}`}>{children}</div>
}

/** The set's Fixes: those of the run its Overview shows (ux-spec Screen 10). */
function SetFixes({ shown, data, onOpenRun, onForbidden }: {
  shown: RunSummary | null
  data: SetsState
  onOpenRun: SetPageProps["onOpenRun"]
  onForbidden: () => void
}) {
  if (shown == null) {
    return <Card className="p-5 text-secondary" data-testid="g1e-set-fixes-none">Fixes appear once a run of this set finishes.</Card>
  }
  return (
    <Fixes
      run={shown}
      runs={data.runs}
      groups={data.groups}
      fromLine={`From the ${runLabel(shown.started_at).replace(/^Run of/, "run of")}, the newest finished run.`}
      onOpenQuestions={(runId, filter) => onOpenRun(runId, filter ? { filter } : undefined)}
      onRunsChanged={data.refresh}
      onForbidden={onForbidden}
    />
  )
}

/** The page's tabs; arrow keys, Home and End move between them (WAI-ARIA tabs). */
function SetTabs({ active, onChange }: { active: ScopeTab; onChange: (tab: ScopeTab) => void }) {
  const buttons = useRef(new Map<ScopeTab, HTMLButtonElement>())
  const onKeyDown = (event: KeyboardEvent<HTMLButtonElement>) => {
    const at = SET_PAGE_TABS.indexOf(active)
    const n = SET_PAGE_TABS.length
    const to = event.key === "ArrowRight" ? (at + 1) % n
      : event.key === "ArrowLeft" ? (at - 1 + n) % n
        : event.key === "Home" ? 0
          : event.key === "End" ? n - 1
            : null
    if (to == null) return
    event.preventDefault()
    onChange(SET_PAGE_TABS[to])
    buttons.current.get(SET_PAGE_TABS[to])?.focus()
  }
  return (
    <div role="tablist" aria-label="Question set views" className="flex gap-1 border-b border-default">
      {SET_PAGE_TABS.map((t) => (
        <button
          key={t}
          ref={(el) => { if (el) buttons.current.set(t, el); else buttons.current.delete(t) }}
          type="button"
          role="tab"
          id={`g1e-set-tab-${t}`}
          aria-selected={active === t}
          aria-controls="g1e-set-panel"
          tabIndex={active === t ? 0 : -1}
          className={tabClass(active === t)}
          onClick={() => onChange(t)}
          onKeyDown={onKeyDown}
          data-testid={`g1e-set-tab-${t}`}
        >
          {TAB_LABEL[t]}
        </button>
      ))}
    </div>
  )
}

/**
 * The Overview (ux-spec Screen 3): the newest finished run against the baseline, with a band for a run going or
 * failed. A question set's, and a scope's over its runs, which says why there's no result its own way
 * (`empty`) and shows the trend under the run.
 */
export function SetOverview({ group, currentRuns, currentVersion, versions, onOpenRun, onForbidden, onRun, canRun, onRunEnded, empty, results, starting = false, onOpenReview }: {
  group: SetGroup
  currentRuns: RunSummary[]
  currentVersion?: number | null
  versions?: readonly BenchmarkVersionEntry[] | null
  /** Walk 3: a new run is starting; the last run's failure no longer speaks for what happens next. */
  starting?: boolean
  /** Walk 3: the scope's review, for the questions waiting for approval; absent on a question set's page. */
  onOpenReview?: () => void
  onOpenRun: SetPageProps["onOpenRun"]
  onForbidden: () => void
  onRun: () => void
  canRun: boolean
  /** A running run finished: the page reloads its runs behind what is shown. */
  onRunEnded: () => void
  /** What shows with no finished run, under any band; the set's own words when absent. */
  empty?: ReactNode
  /** The generated benchmark owns the current result and the trend across tab changes. */
  results?: RunResultsData
}) {
  // A retest's own state doesn't speak for the question set (the Runs tab lists it).
  const latest = latestFullRunOf(currentRuns)
  const shown = shownRunOf(currentRuns)
  const previous = shown == null ? shownRunOf(group.runs) : null
  const previousVersion = previous?.benchmark_version ?? versions?.find((v) => v.dataset_ref === previous?.question_set_ref)?.version
  const previousLabel = previousVersion != null ? `version ${previousVersion}` : previous && versionText(previous) !== "–" ? versionText(previous) : null
  const running = latest != null && (latest.status === "running" || latest.status === "queued") ? latest : null
  const failed = latest?.status === "failed" && !starting ? latest : null
  return (
    <div className="space-y-3" data-testid="g1e-set-overview">
      {running && <RunningBand run={running} showingEarlier={shown != null} onOpenRun={onOpenRun} onEnded={onRunEnded} />}
      {failed && <FailedBand run={failed} onOpenRun={onOpenRun} onForbidden={onForbidden} onRun={onRun} canRun={canRun} />}
      {latest == null && previous ? (
        <p className="font-medium text-primary">
          We haven't checked {currentVersion == null ? "this version" : `version ${currentVersion}`} yet.
        </p>
      ) : shown == null ? empty ?? (
        running == null && (
          <Card className="p-5" data-testid="g1e-set-no-runs">
            <p className="text-secondary">
              {failed ? "No finished run yet." : currentVersion != null ? `We haven't checked version ${currentVersion} yet.`
                : `No results yet. Run the benchmark to see how Genie One answers ${group.name}.`}
            </p>
            {!failed && canRun && <Button size="sm" variant="secondary" className="mt-3" onClick={onRun} data-testid="g1e-set-no-runs-run">Run benchmark</Button>}
          </Card>
        )
      ) : (
        <ShownRun key={shown.run_id} run={shown} results={results} runs={group.runs} onOpenRun={onOpenRun} onForbidden={onForbidden} onOpenReview={onOpenReview} />
      )}
      {previous && (
        <button type="button" className="text-left text-accent underline-offset-4 hover:underline"
          onClick={() => onOpenRun(previous.run_id)} data-testid="g1e-earlier-run">
          View earlier result{previousLabel && ` for ${previousLabel}`} · {runLabel(previous.started_at)}{previous.status === "partial" && " · Partial"}
        </button>
      )}
      {shown != null && results?.run === shown && (
        <AccuracyTrendCard runs={currentRuns} shown={shown} baselineId={baselineIdOf(currentRuns, shown)} history={results.history} tableBelow={false} testId="g1e-scope-trend" />
      )}
    </div>
  )
}

function ShownRun({ run, results, runs, onOpenRun, onForbidden, onOpenReview }: {
  run: RunSummary
  results?: RunResultsData
  /** Walk 3: the scope's review, for the questions waiting for approval. */
  onOpenReview?: () => void
  /** The set's listed runs, where the baseline usually is. */
  runs: readonly RunSummary[]
  onOpenRun: SetPageProps["onOpenRun"]
  onForbidden: () => void
}) {
  // A benchmark run's headline is its answer-key levels, with or without the blended headline (gap 9):
  // with only the levels, the Overview's other blocks still show (frame 03-overview, a 2026-11-24).
  const benchmark = run.benchmark_version != null
  const baselineLoad = useBaselineRun(run, runs, onForbidden)
  const base = baselineLoad.status === "ready" ? baselineLoad.data : null
  const h = run.headline ?? null
  if (h == null && !benchmark) {
    return (
      <Card className="p-5 text-secondary" data-testid="g1e-set-no-headline">
        {NO_HEADLINE_TEXT}{" "}
        <button type="button" className="text-accent underline-offset-4 hover:underline" onClick={() => onOpenRun(run.run_id)}>Open the run</button>
      </Card>
    )
  }
  const identity = answeredAsText(run.eval_identity, run.eval_principal_name)
  const isBaseline = run.baseline?.run_id === run.run_id
  return (
    <>
      <p className="wrap-anywhere text-secondary" data-testid="g1e-set-latest">
        <button type="button" className="text-accent underline-offset-4 hover:underline" onClick={() => onOpenRun(run.run_id)}>
          Latest {runLabel(run.started_at).replace(/^Run/, "run")}
        </button>
        {" "}<RunStatusPill status={run.status} />
        {!benchmark && identity && ` · ${identity}`}
        {run.baseline != null && !isBaseline && (
          <> <TermText>vs baseline:</TermText> <button type="button" className="text-accent underline-offset-4 hover:underline"
            onClick={() => onOpenRun(run.baseline!.run_id)}>{base != null ? runLabel(base.started_at).replace(/^Run/, "run") : "the baseline run"}</button></>
        )}
      </p>
      <RunResults run={run} results={results} baseline={base} onForbidden={onForbidden} onOpenReview={onOpenReview}
        onOpenQuestions={(filter) => onOpenRun(run.run_id, { filter })}
        onOpenAnswers={() => onOpenRun(run.run_id, { tab: "questions" })}
        onOpenFixes={() => onOpenRun(run.run_id, { tab: "recommendations" })} />
    </>
  )
}

function RunningBand({ run, showingEarlier, onOpenRun, onEnded }: { run: RunSummary; showingEarlier: boolean; onOpenRun: SetPageProps["onOpenRun"]; onEnded: () => void }) {
  const { progress } = useRunProgress(run.run_id, true, onEnded)
  const total = progress?.asks_total ?? null
  return (
    <Card className="p-4" data-testid="g1e-set-running" role="status">
      <p className="text-primary">
        ◐ Run in progress{progress != null && total != null ? ` · asking ${progress.asks_done} of ${total}` : ""} · started <RelativeTime iso={run.started_at} /> ·{" "}
        <button type="button" className="text-accent underline-offset-4 hover:underline" onClick={() => onOpenRun(run.run_id)}>View run</button>
      </p>
      {showingEarlier && <p className={cn("mt-1 text-muted", TYPE.small)}>Showing the last finished run until this one is graded.</p>}
    </Card>
  )
}

function FailedBand({ run, onOpenRun, onForbidden, onRun, canRun }: {
  run: RunSummary
  onOpenRun: SetPageProps["onOpenRun"]
  onForbidden: () => void
  onRun: () => void
  canRun: boolean
}) {
  const [detail] = useLoad(run.run_id, async () => ({ built: true as const, data: await getGenieOneEvalRun(run.run_id) }), onForbidden)
  // Only the plain-words reasons; the raw error stays on the run's page.
  const reason = detail.status === "ready" ? historyErrorText(detail.data.error) : null
  return (
    <Card className="border-danger p-4" data-testid="g1e-set-failed" role="alert">
      <p className="text-primary">
        The last run failed{reason ? `: ${reason}` : "."}
      </p>
      <p className="mt-1 flex gap-3">
        <button type="button" className="text-accent underline-offset-4 hover:underline" onClick={() => onOpenRun(run.run_id)}>See what happened</button>
        {canRun && <button type="button" className="text-accent underline-offset-4 hover:underline" onClick={onRun}>Run again</button>}
      </p>
    </Card>
  )
}
