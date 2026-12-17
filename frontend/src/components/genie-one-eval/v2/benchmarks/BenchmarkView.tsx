/**
 * A benchmark's view on the Benchmarks screen. its own module, which the page
 * loads lazily at the view's boundary, so the list's first paint carries none of what only a view draws (the scope
 * page's Benchmark view, the ground-truth editor, its SQL and Markdown):
 * - a generated benchmark's view: the scope page's Benchmark view (`BenchmarkScreen`), mounted without its scope context;
 * - an authored benchmark's view: its versions, the chosen version's questions with their ground truth, origin and
 *   grader (GET .../versions/{n}/items), the version's runs (GET /runs?question_set_ref=<its dataset>, in the scope page's
 *   runs table), and Run benchmark on it (the scope Benchmark's own `useRunBenchmark` and `RunBenchmarkButton`), with a
 *   going run's progress (Home's `RunningLine`).
 */
import { useEffect, useRef, useState } from "react"
import { Button } from "@/components/ui/button"
import { Skeleton } from "@/components/ui/skeleton"
import { listBenchmarkVersionItems, listBenchmarkVersions, listBenchmarks, listGenieOneEvalRuns } from "@/lib/api"
import { anotherRunGoing } from "@/lib/genie-one-eval-progress"
import type { SetGroup } from "@/lib/genie-one-eval-v2"
import { cn } from "@/lib/utils"
import type { GenieOneEvalAccess } from "@/hooks/useGenieOneEvalAccess"
import type { Benchmark, BenchmarkRecordItem, BenchmarkVersionEntry, RunSummary } from "@/types"
import { RunningLine } from "../home/Home"
import { RUNS_LIMIT } from "../home/useSets"
import { built, useLoad, type Load } from "../results/useLoad"
import { RunBenchmarkButton } from "../scope-page/run-benchmark"
import { useRunBenchmark } from "../scope-page/useRunBenchmark"
import { RunsTab } from "../set/RunsTab"
import { GroundTruthEditor } from "../questions/QuestionWorkspace"
import { apiGroundTruthClient, useGroundTruthEditing, type GroundTruthClient, type GroundTruthEditing } from "../questions/ground-truth"
import { Card, PageHead } from "../shell/visual"
import { RADIUS, TYPE } from "../shell/visual-tokens"
import { pendingDraft, type BenchmarkChatEntry } from "../../chat/benchmark-entry"
import {
  NO_RUNS_TEXT, NO_VERSION_TEXT, RUNS_LOAD_ERROR_TEXT, VERSION_RUN_GOING_TEXT, gradedText, originText,
  versionLabel, EDIT_GROUND_TRUTH_TEXT, EDITING_OFF_TEXT, NO_QUESTIONS_TEXT, editNewestText, runsCappedText,
} from "./benchmarks-view"
import { BenchmarkScreen } from "../benchmark/BenchmarkScreen"
import { BenchmarksLoadError as LoadError } from "./BenchmarksLoadError"
import { CONVERSATION_WORD, turnLabel } from "@/lib/genie-one-eval-conversation"
import { Markdown } from "../Markdown"
import { answerHasMarkdown, answerPreviewText } from "../markdown-sources"

export interface BenchmarkViewProps {
  access: GenieOneEvalAccess
  benchmarkId: string
  /** the version the view opens at; its newest when absent or not among its versions. */
  version?: number
  onForbidden: () => void
  onOpenRun: (runId: string) => void
  onOpenSetup: () => void
  onOpenChat?: (entry: BenchmarkChatEntry) => void
  /** A generated benchmark's scope page, on its Benchmark step (offered to a caller who isn't its owner). */
  onOpenScopeBenchmark?: (scopeId: string) => void
  /** The ground truth editing's routes (Q4's hook); api.ts's by default, a stand-in in tests. */
  groundTruthClient?: GroundTruthClient
  /** One h1 per screen (walk): 2 when a benchmark's page above it holds the h1. */
  headingLevel?: 1 | 2
  /**
   * The benchmark list the page above already holds. Given, the view reads no list of its own (its name and
   * scope come from it); absent, the list's first paint is read (GET /benchmarks?runs=false: no runs are needed here).
   */
  benchmarks?: readonly Benchmark[]
}

/** The list this view names its benchmark from: the page's own, else the list's first paint (no runs are read for a name). */
function useBenchmarkList(benchmarks: readonly Benchmark[] | undefined, onForbidden: () => void): [Load<Benchmark[]>, () => void] {
  const [read, retry] = useLoad(benchmarks === undefined ? "benchmarks" : null,
    () => built(listBenchmarks("first_paint")), onForbidden)
  if (benchmarks !== undefined) return [{ status: "ready", data: [...benchmarks] }, retry]
  return [read, retry]
}

/** A benchmark's view on this screen (one benchmark view): a generated one is the scope page's Benchmark view
 *  without its scope context (no Generate band, Regenerate or review line), titled with its name; an authored one is
 *  `AuthoredBenchmarkScreen`. */
export function BenchmarkView(props: BenchmarkViewProps) {
  const { benchmarkId, onForbidden, onOpenScopeBenchmark, benchmarks } = props
  const [named, retry] = useBenchmarkList(benchmarks, onForbidden)
  if (named.status === "loading") {
    return (
      <div className="space-y-4" data-testid="g1e-benchmark-view" data-state="loading" aria-busy="true">
        <PageHead title={benchmarkId} headingLevel={props.headingLevel} />
        <Skeleton className="h-48 w-full" />
      </div>
    )
  }
  if (named.status !== "ready" || !Array.isArray(named.data)) {
    return <LoadError error={named.status === "error" ? named.error : null} onRetry={retry} />
  }
  const benchmark = named.data.find((b) => b.benchmark_id === benchmarkId) ?? null
  const scopeId = benchmark?.source === "generated" ? benchmark.scope_id : null
  if (benchmark != null && scopeId) {
    return (
      <BenchmarkScreen key={scopeId} access={props.access} scopeId={scopeId} title={benchmark.name} version={props.version} onForbidden={onForbidden}
        headingLevel={props.headingLevel}
        onOpenRun={props.onOpenRun} onOpenSetup={props.onOpenSetup} groundTruthClient={props.groundTruthClient}
        onOpenScopeBenchmark={onOpenScopeBenchmark ? () => onOpenScopeBenchmark(scopeId) : undefined} />
    )
  }
  return <AuthoredBenchmarkScreen {...props} />
}

export type AuthoredBenchmarkScreenProps = Omit<BenchmarkViewProps, "onOpenScopeBenchmark">

/** An authored benchmark: its versions (newest first), the chosen one's questions and runs, Run benchmark on it, and
 *  each question's ground truth edited through Q4's draft flow. */
export function AuthoredBenchmarkScreen({ access, benchmarkId, version, onForbidden, onOpenRun, onOpenSetup, onOpenChat,
  groundTruthClient = apiGroundTruthClient, headingLevel, benchmarks }: AuthoredBenchmarkScreenProps) {
  const [versions, retryVersions] = useLoad(`benchmark-versions:${benchmarkId}`, () => built(listBenchmarkVersions(benchmarkId)), onForbidden)
  const [picked, setPicked] = useState<number | null>(version ?? null)
  // a re-read (after a save) keeps the versions on screen, never blanking the view.
  // Held as state, adjusted while rendering (React's derived-state pattern), so a re-read's loading keeps the last list.
  const [lastList, setLastList] = useState<BenchmarkVersionEntry[] | null>(null)
  const readList = versions.status === "ready" && Array.isArray(versions.data) ? versions.data : null
  if (readList != null && readList !== lastList) setLastList(readList)
  const list: BenchmarkVersionEntry[] = readList ?? (versions.status === "loading" ? lastList ?? [] : [])
  const shown = list.find((v) => v.version === picked) ?? list[0] ?? null
  const newest = list.reduce((n, v) => Math.max(n, v.version), 0)
  const [runs, retryRuns] = useLoad(
    shown == null ? null : `benchmark-runs:${shown.dataset_ref}`,
    () => built(listGenieOneEvalRuns(RUNS_LIMIT, shown!.dataset_ref)),
    onForbidden,
  )
  const runList: RunSummary[] = runs.status === "ready" && Array.isArray(runs.data) ? runs.data : []
  // a version read with no questions has nothing to run.
  const [emptyAt, setEmptyAt] = useState<string | null>(null)
  const runnable = shown != null && emptyAt === shown.dataset_ref ? null : shown
  const run = useRunBenchmark({ access, version: runnable, runs: runs.status === "ready" && Array.isArray(runs.data) ? runList : null,
    onOpenRun, onForbidden, onRunsChanged: retryRuns })
  // The benchmark's name, from the list the page already holds, else its first paint; its key until then.
  const [named] = useBenchmarkList(benchmarks, onForbidden)
  const benchmark = named.status === "ready" && Array.isArray(named.data) ? named.data.find((b) => b.benchmark_id === benchmarkId) ?? null : null
  const title = benchmark?.name ?? benchmarkId
  // Q4's editing, with the shown version's dataset as the version it edits from (it confirms the benchmark and version).
  const editing = useGroundTruthEditing(shown == null ? null : { question_set_ref: shown.dataset_ref, scope_id: null,
    benchmark_version: null, benchmark_id: benchmarkId, dataset_ref: shown.dataset_ref }, groundTruthClient)
  const savedVersion = editing.state === "ready" ? editing.draft.saved?.version ?? null : null
  const canChat = onOpenChat && benchmark?.source === "authored" && readList && shown?.version === newest
    && shown.benchmark_id === benchmarkId && editing.state === "ready" && editing.runVersion === newest
    && (!editing.editing || (savedVersion === newest && editing.draft.saved?.revision === editing.draft.draft?.revision))
  const [drafts] = useLoad(canChat ? `my-drafts:${benchmarkId}:${newest}` : null,
    () => built(groundTruthClient.drafts()), onForbidden)
  const pending = canChat && drafts.status === "ready" && Array.isArray(drafts.data)
    ? pendingDraft(drafts.data, benchmarkId, newest) : undefined
  const enter = canChat ? (question?: BenchmarkChatEntry["question"]) => onOpenChat({
    benchmarkId, name: title, version: newest, question, resumeId: pending?.draft_id,
  }) : undefined
  // A save writes a new version: the versions are read again once for it (the reloaded list then shows it).
  const reloadedFor = useRef<number | null>(null)
  useEffect(() => {
    if (savedVersion == null || reloadedFor.current === savedVersion) return
    reloadedFor.current = savedVersion
    retryVersions()
  }, [savedVersion, retryVersions])
  if (versions.status === "loading" && lastList == null) {
    return (
      <div className="space-y-4" data-testid="g1e-authored" data-state="loading" aria-busy="true">
        <PageHead title={title} headingLevel={headingLevel} />
        <Skeleton className="h-48 w-full" />
      </div>
    )
  }
  if (versions.status !== "ready" && versions.status !== "loading") {
    return <LoadError error={versions.status === "error" ? versions.error : null} onRetry={retryVersions} />
  }
  if (shown == null) {
    return (
      <div className="space-y-4" data-testid="g1e-authored" data-state="empty">
        <PageHead title={title} headingLevel={headingLevel} />
        <Card className="text-secondary" data-testid="g1e-authored-empty">{NO_VERSION_TEXT}</Card>
      </div>
    )
  }
  const going = anotherRunGoing(runList)
  const group: SetGroup = { key: `benchmark:${shown.dataset_ref}`, name: versionLabel(shown.version), current: null, versions: [], runs: runList }
  return (
    <div className="space-y-4" data-testid="g1e-authored" data-state="ready">
      <PageHead
        title={headingLevel === 2 ? versionLabel(shown.version) : title}
        headingLevel={headingLevel}
        subtitle={headingLevel === 2 ? undefined : versionLabel(shown.version)}
        actions={<RunBenchmarkButton run={run} onOpenRun={onOpenRun} onOpenSetup={onOpenSetup} testId="g1e-authored-run"
          goingText={VERSION_RUN_GOING_TEXT} />}
      />
      {going != null && <p><RunningLine run={going} onOpenRun={onOpenRun} onEnded={retryRuns} testId="g1e-authored-running" /></p>}
      {list.length > 1 && (
        <div className="flex flex-wrap gap-2" role="group" aria-label="Versions" data-testid="g1e-authored-versions">
          {list.map((v) => (
            <Button key={v.version} size="sm" variant={v.version === shown.version ? "default" : "secondary"} aria-pressed={v.version === shown.version}
              onClick={() => setPicked(v.version)} data-testid="g1e-authored-version">
              {versionLabel(v.version)}
            </Button>
          ))}
        </div>
      )}
      {/* B1 (pre-walk review 2): a save starts from the newest version, so only it offers Edit; an older one says where. */}
      {editing.state === "ready" && shown.version !== newest && (
        <p className={cn("text-secondary", TYPE.small)} data-testid="g1e-authored-edit-newest">
          {editNewestText(versionLabel(shown.version), versionLabel(newest))}
        </p>
      )}
      {editing.state === "off" && (
        <p className={cn("text-secondary", TYPE.small)} data-testid="g1e-authored-editing-off">{EDITING_OFF_TEXT[editing.reason]}</p>
      )}
      {pending && enter && (
        <div className={cn(TYPE.small, "flex flex-wrap items-center gap-2 border-l-2 border-accent bg-sunken px-3 py-2")} data-testid="g1e-authored-pending">
          <p role="status">You have draft changes not in version {shown.version}. Runs still use the saved version.</p>
          <Button size="sm" variant="outline" onClick={() => enter()}>Review draft in Chat</Button>
        </div>
      )}
      <VersionItems key={shown.version} benchmarkId={benchmarkId} version={shown.version} onForbidden={onForbidden} onChat={enter}
        editing={editing.state === "ready" && shown.version === newest ? editing : null}
        onEmpty={() => setEmptyAt(shown.dataset_ref)} />
      <section className="space-y-2" aria-label={`Runs of ${versionLabel(shown.version)}`} data-testid="g1e-authored-runs">
        <h2 className={cn("text-primary", TYPE.h3)}>Runs</h2>
        {runs.status === "loading" ? <Skeleton className="h-24 w-full" />
          : runs.status === "error" ? <LoadError error={runs.error} onRetry={retryRuns} text={RUNS_LOAD_ERROR_TEXT} />
          : <RunsTab group={group} onOpenRun={onOpenRun} onForbidden={onForbidden} onBaselineSet={retryRuns} versionHeading="Version"
              empty={<p className="text-secondary" data-testid="g1e-authored-runs-empty">{NO_RUNS_TEXT}</p>} />}
        {runs.status === "ready" && runList.length >= RUNS_LIMIT && (
          <p className={cn("text-muted", TYPE.small)} data-testid="g1e-authored-runs-capped">{runsCappedText(RUNS_LIMIT)}</p>
        )}
      </section>
    </div>
  )
}

function VersionItems({ benchmarkId, version, onForbidden, editing, onEmpty, onChat }: {
  benchmarkId: string
  version: number
  onChat?: (question: { id: string; text: string }) => void
  onForbidden: () => void
  /** Q4's editing, ready once the version is confirmed; null while it resolves or when it's off. */
  editing: Extract<GroundTruthEditing, { state: "ready" }> | null
  /** told when the version holds no question, so Run turns off. */
  onEmpty: () => void
}) {
  const [items, retry] = useLoad(`benchmark-items:${benchmarkId}:${version}`, () => built(listBenchmarkVersionItems(benchmarkId, version)), onForbidden)
  const none = items.status === "ready" && Array.isArray(items.data) && items.data.length === 0
  useEffect(() => { if (none) onEmpty() }, [none, onEmpty])
  if (items.status === "loading") return <Skeleton className="h-48 w-full" />
  if (items.status !== "ready" || !Array.isArray(items.data)) {
    return <LoadError error={items.status === "error" ? items.error : null} onRetry={retry} />
  }
  if (items.data.length === 0) return <p className="text-secondary" data-testid="g1e-authored-no-questions">{NO_QUESTIONS_TEXT}</p>
  return (
    <ol aria-label={`Questions of ${versionLabel(version)}`} className={cn(RADIUS.card, "min-w-0 border border-default bg-surface")}>
      {items.data.map((item: BenchmarkRecordItem, index) => (
        <li key={item.question_id} className="min-w-0 space-y-2 border-default wrap-anywhere p-4 not-first:border-t" data-testid="g1e-authored-item" data-conversation={item.turns ? true : undefined}>
          <div className="flex flex-wrap items-start justify-between gap-x-4 gap-y-1">
            <div className="min-w-0 flex-1 basis-72">
              <h3 className={cn(TYPE.body, "font-medium text-primary")} data-testid="g1e-authored-question">
                <span className="mr-2 tabular-nums text-muted">{index + 1}.</span>
                {item.turns ? `${CONVERSATION_WORD} · ${item.turns.length} turns` : item.question}
              </h3>
              <p className={cn(TYPE.small, "text-secondary")}>
                <span data-testid="g1e-authored-graded">{gradedText(item)}</span> · <span data-testid="g1e-authored-origin">{originText(item.origin)}</span>
              </p>
            </div>
            {editing && <div className="flex flex-wrap items-center gap-1">
              {onChat && item.origin === "chat" && !item.turns?.length && (
                <Button size="sm" variant="outline" data-testid="g1e-authored-chat" aria-label={`Ask again in Chat: ${item.question}`}
                  onClick={() => onChat({ id: item.question_id, text: item.question })}>Ask again in Chat</Button>
              )}
              <Button size="sm" variant="ghost" onClick={() => editing.edit(item.question_id)} data-testid="g1e-authored-edit">
                {EDIT_GROUND_TRUTH_TEXT}
              </Button>
            </div>}
          </div>
          {item.goal && <p className={cn("text-muted", TYPE.small)} data-testid="g1e-authored-goal">Goal: {item.goal}</p>}
          {item.turns ? (
            <ol className="space-y-2">
              {item.turns.map((t) => (
                <li key={t.turn} className="space-y-1" data-testid="g1e-authored-turn" data-turn={t.turn}>
                  <p className="text-primary">{turnLabel(t.turn)} · {t.question}</p>
                  <GroundTruthLines answer={t.expected_answer} facts={t.expected_facts} sources={t.expected_sources} />
                </li>
              ))}
            </ol>
          ) : <GroundTruthLines answer={item.expected_answer} facts={item.expected_facts} sources={item.expected_sources} />}
          {editing?.editing === item.question_id && (
            <div data-testid="g1e-authored-editing"><GroundTruthEditor questionId={item.question_id} editing={editing} keepsWords="version" /></div>
          )}
        </li>
      ))}
    </ol>
  )
}

/**
 * An expected answer in the list, as its plain preview (answerPreviewText, the one rule), never its Markdown
 * source; one that holds Markdown opens to the whole answer, rendered as Chat renders it.
 */
function ExpectedAnswer({ answer }: { answer: string }) {
  const preview = answerPreviewText(answer)
  const markdown = answerHasMarkdown(answer)
  return (
    <>
      <span data-testid="g1e-authored-answer-preview">{preview.length > 220 ? `${preview.slice(0, 220)}…` : preview}</span>
      {(markdown || preview.length > 220) && (
        <details className="mt-1">
          <summary className={cn("cursor-pointer text-accent", TYPE.small)}>Show the whole answer</summary>
          {markdown ? <Markdown text={answer} className="mt-1 text-primary" testId="g1e-authored-answer-full" />
            : <p className="whitespace-pre-wrap" data-testid="g1e-authored-answer-full">{answer}</p>}
        </details>
      )}
    </>
  )
}

function GroundTruthLines({ answer, facts, sources }: {
  answer: string | null
  facts: readonly string[]
  sources: BenchmarkRecordItem["expected_sources"]
}) {
  return (
    <div className={cn(TYPE.body, "min-w-0 space-y-1 text-secondary")}>
      <div data-testid="g1e-authored-answer">
        {answer ? <><span className="font-medium">Expected answer: </span><ExpectedAnswer answer={answer} /></>
          : !facts.length && "No expected answer or facts in this version."}
      </div>
      {facts.length > 0 && <p data-testid="g1e-authored-facts"><span className="font-medium">Facts: </span>{facts.join("; ")}</p>}
      {sources.length > 0 && <p className={TYPE.small} data-testid="g1e-authored-sources">
        Sources: {sources.map((s) => s.name || s.ref).join(", ")}
      </p>}
    </div>
  )
}
