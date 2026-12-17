/**
 * A scope's Benchmark (UX-v2-13; ux-spec Screen 7): its versions, the level mix
 * with scored and held out, coverage by domain (or asset) and question shape with
 * what isn't covered, the imported sets, the questions with their ground truth
 * (each opens the Question panel with its level, pattern and review), Regenerate (through the Plan, where the estimate and the cost cap gate it), the
 * Generating band, an older version's runs with Compare, and the optional review
 * by pattern. Keys read in ADR-058's words (`answer-key.ts`).
 */
import { Fragment, useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from "react"
import { Button } from "@/components/ui/button"
import { Skeleton } from "@/components/ui/skeleton"
import {
  getGenieOneEvalScope, getGenieOneEvalScopeAccess, listGenieOneEvalBenchmarkItems, listGenieOneEvalImportedQuestions, listGenieOneEvalRunRecommendations,
  listGenieOneEvalRuns, listGenieOneEvalScopeBenchmarks,
} from "@/lib/api"
import { errorMessage, isUpstream } from "@/lib/genie-one-eval"
import { patternReadKey, waitingPatternsOf } from "@/lib/genie-one-eval-review"
import { questionShapeText, SCOPES_NOT_BUILT_TEXT } from "@/lib/genie-one-eval-scope"
import { cn } from "@/lib/utils"
import type {
  BenchmarkItem, BenchmarkVersionInfo, ForecastShare, ImportedQuestion, PatternCard, PatternDecision, PatternList, ScopeAccess,
} from "@/types"
import { UpstreamError } from "../../UpstreamError"
import { ScopesDeadEnd } from "../../scope/ScopesDeadEnd"
import { ReviewLine } from "../../review/ReviewLine"
import { useReviewPatterns } from "../../review/useReviewPatterns"
import { usePatternDecision } from "../../review/usePatternDecision"
import { BenchmarkQuestionPanel } from "../questions/BenchmarkQuestionPanel"
import { built, useLoad } from "../results/useLoad"
import { Card, Columns, CountChip, DataTable, PageHead, StatusPill } from "../shell/visual"
import { RADIUS, TYPE } from "../shell/visual-tokens"
import { TermText } from "../shell/Term"
import { ORIGIN_WORDS } from "../benchmarks/benchmarks-view"
import { KEY_DISPLAY, LEVELS, LEVEL_UNAVAILABLE_TEXT, keyWordOf } from "./answer-key"
import type { AnswerKeyWord } from "./answer-key"
import {
  FILTERS, NOTHING_GENERATED_FIXES_TEXT, NO_VERSION_DOMAINS, countOf, domainCoverageOf, domainNoteText, figuresOf, fixRunsOf, forecastLineText, hasImportedSets,
  importedFilesOf, importedOnlyText, importedSetsParts, isAskable, isRetired, isSetAside,
  keyWrongFixesOf, matchesFilter, matchesSearch, needsReview, newestFirst, notCoveredText, nothingGeneratedText, olderVersionText, percentText, regenerateText,
  setAsideLineText, setAsideReasonsOf, versionDiffOf, versionDomainsOf,
} from "./benchmark-view"
import type { BenchmarkFigures, BenchmarkFilter, Coverage, DomainNote, FixLink, OpenBenchmarkFix, SetAsideReasons, VersionDomains, WordCounts } from "./benchmark-view"
import { LevelExplainerLink } from "../levels/LevelExplainer"
import { LevelMarker } from "../levels/LevelMarker"
import { RetiredLine } from "./RetiredLine"
import { BenchmarkPanelAdds } from "./BenchmarkPanelAdds"
import type { PatternLookup } from "./BenchmarkPanelAdds"
import { GenerateBand } from "./GenerateBand"
import type { GenieOneEvalAccess } from "@/hooks/useGenieOneEvalAccess"
import { RunBenchmarkButton } from "../scope-page/run-benchmark"
import { repeatsOf, useRunBenchmark, useScopeRuns, useVersionEstimate } from "../scope-page/useRunBenchmark"
import { RelativeTime } from "../../RelativeTime"
import { RunsTab } from "../set/RunsTab"
import { GroundTruthEditor } from "../questions/QuestionWorkspace"
import { NOT_OWNER_TEXT, apiGroundTruthClient, useGroundTruthEditing, type GroundTruthClient, type GroundTruthEditing } from "../questions/ground-truth"
import { EDIT_GROUND_TRUTH_TEXT, OPEN_SCOPE_BENCHMARK_TEXT, correctedText, editNewestText } from "../benchmarks/benchmarks-view"

export interface BenchmarkScreenProps {
  /** Setup and access, for Run benchmark. */
  access: GenieOneEvalAccess
  scopeId: string
  onForbidden: () => void
  /** A run Run benchmark started, or the scope's run already going. */
  onOpenRun: (runId: string) => void
  onOpenSetup: () => void
  // the scope context. The scope page passes all three, and gets its Generate band,
  // Regenerate, the review line, Plan links and the evaluation identity's access read; the Benchmarks screen passes
  // none, and gets the versions, the questions and Run, with the benchmark's name and the shown version's runs.
  /** Generate starts from the Plan, which shows the estimate and holds the cost cap. */
  onOpenPlan?: () => void
  onStartReview?: (version: number) => void
  onReviewLock?: (locked: boolean) => void
  /** A 501's way on: back to Benchmarks. */
  onBackToBenchmarks?: () => void
  /** One h1 per screen (walk): 2 when a benchmark's page above it holds the h1. */
  headingLevel?: 1 | 2
  /** A key-wrong question's fix: the run that found it, opened on its Fixes. */
  onOpenFix?: OpenBenchmarkFix
  /** The Benchmarks screen's title, the benchmark's name; the scope page's is "Benchmark". */
  title?: string
  /** A link from Chat or Review. Only an unversioned link defaults to the current version. */
  version?: number
  /** The Benchmarks screen's way to the scope page's Benchmark, offered to a caller the drafts route refuses as not an
   *  owner (B6's non-owner line, kept). The scope page passes none. */
  onOpenScopeBenchmark?: () => void
  /** Q4's ground-truth editing routes; api.ts's by default, a stand-in in tests. */
  groundTruthClient?: GroundTruthClient
}

/** The scope context's three ways out, when the scope page passes them. */
interface ScopeContext {
  onOpenPlan: () => void
  onStartReview: (version: number) => void
  onBackToBenchmarks: () => void
}

export const NO_BENCHMARK_TEXT = "No benchmark yet. Plan the questions, then generate."
export const BENCHMARK_LOAD_ERROR_TEXT = "Couldn't load the benchmark."
export const EXPECT_REFUSAL_TEXT = "Expect refusal"
export const OUT_OF_SCOPE_MEANS_TEXT = "out of scope: expect \"no data\", not a number"
export const AMBIGUITY_TESTS_TEXT = "read more than one way, kept as ambiguity tests"
/** An imported question's Means and From cells, in the prototype's words. */
export const IMPORTED_MEANS_TEXT = "Imported"
// From reads the one origin map (benchmarks-view ORIGIN_WORDS); an imported set is a CSV import.
const IMPORTED_FROM_TEXT = ORIGIN_WORDS.csv
export const NO_MATCH_TEXT = "No questions match the search and filter."
export const SHOW_ALL_TEXT = "Show all questions"
/** A non-owner's view of a version's items. */
export const KEYS_HIDDEN_TEXT = "You can see the questions. Ground truth and calculations are hidden because you're not an owner of this scope."
const HIDDEN_TEXT = "Hidden"
const OTHER_KIND_TEXT = { out_of_scope: "out of scope", ambiguous: "ambiguous", follow_up: "follow-up", persona: "persona" } as const
const FILTER_TEXT: Readonly<Record<BenchmarkFilter, string>> = {
  all: "All",
  // A level filter reads with the level's one marker, as every screen shows it.
  certified: `${KEY_DISPLAY.certified.icon} ${KEY_DISPLAY.certified.word}`,
  defined: `${KEY_DISPLAY.defined.icon} ${KEY_DISPLAY.defined.word}`,
  inferred: `${KEY_DISPLAY.inferred.icon} ${KEY_DISPLAY.inferred.word}`,
  handoff: `${KEY_DISPLAY.handoff.icon} ${KEY_DISPLAY.handoff.word}`,
  not_scored: `${KEY_DISPLAY.not_scored.icon} ${KEY_DISPLAY.not_scored.word}`,
  held_out: "Held out",
  from_import: "From import",
  needs_review: "Needs review",
  set_aside: "Set aside",
  retired: "Retired",
}
const NO_FORBIDDEN = () => {}
const NO_FIXES: ReadonlyMap<string, FixLink> = new Map()
/** The run list's page, the API's largest; an older version used by more says "100+". */
const RUNS_LIMIT = 100

const questions = (n: number) => `${n} ${n === 1 ? "question" : "questions"}`
const dateText = (iso: string) => {
  const d = new Date(iso)
  return Number.isNaN(d.getTime()) ? "" : d.toLocaleDateString(undefined, { day: "numeric", month: "short", year: "numeric" })
}
const versionLabel = (v: BenchmarkVersionInfo, current: boolean) => `v${v.benchmark_version}${current ? " (current)" : ""}`

export function BenchmarkScreen({ access: evalAccess, scopeId, onForbidden, onOpenRun, onOpenSetup, onOpenPlan, onStartReview, onReviewLock,
  onBackToBenchmarks, onOpenFix, title = "Benchmark", version, onOpenScopeBenchmark, groundTruthClient = apiGroundTruthClient, headingLevel }: BenchmarkScreenProps) {
  const ctx: ScopeContext | null = onOpenPlan && onStartReview && onBackToBenchmarks ? { onOpenPlan, onStartReview, onBackToBenchmarks } : null
  const [read, retryRead] = useLoad(`benchmarks:${scopeId}`, () => listGenieOneEvalScopeBenchmarks(scopeId), onForbidden)
  // A ground-truth save writes a new version; the versions are read again once for it, quietly (the shown
  // version and its open question stay up until the new list is in).
  const [savedAt, setSavedAt] = useState<number | null>(null)
  const [reread, retryReread] = useLoad(savedAt == null ? null : `benchmarks:${scopeId}:saved:${savedAt}`,
    () => listGenieOneEvalScopeBenchmarks(scopeId), onForbidden)
  const versions = savedAt != null && reread.status === "ready" ? reread : read
  const retryVersions = useCallback(() => { retryRead(); retryReread() }, [retryRead, retryReread])
  // The scope's own read, for the forecast and the version Regenerate makes from; optional, so a failure shows neither.
  const [scope] = useLoad(`bench-scope:${scopeId}`, () => getGenieOneEvalScope(scopeId), NO_FORBIDDEN)
  const [picked, setPicked] = useState<number | null>(version ?? null)
  const [linked, setLinked] = useState(version)
  const [confirming, setConfirming] = useState(false)
  const [reviewLocked, setReviewLocked] = useState(false)
  useLayoutEffect(() => { onReviewLock?.(reviewLocked) }, [onReviewLock, reviewLocked])
  const regenerateRef = useRef<HTMLButtonElement>(null)
  const cancelRef = useRef<HTMLButtonElement>(null)
  const wasConfirming = useRef(false)
  useEffect(() => {
    if (confirming) cancelRef.current?.focus()
    else if (wasConfirming.current) regenerateRef.current?.focus()
    wasConfirming.current = confirming
  }, [confirming])

  const validList = versions.status === "ready" && Array.isArray(versions.data)
    && versions.data.every((v) => v?.scope_id === scopeId && Number.isSafeInteger(v.benchmark_version)
      && v.benchmark_version > 0 && typeof v.dataset_ref === "string" && v.dataset_ref.trim() !== "")
    && new Set(versions.data.map((v) => v.benchmark_version)).size === versions.data.length
  const list = validList ? newestFirst(versions.data) : []
  const current = list[0] ?? null
  const shown = picked == null ? current : list.find((v) => v.benchmark_version === picked) ?? null
  const loadedScope = scope.status === "ready" && scope.data != null && typeof scope.data === "object" ? scope.data : null
  const scopeVersion = typeof loadedScope?.version === "number" ? loadedScope.version : current?.scope_version ?? null
  const readiness = loadedScope?.readiness
  const resolution = loadedScope?.resolution
  // The domains are the ones the version was generated from, at its own scope version. The live read
  // serves that when it is the same version; once the scope has moved on, the scope is read at the version's number.
  const shownVersion = shown?.scope_version
  const liveIsShown = shown != null && resolution != null && resolution.scope_version === shown.scope_version
  const readsVersion = typeof shownVersion === "number" && !liveIsShown && scope.status !== "loading"
  const [atScope] = useLoad(
    readsVersion ? `bench-scope-at:${scopeId}:${shownVersion}` : null,
    () => getGenieOneEvalScope(scopeId, shownVersion),
    NO_FORBIDDEN,
  )
  const domainRead = shown == null ? NO_VERSION_DOMAINS
    : typeof shownVersion !== "number" ? { ...NO_VERSION_DOMAINS, note: "unknown" as const }
    : liveIsShown ? versionDomainsOf(loadedScope, shownVersion)
    : atScope.status === "ready" ? versionDomainsOf(atScope.data, shownVersion)
    : atScope.status === "loading" ? NO_VERSION_DOMAINS
    : { ...NO_VERSION_DOMAINS, note: "unread" as const }
  const atVersion = domainRead.at
  // The evaluation identity's access, read only for domain coverage; optional, so a failure claims nothing.
  const [access] = useLoad(atVersion != null && ctx != null ? `bench-access:${scopeId}` : null, () => getGenieOneEvalScopeAccess(scopeId), NO_FORBIDDEN)
  const loadedAccess = access.status === "ready" && access.data != null && typeof access.data === "object" ? access.data : null
  // The plan's forecast, beside the headline only for the scope version this benchmark was generated from. A scope
  // resolved before api 1.48 has none: the older share counts Certified only, so it never stands in.
  const forecast: ForecastShare | null = shown != null && readiness != null && readiness.scope_version === shown.scope_version
    ? readiness.forecast_certified_or_defined_share ?? null
    : null
  // Run benchmark on the version shown, when it has a question to ask; the scope's runs say whether one is going.
  const runnable = shown != null && Number.isSafeInteger(shown.item_count) && shown.item_count > 0 ? shown : null
  const [scopeRuns, retryScopeRuns] = useScopeRuns(scopeId, NO_FORBIDDEN)
  const { estimate, readingPlan } = useVersionEstimate(scopeId, runnable)
  const run = useRunBenchmark({
    access: evalAccess,
    version: runnable,
    holdForReview: reviewLocked,
    runs: scopeRuns.status === "ready" && Array.isArray(scopeRuns.data) ? scopeRuns.data : null,
    repeats: repeatsOf(estimate),
    readingPlan,
    onOpenRun,
    onForbidden,
    onRunsChanged: retryScopeRuns,
  })
  // Each question's ground truth, edited through Q4's draft flow from the shown version (a generated
  // benchmark's save is curated, and only its scope's owners may); a save reads the versions again, once.
  const editing = useGroundTruthEditing(shown == null ? null : {
    question_set_ref: shown.dataset_ref, scope_id: scopeId, benchmark_version: shown.benchmark_version,
    // Pre-walk 4.12: found by its scope in the benchmarks list, never a benchmark_id rebuilt from the scope here.
    benchmark_id: null, byScope: true, dataset_ref: shown.dataset_ref,
  }, groundTruthClient)
  const savedVersion = editing.state === "ready" ? editing.draft.saved?.version ?? null : null
  // A save's version re-keys the versions read above: adjusted while rendering, React's derived-state pattern (no effect).
  if (savedVersion != null && savedVersion !== savedAt) setSavedAt(savedVersion)
  // The open question is the screen's, not the version's: after a save it stays open on the new version (same item id).
  const [openId, setOpenId] = useState<string | null>(null)
  // Browser traversal can reuse this component. Don't let selection or a pending confirmation follow a new link.
  if (version !== linked) {
    setLinked(version)
    setPicked(version ?? null)
    setOpenId(null)
    setConfirming(false)
  } else if (savedVersion != null && picked != null && picked !== savedVersion && reread.status === "ready"
    && list.some((v) => v.benchmark_version === savedVersion)) {
    setPicked(savedVersion)
  }
  // The Benchmarks screen (no scope context): the shown version's runs, which the scope page shows on its Runs tab.
  const [versionRuns, retryVersionRuns] = useLoad(ctx == null && shown != null ? `bench-version-runs:${shown.dataset_ref}` : null,
    () => built(listGenieOneEvalRuns(RUNS_LIMIT, shown!.dataset_ref)), onForbidden)

  if (versions.status === "loading") {
    return (
      <div className="space-y-4" data-testid="g1e-bench" data-state="loading" aria-busy="true">
        <PageHead title={title} headingLevel={headingLevel} />
        <Columns><Skeleton className="h-48 w-full" /><Skeleton className="h-48 w-full" /></Columns>
      </div>
    )
  }
  if (versions.status === "not_built") {
    return (
      <Card data-testid="g1e-bench" data-state="not_built">
        {ctx ? <ScopesDeadEnd text={SCOPES_NOT_BUILT_TEXT} onBackToBenchmarks={ctx.onBackToBenchmarks} testId="g1e-bench-not-built" />
          : <p className="text-secondary" data-testid="g1e-bench-not-built">{SCOPES_NOT_BUILT_TEXT}</p>}
      </Card>
    )
  }
  if (versions.status === "error" || !validList) return <LoadError error={versions.status === "error" ? versions.error : null} onRetry={retryVersions} />
  const band = ctx ? <GenerateBand scopeId={scopeId} onFinished={retryVersions} onOpenPlan={ctx.onOpenPlan} navigationLocked={reviewLocked} /> : null
  if (shown == null && picked != null) {
    return (
      <Card className="flex flex-wrap items-center gap-3" data-testid="g1e-bench-missing-version">
        <p role="alert">Version v{picked} isn’t available. Check the version before you run.</p>
        <Button variant="secondary" onClick={retryVersions}>Check again</Button>
        {current && <Button onClick={() => setPicked(null)} data-testid="g1e-bench-current">Show the current version</Button>}
      </Card>
    )
  }
  if (shown == null || current == null) {
    return (
      <div className="space-y-4" data-testid="g1e-bench" data-state="empty">
        <PageHead title={title} headingLevel={headingLevel} actions={ctx ? <Button onClick={ctx.onOpenPlan} data-testid="g1e-bench-generate">Plan and generate</Button> : null} />
        {band}
        <Card className="text-secondary" data-testid="g1e-bench-empty">{NO_BENCHMARK_TEXT}</Card>
      </div>
    )
  }
  const isCurrent = shown === current
  // The current version's primary is Run benchmark, Regenerate beside it outlined (frame 07-benchmark); an older version
  // is read-only, so its run is secondary. A version with no question keeps Regenerate the primary.
  const runAction = runnable == null ? null : (
    <RunBenchmarkButton run={run} onOpenRun={onOpenRun} onOpenSetup={onOpenSetup} variant={isCurrent ? "default" : "secondary"} testId="g1e-bench-run" />
  )
  const actions = confirming ? null : isCurrent ? (
    <>
      {ctx && <Button ref={regenerateRef} disabled={reviewLocked} variant={runnable == null ? "default" : "secondary"} onClick={() => setConfirming(true)} data-testid="g1e-bench-regenerate">Regenerate</Button>}
      {runAction}
    </>
  ) : (
    <>
      <Button variant="secondary" onClick={() => { setPicked(null); setOpenId(null) }} data-testid="g1e-bench-current">Show the current version</Button>
      {runAction}
    </>
  )
  return (
    <div className="space-y-4" data-testid="g1e-bench" data-state="ready">
      <PageHead
        title={title}
        headingLevel={headingLevel}
        subtitle={
          <span className="inline-flex flex-wrap items-center gap-x-2 gap-y-1">
            <VersionPicker versions={list} shown={shown} disabled={reviewLocked} onPick={(v) => { setPicked(v); setConfirming(false); setOpenId(null) }} />
            <span data-testid="g1e-bench-version-line">
              · generated {dateText(shown.created_at)} from scope version {shown.scope_version} · {Number.isSafeInteger(shown.item_count) && shown.item_count >= 0 ? questions(shown.item_count) : "Question count unavailable"}
            </span>
          </span>
        }
        actions={actions}
      />
      {ctx && confirming && isCurrent && scopeVersion != null && (
        <div
          className={cn("flex min-w-0 flex-wrap items-center gap-3 border border-default bg-surface p-3", RADIUS.control)}
          role="alertdialog"
          aria-labelledby="g1e-bench-regenerate-text"
          data-testid="g1e-bench-regenerate-confirm"
        >
          <p id="g1e-bench-regenerate-text" className="min-w-0 wrap-anywhere text-primary">{regenerateText(current.benchmark_version, scopeVersion)}</p>
          <div className="flex gap-2">
            <Button ref={cancelRef} variant="secondary" onClick={() => setConfirming(false)} data-testid="g1e-bench-regenerate-cancel">Cancel</Button>
            <Button disabled={reviewLocked} onClick={ctx.onOpenPlan} data-testid="g1e-bench-regenerate-create">Create v{current.benchmark_version + 1}</Button>
          </div>
        </div>
      )}
      {band}
      {!isCurrent && <OlderVersion key={`older:${shown.benchmark_version}`} scopeId={scopeId} older={shown} current={current} onForbidden={onForbidden} />}
      <VersionBody
        key={shown.benchmark_version}
        onReviewLock={setReviewLocked}
        scopeId={scopeId}
        version={shown}
        isCurrent={isCurrent}
        forecast={forecast}
        atVersion={atVersion}
        domainNote={domainRead.note}
        access={loadedAccess}
        onForbidden={onForbidden}
        ctx={ctx}
        onOpenFix={onOpenFix}
        // B1 (pre-walk review 2): a save writes the version after the newest, from the newest (the drafts route), so only
        // the newest version offers Edit; an older one says where editing is.
        editing={isCurrent && editing.state === "ready" ? editing : null}
        olderNote={!isCurrent && editing.state === "ready" ? editNewestText(`v${shown.benchmark_version}`, `v${current.benchmark_version}`) : null}
        onOpenScope={ctx == null ? onOpenScopeBenchmark ?? null : null}
        openId={openId}
        setOpenId={setOpenId}
      />
      {ctx == null && (
        <section className="space-y-2" aria-label={`Runs of v${shown.benchmark_version}`} data-testid="g1e-bench-version-runs">
          <h2 className={cn("text-primary", TYPE.h3)}>Runs</h2>
          {versionRuns.status === "loading" ? <Skeleton className="h-24 w-full" />
            : versionRuns.status === "error" ? <LoadError error={versionRuns.error} onRetry={retryVersionRuns} />
            : <RunsTab group={{ key: `benchmark:${shown.dataset_ref}`, name: `v${shown.benchmark_version}`, current: null, versions: [],
                runs: versionRuns.status === "ready" && Array.isArray(versionRuns.data) ? versionRuns.data : [] }}
                onOpenRun={onOpenRun} onForbidden={onForbidden} onBaselineSet={retryVersionRuns} versionHeading="Version"
                empty={<p className="text-secondary" data-testid="g1e-bench-version-runs-empty">No run of this version yet.</p>} />}
        </section>
      )}
    </div>
  )
}

function VersionPicker({ versions, shown, onPick, disabled }: { versions: BenchmarkVersionInfo[]; shown: BenchmarkVersionInfo; onPick: (v: number) => void; disabled: boolean }) {
  return (
    <>
      <label className="sr-only" htmlFor="g1e-bench-version">Benchmark version</label>
      <select
        id="g1e-bench-version"
        disabled={disabled}
        className={cn("h-8 border border-default bg-surface px-2 text-primary", RADIUS.control, TYPE.small)}
        value={shown.benchmark_version}
        onChange={(e) => onPick(Number(e.target.value))}
        data-testid="g1e-bench-version"
      >
        {versions.map((v, i) => <option key={v.benchmark_version} value={v.benchmark_version}>{versionLabel(v, i === 0)}</option>)}
      </select>
    </>
  )
}

function LoadError({ error, onRetry }: { error: unknown; onRetry: () => void }) {
  if (isUpstream(error)) return <UpstreamError detail={BENCHMARK_LOAD_ERROR_TEXT} onRetry={onRetry} testId="g1e-bench-upstream" />
  return (
    <Card className="flex flex-wrap items-center gap-3" data-testid="g1e-bench-error">
      <p className="text-primary">{BENCHMARK_LOAD_ERROR_TEXT} {errorMessage(error, "")}</p>
      <Button variant="secondary" size="sm" onClick={onRetry}>Try again</Button>
    </Card>
  )
}

function OlderVersion({ scopeId, older, current, onForbidden }: {
  scopeId: string
  older: BenchmarkVersionInfo
  current: BenchmarkVersionInfo
  onForbidden: () => void
}) {
  // api 1.73: by scope_id, the one read whose runs carry their scope and benchmark version.
  const [runs] = useLoad(`bench-runs:${scopeId}`, () => built(listGenieOneEvalRuns(RUNS_LIMIT, undefined, scopeId)), NO_FORBIDDEN)
  const [comparing, setComparing] = useState(false)
  const list = runs.status === "ready" && Array.isArray(runs.data) ? runs.data : null
  const used = list?.filter((r) => r.scope_id === scopeId && r.benchmark_version === older.benchmark_version).length ?? null
  return (
    <div className={cn("space-y-3 border border-warning bg-warning/5 p-3", RADIUS.control)} role="status" data-testid="g1e-bench-older">
      <div className="flex flex-wrap items-center gap-3">
        <p className="min-w-0 text-primary" data-testid="g1e-bench-older-text">
          {olderVersionText(older.benchmark_version, used, list != null && list.length >= RUNS_LIMIT)}
        </p>
        <Button variant="secondary" size="sm" aria-expanded={comparing} onClick={() => setComparing((open) => !open)} data-testid="g1e-bench-compare">
          Compare with v{current.benchmark_version}
        </Button>
      </div>
      {comparing && <VersionCompare scopeId={scopeId} older={older} current={current} onForbidden={onForbidden} />}
    </div>
  )
}

/** Keep visibility attached to its own response. A partial read cannot establish additions or retirements. */
async function comparisonItems(scopeId: string, version: BenchmarkVersionInfo) {
  const reply = await listGenieOneEvalBenchmarkItems(scopeId, version.benchmark_version)
  if (!reply.built) return reply
  const items = reply.data
  if (!Array.isArray(items) || items.some(i => !i?.item_id || i.scope_id !== scopeId || i.benchmark_version !== version.benchmark_version
    || !(isAskable(i) || isRetired(i) || isSetAside(i)))
    || new Set(items.map(i => i.item_id)).size !== items.length || items.filter(isAskable).length !== version.item_count) {
    throw new Error("Incomplete benchmark version")
  }
  return { built: true as const, data: { items, keysHidden: reply.keysHidden === true } }
}

function VersionCompare({ scopeId, older, current, onForbidden }: {
  scopeId: string
  older: BenchmarkVersionInfo
  current: BenchmarkVersionInfo
  onForbidden: () => void
}) {
  const [before, retryBefore] = useLoad(`items:${scopeId}:${older.benchmark_version}`, () => comparisonItems(scopeId, older), onForbidden)
  const [after, retryAfter] = useLoad(`items:${scopeId}:${current.benchmark_version}`, () => comparisonItems(scopeId, current), onForbidden)
  if (before.status === "loading" || after.status === "loading") return <Skeleton className="h-16 w-full" data-testid="g1e-bench-compare-loading" />
  if (before.status !== "ready" || after.status !== "ready") {
    return (
      <p className="flex flex-wrap items-center gap-2 text-secondary" data-testid="g1e-bench-compare-error">
        Couldn't load both versions to compare.
        <Button variant="secondary" size="sm" onClick={() => {
          if (before.status !== "ready") retryBefore()
          if (after.status !== "ready") retryAfter()
        }}>Try again</Button>
      </p>
    )
  }
  const keysHidden = before.data.keysHidden || after.data.keysHidden
  const diff = versionDiffOf(before.data.items, after.data.items, keysHidden)
  const groups = [
    { key: "added", word: "added", items: diff.added },
    { key: "retired", word: "retired", items: diff.retired },
    { key: "changed", word: "changed", items: diff.changed },
  ] as const
  return (
    <div className="space-y-2" data-testid="g1e-bench-compare-result">
      <p className="tabular-nums text-primary" data-testid="g1e-bench-compare-summary">
        Against v{current.benchmark_version}: {groups.map((g) => g.items == null
          ? "Can’t compare changes because ground truth is hidden." : `${g.items.length} ${g.word}`).join(" · ")}
      </p>
      {groups.map((g) => g.items && g.items.length > 0 && (
        <div key={g.key} data-testid="g1e-bench-compare-group" data-group={g.key}>
          <h3 className={cn("text-secondary", TYPE.small)}>{g.word[0].toUpperCase() + g.word.slice(1)}</h3>
          <ul className={cn("list-disc space-y-0.5 pl-5 text-primary", TYPE.small)}>
            {g.items.map((i) => <li key={i.item_id} className="wrap-anywhere">
              {i.question}{g.key === "changed" && <span className="text-secondary"> · {diff.fields.get(i.item_id)}</span>}
            </li>)}
          </ul>
        </div>
      ))}
    </div>
  )
}

interface VersionBodyProps {
  onReviewLock: (locked: boolean) => void
  scopeId: string
  version: BenchmarkVersionInfo
  isCurrent: boolean
  forecast: ForecastShare | null
  atVersion: VersionDomains["at"]
  domainNote: DomainNote | null
  access: ScopeAccess | null
  onForbidden: () => void
  /** The scope context (the scope page's); null on the Benchmarks screen. */
  ctx: ScopeContext | null
  onOpenFix?: OpenBenchmarkFix
  /** Q4's editing, ready once the shown version is confirmed; null while it resolves or when it's off. */
  editing: Extract<GroundTruthEditing, { state: "ready" }> | null
  /** On an older version, where editing is ("v3 is read only. Edit … the newest version, v4."); null otherwise. */
  olderNote?: string | null
  /** The Benchmarks screen's way to the scope's Benchmark, for a non-owner; null on the scope page. */
  onOpenScope: (() => void) | null
  /** The open question's item id, the screen's (it outlives a version's remount after a save). */
  openId: string | null
  setOpenId: (id: string | null) => void
}

function VersionBody({ scopeId, version, isCurrent, forecast, atVersion, domainNote, access, onForbidden, onReviewLock, ctx, onOpenFix, editing,
  olderNote = null, onOpenScope, openId, setOpenId }: VersionBodyProps) {
  const onOpenPlan = ctx?.onOpenPlan ?? null
  // The route says whether it withheld the items' meaning, ground truth and SQL from this caller.
  const [keysHidden, setKeysHidden] = useState(false)
  const fetchItems = useCallback(() => listGenieOneEvalBenchmarkItems(scopeId, version.benchmark_version).then((reply) => {
    setKeysHidden(reply.built && reply.keysHidden === true)
    return reply
  }), [scopeId, version.benchmark_version])
  const [items, retry] = useLoad(`items:${scopeId}:${version.benchmark_version}`, fetchItems, onForbidden)
  const sets = version.summary?.imported_sets
  const [imports] = useLoad(
    hasImportedSets(sets) ? `imported:${scopeId}:${version.benchmark_version}` : null,
    () => listGenieOneEvalImportedQuestions(scopeId, version.benchmark_version),
    NO_FORBIDDEN,
  )
  const [filter, setFilter] = useState<BenchmarkFilter>("all")
  const [search, setSearch] = useState("")
  const [decided, setDecided] = useState<Readonly<Record<string, PatternDecision>>>({})
  const [reconciling, setReconciling] = useState(false)
  const patterns = useReviewPatterns(scopeId, version.benchmark_version, version.item_count, NO_FORBIDDEN)
  const rowsRead = items.status === "ready" && Array.isArray(items.data) && items.data.every((item) =>
    item != null && (isAskable(item) || isRetired(item) || isSetAside(item))) ? items.data : null
  // Never let one card stand in for missing siblings, including under a historical spelling.
  const cards = useMemo(() => rowsRead && patterns.list
    ? confirmedCards(patterns.list, version, rowsRead, keysHidden, decided) : null,
  [rowsRead, patterns.list, version, keysHidden, decided])
  const selected = rowsRead?.find((item) => item.item_id === openId)
  const card = selected && isAskable(selected) ? cards?.find((c) => c.pattern_id === selected.pattern_id) : undefined
  const related = card ? cards?.reduce((n, c) =>
    c !== card && patternReadKey(c.pattern_id) === patternReadKey(card.pattern_id) ? n + c.item_count : n, 0) ?? 0 : 0
  function refreshPatterns(reset: () => void, keepLocked: boolean) {
    setReconciling(keepLocked)
    reset()
    setDecided({})
    patterns.reload()
  }
  // Keep the receipt and any lost-confirmation lock alive if the panel is closed or another row opens.
  const decision = usePatternDecision(scopeId, card?.pattern_id ?? "", card?.decision ?? null, onForbidden, (saved, reset) => {
    if (saved.decision === "approve" && card?.waiting_count !== undefined) {
      // A receipt confirms the write, not that every sibling is now covered.
      refreshPatterns(reset, true)
      retry()
    } else if (related) refreshPatterns(reset, true)
    else setDecided((was) => ({ ...was, [saved.pattern_id]: saved }))
  }, card?.waiting_count !== undefined ? version.benchmark_version : undefined)
  // A lost receipt or an alias write stays locked through a failed or incomplete reread.
  const reviewLocked = decision.closed || (reconciling && cards == null)
  const reloadPatterns = () => {
    refreshPatterns(decision.reset, reviewLocked || related > 0)
    if (patterns.list?.patterns.some(c => c.waiting_count !== undefined)) retry()
  }
  useLayoutEffect(() => { onReviewLock(reviewLocked) }, [onReviewLock, reviewLocked])
  // A key-wrong question's fix, read only when the version has one; optional, so a failure leaves the reason unlinked.
  const keyWrong = rowsRead?.some((i) => i.retired_reason === "key_wrong")
  const [runs] = useLoad(keyWrong ? `bench-fix-runs:${scopeId}` : null, () => built(listGenieOneEvalRuns(RUNS_LIMIT, undefined, scopeId)), NO_FORBIDDEN)
  const fixRuns = runs.status === "ready" && Array.isArray(runs.data) ? fixRunsOf(runs.data, scopeId, version.benchmark_version) : []
  const [fixReads] = useLoad(
    fixRuns.length > 0 ? `bench-fixes:${scopeId}:${version.benchmark_version}:${fixRuns.join(",")}` : null,
    () => built(Promise.all(fixRuns.map((id) => listGenieOneEvalRunRecommendations(id).then((r) => (r.built && r.data.run_id === id ? r.data : null), () => null)))),
    NO_FORBIDDEN,
  )
  const open = useCallback((id: string) => setOpenId(id), [setOpenId])
  const close = useCallback(() => setOpenId(null), [setOpenId])
  if (items.status === "loading") return <Columns aria-busy="true" data-testid="g1e-bench-items-loading"><Skeleton className="h-48 w-full" /><Skeleton className="h-48 w-full" /></Columns>
  if (items.status === "not_built") {
    return <Card>{ctx ? <ScopesDeadEnd text={SCOPES_NOT_BUILT_TEXT} onBackToBenchmarks={ctx.onBackToBenchmarks} testId="g1e-bench-items-not-built" />
      : <p className="text-secondary" data-testid="g1e-bench-items-not-built">{SCOPES_NOT_BUILT_TEXT}</p>}</Card>
  }
  if (items.status === "error" || !rowsRead) return <LoadError error={items.status === "error" ? items.error : null} onRetry={retry} />
  const imported = imports.status === "ready" && Array.isArray(imports.data) ? imports.data : []
  const all = withDecisions(rowsRead, decided)
  const fixes = fixReads.status === "ready" && Array.isArray(fixReads.data) ? keyWrongFixesOf(all, fixReads.data) : NO_FIXES
  // "Needs review" reads the review's own approval rule, as the "Review by pattern" line does.
  const waiting = new Set(waitingPatternsOf(cards ?? []))
  const mixed = new Set(cards?.filter(c => c.waiting_count && c.waiting_count < c.item_count).map(c => c.pattern_id))
  for (const pattern of mixed) waiting.delete(pattern)
  for (const item of all) {
    if (mixed.has(item.pattern_id) && mayNeedApproval(item)) {
      waiting.add(`item:${item.item_id}`)
    }
  }
  const figures = figuresOf(all, imported.length, waiting)
  // A scope whose only questions are imported shows the banner and the imported table, nothing else.
  const importedFiles = importedFilesOf(sets)
  if (figures.live === 0 && imported.length > 0 && importedFiles.length > 0) {
    return (
      <>
        <p role="status" className={cn("border border-info bg-info/10 p-3 text-info-foreground", RADIUS.control)} data-testid="g1e-bench-imported-only">
          {importedOnlyText(importedFiles)}
        </p>
        <ImportedTable questions={imported} onShowAll={null} />
      </>
    )
  }
  const coverage = atVersion != null ? domainCoverageOf(all, atVersion.domains, atVersion.resolution, access) : figures.coverage
  const reasons = setAsideReasonsOf(version, all)
  const rows = all.filter((item) => matchesFilter(item, filter, waiting) && matchesSearch(item, search))
  const importedRows = imported.filter((q) => matchesQuestion(q.question, search))
  const order = filter === "from_import" ? [] : rows.map((item) => item.item_id)
  const opened = openId == null ? null : all.find((item) => item.item_id === openId) ?? null
  const at = opened == null ? -1 : order.indexOf(opened.item_id)
  const step = (delta: number) => { if (at >= 0 && order[at + delta] != null) setOpenId(order[at + delta]) }
  const showAll = filter !== "all" || search.trim() !== "" ? () => { setFilter("all"); setSearch("") } : null
  return (
    <>
      {figures.live === 0 ? (
        <NothingGenerated reasons={reasons} isCurrent={isCurrent} onOpenPlan={onOpenPlan} />
      ) : (
        <Columns>
          <LevelMix figures={figures} reasons={reasons} forecast={forecast} />
          <CoverageCard coverage={coverage} otherKinds={figures.otherKinds} note={domainNote == null ? null : domainNoteText(domainNote, version.scope_version)} />
        </Columns>
      )}
      {(isCurrent || hasImportedSets(sets)) && (
        <p className="flex flex-wrap items-baseline gap-x-2 gap-y-1 text-primary" data-testid="g1e-bench-imported">
          <span className="font-medium">Imported sets</span>
          <span className="tabular-nums" data-testid="g1e-bench-imported-text">{importedSetsParts(sets).join(" · ")}</span>
          {isCurrent && onOpenPlan && (
            <>
              <span aria-hidden>·</span>
              <button type="button" disabled={reviewLocked} className="font-medium text-accent underline-offset-2 hover:underline disabled:opacity-50" onClick={onOpenPlan} data-testid="g1e-bench-imported-add">
                Add
              </button>
            </>
          )}
        </p>
      )}
      <div className="flex flex-wrap items-center gap-2">
        <label className="sr-only" htmlFor="g1e-bench-search">Search questions</label>
        <input
          id="g1e-bench-search"
          className={cn("h-9 w-full max-w-xs border border-default bg-surface px-3 text-primary", RADIUS.control)}
          placeholder="Search questions"
          value={search}
          onChange={(e) => setSearch(e.target.value)}
          data-testid="g1e-bench-search"
        />
      </div>
      <div className="flex flex-wrap gap-2" role="group" aria-label="Show questions" data-testid="g1e-bench-filters">
        {FILTERS.filter((f) => f === "all" || f === "certified" || f === "defined" || f === "inferred" || countOf(figures, f) > 0).map((f) => (
          <CountChip key={f} selected={filter === f} label={FILTER_TEXT[f]} count={countOf(figures, f)} onClick={() => setFilter(f)} data-testid="g1e-bench-filter" data-filter={f} />
        ))}
      </div>
      {keysHidden && <p className="text-secondary" role="status" data-testid="g1e-bench-keys-hidden">{KEYS_HIDDEN_TEXT}</p>}
      {cards == null && !patterns.loading && figures.live > 0 && (
        <div role="alert" className="flex flex-wrap items-center gap-2" data-testid="g1e-bench-review-unavailable">
          We couldn’t confirm the approval status for this version.
          <Button size="sm" variant="secondary" onClick={reloadPatterns}>Reload review</Button>
        </div>
      )}
      {filter === "from_import"
        ? <ImportedTable questions={importedRows} onShowAll={showAll} />
        : <QuestionTable items={rows} canReview={isCurrent && ctx != null} waiting={waiting} keysHidden={keysHidden} onOpen={open} onShowAll={showAll} fixes={fixes} onOpenFix={onOpenFix} />}
      {ctx && isCurrent && !reviewLocked && (
        <ReviewLine cards={cards} onStartReview={() => ctx.onStartReview(version.benchmark_version)} />
      )}
      {decision.closed && !card && (
        <p role="status" className="text-secondary">
          {decision.busy ? "Saving decision…" : "Check the decision before continuing."}
          {!decision.busy && <Button size="sm" variant="link" onClick={reloadPatterns}>Reload review</Button>}
        </p>
      )}
      {opened != null && (
        <BenchmarkQuestionPanel
          item={opened}
          keysHidden={keysHidden}
          position={at < 0 ? null : { index: at + 1, total: order.length }}
          adds={
            <>
              <BenchmarkPanelAdds
                item={opened}
                pattern={patternLookup(patterns.loading, card)}
                waitingMembers={all.filter(i => i.pattern_id === opened.pattern_id && needsReview(i, waiting))}
                decision={decision}
                related={related}
                canDecide={isCurrent}
                onReload={reloadPatterns}
                fix={fixes.get(opened.item_id) ?? null}
                onOpenFix={onOpenFix}
              />
              <fieldset className="min-w-0" disabled={reviewLocked}>
                <ItemGroundTruth item={opened} editing={editing} olderNote={olderNote} onOpenScope={onOpenScope} notOwner={keysHidden} />
              </fieldset>
            </>
          }
          rowFor={questionButtonFor}
          onPrev={() => step(-1)}
          onNext={() => step(1)}
          onClose={close}
        />
      )}
    </>
  )
}

/** An item's correction (who, when) and "Edit the ground truth" through Q4's draft flow, in the question
 *  panel on both mounts. Editing is open to anyone the drafts route lets (a generated benchmark: its scope's owners;
 *  anyone else's draft is refused, and the editor says so); on the Benchmarks screen the refusal also offers the way to
 *  the scope's Benchmark (B6's non-owner line). */
function ItemGroundTruth({ item, editing, olderNote, onOpenScope, notOwner = false }: {
  item: BenchmarkItem
  editing: Extract<GroundTruthEditing, { state: "ready" }> | null
  olderNote: string | null
  onOpenScope: (() => void) | null
  /** the items route said the caller isn't an owner of the scope, so Edit would only be refused. */
  notOwner?: boolean
}) {
  if (item.correction == null && editing == null && olderNote == null) return null
  if (notOwner && editing != null) {
    return (
      <div className="space-y-2" data-testid="g1e-bench-ground-truth">
        {item.correction != null && (
          <p className={cn("text-muted", TYPE.small)} data-testid="g1e-bench-correction">
            {correctedText(item.correction.corrected_by)} · <RelativeTime iso={item.correction.corrected_at} />
          </p>
        )}
        <p className={cn("text-secondary", TYPE.small)} data-testid="g1e-bench-not-owner">{NOT_OWNER_TEXT}</p>
        {onOpenScope && (
          <Button size="sm" variant="secondary" onClick={onOpenScope} data-testid="g1e-bench-open-scope">{OPEN_SCOPE_BENCHMARK_TEXT}</Button>
        )}
      </div>
    )
  }
  const refused = editing != null && editing.editing === item.item_id && editing.problem === NOT_OWNER_TEXT
  return (
    <div className="space-y-2" data-testid="g1e-bench-ground-truth">
      {item.correction != null && (
        <p className={cn("text-muted", TYPE.small)} data-testid="g1e-bench-correction">
          {correctedText(item.correction.corrected_by)} · <RelativeTime iso={item.correction.corrected_at} />
        </p>
      )}
      {olderNote != null && <p className={cn("text-secondary", TYPE.small)} data-testid="g1e-bench-edit-newest">{olderNote}</p>}
      {editing != null && (editing.editing === item.item_id
        ? <GroundTruthEditor questionId={item.item_id} editing={editing} evidence={item} keepsWords="version" />
        : <Button size="sm" variant="secondary" onClick={() => editing.edit(item.item_id)} data-testid="g1e-bench-edit">{EDIT_GROUND_TRUTH_TEXT}</Button>)}
      {refused && onOpenScope && (
        <Button size="sm" variant="secondary" onClick={onOpenScope} data-testid="g1e-bench-open-scope">{OPEN_SCOPE_BENCHMARK_TEXT}</Button>
      )}
    </div>
  )
}

/** The items' review as the decisions made here make it: reviewed exactly when the pattern is approved. */
function withDecisions(items: BenchmarkItem[], decided: Readonly<Record<string, PatternDecision>>): BenchmarkItem[] {
  if (Object.keys(decided).length === 0) return items
  return items.map((item) => {
    const d = decided[item.pattern_id]
    if (d == null) return item
    const review = d.decision === "approve" ? "reviewed" : "auto_qualified"
    return item.review === review ? item : { ...item, review }
  })
}

function patternLookup(loading: boolean, card?: PatternCard): PatternLookup {
  if (loading) return { status: "loading" }
  return card ? { status: "ready", card } : { status: "none" }
}

/** One representative per distinct runnable pattern, with counts over those same items (api 1.63). */
// Older readers expose only the review tag. Use that upper bound only if it matches the card count.
function mayNeedApproval(item: BenchmarkItem) {
  return isAskable(item) && item.review !== "reviewed" && keyWordOf(item.key_strength) !== "not_scored"
    && item.awaiting_approval !== false
}

function confirmedCards(list: PatternList, version: BenchmarkVersionInfo, items: BenchmarkItem[], keysHidden: boolean,
  decided: Readonly<Record<string, PatternDecision>>): PatternCard[] | null {
  if ((list.viewer_is_owner === false) !== keysHidden) return null
  const counts = new Map<string, number>()
  const uncovered = new Map<string, number>()
  const pending = new Set<string>()
  const ids = new Set<string>()
  for (const item of items) {
    if (item.scope_id !== version.scope_id || item.benchmark_version !== version.benchmark_version || ids.has(item.item_id)) return null
    ids.add(item.item_id)
    if (isAskable(item)) counts.set(item.pattern_id, (counts.get(item.pattern_id) ?? 0) + 1)
    if (item.awaiting_approval) pending.add(item.pattern_id)
    if (mayNeedApproval(item)) {
      uncovered.set(item.pattern_id, (uncovered.get(item.pattern_id) ?? 0) + 1)
    }
  }
  if (counts.size !== list.patterns.length || list.patterns.some((card) => counts.get(card.pattern_id) !== card.item_count)) return null
  if (list.patterns.some(c => c.waiting_count ? c.waiting_count !== uncovered.get(c.pattern_id)
    : c.waiting_count === 0 && pending.has(c.pattern_id))) return null
  return list.patterns.map((card) => decided[card.pattern_id] != null
    ? { ...card, decision: decided[card.pattern_id], section: "ready", waiting_count: 0, approval_blocked: false } : card)
}

const questionButtonFor = (itemId: string): HTMLElement | null =>
  [...document.querySelectorAll<HTMLElement>("[data-testid='g1e-bench-question-open']")].find((b) => b.dataset.itemId === itemId) ?? null

function WhyList({ reasons, ambiguityTests }: { reasons: SetAsideReasons; ambiguityTests: number }) {
  return (
    <ul className={cn("space-y-0.5 text-secondary", TYPE.small)} data-testid="g1e-bench-why">
      {reasons.reasons.map((r) => (
        <li key={r.text} className="tabular-nums" data-testid="g1e-bench-why-reason">{r.count} {r.text}</li>
      ))}
      {ambiguityTests > 0 && <li className="tabular-nums" data-testid="g1e-bench-why-ambiguity">{ambiguityTests} {AMBIGUITY_TESTS_TEXT}</li>}
    </ul>
  )
}

function NothingGenerated({ reasons, isCurrent, onOpenPlan }: { reasons: SetAsideReasons; isCurrent: boolean; onOpenPlan: (() => void) | null }) {
  return (
    <Card className="space-y-2" data-testid="g1e-bench-nothing">
      <p className="text-primary" data-testid="g1e-bench-nothing-text">{nothingGeneratedText(reasons.reasons[0]?.text ?? null)}</p>
      {reasons.reasons.length > 0 && <WhyList reasons={reasons} ambiguityTests={0} />}
      <p className={cn("text-secondary", TYPE.small)}>{NOTHING_GENERATED_FIXES_TEXT}</p>
      {isCurrent && onOpenPlan && <Button variant="secondary" size="sm" onClick={onOpenPlan} data-testid="g1e-bench-nothing-plan">Open the plan</Button>}
    </Card>
  )
}

function LevelRow({ word, n, total, note }: { word: AnswerKeyWord; n: number; total: number; note?: string }) {
  const d = KEY_DISPLAY[word]
  return (
    <div className="space-y-1" data-testid="g1e-bench-level" data-level={word}>
      <div className="flex items-center justify-between gap-2">
        <LevelMarker word={word} />
        <span className="tabular-nums text-primary" data-testid="g1e-bench-level-count">{n}{note && <span className={cn("ml-1 text-muted", TYPE.small)}>{note}</span>}</span>
      </div>
      <div className={cn("h-1.5 overflow-hidden bg-sunken", RADIUS.round)} aria-hidden>
        <div
          className={cn("h-full", word === "certified" ? "bg-success" : word === "defined" ? "bg-accent" : "bg-warning")}
          style={{
            width: percentText(n, total),
            ...(word === "inferred" ? { backgroundImage: "repeating-linear-gradient(90deg, transparent 0 3px, var(--bg-sunken) 3px 5px)" } : {}),
          }}
          data-testid="g1e-bench-level-bar"
          data-dotted={word === "inferred" || undefined}
        />
      </div>
      <p className={cn("text-muted", TYPE.small)}>{d.vouches}</p>
    </div>
  )
}

const otherLabels = (counts: WordCounts) => (["handoff", "not_scored", "unavailable"] as const)
  .filter((word) => counts[word] > 0)
  .map((word) => ({ word, label: word === "unavailable" ? LEVEL_UNAVAILABLE_TEXT : KEY_DISPLAY[word].word }))

/**
 * Each level (its marker), then plain words for anything else, so the parts add up to the count beside
 * them. each part (its marker, its count and the separator after
 * it) never breaks inside, so a line wraps only between parts: a count never sits alone, and no line starts with a
 * dot. The row balances its lines (SPLIT_ROW), so the last part doesn't sit alone either.
 */
function SplitCounts({ counts }: { counts: WordCounts }) {
  const parts = [...LEVELS.map((word) => ({ word, label: <LevelMarker word={word} /> })), ...otherLabels(counts)]
  return (
    <>
      {parts.map(({ word, label }, i) => (
        <Fragment key={word}>
          {i > 0 && " "}
          <span className="whitespace-nowrap" data-testid="g1e-bench-split-part">
            {label} {counts[word]}
            {i < parts.length - 1 && " ·"}
          </span>
        </Fragment>
      ))}
    </>
  )
}

/** A split row's counts, wrapped as a whole: beside its label when they fit, else under it, in even lines,
 *  kept to the right as the row beside it is. */
const SPLIT_ROW = "ml-auto text-right tabular-nums text-primary text-balance"

function LevelMix({ figures, reasons, forecast }: { figures: BenchmarkFigures; reasons: SetAsideReasons; forecast: ForecastShare | null }) {
  const { live, words } = figures
  const other = otherLabels(words)
  const [why, setWhy] = useState(false)
  const setAside = reasons.total > 0 ? reasons.total : figures.setAside
  const forecastLine = forecastLineText(forecast)
  return (
    <Card className="space-y-3" data-testid="g1e-bench-levels">
      <div>
        <div className="flex flex-wrap items-baseline justify-between gap-2">
          <h2 className={TYPE.h3}>Ground truth</h2>
          <LevelExplainerLink />
        </div>
        <p className={cn("text-muted", TYPE.small)}>All {questions(live)}{figures.heldOutCount > 0 && ", including held-out questions"}. The levels describe the source, not whether the answer is right.</p>
      </div>
      <LevelRow word="certified" n={words.certified} total={live} />
      <LevelRow word="defined" n={words.defined} total={live} />
      <LevelRow word="inferred" n={words.inferred} total={live} note="shown apart" />
      <p className="flex flex-wrap items-baseline gap-x-2 tabular-nums text-primary">
        <span data-testid="g1e-bench-strong">{words.unavailable > 0
          ? "Certified or Defined share unavailable"
          : `${figures.strong} of ${live} (${percentText(figures.strong, live)}) Certified or Defined`}</span>
        {forecastLine != null && <span className={cn("text-muted", TYPE.small)} data-testid="g1e-bench-forecast">{forecastLine}</span>}
      </p>
      {other.length > 0 && (
        <p className={cn("text-secondary", TYPE.small)} data-testid="g1e-bench-unlevelled">
          Also: {other.map(({ word, label }) => `${label} ${words[word]}`).join(" · ")}
        </p>
      )}
      <dl className="space-y-1">
        <div className="flex flex-wrap justify-between gap-2" data-testid="g1e-bench-scored">
          <dt className="text-secondary">Main set</dt>
          <dd className={SPLIT_ROW}>{live - figures.heldOutCount}: <SplitCounts counts={figures.scored} /></dd>
        </div>
        <div className="flex flex-wrap justify-between gap-2" data-testid="g1e-bench-held-out">
          <dt className="text-secondary">Held out</dt>
          <dd className={SPLIT_ROW}>{figures.heldOutCount}: <SplitCounts counts={figures.heldOut} /></dd>
        </div>
      </dl>
      <div className={cn("space-y-1 text-muted", TYPE.small)}>
        <p data-testid="g1e-bench-held-out-note">
          Held-out questions are kept for checking fixes fairly.
          {setAside > 0 && (
            <>
              {" "}<span data-testid="g1e-bench-set-aside">{setAsideLineText(setAside, live, figures.setAside)}</span>{" · "}
              <button
                type="button"
                className="font-medium text-accent underline-offset-2 hover:underline"
                aria-expanded={why}
                aria-controls="g1e-bench-why"
                onClick={() => setWhy((open) => !open)}
                data-testid="g1e-bench-why-toggle"
              >
                Why
              </button>
            </>
          )}
        </p>
        {why && setAside > 0 && <div id="g1e-bench-why"><WhyList reasons={reasons} ambiguityTests={figures.ambiguityTests} /></div>}
      </div>
    </Card>
  )
}

function CoverageCard({ coverage, otherKinds, note }: { coverage: Coverage; otherKinds: BenchmarkFigures["otherKinds"]; note: string | null }) {
  const others = (Object.keys(OTHER_KIND_TEXT) as (keyof typeof OTHER_KIND_TEXT)[]).filter((k) => (otherKinds[k] ?? 0) > 0)
  return (
    <Card className="space-y-3" data-testid="g1e-bench-coverage">
      <h2 className={TYPE.h3}>Coverage</h2>
      {coverage.rows.length === 0 ? (
        <p className="text-secondary" data-testid="g1e-bench-coverage-empty">No questions to show by {coverage.by} and question type in this version.</p>
      ) : (
        <div className="overflow-x-auto">
          <DataTable aria-label={`Questions by ${coverage.by} and question shape`}>
            <thead>
              <tr>
                <th scope="col">{coverage.by === "domain" ? "Domain" : "Asset"}</th>
                {coverage.shapes.map((s) => <th key={s} scope="col" className="text-right">{questionShapeText(s)}</th>)}
              </tr>
            </thead>
            <tbody>
              {coverage.rows.map((row) => (
                <tr key={row.key} data-testid="g1e-bench-coverage-row">
                  <th scope="row" className="text-left font-normal">
                    {row.code ? <code className={cn("wrap-anywhere text-primary", TYPE.code)}>{row.label}</code> : <span className="wrap-anywhere text-primary">{row.label}</span>}
                  </th>
                  {coverage.shapes.map((s) => <td key={s} className="text-right tabular-nums">{row.counts[s] ?? 0}</td>)}
                </tr>
              ))}
            </tbody>
          </DataTable>
        </div>
      )}
      {note != null && <p className="wrap-anywhere text-warning" data-testid="g1e-bench-domain-unknown">{note}</p>}
      {coverage.notCovered.length > 0 && (
        <p className="wrap-anywhere text-warning" data-testid="g1e-bench-not-covered">{notCoveredText(coverage.notCovered)}</p>
      )}
      {others.length > 0 && (
        <p className={cn("text-secondary", TYPE.small)} data-testid="g1e-bench-other-kinds">
          Also: {others.map((k) => `${OTHER_KIND_TEXT[k]} ${otherKinds[k]}`).join(" · ")}
        </p>
      )}
    </Card>
  )
}

function KeyCell({ item, canReview, waiting, onStartReview, fix, onOpenFix }: {
  item: BenchmarkItem
  canReview: boolean
  waiting: ReadonlySet<string>
  /** Opens the question's panel in place (its pattern's Approve and Reject). */
  onStartReview: (itemId: string) => void
  fix: FixLink | null
  onOpenFix?: OpenBenchmarkFix
}) {
  if (isRetired(item)) return <RetiredLine item={item} fix={fix} onOpenFix={onOpenFix} className="text-muted" data-testid="g1e-bench-question-retired" />
  if (isSetAside(item)) return <span className="text-muted">Set aside</span>
  return (
    <span className="inline-flex flex-wrap items-center gap-2">
      {item.item_kind === "out_of_scope"
        ? <StatusPill tone="neutral" icon="⊘" word={EXPECT_REFUSAL_TEXT} data-testid="g1e-bench-question-refusal" />
        : <LevelMarker word={keyWordOf(item.key_strength)} />}
      {item.holdout && <span className={cn("text-muted", TYPE.small)}>held out</span>}
      {/* Lane M24h (walk 3 L3-22): Review ▸ opens this question in place, where its pattern's Approve and Reject are,
          never the New scope wizard. */}
      {canReview && needsReview(item, waiting) && (
        <Button variant="ghost" size="sm" onClick={(e) => { e.stopPropagation(); onStartReview(item.item_id) }}
          data-testid="g1e-bench-question-review">Review ▸</Button>
      )}
    </span>
  )
}

/** An empty search or filter: why, and the way back to every question. */
function NoMatch({ onShowAll }: { onShowAll: (() => void) | null }) {
  return (
    <Card className="flex flex-wrap items-center gap-3 text-secondary" data-testid="g1e-bench-no-match">
      <p>{NO_MATCH_TEXT}</p>
      {onShowAll && <Button variant="secondary" size="sm" onClick={onShowAll} data-testid="g1e-bench-show-all">{SHOW_ALL_TEXT}</Button>}
    </Card>
  )
}

function QuestionTable({ items, canReview, waiting, keysHidden, onOpen, onShowAll, fixes, onOpenFix }: {
  items: BenchmarkItem[]
  canReview: boolean
  waiting: ReadonlySet<string>
  /** The route withheld meaning, ground truth and SQL from this caller. */
  keysHidden: boolean
  onOpen: (itemId: string) => void
  onShowAll: (() => void) | null
  fixes: ReadonlyMap<string, FixLink>
  onOpenFix?: OpenBenchmarkFix
}) {
  // with no search or filter set, an empty table has nothing to clear; the version's own
  // empty state (nothing generated, or every question retired) already says why.
  if (items.length === 0) return onShowAll ? <NoMatch onShowAll={onShowAll} /> : null
  return (
    <DataTable aria-label="Questions" data-testid="g1e-bench-questions">
      <thead>
        <tr>
          <th scope="col">Question</th>
          <th scope="col">Means</th>
          <th scope="col">Ground truth</th>
          <th scope="col">From</th>
        </tr>
      </thead>
      <tbody>
        {items.map((item) => {
          const struck = isRetired(item) || isSetAside(item)
          return (
            <tr key={item.item_id} data-testid="g1e-bench-question" data-level={keyWordOf(item.key_strength)}>
              <td className="wrap-anywhere">
                <button
                  type="button"
                  className={cn("text-left text-primary underline-offset-2 hover:underline", RADIUS.control, struck && "text-muted line-through")}
                  onClick={() => onOpen(item.item_id)}
                  data-testid="g1e-bench-question-open"
                  data-item-id={item.item_id}
                >
                  {item.question}
                </button>
                {item.correction != null && (
                  <div className={cn("text-muted", TYPE.small)} data-testid="g1e-bench-question-corrected">{correctedText(item.correction.corrected_by)}</div>
                )}
              </td>
              <td className="wrap-anywhere text-secondary" data-testid="g1e-bench-means">
                {keysHidden ? HIDDEN_TEXT : item.item_kind === "out_of_scope" ? OUT_OF_SCOPE_MEANS_TEXT : item.restatement}
              </td>
              <td data-testid="g1e-bench-key">
                {keysHidden ? <span className="text-muted">{HIDDEN_TEXT}</span>
                  : <KeyCell item={item} canReview={canReview} waiting={waiting} onStartReview={onOpen} fix={fixes.get(item.item_id) ?? null} onOpenFix={onOpenFix} />}
              </td>
              <td className="text-muted">{item.provenance.origin === "real" ? <TermText>{ORIGIN_WORDS.real}</TermText> : ORIGIN_WORDS.generated}</td>
            </tr>
          )
        })}
      </tbody>
    </DataTable>
  )
}

const matchesQuestion = (question: string, search: string) => {
  const q = search.trim().toLowerCase()
  return q === "" || question.toLowerCase().includes(q)
}

/** Imported questions have no level. Show what can be checked in the Ground truth column. */
function ImportedTable({ questions, onShowAll }: { questions: ImportedQuestion[]; onShowAll: (() => void) | null }) {
  if (questions.length === 0) return <NoMatch onShowAll={onShowAll} />
  return (
    <DataTable aria-label="Imported questions" data-testid="g1e-bench-imported-questions">
      <thead>
        <tr>
          <th scope="col">Question</th>
          <th scope="col">Means</th>
          <th scope="col">Ground truth</th>
          <th scope="col">From</th>
        </tr>
      </thead>
      <tbody>
        {questions.map((q) => (
          <tr key={`${q.set_kind}:${q.question_id}`} data-testid="g1e-bench-imported-question">
            <td className="wrap-anywhere text-primary">{q.question}</td>
            <td className="text-secondary">{IMPORTED_MEANS_TEXT}</td>
            <td>
              <span className={cn("inline-flex whitespace-nowrap border border-default bg-sunken px-2 py-0.5 align-middle font-medium text-secondary", RADIUS.round, TYPE.small)} data-tone="neutral">
                {q.has_reference_sql ? "Calculation" : "Sources only"}
              </span>
            </td>
            <td className="text-muted">{IMPORTED_FROM_TEXT}</td>
          </tr>
        ))}
      </tbody>
    </DataTable>
  )
}
