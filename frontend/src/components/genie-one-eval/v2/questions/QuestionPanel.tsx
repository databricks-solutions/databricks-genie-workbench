/**
 * The Question panel (ux-spec Screen 8): why did this one fail,
 * in under 30 seconds. In order: the verdict and its sentence, built from the
 * deciding check; Genie One's answer beside the expected one; the cause and
 * owner; the route strip, "Path, as observed"; then sections that start
 * collapsed. A side panel beside the table, or a page with its own URL.
 * The Path section switches between the Strip and a mini map of this question's own nodes (PathMiniMap, M3b), which
 * opens the run map too.
 */
import { Suspense, lazy, useCallback, useLayoutEffect, useRef, useState } from "react"
import type { ReactNode, Ref, RefObject } from "react"
import { Button } from "@/components/ui/button"
import { Skeleton } from "@/components/ui/skeleton"
import { SqlCodeBlock } from "@/components/SqlCodeBlock"
import { getGenieOneEvalRunQuestion } from "@/lib/api"
import { deepLinksState, diagnosisLabel, isUpstream, missingGrantOf, plainErrorWords, reasonText } from "@/lib/genie-one-eval"
import {
  ANSWER_CHECK, ANSWER_STATE_DISPLAY, KEY_WRONG_TEXT, NOTHING_RECORDED_TEXT, NO_PAIRING_TEXT, answerEvidence, answerItemId,
  answerStateOf, cellText, decidingScore,
  divergedStageOf, finalAnswerOf, firstDifference, keyLooksWrong, rowsText, unmatchedColumn,
} from "@/lib/genie-one-eval-questions"
import type { AnswerState, ChangeState, UnmatchedColumn, YourVerdict } from "@/lib/genie-one-eval-questions"
import { ANSWERED_AS_WORDS, STEP_LABEL, answeredAsOf, roleLabel } from "@/lib/genie-one-eval-v2"
import { grantObjectWords } from "@/lib/genie-one-eval-setup"
import { readableLabel } from "@/lib/genie-one-eval-display"
import { cn } from "@/lib/utils"
import type { CheckOutcome, CheckScore, GrantStatus, ObservationView, PathEvent, QueryResultView, QuestionDetail, QuestionSources, ReferenceView, RouteStage, RunPersona } from "@/types"
import { RepeatGenieOneLinks } from "../../QuestionTable"
import { UpstreamError } from "../../UpstreamError"
import { ANSWER_BLOCKS, Markdown } from "../Markdown"
import { KNOWLEDGE_SNIPPET_TEXT } from "../markdown-sources"
import { useLoad } from "../results/useLoad"
import { Card, StatusPill } from "../shell/visual"
import { useAssetNames } from "../../scope/useAssetNames"
import { InventoryView } from "./InventoryView"
import { QuestionPanelFrame } from "./QuestionPanelFrame"
import { useRunScopeResolution, type RunScopeRef } from "./run-scope"
import { AnswerSources, SourceLists } from "./AnswerSources"
import { AnswerBasis, AnswerPair, AttemptSummary, RelatedFixes, RepeatPicker, type FixNavigation } from "./AnswerEvidence"
import { SavedGrade } from "./SavedGrade"
import { ConversationTurns, QuestionCheckLists } from "./CheckEvidence"
import { answerReason, resultLabel, sourceReviewLabel, whatsWrongLines } from "./whats-wrong"
import type { AnswerSourcesProps } from "./AnswerSources"
import { assetWords, labelWords, repeatSourcesOf, sourceWordsOf } from "./source-words"
import { blockedByOf, blockedText } from "../new-scope/access-view"
import { RADIUS, TYPE } from "../shell/visual-tokens"
import { COMPARE, MAP, PATH_VIEW_GROUP, STAGE_LABEL, STRIP } from "../pathmap/pathmap-copy"

// The Path section's Map view is the map chunk's, requested only when Map is chosen.
const PathMiniMap = lazy(() => import("../pathmap/PathMiniMap").then((m) => ({ default: m.PathMiniMap })))
// CM-5 (a): Compare is map code too, so its chunk loads only when the Compare view is chosen.
const PathCompare = lazy(() => import("../pathmap/PathCompare").then((m) => ({ default: m.PathCompare })))

export const PATH_TITLE = "Path, as observed"

const STAGE_MARK: Readonly<Record<RouteStage["status"], string>> = {
  ok: "✓",
  miss: "✕",
  unknown: "?",
  not_applicable: "–",
}

const STAGE_WORD: Readonly<Record<RouteStage["status"], string>> = {
  ok: "observed",
  miss: "missed",
  unknown: "not observed",
  not_applicable: "not applicable",
}

/** The title a citation gives the ref it names, the same ref with or without its kind prefix; null when none does. */
function titleOf(ref: string, detail: QuestionDetail): string | null {
  const bare = (r: string) => r.replace(/^[a-z_]+:/, "")
  for (const r of detail.repeats) for (const c of r.citations) if (bare(c.ref) === bare(ref)) return c.label
  return null
}

/**
 * A check's reason in words: a missing grant reads "no access to <object>" from its row, never its `no_access:` grant
 * ID; a reference object is named in words. Other codes read as the copy has them.
 */
function reasonWords(code: string | null, evidence: CheckOutcome | null, grant: GrantStatus | null): string | null {
  if (grant != null) return `No access to ${grantObjectWords(grant.object, grant.id)}`
  if (code?.startsWith("no_access:")) return "No access to an asset"
  return reasonText(code, evidence?.object != null ? { object: grantObjectWords(evidence.object) } : null)
}

export interface QuestionPanelProps extends FixNavigation {
  runId: string
  questionId: string
  /** 1-based place in the order J and K step through; null when the question isn't in it. */
  position: { index: number; total: number } | null
  /** The run stopped before every question was asked. */
  stopped: boolean
  change: ChangeState
  /** "the run of 28 Oct", for "was right in …"; null with no baseline. */
  baselineLabel: string | null
  evalIdentity: string | null
  /** A page with its own URL, not a side panel. */
  page: boolean
  onPrev: () => void
  onNext: () => void
  onClose: () => void
  onTogglePage: () => void
  onForbidden: () => void
  grants?: readonly GrantStatus[]
  onOpenGrant?: (grantId: string) => void
  /** The Path section's Map: open this question on the run's Path map. */
  onOpenMap?: (questionId: string) => void
  /** The scope the run ran; its resolution names the readable assets in the inventory. Null for a run with none. */
  scope?: RunScopeRef | null
  /** Lane M24d (the your verdict on this question in this run, which decides where you gave
   *  one; null or absent until the run's verdicts are read. */
  mine?: YourVerdict | null
  /** The group the run asked as; each repeat's Open in Genie One carries it (NIGHT-1 item 7). */
  askingGroupId?: string | null
  /** L2b (step 3): the run's asking group's name, and its personas' role groups: the Blocked label names the group. */
  askingGroupName?: string | null
  runPersonas?: readonly RunPersona[]
}

export function QuestionPanel(props: QuestionPanelProps) {
  const { runId, questionId, position, page, onPrev, onNext, onClose, onTogglePage, onForbidden } = props
  const [load, retry] = useLoad(`${runId}/${questionId}`, () => getGenieOneEvalRunQuestion(runId, questionId), onForbidden)
  const heading = useRef<HTMLHeadingElement>(null)
  return (
    <QuestionPanelFrame questionId={questionId} position={position} page={page} state={load.status} headingRef={heading}
      onPrev={onPrev} onNext={onNext} onClose={onClose} onTogglePage={onTogglePage}>
      {load.status === "loading" && (
        <div className="space-y-3" data-testid="g1e-panel-loading" aria-busy="true">
          <Skeleton className="h-5 w-2/3" />
          <Skeleton className="h-4 w-full" />
          <Skeleton className="h-24 w-full" />
        </div>
      )}
      {load.status === "not_built" && <p className="text-secondary" data-testid="g1e-panel-not-built">Question details aren't in this version yet.</p>}
      {load.status === "error" && (isUpstream(load.error) ? (
        <UpstreamError detail={plainErrorWords(load.error, "")} onRetry={retry} testId="g1e-panel-upstream" />
      ) : (
        <Card className="p-4" role="alert" data-testid="g1e-panel-error">
          <p className="font-medium text-primary">Couldn't load this question.</p>
          <p className={cn("mt-1 text-muted", TYPE.small)}>{plainErrorWords(load.error, "")}</p>
          <Button variant="secondary" size="sm" className="mt-3" onClick={retry}>Try again</Button>
        </Card>
      ))}
      {load.status === "ready" && <Loaded key={`${runId}:${questionId}`} {...props} detail={load.data} headingRef={heading} />}
      {load.status !== "ready" && <h2 ref={heading} tabIndex={-1} id="g1e-panel-title" className="sr-only">Question</h2>}
    </QuestionPanelFrame>
  )
}

function Loaded({ runId, detail, stopped, change, baselineLabel, evalIdentity, onOpenFix, onOpenFixes, grants = [], onOpenGrant, headingRef, page, onForbidden, onOpenMap, mine, scope = null, askingGroupId = null, askingGroupName = null, runPersonas }: QuestionPanelProps & {
  detail: QuestionDetail
  headingRef: RefObject<HTMLHeadingElement | null>
}) {
  const [repeat, setRepeat] = useState(detail.repeats[0]?.repeat ?? null)
  // Strip is the default and the accessible view.
  const [pathView, setPathView] = useState<"strip" | "map" | "compare">("strip")
  const path = useRef<HTMLDetailsElement>(null)
  // Make room when the user selects a larger view, never on a late map reply.
  useLayoutEffect(() => {
    if (pathView !== "strip" && path.current?.open) path.current.scrollIntoView?.({ block: "start" })
  }, [pathView])
  const observation = detail.repeats.find((r) => r.repeat === repeat) ?? null
  // The readable assets are named from the run's scope resolution (the one source); its titles name agents and dashboards.
  const resolution = useRunScopeResolution(detail.redaction ? null : scope)
  const titles = useAssetNames(resolution != null)
  const words = sourceWordsOf(detail, observation, resolution, titles)
  // The one rule: your verdict decides where you gave one, else the judges' answer verdict.
  const judged = answerStateOf(detail, stopped)
  const { state, by } = finalAnswerOf(judged, mine)
  const combined = detail.checks.find((c) => c.check_id === ANSWER_CHECK) ?? null
  const score = decidingScore(detail.repeats)
  const deciding = score?.outcome === combined?.outcome ? score : null
  const keyWrong = judged === "wrong" && keyLooksWrong(detail.repeats)
  const sources = detail.sources && shownSources(detail.sources, repeat)
  const lines = whatsWrongLines(detail, repeat ?? undefined)
  const display = ANSWER_STATE_DISPLAY[state]
  const asked = detail.repeats.length
  const reviewed = by === "you" || mine === "varied"
  const answeredAs = ANSWERED_AS_WORDS[answeredAsOf(evalIdentity)]
  if (detail.redaction) return (
    <>
      <h2 ref={headingRef} tabIndex={-1} id="g1e-panel-title" className={TYPE.h2}>{detail.question}</h2>
      <p role="status">This question's answers and evidence are hidden from you.</p>
    </>
  )
  return (
    <>
      <header className="space-y-1">
        <h2 ref={headingRef} tabIndex={-1} id="g1e-panel-title" className={cn(TYPE.h2, "outline-none")} data-testid="g1e-panel-title">
          {detail.question}
        </h2>
        <p className={cn("text-muted", TYPE.small)} data-testid="g1e-panel-meta">
          {[detail.kind === "must_never_break" ? "Must never break" : null,
            detail.turns ? "Conversation" : asked === 0 ? "not asked" : asked === 1 ? "asked once" : asked === 2 ? "asked twice" : `asked ${asked} times`,
            answeredAs].filter(Boolean).join(" · ")}
        </p>
        <p className={TYPE.small}>
          <RepeatGenieOneLinks repeats={detail.repeats} state={deepLinksState(detail.deep_links)} testId="g1e-panel-genie-one" groupId={askingGroupId} />
        </p>
      </header>

      <section data-testid="g1e-panel-verdict" data-section="verdict" data-answer={state}>
        <p className="font-medium">
          <StatusPill tone={display.tone} icon={display.icon}
            word={by === "you" ? display.word : resultLabel(detail, display.word)}
            data-testid="g1e-panel-outcome" />
          {by === "you" && <span className="text-secondary"> Your review · This run: {resultLabel(detail, ANSWER_STATE_DISPLAY[judged].word)}</span>}
          {mine === "varied" && <span className="text-secondary"> Your reviews differ by attempt.</span>}
          {change === "regressed" && <span className="text-danger-foreground"> · Regressed{baselineLabel ? ` (was right in ${baselineLabel})` : ""}</span>}
          {change === "improved" && <span className="text-success-foreground"> · Improved{baselineLabel ? ` (was wrong in ${baselineLabel})` : ""}</span>}
        </p>
        <p className="mt-1 text-primary" data-testid="g1e-panel-sentence">
          <VerdictSentence state={judged} detail={detail} combined={combined} keyWrong={keyWrong} grants={grants} onOpenGrant={onOpenGrant}
            blockedBy={blockedByOf(askingGroupName, runPersonas, detail.persona)} />
        </p>
        <SavedGrade result={detail} testId="g1e-panel" />
        <AttemptSummary detail={detail} testId="g1e-panel-varied" />
      </section>

      {/* WI-UX2-21 (F-152): the answer beside the inventory on the full page; stacked in the 600 px panel. */}
      <div className={cn(page ? "grid items-start gap-4 lg:grid-cols-2" : "space-y-4")} data-testid="g1e-panel-split" data-page={page || undefined}>
        <div className="min-w-0 space-y-2">
          {detail.turns ? <ConversationTurns turns={detail.turns} verdict={detail.conversation} /> : (
            <>
              <RepeatPicker detail={detail} selected={repeat} onSelect={setRepeat} prefix="g1e-panel" />
              {observation && <AnswerPair key={repeat} detail={detail} observation={observation} prefix="g1e-panel" />}
            </>
          )}
          {!detail.turns && (sources ? (
            <AnswerSources testId="g1e-panel-sources" path={observation?.path} lists={false} compact
              title={detail.repeats.length > 1 && repeat != null ? `Sources, repeat ${repeat}` : undefined}
              sources={sources} />
          ) : detail.sources && <p className="text-secondary">Source details are unavailable for this attempt.</p>)}
          {reviewed && (lines.length > 0 || detail.diagnosis) && <h3 className={TYPE.h4}>From the original run</h3>}
          {lines.length > 0 && <div className={TYPE.small}>
            {!reviewed && asked > 1 && <h3 className={TYPE.h4}>Across attempts</h3>}
            {lines.map((line) => <p key={line}>{line}</p>)}
          </div>}
          {!detail.turns && sources && !observation?.inventory?.length && (sources.outcome !== "not_evaluable" || sources.cited.length > 0) && (
            <details className={TYPE.small}>
              <summary className="cursor-pointer text-accent">{sourceReviewLabel(detail, sources.outcome)}</summary>
              <SourceLists path={observation?.path} sources={sources} testId="g1e-panel-source-details" />
            </details>
          )}
          {(judged === "wrong" || judged === "right") && combined?.outcome === detail.answer_outcome && (
            <Comparison state={judged} observation={detail.repeats.find((r) => r.repeat === deciding?.repeat) ?? null} deciding={deciding}
              reference={detail.reference ?? null} multiple={asked > 1} />
          )}

          {detail.diagnosis && (
            <section data-testid="g1e-panel-cause" data-section="cause">
              <h3 className="mb-1 font-medium text-primary">Possible explanation from this run</h3>
              <p className="text-primary">
                {[STEP_LABEL[detail.diagnosis.step] ?? null, detail.diagnosis.category_label, diagnosisLabel(detail.diagnosis)].filter(Boolean).join(" · ")}
              </p>
              <div className="mt-1 flex flex-wrap items-center justify-between gap-2">
                <span className="text-secondary" data-testid="g1e-panel-owner">
                  Owner: {roleLabel(detail.diagnosis.owner_role)}
                  {detail.diagnosis.asset_ref && <> (owner of {assetWords(detail.diagnosis.asset_ref, null, titleOf(detail.diagnosis.asset_ref, detail))})</>}
                </span>
              </div>
            </section>
          )}
          {!detail.diagnosis && judged === "wrong" && !detail.review_step && <p className="text-secondary">The cause is unknown.</p>}
          <RelatedFixes detail={detail} testId="g1e-panel-open-fix" onOpenFix={onOpenFix} onOpenFixes={onOpenFixes} />
        </div>
        <div className="min-w-0" data-section="inventory">
          <InventoryView rows={observation?.inventory ?? []} state={judged} words={words} />
        </div>
      </div>

      <details ref={path} data-testid="g1e-panel-route" data-section="route" className={page ? "scroll-mt-24" : "scroll-my-3"}
        onToggle={({ currentTarget, target }) => {
          if (target === currentTarget && currentTarget.open) currentTarget.scrollIntoView?.({ block: "nearest" })
        }}>
        <summary id="g1e-panel-route-title" className="mb-2 cursor-pointer font-medium text-primary">{PATH_TITLE}</summary>
        <div className="mb-2 flex flex-wrap items-center gap-2">
          <div className={cn("inline-flex border border-default", RADIUS.control)} role="group" aria-label={PATH_VIEW_GROUP} data-testid="g1e-panel-path-view">
            {([["strip", STRIP], ["map", MAP], ["compare", COMPARE]] as const).map(([v, word], i) => (
              <button key={v} type="button" aria-pressed={pathView === v} onClick={() => setPathView(v)}
                className={cn("px-2 py-0.5", TYPE.small, i > 0 && "border-l border-default", pathView === v ? "bg-elevated font-medium text-primary" : "text-muted")}>
                {word}
              </button>
            ))}
          </div>
        </div>
        {pathView === "strip" && <RouteStrip stages={observation?.route ?? []} missStage={divergedStageOf(detail, observation)} />}
        {pathView === "map" && (
          <Suspense fallback={<Skeleton className="h-40 w-full" />}>
            <PathMiniMap runId={runId} detail={detail} onForbidden={onForbidden} onShowStrip={() => setPathView("strip")} onOpenMap={onOpenMap} />
          </Suspense>
        )}
        {pathView === "compare" && (
          <Suspense fallback={
            // Reserve room for the comparison now so its arrival doesn't require a second scroll.
            <div role="status" className={cn("min-h-[min(65vh,32rem)] space-y-3 text-muted", TYPE.small)}>
              <p>Loading comparison…</p>
              <div className="grid grid-cols-2 gap-3">
                <Skeleton className="h-40" />
                <Skeleton className="h-40" />
              </div>
            </div>
          }>
            <PathCompare runId={runId} detail={detail} observation={observation} onForbidden={onForbidden}
              onShowStrip={() => setPathView("strip")} onOpenFix={onOpenFix} onOpenFixes={onOpenFixes} />
          </Suspense>
        )}
      </details>

      <div className="space-y-2" data-section="collapsed">
        {!detail.turns && <Collapsed title="How we checked" testId="g1e-panel-method">
          <QuestionCheckLists key={repeat ?? 0} detail={detail} observation={observation} />
        </Collapsed>}
        <Collapsed title="What Genie One showed" note="the answer and its steps" testId="g1e-panel-showed">
          {observation ? <Showed observation={observation} /> : <p className="text-secondary">No repeats were recorded.</p>}
        </Collapsed>
        {asked > 1 && <Collapsed title="Attempts" note="Row checks" testId="g1e-panel-repeats">
          <ul className="space-y-1 text-secondary">
            {detail.repeats.map((r) => {
              const s = r.scores.find((x) => x.check_id === ANSWER_CHECK && x.repeat === r.repeat)
              return <li key={r.repeat}>Try {r.repeat}: {s ? s.outcome.replace("_", " ") : "no row check"}{r.status !== "completed" ? ` (${r.status})` : ""}</li>
            })}
          </ul>
        </Collapsed>}
      </div>
    </>
  )
}


function VerdictSentence({ state, detail, combined, keyWrong, grants, onOpenGrant, blockedBy }: {
  state: AnswerState
  detail: QuestionDetail
  combined: QuestionDetail["checks"][number] | null
  keyWrong: boolean
  grants: readonly GrantStatus[]
  onOpenGrant?: (grantId: string) => void
  /** L2b (step 3): the group the Blocked label names. */
  blockedBy: string
}) {
  if (state === "not_asked") return <>The run stopped before this question was asked.</>
  if (state === "not_evaluable") {
    const code = answerReason(detail, combined?.reason)
    const grant = missingGrantOf(code, grants)
    const object = combined?.object ?? null
    // L2 (2b, api 1.198): a denied question is Blocked, counted apart from wrong answers: the asset and its GRANT.
    if (detail.access_blocked) {
      return (
        <span data-testid="g1e-panel-blocked">
          {blockedText(blockedBy, detail.access_blocked)}.
          {detail.access_blocked.grant_sql.length > 0 && (
            <> Ask an admin to run: <code className={TYPE.code}>{detail.access_blocked.grant_sql.join(" ")}</code></>
          )}
        </span>
      )
    }
    return (
      <span data-testid="g1e-panel-not-evaluable">
        {(reasonWords(code, combined, grant) ?? "This question wasn't graded").replace(/\.$/, "")}.
        {grant && onOpenGrant && (
          <> <button type="button" className="text-accent underline-offset-4 hover:underline" onClick={() => onOpenGrant(grant.id)}
            data-testid="g1e-panel-request-access">Request access</button>{" "}
            <span className="text-secondary">from the owner of {grantObjectWords(grant.object)}</span></>
        )}
        {!grant && object && (
          <> <span className="text-secondary" data-testid="g1e-panel-request-access-owner">Request access from the owner of {grantObjectWords(object)}.</span></>
        )}
      </span>
    )
  }
  // JUDGE-1: an AI grader's pick counts with its reason; no calibration words
  if (keyWrong) return <span data-testid="g1e-panel-key-wrong">{KEY_WRONG_TEXT}</span>
  return <AnswerBasis detail={detail} />
}

/** The sources the panel shows: the shown repeat's own lists (the rule's, api 1.96), with the question's answer status. */
function shownSources(sources: QuestionSources, repeat: number | null): AnswerSourcesProps["sources"] | null {
  const own = repeatSourcesOf(sources, repeat)
  if (own) return { ...own, answer_status: sources.answer_status }
  if (sources.repeat != null) return null
  if (sources.per_repeat == null || (sources.outcome === "not_evaluable" && !sources.per_repeat.length)) return sources
  return null
}

/** The deciding score beside its own repeat's answer: never another repeat's, whichever the route shows. */
export function Comparison({ state, observation, deciding, reference, expanded = false, multiple = false }: {
  state: "right" | "wrong"
  observation: ObservationView | null
  deciding: CheckScore | null
  /** The question's reference query and the result grade kept for it (api 1.25); null when none. */
  reference: ReferenceView | null
  expanded?: boolean
  multiple?: boolean
}) {
  const [show, setShow] = useState(expanded)
  const result = deciding?.outcome === "pass" ? matchedResult(observation?.query_results ?? [], answerItemId(deciding)) : null
  // The answer's own rows, shown beside the reference's whichever way the check went.
  const answered = matchedResult(observation?.query_results ?? [], answerItemId(deciding))
  const diff = firstDifference(deciding)
  const kept = referenceTable(reference)
  const attempt = multiple && observation ? ` · Try ${observation.repeat}` : ""
  if (state === "right") {
    if (!result && !reference) return null
    return (
      <section data-testid="g1e-panel-comparison" data-section="comparison" data-collapsed={!show || undefined}>
        {!expanded && <button type="button" aria-expanded={show} className="text-accent underline-offset-4 hover:underline" onClick={() => setShow(!show)} data-testid="g1e-panel-show-comparison">
          {show ? "Hide comparison" : "Show comparison"}{result && ` · ${rowsText(result.row_count)}`}{attempt}
        </button>}
        {show && (
          <>
            {result && <p className={cn("mt-2 text-muted", TYPE.small)} data-testid="g1e-panel-comparison-caption">Genie One's result</p>}
            {result && <ResultTable result={result} testId="g1e-panel-comparison-table" />}
            {kept && <p className={cn("mt-2 text-muted", TYPE.small)}>Reference result</p>}
            <ReferenceRows reference={reference} kept={kept} evidence={answerEvidence(deciding)} testId="g1e-panel-reference-rows" />
          </>
        )}
      </section>
    )
  }
  const evidence = answerEvidence(deciding)
  return (
    // UI-3 (the mock question-inventory.html): the two boxes side by side only where the panel is wide (the full page),
    // stacked in the 600 px panel (a container query: the panel's width, never the window's); each an elevated box.
    <section className="@container" data-testid="g1e-panel-comparison" data-section="comparison">
      {!expanded && <button type="button" aria-expanded={show} onClick={() => setShow(!show)} data-testid="g1e-panel-show-comparison"
        className="font-medium text-accent hover:underline">{show ? "Hide comparison" : "View full comparison"}{attempt}</button>}
      {show && <div className={cn("mt-2 grid gap-3", Math.max(answered?.columns.length ?? 0, kept?.columns.length ?? 0) <= 3 && "@2xl:grid-cols-2")}>
      <div className={cn("min-w-0 border border-default bg-elevated p-3", RADIUS.control)} data-testid="g1e-panel-expected">
        <h3 className={COMPARE_HEADING}>Expected (reference query)</h3>
        {diff ? <DiffRow row={diff.referenceRow} other={diff.row} index={diff.index} testId="g1e-panel-expected-row" />
          // With a reference, its table or its not-kept line says what it holds; the counts below are for a check with none.
          : reference != null ? null
            : typeof evidence.reference_row_count === "number" ? <p className="text-secondary">{rowsText(evidence.reference_row_count)}</p>
              : typeof evidence.reference_columns === "number" ? <p className="text-secondary">{evidence.reference_columns} columns</p>
                : <p className="text-secondary" data-testid="g1e-panel-expected-note"><ExpectedNote miss={unmatchedColumn(deciding)} /></p>}
        <ReferenceRows reference={reference} kept={kept} evidence={evidence} testId="g1e-panel-reference-rows" />
      </div>
      <div className={cn("min-w-0 border border-default bg-elevated p-3", RADIUS.control)} data-testid="g1e-panel-answered">
        <h3 className={COMPARE_HEADING}>Genie One answered</h3>
        {diff ? <DiffRow row={diff.row} other={diff.referenceRow} index={diff.index} mark testId="g1e-panel-answered-row" />
          : typeof evidence.row_count === "number" ? <p className="mt-1 text-secondary">{rowsText(evidence.row_count)}</p>
            : typeof evidence.columns === "number" ? <p className="mt-1 text-secondary">{evidence.columns} columns</p>
              : !answered && <p className="text-secondary">No matching result was recorded.</p>}
        {answered && <ResultTable result={answered} testId="g1e-panel-answered-table" />}
      </div>
      </div>}
    </section>
  )
}

/** A compare box's heading, the mock's h4 (13 px, secondary), never uppercase. */
const COMPARE_HEADING = cn(TYPE.h4, "mb-1.5")

/** The reference's kept result as a result table's rows (the same shape as Genie One's), or null when none was kept. */
function referenceTable(reference: ReferenceView | null): QueryResultView | null {
  const kept = reference?.result
  return kept ? { item_id: "reference", columns: kept.columns, row_count: kept.row_count, rows: kept.rows, rows_cut: kept.rows_cut } : null
}

/**
 * The reference's rows, in the same table as Genie One's, capped as its are. With nothing kept it says so in words,
 * with the row count the check recorded when there is one.
 */
function ReferenceRows({ reference, kept, evidence, testId }: {
  reference: ReferenceView | null
  kept: QueryResultView | null
  evidence: Record<string, unknown>
  testId: string
}) {
  if (reference == null) return null
  if (kept != null) return <ResultTable result={kept} testId={testId} />
  const count = typeof evidence.reference_row_count === "number" ? evidence.reference_row_count : null
  return (
    <p className="mt-1 text-secondary" data-testid={`${testId}-not-kept`}>
      {count != null ? `The reference returned ${rowsText(count)}; its rows weren't kept, so they can't be shown here.` : "The reference's rows weren't kept, so they can't be shown here."}
    </p>
  )
}

function ExpectedNote({ miss }: { miss: UnmatchedColumn | null }) {
  if (miss === null) return <>{NOTHING_RECORDED_TEXT}</>
  if (miss === "no_pairing") return <>{NO_PAIRING_TEXT}</>
  if ("name" in miss) {
    // A name of one or two characters ("v") is no label: the reference's value column, as the reference's table shows it.
    if (miss.name.length <= 2) return <>No column of the answer reproduces the reference's value column on every row.</>
    return <>No column of the answer reproduces the reference's <code className={cn(TYPE.code)}>{miss.name}</code> column on every row.</>
  }
  return <>No column of the answer reproduces the reference's column {miss.position} on every row.</>
}

/** The result the answer check matched: the one it named, or the only one; never a guess among several. */
function matchedResult(results: readonly QueryResultView[], itemId: string | null): QueryResultView | null {
  if (itemId != null) return results.find((r) => r.item_id === itemId) ?? null
  return results.length === 1 ? results[0] : null
}

/** The first differing row; `mark` puts ≠ on each cell that differs from the other side's. */
function DiffRow({ row, other, index, mark = false, testId }: { row: unknown[]; other: unknown[]; index: number; mark?: boolean; testId: string }) {
  return (
    <div className="mt-2 overflow-x-auto">
      <p className={cn("text-muted", TYPE.small)}>Row {index + 1}, the first that differs</p>
      <table className="mt-1" data-testid={testId}>
        <tbody>
          <tr>
            {row.map((cell, i) => {
              const differs = cellText(cell) !== cellText(other[i])
              return (
                <td key={i} className={cn("border border-default px-2 py-0.5", TYPE.code, differs && "font-semibold")} data-differs={differs || undefined}>
                  {cellText(cell)}{mark && differs && <span className="ml-1 text-danger-foreground" aria-label="differs">≠</span>}
                </td>
              )
            })}
          </tr>
        </tbody>
      </table>
    </div>
  )
}

function RouteStrip({ stages, missStage }: { stages: readonly RouteStage[]; missStage: string | null }) {
  if (stages.length === 0) return <p className="text-secondary" data-testid="g1e-panel-route-empty">No path was recorded for this repeat.</p>
  return (
    <ol className={cn("flex flex-wrap items-start gap-1", TYPE.small)} data-testid="g1e-panel-strip">
      {stages.map((s, i) => {
        const emphasised = s.stage === missStage
        const shown = s.labels.filter((label) => readableLabel(label) !== null).map((label) => labelWords(label))
        return (
          <li key={s.stage} className="flex items-start gap-1" data-testid="g1e-panel-stage" data-stage={s.stage} data-status={s.status} data-emphasised={emphasised || undefined}>
            {i > 0 && <span className="pt-1 text-muted" aria-hidden>─▶</span>}
            <div className={cn("border px-2 py-1", RADIUS.control, emphasised ? "border-danger bg-danger/10 font-semibold" : "border-default")}>
              <div className="text-primary" data-stage-label>{STAGE_LABEL[s.stage]}</div>
              <div className={s.status === "miss" ? "text-danger-foreground" : "text-secondary"}>
                <span aria-hidden>{STAGE_MARK[s.status]}</span> <span className="sr-only" data-stage-word>{STAGE_WORD[s.status]}</span>
                {shown.length > 0 ? shown.join(", ") : s.status === "unknown" ? "not observed" : ""}
              </div>
            </div>
          </li>
        )
      })}
    </ol>
  )
}

function Collapsed({ title, note, testId, children }: { title: string; note?: string; testId: string; children: ReactNode }) {
  return (
    <details className={cn("border border-default", RADIUS.control)} data-testid={testId}>
      <summary className="cursor-pointer px-3 py-2 text-primary">
        {title}{note && <span className="ml-2 text-secondary">{note}</span>}
      </summary>
      <div className="border-t border-default p-3">{children}</div>
    </details>
  )
}

/** The stored response, replayed: nothing is re-asked or re-run. */
function Showed({ observation }: { observation: ObservationView }) {
  const [sql, setSql] = useState(false)
  const [table, setTable] = useState(false)
  const thinking = observation.path.filter((e) => e.kind === "step" && readableLabel(e.label) !== null)
  const reads = observation.path.filter((e) => (e.kind === "citation" || e.kind === "sql_table" || e.kind === "tool_call") && readableLabel(e.label) !== null)
  const results = observation.query_results ?? []
  // Walk 3 L3-21: the answer's "Query Result" label opens this repeat's result table, shown just above it.
  const resultRef = useRef<HTMLDivElement>(null)
  const hasResults = results.length > 0
  const openResult = useCallback(() => {
    setTable(true)
    requestAnimationFrame(() => resultRef.current?.scrollIntoView?.({ block: "nearest" }))
  }, [])
  return (
    <div className="space-y-3" data-testid="g1e-panel-showed-body">
      <p className={cn("text-muted", TYPE.small)}>{PATH_TITLE}, as Genie One returned it on repeat {observation.repeat}</p>
      <Part label="Thinking" testId="g1e-panel-thinking">
        {thinking.length ? <ul className="list-disc pl-5">{thinking.map((e) => <li key={e.seq}>{pathLabel(e)}</li>)}</ul> : <None />}
      </Part>
      <Part label="Read" testId="g1e-panel-reads">
        {reads.length ? <ul className="list-disc pl-5">{reads.map((e) => <li key={e.seq}>{pathLabel(e)}</li>)}</ul> : <None />}
      </Part>
      <Part label="Ran SQL" testId="g1e-panel-sql">
        {observation.query_items.length === 0 ? <None /> : (
          <>
            <button type="button" className="text-accent underline-offset-4 hover:underline" onClick={() => setSql(!sql)} data-testid="g1e-panel-show-sql">
              {sql ? "Hide SQL" : "Show SQL"}
            </button>
            {sql && observation.query_items.map((item) => (
              <SqlCodeBlock key={item.item_id} code={item.sql} maxLines={12} label={item.source === "handoff" ? "SQL (hand-off)" : "SQL"} />
            ))}
          </>
        )}
      </Part>
      <Part label="Result" testId="g1e-panel-result" partRef={resultRef}>
        {results.length === 0 ? <None /> : (
          <>
            <button type="button" className="text-accent underline-offset-4 hover:underline" onClick={() => setTable(!table)} data-testid="g1e-panel-show-table">
              {table ? "Hide table" : "Show table"}
            </button>
            {table && results.map((r) => <ResultTable key={r.item_id} result={r} testId="g1e-panel-result-table" />)}
          </>
        )}
      </Part>
      <Part label="Answer" testId="g1e-panel-answer">
        {observation.final_answer
          ? <Markdown text={observation.final_answer} testId="g1e-panel-answer-text" citations={observation.citations}
            onOpenQueryResult={hasResults ? openResult : undefined} readableNumbers collapseAfter={ANSWER_BLOCKS} />
          : <None />}
      </Part>
    </div>
  )
}

function pathLabel(e: PathEvent): string {
  // Lane Q27i (run 5bfde345): a cited snippet has no name of its own; it reads as the Sources list names it.
  if (e.kind === "citation" && e.ref?.startsWith("snippet:")) return KNOWLEDGE_SNIPPET_TEXT
  return labelWords(e.label, e.ref)
}

function None() {
  return <span className="text-muted">None recorded</span>
}

function Part({ label, testId, children, partRef }: { label: string; testId: string; children: ReactNode; partRef?: Ref<HTMLDivElement> }) {
  return (
    <div data-testid={testId} ref={partRef}>
      <h4 className={cn("font-medium uppercase text-muted", TYPE.small)}>{label}</h4>
      <div className="mt-0.5 text-primary">{children}</div>
    </div>
  )
}

/** NIGHT-1 item 6: a stored value that is a number, or a number sent as text (as a result's values often are). */
const isNumberCell = (value: unknown): boolean =>
  (typeof value === "number" && Number.isFinite(value)) || (typeof value === "string" && /^[+-]?(\d+\.?\d*|\.\d+)(e[+-]?\d+)?$/i.test(value.trim()))

function ResultTable({ result, testId }: { result: QueryResultView; testId: string }) {
  // Lane Q27i (run 5bfde345): the first column (a year, a name) never wraps; it is as wide as its longest value.
  const texts = result.rows.map((row) => row.map((cell, j) => cellText(cell, result.columns[j] ?? null)))
  const firstWidth = Math.max(result.columns[0]?.length ?? 0, ...texts.map((row) => row[0]?.length ?? 0))
  const first = (j: number) => (j === 0 ? { className: "whitespace-nowrap", style: { minWidth: `${firstWidth}ch` } } : { className: "", style: undefined })
  return (
    <div className="mt-2 overflow-x-auto" data-testid={testId}>
      {/* UI-3: the mock's mini-table: firm cell rules, a sunken header, the surface under the rows. */}
      <table className={cn("border-collapse bg-surface", TYPE.small)}>
        {/* NIGHT-1 item 6: a header keeps one line, cut short with its full name as the title; a number sits right. */}
        <thead><tr>{result.columns.map((c, i) => (
          <th key={i} title={c} className={cn("whitespace-nowrap border border-strong bg-sunken px-2 py-1 text-left font-semibold text-muted", first(i).className)} style={first(i).style}>
            <span className="inline-block max-w-[24ch] truncate align-bottom">{c}</span>
          </th>
        ))}</tr></thead>
        <tbody>
          {texts.map((row, i) => (
            <tr key={i}>{row.map((text, j) => (
              <td key={j} className={cn("border border-strong px-2 py-1 tabular-nums", TYPE.code, first(j).className,
                isNumberCell(result.rows[i]?.[j]) && "whitespace-nowrap text-right")} style={first(j).style}>{text}</td>
            ))}</tr>
          ))}
        </tbody>
      </table>
      {result.rows_cut && <p className={cn("mt-1 text-muted", TYPE.small)}>Showing {result.rows.length} of {rowsText(result.row_count)}.</p>}
    </div>
  )
}

