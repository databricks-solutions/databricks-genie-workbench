/**
 * The run's Path map tab (ux-spec Screen 9, frame 09-pathmap, 03, UX-v2-15): Map (default), Route
 * flow and Text view over one replay, every view labelled "Path, as observed". It is its own lazy chunk with the
 * map code: RunScreen imports it only when the tab opens. A failed map request shows its error and a
 * retry here; the other tabs keep working.
 */
import { Suspense, lazy, useEffect, useMemo, useState } from "react"
import type { KeyboardEvent } from "react"
import { Button } from "@/components/ui/button"
import { Skeleton } from "@/components/ui/skeleton"
import { getGenieOneEvalRunMap, getGenieOneEvalRunQuestion } from "@/lib/api"
import { isNotFound, isUpstream, plainErrorWords } from "@/lib/genie-one-eval"
import { cn } from "@/lib/utils"
import type { MapQuestion, OntologyGraph, OntologyGraphNode, QuestionDetail, RunDetail, RunMap } from "@/types"
import type { QuestionFilter } from "../../QuestionTable"
import { UpstreamError } from "../../UpstreamError"
import { RelatedFixes } from "../questions/AnswerEvidence"
import { useLoad } from "../results/useLoad"
import { TermText } from "../shell/Term"
import { Card } from "../shell/visual"
import { RADIUS, TYPE } from "../shell/visual-tokens"
import { MapLegend } from "./MapLegend"
import { NoData } from "./NoData"
import {
  CHECK_AGAIN, DEPRECATED, DIVERGENCE_HERE, DOMAINS_UNREADABLE, ERRORED_STOP, FOCUS_GROUP_LABEL, HIDDEN, LOAD_ERROR, LOADING_LABEL, MAP_LABEL,
  NO_DIVERGENCE, NO_OBSERVED_PATH, NOT_BUILT, STEPS_LOADING, NOT_OWNER, OPEN_FIX, OPEN_QUESTION, PATH_OBSERVED, PAUSE, PLAY,
  REACHED_NOTHING, REPLAY_LABEL, REPLAY_SELECT_LABEL, RUNNING, SCRUB_LABEL, STEP_BACK_LABEL, STEP_FORWARD_LABEL, STEP_LOAD_ERROR,
  STEP_PANEL_LABEL, STEP_VERB, TEXT_VIEW_LABEL, TRY_AGAIN, VIEW_GROUP_LABEL, VIEW_LABEL, WHOLE_RUN, countsNote, divergenceAt, expectedInstead,
  focusNote, focusOnly, stepTitle,
} from "./pathmap-copy"
import { LADDER_WRONG_TURN_LEAD } from "./ladder-copy"
import { MAP_SCOPE_GROUP, MAP_SCOPE_LABEL, NO_RUN_MAP } from "./pathmap-copy"
import type { MapScope, PathMapView } from "./pathmap-copy"
import { LadderMap } from "./LadderMap"
import { wrongTurnWords } from "./ladder-model"
import { flowOfRun } from "./flow-model"
import {
  allNodes, defaultReplayQuestion, expectedIds, ghostsOf, missedNodes, hiddenNodesOf, metaFlag, nodeName, questionFocus, replayOf, routeFlowOf,
  stepView, withGhosts,
} from "./pathmap-model"
import type { Replay } from "./pathmap-model"
import { RouteFlowView } from "./RouteFlowView"

/** One step every 1.2 s while playing. */
export const PLAY_MS = 1200

export interface PathMapTabProps {
  runId: string
  detail: RunDetail
  /** The run stopped before every question was asked. */
  stopped: boolean
  /** More held-out question IDs; api 1.78's MapQuestion.held_out gives a real run's own (pathmap-model routeFlowOf). */
  heldOut?: ReadonlySet<string>
  /** The question replayed; null opens the default one. */
  questionId: string | null
  onQuestionChange: (questionId: string) => void
  onOpenQuestion: (questionId: string) => void
  onOpenFix: () => void
  onOpenFixes?: (ids: readonly string[]) => void
  onOpenQuestions: (filter: QuestionFilter) => void
  onForbidden: () => void
}

// The estate map is its own chunk, requested only when "The scope's estate" is chosen.
const EstateMapView = lazy(() => import("./EstateMapView").then((m) => ({ default: m.EstateMapView })))

/** The Path map tab: this run's map, or for a run with a scope, the scope's estate map, on one renderer. */
export function PathMapTab(props: PathMapTabProps) {
  const [scope, setScope] = useState<MapScope>("run")
  const scoped = props.detail.run.scope_id != null || props.detail.scope_id != null
  if (!scoped) return <RunPathMap {...props} />
  return (
    <div className="space-y-3">
      <div className={cn("inline-flex overflow-hidden border border-default", RADIUS.control)} role="group" aria-label={MAP_SCOPE_GROUP}
        data-testid="g1e-map-scope">
        {(Object.keys(MAP_SCOPE_LABEL) as MapScope[]).map((s, i) => (
          <button key={s} type="button" aria-pressed={s === scope} onClick={() => setScope(s)} data-scope={s}
            className={cn("px-3 py-1", TYPE.small, i > 0 && "border-l border-default", s === scope ? "bg-accent font-medium text-white" : "bg-surface text-secondary hover:text-primary")}>
            {MAP_SCOPE_LABEL[s]}
          </button>
        ))}
      </div>
      {scope === "estate" ? (
        <Suspense fallback={<Skeleton className="h-72 w-full" />}><EstateMapView runId={props.runId} /></Suspense>
      ) : <RunPathMap {...props} />}
    </div>
  )
}

function RunPathMap(props: PathMapTabProps) {
  const { runId, onForbidden } = props
  const [load, retry] = useLoad(`${runId}/map`, async () => {
    const result = await getGenieOneEvalRunMap(runId)
    if (result.built && (result.data.run_id !== runId || result.data.scope !== "run")) {
      throw new Error("The map doesn't match this run.")
    }
    return result
  }, onForbidden)
  if (load.status === "loading") {
    return (
      <div className="space-y-3" data-testid="g1e-pathmap-loading" aria-busy="true">
        <span className="sr-only">{LOADING_LABEL}</span>
        <Skeleton className="h-8 w-1/2" />
        <Skeleton className="h-72 w-full" />
      </div>
    )
  }
  if (load.status === "not_built") return <p className="text-secondary" data-testid="g1e-pathmap-not-built">{NOT_BUILT}</p>
  if (load.status === "error") {
    if (isNotFound(load.error)) return <p className="text-secondary" role="status" data-testid="g1e-pathmap-none">{NO_RUN_MAP}</p>
    if (isUpstream(load.error)) return <UpstreamError detail={plainErrorWords(load.error, "")} onRetry={retry} testId="g1e-pathmap-upstream" />
    return (
      <Card className="p-4" role="alert" data-testid="g1e-pathmap-error">
        <p className="font-medium text-primary">{LOAD_ERROR}</p>
        <span className={cn("mt-1 block text-muted", TYPE.small)}>{plainErrorWords(load.error, "")}</span>
        <Button variant="secondary" size="sm" className="mt-3" onClick={retry} data-testid="g1e-pathmap-retry">{TRY_AGAIN}</Button>
      </Card>
    )
  }
  if (load.data.status === "running") {
    return (
      <Card className="p-4" role="status" data-testid="g1e-pathmap-running">
        <p className="text-secondary">{RUNNING}</p>
        <Button variant="secondary" size="sm" className="mt-3" onClick={retry}>{CHECK_AGAIN}</Button>
      </Card>
    )
  }
  return <ReadyMap {...props} map={load.data} />
}

function ViewSwitch({ view, onChange }: { view: PathMapView; onChange: (v: PathMapView) => void }) {
  return (
    <div className={cn("inline-flex overflow-hidden border border-default", RADIUS.control)} role="group" aria-label={VIEW_GROUP_LABEL} data-testid="g1e-pathmap-views">
      {(Object.keys(VIEW_LABEL) as PathMapView[]).map((v, i) => (
        <button key={v} type="button" aria-pressed={v === view} onClick={() => onChange(v)}
          className={cn("px-3 py-1", TYPE.small, i > 0 && "border-l border-default", v === view ? "bg-accent font-medium text-white" : "bg-surface text-secondary hover:text-primary")}>
          {VIEW_LABEL[v]}
        </button>
      ))}
    </div>
  )
}

function ReadyMap({ runId, detail, stopped, heldOut, questionId, onQuestionChange, onOpenQuestion, onOpenFix, onOpenFixes, onOpenQuestions, onForbidden, map }: PathMapTabProps & { map: RunMap }) {
  const [view, setView] = useState<PathMapView>("map")
  const qid = questionId ?? defaultReplayQuestion(detail.questions, map, stopped)
  const mapQuestion = map.questions.find((q) => q.question_id === qid) ?? null
  const [qLoad, qRetry] = useLoad(qid == null ? null : `${runId}/${qid}`, () => getGenieOneEvalRunQuestion(runId, qid!), onForbidden)
  const qDetail = qLoad.status === "ready" && qLoad.data.run_id === runId && qLoad.data.question_id === qid ? qLoad.data : null
  const ghosts = useMemo(() => ghostsOf(qDetail, map.graph), [qDetail, map.graph])
  const graph = useMemo(() => withGhosts(map.graph, ghosts), [map.graph, ghosts])
  // One question in focus by default, the whole run one switch away; the frame keeps its size either way.
  const [wholeRun, setWholeRun] = useState(false)
  const index = detail.questions.findIndex((q) => q.question_id === qid)
  const position = index < 0 ? null : index + 1
  const replay = useMemo(() => (qDetail ? replayOf(qDetail, mapQuestion, graph) : null), [qDetail, mapQuestion, graph])
  const expected = useMemo(() => expectedIds(mapQuestion, graph), [mapQuestion, graph])
  const flow = useMemo(() => routeFlowOf(detail.questions, map, { stopped, heldOut }), [detail.questions, map, stopped, heldOut])
  const hidden = useMemo(() => hiddenNodesOf(detail.questions, map), [detail.questions, map])
  const heldOutCount = flow.domain.find((b) => b.key === "held")?.questionIds.length ?? 0
  const notOwner = detail.questions.some((q) => q.redaction != null)
  // The wrong turn in the run's own words (the diagnosis's category and step), named on the divergence rung and in Text view.
  const wrongTurn = wrongTurnWords(qDetail?.diagnosis)

  const total = replay?.steps.length ?? 0
  const replayKey = `${qid}:${qLoad.status}`
  const [stepState, setStepState] = useState<{ key: string; step: number }>({ key: "", step: 0 })
  const step = stepState.key === replayKey ? stepState.step : replay?.start ?? 0
  const moveTo = (next: number) => setStepState({ key: replayKey, step: Math.max(1, Math.min(total, next)) })
  // Play stops by itself at the last step; stepping by hand pauses it.
  const [playRequested, setPlaying] = useState(false)
  const playing = playRequested && step < total
  const setStep = (next: number) => { setPlaying(false); moveTo(next) }
  useEffect(() => {
    if (!playing) return
    const id = setInterval(() => {
      setStepState((prev) => {
        const at = prev.key === replayKey ? prev.step : replay?.start ?? 0
        return { key: replayKey, step: Math.min(total, at + 1) }
      })
    }, PLAY_MS)
    return () => clearInterval(id)
  }, [playing, replayKey, replay?.start, total])
  const togglePlay = () => {
    if (playing) return setPlaying(false)
    if (step >= total) moveTo(1)
    setPlaying(true)
  }

  const noPath = mapQuestion == null || (mapQuestion.path_ids.length === 0 && mapQuestion.missing_ids.length === 0)
  const shown = stepView(replay, mapQuestion, step)
  const focusSet = useMemo(() => questionFocus(mapQuestion, ghosts), [mapQuestion, ghosts])
  const runFlow = useMemo(() => flowOfRun({ graph, mapQuestion, reached: shown.reached, newest: shown.newest, expected, hidden,
    focus: wholeRun ? null : focusSet, wholeRun, questions: map.questions, repeats: qDetail?.repeats,
    // The domains rung says "can't be placed" only when the run's domains couldn't be read; the detail's ghosts join.
    placed: map.reason !== "domains_unreadable", ghosts: ghosts.map((g) => g.id) }),
    [graph, mapQuestion, shown.reached, shown.newest, expected, hidden, focusSet, wholeRun, map.questions, qDetail?.repeats, map.reason, ghosts])

  return (
    <div className="space-y-3" data-testid="g1e-pathmap">
      {notOwner && (
        <div className={cn("flex items-start gap-2 border border-info bg-info/10 p-3 text-info-foreground", RADIUS.card)} role="status" data-testid="g1e-pathmap-not-owner">
          {NOT_OWNER}
        </div>
      )}
      {map.reason === "domains_unreadable" && <p className={cn("text-secondary", TYPE.small)} data-testid="g1e-pathmap-domains-unreadable">{DOMAINS_UNREADABLE}</p>}
      <div className="flex flex-wrap items-center justify-between gap-2">
        <ViewSwitch view={view} onChange={setView} />
        <span className={cn("text-muted", TYPE.small)} data-testid="g1e-pathmap-observed"><TermText>{PATH_OBSERVED}</TermText></span>
      </div>
      <ReplayBar detail={detail} qid={qid} onQuestionChange={onQuestionChange} replay={replay} step={step} total={total}
        playing={playing} onStep={setStep} onTogglePlay={togglePlay} loading={qid != null && qLoad.status === "loading"} />
      {/* Pre-walk review 2 M5: a question read that isn't built says so, never nothing. */}
      {qid != null && qLoad.status === "not_built" && <p className="text-secondary" data-testid="g1e-step-not-built">{NOT_BUILT}</p>}
      {(qLoad.status === "error" || (qLoad.status === "ready" && !qDetail)) && (
        <Card className="p-3" role="alert" data-testid="g1e-step-load-error">
          <p className="text-primary">{STEP_LOAD_ERROR}</p>
          <Button variant="secondary" size="sm" className="mt-2" onClick={qRetry}>{TRY_AGAIN}</Button>
        </Card>
      )}
      {view === "route" ? <RouteFlowView flow={flow} onOpenQuestions={onOpenQuestions} />
        : view === "text" ? <TextView replay={replay} step={step} wrongTurn={wrongTurn} />
          : noPath ? <NoData onShowStrip={() => qid && onOpenQuestion(qid)} />
            : (
              <div className="grid items-start gap-4 lg:grid-cols-[minmax(0,1fr)_280px]">
                <div className="min-w-0 space-y-2">
                  <div className="flex flex-wrap items-center justify-end gap-2">
                    <FocusSwitch position={position} wholeRun={wholeRun} onChange={setWholeRun} />
                  </div>
                  {/* HW-3: the ladder, top down, for this question's replay or the whole run shaded (the one FlowModel). */}
                  <LadderMap model={runFlow} question={qDetail?.question ?? ""} wrongTurn={wrongTurn} testPrefix="g1e-pathmap-flow" label={MAP_LABEL} />
                  <p className={cn("text-muted", TYPE.small)} data-testid="g1e-pathmap-counts">
                    <span data-testid="g1e-pathmap-focus-note">{focusNote(position, mapQuestion?.held_out === true || (qid != null && heldOut?.has(qid) === true))}</span>
                    {" · "}{countsNote(heldOutCount, flow.total)}
                  </p>
                  <MapLegend focused={!wholeRun} />
                </div>
                <StepPanel replay={replay} step={step} graph={graph} mapQuestion={mapQuestion} detail={qDetail}
                  onOpenQuestion={() => qid && onOpenQuestion(qid)} onOpenFix={onOpenFix} onOpenFixes={onOpenFixes} />
              </div>
            )}
    </div>
  )
}

/** One question in focus, or the whole run (mock path-map-legible): the focus is the default. */
function FocusSwitch({ position, wholeRun, onChange }: { position: number | null; wholeRun: boolean; onChange: (wholeRun: boolean) => void }) {
  return (
    <div className={cn("inline-flex overflow-hidden border border-default", RADIUS.control)} role="group" aria-label={FOCUS_GROUP_LABEL} data-testid="g1e-pathmap-focus">
      {[false, true].map((whole, i) => (
        <button key={String(whole)} type="button" aria-pressed={whole === wholeRun} onClick={() => onChange(whole)}
          className={cn("px-3 py-1", TYPE.small, i > 0 && "border-l border-default", whole === wholeRun ? "bg-accent font-medium text-white" : "bg-surface text-secondary hover:text-primary")}>
          {whole ? WHOLE_RUN : focusOnly(position)}
        </button>
      ))}
    </div>
  )
}

function ReplayBar({ detail, qid, onQuestionChange, replay, step, total, playing, onStep, onTogglePlay, loading }: {
  detail: RunDetail
  qid: string | null
  onQuestionChange: (id: string) => void
  replay: Replay | null
  step: number
  total: number
  playing: boolean
  onStep: (n: number) => void
  onTogglePlay: () => void
  loading: boolean
}) {
  const disabled = total === 0
  const current = replay?.steps[step - 1] ?? null
  const onKeyDown = (e: KeyboardEvent<HTMLDivElement>) => {
    const target = e.target as HTMLElement
    if (disabled || target.tagName === "SELECT" || target.tagName === "INPUT") return
    if (e.key === "ArrowRight") { e.preventDefault(); onStep(step + 1) }
    else if (e.key === "ArrowLeft") { e.preventDefault(); onStep(step - 1) }
    else if (e.key === " " && target.tagName !== "BUTTON") { e.preventDefault(); onTogglePlay() }
  }
  return (
    <div className={cn("flex flex-wrap items-center gap-2", TYPE.small)} data-testid="g1e-replay" role="group" aria-label={REPLAY_LABEL} onKeyDown={onKeyDown}>
      <span className="text-primary" data-testid="g1e-replay-label">{REPLAY_LABEL}</span>
      <select className={cn("min-w-[18rem] max-w-full border border-default bg-surface px-2 py-1 text-primary", RADIUS.control)}
        aria-label={REPLAY_SELECT_LABEL} value={qid ?? ""} onChange={(e) => onQuestionChange(e.target.value)} data-testid="g1e-replay-question">
        {detail.questions.map((q) => <option key={q.question_id} value={q.question_id}>{q.question}</option>)}
      </select>
      <Button variant="secondary" size="sm" aria-label={STEP_BACK_LABEL} disabled={disabled || step <= 1} onClick={() => onStep(step - 1)} data-testid="g1e-replay-back">◀</Button>
      <Button variant="secondary" size="sm" aria-label={STEP_FORWARD_LABEL} disabled={disabled || step >= total} onClick={() => onStep(step + 1)} data-testid="g1e-replay-forward">▶</Button>
      <Button variant="secondary" size="sm" aria-pressed={playing} disabled={disabled} onClick={onTogglePlay} data-testid="g1e-replay-play">▶▶ {playing ? PAUSE : PLAY}</Button>
      <input type="range" min={1} max={Math.max(1, total)} step={1} value={Math.max(1, step)} disabled={disabled} aria-label={SCRUB_LABEL}
        onChange={(e) => onStep(Number(e.target.value))} className="w-24 accent-[var(--color-accent)]" data-testid="g1e-replay-scrub" />
      <span className="text-primary tabular-nums" aria-live="polite" data-testid="g1e-replay-step">
        {loading ? STEPS_LOADING : current ? stepTitle(current.index, total, current.stage)
          : replay || qid == null ? NO_OBSERVED_PATH : null}
      </span>
    </div>
  )
}

function StepPanel({ replay, step, graph, mapQuestion, detail, onOpenQuestion, onOpenFix, onOpenFixes }: Pick<PathMapTabProps, "onOpenFix" | "onOpenFixes"> & {
  replay: Replay | null
  step: number
  graph: OntologyGraph
  mapQuestion: MapQuestion | null
  detail: QuestionDetail | null
  onOpenQuestion: () => void
}) {
  const current = replay?.steps[step - 1] ?? null
  const byId = new Map(allNodes(graph).map((n) => [n.id, n]))
  const missing = missedNodes(mapQuestion, byId)
    .map((n) => (metaFlag(n.meta, "certified") ? `${nodeName(n)} (certified)` : nodeName(n)))
  const reached = (current?.nodeIds ?? []).map((id) => byId.get(id)).filter((n): n is OntologyGraphNode => n != null)
  const atDivergence = replay?.divergence != null && current?.index === replay.divergence
  const divergence = replay?.divergence == null ? NO_DIVERGENCE
    : atDivergence ? DIVERGENCE_HERE : divergenceAt(replay.divergence, replay.steps[replay.divergence - 1].stage)
  const verb = current ? STEP_VERB[current.stage] : undefined
  return (
    <Card className="space-y-2 p-4" role="region" aria-label={STEP_PANEL_LABEL} data-testid="g1e-step-panel">
      {current ? (
        <>
          {/* W78 (F-120 10.3): a top-level section of the tab, so an h2 under the page's h1 (Lighthouse heading-order). */}
          <h2 className="font-medium text-primary" data-testid="g1e-step-title">{stepTitle(current.index, replay!.steps.length, current.stage)}</h2>
          {replay!.hidden ? <p className={cn("text-secondary", TYPE.small)} data-testid="g1e-step-read">{HIDDEN}</p>
            : reached.length > 0 && verb ? (
              <p className={cn("text-primary", TYPE.small)} data-testid="g1e-step-read">
                {verb}{" "}
                {reached.map((n, i) => (
                  <span key={n.id}>
                    {i > 0 && ", "}{nodeName(n)}
                    {metaFlag(n.meta, "deprecated") && <span className="text-warning-foreground"> ⚠ {DEPRECATED}</span>}
                  </span>
                ))}
              </p>
            ) : <p className={cn("text-secondary", TYPE.small)} data-testid="g1e-step-read">{reached.length === 0 ? REACHED_NOTHING : current.words}</p>}
          {!replay!.hidden && missing.length > 0 && (atDivergence || current.stage === "found_sources") && (
            <p className={cn("text-primary", TYPE.small)} data-testid="g1e-step-expected">{expectedInstead(missing)}</p>
          )}
          <p className={cn("text-primary", TYPE.small)} data-testid="g1e-step-divergence"><TermText>{divergence}</TermText></p>
          {replay!.errored && current.index === replay!.steps.length && (
            <p className={cn("text-danger-foreground", TYPE.small)} data-testid="g1e-step-errored">{ERRORED_STOP}</p>
          )}
        </>
      ) : replay && <p className={cn("text-secondary", TYPE.small)}>{NO_OBSERVED_PATH}</p>}
      <div className={cn("flex flex-col items-start gap-1", TYPE.small)}>
        <button type="button" className="text-accent underline underline-offset-4" onClick={onOpenQuestion} data-testid="g1e-step-open-question">▸ {OPEN_QUESTION}</button>
        {detail && (onOpenFixes ? (
          <RelatedFixes detail={detail} testId="g1e-step-open-fix" onOpenFix={(id) => onOpenFixes([id])} onOpenFixes={onOpenFixes} />
        ) : !detail.redaction && detail.recommendation_ids.some((id) => id.trim()) && (
          <button type="button" className="text-accent underline underline-offset-4" onClick={onOpenFix} data-testid="g1e-step-open-fix">▸ {OPEN_FIX}</button>
        ))}
      </div>
    </Card>
  )
}

/**
 * The Text view is the replay as a plain, numbered step list a screen reader reads in order. Each item opens with
 * its stage's name, then what happened at that step; the first divergence is a sentence of its own, in words, with the
 * run's wrong turn when its diagnosis gives one. The current step is marked for assistive tech (aria-current).
 */
function TextView({ replay, step, wrongTurn }: { replay: Replay | null; step: number; wrongTurn: string | null }) {
  if (replay == null) return null // The replay bar or its error explains a missing read.
  if (replay.steps.length === 0) return <p className="text-secondary" data-testid="g1e-text-view-empty">{NO_OBSERVED_PATH}</p>
  return (
    <ol className="list-decimal space-y-3 pl-6 text-primary" aria-label={TEXT_VIEW_LABEL} data-testid="g1e-text-view">
      {replay.steps.map((s) => (
        <li key={s.index} aria-current={s.index === step ? "step" : undefined} className={cn(s.index === step && "font-semibold")}
          data-testid="g1e-text-step" data-stage={s.stage}>
          <TermText>{s.words}</TermText>
          {replay.divergence === s.index && wrongTurn && (
            <span className="mt-1 block font-medium text-danger-foreground" data-testid="g1e-text-divergence">
              {LADDER_WRONG_TURN_LEAD}{wrongTurn}.
            </span>
          )}
        </li>
      ))}
    </ol>
  )
}
