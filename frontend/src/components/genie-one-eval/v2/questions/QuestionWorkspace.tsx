/**
 * The question workspace (the X5 mock, `.harness/human/ux/mocks/question-workspace.html`; the approved design note of
 * 2026-12-03): one question of a run, full height, on a route of its own (the run's `?q=<id>&qpage=1`), with the run's
 * questions beside it. It reads only today's routes:
 * - the question and its ground truth, read-only (`GET /runs/{run_id}/questions/{question_id}`: the expected answer
 *   and facts from `ground_truth`, api 1.96, the expected sources from `sources.expected`, and the reference query);
 * - Genie One's answer on each repeat, with its sources cited, missing and extra in the shared AnswerSources, from
 *   that repeat's `sources.per_repeat` entry (api 1.96), built on the server by the one sources rule;
 * - the checks' verdicts in the glossary's words;
 * - the person's verdict: Chat's own AnswerJudging on the verdict route, `{run_id}:{question_id}:{repeat}` (api 1.92),
 *   mounted here and in Chat, never forked.
 *
 * Two seams, each one typed prop, for the lanes that own them:
 * - `groundTruth` (ground-truth.ts, mounted by RunQuestionWorkspace): the draft of this run's benchmark's
 *   newest version. Without it, or for a run it can't edit (a generated benchmark, a question set), the ground truth is
 *   read-only and says why; with it, Edit opens the draft, the editor writes one draft edit, Save writes the next
 *   version, and AnswerJudging's Fix sources and Fix facts write through the same draft.
 * - `pathMap`: the question's own path map, mounted in "This question's path".
 */
import { lazy, Suspense, useCallback, useEffect, useEffectEvent, useId, useImperativeHandle, useLayoutEffect, useMemo, useRef, useState } from "react"
import type { ComponentType, ReactNode, RefObject } from "react"
import { Button } from "@/components/ui/button"
import { samePublication } from "../results/displayed-review"
import { Skeleton } from "@/components/ui/skeleton"
import { SqlCodeBlock } from "@/components/SqlCodeBlock"
import { getGenieOneEvalRunQuestion, listGenieOneEvalRunVerdicts } from "@/lib/api"
import { deepLinksState, diagnosisLabel, isUpstream, namesASource, plainErrorWords, reasonText } from "@/lib/genie-one-eval"
import { RepeatGenieOneLinks } from "../../QuestionTable"
import {
  ANSWER_STATE_DISPLAY, GROUND_TRUTH_LABELS, PERSONA_EXPECT_WORDS, YOUR_VERDICTS_UNREAD_TEXT, answerStateOf,
  decidingScore, finalAnswerOf, yourVerdicts,
} from "@/lib/genie-one-eval-questions"
import type { AnswerState, YourVerdict } from "@/lib/genie-one-eval-questions"
import { ANSWERED_AS_WORDS, answeredAsOf, roleLabel } from "@/lib/genie-one-eval-v2"
import { cn } from "@/lib/utils"
import type {
  CheckOutcomeValue, DraftPersonaExpectation, DraftQuestion, DraftSource, ObservationView, QuestionDetail, QuestionResult, QuestionSources, RunPersona, SourceItem,
} from "@/types"
import { blockedByOf, blockedText, listFilterCounts, matchesListFilter, type ListFilterId } from "../new-scope/access-view"
import { AnswerSources } from "./AnswerSources"
import { AnswerBasis, AnswerPair, AttemptSummary, OnDemand, RelatedFixes, RepeatPicker, type FixNavigation } from "./AnswerEvidence"
import { AnswerJudging } from "../../chat/AnswerJudging"
import { apiLiveAsk, runAnswerRef, type LiveAskClient } from "../../chat/live-ask"
import type { DraftActions } from "../../chat/useDraft"
import { UpstreamError } from "../../UpstreamError"
import { Markdown } from "../Markdown"
import { built, useLoad, type Load } from "../results/useLoad"
import { Card, StatusPill } from "../shell/visual"
import { TermText } from "../shell/Term"
import { RADIUS, TYPE } from "../shell/visual-tokens"
import { ANSWER_STATUS_WORDS, repeatSourcesOf, sourceCheckUnavailable, sourceWords, sourcesOutcomeWords } from "./source-words"
import { correctionContext, correctionEffectText, type CalculationPicker, type CorrectionContext, type CorrectionEvidence, type GroundTruthEditing, type GroundTruthPatch } from "./ground-truth"
import { answerReason, calculationMatched, confirmedMissingExpectation, resultLabel, sourceReviewLabel, whatsWrongLines } from "./whats-wrong"
import { EXPECTED_ANSWER_MAX_CHARS, capFacts, type BoundRefusal } from "@/lib/genie-one-eval-bounds"
import { CitationLabel } from "../../CitationLabel"
import { CheckStatus, ConversationTurns, QuestionCheckLists } from "./CheckEvidence"
import { normalizeAsker } from "./reviewer-note"
import { SavedGrade } from "./SavedGrade"
import { personaVerdictWords } from "./persona-verdict-words"

/** Lane M's mount point: the per-question path map gets the run, the question and the detail already read here. */
export interface QuestionPathMapProps {
  runId: string
  questionId: string
  detail: QuestionDetail
  onForbidden: () => void
}
export type QuestionPathMap = ComponentType<QuestionPathMapProps>

/**
 * The ground-truth seam (wired by in ground-truth.ts): the run's benchmark's draft. The workspace never
 * calls a route for it: Edit calls `edit`, the editor calls `write` and the draft's `save`, and AnswerJudging gets `draft`.
 */
export type { GroundTruthEditing }

/** No draft: AnswerJudging's corrections stay off (it turns them off for a question the draft doesn't hold). */
const NO_EDITS: DraftActions = {
  draft: null, problem: null, busy: false, saved: null, confirmed: new Set<string>(), canSave: false,
  confirmFact: async () => false, correct: async () => false, save: async () => false, run: async () => false,
}

type RunVerdicts = Awaited<ReturnType<typeof listGenieOneEvalRunVerdicts>>
type Review = "right" | "wrong"

export interface AnswerFocus {
  focusQuestionId: string
  focusRepeat: number
  focusTurn: number | null
  asker: string
}

/** UI state only. The question and its evidence are always read afresh. */
export interface QuestionReading {
  questionId: string
  asker: string | null
  showList: boolean
  filter: ListFilter
  listTop: number
  scrollY: number
  repeat?: number
  sources: boolean
  groundTruth: boolean
}

export interface QuestionWorkspaceProps extends FixNavigation {
  runId: string
  questionId: string
  /** Screens starts the read while this chunk loads. Standalone readers own their retry. */
  questionLoad?: [Load<QuestionDetail>, () => void]
  /** The run's questions, in the order Previous and Next step through. */
  questions: readonly QuestionResult[]
  /** The run stopped before every question was asked. */
  stopped: boolean
  evalIdentity: string | null
  onOpenQuestion: (questionId: string) => void
  onBack: () => void
  /** The Back button's words; "Back to the run" by default (Chat passes its own). */
  backLabel?: string
  /** Undefined: standalone reader. Null: the host is still loading, or reports a failure below. */
  runVerdicts?: RunVerdicts | null
  recordedVerdicts?: Readonly<Record<string, Review>>
  verdictsUnread?: boolean
  onRetryVerdicts?: () => void
  onVerdictRecorded?: (ref: string, verdict: Review) => void
  onForbidden: () => void
  /** The verdict route; Chat's client by default. */
  client?: Pick<LiveAskClient, "verdict" | "current">
  groundTruth?: GroundTruthEditing | null
  pathMap?: QuestionPathMap | null
  /** The group the run asked as; each repeat's Open in Genie One carries it (NIGHT-1 item 7). */
  askingGroupId?: string | null
  /** L2b (step 3): the run's asking group's name and its personas' role groups: the Blocked label names the group. */
  askingGroupName?: string | null
  runPersonas?: readonly RunPersona[]
  /** Task 4: optional failing turn (1-based) to focus when opened from ReviewQueue. */
  initialTurn?: number | null
  /** Task 4: optional attempt (1-based) to preselect when opened from ReviewQueue. */
  initialRepeat?: number | null
  /** Section 8: optional section focus ("answer" | "sources" | "ground_truth") when opened from ReviewQueue. */
  initialSection?: "answer" | "sources" | "ground_truth" | null
  /** Task 6A.5: quiet contextual review assistant trigger for this answer (optional). */
  advisorPublication?: QuestionDetail["publication"]
  /** The returning composer owns focus while the underlying question reloads. */
  advisorOpen?: boolean
  advisorOpener?: { focus: AnswerFocus; ref: RefObject<HTMLButtonElement | null> }
  readView?: RefObject<(() => QuestionReading) | null>
  resumeView?: QuestionReading
  /** A reauthorized Advisor link must not fall back to another person's or attempt's answer. */
  linkedAsker?: string
  onAskAboutQuestion?: (focus: AnswerFocus, trigger: HTMLElement) => void
}

/** The Back button's words in Screens. */
const BACK_TO_THE_RUN = "Back to the run"

/** L2b (step 5): Blocked is its own filter, counted apart from Not evaluable (a blocked question is not in it). */
type ListFilter = ListFilterId
const FILTERS: readonly { id: ListFilter; word: string }[] = [
  { id: "all", word: "All" }, { id: "wrong", word: "Wrong" }, { id: "right", word: "Right" }, { id: "not_evaluable", word: "Not evaluable" },
  { id: "blocked", word: "Blocked" },
]

/** the question's checks taken together, in words, beside the checks rather than the answer. */
const CHECKS_TOGETHER: Readonly<Record<CheckOutcomeValue, string>> = {
  pass: "Every check passed",
  fail: "At least one check failed",
  not_evaluable: "No check could decide this question",
  uncalibrated: "No check could decide this question",  // JUDGE-1: never returned (api 1.195)
}

export function QuestionWorkspace(props: QuestionWorkspaceProps) {
  const { runId, questionId, questions, stopped, onOpenQuestion, onBack, onForbidden, backLabel = BACK_TO_THE_RUN } = props
  const resume = props.resumeView?.questionId === questionId ? props.resumeView : undefined
  const [showList, setShowList] = useState(resume?.showList ?? true)
  const [filter, setFilter] = useState<ListFilter>(resume?.filter ?? "all")
  const list = useRef<HTMLOListElement>(null)
  const selectedRepeat = useRef<number>(undefined)
  const ownLoad = useLoad(props.questionLoad ? null : `${runId}/${questionId}`, () => getGenieOneEvalRunQuestion(runId, questionId), onForbidden)
  const [load, retry] = props.questionLoad ?? ownLoad
  const heading = useRef<HTMLHeadingElement>(null)
  const readingAsker = load.status === "ready" && load.data.persona !== undefined ? normalizeAsker(load.data.persona) : null
  useImperativeHandle(props.readView, () => () => {
    const page = heading.current?.closest("section")
    return {
      questionId, asker: readingAsker, filter, showList, listTop: list.current?.scrollTop ?? 0, scrollY: window.scrollY,
      repeat: selectedRepeat.current,
      sources: !!page?.querySelector("[data-repeat]:not([hidden]) details[data-review-sources][open]"),
      groundTruth: !!page?.querySelector("details[data-review-ground-truth][open]"),
    }
  }, [filter, questionId, readingAsker, showList])
  useLayoutEffect(() => {
    if (list.current && resume) list.current.scrollTop = resume.listTop
    if (resume && load.status === "ready") window.scrollTo?.(0, resume.scrollY)
  }, [resume, load.status])
  const at = questions.findIndex((q) => q.question_id === questionId)
  const prev = at > 0 ? questions[at - 1] : null
  const next = at >= 0 && at < questions.length - 1 ? questions[at + 1] : null
  const focusQuestion = useEffectEvent(() => {
    if (props.advisorOpen) return
    const target = heading.current?.closest("section")?.querySelector<HTMLElement>("[data-review-target]")
    if (target) {
      target.tabIndex = -1
      target.focus({ preventScroll: true })
      target.scrollIntoView?.({ block: "nearest" })
    } else heading.current?.focus()
  })
  useEffect(() => { focusQuestion() }, [questionId, load.status])
  // The caller's verdicts on every answer of the run, one read for the whole list; a verdict recorded
  // here lays over what was read, by its ref.
  const { runVerdicts, recordedVerdicts, onVerdictRecorded } = props
  const standalone = runVerdicts === undefined
  const [loadReviews, retryReviews] = useLoad(standalone ? runId : null, () => built(listGenieOneEvalRunVerdicts(runId)), onForbidden)
  const bulk = standalone ? loadReviews.status === "ready" ? loadReviews.data : null : runVerdicts
  const unread = (bulk != null && bulk.run_id !== runId) || (standalone
    ? loadReviews.status === "error" || loadReviews.status === "not_built" : props.verdictsUnread === true)
  const retryVerdicts = standalone ? retryReviews : props.onRetryVerdicts
  const reviews = !unread && bulk?.run_id === runId ? bulk.verdicts : null
  const [recorded, setRecorded] = useState<{ runId: string; byRef: Record<string, Review> }>({ runId, byRef: {} })
  const overlay = recordedVerdicts ?? (recorded.runId === runId ? recorded.byRef : NO_VERDICTS)
  const yours = useMemo(() => reviews || Object.keys(overlay).length
    ? yourVerdicts(runId, reviews ?? [], overlay) : null, [runId, reviews, overlay])
  const byRef = useMemo(() => {
    const seeds = new Map(reviews?.map((v) => [v.ref, v.verdict]))
    for (const [ref, verdict] of Object.entries(overlay)) seeds.set(ref, verdict)
    return seeds
  }, [reviews, overlay])
  const onReviewConfirmed = useCallback((ref: string, verdict: Review) => {
    if (!recordedVerdicts) setRecorded((r) => ({ runId, byRef: { ...(r.runId === runId ? r.byRef : {}), [ref]: verdict } }))
    onVerdictRecorded?.(ref, verdict)
  }, [runId, recordedVerdicts, onVerdictRecorded])

  return (
    <div className={cn("g1e-review-question grid min-h-[calc(100vh-12rem)] grid-cols-1 items-start gap-4", showList && "lg:grid-cols-[15rem_minmax(0,1fr)]")} data-testid="g1e-workspace"
      data-state={load.status}>
      {/* Lane Q9: the question comes first in keyboard and reading order; the list sits beside it, on the left. */}
      <section className={cn("min-w-0 space-y-3", showList && "lg:col-start-2 lg:row-start-1")} aria-labelledby="g1e-ws-title">
        <div className="flex flex-wrap items-center gap-2">
          <Button size="sm" variant="ghost" className="max-sm:px-1" onClick={onBack} data-testid="g1e-ws-back">{backLabel}</Button>
          <Button size="sm" variant="ghost" className="hidden lg:inline-flex" aria-expanded={showList} aria-controls="g1e-ws-queue"
            onClick={() => setShowList(!showList)}>{showList ? "Hide list" : "Show list"}</Button>
          <span className={cn("flex-1 whitespace-nowrap text-muted max-[370px]:order-first max-[370px]:basis-full", TYPE.small)} data-testid="g1e-ws-position">
            {at >= 0 ? `Question ${at + 1} of ${questions.length}` : "Question"}
          </span>
          <Button size="sm" variant="outline" className="ml-auto max-sm:px-1.5" disabled={prev == null} onClick={() => prev && onOpenQuestion(prev.question_id)}
            data-testid="g1e-ws-prev">‹ Previous</Button>
          <Button size="sm" variant="outline" className="max-sm:px-1.5" disabled={next == null} onClick={() => next && onOpenQuestion(next.question_id)}
            data-testid="g1e-ws-next">Next ›</Button>
        </div>
        {/* Lane M24d (the pre-walk review's 2.9): a failed read of your verdicts says so, never silently judges-only. */}
        {unread && (
          <p className={cn("flex flex-wrap items-center gap-2 text-secondary", TYPE.small)} role="status" data-testid="g1e-ws-verdicts-unread">
            {YOUR_VERDICTS_UNREAD_TEXT}
            {retryVerdicts && (
              <Button size="sm" variant="ghost" onClick={retryVerdicts} data-testid="g1e-ws-verdicts-retry">Try again</Button>
            )}
          </p>
        )}
        {load.status === "loading" && <p role="status">Opening question…</p>}
        {load.status === "loading" && (
          <Card className="space-y-3" data-testid="g1e-ws-loading" aria-busy="true">
            <Skeleton className="h-5 w-2/3" />
            <Skeleton className="h-24 w-full" />
          </Card>
        )}
        {load.status === "not_built" && <p className="text-secondary" data-testid="g1e-ws-not-built">Question details aren't in this version yet.</p>}
        {load.status === "error" && (isUpstream(load.error) ? (
          <UpstreamError detail={plainErrorWords(load.error, "")} onRetry={retry} testId="g1e-ws-upstream" />
        ) : (
          <Card role="alert" data-testid="g1e-ws-error">
            <p className="font-medium text-primary">The answers for this question couldn't be loaded. Nothing was changed.</p>
            <p className={cn("mt-1 text-muted", TYPE.small)}>{plainErrorWords(load.error, "")}</p>
            <Button variant="secondary" size="sm" className="mt-3" onClick={retry}>Try again</Button>
          </Card>
        ))}
        {load.status === "ready"
          ? <Loaded key={`${runId}:${questionId}`} {...props} resumeView={resume} selectedRepeat={selectedRepeat}
              detail={load.data} result={at >= 0 ? questions[at] : null} headingRef={heading} onReviewConfirmed={onReviewConfirmed}
              seeds={byRef} readBack={reviews != null || unread}
              mine={yours?.get(questionId) ?? null} />
          : <h1 ref={heading} tabIndex={-1} id="g1e-ws-title" className="sr-only">Question</h1>}
      </section>
      <div id="g1e-ws-queue" className={cn("min-w-0 lg:col-start-1 lg:row-start-1", !showList && "lg:hidden")}>
        <QuestionList list={list} filter={filter} setFilter={setFilter} questions={questions} current={questionId} stopped={stopped} onOpen={onOpenQuestion}
          yours={yours} reviewsLoaded={reviews != null} />
      </div>
    </div>
  )
}

const NO_VERDICTS: Readonly<Record<string, "right" | "wrong">> = {}

/** NIGHT-1 no verdict of yours shows nothing; one given reads Your verdict: Right or Wrong. */
const YOUR_VERDICT_WORDS: Readonly<Record<YourVerdict, string | null>> = {
  right: "Your verdict: Right", wrong: "Your verdict: Wrong", varied: "Your verdicts differ by repeat", none: null,
}

function QuestionList({ list, filter, setFilter, questions, current, stopped, onOpen, yours, reviewsLoaded }: {
  list: RefObject<HTMLOListElement | null>
  filter: ListFilter
  setFilter: (filter: ListFilter) => void
  questions: readonly QuestionResult[]
  current: string
  stopped: boolean
  onOpen: (questionId: string) => void
  /** Newly confirmed reviews may be known before the rest of the run. */
  yours: ReadonlyMap<string, YourVerdict> | null
  reviewsLoaded: boolean
}) {
  // Your verdict, where you gave one, is the answer's outcome; the judges' stands beside it.
  const every = useMemo(() => questions.map((q, i) => {
    const judged = answerStateOf(q, stopped)
    const final = finalAnswerOf(judged, yours?.get(q.question_id))
    return { q, i, judged, state: final.state, by: final.by }
  }), [questions, stopped, yours])
  // L2b (step 5): each filter's count; Blocked is counted apart from Not evaluable.
  const counts = useMemo(() => listFilterCounts(every.map(({ q, state }) => ({ state, access_blocked: q.access_blocked }))), [every])
  const shown = useMemo(() => every.filter(({ q, state }) => matchesListFilter(filter, state, q.access_blocked)), [every, filter])
  return (
    <nav className={cn("border border-default bg-surface lg:sticky lg:top-4", RADIUS.card)} aria-label="The run's questions"
      data-testid="g1e-ws-list">
      <div className="border-b border-default px-3 py-2">
        <h2 className={TYPE.h4}>Questions · {questions.length}</h2>
        <div className="mt-2 flex flex-wrap gap-1" role="group" aria-label="Show">
          {FILTERS.map((f) => (
            <button key={f.id} type="button" aria-pressed={filter === f.id} onClick={() => setFilter(f.id)}
              className={cn("border border-default px-2 py-0.5", RADIUS.round, TYPE.small, filter === f.id ? "bg-elevated font-medium text-primary" : "text-muted")}
              data-testid="g1e-ws-filter" data-filter={f.id} data-count={counts[f.id]}>{f.word} {counts[f.id]}</button>
          ))}
        </div>
      </div>
      <ol ref={list} className="max-h-[70vh] overflow-y-auto">
        {shown.map(({ q, i, judged, state, by }) => {
          const display = ANSWER_STATE_DISPLAY[state]
          const here = q.question_id === current
          // A question with no traced answer has no entry: nothing can be judged on it yet.
          const mine = yours?.get(q.question_id) ?? (reviewsLoaded ? "none" : undefined)
          return (
            <li key={q.question_id}>
              <button type="button" onClick={() => onOpen(q.question_id)} aria-current={here ? "true" : undefined}
                className={cn("block w-full border-b border-default px-3 py-2 text-left hover:bg-elevated", here && "bg-accent/10")}
                data-testid="g1e-ws-list-row" data-question-id={q.question_id} data-your-verdict={mine}
                data-answer={state} data-decided-by={by}>
                <span className={cn("block text-muted", TYPE.small)}>Question {i + 1}</span>
                <span className="block break-words text-primary">{q.question}</span>
                <span className="mt-1 flex flex-wrap items-center gap-2">
                  <StatusPill tone={display.tone} icon={display.icon} word={by === "you" ? display.word : resultLabel(q, display.word)} />
                  {mine && YOUR_VERDICT_WORDS[mine] && (
                    <span className={cn("text-muted", TYPE.small)} data-testid="g1e-ws-list-verdict">{YOUR_VERDICT_WORDS[mine]}</span>
                  )}
                  {by === "you" && (
                    <span className={cn("text-muted", TYPE.small)} data-testid="g1e-ws-judges">
                      Judges: {resultLabel(q, ANSWER_STATE_DISPLAY[judged].word)}
                    </span>
                  )}
                  <SavedGrade result={q} testId="g1e-ws" />
                </span>
              </button>
            </li>
          )
        })}
      </ol>
      {shown.length < questions.length && (
        <p className={cn("px-3 py-2 text-muted", TYPE.small)}>Showing {shown.length} of {questions.length}.</p>
      )}
    </nav>
  )
}

interface ReviewSeeds {
  seeds: ReadonlyMap<string, Review | null>
  readBack: boolean
  onReviewConfirmed: (ref: string, verdict: Review) => void
}

function Loaded({ runId, questionId, advisorPublication, advisorOpener, linkedAsker, onAskAboutQuestion, detail, result, evalIdentity, stopped, client = apiLiveAsk, groundTruth = null, pathMap: PathMap = null,
  onOpenFix, onOpenFixes, onForbidden, headingRef, onReviewConfirmed, mine, askingGroupId = null, askingGroupName = null, runPersonas,
  initialTurn = null, initialRepeat = null, initialSection = null, selectedRepeat, resumeView,
  seeds, readBack }: QuestionWorkspaceProps & ReviewSeeds & {
  selectedRepeat: RefObject<number | undefined>
  detail: QuestionDetail
  result: QuestionResult | null
  headingRef: RefObject<HTMLHeadingElement | null>
  /** Your verdict on this question, from the run's one verdicts read; null until read. */
  mine: YourVerdict | null
}) {
  const judged: AnswerState = answerStateOf(detail, stopped)
  const { state, by } = finalAnswerOf(judged, mine)  // Yours is final where you gave one
  const display = ANSWER_STATE_DISPLAY[state]
  const answeredAs = ANSWERED_AS_WORDS[answeredAsOf(evalIdentity)]
  const personas = result?.personas ?? []
  const redacted = detail.redaction != null
  const [repeat, setRepeat] = useState(() => resumeView?.repeat ?? (
    initialRepeat != null && (detail.turns || detail.repeats.some((r) => r.repeat === initialRepeat))
      ? initialRepeat
      : (detail.turns ? null : detail.repeats[0]?.repeat ?? null)
  ))
  useImperativeHandle(selectedRepeat, () => repeat ?? undefined, [repeat])
  const selected = detail.repeats.find((r) => r.repeat === repeat)
  const canReview = !redacted && !detail.turns && selected?.status === "completed"
  const blockedBy = blockedByOf(askingGroupName, runPersonas, detail.persona)
  const asker = normalizeAsker(detail.persona)
  const roles = runPersonas?.filter(p => `persona:${p.persona_id}` === asker) ?? []
  const role = roles.length === 1 ? roles[0] : null
  const confirmed = asker === "base" || (role?.status === "ok" && role.role_group && !role.access_reason && !role.cant_tell?.length)
  const group = asker === "base" ? askingGroupName : role?.role_group
  const available = detail.persona !== undefined && confirmed && result && !redacted && !detail.access_blocked
    && detail.run_id === runId && detail.question_id === questionId && detail.held_out === false
    && samePublication(advisorPublication, detail.publication) && detail.review_findings?.every(r => r.asker_ref === asker)
  function exactAttempt(attempt: number | null, turn: number | null) {
    if (turn == null && attempt == null) return true // Whole question, not an individual answer.
    if (detail.turns) {
      const turns = detail.turns.filter(t => t.turn === turn)
      if (turns.length !== 1) return false
      if (attempt == null) return true
      const matches = turns[0].repeats.filter(r => r.repeat === attempt)
      return matches.length === 1 && matches[0].status === "completed" && !matches[0].error
    }
    const matches = detail.repeats.filter(r => r.repeat === attempt)
    const obs = matches[0]
    return turn == null && matches.length === 1 && obs.observed && obs.status === "completed" && !obs.error
      && obs.turn == null && (obs.persona == null || normalizeAsker(obs.persona) === asker)
      && (obs.run_as == null || obs.run_as === group)
  }
  if (linkedAsker != null || resumeView) {
    if (!available || (linkedAsker != null && (linkedAsker !== asker || !exactAttempt(initialRepeat, initialTurn)))
      || (resumeView && resumeView.asker !== asker)
      || (resumeView?.repeat != null && !exactAttempt(resumeView.repeat, initialTurn))) {
      return <h1 ref={headingRef} tabIndex={-1} id="g1e-ws-title" data-testid="g1e-ws-link-unavailable">
        This answer is no longer available. Go back to check the current review.
      </h1>
    }
  }
  const opener = advisorOpener?.focus
  const explain = onAskAboutQuestion && available
    ? (attempt: number, turn: number | null) => exactAttempt(attempt, turn) && (
        <Button size="sm" variant="ghost" data-testid="g1e-ws-explain-answer"
          ref={opener?.focusQuestionId === questionId && opener.asker === asker && opener.focusRepeat === attempt
            && opener.focusTurn === turn ? advisorOpener?.ref : undefined}
          onClick={e => onAskAboutQuestion({ focusQuestionId: questionId, focusRepeat: attempt, focusTurn: turn, asker }, e.currentTarget)}>
          Explain this answer
        </Button>
      ) : undefined
  return (
    <>
      <header className="space-y-1">
        <p className={cn("text-muted", TYPE.small)} data-testid="g1e-ws-meta">
          {[detail.kind === "must_never_break" ? "Must never break" : "Target",
            answeredAs,
            personas.length > 0 ? `and ${personas.length === 1 ? "1 persona" : `${personas.length} personas`}` : null].filter(Boolean).join(" · ")}
          {/* G7: from the run's stored item; a backend from before held_out says nothing rather than "no". */}
          {detail.held_out != null && (
            <span data-testid="g1e-ws-held-out" data-held-out={String(detail.held_out)}>
              {" · "}<TermText>{detail.held_out ? "Held out: yes" : "Held out: no"}</TermText>
            </span>
          )}
        </p>
        <h1 ref={headingRef} tabIndex={-1} id="g1e-ws-title" className={cn(TYPE.h2, "outline-none")} data-testid="g1e-ws-title">
          {detail.question}
        </h1>
        {/* Pre-walk review 2 M10: one vocabulary here, the answer's; the checks' combined outcome sits with the checks. */}
        <p className="flex flex-wrap items-center gap-2">
          <span className="text-secondary">{by === "you" ? "Your review" : "This run"}</span>
          <StatusPill tone={display.tone} icon={display.icon}
            word={<TermText>{by === "you" ? display.word : resultLabel(detail, display.word)}</TermText>} data-answer={state}
            data-decided-by={by} data-testid="g1e-ws-answer" />
          {by === "you" && (
            <span className="font-medium text-primary" data-testid="g1e-ws-answer-judges">
              This run: {resultLabel(detail, ANSWER_STATE_DISPLAY[judged].word)}
            </span>
          )}
          {mine === "varied" && <span className="text-secondary">{YOUR_VERDICT_WORDS.varied}</span>}
          {!redacted && (by === "you" || !calculationMatched(detail)) && <span className="text-secondary"><AnswerBasis detail={detail} /></span>}
          <SavedGrade result={result ?? detail} testId="g1e-ws" onConfirm={!canReview ? undefined : () => {
            const verdict = headingRef.current?.closest("[aria-labelledby='g1e-ws-title']")?.querySelector<HTMLElement>(
              "[data-testid='g1e-ws-repeat']:not([hidden]) [data-testid='g1e-live-right']")
            verdict?.scrollIntoView?.({ block: "center" })
            verdict?.focus()
          }} />
        </p>
        {!redacted && <VerdictReasons detail={detail} />}
        {detail.access_blocked ? (
          <p className="text-secondary" data-testid="g1e-ws-blocked">{blockedText(blockedBy, detail.access_blocked)}.</p>
        ) : judged === "not_evaluable" && !redacted && (
          <p className="text-secondary" data-testid="g1e-ws-not-evaluable-reason">
            {reasonText(answerReason(detail)) ?? "There's no answer score for this question."}
          </p>
        )}
      </header>

      {redacted ? <p role="status">This question's answers and evidence are hidden from you.</p> : (
        <div className="space-y-3" data-testid="g1e-ws-sections">
          <Answers runId={runId} detail={detail} client={client} seeds={seeds} readBack={readBack} reviewed={by === "you" || mine === "varied"}
            explain={explain} boundRepeat={initialRepeat} linked={linkedAsker != null && !resumeView} resume={resumeView}
            repeat={repeat} onSelect={setRepeat} initialTurn={initialTurn} initialSection={initialSection} onOpenFix={onOpenFix} onOpenFixes={onOpenFixes}
            draft={groundTruth?.state === "ready" ? groundTruth.draft : NO_EDITS}
            onReviewConfirmed={onReviewConfirmed} askingGroupId={askingGroupId} />
          <PersonaResults personas={personas} runPersonas={runPersonas} />
          <GroundTruth runId={runId} detail={detail} groundTruth={groundTruth} personaIds={personas.map((p) => p.persona)}
            linked={linkedAsker != null && !resumeView && initialTurn == null} resume={resumeView}
            initialSection={initialTurn == null ? initialSection : null} />
          <div data-testid="g1e-ws-path">
            {PathMap ? <OnDemand title="This question's path" testId="g1e-ws-show-path">
              <Suspense fallback={<Skeleton className="h-40" />}>
                <PathMap runId={runId} questionId={detail.question_id} detail={detail} onForbidden={onForbidden} />
              </Suspense>
            </OnDemand> : <p className="text-secondary" data-testid="g1e-ws-path-pending">This question's map isn't in this version yet.</p>}
          </div>
        </div>
      )}
    </>
  )
}

function Section({ title, note, testId, children, className, action }: {
  title: string; note?: ReactNode; testId: string; children: ReactNode; className?: string
  /** CV1 (G): the section's one control, at the header's right (the Ground truth's edit). */
  action?: ReactNode
}) {
  return (
    <Card className={cn("min-w-0 space-y-3", className)} data-testid={testId}>
      <div className={cn(action && "flex flex-wrap items-start justify-between gap-2")}>
        <div className="min-w-0">
          <h2 className={TYPE.h3}>{title}</h2>
          {note && <p className={cn("mt-0.5 text-muted", TYPE.small)}>{note}</p>}
        </div>
        {action}
      </div>
      {children}
    </Card>
  )
}

function Field({ label, children }: { label: string; children: ReactNode }) {
  return (
    <div>
      <h3 className={TYPE.label}>{label}</h3>
      <div className="mt-1 text-primary">{children}</div>
    </div>
  )
}

/** Read-only, as this run asked it: the expected answer and facts (ground_truth), sources and reference query. */
function GroundTruth({ runId, detail, groundTruth, personaIds, initialSection = null, linked, resume }: {
  linked: boolean
  resume?: QuestionReading
  runId: string
  detail: QuestionDetail
  groundTruth: GroundTruthEditing | null
  /** The personas this run asked as, each offered its own expectations in the editor. */
  personaIds: readonly string[]
  initialSection?: "answer" | "sources" | "ground_truth" | null
}) {
  const gtRef = useRef<HTMLDivElement>(null)
  useEffect(() => {
    if (!resume && initialSection === "ground_truth") {
      gtRef.current?.scrollIntoView?.({ block: "nearest" })
    }
  }, [initialSection, detail.question_id, resume])
  const expected = detail.sources?.expected ?? null
  const truth = detail.ground_truth ?? null
  const ready = groundTruth?.state === "ready" ? groundTruth : null
  const turns = detail.turns ?? []
  const missingGroundTruth = confirmedMissingExpectation(detail)
  const unknownGroundTruth = !missingGroundTruth && !detail.reference && !truth?.expected_answer && !truth?.expected_facts?.length
  // CV1 (G): the one control, in the header; a conversation's turns are picked inside the one editor.
  const edit = (
    <Button size="sm" variant="outline" disabled={ready == null || ready.opening} onClick={() => ready?.edit(detail.question_id)}
      data-testid="g1e-ws-edit-ground-truth">Edit the ground truth</Button>
  )
  return (
    <div ref={gtRef} data-review-target={linked && initialSection === "ground_truth" ? "ground_truth" : undefined}
      className="data-[review-target]:ring-2 data-[review-target]:ring-accent">
    <Section title="Ground truth" testId="g1e-ws-ground-truth" action={edit}
      note={ready ? `Shown as this run asked it: version ${ready.runVersion} of ${ready.benchmark.name}. Edits save as the benchmark's next version; this run keeps version ${ready.runVersion} and its scores.`
        : "Shown as this run asked it."}>
      {groundTruth?.state === "resolving" && <EditingResolving />}
      {groundTruth?.state === "off" && <EditingOff reason={groundTruth.reason} />}
      {missingGroundTruth && ready && ready.editing !== detail.question_id && (
        <div className={cn("flex flex-wrap items-center justify-between gap-2 border border-default bg-surface-subtle px-3 py-2", RADIUS.control)} data-testid="g1e-ws-missing-gt-cta">
          <p className={cn("text-secondary", TYPE.small)}>
            No expected answer or facts were saved for this question in version {ready.runVersion}.
          </p>
          <Button size="sm" variant="outline" disabled={ready.opening} onClick={() => ready.edit(detail.question_id)}
            data-testid="g1e-ws-add-ground-truth">
            Add ground truth
          </Button>
        </div>
      )}
      {ready && ready.editing === detail.question_id && (
        <GroundTruthEditor questionId={detail.question_id} editing={ready} evidence={detail.run_id === runId ? detail : undefined} personaIds={personaIds} />
      )}
      <details data-review-ground-truth="" open={resume?.groundTruth ?? (initialSection === "ground_truth" || undefined)}>
      <summary className="cursor-pointer text-secondary">View saved facts and sources</summary>
      {turns.length > 0 ? (
        // CV1 (B): a conversation's ground truth is each turn's own, as the run asked it (the item's own is empty).
        <ol className="space-y-3" data-testid="g1e-ws-gt-turns">
          {turns.map((t) => (
            <li key={t.turn} className="space-y-2 border-l-2 border-default pl-3" data-testid="g1e-ws-gt-turn" data-turn={t.turn}>
              <Field label={`Turn ${t.turn}`}>{t.question}</Field>
              <Field label={GROUND_TRUTH_LABELS.answer}>
                {t.ground_truth?.expected_answer
                  ? <ExpectedAnswerText text={t.ground_truth.expected_answer} turn={t.turn} />
                  : <span className="text-secondary">None.</span>}
              </Field>
              <Field label={GROUND_TRUTH_LABELS.facts}>
                {(t.ground_truth?.expected_facts ?? []).length === 0
                  ? <span className="text-secondary">None. Chat's Right saves the answer and sources, not facts.</span>
                  : <ul className="list-disc space-y-0.5 pl-5">{t.ground_truth!.expected_facts.map((f, i) => <li key={i} data-testid="g1e-ws-expected-fact">{f}</li>)}</ul>}
              </Field>
              <Field label={GROUND_TRUTH_LABELS.sources}>
                {t.expected_sources.length === 0 ? <span className="text-secondary">No expected sources.</span> : (
                  <ul className="space-y-0.5">
                    {t.expected_sources.map((s) => <li key={`${s.kind}:${s.ref}`} data-testid="g1e-ws-expected-source" data-turn={t.turn} data-ref={s.ref}>{sourceWords({ kind: s.kind, ref: s.ref, label: null, name: s.name ?? null })}</li>)}
                  </ul>
                )}
              </Field>
            </li>
          ))}
        </ol>
      ) : unknownGroundTruth || truth == null ? (
        <p className="text-secondary" data-testid="g1e-ws-ground-truth-unrecorded">
          {missingGroundTruth ? "No expected answer or facts were saved for this question."
            : detail.reference ? "The reference query is the ground truth." : "Ground truth unavailable for this question."}
        </p>
      ) : (
        <>
          {!detail.repeats.length && truth.expected_answer && <Field label={GROUND_TRUTH_LABELS.answer}>
            <ExpectedAnswerText text={truth.expected_answer} />
          </Field>}
          <Field label={GROUND_TRUTH_LABELS.facts}>
            {truth.expected_facts.length === 0 ? <span className="text-secondary">None.</span> : (
              <ul className="list-disc space-y-0.5 pl-5">
                {truth.expected_facts.map((f, i) => <li key={i} data-testid="g1e-ws-expected-fact">{f}</li>)}
              </ul>
            )}
          </Field>
        </>
      )}
      {turns.length === 0 && (
        <Field label={GROUND_TRUTH_LABELS.sources}>
          {expected == null ? <span className="text-secondary">None recorded for this run.</span>
            : expected.length === 0 ? <span className="text-secondary">No expected sources.</span> : (
              <ul className="space-y-0.5">
                {expected.map((s) => <li key={`${s.kind}:${s.ref}`} data-testid="g1e-ws-expected-source" data-ref={s.ref}>{sourceWords(s)}</li>)}
              </ul>
            )}
        </Field>
      )}
      </details>
    </Section>
    </div>
  )
}

/** The expected answer where the question opens, rendered as Genie One's answer is, never its Markdown source;
 * under its field's h3, so its own headings start at h4. */
function ExpectedAnswerText({ text, turn }: { text: string; turn?: number }) {
  return (
    <div data-testid="g1e-ws-expected-answer" data-turn={turn}>
      <Markdown text={text} headingLevel={3} />
    </div>
  )
}

const OFF_WORDS: Readonly<Record<"generated" | "not_a_benchmark" | "unreadable", string>> = {
  // a generated benchmark is edited now (by its scope's owners); these words stay true.
  generated: "This run's benchmark is generated, so only an owner of its scope can edit its ground truth.",
  not_a_benchmark: "This run asked a question set, not a benchmark, so its ground truth is read-only here.",
  unreadable: "This run's benchmark couldn't be read, so editing is off for now. Open the question again to retry.",
}

function EditingOff({ reason }: { reason: keyof typeof OFF_WORDS }) {
  return <p className={cn("text-secondary", TYPE.small)} data-testid="g1e-ws-ground-truth-off" data-reason={reason}>{OFF_WORDS[reason]}</p>
}

/** Edit is disabled while the run's benchmark is checked (the benchmarks list can take a while); it says so. */
const RESOLVING_WORDS = "Checking whether this benchmark can be edited…"

function EditingResolving() {
  return <p className={cn("text-secondary", TYPE.small)} data-testid="g1e-ws-ground-truth-resolving" aria-live="polite">{RESOLVING_WORDS}</p>
}

/** The kinds a 1.12 question can expect (a snippet names no source). */
const SOURCE_KINDS: readonly DraftSource["kind"][] = ["table_or_metric_view", "page", "agent", "dashboard"]
const SOURCE_KIND_WORD: Readonly<Record<string, string>> = {
  table_or_metric_view: "Table or metric view", page: "Page", agent: "Genie Agent", dashboard: "Dashboard",
}

/** The draft's copy of the question, edited as one draft edit; Save writes the benchmark's next version (a generated
 *  benchmark's: its curated version). the Benchmarks screen mounts it for a version's item too
 *  (``keepsWords`` "version"), so the editing has one home. */
export function GroundTruthEditor({ questionId, editing, evidence, keepsWords = "run", personaIds = NO_PERSONAS }: {
  questionId: string
  editing: Extract<GroundTruthEditing, { state: "ready" }>
  /** The already visible run question or benchmark item. No additional read to explain a correction. */
  evidence?: CorrectionEvidence
  keepsWords?: "run" | "version"
  /** Personas to offer their own expectations, beside each the draft question already has. A generated
   *  benchmark's draft takes none yet (the drafts route refuses them), so it offers none. */
  personaIds?: readonly string[]
}) {
  const d = editing.draft.draft
  const q = d?.questions.find((x) => x.id === questionId) ?? null
  const saved = editing.draft.saved
  const confirmed = saved?.replacements?.[questionId]
  const confirmedLabel = confirmed && q?.calculation_options?.find(o => o.item_id === confirmed)?.label
  // CV1 (G): a conversation's turns are picked here; the one editor edits the chosen turn's ground truth (the edit names it).
  const turns = q?.turns ?? []
  const [turnNumber, setTurnNumber] = useState(1)
  const picked = turns.length > 0 ? turns[Math.min(turnNumber, turns.length) - 1] : null
  const target: GroundTruthTarget | null = picked ?? q
  // Apply remounts the revision-keyed fields. Only restore lost focus, never pull it back from another control.
  const saveRef = useRef<HTMLButtonElement>(null)
  const applied = editing.applied
  const appliedRevision = d && applied && applied.draftId === d.draft_id && applied.revision === d.revision
    && applied.questionId === questionId && applied.turn === picked?.turn && saved?.revision !== d.revision && !editing.applying
    ? applied.revision : null
  useLayoutEffect(() => {
    if (appliedRevision != null && document.activeElement === document.body) saveRef.current?.focus()
  }, [appliedRevision])
  const correction = target && correctionContext(editing, evidence)
  const baseVersion = d?.base_version ?? editing.benchmark.latestVersion
  const versionWarning = baseVersion > editing.runVersion
    ? `This run used v${editing.runVersion}. You're editing v${baseVersion} for v${baseVersion + 1}.`
    : null
  const runQuestionText = evidence && "question" in evidence ? evidence.question : null
  const wordingChanged = Boolean(q && runQuestionText && q.question.trim() !== runQuestionText.trim())
  const runAnswerText = evidence && "repeats" in evidence && !evidence.redaction
    ? (evidence.repeats.find((r) => r.status === "completed" && r.final_answer?.trim())?.final_answer ?? null)
    : null
  const isAuthoredSingle = !picked && editing.benchmark.source !== "generated"
  const calculation = q && q.id === editing.editing && !picked && correction?.basis === "calculation" && !correction.handoff && !correction.heldOut
    && evidence && (!("item_id" in evidence) || evidence.item_kind === "keyed") ? editing.calculation : undefined
  const receipt = saved?.version != null && (
    <p className={cn("text-secondary", TYPE.small)} role="status" data-testid="g1e-ws-gt-saved" data-version={saved.version}
      data-run-version={editing.runVersion}>
      Saved as version {saved.version}{editing.benchmark.source === "generated" ? ", curated," : ""} of {editing.benchmark.name}.
      {confirmedLabel && <strong className="block break-words text-primary">New calculation for this question: {confirmedLabel}.</strong>}
      {" "}{keepsWords === "run" ? `This run keeps version ${editing.runVersion} and its scores.` : "Earlier versions and their scores are unchanged."}
      {" "}Run version {saved.version} to see new results.
      {saved.skipped ? ` ${saved.skipped === 1 ? "1 question was" : `${saved.skipped} questions were`} left out until it has facts.` : ""}
    </p>
  )
  return (
    <div className={cn("space-y-3 border border-default p-3", RADIUS.control)} data-testid="g1e-ws-gt-draft">
      {editing.problem && <p className={cn("text-danger-foreground", TYPE.small)} role="alert">{editing.problem}</p>}
      {editing.draft.problem && <p className={cn("text-danger-foreground", TYPE.small)} role="alert">{editing.draft.problem}</p>}
      {editing.draft.retryRead && <RetryDraft read={editing.draft.retryRead} />}
      {d == null ? (
        !editing.problem && !editing.draft.problem && <p className={cn("text-muted", TYPE.small)} role="status">Opening your draft of {editing.benchmark.name}…</p>
      ) : q == null || target == null ? (
        <p className="text-secondary" data-testid="g1e-ws-gt-not-in-draft">
          Version {d.base_version ?? editing.benchmark.latestVersion} of {editing.benchmark.name}, the newest, no longer holds this question, so it can't be edited here.
        </p>
      ) : (
        <>
          {versionWarning && (
            <p className={cn("border-l-2 border-warning pl-2.5 text-primary", TYPE.small)} role="status" data-testid="g1e-ws-gt-version-warning">
              {versionWarning}
            </p>
          )}
          {wordingChanged && (
            <p className={cn("border-l-2 border-danger pl-2.5 text-danger-foreground", TYPE.small)} role="alert" data-testid="g1e-ws-gt-wording-changed">
              This question&apos;s wording changed since v{editing.runVersion}. Review the current question before copying or saving an answer.
            </p>
          )}
          {picked && (
            <div className={cn("inline-flex border border-default", RADIUS.control)} role="group" aria-label="Turn" data-testid="g1e-ws-gt-turns">
              {turns.map((t, i) => (
                <button key={t.turn} type="button" disabled={editing.draft.busy} aria-pressed={t.turn === picked.turn} onClick={() => setTurnNumber(t.turn)}
                  className={cn("px-2 py-0.5", TYPE.small, i > 0 && "border-l border-default", t.turn === picked.turn ? "bg-elevated font-medium text-primary" : "text-muted")}
                  data-testid={`g1e-ws-gt-turn-${t.turn}`}>
                  Turn {t.turn}
                </button>
              ))}
            </div>
          )}
          <span className="sr-only" role="status">{appliedRevision != null && `Applied to draft revision ${appliedRevision}.`}</span>
          <EditorForm key={`${d.draft_id}:${d.revision}:${questionId}:${picked?.turn ?? 0}`} draftId={d.draft_id} target={target} saveRef={saveRef}
            calculation={calculation} question={q.question} isAuthoredSingle={isAuthoredSingle}
            runAnswerText={wordingChanged ? null : runAnswerText}
            correction={correction} receipt={receipt} editing={editing} write={(patch) => editing.write(questionId, patch, picked?.turn)}
            caption={(picked ? `Turn ${picked.turn} of this conversation. ` : "")
              + `Your draft of version ${d.base_version ?? editing.benchmark.latestVersion} of ${editing.benchmark.name}, revision ${d.revision}.`
              + ((d.base_version ?? 0) > editing.runVersion ? ` This run asked version ${editing.runVersion}.` : "")}
            personaIds={picked != null || editing.benchmark.source === "generated" ? NO_PERSONAS : personaIds} />
        </>
      )}
      {!target && receipt}
    </div>
  )
}

const NO_PERSONAS: readonly string[] = []
const APPLY_NOTE_TEXT = "Applying keeps the change in your draft. Nothing is a version until you save."
const EDITOR_FIELD = cn("w-full border border-default bg-surface px-2 py-1 text-primary", RADIUS.control)
const linesOf = (text: string) => text.split("\n").map((f) => f.trim()).filter(Boolean)

/** The drafts core's words for a bound this field broke, beside it. */
function Refused({ refusal, field, persona, testId }: { refusal: BoundRefusal | null; field: BoundRefusal["field"]; persona: string | null; testId: string }) {
  if (refusal == null || refusal.field !== field || refusal.persona !== persona) return null
  return <span className={cn("block text-danger-foreground", TYPE.small)} role="alert" data-testid={testId}>{refusal.words}</span>
}

/** CV1 (G): the ground truth the one editor edits: a question's own, or one turn's (a turn has no personas of its own). */
type GroundTruthTarget = Pick<DraftQuestion, "expected_answer" | "expected_facts" | "expected_sources" | "personas">

function RetryDraft({ read }: { read: () => Promise<void> }) {
  const [reading, setReading] = useState(false)
  return <Button variant="secondary" size="sm" disabled={reading} data-testid="g1e-ws-gt-retry-read"
    onClick={() => { setReading(true); void read().finally(() => setReading(false)) }}>
    {reading ? "Checking draft…" : "Check draft again"}
  </Button>
}

function EditorForm({ draftId, target, caption, editing, write, personaIds, correction, receipt, calculation, question, saveRef, isAuthoredSingle = false, runAnswerText = null }: {
  draftId: string
  target: GroundTruthTarget
  saveRef: RefObject<HTMLButtonElement | null>
  caption: string
  editing: Extract<GroundTruthEditing, { state: "ready" }>
  write: (patch: GroundTruthPatch) => Promise<boolean>
  personaIds: readonly string[]
  correction: CorrectionContext | null
  receipt: ReactNode
  calculation?: CalculationPicker
  question: string
  isAuthoredSingle?: boolean
  runAnswerText?: string | null
}) {
  const { draft, applying, refusal } = editing
  const busy = draft.busy || !!draft.retryRead
  const effectId = useId()
  const [answer, setAnswer] = useState(target.expected_answer ?? "")
  const [facts, setFacts] = useState(target.expected_facts.join("\n"))
  const [sources, setSources] = useState<DraftSource[]>(target.expected_sources)
  const [narrowOpen, setNarrowOpen] = useState(false)
  const saved = target.personas ?? NO_PERSONA_ENTRIES
  const [personas, setPersonas] = useState<Record<string, PersonaForm | null>>(() =>
    Object.fromEntries(Object.entries(saved).map(([p, e]) => [p, formOf(e)])))
  const shown = [...new Set([...personaIds, ...Object.keys(saved)])].sort()
  const fields = { expected_answer: answer.trim() || null, expected_facts: linesOf(facts), expected_sources: sources }
  const changed = personaChanges(saved, personas)
  // The effect below describes the visible edits. Save writes the applied draft, not these local fields.
  const dirty = answer !== (target.expected_answer ?? "") || facts !== target.expected_facts.join("\n") || !!changed
    || sources.length !== target.expected_sources.length
    || sources.some((s, i) => s.kind !== target.expected_sources[i].kind || s.ref !== target.expected_sources[i].ref)
  const savedVersion = !dirty && draft.saved?.revision === draft.draft?.revision ? draft.saved?.version : undefined
  const calculationSaved = savedVersion != null && !!draft.saved?.replacements?.[editing.editing ?? ""]
  const nextVersion = (draft.draft?.base_version ?? editing.benchmark.latestVersion) + 1
  const selected = calculation?.selected
  const unavailable = !!editing.calculation?.selected && (!calculation || calculation.unavailable)
  const apply = () => {
    void write(changed ? { ...fields, personas: changed } : fields)
  }
  const confirmFactsOnly = () => {
    if (busy || fields.expected_facts.length === 0) return
    const patch: GroundTruthPatch = {
      expected_answer: null,
      expected_facts: fields.expected_facts,
      expected_sources: sources,
      ...(changed ? { personas: changed } : {}),
    }
    void write(patch).then((ok) => {
      if (ok) setNarrowOpen(false)
    })
  }
  const nextRunSummary = fields.expected_facts.length > 0 && answer.trim()
    ? "The next run checks your facts and the saved answer. Remove details you don't want to require."
    : fields.expected_facts.length > 0
      ? "Facts only. The next run checks your expected facts (no saved prose answer)."
      : answer.trim()
        ? "Expected answer. An AI judge compares the answer with this saved answer."
        : "Without expected facts or an expected answer, this question won't have an answer score."
  return (
    <fieldset aria-busy={!!applying || !!draft.saving} className="min-w-0 space-y-3" data-testid="g1e-ws-gt-editor" data-draft-id={draftId}>
      <p className={cn("text-muted", TYPE.small)}>{caption}</p>
      {!correction && (
        <p className={cn("border-l-2 border-default pl-2.5 text-secondary", TYPE.small)} data-testid="g1e-ws-gt-next-check">
          <span className="font-medium text-primary">What the next run will check: </span>
          {nextRunSummary}
        </p>
      )}
      <label className="block">
        <span className={TYPE.label}>{GROUND_TRUTH_LABELS.answer}</span>
        <textarea className={cn(EDITOR_FIELD, "mt-1")} rows={2} value={answer} readOnly={busy} maxLength={EXPECTED_ANSWER_MAX_CHARS}
          onChange={(e) => setAnswer(e.target.value)} data-testid="g1e-ws-gt-answer" />
        <Refused refusal={refusal} field="expected_answer" persona={null} testId="g1e-ws-gt-answer-refused" />
        {!correction && <span className={cn("text-muted", TYPE.small)}>When there&apos;s no calculation, the next run checks your expected facts and this saved answer. Remove details you don&apos;t want to require.</span>}
      </label>
      {isAuthoredSingle && runAnswerText && !answer.trim() && (
        <div>
          <Button type="button" size="sm" variant="outline" disabled={busy}
            onClick={() => setAnswer(runAnswerText)} data-testid="g1e-ws-gt-copy-answer">
            Copy answer into editor
          </Button>
          <span className={cn("ml-2 text-muted", TYPE.small)}>Copies Genie One&apos;s answer for you to review before applying and saving.</span>
        </div>
      )}
      {isAuthoredSingle && answer.trim().length > 0 && !narrowOpen && (
        <div>
          <Button type="button" size="sm" variant="outline" disabled={busy}
            onClick={() => setNarrowOpen(true)} data-testid="g1e-ws-gt-facts-only">
            Use only these facts
          </Button>
        </div>
      )}
      {isAuthoredSingle && narrowOpen && (
        <div className={cn("space-y-2 border border-default bg-surface-subtle p-3", RADIUS.control, TYPE.small)} data-testid="g1e-ws-gt-facts-only-confirm">
          <p className="font-medium text-primary">Confirm: use only these facts</p>
          <div>
            <p className="text-muted">This saved expected answer will no longer be graded:</p>
            <blockquote className="mt-1 whitespace-pre-wrap border-l-2 border-default bg-surface px-2.5 py-1.5 text-primary" data-testid="g1e-ws-gt-facts-only-removed">
              {answer}
            </blockquote>
          </div>
          {fields.expected_facts.length === 0 ? (
            <p className="text-warning-foreground" data-testid="g1e-ws-gt-facts-only-needs-fact">
              Add at least one checkable fact (with a number or exact quoted value) before clearing Expected answer. For a qualitative definition without a number or exact quoted value, keep it in Expected answer instead.
            </p>
          ) : (
            <p className="text-muted">
              Clearing Expected answer removes its previous Right attribution in this draft without changing personal reviews on prior runs. Expected sources and tools stay unchanged.
            </p>
          )}
          <div className="flex flex-wrap items-center gap-2">
            <Button type="button" size="sm" disabled={busy || fields.expected_facts.length === 0} aria-busy={!!applying}
              onClick={confirmFactsOnly} data-testid="g1e-ws-gt-facts-only-confirm-btn">
              {applying ? "Updating draft…" : "Confirm: use only these facts"}
            </Button>
            <Button type="button" size="sm" variant="ghost" disabled={!!applying}
              onClick={() => setNarrowOpen(false)} data-testid="g1e-ws-gt-facts-only-cancel">
              Cancel
            </Button>
          </div>
        </div>
      )}
      <label className="block">
        <span className={TYPE.label}>{GROUND_TRUTH_LABELS.facts}, one per line</span>
        <textarea className={cn(EDITOR_FIELD, "mt-1")} rows={3} value={facts} readOnly={busy} onChange={(e) => setFacts(capFacts(e.target.value))} data-testid="g1e-ws-gt-facts" />
        <Refused refusal={refusal} field="expected_facts" persona={null} testId="g1e-ws-gt-facts-refused" />
      </label>
      <SourcesField label={GROUND_TRUTH_LABELS.sources} sources={sources} onChange={setSources} testId="g1e-ws-gt-source" disabled={busy} />
      {shown.length > 0 && (
        <div className="space-y-2" data-testid="g1e-ws-gt-personas">
          <span className={TYPE.label}>Per persona</span>
          <p className={cn("text-muted", TYPE.small)}>
            A persona with expectations of its own is graded against them; any field left empty is the question's.
          </p>
          {shown.map((p) => (
            <PersonaFields key={p} persona={p} form={personas[p] ?? null} refusal={refusal} disabled={busy}
              onChange={(form) => setPersonas((was) => ({ ...was, [p]: form }))} />
          ))}
        </div>
      )}
      {calculation && (
        <label className="block">
          <span className={TYPE.label}>Calculation for the answer score</span>
          <select className={cn(EDITOR_FIELD, "mt-1")} value={selected?.item_id ?? ""} disabled={busy}
            aria-describedby={effectId} data-testid="g1e-ws-gt-calculation" onChange={(e) => calculation.select(e.target.value)}>
            <option value="">Keep the current calculation</option>
            {unavailable && selected && <option value={selected.item_id} disabled>{selected.label} (unavailable)</option>}
            {calculation.options.map((o) => unavailable && o.item_id === selected?.item_id ? null :
              <option key={o.item_id} value={o.item_id}>{o.label}</option>)}
          </select>
        </label>
      )}
      {correction && !calculationSaved && (
        <p id={effectId} aria-live="polite" className={cn("break-words border-l-2 pl-3 font-medium text-primary", correction.basis === "expectations" ? "border-default" : "border-warning")}
          data-testid="g1e-ws-gt-effect">
          {unavailable ? "The selected calculation is no longer available. " + (busy ? "Copy your changes and reload to check the latest version." : "Review your choice before saving.")
            : selected ? <>
              <span className="block">Question: {question}</span>
              <span className="block">Current check: version {editing.runVersion} scores the answer against the saved calculation.</span>
              <span className="block">Change for version {nextVersion}: {selected.label}</span>
              Each run will use the new calculation for this question only. Text, facts and personal verdicts don’t override it. Sources are checked separately.
            </> : <>
              {correctionEffectText(correction, fields)}
              {correction.basis === "calculation" && !calculation && !correction.handoff && !correction.heldOut && savedVersion == null
                && " No replacement is available here. Ask the benchmark owner to review the calculation."}
            </>}
        </p>
      )}
      {/* Keep the confirmation where the user clicked, not below the bottom of the viewport. */}
      {savedVersion != null && (calculationSaved ? <div id={effectId}>{receipt}</div> : receipt)}
      <div className="flex flex-wrap items-center gap-2">
        <Button size="sm" variant={dirty ? "default" : "outline"} disabled={busy || (!!selected && !dirty)} onClick={apply} aria-busy={!!applying}
          aria-describedby={correction ? effectId : undefined} data-testid="g1e-ws-gt-apply">{applying ? "Applying…" : "Apply to the draft"}</Button>
        <Button ref={saveRef} size="sm" className="h-auto max-w-full whitespace-normal py-1.5" variant={dirty ? "outline" : "default"} disabled={(busy && !calculation?.retry) || dirty || unavailable || !draft.canSave} aria-busy={draft.saving}
          aria-describedby={correction ? effectId : undefined} onClick={() => void draft.save()} data-testid="g1e-ws-gt-save">
          {draft.saving ? "Saving…" : savedVersion != null ? `Saved as version ${savedVersion}`
            : selected ? `${calculation?.retry ? "Retry" : "Confirm calculation and"} save as version ${nextVersion}, curated`
            : `Save as version ${nextVersion}${correction ? ", curated" : ""}`}
        </Button>
      </div>
      <p className={cn("text-secondary", TYPE.small)} data-testid="g1e-ws-gt-apply-note">
        {dirty && !busy && <strong>Apply your changes before saving. </strong>}
        {correction ? <>
          {selected ? "Saving confirms this calculation together with all applied draft changes." : !calculationSaved && "Only changes you apply to the draft are saved."}
          {" "}Saving doesn't start a run or change earlier results.
        </> : APPLY_NOTE_TEXT}
      </p>
    </fieldset>
  )
}

const NO_PERSONA_ENTRIES: Readonly<Record<string, DraftPersonaExpectation>> = {}

/** One persona's expectations as the editor holds them. */
interface PersonaForm { expect: DraftPersonaExpectation["expect"]; answer: string; facts: string; sources: DraftSource[] }

const formOf = (e: DraftPersonaExpectation): PersonaForm => ({
  expect: e.expect, answer: e.expected_answer ?? "", facts: (e.expected_facts ?? []).join("\n"), sources: e.expected_sources ?? [],
})

function entryOf(form: PersonaForm): DraftPersonaExpectation {
  const facts = linesOf(form.facts)
  return {
    expect: form.expect,
    ...(form.answer.trim() ? { expected_answer: form.answer.trim() } : {}),
    ...(facts.length > 0 ? { expected_facts: facts } : {}),
    ...(form.sources.length > 0 ? { expected_sources: form.sources } : {}),
  }
}

/** The personas the editor changed, each its whole new entry or null (removed); null when none changed. */
function personaChanges(saved: Readonly<Record<string, DraftPersonaExpectation>>, forms: Record<string, PersonaForm | null>)
  : Record<string, DraftPersonaExpectation | null> | null {
  const out: Record<string, DraftPersonaExpectation | null> = {}
  for (const [persona, form] of Object.entries(forms)) {
    const before = saved[persona]
    if (form == null) {
      if (before != null) out[persona] = null
      continue
    }
    const entry = entryOf(form)
    if (before == null || JSON.stringify(entryOf(formOf(before))) !== JSON.stringify(entry)) out[persona] = entry
  }
  return Object.keys(out).length > 0 ? out : null
}

const EXPECT_WORDS = PERSONA_EXPECT_WORDS  // The one map (lib/genie-one-eval-questions)

function PersonaFields({ persona, form, onChange, refusal, disabled }: {
  persona: string; form: PersonaForm | null; onChange: (form: PersonaForm | null) => void; refusal: BoundRefusal | null; disabled: boolean
}) {
  return (
    <div className={cn("space-y-2 border border-default p-2", RADIUS.control)} data-testid="g1e-ws-gt-persona" data-persona={persona}>
      <fieldset className="flex min-w-0 flex-wrap items-center gap-2" disabled={disabled}>
        <span className="font-medium text-primary">{persona}</span>
        {form == null ? (
          <Button size="sm" variant="outline" onClick={() => onChange({ expect: "answer", answer: "", facts: "", sources: [] })}
            data-testid="g1e-ws-gt-persona-own">Set its own expectations</Button>
        ) : (
          <>
            <select className={cn(EDITOR_FIELD, "w-auto")} value={form.expect} aria-label={`What ${persona} should get`}
              onChange={(e) => onChange({ ...form, expect: e.target.value as PersonaForm["expect"] })} data-testid="g1e-ws-gt-persona-expect">
              {(Object.keys(EXPECT_WORDS) as PersonaForm["expect"][]).map((k) => <option key={k} value={k}>{EXPECT_WORDS[k]}</option>)}
            </select>
            <Button size="sm" variant="ghost" onClick={() => onChange(null)} data-testid="g1e-ws-gt-persona-remove">Use the question's</Button>
          </>
        )}
      </fieldset>
      {form != null && (
        <>
          <label className="block">
            <span className={cn("text-muted", TYPE.small)}>{GROUND_TRUTH_LABELS.answer} for {persona}</span>
            <textarea className={cn(EDITOR_FIELD, "mt-1")} rows={2} value={form.answer} readOnly={disabled} maxLength={EXPECTED_ANSWER_MAX_CHARS}
              onChange={(e) => onChange({ ...form, answer: e.target.value })} data-testid="g1e-ws-gt-persona-answer" />
            <Refused refusal={refusal} field="expected_answer" persona={persona} testId="g1e-ws-gt-persona-answer-refused" />
          </label>
          <label className="block">
            <span className={cn("text-muted", TYPE.small)}>{GROUND_TRUTH_LABELS.facts} for {persona}, one per line</span>
            <textarea className={cn(EDITOR_FIELD, "mt-1")} rows={2} value={form.facts} readOnly={disabled} onChange={(e) => onChange({ ...form, facts: capFacts(e.target.value) })}
              data-testid="g1e-ws-gt-persona-facts" />
            <Refused refusal={refusal} field="expected_facts" persona={persona} testId="g1e-ws-gt-persona-facts-refused" />
          </label>
          <SourcesField label={`${GROUND_TRUTH_LABELS.sources} for ${persona}`} sources={form.sources} disabled={disabled} onChange={(s) => onChange({ ...form, sources: s })}
            testId="g1e-ws-gt-persona-source" />
        </>
      )}
    </div>
  )
}

/** A list of expected sources with a kind and a name or ID to add; each removable. */
function SourcesField({ label, sources, onChange, testId, disabled }: {
  label: string; sources: DraftSource[]; onChange: (s: DraftSource[]) => void; testId: string; disabled: boolean
}) {
  const [kind, setKind] = useState<DraftSource["kind"]>("table_or_metric_view")
  const [ref, setRef] = useState("")
  const add = () => {
    const r = ref.trim()
    if (r === "" || sources.some((s) => s.kind === kind && s.ref === r)) return
    onChange([...sources, { kind, ref: r }])
    setRef("")
  }
  return (
    <fieldset disabled={disabled} className="min-w-0">
      <legend className={TYPE.label}>{label}</legend>
      <ul className="mt-1 space-y-1">
        {sources.map((s) => (
          <li key={`${s.kind}:${s.ref}`} className="flex items-center gap-2">
            <span className="min-w-0 flex-1 break-words text-primary">{sourceWords({ kind: s.kind, ref: s.ref, label: null, name: s.name })}</span>
            <Button size="sm" variant="ghost" onClick={() => onChange(sources.filter((x) => x !== s))} data-testid={`${testId}-remove`}>Remove</Button>
          </li>
        ))}
      </ul>
      <div className="mt-1 flex flex-wrap items-center gap-2">
        <select className={cn(EDITOR_FIELD, "w-auto")} value={kind} onChange={(e) => setKind(e.target.value as DraftSource["kind"])} aria-label={`${label}: kind`}>
          {SOURCE_KINDS.map((k) => <option key={k} value={k}>{SOURCE_KIND_WORD[k]}</option>)}
        </select>
        <input className={cn(EDITOR_FIELD, "min-w-0 flex-1 basis-40")} value={ref} onChange={(e) => setRef(e.target.value)} placeholder="Name or ID"
          aria-label={`${label}: name or ID`} data-testid={`${testId}-ref`} />
        <Button size="sm" variant="outline" onClick={add} disabled={ref.trim() === ""} data-testid={`${testId}-add`}>Add source</Button>
      </div>
    </fieldset>
  )
}

const QueryComparison = lazy(() => import("./QuestionPanel").then((m) => ({ default: m.Comparison })))

interface AnswerProps extends FixNavigation, ReviewSeeds {
  runId: string
  detail: QuestionDetail
  reviewed: boolean
  client: Pick<LiveAskClient, "verdict" | "current">
  draft: DraftActions
  askingGroupId: string | null
}

function Answers({ repeat, onSelect, initialTurn = null, initialSection = null, explain, linked, boundRepeat, resume, ...props }: AnswerProps & {
  linked: boolean
  boundRepeat: number | null
  resume?: QuestionReading
  repeat: number | null
  onSelect: (repeat: number) => void
  explain?: (repeat: number, turn: number | null) => ReactNode
  initialTurn?: number | null
  initialSection?: "answer" | "sources" | "ground_truth" | null
}) {
  const { detail, onOpenFix, onOpenFixes } = props
  const conversation = detail.turns
  const attempts = detail.repeats
  const shown = attempts.find(r => r.repeat === repeat)
  return (
    <section className="min-w-0 space-y-3 data-[review-target]:ring-2 data-[review-target]:ring-accent"
      data-review-target={linked && initialTurn == null && boundRepeat == null && initialSection !== "ground_truth" ? initialSection : undefined}
      data-testid="g1e-ws-answers" aria-label="Answer comparison">
      {conversation || attempts.length === 0 ? (
        <>
          {conversation
            ? <ConversationTurns turns={conversation} verdict={detail.conversation} initialTurn={resume ? null : initialTurn}
                initialRepeat={repeat} explain={explain} linkedSection={linked ? initialSection : null} />
            : <p className="text-secondary" data-testid="g1e-ws-no-answers">No answer was recorded for this question.</p>}
          <Findings detail={detail} reviewed={props.reviewed} onOpenFix={onOpenFix} onOpenFixes={onOpenFixes} />
          {!conversation && <details><summary className="cursor-pointer">How we checked</summary><QuestionChecks detail={detail} /></details>}
        </>
      ) : (
        <>
          <AttemptSummary detail={detail} testId="g1e-ws-varied" />
          <RepeatPicker prefix="g1e-ws" detail={detail} selected={repeat} onSelect={onSelect} />
          {shown?.status === "completed" && shown.observed && !shown.error && shown.repeat > 0 && explain?.(shown.repeat, null)}
          {/* Keep each review and its unsaved corrections mounted, but render only the selected evidence. */}
          {attempts.map((r) => <Repeat key={r.repeat} {...props} observation={r} active={r.repeat === repeat}
            linked={linked && boundRepeat === r.repeat}
            initialSection={resume ? resume.sources && r.repeat === resume.repeat ? "sources" : null
              : linked && r.repeat !== boundRepeat ? null : initialSection} />)}
        </>
      )}
    </section>
  )
}

/** Each persona's group and access are distinct from the base answer. */
function PersonaResults({ personas, runPersonas }: {
  personas: NonNullable<QuestionResult["personas"]>
  runPersonas?: readonly RunPersona[]
}) {
  if (personas.length === 0) return null
  return (
    <Section title="Each persona's result" testId="g1e-ws-personas"
      note="Each persona asked this question as its own group; what it should get comes from that group's access.">
          <ul className="mt-1 space-y-1">
            {personas.map((p) => {
              const group = runPersonas?.find((r) => r.persona_id === p.persona)?.role_group || p.persona
              return (
                <li key={p.persona} className="flex flex-wrap items-center gap-2">
                  <span className="text-primary">{p.persona}</span>
                  <CheckStatus outcome={p.outcome} />
                  {/* L5 (the human's persona model): what happened for the persona's group: refused as expected, a leak or a
                      missing grant; PX2: an unknown access says why. */}
                  <span className={cn("basis-full text-secondary", TYPE.small)} data-testid="g1e-ws-persona-words">
                    {personaVerdictWords(p, group).line}
                  </span>
                  {/* F-105: the ground truth this persona was graded against, where the set gives it its own. */}
                  {p.expected && (
                    <div className={cn("basis-full text-secondary", TYPE.small)} data-testid="g1e-ws-persona-expected">
                      <span className="text-muted">Graded against its own expectations: </span>
                      {[p.expected.expected_answer,
                        p.expected.expected_facts.length > 0 ? `Facts: ${p.expected.expected_facts.join("; ")}` : null,
                        p.expected.expected_sources.length > 0 ? `Sources: ${p.expected.expected_sources.map(sourceWords).join(", ")}` : null,
                      ].filter(Boolean).join(" · ")}
                    </div>
                  )}
                </li>
              )
            })}
          </ul>
    </Section>
  )
}

/** The question's own combined checks and its overall verdict. */
function QuestionChecks({ detail, observation }: { detail: QuestionDetail; observation?: ObservationView }) {
  const sources = detail.sources
  const multiple = detail.repeats.length > 1
  const shown = repeatSourcesOf(sources, observation?.repeat)
  const sourceSummary = sources && (multiple || shown?.outcome !== sources.outcome) ? sourcesSentence(sources, multiple) : null
  const notice = sources && sources.answer_status !== "checked" ? ANSWER_STATUS_WORDS[sources.answer_status] : null
  return (
    <div data-testid="g1e-ws-question-checks">
      <QuestionCheckLists detail={detail} observation={observation} />
      {(multiple || detail.outcome !== detail.answer_outcome) && <p className={cn("mt-1 text-secondary", TYPE.small)} data-testid="g1e-ws-outcome" data-outcome={detail.outcome}>
        {CHECKS_TOGETHER[detail.outcome]}
      </p>}
      {(sourceSummary || notice) && (
        <p className={cn("mt-1 text-secondary", TYPE.small)}>
          <TermText>{[sourceSummary, notice].filter(Boolean).join(" ")}</TermText>
        </p>
      )}
    </div>
  )
}

function sourcesSentence(s: QuestionSources, multiple: boolean): string {
  if (multiple && s.outcome === "pass") return "Every completed attempt passed the source check."
  return sourcesOutcomeWords(s.outcome, s.missing.length, multiple ? s.repeat ?? undefined : undefined) ?? sourceCheckUnavailable(s)
}

function Repeat({ runId, detail, observation: r, active, client, draft, onReviewConfirmed, askingGroupId, onOpenFix, onOpenFixes, seeds, readBack, reviewed, linked, initialSection = null }: AnswerProps & {
  linked: boolean
  observation: ObservationView; active: boolean; initialSection?: "answer" | "sources" | "ground_truth" | null
}) {
  const finished = r.status === "completed"
  const listed = repeatSourcesOf(detail.sources, r.repeat)
  const cited = r.citations.filter(namesASource)
  const ref = runAnswerRef(runId, detail.question_id, r.repeat)
  const score = decidingScore([r])
  return (
    <div hidden={!active} className="min-w-0 space-y-2"
      data-testid="g1e-ws-repeat" data-repeat={r.repeat} data-status={r.status}>
      {active && <>
        <AnswerPair detail={detail} observation={r} prefix="g1e-ws" linked={linked && initialSection === "answer"} />
        <Findings detail={detail} repeat={r.repeat} reviewed={reviewed} onOpenFix={onOpenFix} onOpenFixes={onOpenFixes} />
      </>}
      <div className={cn("flex flex-wrap items-start justify-between gap-2", TYPE.small)}>
        <details className="min-w-0 flex-1 data-[review-target]:ring-2 data-[review-target]:ring-accent"
          data-review-sources="" data-review-target={linked && initialSection === "sources" ? "sources" : undefined}
          open={initialSection === "sources" || undefined} data-testid="g1e-ws-sources-details">
          <summary className="cursor-pointer font-medium text-accent">{sourceReviewLabel(detail, listed?.outcome)}</summary>
          {listed ? <AnswerSources sources={listed} compact testId="g1e-ws-repeat-sources" path={r.path} />
            : cited.length > 0 ? (
              <p className="text-secondary" data-testid="g1e-ws-repeat-cited">
                <span className="text-muted">Cited: </span>
                {cited.map((c) => (
                  <span key={`${c.kind}:${c.ref}`} className="mr-3 text-primary">
                    <CitationLabel citation={c}>{sourceWords({ kind: c.kind as SourceItem["kind"], ref: c.ref, label: c.label })}</CitationLabel>
                  </span>
                ))}
              </p>
            ) : <p className="text-secondary">Source details are unavailable for this attempt.</p>}
        </details>
        <RepeatGenieOneLinks repeats={[r]} state={deepLinksState(detail.deep_links)} testId="g1e-ws-genie-one" groupId={askingGroupId} />
      </div>
      <div className="min-w-0 border-t border-default pt-2" data-testid="g1e-ws-your-verdict">
        {finished ? <>
          {/* 2026-12-24: what each button does, as the code does it. Right or Wrong is your review on the answer's trace
              (g1e.human_verdict, mlflow_conventions: read by no score; JUDGE-1 retired the per-run calibration), so
              neither the run's score nor the benchmark changes. Changing what later runs expect is the ground
              truth's: Fix facts, Fix sources, or Edit the ground truth. */}
          <div className="space-y-0.5">
            <h3 className={TYPE.h4}>Do you agree with this answer's verdict?</h3>
            <p className={cn("text-muted", TYPE.small)} data-testid="g1e-ws-your-verdict-help">
              Right or Wrong saves your review on this answer&apos;s MLflow trace, beside the AI judges&apos; results. It
              doesn&apos;t change this run&apos;s score or the benchmark. If the expected answer, facts or sources are
              what&apos;s wrong, fix them: that saves the benchmark&apos;s next version, which counts from the next run.
            </p>
          </div>
          <AnswerJudging observationRef={ref} client={client} draft={draft} compact
            questionId={detail.question_id} cited={cited} readBack={readBack} seedVerdict={seeds.get(ref)} onReviewConfirmed={onReviewConfirmed} />
        </> : <p className="text-secondary">Review unavailable for an unfinished attempt.</p>}
      </div>
      {active && <>
        <details className="space-y-2 border-t border-default pt-2">
          <summary className="cursor-pointer font-medium">How we checked</summary>
          <QuestionChecks detail={detail} observation={r} />
        </details>
        <OnDemand title={score?.outcome === "fail" ? "View full comparison and technical details" : "Technical details"} testId="g1e-ws-technical">
          <div className="space-y-3">
            {finished && (score?.outcome === "pass" || score?.outcome === "fail") && (
              <Suspense fallback={<Skeleton className="h-20" />}>
                <QueryComparison state={score.outcome === "pass" ? "right" : "wrong"} observation={r}
                  deciding={score} reference={detail.reference ?? null} expanded />
              </Suspense>
            )}
            {detail.reference?.sql && <SqlCodeBlock code={detail.reference.sql} maxLines={8} label="Reference query" />}
            {r.query_items.map((item) => <SqlCodeBlock key={item.item_id} code={item.sql} maxLines={8} label="Genie One query" />)}
            {!r.query_items.length && !detail.reference?.sql && <p className="text-secondary">No SQL was recorded.</p>}
          </div>
        </OnDemand>
      </>}
    </div>
  )
}

function Findings({ detail, repeat, reviewed, onOpenFix, onOpenFixes }: FixNavigation & {
  detail: QuestionDetail; repeat?: number; reviewed: boolean
}) {
  const lines = whatsWrongLines(detail, repeat)
  const diagnosis = detail.diagnosis
  return (
    <div className={cn("flex flex-wrap items-center justify-between gap-2", TYPE.small)}>
      <div className="min-w-0 flex-1 basis-64 space-y-1">
        {reviewed && (lines.length > 0 || diagnosis) && <h3 className={TYPE.h4}>From the original run</h3>}
        {lines.length > 0 && (
          <div data-testid="g1e-ws-whats-wrong">
            {!reviewed && detail.repeats.length > 1 && <h3 className={TYPE.h4}>Across attempts</h3>}
            <ul className="space-y-1 text-primary">
              {lines.map((line) => <li key={line} data-testid="g1e-ws-wrong-line">{line}</li>)}
            </ul>
          </div>
        )}
        {diagnosis ? <p className="text-secondary">
          {diagnosisLabel(diagnosis)} cause (not verified): {diagnosis.category_label} · Owner: {roleLabel(diagnosis.owner_role)}
        </p> : detail.answer_outcome === "fail" && !detail.review_step && <p className="text-secondary">The cause is unknown.</p>}
      </div>
      <RelatedFixes detail={detail} onOpenFix={onOpenFix} onOpenFixes={onOpenFixes} testId="g1e-ws-open-fix" />
    </div>
  )
}


/** api 1.232: why the run's answer is Wrong, one line per missed requirement, in the server's own words from the check
 * rows' evidence. A judge's prose stays behind Task 4's gate (reviewer-note.ts), as in "How we checked". */
export function VerdictReasons({ detail }: { detail: QuestionDetail }) {
  const reasons = detail.verdict_reasons ?? []
  if (detail.answer_outcome !== "fail" || reasons.length === 0) return null
  return (
    <div className="space-y-1" data-testid="g1e-ws-verdict-reasons">
      <p className={cn("text-secondary", TYPE.small)}>Why it's wrong</p>
      <ul className="list-disc space-y-0.5 pl-5">
        {reasons.map((r) => (
          <li key={`${r.check_id}:${r.reason ?? ""}`} data-check={r.check_id} data-testid="g1e-ws-verdict-reason">{r.text}</li>
        ))}
      </ul>
    </div>
  )
}

