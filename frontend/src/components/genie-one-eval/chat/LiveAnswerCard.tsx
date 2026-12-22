/**
 * Chat 3 (C2r): Genie One's live answer to a draft question, asked as the user. The user presses Ask, after a
 * line saying Genie One answers as them and keeps the question. The commentary streams in, and the final answer
 * replaces it in place, never appended. Each citation shows as it arrives, and only one that names a source is shown
 * as a source. A possibly influenced answer says so before the answer.
 *
 * Under the answer are the user's own buttons (AnswerJudging, the same as under a run's answers, C3W6), which no tool
 * of the agent's can press: Right and Wrong record the verdict through the verdict route; Fix sources and Fix facts
 * are draft edits through useDraft, the draft panel's own action path, so Save makes them a benchmark version.
 *
 * Type, radius and font come only from the shared tokens and components.
 */
import { useEffect, useId, useLayoutEffect, useRef, useState } from "react"
import { ExternalLink, Loader2, MessagesSquare } from "lucide-react"
import { Button } from "@/components/ui/button"
import { StatusPill } from "@/components/genie-one-eval/v2/shell/visual"
import { ANSWER_STATE_DISPLAY } from "@/lib/genie-one-eval-questions"
import { safeHref } from "@/lib/safe-href"
import { LazyMarkdown as Markdown } from "@/components/agent-runtime/chat-ui/LazyMarkdown"
import { RADIUS, TYPE } from "@/components/genie-one-eval/v2/shell/visual-tokens"
import { cn } from "@/lib/utils"
import type { ChatNote, LiveAnswerTool, LiveAnswerView } from "@/types"
import { CitationLabel, CitationList } from "@/components/genie-one-eval/CitationLabel"
import { LIVE_NOTES } from "./live-notes"
import { useWorkspaceHost } from "@/hooks/useWorkspaceHost"
import { AnswerJudging } from "./AnswerJudging"
import {
  ASKING_ANSWER, IDLE_ANSWER, QUESTION_MAX_CHARS, answerOfView, applyLiveAsk, citedSources, droppedLiveAsk, liveAskHandlers,
  type LiveAnswer, type LiveAskClient, type LiveAskStarted,
} from "./live-ask"
import type { DraftActions } from "./useDraft"
import { readLiveAnswer, rememberLiveAnswer } from "./live-memory"
import { plainStreamWords } from "./stream-words"
import { spokenHeadline } from "./spoken"
import { FIELD_FOCUS } from "./field-focus"
import { liveModeFor, liveSlotKey } from "./conversation"
import {
  LIVE_ANSWERED_TEXT, LIVE_ASK_AGAIN_TEXT, LIVE_ASK_TEXT, LIVE_CONTAMINATED_TEXT, LIVE_DROPPED_TEXT, LIVE_FAILED_TEXT, LIVE_FIRST_ASK_TEXT, LIVE_INCOMPLETE_TEXT,
  LIVE_NO_SOURCES_TEXT, LIVE_STEPS_TEXT, LIVE_TOO_LONG_TEXT, LIVE_WORKING_TEXT, SOURCES_LEAD, EARLIER_GRADE_TEXT, turnText,
  LIVE_TOOLS_CHECKING_TEXT, LIVE_TOOLS_LEAD, LIVE_TOOLS_NONE_TEXT, LIVE_TOOLS_PENDING_TEXT, LIVE_TOOLS_RECHECK_TEXT, toolCallText,
} from "./chat-copy"

export interface LiveAnswerCardProps {
  question: string
  /** The draft question this asks, which the corrections edit. */
  draftId: string
  questionId: string
  client: LiveAskClient
  draft: DraftActions
  /** The session's interactive run, from an earlier ask's started; null before the first. */
  runId?: string | null
  sessionId?: string | null
  /** Bind the offered thread before dispatch, even if the save finishes before the first event. */
  pinThread?: () => void
  /** The ask began: the face keeps its run for the session's later asks. */
  onStarted?: (started: LiveAskStarted) => void
  /** What the user's buttons did, for the chat (verdict_recorded; the corrections tell it through useDraft). */
  onNote?: (note: ChatNote) => void
  /** RM1's Ask again live: the question's saved grade stays its ground truth, so Right and Wrong record the verdict only. */
  keepGrade?: boolean
  /** chat-3x: how long the stream may go without any event or keepalive; tests shorten it. */
  stallMs?: number
  /** chat-3af: the Genie One conversation this turn continues; none, the ask starts one. */
  conversationId?: string | null
  /** chat-3af: ask at once (a follow-up just typed, or a replayed turn), not on the person's Ask. */
  autoAsk?: boolean
  /** chat-3af: the answer is done: its ref, and the conversation its done named (request aa), for the next turn. */
  onDone?: (done: { ref: string; conversationId: string | null }) => void
  /** chat-3af: this card's turn in a conversation (none: a single question). */
  turn?: number
  /** chat-3af: the turn's earlier grade, shown beside the answer asked again. */
  earlierGrade?: "right" | "wrong" | "none"
  /** chat-3ag: this turn was answered before (a held thread drawn again): read its answer back by this ref
   * (GET /ask/{ref}) when this tab kept none, and never ask it again. */
  answeredRef?: string | null
  /** chat-3aj (W1b): the page's Setup and access opener, for a verdict the trace store can't take. */
  onOpenSetup?: () => void
  /** A turn after the first: its verdict attaches it to its parent question as this turn (see AnswerJudging). */
  attach?: { questionId: string; turn: number }
}

/** chat-3x: three missed keepalives (the server sends one every 15 s), the turn's rule too. */
const LIVE_STALL_MS = 45_000

function Sources({ sources }: { sources: LiveAnswer["citations"] }) {
  // Leave short lists inline. The full set still goes to Markdown (anchors) and the grading editor.
  const more = sources.length > 3 ? sources.slice(1) : []
  return (
    <div className={cn(TYPE.small, "space-y-1 text-secondary")} data-testid="g1e-live-sources">
      <CitationList citations={more.length ? sources.slice(0, 1) : sources} lead={SOURCES_LEAD} empty={LIVE_NO_SOURCES_TEXT} />
      {more.length > 0 && (
        <details>
          <summary className={cn("w-fit cursor-pointer py-1 hover:text-primary", FIELD_FOCUS)}>View {more.length} more sources</summary>
          <ul className="space-y-1 pl-4">
            {more.map((source) => <li key={`${source.kind}:${source.ref}`}><CitationLabel citation={source} /></li>)}
          </ul>
        </details>
      )}
    </div>
  )
}

/** The tools and MCP servers an answer used, read from its trace (GET /ask/{ref} tool_calls): each call, "none", or
 * "not confirmed yet" with Check again (the gateway join can land after the answer). Nothing without the read. */
export function ToolsUsed({ observationRef, read, initial }: {
  observationRef: string
  read?: (ref: string) => Promise<LiveAnswerView>
  initial?: LiveAnswerTool[] | null
}) {
  const [calls, setCalls] = useState<LiveAnswerTool[] | null | undefined>(initial)
  useEffect(() => {
    if (calls !== undefined || !read) return
    let live = true
    read(observationRef).then(
      (view) => { if (live) setCalls(view.ref === observationRef ? view.tool_calls : null) },
      () => { if (live) setCalls(null) })
    return () => { live = false }
  }, [calls, read, observationRef])
  if (calls === undefined && !read) return null
  const seen = calls ? calls.filter((c, i) => calls.findIndex((d) => d.service === c.service && d.tool === c.tool) === i) : []
  return (
    <div className={cn(TYPE.small, "flex flex-wrap items-center gap-x-2 gap-y-1 text-secondary")} data-testid="g1e-live-tools"
      data-state={calls === undefined ? "checking" : calls === null ? "pending" : calls.length ? "used" : "none"}>
      {calls === undefined && <span>{LIVE_TOOLS_CHECKING_TEXT}</span>}
      {calls === null && <>
        <span>{LIVE_TOOLS_PENDING_TEXT}</span>
        {read && <button type="button" className={cn(FIELD_FOCUS, "font-medium text-accent underline-offset-4 hover:underline")}
          onClick={() => setCalls(undefined)} data-testid="g1e-live-tools-recheck">{LIVE_TOOLS_RECHECK_TEXT}</button>}
      </>}
      {calls && calls.length === 0 && <span>{LIVE_TOOLS_NONE_TEXT}</span>}
      {seen.length > 0 && <span>{LIVE_TOOLS_LEAD}{" "}{seen.map((c, i) => (
        <span key={`${c.service ?? ""}:${c.tool}`}>{i > 0 && " · "}<span data-testid="g1e-live-tool">{toolCallText(c)}</span></span>
      ))}</span>}
    </div>
  )
}

export function LiveAnswerCard({ question, draftId, questionId, client, draft, runId, sessionId, pinThread, onStarted, onNote, keepGrade = false, stallMs = LIVE_STALL_MS,
  conversationId = null, autoAsk = false, onDone, turn, earlierGrade, answeredRef, onOpenSetup, attach }: LiveAnswerCardProps) {
  // A panel card can stay mounted while its question is saved. Recheck before accepting any later verdict.
  const mode = liveModeFor(draft, questionId)
  const protect = keepGrade || (turn == null && mode !== "try")
  // chat-3r: a card drawn again on a reload comes back with the answer this session already got (live-memory), its
  // verdict read back below; only a card with nothing kept starts blank.
  // A saved question's Ask again slot must not inherit its Try live answer. Keep the original ID on the wire.
  const [cacheKey] = useState(() => keepGrade && (turn ?? 1) === 1 && !earlierGrade ? liveSlotKey(questionId, true) : questionId)
  const [askedAgain, setAskedAgain] = useState(false)
  const [drawnWith] = useState(answeredRef)
  const [answer, setAnswer] = useState<LiveAnswer>(() => {
    // The thread explicitly passes null when it has no matching answer.
    // Standalone cards omit answeredRef and still own their original cache.
    if (drawnWith === null) return IDLE_ANSWER
    const cached = readLiveAnswer(sessionId, cacheKey)
    return cached && (!drawnWith || cached.started?.observation_ref === drawnWith) ? cached : IDLE_ANSWER
  })
  const [readBack, setReadBack] = useState(answer.phase === "done" || !!drawnWith)
  const [readFailed, setReadFailed] = useState(false)
  const reading = readBack && answer.phase === "idle"
  useEffect(() => { rememberLiveAnswer(sessionId, cacheKey, answer) }, [sessionId, cacheKey, answer])
  const abortRef = useRef<(() => void) | null>(null)
  const workspaceHost = useWorkspaceHost()
  const noteRef = useRef(onNote)
  useEffect(() => { noteRef.current = onNote }, [onNote])
  const startedRef = useRef(onStarted)
  useEffect(() => { startedRef.current = onStarted }, [onStarted])
  const doneRef = useRef(onDone)
  useEffect(() => { doneRef.current = onDone }, [onDone])
  // Only a completed answer can be the parent of another turn. A read-back can restore that context,
  // but the conversation advances automatically only after a fresh stream.
  useEffect(() => {
    if (answer.status === "completed" && answer.started?.observation_ref) {
      doneRef.current?.({ ref: answer.started.observation_ref, conversationId: answer.conversationId ?? null })
    }
  }, [answer])
  // chat-3ag: a turn answered before, that this tab kept nothing of, is read back by its ref. chat-3ai: only
  // the ref the card was drawn with (a thread drawn again): an answer it streamed itself keeps its own state, citations
  // and all, and is never read back.
  useEffect(() => {
    if (!reading || readFailed || !drawnWith || !client.answer) return
    let live = true
    client.answer(drawnWith).then((view) => {
      if (!live) return
      if (view.ref !== drawnWith || view.question_id !== questionId) setReadFailed(true)
      else setAnswer(answerOfView(view))
    }, () => { if (live) setReadFailed(true) })
    return () => { live = false }
  }, [reading, readFailed, drawnWith, client, questionId])
  // chat-3x: the watch on the stream; cleared when the card goes away.
  const watchRef = useRef<ReturnType<typeof setTimeout> | null>(null)
  const unwatch = () => { if (watchRef.current) clearTimeout(watchRef.current); watchRef.current = null }
  useEffect(() => () => { abortRef.current?.() }, [])

  const needsParent = turn != null && turn > 1 && !conversationId
  const ask = () => {
    if (abortRef.current || needsParent || reading) return
    setReadBack(false)
    // chat-3ab: a question over the one bound is refused here, in words, with nothing sent.
    if (question.length > QUESTION_MAX_CHARS) {
      setAnswer({ ...IDLE_ANSWER, phase: "error", error: LIVE_TOO_LONG_TEXT })
      return
    }
    pinThread?.()
    setAskedAgain(mode === "again")
    setAnswer(ASKING_ANSWER)
    // chat-3x, the turn's rule: any event, keepalive included (every 15 s), is life. A stream silent for
    // stallMs is given up as dropped, so the card says so with Ask again, never a spinner left turning.
    let over = false
    const end = () => { over = true; unwatch(); abortRef.current = null }
    const watch = () => {
      unwatch()
      watchRef.current = setTimeout(() => {
        if (over) return
        abortRef.current?.()
        setAnswer((s) => droppedLiveAsk(s))
      }, stallMs)
    }
    // Observations are keyed by run + question + repeat. A dropped ask still writes in the background.
    // Isolate first-turn retries and fresh single replays. Follow-ups must stay in the parent's run.
    const fresh = !conversationId && (answer.phase !== "idle" || (protect && turn == null))
    let observation: string | undefined
    const abort = client.stream(
      { question, draft_id: draftId, question_id: questionId, ...(runId && !fresh ? { run_id: runId } : {}), ...(sessionId ? { session_id: sessionId } : {}),
        ...(conversationId ? { conversation_id: conversationId } : {}) },
      liveAskHandlers(
        (e) => {
          if (over) return
          if (e.event === "done" || e.event === "error") end()
          else watch()
          if (e.event === "started") {
            observation = e.data.observation_ref
            startedRef.current?.(e.data)
          }
          if (e.event === "done" && (!observation || observation !== e.data.observation_ref)) {
            setAnswer((s) => droppedLiveAsk(s))
            return
          }
          // Both notes require a stored answer. Only done confirms it, so a mid-stream edit can't flush a pending ref.
          if (LIVE_NOTES.on && e.event === "done") {
            const answerRef = { question_id: questionId, observation_ref: e.data.observation_ref }
            noteRef.current?.({ kind: "live_asked", ...answerRef })
            noteRef.current?.({ kind: "live_answered", ...answerRef, status: e.data.status })
          }
          setAnswer((s) => applyLiveAsk(s, e))
        },
        (refused) => {
          if (over) return
          end()
          setAnswer((s) => droppedLiveAsk(s, refused, question))
        },
        () => { if (!over) watch() },
      ),
    )
    if (!over) {
      abortRef.current = () => { end(); abort() }
      watch()
    }
  }

  // chat-3af: a follow-up or a replayed turn asks as soon as it's shown (once; a card read back never asks again).
  const askRef = useRef(ask)
  useLayoutEffect(() => { askRef.current = ask })
  const continuing = autoAsk && turn != null && turn > 1 && !!conversationId && !readBack && answer.phase === "idle"
  useEffect(() => {
    if (!continuing) return
    // A discarded mount (including Strict Mode's setup/cleanup probe) must never send a live POST.
    let active = true
    queueMicrotask(() => { if (active) askRef.current() })
    return () => { active = false }
  }, [continuing])

  const asking = answer.phase === "asking" || continuing
  const offered = answer.phase === "idle" && !reading && !continuing && !needsParent
  const readable = !!answer.answer?.trim()
  const steps = answer.commentary.filter((text) => text.trim())
  const currentStep = asking && !readable ? steps.pop() : undefined
  const sources = citedSources(answer)
  const ref = answer.phase === "done" ? answer.started?.observation_ref : null
  // The completed personal ask owns this thread. Never use an earlier turn, a citation or a run's asking group.
  const thread = answer.conversationId
  const threadHref = ref && answer.status === "completed" && answer.started?.question_id === questionId && workspaceHost
    && typeof thread === "string" && /^[A-Za-z0-9_-]{1,128}$/.test(thread)
    ? safeHref(`https://${workspaceHost}/one/chat/threads/${thread}`) : null
  const judging = useRef<HTMLDivElement>(null)
  const titleId = useId()
  const questionLabel = useId()
  const disclosureId = useId()
  return (
    <section className={cn("min-w-0 space-y-3 border border-default bg-surface p-3 [overflow-wrap:anywhere] sm:p-4", RADIUS.card)}
      aria-labelledby={`${titleId} ${questionLabel}`} aria-busy={asking || undefined} data-testid="g1e-live-answer" data-turn={turn}>
      <header className="space-y-1">
        <div className="flex flex-wrap items-center justify-between gap-x-3 gap-y-1">
          <h3 id={titleId} className={cn(TYPE.chatBase, "flex flex-wrap items-center gap-x-2 gap-y-1 font-semibold text-primary")}>
            <MessagesSquare className="size-4 text-accent" aria-hidden />
            {turn != null && <span className={cn(TYPE.small, "font-medium text-muted")}>{turnText(turn)}</span>}
            {offered ? "Ready to ask Genie One" : "Genie One · as you"}
          </h3>
          {threadHref && <a href={threadHref} target="_blank" rel="noopener noreferrer"
            aria-label="Open in Genie One (new tab)" data-testid="g1e-live-thread"
            className={cn(TYPE.small, FIELD_FOCUS, "inline-flex min-h-8 items-center gap-1 font-medium text-accent underline-offset-4 hover:underline")}>
            Open in Genie One <ExternalLink className="size-3.5" aria-hidden />
          </a>}
        </div>
        <p id={questionLabel} className={cn(TYPE.body, "whitespace-pre-wrap font-medium text-primary")}>{question}</p>
        {earlierGrade && (
          <span data-testid="g1e-live-earlier-grade" data-grade={earlierGrade}>
            {earlierGrade === "none"
              ? <span className={cn(TYPE.small, "text-muted")}>{EARLIER_GRADE_TEXT.none}</span>
              : <StatusPill {...ANSWER_STATE_DISPLAY[earlierGrade]} word={EARLIER_GRADE_TEXT[earlierGrade]} />}
          </span>
        )}
      </header>

      {offered && (
        <div className="flex flex-wrap items-center gap-3">
          <p id={disclosureId} className={cn(TYPE.chatDetail, "min-w-0 flex-1 basis-72 text-secondary")} data-testid="g1e-live-first-ask">{LIVE_FIRST_ASK_TEXT}</p>
          <Button type="button" size="sm" className="g1e-write-primary h-9 shadow-none motion-reduce:transition-none" aria-describedby={`${questionLabel} ${disclosureId}`}
            onClick={ask} data-testid="g1e-live-ask">{LIVE_ASK_TEXT}</Button>
        </div>
      )}

      {reading && (readFailed || !client.answer ? (
        <div className="flex flex-wrap items-center gap-2">
          <p role="alert" className={cn(TYPE.small, "text-danger-foreground")}>Couldn't load this answer.</p>
          {client.answer && <Button type="button" variant="secondary" size="sm" onClick={() => setReadFailed(false)}
            data-testid="g1e-live-read-retry">Retry loading</Button>}
        </div>
      ) : <p className={cn(TYPE.small, "text-secondary")}>Loading answer…</p>)}
      {needsParent && !reading && answer.phase === "idle" && (
        <p className={cn(TYPE.small, "text-secondary")}>This turn needs the previous answer's conversation before it can continue.</p>
      )}

      {answer.started?.contamination.possibly && (
        <p className={cn(TYPE.small, "border-l-2 border-warning pl-2 text-secondary")} role="note" data-testid="g1e-live-contaminated">
          {LIVE_CONTAMINATED_TEXT}
        </p>
      )}

      {asking && !readable && (
        <p className={cn(TYPE.body, "flex items-start gap-2 text-secondary")} aria-live="off" data-testid={currentStep ? "g1e-live-commentary" : undefined}>
          <Loader2 className="mt-0.5 size-4 shrink-0 animate-spin text-accent motion-reduce:animate-none" aria-hidden />
          {currentStep ?? LIVE_WORKING_TEXT}
        </p>
      )}

      {/* chat-3s: a screen reader hears the answer once, when it's done (never token by token); a card read back on a
          reload says nothing new. The region is there from the start, so the one change is announced. */}
      <p className="sr-only" role="status" data-testid="g1e-live-announce">
        {/* chat-3aj (W7): "Genie One answered" and the headline only; the rest is on the page. */}
        {answer.status === "completed" && !readBack && answer.answer ? `${LIVE_ANSWERED_TEXT} ${spokenHeadline(answer.answer)}` : ""}
      </p>
      {ref && <button type="button" className={cn(TYPE.small, FIELD_FOCUS, "sr-only text-accent focus:not-sr-only")}
        onClick={() => judging.current?.focus()} data-testid="g1e-live-skip-evidence">Skip to answer grading</button>}
      {answer.status === "incomplete" && <p className={cn(TYPE.small, "border-l-2 border-warning pl-2 text-secondary")} role="status">{LIVE_INCOMPLETE_TEXT}</p>}
      {readable && answer.answer && (
        <div className="min-w-0 max-w-full" data-testid="g1e-live-final" aria-live="off">
          {/* chat-3ai (lane B25, C1): the footer's Pages and snippets link by the answer's own citations (EL-1). */}
          <Markdown text={answer.answer} className="text-primary" citations={answer.citations} workspaceHost={workspaceHost} readableNumbers />
        </div>
      )}

      {(sources.length > 0 || answer.status === "completed") && <Sources sources={sources} />}
      {ref && answer.status === "completed" && (
        <ToolsUsed key={ref} observationRef={ref} read={client.answer} initial={answer.toolCalls} />
      )}
      {steps.length > 0 && (
        <details className={cn(TYPE.small, "text-muted")} data-testid="g1e-live-steps">
          <summary className={cn("w-fit cursor-pointer py-1 hover:text-secondary", FIELD_FOCUS)}>{asking && !readable ? "Earlier steps" : LIVE_STEPS_TEXT}</summary>
          <ol className="mt-1 space-y-1 pl-4">{steps.map((t, i) => <li key={i}>{t}</li>)}</ol>
        </details>
      )}

      {(answer.phase === "error" || answer.phase === "dropped") && (
        <div className={cn("flex flex-wrap items-center gap-3 border border-danger/30 bg-danger/10 px-3 py-2.5", RADIUS.control)}>
          <p className={cn(TYPE.small, "min-w-0 flex-1 text-danger-foreground")} role="alert" data-testid="g1e-live-error"
            data-phase={answer.phase} data-status={answer.refusedStatus}>
            {/* chat-3r: the error's words are plain (never the server's raised text); Ask again is beside them. */}
            {answer.phase === "error" ? plainStreamWords(answer.error, LIVE_FAILED_TEXT) : LIVE_DROPPED_TEXT}
          </p>
          <Button type="button" size="sm" variant="outline" disabled={needsParent} onClick={ask} data-testid="g1e-live-ask-again">{LIVE_ASK_AGAIN_TEXT}</Button>
        </div>
      )}

      {ref && (
        <div ref={judging} role="group" aria-label="Answer grading" tabIndex={-1} className={cn("scroll-mt-4", FIELD_FOCUS)}>
          <AnswerJudging observationRef={ref} client={client} draft={draft} draftId={draftId} question={question}
            questionId={questionId} cited={sources} onNote={onNote}
            allowReplacement={askedAgain && mode === "again" && turn == null && !readBack && answer.status === "completed" && readable
              && answer.started?.question_id === questionId}
            onAskAgain={needsParent ? undefined : ask} keepGrade={protect} readBack={readBack}
            onOpenSetup={onOpenSetup} gradeNext answerText={answer.answer} attach={attach} key={ref} />
        </div>
      )}
    </section>
  )
}
