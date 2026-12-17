/**
 * C3W6 a run's answers in the chat, under the agent's message that read them (run_results). Each
 * question shows its answer in Screens' words. Under each ask of it are the sources it cited and the user's own buttons
 * (AnswerJudging, the live card's): Right and Wrong on the verdict route (api 1.92: anyone who may see the run may
 * judge its answers, one verdict each, read back), and Fix sources and Fix facts as draft edits.
 *
 * The answer is named {run_id}:{question_id}:{repeat}. The run is read through the reader Screens uses. A redacted
 * question shows no buttons. Type, radius and font come only from the shared tokens and components.
 */
import { useRef, useState } from "react"
import { StatusPill } from "@/components/genie-one-eval/v2/shell/visual"
import { built, useLoad } from "@/components/genie-one-eval/v2/results/useLoad"
import { RADIUS, TYPE } from "@/components/genie-one-eval/v2/shell/visual-tokens"
import { AnswerSources } from "@/components/genie-one-eval/v2/questions/AnswerSources"
import { LazyMarkdown as Markdown } from "@/components/agent-runtime/chat-ui/LazyMarkdown"
import { Button } from "@/components/ui/button"
import { getGenieOneEvalRun, getGenieOneEvalRunQuestion } from "@/lib/api"
import { OUTCOME_LABEL, checkLabel, isTerminalStatus, namesASource } from "@/lib/genie-one-eval"
import {
  ANSWER_CHECK, ANSWER_STATE_DISPLAY, answerStateOf, calculationMatched, finalAnswerOf, referenceFigure, resultLabel, yourVerdicts,
} from "@/lib/genie-one-eval-questions"
import { RUN_STATUS_DISPLAY } from "@/lib/genie-one-eval-v2"
import { cn } from "@/lib/utils"
import type { ChatNote, RunDetail } from "@/types"
import { AnswerJudging } from "./AnswerJudging"
import { runAnswerRef, type LiveAskClient } from "./live-ask"
import { messageRunLabel } from "./message-actions"
import type { DraftActions } from "./useDraft"
import { RUN_ANSWERS_READING_TEXT, RUN_ANSWERS_TITLE, RUN_ANSWERS_UNREADABLE_TEXT, NO_ANSWER_TEXT, OPEN_QUESTION_TEXT, TRY_AGAIN_TEXT, openQuestionLabel,
  AI_VERDICT_LABEL, CITED_LEAD, YOUR_VERDICT_LABEL, askText, checksText, citedText } from "./chat-copy"
import { CitationList } from "@/components/genie-one-eval/CitationLabel"
import { useWorkspaceHost } from "@/hooks/useWorkspaceHost"
import { SavedGrade } from "@/components/genie-one-eval/v2/questions/SavedGrade"

/** One run question: its sources and checks, then each ask's own answer with the user's buttons. */
function RunQuestion({ runId, q, stopped, client, draft, onNote, onForbidden, onOpen }: {
  runId: string
  q: RunDetail["questions"][number]
  stopped: boolean
  client: Pick<LiveAskClient, "verdict" | "current">
  draft: DraftActions
  onNote: (note: ChatNote) => void
  onForbidden: () => void
  onOpen?: () => void
}) {
  const [verdicts, setVerdicts] = useState<Readonly<Record<number, "right" | "wrong" | null>>>({})
  const gradesRef = useRef<HTMLParagraphElement>(null)
  const judged = answerStateOf(q, stopped)
  // The person's own verdict is the outcome on screen, the judges' beside it (the shared rule).
  const yours = yourVerdicts(runId, q.repeats.map(({ repeat }) => ({
    ref: runAnswerRef(runId, q.question_id, repeat), verdict: verdicts[repeat] ?? null,
  }))).get(q.question_id) ?? "none"
  const outcome = finalAnswerOf(judged, yours)
  const runLabel = resultLabel(q, ANSWER_STATE_DISPLAY[judged].word)
  const display = ANSWER_STATE_DISPLAY[outcome.state]
  // RM1 (api 1.111): the grade given at save is the person's grade; with none saved (null, or a backend before
  // 1.111), it's their verdict on this run's answers.
  const grade = q.saved_grade?.verdict ?? (yours === "right" || yours === "wrong" ? yours : null)
  const header = (
    <div className="flex flex-wrap items-center gap-2">
      <p className="min-w-0 flex-1 break-words text-primary">{q.question}</p>
      <StatusPill {...display} word={outcome.by === "you" ? display.word : runLabel} />
      {onOpen && (
        <Button size="sm" variant="outline" aria-label={openQuestionLabel(q.question)} onClick={onOpen} data-testid="g1e-run-answer-open">
          {OPEN_QUESTION_TEXT}
        </Button>
      )}
    </div>
  )
  if (q.redaction) return header
  const grades = (
    <p ref={gradesRef} className={cn(TYPE.small, "flex flex-wrap items-center gap-2 text-secondary")} data-testid="g1e-run-answer-grades"
      data-judges={judged} data-grade={grade ?? ""}>
      <span>{YOUR_VERDICT_LABEL}: {yours === "varied" ? "Mixed" : yours === "none" ? "—" : ANSWER_STATE_DISPLAY[yours].word}</span>
      <span>{AI_VERDICT_LABEL}: {runLabel}</span>
      <SavedGrade result={q} testId="g1e-run-answer" onConfirm={q.repeats.length ? () => {
        const verdict = gradesRef.current?.closest("[data-testid='g1e-run-answer']")
          ?.querySelector<HTMLElement>("[data-testid='g1e-live-right']")
        verdict?.scrollIntoView?.({ block: "center" })
        verdict?.focus()
      } : undefined} />
    </p>
  )
  return <>{header}{grades}<RunQuestionBody runId={runId} q={q} client={client} draft={draft} onNote={onNote} onForbidden={onForbidden}
    onVerdict={(repeat, v) => setVerdicts((s) => (s[repeat] === v ? s : { ...s, [repeat]: v }))} /></>
}

function RunQuestionBody({ runId, q, client, draft, onNote, onForbidden, onVerdict }: {
  runId: string
  q: RunDetail["questions"][number]
  client: Pick<LiveAskClient, "verdict" | "current">
  draft: DraftActions
  onNote: (note: ChatNote) => void
  onForbidden: () => void
  onVerdict: (repeat: number, verdict: "right" | "wrong" | null) => void
}) {
  const [load, retry] = useLoad(`${runId}:${q.question_id}`, () => getGenieOneEvalRunQuestion(runId, q.question_id), onForbidden)
  const detail = load.status === "ready" && !load.data.redaction && (load.data.run_id == null || load.data.run_id === runId)
    && (load.data.question_id == null || load.data.question_id === q.question_id) ? load.data : null
  const matched = calculationMatched(q)
  const checks = checksText(q.checks.map((c) => ({
    label: matched && c.check_id === ANSWER_CHECK ? "Calculation" : checkLabel(c.check_id),
    outcome: OUTCOME_LABEL[c.outcome] ?? c.outcome,
  })))
  const figure = matched && detail?.run_id === runId && detail.question_id === q.question_id ? referenceFigure(detail) : null
  const once = q.repeats.length === 1
  const workspaceHost = useWorkspaceHost()
  const answerOf = (repeat: number) => {
    if (!detail) return null
    const answer = detail.repeats?.find((o) => o.repeat === repeat)?.final_answer
    // chat-3ai: the footer's Pages and snippets link by this ask's own citations.
    const citations = q.repeats.find((r) => r.repeat === repeat)?.citations ?? []
    return answer
      ? <Markdown text={answer} className="text-primary" citations={citations} workspaceHost={workspaceHost} />
      : <p className={cn(TYPE.small, "text-muted")}>{NO_ANSWER_TEXT}</p>
  }
  // The answer first. Asked once, its answer leads, then the question's sources and checks; asked more than
  // once, the question's sources and checks lead, then each ask's own answer.
  return (
    <>
      {load.status === "loading" && <p className={cn(TYPE.small, "text-muted")}>Reading the answer and sources…</p>}
      {!detail && load.status !== "loading" && (
        <p className={cn(TYPE.small, "flex flex-wrap items-center gap-2 text-secondary")}>
          Couldn't read the answer and sources.
          {load.status !== "not_built" && <Button size="sm" variant="outline" onClick={retry}>{TRY_AGAIN_TEXT}</Button>}
        </p>
      )}
      {once && <div data-testid="g1e-run-answer-text">{answerOf(q.repeats[0].repeat)}</div>}
      {matched && detail && detail.review_step !== "review_sources" && (
        <p className={cn(TYPE.small, "text-secondary")}>
          {figure && <>Reference calculation: {figure}. </>}
          <strong>Check the final figure.</strong> The calculation alone doesn’t confirm the answer.
        </p>
      )}
      {detail?.sources && <AnswerSources sources={detail.sources} compact />}
      {checks && <p className={cn(TYPE.small, "text-secondary")} data-testid="g1e-run-answer-checks">{checks}</p>}
      {q.repeats.map((r) => {
        const cited = (r.citations ?? []).filter(namesASource)
        return (
          <div key={r.repeat} className="space-y-1" data-testid="g1e-run-answer-ask" data-repeat={r.repeat}>
            {!once && <p className={cn(TYPE.small, "font-medium text-secondary")}>{askText(r.repeat, q.repeats.length)}</p>}
            {!once && answerOf(r.repeat)}
            {/* The sources block above already says what a single ask cited. */}
            {!(detail?.sources && once) && (
              // Each cited source through the shared CitationLabel: a web one names its site's host,
              // marked external, and a workspace object links only on the workspace's own host.
              <CitationList citations={cited} lead={CITED_LEAD} empty={citedText([])} className={cn(TYPE.small, "text-secondary")}
                testId="g1e-run-answer-cited" />
            )}
            <AnswerJudging observationRef={runAnswerRef(runId, q.question_id, r.repeat)} client={client} draft={draft}
              questionId={q.question_id} question={q.question} cited={cited} readBack onNote={onNote} onVerdict={(v) => onVerdict(r.repeat, v)}
              answerText={detail?.repeats?.find((o) => o.repeat === r.repeat)?.final_answer ?? null} />
          </div>
        )
      })}
    </>
  )
}

/** A run question opened in Chat's question workspace: the run as read here, and the question. */
export interface OpenedQuestion {
  detail: RunDetail
  questionId: string
}

export function RunAnswers({ runId, questionId, client, draft, onNote, onForbidden, onOpenQuestion }: {
  runId: string
  /** The one question the agent read, or null for them all. */
  questionId: string | null
  client: Pick<LiveAskClient, "verdict" | "current">
  draft: DraftActions
  onNote: (note: ChatNote) => void
  onForbidden: () => void
  onOpenQuestion?: (open: OpenedQuestion) => void
}) {
  const [load, reload] = useLoad(runId, () => built(getGenieOneEvalRun(runId)), onForbidden)
  // Run results can arrive before the draft on restore. Bind once: another draft can also have a "q1".
  const [draftId, setDraftId] = useState(draft.draft?.draft_id)
  if (!draftId && draft.draft) setDraftId(draft.draft.draft_id)
  if (load.status === "loading") return <p className={cn(TYPE.small, "text-muted")} role="status">{RUN_ANSWERS_READING_TEXT}</p>
  if (load.status !== "ready" || load.data.run.run_id !== runId || !isTerminalStatus(load.data.run.status)) {
    // A failed read is never a dead end: read it again here (the run stays open in Screens too).
    return (
      <p className={cn(TYPE.small, "flex flex-wrap items-center gap-2 text-secondary")} data-testid="g1e-run-answers-unreadable">
        {RUN_ANSWERS_UNREADABLE_TEXT}
        <Button size="sm" variant="outline" onClick={reload} data-testid="g1e-run-answers-retry">{TRY_AGAIN_TEXT}</Button>
      </p>
    )
  }
  const detail = load.data
  const { run } = detail
  const sameTarget = (!draft.saved || draft.saved.ref === run.question_set_ref)
    && (!run.benchmark_id || run.benchmark_id === (draft.savedTarget?.benchmarkId ?? draft.draft?.benchmark_id))
    && (run.benchmark_version == null || run.benchmark_version === (draft.savedTarget?.version ?? draft.draft?.base_version))
  const editable = sameTarget && !draft.retryRead && draft.draft?.draft_id === draftId ? draft : { ...draft, draft: null }
  const stopped = run.status === "failed" || run.status === "cancelled"
  const questions = detail.questions.filter((q) => questionId == null || q.question_id === questionId)
  return (
    <section className={cn("min-w-0 space-y-2 border border-default px-3 py-2.5 [overflow-wrap:anywhere]", RADIUS.control)} aria-label={RUN_ANSWERS_TITLE}
      data-testid="g1e-run-answers">
      <h3 className={cn(TYPE.small, "font-medium text-secondary")}>
        {RUN_ANSWERS_TITLE} · {messageRunLabel(run)} · {RUN_STATUS_DISPLAY[run.status].word}
      </h3>
      {!questions.length && <p className={cn(TYPE.small, "text-secondary")}>
        {questionId ? "This question isn't in the run's results." : "No questions were returned for this run."}
      </p>}
      <ol className="space-y-4">
        {questions.map((q) => (
          <li key={q.question_id} className="space-y-2" data-testid="g1e-run-answer" data-question-id={q.question_id}>
            <RunQuestion runId={runId} q={q} stopped={stopped} client={client} draft={editable} onNote={onNote} onForbidden={onForbidden}
              onOpen={onOpenQuestion && !q.redaction ? () => onOpenQuestion({ detail, questionId: q.question_id }) : undefined} />
          </li>
        ))}
      </ol>
    </section>
  )
}
