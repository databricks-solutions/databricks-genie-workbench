import { useEffect, useId, type ReactNode } from "react"
import { checkLabel, checkReasonText, rowsDecided } from "@/lib/genie-one-eval"
import { conversationVerdictText, turnLabel } from "@/lib/genie-one-eval-conversation"
import { checksInOrder, GROUND_TRUTH_LABELS } from "@/lib/genie-one-eval-questions"
import { cn } from "@/lib/utils"
import type { CheckOutcome, CheckOutcomeValue, CheckScore, ConversationTurn, ConversationVerdict, ObservationView, QuestionDetail } from "@/types"
import { CitationLabel } from "../../CitationLabel"
import { ANSWER_BLOCKS, Markdown } from "../Markdown"
import { TermText } from "../shell/Term"
import { StatusPill } from "../shell/visual"
import { RADIUS, TYPE } from "../shell/visual-tokens"
import { AnswerSources } from "./AnswerSources"
import { displaySafeAiReviewerNote, isReviewerCheck } from "./reviewer-note"
import { SavedGrade } from "./SavedGrade"
import { sourceWords } from "./source-words"
import { failureSentence } from "./whats-wrong"

const METHODS = { exact: "Exact check", ai: "AI review", human: "Human review", decision: "Decision rule" }

export function CheckStatus({ outcome }: { outcome: CheckOutcomeValue }) {
  if (outcome === "pass") return <StatusPill tone="right" icon="✓" word={<TermText>Pass</TermText>} />
  if (outcome === "fail") return <StatusPill tone="wrong" icon="✕" word={<TermText>Fail</TermText>} />
  return <StatusPill tone="neutral" icon="?" word={<TermText>Not evaluable</TermText>} />
}

// Only this module can attach a gated note. Raw checks (including conversation turns) are JSON.
const reviewedNote = Symbol("reviewedNote")
type CheckItem = CheckOutcome & Partial<Pick<CheckScore, "grader_kind">> & {
  [reviewedNote]?: string | null
  noteKey?: string
}

function checkExplanation(c: CheckItem, decided: boolean) {
  const review = isReviewerCheck(c.check_id)
  const evidence = !review && c.object != null ? { object: c.object } : null
  const why = checkReasonText(c.check_id, c.reason, evidence, { rowsDecided: decided })
  // Unknown codes are echoed verbatim. Combined and conversation checks may omit grader_kind.
  if (!review || (why && why !== c.reason)) return why
  if (c.outcome !== "fail" || (c.grader_kind && c.grader_kind !== "ai")) return null
  if (c.check_id === "context_sufficiency") return "The AI review found too little context to answer the question."
  return failureSentence({ ...c, reason: null })
}

export function CheckList({ checks }: { checks: readonly CheckItem[] }) {
  if (checks.length === 0) return <p className={cn("text-secondary", TYPE.small)}>Not graded.</p>
  const decided = rowsDecided(checks)
  return (
    <ul className="mt-1 space-y-1">
      {checks.map((c) => {
        const why = checkExplanation(c, decided)
        return (
          <li key={c.check_id} className="flex flex-wrap items-center gap-2" data-testid="g1e-ws-check" data-check={c.check_id} data-outcome={c.outcome}>
            <span className="min-w-[5.5rem] text-secondary">{checkLabel(c.check_id)}</span>
            <CheckStatus outcome={c.outcome} />
            {c.grader_kind && <span className={cn(TYPE.small, "text-secondary")}>{METHODS[c.grader_kind] ?? "Method unavailable"}</span>}
            {why && <span className={cn("text-muted", TYPE.small)}>{why}</span>}
            {c[reviewedNote] && (
              <details
                key={c.noteKey ?? c.check_id}
                className={cn("basis-full pl-2", TYPE.small)}
                data-testid="g1e-ai-reviewer-note"
                data-check={c.check_id}
              >
                <summary className="cursor-pointer text-accent">AI reviewer note (not verified)</summary>
                <p className="mt-1 break-words border-l-2 border-default pl-2 text-secondary" data-testid="g1e-ai-reviewer-note-text">
                  {c[reviewedNote]}
                </p>
              </details>
            )}
          </li>
        )
      })}
    </ul>
  )
}

/** A single attempt usually repeats the question's checks. Keep the method and any distinct evidence. */
export function QuestionCheckLists({ detail, observation }: { detail: QuestionDetail; observation?: ObservationView | null }) {
  const multiple = detail.repeats.length > 1
  const scores = observation?.scores.filter((s) => s.repeat === observation.repeat) ?? []
  const shared = new Map<string, CheckScore>()
  const attempt: CheckItem[] = []
  const repeatKey = observation?.repeat ?? 0
  for (const score of scores) {
    const same = !multiple && detail.checks.some((c) =>
      c.check_id === score.check_id && c.outcome === score.outcome && c.reason === score.reason)
    if (same) shared.set(score.check_id, score)
    else {
      attempt.push({
        ...score,
        [reviewedNote]: displaySafeAiReviewerNote(score, { detail, observation }),
        noteKey: `${repeatKey}:${score.check_id}`,
      })
    }
  }
  const combined: CheckItem[] = detail.checks.map((c) => {
    const merged = shared.get(c.check_id)
    return {
      ...c,
      grader_kind: merged?.grader_kind,
      [reviewedNote]: displaySafeAiReviewerNote(merged, { detail, observation }),
      noteKey: `${repeatKey}:${c.check_id}`,
    }
  })
  return <>
    {observation && (multiple || attempt.length > 0) && <>
      <h3 className={TYPE.h4}>{multiple ? `Try ${observation.repeat}` : "Answer checks"}</h3>
      <CheckList checks={checksInOrder(attempt)} />
      <h3 className={cn(TYPE.h4, "mt-2")}>{multiple ? "Across attempts" : "Overall"}</h3>
    </>}
    <CheckList checks={checksInOrder(combined)} />
  </>
}

/** One verdict for the conversation, with the context in order and direct links to the failed turns. */
export function ConversationTurns({ turns, verdict, initialTurn = null, initialRepeat, explain, linkedSection }: {
  turns: readonly ConversationTurn[]
  verdict?: ConversationVerdict | null
  initialTurn?: number | null
  initialRepeat?: number | null
  linkedSection?: "answer" | "sources" | "ground_truth" | null
  explain?: (repeat: number, turn: number) => ReactNode
}) {
  const id = useId()
  useEffect(() => {
    if (initialTurn == null || linkedSection) return
    const target = document.getElementById(`${id}-${initialTurn}${initialRepeat == null ? "" : `-${initialRepeat}`}`)
    target?.scrollIntoView?.({ block: "nearest" })
    target?.focus()
  }, [id, initialTurn, initialRepeat, linkedSection])
  const ordered = [...turns].sort((a, b) => a.turn - b.turn)
  const failed = ordered.filter(t => t.outcome === "fail")
  const first = failed[0]
  const supported = first && verdict?.wrong_turns.includes(first.turn) &&
    ordered.slice(0, first.turn).every((t, i) => t.turn === i + 1 && (t === first || t.outcome === "pass")
      && t.repeats.length > 0 && t.repeats.every(r => r.status === "completed"))
  return (
    <div className="space-y-2" data-testid="g1e-ws-conversation">
      <div className="flex flex-wrap items-center gap-2">
        {verdict && <span className="font-medium text-primary" data-testid="g1e-ws-conversation-verdict">{conversationVerdictText(verdict)}</span>}
        {failed.map((t) => (
          <button key={t.turn} type="button" className="text-accent hover:underline"
            data-testid={t === first && supported ? "g1e-first-miss" : undefined}
            onClick={() => document.getElementById(`${id}-${t.turn}`)?.focus()}>Review turn {t.turn}</button>
        ))}
      </div>
      {supported && failed.length > 1 && <p className="text-secondary">Turn {first.turn} is the first recorded miss. Later answers may rely on it.</p>}
      {turns.length === 0 && <p className="text-secondary">Turn details are unavailable.</p>}
      <ol className="space-y-2">
        {ordered.map((t) => {
          const facts = t.ground_truth?.expected_facts ?? []
          const section = initialTurn === t.turn ? linkedSection : null
          const exactSources = section === "sources" && t.sources && (initialRepeat == null || t.sources.repeat === initialRepeat)
          return (
            <li key={t.turn} id={`${id}-${t.turn}`} tabIndex={-1}
              className={cn("space-y-2 border border-default p-3 data-[review-target]:ring-2 data-[review-target]:ring-accent", RADIUS.control)}
              data-review-target={section === "answer" && initialRepeat == null ? "answer" : undefined}
              data-testid="g1e-ws-turn" data-turn={t.turn} data-outcome={t.outcome}>
              <div className="flex flex-wrap items-center gap-2">
                <h3 className={TYPE.h3} data-testid="g1e-ws-turn-question">{turnLabel(t.turn)} · {t.question}</h3>
                <CheckStatus outcome={t.outcome} />
                {t.saved_grade && <SavedGrade result={{ saved_grade: t.saved_grade, disagrees: t.disagrees === true }} testId="g1e-ws-turn" />}
              </div>
              <div className="@container">
                <div className="grid gap-3 @lg:grid-cols-2">
                  <div className="min-w-0 space-y-1 data-[review-target]:ring-2 data-[review-target]:ring-accent"
                    data-review-target={section === "ground_truth" ? "ground_truth" : undefined} data-testid="g1e-ws-turn-ground-truth">
                    <h4 className={TYPE.h4}>{GROUND_TRUTH_LABELS.answer}</h4>
                    {t.ground_truth?.expected_answer && <Markdown text={t.ground_truth.expected_answer} headingLevel={4} collapseAfter={ANSWER_BLOCKS} />}
                    {facts.length > 0 && <p>{GROUND_TRUTH_LABELS.facts}: {facts.join("; ")}</p>}
                    {t.expected_sources.length > 0 && <p className="text-secondary">{GROUND_TRUTH_LABELS.sources}: {t.expected_sources.map((s) => sourceWords({ ...s, label: null })).join(", ")}</p>}
                    {!t.ground_truth?.expected_answer && !facts.length && !t.expected_sources.length && <p className="text-secondary">Not recorded.</p>}
                  </div>
                  <div className="min-w-0 space-y-1">
                    <h4 className={TYPE.h4}>Genie One's answer</h4>
                    {t.repeats.length === 0 ? <p className="text-secondary">No attempt recorded for this turn.</p> : t.repeats.map((r) => (
                      <div key={r.repeat} id={`${id}-${t.turn}-${r.repeat}`} tabIndex={-1}
                        className="space-y-1 data-[review-target]:ring-2 data-[review-target]:ring-accent"
                        data-review-target={section === "answer" && initialRepeat === r.repeat ? "answer" : undefined}
                        data-testid="g1e-ws-turn-answer" data-repeat={r.repeat}>
                        {t.repeats.length > 1 && <p className={cn("text-muted", TYPE.small)}>Session {r.repeat}</p>}
                        {r.status !== "completed" && <p className="text-secondary">{r.status === "incomplete" ? "This turn didn't finish." : "This turn failed."}</p>}
                        {r.final_answer ? <Markdown text={r.final_answer} headingLevel={4} citations={r.citations} collapseAfter={ANSWER_BLOCKS} />
                          : <p className="text-secondary">No answer text was recorded.</p>}
                        {r.citations.length > 0 && <p className={cn("text-secondary", TYPE.small)} data-testid="g1e-ws-turn-cited">
                          <span className="text-muted">Cited: </span>
                          {r.citations.map((c, i) => <span key={`${c.kind}:${c.ref}`}>{i > 0 && ", "}<CitationLabel citation={c} /></span>)}
                        </p>}
                        {r.status === "completed" && !r.error && t.turn > 0 && r.repeat > 0 && explain?.(r.repeat, t.turn)}
                      </div>
                    ))}
                  </div>
                </div>
              </div>
              {section === "sources" && !exactSources && <p role="status">Source details for this selection are unavailable.</p>}
              <details data-testid="g1e-ws-turn-checks" open={exactSources || undefined}
                className="data-[review-target]:ring-2 data-[review-target]:ring-accent"
                data-review-target={exactSources ? "sources" : undefined}>
                <summary className="cursor-pointer">How we checked this turn</summary>
                <CheckList checks={t.checks} />
                {t.sources && <AnswerSources sources={t.sources} title={t.sources.repeat == null ? "Sources" : `Sources · Try ${t.sources.repeat}`} compact />}
              </details>
            </li>
          )
        })}
      </ol>
    </div>
  )
}
