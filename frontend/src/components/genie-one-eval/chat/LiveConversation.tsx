/**
 * chat-3af (ADR-113 increment 4): a conversation held live in Chat.
 *
 * Turn 1 is a draft question's live card. Once Genie One has answered and its answer names the conversation
 * (request aa), the person can ask a follow-up in the same Genie One conversation, as its own turn, graded Right or
 * Wrong as any answer is. With two turns or more, save attaches the remaining turns to the draft question,
 * each turn's answer ref in the order asked, and the goal. The core reads every turn's verdict
 * back and sets its ground truth; Chat grades nothing.
 *
 * A saved conversation asked again replays its turns in order in one live conversation, each turn asking as
 * soon as the one before it has answered, with that turn's earlier grade beside the new answer. A replayed turn's
 * verdict is feedback only (keepGrade): the saved grades stay the ground truth.
 *
 * Type, radius and font come only from the shared tokens and components.
 */
import { useContext, useEffect, useId, useRef, useState } from "react"
import { readThread, rememberThread, type KeptTurn } from "./thread-memory"
import { Button } from "@/components/ui/button"
import { RADIUS, TYPE } from "@/components/genie-one-eval/v2/shell/visual-tokens"
import { cn } from "@/lib/utils"
import type { DraftTurn } from "@/types"
import { LiveAnswerCard, type LiveAnswerCardProps } from "./LiveAnswerCard"
import { PinLiveSlot } from "./live-slot-context"
import { CONVERSATION_TURNS_MAX, CONVERSATION_TURNS_MIN, GOAL_MAX_CHARS, isGraded, turnGradeOf, turnQuestionId } from "./conversation"
import { FIELD_FOCUS } from "./field-focus"
import { QUESTION_MAX_CHARS } from "./live-ask"
import {
  CONVERSATION_GOAL_LABEL, CONVERSATION_GOAL_PLACEHOLDER, CONVERSATION_SAVED_TEXT, FOLLOW_UP_PLACEHOLDER,
  FOLLOW_UP_TEXT, conversationLimitText, saveConversationHelp,
} from "./chat-copy"

interface Turn extends KeptTurn {
  // Deliberately not persisted. Only the current user action may initiate or advance a live stream.
  state: "waiting" | "auto" | "started" | "complete"
  conversationId: string | null
}

type ConversationProps = Omit<LiveAnswerCardProps, "turn" | "autoAsk" | "conversationId" | "onDone" | "earlierGrade" | "pinThread"> & {
  /** A saved conversation's turns, asked again in order; absent, a conversation held as the person goes. */
  replay?: readonly DraftTurn[]
}

export function LiveConversation(props: ConversationProps) {
  const identity = JSON.stringify([props.sessionId, props.draftId, props.questionId, props.question])
  return <Offer key={identity} {...props} />
}

function Offer(props: ConversationProps) {
  // Saving can protect grades or add turns to the draft. Neither changes what was asked.
  const pinSlot = useContext(PinLiveSlot)
  const [started, setStarted] = useState<Pick<ConversationProps, "keepGrade" | "replay"> | null>(null)
  const origin = started ?? props
  const thread = `${props.questionId}.${origin.replay ? "replay" : origin.keepGrade ? "again" : "held"}`
  const pinThread = () => {
    pinSlot?.()
    setStarted((previous) => previous ?? { keepGrade: props.keepGrade, replay: props.replay })
  }
  // The mode the conversation started in, not today's: a save mid-conversation turns props.keepGrade on (the question is
  // now in the saved benchmark), and the turns already held must still attach to the draft.
  return <Thread key={thread} {...props} thread={thread} replay={origin.replay} keepGrade={origin.keepGrade} pinThread={pinThread} />
}

function Thread({ replay, thread, ...card }: ConversationProps & { thread: string; pinThread: () => void }) {
  // chat-3ag: the thread kept for this chat session, drawn again after a reload: each turn's answer is read
  // back by its ref, and the thread goes on from the last one's conversation.
  const [kept] = useState(() => {
    const stored = readThread(card.sessionId, thread)
    if (!stored) return null
    // An edit can retain the ID but change the question. An obsolete answer,
    // even one cached in this tab, isn't the answer to that new wording.
    if (replay) return stored.turns.every((turn, i) => turn.question === replay[i]?.question) ? stored : null
    const first = stored.turns[0]
    return first.questionId === card.questionId && first.question === card.question ? stored : null
  })
  // This held conversation's key, so its turns' ids (and the answers kept for a reload) are its own.
  const [key] = useState(() => kept?.key ?? Math.random().toString(36).slice(2, 8))
  const [turns, setTurns] = useState<Turn[]>(() => kept?.turns.map((t) => ({ ...t, state: "waiting" as const, conversationId: null })) ?? [{
    question: replay?.[0]?.question ?? card.question,
    questionId: replay ? turnQuestionId(card.questionId, key, 1) : card.questionId,
    ref: null, conversationId: null, state: "waiting",
  }])
  useEffect(() => {
    rememberThread(card.sessionId, thread, { key, turns: turns.map(({ question, questionId, ref }) => ({ question, questionId, ref })) })
  }, [card.sessionId, thread, key, turns])
  const [goal, setGoal] = useState("")
  const [saved, setSaved] = useState<"saving" | "saved" | "refused" | null>(null)

  const nextTurn = (question: string, number: number): Turn => ({
    question, questionId: turnQuestionId(card.questionId, key, number), ref: null, conversationId: null, state: "auto",
  })
  const done = (i: number, d: { ref: string; conversationId: string | null }) => {
    // A restored answer also owns its slot before the author begins typing a follow-up.
    if (turns[i].state === "waiting") card.pinThread()
    setTurns((all) => {
      const next = [...all]
      next[i] = { ...all[i], ...d, state: "complete" }
      const later = replay?.[i + 1]
      if (later && d.conversationId && all[i].state === "started" && next.length === i + 1 && next.length < CONVERSATION_TURNS_MAX) {
        next.push(nextTurn(later.question, i + 2))
      }
      return next
    })
  }

  const last = turns[turns.length - 1]
  const answered = turns.every((t) => t.state === "complete" && t.ref)
  const atLimit = turns.length >= CONVERSATION_TURNS_MAX
  const canContinue = answered && !!last.conversationId && !atLimit
  const remaining = replay?.[turns.length]
  const draft = card.draft.draft
  const draftQuestion = draft?.draft_id === card.draftId
    ? draft.questions.find((q) => q.id === card.questionId && q.question === turns[0].question) : undefined
  const held = draftQuestion?.turns?.length ?? 1
  const canSave = !replay && answered && turns.length >= CONVERSATION_TURNS_MIN && draftQuestion && held < turns.length
    && card.draft.saveConversation && saved !== "saved"

  const ask = (text: string) => {
    if (!text || !canContinue || saved === "saving") return
    setTurns((all) => all.length === turns.length ? [...all, nextTurn(text, all.length + 1)] : all)
    setSaved(null)
  }
  const save = async () => {
    if (!canSave || saved === "saving" || card.draft.busy) return
    setSaved("saving")
    const ok = await card.draft.saveConversation!(card.questionId, turns.map((t) => t.ref!), goal)
    setSaved(ok ? "saved" : "refused")
  }

  return (
    <div className="min-w-0 space-y-2 [overflow-wrap:anywhere]" data-testid="g1e-live-conversation" data-turns={turns.length}>
      {turns.map((t, i) => (
        <LiveAnswerCard key={t.questionId} {...card} question={t.question} questionId={t.questionId}
          turn={replay || turns.length > 1 ? i + 1 : undefined}
          conversationId={i === 0 ? null : turns[i - 1].conversationId} autoAsk={t.state === "auto"} answeredRef={t.ref}
          onStarted={(started) => {
            // Keep the ref even if the connection drops. A reload reads it; it never repeats the POST.
            setTurns((all) => all.map((item, k) => k === i
              ? { ...item, ref: started.observation_ref, state: "started", conversationId: null } : item))
            card.onStarted?.(started)
          }}
          // A turn after the first, or any replayed one, records its verdict only: the conversation's grades are set
          // from those verdicts when it's saved (add_conversation), or stay as saved.
          keepGrade={card.keepGrade || replay != null || i > 0}
          // A held follow-up's verdict attaches it to the question it follows, as that turn (add_turn), so the draft
          // holds one item with its turns. A replayed or Ask-again turn keeps the saved grades (keepGrade above).
          attach={!replay && !card.keepGrade && draftQuestion && i > 0 ? { questionId: card.questionId, turn: i + 1 } : undefined}
          earlierGrade={replay?.[i] ? turnGradeOf(replay[i]) : undefined}
          onDone={(d) => done(i, d)} />
      ))}

      {!replay && canContinue && <FollowUp parent={last.question} ask={ask} disabled={saved === "saving"} />}
      {remaining && answered && (
        <div className={cn(TYPE.small, "space-y-1 text-secondary")} data-testid="g1e-live-replay-paused">
          <p>Replay paused. {canContinue ? `Next: ${remaining.question}` : "Genie One couldn't continue this conversation."}</p>
          {canContinue && <Button type="button" variant="secondary" size="sm" data-testid="g1e-live-replay-resume"
            onClick={() => ask(remaining.question)}>Continue replay as you</Button>}
        </div>
      )}
      {!replay && answered && atLimit && (
        <p className={cn(TYPE.small, "text-secondary")} data-testid="g1e-live-conversation-limit">
          {conversationLimitText(CONVERSATION_TURNS_MAX)} Send a new question to the assistant to start separately.
        </p>
      )}

      {canSave && (
        <div className="space-y-2 border-t border-default py-3" data-testid="g1e-live-conversation-save">
          <p className={cn(TYPE.small, "text-secondary")}>{saveConversationHelp(turns.length)} Your saved benchmark won't change.</p>
          <div className="flex flex-wrap items-end gap-2">
            <label className={cn(TYPE.small, "min-w-0 flex-1 basis-52 space-y-1 text-secondary")}>
              {CONVERSATION_GOAL_LABEL}
              <input value={goal} onChange={(e) => setGoal(e.target.value)} maxLength={GOAL_MAX_CHARS} disabled={saved === "saving"}
                placeholder={CONVERSATION_GOAL_PLACEHOLDER}
                className={cn("block h-9 w-full border border-default bg-surface px-2.5 text-primary", FIELD_FOCUS, RADIUS.control)}
                data-testid="g1e-live-conversation-goal" />
            </label>
            <Button type="button" size="sm" variant="secondary" className="h-auto min-h-9 max-w-full whitespace-normal py-1.5"
              disabled={card.draft.busy || saved === "saving"} onClick={() => void save()} data-testid="g1e-live-save-conversation">
              {saved === "saving" ? "Saving to draft…" : "Save conversation as one question"}
            </Button>
          </div>
          {saved === "refused" && <p className={cn(TYPE.small, "text-danger-foreground")} role="alert">
            {card.draft.problem ?? "Couldn't save the conversation to your draft."}
          </p>}
        </div>
      )}
      {saved === "saved" && <p className={cn(TYPE.small, "text-secondary")} role="status" data-testid="g1e-live-conversation-saved">
        {CONVERSATION_SAVED_TEXT}
        {draftQuestion && held === turns.length && !isGraded(draftQuestion) && " Not every turn has a confirmed answer yet."}
      </p>}
    </div>
  )
}

function FollowUp({ parent, ask, disabled }: { parent: string; ask: (text: string) => void; disabled: boolean }) {
  const [open, setOpen] = useState(false)
  const [text, setText] = useState("")
  const toggle = useRef<HTMLButtonElement>(null)
  const contextId = useId()
  return (
    <div>
      <Button ref={toggle} type="button" size="sm" variant="link" className="h-9 px-1" aria-expanded={open}
        onClick={() => setOpen(!open)} data-testid="g1e-live-follow-up-open">{open ? "Close follow-up" : "Ask a follow-up"}</Button>
      {open && (
        <form className="space-y-2 border-l-2 border-default pl-3" data-testid="g1e-live-follow-up"
          onSubmit={(e) => { e.preventDefault(); ask(text.trim()) }}
          onKeyDown={(e) => {
            if (e.key !== "Escape" || e.nativeEvent.isComposing) return
            e.stopPropagation()
            setOpen(false)
            toggle.current?.focus()
          }}>
          <p id={contextId} className={cn(TYPE.small, "text-secondary")}>Following up on: {parent}</p>
          <label className="block space-y-1">
            <span className={cn(TYPE.small, "font-medium text-primary")}>Follow up with Genie One as you</span>
            <textarea autoFocus value={text} onChange={(e) => setText(e.target.value)} rows={2} maxLength={QUESTION_MAX_CHARS}
              aria-describedby={contextId} placeholder={FOLLOW_UP_PLACEHOLDER}
              className={cn("block w-full resize-y border border-default bg-surface px-2.5 py-2 text-primary", FIELD_FOCUS, RADIUS.control)}
              data-testid="g1e-live-follow-up-input" />
          </label>
          <Button type="submit" variant="secondary" size="sm" className="h-9" disabled={disabled || !text.trim()}
            data-testid="g1e-live-follow-up-ask">{FOLLOW_UP_TEXT}</Button>
        </form>
      )}
    </div>
  )
}
