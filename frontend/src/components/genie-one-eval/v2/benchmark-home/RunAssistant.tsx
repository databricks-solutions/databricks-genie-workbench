/** The saved-run Advisor is independent of the benchmark authoring chat. Only Send starts a turn. */
import { memo, useCallback, useLayoutEffect, useRef, useState, type RefObject } from "react"
import { Info, Send, Square } from "lucide-react"
import { Button } from "@/components/ui/button"
import { Skeleton } from "@/components/ui/skeleton"
import { cn } from "@/lib/utils"
import type { ReviewChatDestination } from "@/types"
import { ConversationTurn, QuestionTurn } from "../../assistant/conversation/ConversationTurn"
import { ReviewReply } from "../../assistant/evidence/ReviewReply"
import { ReviewViewport } from "../../assistant/workspace/ReviewViewport"
import { capturePosition } from "../../assistant/workspace/reading-position"
import { SplitWorkspace } from "../../assistant/workspace/SplitWorkspace"
import type { ReviewTurn } from "./assistant-turn"
import { RADIUS, TYPE } from "../shell/visual-tokens"
import {
  PARTIAL_RUN_NOTICE, SAVED_RESULTS_NOTICE, focusLabelOf, useRunAssistant,
  type AssistantReturn, type RunAssistantContext,
} from "./useRunAssistant"

export interface RunAssistantProps {
  open: boolean
  context: RunAssistantContext
  onClose: () => void
  onOpenDestination: (dest: ReviewChatDestination, origin: {
    publicationId: string; asker: string; retestRunId: string | null
  }) => void
  saveReturn?: (ticket: AssistantReturn) => void
  initialReturn?: AssistantReturn
  onClearFocus?: () => void
  returnFocusTo?: HTMLElement | RefObject<HTMLElement | null> | null
}

type Assistant = ReturnType<typeof useRunAssistant>
type Input = RefObject<HTMLTextAreaElement | null>

function Notice() {
  return <p className={cn(TYPE.chatDetail, "text-secondary")} data-testid="g1e-assistant-notice">
    {SAVED_RESULTS_NOTICE} Each question is independent.
  </p>
}

function Metadata({ context }: { context: RunAssistantContext }) {
  const parts = [
    context.benchmarkName, context.benchmarkVersion != null && `v${context.benchmarkVersion}`, context.runLabel,
    context.askingGroupName && `As ${context.askingGroupName}`,
    context.asker && context.asker !== "base" && context.personaName && `Persona: ${context.personaName}`,
  ].filter(Boolean)
  return parts.length ? <p className={cn(TYPE.chatDetail, "text-secondary")} data-testid="g1e-assistant-meta">{parts.join(" · ")}</p> : null
}

function Fill({ assistant, input, edit }: { assistant: Assistant; input: Input; edit?: string }) {
  const [replace, setReplace] = useState<string>()
  function fill(value: string) {
    setReplace(undefined)
    assistant.setInput(value)
    input.current?.focus({ preventScroll: true })
  }
  function offer(value: string) {
    if (assistant.input && assistant.input !== value) setReplace(value)
    else fill(value)
  }
  return <>
    {edit ? (
      <Button type="button" variant="ghost" size="sm" className="ml-auto flex text-secondary"
        aria-label="Edit last question" onClick={() => offer(edit)}>Edit</Button>
    ) : (
      <div className="space-y-2" data-testid="g1e-assistant-starters">
        <p className={cn(TYPE.chatDetail, "text-secondary")}>Fills the box. You can edit before sending.</p>
        <div className="flex flex-wrap gap-1.5">
          {assistant.starters.map(prompt => (
            <button key={prompt} type="button" data-testid="g1e-assistant-starter" onClick={() => offer(prompt)}
              className={cn(TYPE.chatDetail, RADIUS.control, "min-h-9 border border-default bg-elevated/40 px-3 py-1.5 text-left hover:bg-elevated")}>
              {prompt}
            </button>
          ))}
        </div>
      </div>
    )}
    {replace && <div role="group" aria-label="Replace draft" className={cn(TYPE.chatDetail, "flex flex-wrap items-center gap-2")}>
      Replace the text in the box?
      <Button type="button" size="sm" onClick={() => fill(replace)}>Replace</Button>
      <Button type="button" size="sm" variant="ghost" onClick={() => {
        setReplace(undefined)
        input.current?.focus()
      }}>Cancel</Button>
    </div>}
  </>
}

function ReviewComposer({ assistant, input, context, clearFocus, onType }: {
  assistant: Assistant; input: Input; context: RunAssistantContext; clearFocus?: () => void
  onType: (text: string) => void
}) {
  const { status, ready, input: text, atLimit, changedFocus, history } = assistant
  const busy = status === "sending" || status === "stopping"
  const checking = status === "restore" || status === "checking"
  const canSend = ready && !atLimit && !changedFocus && !!text.trim() && text.length <= 4000
  const composing = useRef(false)
  const refocus = () => input.current?.focus({ preventScroll: true })
  return (
    <form className={cn(RADIUS.card, "mx-2 my-1.5 min-w-0 shrink-0 border border-default bg-surface p-1.5 shadow-sm focus-within:border-accent")}
      onSubmit={event => {
        event.preventDefault()
        if (canSend && !composing.current) assistant.send()
        refocus()
      }}>
      <div className={cn(TYPE.chatDetail, "max-h-[15dvh] overflow-y-auto px-1 text-secondary")}>
        <span className="font-medium text-primary">Eval Advisor</span> · <span data-testid="g1e-assistant-context">
          {checking ? "Checking access…" : focusLabelOf(context)}
        </span> · Saved results
        {!checking && (context.focusQuestionId || context.focusRecommendationId) && clearFocus && (
          <button type="button" className="ml-2 text-accent underline underline-offset-4" data-testid="g1e-assistant-back-whole-run"
            onClick={() => { clearFocus(); refocus() }}>Back to whole run</button>
        )}
      </div>
      {changedFocus && ready && <p className={cn(TYPE.chatDetail, "px-1")} role="status">
        This draft was for a different focus.{" "}
        <button type="button" className="text-accent underline" data-testid="g1e-assistant-use-focus"
          onClick={() => { assistant.acceptFocus(); refocus() }}>Use this focus</button>
      </p>}
      <textarea ref={input} id="g1e-assistant-input" aria-label="Ask about this saved run" rows={1} maxLength={4000}
        value={text} onChange={event => onType(event.target.value)}
        onCompositionStart={() => { composing.current = true }} onCompositionEnd={() => { composing.current = false }}
        onKeyDown={event => { if (composing.current) event.stopPropagation() }}
        readOnly={status === "unavailable"} placeholder="Ask about saved findings, review items, or fixes…"
        data-route-focus="" data-testid="g1e-assistant-input"
        className={cn(TYPE.chatBase, "block min-h-11 w-full field-sizing-content resize-none overflow-y-auto bg-transparent px-1 py-2 leading-normal text-primary placeholder:text-secondary focus:outline-none")} />
      {text.length >= 3600 && <p className={cn(TYPE.chatDetail, "text-right text-secondary")} role="status">{text.length} / 4,000</p>}
      {ready && history.length >= 10 && (
        <p role="status" className={cn(TYPE.chatDetail, "px-1 text-secondary")} data-testid="g1e-assistant-turn-count">
          {history.length} of {assistant.limit} questions.{atLimit && " Start a new review to ask another question."}
        </p>
      )}
      <div className="flex flex-wrap items-center justify-end gap-1">
        {assistant.canRestore && (
          <Button type="button" size="sm" variant="secondary" data-testid="g1e-assistant-restore"
            onClick={() => { void assistant.restore(); refocus() }}>
            {assistant.pending ? "Check status" : "Restore review"}
          </Button>
        )}
        {ready && history.length > 0 && (
          <Button type="button" size="sm" variant="ghost" className="mr-auto" data-testid="g1e-assistant-reset"
            onClick={() => { assistant.reset(); refocus() }}>New review</Button>
        )}
        {busy || assistant.canStop ? (
          <Button type="button" data-review-action="" size="sm" variant="secondary" disabled={status === "stopping"}
            onClick={event => { if (event.detail <= 1) assistant.stop(); refocus() }} data-testid="g1e-assistant-stop">
            <Square aria-hidden />{status === "stopping" ? "Stopping…" : "Stop"}
          </Button>
        ) : (ready || status === "unavailable") && (
          <Button type="submit" data-review-action="" size="sm" disabled={!canSend} data-testid="g1e-assistant-send"
            onKeyDown={event => { if (event.repeat) event.preventDefault() }}>
            <Send aria-hidden />Send
          </Button>
        )}
      </div>
    </form>
  )
}

type Navigate = (turn: ReviewTurn, target: ReviewChatDestination, button: HTMLElement) => void

/** One past reply. Typing in the composer re-renders the panel, never a settled reply (timing). */
const ReplyItem = memo(function ReplyItem({ turn, ready, navigate }: { turn: ReviewTurn; ready: boolean; navigate: Navigate }) {
  return turn.reply ? <ReviewReply message={turn.reply} ready={ready} navigate={(target, button) => navigate(turn, target, button)} /> : null
})

export function RunAssistant({ open, context, onClose, onOpenDestination, saveReturn, initialReturn,
  onClearFocus, returnFocusTo }: RunAssistantProps) {
  const assistant = useRunAssistant(context, open, initialReturn)
  const input = useRef<HTMLTextAreaElement>(null)
  const pane = useRef<HTMLDivElement>(null)
  const position = useRef({ scope: assistant.scope, saved: initialReturn?.scope === assistant.scope ? initialReturn.position : undefined })
  const takePosition = useCallback(() => {
    const { scope, saved } = position.current
    position.current.saved = undefined
    return scope === assistant.scope ? saved : undefined
  }, [assistant.scope])
  const latestTicket = useRef(assistant.returnTicket)
  useLayoutEffect(() => { latestTicket.current = assistant.returnTicket })
  const handlers = useRef({ assistant, saveReturn, onOpenDestination })
  useLayoutEffect(() => { handlers.current = { assistant, saveReturn, onOpenDestination } })
  const navigate = useCallback<Navigate>((turn, target, button) => {
    const { publication_id, asker, focus_retest_run_id } = turn.request
    if (!publication_id || !pane.current) return
    position.current.saved = capturePosition(pane.current, input.current, button)
    const now = handlers.current
    void now.assistant.restore({ turn, target, open: () => {
      now.saveReturn?.({ ...latestTicket.current(), position: position.current.saved })
      now.onOpenDestination(target, {
        publicationId: publication_id, asker: asker ?? "base", retestRunId: focus_retest_run_id ?? null,
      })
    } })
  }, [])
  useLayoutEffect(() => {
    if (position.current.scope !== assistant.scope || assistant.status === "unavailable") {
      position.current = { scope: assistant.scope, saved: undefined }
    }
  }, [assistant.scope, assistant.status])
  useLayoutEffect(() => {
    // A fresh response can remove the invoking chip. Don't strand keyboard focus on the document.
    if (assistant.ready && assistant.notice && document.activeElement === document.body) {
      input.current?.focus({ preventScroll: true })
    }
  }, [assistant.ready, assistant.notice])
  if (!open) return null

  const { ready, valid, status, history, pending, activityLabel, sentId } = assistant
  const busy = status === "sending" || status === "stopping"
  const waiting = status === "checking" || status === "restore"
  const turns = valid && !waiting ? history.filter(turn => turn.reply) : []
  const latest = turns.at(-1)
  if (valid && pending && busy && pending.request.turn_id === sentId) turns.push(pending)
  const before = !turns.length && !waiting
  const announce = latest && latest.request.turn_id === sentId
    ? latest.reply?.verified ? "Review answer available." : "Review response available." : ""
  const close = () => {
    const active = document.activeElement
    if (pane.current && ready && history.length) position.current.saved = capturePosition(pane.current, input.current,
      active instanceof HTMLElement && pane.current.contains(active) ? active : undefined)
    onClose()
  }
  const activity = activityLabel && (
    <p role="status" className={cn(TYPE.chatBase, "w-fit text-secondary")} data-testid="g1e-assistant-activity">{activityLabel}</p>
  )

  return (
    <SplitWorkspace key={assistant.scope} runId={context.runId} input={input} returnFocusTo={returnFocusTo} onClose={close}
      dismissLabel={status === "unavailable" ? "Return to results" : undefined}
      info={!before && <details data-review-info="" className="relative" onBlur={event => {
        if (!event.currentTarget.contains(event.relatedTarget)) event.currentTarget.open = false
      }}>
        <summary aria-label="About the Eval Advisor" className={cn(RADIUS.control, "cursor-pointer list-none p-2 text-secondary hover:bg-elevated")}>
          <Info aria-hidden className="size-4" />
        </summary>
        <div className={cn(RADIUS.card, "absolute right-0 z-10 w-[min(16rem,70vw)] border border-default bg-surface p-3 shadow-md")}><Notice /></div>
      </details>}>
      {context.isPartial && (
        <p className={cn(TYPE.chatDetail, "shrink-0 px-3 py-1 text-warning-foreground")} data-testid="g1e-assistant-partial-notice">
          {PARTIAL_RUN_NOTICE}
        </p>
      )}
      {context.fixCoverageUnknown && <p className={cn(TYPE.chatDetail, "px-3 py-1 text-warning-foreground")}>
        The saved results don’t confirm whether all fixes are shown.
      </p>}
      <ReviewViewport pane={pane} input={input} ready={ready} pinId={sentId} empty={!turns.length} takePosition={takePosition}>
        {waiting ? (
          <div className="space-y-2" aria-busy="true">
            {activity}
            <Skeleton className="h-4 w-3/4" />
            <Skeleton className="h-4 w-1/2" />
          </div>
        ) : (
          <div className="space-y-2">
            <Metadata context={context} />
            {before && <Notice />}
            {!valid && <p role="alert">This selection is unavailable. Return to the saved results.</p>}
            {ready && !turns.length && <Fill key={assistant.focus} assistant={assistant} input={input} />}
          </div>
        )}
        {turns.map(turn => (
          <div key={turn.request.turn_id} data-review-turn={turn.request.turn_id} className="space-y-3">
            <div>
              {(turn.label !== "Whole run" || turn.focus !== assistant.focus) && <p className={cn(TYPE.chatDetail, "mb-1 text-right text-secondary")}
                data-testid="g1e-assistant-turn-focus">{turn.label}</p>}
              <div data-testid="g1e-assistant-msg-user">
                <QuestionTurn id={turn.request.turn_id} text={turn.request.message} />
              </div>
              {turn === latest && ready && !assistant.atLimit && turn.focus === assistant.focus && !assistant.changedFocus &&
                <Fill assistant={assistant} input={input} edit={turn.request.message} />}
            </div>
            {turn.reply ? <ReplyItem turn={turn} ready={ready} navigate={navigate} />
              : <ConversationTurn busy>{activity}</ConversationTurn>}
          </div>
        ))}
      </ReviewViewport>
      <div role="status" aria-live="polite" aria-atomic="true" className="sr-only">
        {announce && <span key={sentId}>{announce}</span>}
      </div>
      {busy && !turns.length && activity}
      {assistant.notice && <p role="status" className={cn(TYPE.chatDetail, "shrink-0 px-3 text-secondary")}
        data-testid="g1e-assistant-status-notice">{assistant.notice}</p>}
      {status === "unknown" && !assistant.canRestore && (
        <p className={cn(TYPE.chatDetail, "px-3 text-secondary")}>No session was confirmed. Return to saved results. Don’t send the question again while its status is unknown.</p>
      )}
      {assistant.error && <div role="alert" data-testid="g1e-assistant-error"
        className={cn(TYPE.body, "flex shrink-0 flex-wrap items-center gap-2 border-l-2 border-danger bg-danger/10 px-3 py-1 text-danger-foreground")}>
        <p>{assistant.error}</p>
        {assistant.canRetry && <Button type="button" size="sm" variant="secondary" data-testid="g1e-assistant-retry"
          onClick={() => { assistant.send(true); input.current?.focus({ preventScroll: true }) }}>Send again</Button>}
      </div>}
      {valid && <ReviewComposer assistant={assistant} context={context} input={input} clearFocus={onClearFocus}
        onType={text => {
          // A newer edit during a read takes precedence over an old caret or action.
          const saved = position.current.saved
          if (saved) position.current.saved = { ...saved, selection: undefined, control: undefined }
          assistant.setInput(text)
        }} />}
    </SplitWorkspace>
  )
}
