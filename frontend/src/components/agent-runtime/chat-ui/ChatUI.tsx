/**
 * The one chat interface both faces use: Create Agent's chat and the Genie One Eval chat. Each part is
 * small, so a face composes what it needs:
 * - the user's and the assistant's messages (Markdown, streaming, and Copy as an icon);
 * - an error with Retry;
 * - each tool call as Create shows it (ToolStep, its name, its result's summary, and its detail when opened);
 * - the composer (Enter sends, Shift+Enter is a new line, Stop while the agent writes);
 * - the scrolling pane (it follows the newest message unless the reader scrolled up, then offers a jump);
 * - the empty state and suggestion chips.
 *
 * Type, radius and font come only from the shared tokens and components.
 */
import { memo, useEffect, useLayoutEffect, useRef, useState, type ReactNode } from "react"
import { AlertCircle, ChevronDown, ChevronRight, Copy, Check, Loader2, Search, Send, Square, Wrench } from "lucide-react"
import { LazyMarkdown as Markdown } from "./LazyMarkdown"
import { preloadMarkdown } from "./markdown-loader"
import { useCopiedFlag } from "@/hooks/useCopiedFlag"
import { RADIUS, TYPE } from "@/components/genie-one-eval/v2/shell/visual-tokens"
import { Button } from "@/components/ui/button"
import { cn } from "@/lib/utils"
import type { ChatItem } from "../rounds"
import { useStickToBottom } from "../useStickToBottom"
import {
  ASSISTANT_LABEL, COMPOSER_HINT, COPIED_LABEL, COPY_LABEL, COPY_TEXT, ERROR_TITLE, INPUT_LABEL, MESSAGE_LABEL, RESULT_LABEL,
  ACTIVITY_LABEL, FAILED_STEP_LABEL, RETRY_LABEL, RETRY_TEXT, SEND_LABEL, SEND_TO_ASSISTANT, STOP_LABEL, STOP_TEXT,
  SUGGESTIONS_LABEL, YOU_LABEL, countText,
} from "./chat-ui-copy"
import { evalActivity, groupTranscript } from "./transcript"
import { triedLabel } from "./tried-label"

const senderClass = cn(TYPE.small, "font-semibold text-secondary")

export function UserMessage({ text, children, evalMode }: { text: string; children?: ReactNode; evalMode?: boolean }) {
  if (evalMode) return (
    <div className="space-y-2" role="article" aria-label={YOU_LABEL} data-testid="chat-user-message">
      <p className={senderClass} aria-hidden>{YOU_LABEL}</p>
      <p className="whitespace-pre-wrap wrap-anywhere leading-relaxed text-primary">{text}</p>
      {children}
    </div>
  )
  return (
    <div className="flex justify-end" role="article" aria-label={YOU_LABEL} data-testid="chat-user-message">
      <div className={cn("max-w-[85%] border border-accent/15 bg-accent/10 px-4 py-2.5 leading-relaxed text-primary", RADIUS.card)}>
        <p className="whitespace-pre-wrap break-words">{text}</p>
        {children}
      </div>
    </div>
  )
}

/** Copy the Markdown source. Show the icon on hover, keyboard focus and touch screens. */
function CopyButton({ text }: { text: string }) {
  const [copied, markCopied] = useCopiedFlag()
  return (
    <Button type="button" size="icon" variant="ghost"
      className="h-7 w-7 text-muted opacity-0 transition-opacity group-hover:opacity-100 focus-visible:opacity-100 [@media(hover:none)]:opacity-100"
      aria-label={copied ? COPIED_LABEL : COPY_LABEL} title={COPY_TEXT}
      onClick={() => { void navigator.clipboard?.writeText(text).then(markCopied, () => {}) }} data-testid="chat-copy">
      {copied ? <Check className="h-3.5 w-3.5" aria-hidden /> : <Copy className="h-3.5 w-3.5" aria-hidden />}
    </Button>
  )
}

// A later stream can redraw the group without re-parsing any finished paragraphs.
const ReplyMarkdown = memo(Markdown)

export function AssistantMessage({ text, streaming = false, children, evalMode, continuations }: {
  text: string; streaming?: boolean; children?: ReactNode; evalMode?: boolean; continuations?: ChatItem[]
}) {
  const copy = streaming ? "" : continuations ? [text, ...continuations.map((part) => part.text)].join("\n\n") : text
  const copyButton = copy.trim() ? <CopyButton text={copy} /> : null
  return (
    <div className={evalMode ? "group space-y-2" : "group space-y-1"} role="article" aria-label={ASSISTANT_LABEL} aria-busy={streaming || undefined}
      data-testid="chat-assistant-message">
      {evalMode && <div className="flex min-h-7 items-center justify-between">
        <p className={senderClass} aria-hidden>{ASSISTANT_LABEL}</p>
        {copyButton}
      </div>}
      <ReplyMarkdown text={text} className="text-primary" />
      {/* A list or unclosed code fence in one reply must not change the next one's formatting. */}
      {continuations?.map((part) => <ReplyMarkdown key={part.id} text={part.text} className="text-primary" />)}
      {streaming && <span className="inline-block h-4 w-1.5 animate-pulse bg-accent/60 align-middle motion-reduce:animate-none" aria-hidden />}
      {children}
      {!evalMode && copyButton && <div className="flex gap-1">{copyButton}</div>}
    </div>
  )
}

// Old replies keep their rendered Markdown while a later answer streams.
const EvalAssistantMessage = memo(AssistantMessage)

export function ErrorMessage({ text, onRetry }: { text: string; onRetry?: () => void }) {
  return (
    <div className={cn("flex flex-wrap items-start gap-3 border border-danger/30 bg-danger/10 px-3.5 py-2.5", RADIUS.control)}
      role="alert" data-testid="chat-error">
      <div className="min-w-0 flex-1">
        <p className={cn(TYPE.small, "font-semibold text-danger-foreground")}>{ERROR_TITLE}</p>
        <p className={cn(TYPE.small, "break-words text-danger-foreground")}>{text}</p>
      </div>
      {onRetry && (
        <Button type="button" size="sm" variant="outline" aria-label={RETRY_LABEL} onClick={onRetry} data-testid="chat-retry">
          {RETRY_TEXT}
        </Button>
      )}
    </div>
  )
}

/** A tool step's words; null leaves the step out (a tool the face shows another way, as the chat's choices). */
export type ToolLabel = (tool: string) => string | null

/** A tool step's one-line summary of what it found ("3 runs"); null shows none. */
export type ToolSummary = (item: ChatItem) => string | null

/**
 * One tool call, as Create Agent shows it (moved here from CreateAgentChat's renderToolCall, unchanged): its name,
 * a summary of its result once done, a spinner while it runs, a check or an error mark, and its detail when expanded.
 * Create's data-inspection group uses the same row with the search mark.
 */
export function ToolStep({ label, summary, state, expanded, onToggle, hint, icon = "tool", children }: {
  label: string
  summary?: string | null
  state: "running" | "done" | "error"
  expanded: boolean
  onToggle: () => void
  /** A word beside a collapsed step whose detail is a card ("click to view"). */
  hint?: string | null
  icon?: "tool" | "search"
  children?: ReactNode
}) {
  const Mark = icon === "search" ? Search : Wrench
  return (
    <div data-testid="chat-tool-step" data-state={state}>
      <button
        type="button"
        onClick={onToggle}
        aria-expanded={expanded}
        className={cn(TYPE.small, "group flex w-full items-center gap-2 rounded-md py-0.5 text-muted transition-colors hover:text-secondary focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-accent/50")}
      >
        {expanded ? <ChevronDown className="h-3 w-3" aria-hidden /> : <ChevronRight className="h-3 w-3" aria-hidden />}
        <Mark className="h-3 w-3" aria-hidden />
        <span className="font-medium">{label}</span>
        {summary && <span className="text-muted">· {summary}</span>}
        {state === "running" && <Loader2 className="ml-1 h-3 w-3 animate-spin motion-reduce:animate-none" aria-hidden />}
        {state === "done" && <Check className="ml-1 h-3 w-3 text-success-foreground" aria-hidden />}
        {state === "error" && <AlertCircle className="ml-1 h-3 w-3 text-danger-foreground" aria-hidden />}
        {hint && <span className={cn(TYPE.small, "ml-1 text-accent")}>{hint}</span>}
      </button>
      {expanded && children}
    </div>
  )
}

/** A step's raw input or result, as Create shows a result that has no card of its own. */
export function ToolJson({ value, label }: { value: unknown; label?: string }) {
  return (
    <div className={cn(TYPE.small, "ml-5 mt-1 max-h-48 overflow-auto rounded-md border border-default bg-surface-secondary p-3")} data-testid="chat-tool-json">
      {label && <p className="mb-1 font-medium text-muted">{label}</p>}
      <pre className="whitespace-pre-wrap break-words font-mono text-secondary">{JSON.stringify(value, null, 2)}</pre>
    </div>
  )
}

const stepState = (s: ChatItem): "running" | "done" | "error" =>
  s.open ? "running" : s.result != null && typeof s.result === "object" && "error" in (s.result as object) ? "error" : "done"

/** A run of tool steps, each its own collapsible row: its name, its summary, and its input and result when opened. */
type ToolStepsProps = {
  steps: readonly ChatItem[]
  evalMode?: boolean
  toolLabel: ToolLabel
  toolSummary?: ToolSummary
  renderToolError?: (item: ChatItem) => ReactNode | null
}

function ToolSteps({ steps, toolLabel, toolSummary, renderToolError, evalMode }: ToolStepsProps) {
  return (
    <div className="space-y-0.5" data-testid="chat-tool-steps">
      {steps.map((s) => {
        const state = stepState(s)
        const label = toolLabel(s.tool ?? "") ?? FAILED_STEP_LABEL
        const tried = state === "error" || (evalMode && state === "running")
        return <ToolRow key={s.id} step={s} state={state} label={tried ? triedLabel(label) : label} toolSummary={toolSummary}
          errorLine={state === "error" ? renderToolError?.(s) : null} />
      })}
    </div>
  )
}

// A refused step's plain line is always visible; only the raw parts are behind the toggle.
const ToolRow = memo(function ToolRow({ step, state, label, toolSummary, errorLine }: {
  step: ChatItem
  state: ReturnType<typeof stepState>
  label: string
  toolSummary?: ToolSummary
  errorLine: ReactNode
}) {
  const [open, setOpen] = useState(false)
  return (
    <div>
      <ToolStep label={label}
        summary={state === "done" ? toolSummary?.(step) : null}
        state={state} expanded={open} onToggle={() => setOpen((o) => !o)}>
        {step.args && Object.keys(step.args).length > 0 && <ToolJson label={INPUT_LABEL} value={step.args} />}
        {step.result !== undefined && <ToolJson label={RESULT_LABEL} value={step.result} />}
      </ToolStep>
      {errorLine && <div className={cn(TYPE.small, "ml-5 mt-1 flex flex-wrap items-center gap-2 text-secondary")} role="note" data-testid="chat-tool-error">{errorLine}</div>}
    </div>
  )
})

function EvalToolSteps({ steps, ...props }: ToolStepsProps) {
  return (
    <div className="space-y-2">
      {evalActivity(steps).map((group) => {
        const key = group.steps[0].id
        if (!group.folded) return <ToolSteps key={key} steps={group.steps} {...props} />
        return (
          <details key={key} className={cn(TYPE.small, "text-muted")} data-testid="chat-activity">
            <summary className="cursor-pointer py-1 hover:text-secondary focus-visible:outline-accent">{ACTIVITY_LABEL}</summary>
            <ToolSteps steps={group.steps} {...props} />
          </details>
        )
      })}
    </div>
  )
}

/**
 * The messages in order: each run of tool steps as a round (or a face's own rendering of them), and Retry on the
 * last error when the face can retry.
 */
type TranscriptProps = {
  evalMode?: boolean
  items: readonly ChatItem[]
  toolLabel: ToolLabel
  /** Each step's summary of its result, in the face's words. */
  toolSummary?: ToolSummary
  /** A face with its own tool rendering (Create's cards) renders each round itself. */
  renderTools?: (steps: readonly ChatItem[], running: boolean) => ReactNode
  onRetry?: () => void
  /** What a face adds under an assistant message (Create's interactive elements; the chat's suggestion chips). */
  renderAssistant?: (item: ChatItem) => ReactNode
  /** A step the face shows as a card in the agent's message (an action's button); null keeps it a step. */
  renderToolCard?: (item: ChatItem) => ReactNode | null
  /** chat-3ak: a refused step's line in the face's words (what happened, what to do), shown without opening the step;
   * null shows none. The step's raw input and result stay behind its toggle. */
  renderToolError?: (item: ChatItem) => ReactNode | null
}

export function ChatTranscript(props: TranscriptProps) {
  return props.evalMode ? <EvalTranscript {...props} /> : <Transcript {...props} />
}

const EvalTranscript = memo(Transcript)

function Transcript({ items, toolLabel, toolSummary, renderTools, onRetry, renderAssistant, renderToolCard, renderToolError, evalMode }: TranscriptProps) {
  const Reply = evalMode ? EvalAssistantMessage : AssistantMessage
  const Steps = evalMode ? EvalToolSteps : ToolSteps
  const cards = new Map<string, ReactNode>()
  if (renderToolCard) {
    for (const i of items) {
      if (i.role !== "tool" || (evalMode && stepState(i) === "error")) continue
      const card = renderToolCard(i)
      if (card != null) cards.set(i.id, card)
    }
  }
  // Steps the face leaves out don't show; a round of only those isn't shown at all.
  const shown = items.filter((i) => i.role !== "tool" || cards.has(i.id) || toolLabel(i.tool ?? "") !== null
    || (evalMode && stepState(i) === "error"))
  const entries = groupTranscript(shown, (i) => cards.has(i.id), evalMode && !renderAssistant)
  const lastError = onRetry ? entries.map((e) => e.kind).lastIndexOf("error") : -1
  // Eval can reject the only update in a turn, leaving no message or notes for Retry.
  const canRetry = (item: ChatItem) => !evalMode || item.retryable !== false
  return (
    <ol className={evalMode ? "space-y-5" : "space-y-4"} data-testid="chat-transcript" data-chat-transcript={evalMode || undefined}>
      {entries.map((e, i) => (
        <li key={e.id} data-kind={e.kind}>
          {e.kind === "user" && <UserMessage text={e.item.text} evalMode={evalMode} />}
          {e.kind === "assistant" && (
            <Reply text={e.item.text} continuations={e.continuations} streaming={e.continuations?.at(-1)?.open ?? e.item.open}
              evalMode={evalMode}>{renderAssistant?.(e.item)}</Reply>
          )}
          {e.kind === "card" && (
            <div role="group" aria-label={ASSISTANT_LABEL} data-testid="chat-card">{cards.get(e.item.id)}</div>
          )}
          {e.kind === "error" && <ErrorMessage text={e.item.text} onRetry={i === lastError && canRetry(e.item) ? onRetry : undefined} />}
          {e.kind === "tools" && (renderTools ? renderTools(e.steps, e.running)
            : <Steps steps={e.steps} toolLabel={toolLabel} toolSummary={toolSummary} renderToolError={renderToolError} evalMode={evalMode} />)}
        </li>
      ))}
    </ol>
  )
}

/** Suggestion chips: a named group of buttons, each sending its words. Free text is always the composer's. */
export function SuggestionChips({ options, onPick, disabled = false, label = SUGGESTIONS_LABEL, evalMode }: {
  options: readonly string[]
  onPick: (option: string) => void
  disabled?: boolean
  label?: string
  evalMode?: boolean
}) {
  if (options.length === 0) return null
  return (
    <div className="flex flex-wrap gap-2" role="group" aria-label={label} data-testid="chat-suggestions">
      {options.map((o) => evalMode ? (
        <Button key={o} type="button" variant="secondary" disabled={disabled} onClick={() => onPick(o)}
          className="h-auto min-h-10 min-w-0 max-w-full justify-start gap-2 whitespace-normal border-accent/40 bg-accent/5 px-3 text-left hover:border-accent hover:bg-accent/10 motion-reduce:transition-none max-sm:w-full"
          data-testid="chat-suggestion">
          <Send className="size-3.5 shrink-0 text-accent" aria-hidden />
          <span className="wrap-anywhere">{o}</span>
        </Button>
      ) : (
        <button key={o} type="button" disabled={disabled} onClick={() => { if (!disabled) onPick(o) }}
          className={cn("border border-default bg-surface-secondary px-3 py-1.5 text-secondary transition-colors hover:border-accent/40 hover:bg-elevated hover:text-primary disabled:opacity-50 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-accent/50",
            TYPE.small, RADIUS.round)}
          data-testid="chat-suggestion">
          {o}
        </button>
      ))}
    </div>
  )
}

export function ChatEmpty({ title, text, suggestions = [], onPick }: {
  title: string
  text: string
  suggestions?: readonly string[]
  onPick: (suggestion: string) => void
}) {
  return (
    <div className="flex h-full flex-col items-center justify-center gap-3 px-6 text-center" data-testid="chat-empty">
      <h3 className={TYPE.h3}>{title}</h3>
      <p className={cn(TYPE.small, "max-w-md text-muted")}>{text}</p>
      <SuggestionChips options={suggestions} onPick={onPick} />
    </div>
  )
}

/** The scrolling log: follows the newest message unless the reader scrolled up, then offers a jump to the latest. */
export function ChatPane({ content, children, jumpText, className, announce, evalMode, renderFooter }: {
  evalMode?: boolean
  /** Whatever changes when a message arrives (the items). */
  content: unknown
  children: ReactNode
  jumpText: string
  className?: string
  /** When given, what a screen reader hears, once each time it changes (a reply once it's whole, a failed turn): the
   * log itself is then quiet, so a streaming reply isn't read out token by token. Absent, the log is polite, as before. */
  announce?: string | null
  /** Controls outside the scroll area can keep their context when the reader scrolls away. */
  renderFooter?: (atEnd: boolean) => ReactNode
}) {
  // A footer can rely on the last line only when it isn't clipped. Allow just subpixel rounding.
  const { ref, bodyRef, onScroll, pinned, jump } = useStickToBottom<HTMLDivElement>(content, evalMode, renderFooter ? 1 : undefined)
  const announcing = announce !== undefined
  const pane = (
    <div className={cn("relative min-h-0 flex-1", className)}>
      <div ref={ref} onScroll={onScroll}
        className="peer/log h-full overflow-y-auto pr-1 focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-accent/50"
        role="log" aria-live={announcing ? "off" : "polite"} aria-label="Conversation" tabIndex={0} data-testid="chat-pane">
        {evalMode ? <div ref={bodyRef} className="relative flow-root min-w-0 wrap-anywhere">{children}</div> : children}
      </div>
      {announcing && <p className="sr-only" role="status" aria-live="polite" data-testid="chat-announce">{announce ?? ""}</p>}
      {!pinned && (
        <Button type="button" size="sm" variant="outline"
          className={cn("absolute bottom-2 left-1/2 -translate-x-1/2 bg-surface shadow-md", evalMode && "peer-has-[fieldset:focus-within]/log:hidden")}
          onClick={jump} data-testid="chat-jump">{jumpText}</Button>
      )}
    </div>
  )
  return <>{pane}{renderFooter?.(pinned)}</>
}

/** chat-3ab: the share of a capped composer's limit from which its count shows. */
const COUNT_FROM = 0.9

/** The composer, fixed under the pane: Enter sends, Shift+Enter is a new line; Stop replaces Send while the agent writes. */
export function ChatComposer({ value, onChange, onSend, onStop, streaming = false, placeholder, disabled = false, extra, inputRef, maxLength, evalMode }: {
  evalMode?: boolean
  value: string
  onChange: (value: string) => void
  onSend: (text: string) => void
  onStop?: () => void
  streaming?: boolean
  placeholder: string
  disabled?: boolean
  /** A face's own controls beside Send (Create's model menu). */
  extra?: ReactNode
  inputRef?: React.RefObject<HTMLTextAreaElement | null>
  /** chat-3ab: the most a message may be. The box takes no more, and shows its count once the text is near it. */
  maxLength?: number
}) {
  const ownRef = useRef<HTMLTextAreaElement>(null)
  const box = inputRef ?? ownRef
  const text = value.trim()
  const over = maxLength != null && value.length > maxLength
  const near = maxLength != null && value.length >= maxLength * COUNT_FROM
  const canSend = text !== "" && !disabled && !over && !(evalMode && streaming)
  // Lock synchronously: a second press can arrive before the parent clears its controlled draft.
  const submitted = useRef(false)
  const composing = useRef(false)
  useLayoutEffect(() => { submitted.current = false }, [value, streaming])
  const send = () => {
    if (!canSend || (evalMode && (submitted.current || composing.current))) return
    if (evalMode) submitted.current = true
    preloadMarkdown()
    onSend(text)
  }

  // Native sizing handles wrapping and changes in column width without measuring on every keystroke.
  useEffect(() => {
    const el = box.current
    if (!el || (evalMode && globalThis.CSS?.supports?.("field-sizing", "content"))) return
    el.style.height = "auto"
    el.style.height = `${Math.min(el.scrollHeight, 160)}px`
  }, [value, box, evalMode])

  const sendLabel = evalMode ? SEND_TO_ASSISTANT : SEND_LABEL
  const actionClass = evalMode ? "ml-auto h-9 max-w-full gap-1.5 whitespace-normal shadow-sm motion-reduce:transition-none motion-reduce:hover:translate-y-0" : "h-8 w-8"
  return (
    <form
      className={cn("border border-default bg-surface shadow-sm transition-colors focus-within:border-accent/50 focus-within:ring-2 focus-within:ring-accent/20 motion-reduce:transition-none",
        RADIUS.card, evalMode && "min-w-0 shrink-0 focus-within:border-accent")}
      onSubmit={(e) => { e.preventDefault(); send() }}
      data-testid="chat-composer"
    >
      <textarea
        ref={box}
        value={value}
        onChange={(e) => onChange(e.target.value)}
        onFocus={preloadMarkdown}
        onCompositionStart={() => { composing.current = true }}
        onCompositionEnd={() => { composing.current = false }}
        onKeyDown={(e) => {
          if (e.key === "Enter" && !e.shiftKey && !e.nativeEvent.isComposing) {
            // Some IMEs finish composition before delivering the confirming Enter.
            if (evalMode && (composing.current || e.nativeEvent.keyCode === 229)) return
            e.preventDefault()
            if (!evalMode || !e.repeat) send()
          }
        }}
        placeholder={placeholder}
        rows={1}
        maxLength={maxLength}
        aria-label={MESSAGE_LABEL}
        aria-describedby={near ? "chat-composer-hint chat-composer-count" : "chat-composer-hint"}
        aria-invalid={over || undefined}
        className={cn("block max-h-40 min-h-10 w-full resize-none bg-transparent px-4 pb-2 pt-3 text-primary placeholder:text-muted focus:outline-none",
          evalMode && "field-sizing-content min-h-14 max-h-[min(10rem,30dvh)] leading-relaxed")}
        data-testid="chat-input"
      />
      {evalMode ? (
        <span id="chat-composer-hint" className={cn(TYPE.small, "block px-4 pb-2 text-secondary")} role="status">
          {streaming ? "Assistant is replying. Type now and send when it finishes." : COMPOSER_HINT}
        </span>
      ) : <span id="chat-composer-hint" className="sr-only">{COMPOSER_HINT}</span>}
      <div className={evalMode
        ? "flex flex-wrap items-center gap-2 px-3 pb-3"
        : "flex items-center justify-end gap-2 px-2.5 pb-2"}>
        {evalMode && extra}
        {near && maxLength != null && (
          <span id="chat-composer-count" className={cn(TYPE.small, "mr-auto pl-1.5 tabular-nums", over ? "text-danger-foreground" : "text-muted")}
            aria-live="polite" data-testid="chat-composer-count">
            {countText(value.length, maxLength)}
          </span>
        )}
        {!evalMode && extra}
        {streaming ? (
          <Button key={evalMode ? "stop" : undefined} type="button" size={evalMode ? "sm" : "icon"} variant="outline"
            className={actionClass} aria-label={STOP_LABEL} onClick={onStop} data-testid="chat-stop">
            <Square className="h-3 w-3 fill-current" aria-hidden />
            {evalMode && STOP_TEXT}
          </Button>
        ) : (
          <Button type="submit" size={evalMode ? "sm" : "icon"} className={actionClass} disabled={!canSend} aria-label={sendLabel} data-testid="chat-send">
            <Send className="h-3.5 w-3.5" aria-hidden />
            {evalMode && sendLabel}
          </Button>
        )}
      </div>
    </form>
  )
}
