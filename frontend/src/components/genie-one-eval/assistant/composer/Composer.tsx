import { useLayoutEffect, useRef, type ReactNode, type RefObject } from "react"
import { Send, Square } from "lucide-react"
import { COMPOSER_HINT, MESSAGE_LABEL, STOP_LABEL, STOP_TEXT, countText } from "@/components/agent-runtime/chat-ui/chat-ui-copy"
import { Button } from "@/components/ui/button"
import { cn } from "@/lib/utils"
import { RADIUS, TYPE } from "../../v2/shell/visual-tokens"

interface ComposerProps {
  inputRef: RefObject<HTMLTextAreaElement | null>
  value: string
  onChange: (value: string) => void
  placeholder: string
  maxLength: number
  sendLabel: string
  busy: boolean
  sent: boolean
  onSend: (message: string) => boolean
  onStop: () => void
  onFocus?: () => void
  extra?: ReactNode
}

const finePointer = () => window.matchMedia?.("(pointer: fine)").matches === true

/** The owner decides whether a send is accepted. No input, focus or layout event dispatches a turn. */
export function Composer({ inputRef, value, onChange, placeholder, maxLength, sendLabel, busy, sent,
  onSend, onStop, onFocus, extra }: ComposerProps) {
  const composing = useRef(false)
  const activated = useRef(false)
  const over = value.length > maxLength
  const near = value.length >= maxLength * 0.9
  const canSend = !busy && !over && !!value.trim()
  useLayoutEffect(() => { activated.current = false }, [busy, value])

  // Native field sizing follows wrapping, including a column resize. Older browsers need a width observer.
  useLayoutEffect(() => {
    const input = inputRef.current
    if (!input || globalThis.CSS?.supports?.("field-sizing", "content")) return
    const grow = () => {
      const top = input.scrollTop
      input.style.height = "auto"
      input.style.height = `${input.scrollHeight}px`
      input.scrollTop = input.selectionEnd === input.value.length ? input.scrollHeight : top
    }
    grow()
    let width = input.clientWidth
    if (typeof ResizeObserver === "undefined") return
    const observer = new ResizeObserver(() => {
      if (width === input.clientWidth) return
      width = input.clientWidth
      grow()
    })
    observer.observe(input)
    return () => observer.disconnect()
  }, [inputRef, value])

  const activate = () => {
    if (activated.current || composing.current || (!busy && !canSend)) return
    activated.current = true
    if (busy) onStop()
    else if (!onSend(value.trim())) {
      activated.current = false
      return
    }
    inputRef.current?.focus({ preventScroll: true })
  }

  return (
    <form data-testid="chat-composer" onSubmit={(event) => {
      event.preventDefault()
      if (!busy) activate()
    }} onKeyDown={(event) => {
      if (event.defaultPrevented || composing.current || event.nativeEvent.isComposing || event.nativeEvent.keyCode === 229) return
      if (event.key === "Escape" && busy && finePointer() && !event.currentTarget.closest('[role="dialog"], [inert]')) {
        event.stopPropagation()
        event.preventDefault()
        if (!event.repeat) activate()
      }
      if (event.target !== inputRef.current || event.key !== "Enter" || event.shiftKey || event.ctrlKey || event.altKey || event.metaKey) return
      if (!finePointer() || (!canSend && !event.repeat)) return
      event.preventDefault()
      if (!event.repeat && canSend) activate()
    }}
      className={cn(RADIUS.card, "g1e-composer min-w-0 shrink-0 border border-default bg-surface shadow-sm focus-within:border-accent focus-within:ring-2 focus-within:ring-accent/25")}>
      <textarea ref={inputRef} rows={1} value={value} maxLength={maxLength} placeholder={placeholder}
        onChange={(event) => onChange(event.target.value)} onFocus={onFocus}
        onCompositionStart={() => { composing.current = true }}
        onCompositionEnd={() => { composing.current = false }}
        aria-label={MESSAGE_LABEL} aria-invalid={over || undefined}
        aria-describedby={near ? "chat-composer-hint chat-composer-count" : "chat-composer-hint"}
        data-testid="chat-input"
        className={cn(TYPE.chatBase, "block min-h-10 w-full field-sizing-content resize-none overflow-y-auto bg-transparent px-3 py-2 leading-normal text-primary placeholder:text-secondary focus:outline-none")} />
      <span id="chat-composer-hint" role="status" className={sent ? "sr-only" : cn(TYPE.small, "block px-3 text-secondary")}>
        {busy ? "Assistant is replying. Type now and send when it finishes." : (
          <>
            <span className="hidden [@media(pointer:fine)]:inline">{COMPOSER_HINT}</span>
            <span className="[@media(pointer:fine)]:hidden">Enter for a new line</span>
          </>
        )}
      </span>
      {near && <span id="chat-composer-count" aria-live="polite" data-testid="chat-composer-count"
        className={cn(TYPE.small, "block px-3 text-right tabular-nums", over ? "text-danger-foreground" : "text-secondary")}>
        {countText(value.length, maxLength)}
      </span>}
      <div className="flex min-w-0 items-center gap-1 p-1.5">
        {extra}
        <Button type="button" size="sm" variant={busy ? "outline" : "default"} disabled={!busy && !canSend}
          className="g1e-compose-action ml-auto shrink-0 gap-1.5 px-2 shadow-sm hover:translate-y-0 motion-reduce:transition-none"
          data-testid={busy ? "chat-stop" : "chat-send"} aria-label={busy ? STOP_LABEL : sendLabel}
          onKeyDown={(event) => {
            if (event.repeat && (event.key === "Enter" || event.key === " ")) event.preventDefault()
          }}
          onClick={(event) => {
            if (event.detail <= 1) activate()
          }}>
          {busy ? <Square className="size-3 fill-current" aria-hidden /> : <Send className="size-3.5" aria-hidden />}
          {busy ? STOP_TEXT : sendLabel}
          {busy && <span className={cn(TYPE.chatCaption, "font-normal")}>assistant</span>}
        </Button>
      </div>
    </form>
  )
}
