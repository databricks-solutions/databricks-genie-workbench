import { useCallback, useLayoutEffect, useRef, useState, type ReactNode } from "react"
import { Button } from "@/components/ui/button"
import { cn } from "@/lib/utils"
import { RADIUS } from "../../v2/shell/visual-tokens"

interface ViewportProps {
  children: ReactNode
  content: unknown
  /** Only a deliberate user turn changes this; never set from restored history. */
  pinId?: string
  failureId?: string
  jumpText: string
  announce: string | null
  renderFooter?: (atEnd: boolean) => ReactNode
}

/** Preserve a visible block across reflow. Native scrolling takes priority over a stale measurement. */
function readingAnchor(log: HTMLElement) {
  const { top, left, width } = log.getBoundingClientRect()
  const selection = document.getSelection()
  const node = selection && !selection.isCollapsed ? selection.anchorNode : null
  const selected = node instanceof Element ? node : node?.parentElement
  const hit = selected && log.contains(selected) ? selected : document.elementFromPoint?.(left + Math.min(48, width / 2), top + 12)
  const block = hit?.closest("p, tr, pre, article, [data-kind]")
  return block && log.contains(block)
    ? { block, top: block.getBoundingClientRect().top - top, scrollTop: log.scrollTop }
    : null
}

/** Extra scroll range only buys headroom for a new question. It isn't unread content. */
export function ConversationViewport({ children, content, pinId, failureId, jumpText, announce, renderFooter }: ViewportProps) {
  const pane = useRef<HTMLDivElement>(null)
  const extent = useRef<HTMLDivElement>(null)
  const body = useRef<HTMLDivElement>(null)
  const reserve = useRef<HTMLDivElement>(null)
  const pinned = useRef<string | undefined>(undefined)
  // Recheck a failure after reflow only while the reader stays where we left them.
  const recoveryTop = useRef<number | null>(null)
  const anchor = useRef<ReturnType<typeof readingAnchor>>(null)
  const [position, setPosition] = useState<"end" | "near" | "away">("end")

  const releaseIfMoved = useCallback((log: HTMLElement) => {
    if (recoveryTop.current !== null && Math.abs(log.scrollTop - recoveryTop.current) > 1) recoveryTop.current = null
  }, [])

  const track = useCallback(() => {
    const log = pane.current!
    releaseIfMoved(log)
    const remaining = log.scrollHeight - reserve.current!.offsetHeight - log.clientHeight - log.scrollTop
    setPosition(remaining > 48 ? "away" : remaining > 1 ? "near" : "end")
    anchor.current = readingAnchor(log)
  }, [releaseIfMoved])

  const measure = useCallback(() => {
    const log = pane.current
    if (!log || !extent.current || !body.current) return
    if (!log.clientHeight) {
      pinned.current = pinId
      return
    }
    const top = log.getBoundingClientRect().top
    const question = pinId && body.current.querySelector<HTMLElement>(`[data-question-turn="${pinId}"]`)
    const previous = anchor.current
    releaseIfMoved(log)
    if (question && pinId !== pinned.current) {
      const bubble = question.getBoundingClientRect()
      const text = question.querySelector("p")?.getBoundingClientRect()
      const start = log.scrollTop + bubble.top - top
      // Pin the last line alongside Edit, not the trailing edge of the bubble.
      const end = log.scrollTop + (text?.height ? text.bottom : bubble.bottom) - top
      const answerRoom = Math.min(104, log.clientHeight * 0.45)
      const target = Math.max(0, start - 8, end + answerRoom - log.clientHeight)
      // A placeholder can shrink before the receipt arrives. Keep the range
      // through that layout, before the browser can clamp scrollTop.
      extent.current.style.minHeight = `${target + log.clientHeight}px`
      log.scrollTop = target
      pinned.current = pinId
      recoveryTop.current = log.scrollTop
    } else {
      if (previous?.block.isConnected && Math.abs(log.scrollTop - previous.scrollTop) <= 1) {
        log.scrollTop += previous.block.getBoundingClientRect().top - top - previous.top
      }
      // Consume the reserve as content grows. Never advance past the current reading position.
      extent.current.style.minHeight = `${log.scrollTop + log.clientHeight}px`
    }
    const error = failureId && body.current.querySelector<HTMLElement>('[data-kind="error"]:last-child')
    if (error && recoveryTop.current !== null) {
      const rect = error.getBoundingClientRect()
      const selection = document.getSelection()
      const editing = log.contains(document.activeElement) && document.activeElement?.matches("input, textarea, select, [contenteditable]")
      if (editing || (selection && !selection.isCollapsed && log.contains(selection.anchorNode))) recoveryTop.current = null
      else if (rect.bottom > top + log.clientHeight) log.scrollTop += rect.bottom - top - log.clientHeight
      else if (rect.top < top && rect.height <= log.clientHeight) log.scrollTop += rect.top - top
    }
    if (recoveryTop.current !== null) recoveryTop.current = log.scrollTop
    track()
  }, [pinId, failureId, releaseIfMoved, track])

  const fallbackLayout = typeof ResizeObserver === "undefined" ? content : undefined
  useLayoutEffect(() => {
    // eslint-disable-next-line react-hooks/set-state-in-effect -- measure actual clipping after pinning, before the footer paints
    measure()
    if (typeof ResizeObserver === "undefined") return
    const observer = new ResizeObserver(measure)
    observer.observe(pane.current!)
    observer.observe(body.current!)
    return () => observer.disconnect()
  }, [measure, fallbackLayout])

  useLayoutEffect(() => {
    const log = pane.current!
    const selected = () => {
      if (log.contains(document.getSelection()?.anchorNode ?? null)) anchor.current = readingAnchor(log)
    }
    document.addEventListener("selectionchange", selected)
    return () => document.removeEventListener("selectionchange", selected)
  }, [])

  const jump = () => {
    const log = pane.current!
    log.scrollTop = Math.max(0, log.scrollHeight - reserve.current!.offsetHeight - log.clientHeight)
    log.focus({ preventScroll: true })
    track()
  }
  return (
    <>
      <div ref={pane} onScroll={track} tabIndex={0} data-testid="chat-pane" role="log" aria-live="off" aria-label="Conversation"
        className="min-h-0 flex-1 overflow-y-auto overscroll-contain pr-1 focus-visible:outline-accent">
        <div ref={extent} className="flex flex-col">
          <div ref={body} className="flow-root min-w-0 shrink-0 wrap-anywhere">{children}</div>
          <div ref={reserve} className="grow" aria-hidden data-testid="chat-reserve" />
        </div>
      </div>
      <p role="status" aria-live="polite" data-testid="chat-announce" className="sr-only">{announce}</p>
      <div className="h-8 shrink-0 self-center" data-testid="chat-jump-slot">
        {position === "away" && (
          <Button type="button" size="sm" variant="outline" data-testid="chat-jump"
            className={cn(RADIUS.round, "bg-surface motion-reduce:transition-none")} onClick={jump}>
            {jumpText}
          </Button>
        )}
      </div>
      {renderFooter?.(position === "end")}
    </>
  )
}
