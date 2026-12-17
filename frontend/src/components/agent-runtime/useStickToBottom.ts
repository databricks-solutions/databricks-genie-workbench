/**
 * A chat stream's pane that keeps the newest message in view: while the reader is at the bottom, new content
 * scrolls into view; once they scroll up, it stops following and `pinned` is false, so the pane can offer a jump to
 * the latest. Scrolling back to the bottom, or the jump, follows again. Shared by every face's chat.
 */
import { useCallback, useLayoutEffect, useRef, useState } from "react"

/** Within this many pixels of the bottom counts as at the bottom (a line's height, for sub-pixel rounding). */
export const AT_BOTTOM_PX = 24

/** Nested live turns stream independently of the assistant's items. For a one-shot reply or
 * late Markdown layout, use the last message even after its busy state has cleared. */
function responseStart(body: HTMLElement) {
  const busy = body.querySelector('[aria-busy="true"]')
  if (busy) return busy
  let last = body.lastElementChild
  if (last?.getAttribute("role") === "status") last = last.previousElementSibling
  return last?.hasAttribute("data-chat-transcript") ? last.lastElementChild : last
}

function readingOrEditing(el: HTMLElement) {
  const selection = el.ownerDocument.getSelection()
  if (selection && !selection.isCollapsed && el.contains(selection.anchorNode)) return true
  const focus = el.ownerDocument.activeElement
  return focus && el.contains(focus) && focus.matches("textarea, input, select, [contenteditable], [tabindex='-1']")
}

export function useStickToBottom<T extends HTMLElement>(content: unknown, evalMode = false, tolerance = AT_BOTTOM_PX) {
  const ref = useRef<T>(null)
  const bodyRef = useRef<HTMLDivElement>(null)
  const pinnedRef = useRef(true)
  const [pinned, setPinned] = useState(true)

  const pin = useCallback((next: boolean) => {
    if (pinnedRef.current === next) return
    pinnedRef.current = next
    setPinned(next)
  }, [])

  const onScroll = useCallback(() => {
    const el = ref.current
    if (!el) return
    pin(el.scrollHeight - el.scrollTop - el.clientHeight <= tolerance)
  }, [pin, tolerance])

  const follow = useCallback(() => {
    const el = ref.current
    if (!el) return
    if (!evalMode) {
      if (pinnedRef.current) el.scrollTop = el.scrollHeight
      return
    }
    if (!el.clientHeight) return // temporarily hidden behind question detail
    const bottom = Math.max(0, el.scrollHeight - el.clientHeight)
    if (!pinnedRef.current || readingOrEditing(el)) {
      pin(bottom - el.scrollTop <= tolerance)
      return
    }
    if (bottom <= el.scrollTop) return
    const response = bodyRef.current && responseStart(bodyRef.current)?.getBoundingClientRect()
    if (response?.height) {
      const start = el.scrollTop + response.top - el.getBoundingClientRect().top
      // Never rewind after an explicit jump past the start of this same answer.
      if (start >= el.scrollTop - 1 && start < bottom) {
        el.scrollTop = Math.max(0, start)
        pin(bottom - start <= tolerance)
        return
      }
    }
    el.scrollTop = bottom
  }, [evalMode, pin, tolerance])

  // Observe actual layout instead of measuring on every token. The inner flow grows with
  // nested answers, editors and Markdown; the viewport changes with the composer and rail.
  useLayoutEffect(() => {
    if (!evalMode || !ref.current || !bodyRef.current || typeof ResizeObserver === "undefined") return
    const observer = new ResizeObserver(follow)
    observer.observe(ref.current)
    observer.observe(bodyRef.current)
    return () => observer.disconnect()
  }, [evalMode, follow])

  useLayoutEffect(() => {
    if (!evalMode || typeof ResizeObserver === "undefined") follow()
  }, [content, evalMode, follow])

  const jump = useCallback(() => {
    const el = ref.current
    if (!el) return
    el.scrollTop = evalMode ? el.scrollHeight - el.clientHeight : el.scrollHeight
    if (evalMode) el.focus({ preventScroll: true })
    pin(true)
  }, [evalMode, pin])

  return { ref, bodyRef, onScroll, pinned, jump }
}
