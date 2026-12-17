import { useCallback, useImperativeHandle, useLayoutEffect, useRef, useState, type ReactNode, type RefObject } from "react"
import { ArrowDown } from "lucide-react"
import { Button } from "@/components/ui/button"
import { cn } from "@/lib/utils"
import { RADIUS } from "../../v2/shell/visual-tokens"
import { entries, restorePosition, type ReadingPosition } from "./reading-position"

/** A deliberate Send pins once. A return, in contrast, restores the original turn and its offset. */
export function ReviewViewport({ children, pane: viewport, input, takePosition, ready, pinId, empty }: {
  children: ReactNode
  pane: RefObject<HTMLDivElement | null>
  input: RefObject<HTMLTextAreaElement | null>
  takePosition: () => ReadingPosition | undefined
  ready: boolean
  pinId?: string
  empty: boolean
}) {
  const pane = useRef<HTMLDivElement>(null)
  useImperativeHandle(viewport, () => pane.current!, [])
  const body = useRef<HTMLDivElement>(null)
  const reserve = useRef<HTMLDivElement>(null)
  const pinned = useRef<string | undefined>(undefined)
  const [away, setAway] = useState(false)
  const anchor = useRef<{ node: HTMLElement; top: number; scroll: number } | null>(null)

  const track = useCallback(() => {
    const log = pane.current!
    const top = log.getBoundingClientRect().top
    const node = entries(log).find(item => item.getBoundingClientRect().bottom > top)
    anchor.current = node ? { node, top: node.getBoundingClientRect().top - top, scroll: log.scrollTop } : null
    setAway(body.current!.offsetHeight - log.clientHeight - log.scrollTop > 48)
  }, [])

  useLayoutEffect(() => {
    const log = pane.current!
    const content = body.current!
    const spacer = reserve.current!
    // A skeleton or fresh review has no previous turn to anchor.
    if (empty) {
      spacer.style.height = "0px"
      log.scrollTop = 0
      pinned.current = undefined
      track()
      return
    }
    const measure = () => {
      const top = log.getBoundingClientRect().top
      const saved = ready && takePosition()
      const previous = anchor.current
      const question = pinId && entries(log).find(node => node.dataset.reviewTurn === pinId)?.querySelector("[data-question-turn]")
      let target = log.scrollTop
      if (saved) {
        target = restorePosition(log, input.current, saved)
      } else if (question && pinned.current !== pinId) {
        const rect = question.getBoundingClientRect()
        const start = log.scrollTop + rect.top - top
        target = Math.max(0, start - 8, start + rect.height + Math.min(104, log.clientHeight * .45) - log.clientHeight)
        pinned.current = pinId
      } else if (previous?.node.isConnected && Math.abs(log.scrollTop - previous.scroll) <= 1) {
        target += previous.node.getBoundingClientRect().top - top - previous.top
      }
      spacer.style.height = `${Math.max(0, target + log.clientHeight - content.offsetHeight)}px`
      log.scrollTop = target
      track()
    }
    measure()
    if (typeof ResizeObserver === "undefined") return
    const observer = new ResizeObserver(measure)
    observer.observe(log)
    observer.observe(content)
    return () => observer.disconnect()
  }, [empty, input, takePosition, ready, pinId, track])

  return <>
    <div ref={pane} onScroll={track} role="region" aria-label="Saved run and review" tabIndex={0}
      className="min-h-0 flex-1 overflow-y-auto overscroll-contain [overflow-anchor:none]">
      <div ref={body} className="space-y-6 px-3.5 py-3">{children}</div>
      <div ref={reserve} aria-hidden />
    </div>
    {!empty && away && <Button type="button" size="sm" variant="outline" className={cn(RADIUS.round, "shrink-0 self-center")}
      data-testid="g1e-assistant-jump-latest" onClick={() => {
        const log = pane.current!
        log.scrollTop = Math.max(0, body.current!.offsetHeight - log.clientHeight)
        log.focus({ preventScroll: true })
        track()
      }}><ArrowDown aria-hidden />Jump to latest</Button>}
  </>
}
