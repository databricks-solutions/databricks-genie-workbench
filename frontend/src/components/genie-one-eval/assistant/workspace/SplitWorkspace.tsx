import { useLayoutEffect, useRef, useState, type KeyboardEvent, type ReactNode, type RefObject } from "react"
import { ArrowLeft, RotateCcw, X } from "lucide-react"
import { Button } from "@/components/ui/button"
import { cn } from "@/lib/utils"
import { RADIUS, TYPE } from "../../v2/shell/visual-tokens"
import "./workspace.css"

const WIDTH_KEY = "g1e-advisor-width-rem"
const MIN = 22
const MAX = 36
const clamp = (width: number, max: number) => Math.min(max, Math.max(MIN, width))
const rem = () => parseFloat(getComputedStyle(document.documentElement).fontSize) || 16

function preference() {
  try {
    const width = Number(localStorage.getItem(WIDTH_KEY))
    if (width >= MIN && width <= MAX) return width
  } catch { /* Storage may be unavailable. */ }
  return null
}

function available(panel?: HTMLElement | null) {
  const viewport = window.visualViewport?.width || window.innerWidth
  const space = Math.min(viewport, panel?.parentElement?.clientWidth || viewport) / rem()
  // Leave a readable results column and a 1rem gutter.
  return { sheet: space < 48, max: Math.min(MAX, Math.floor(space - 26)), preferred: Math.round(viewport / rem() * 0.35) }
}

interface Props {
  children: ReactNode
  runId: string
  onClose: () => void
  returnFocusTo?: HTMLElement | RefObject<HTMLElement | null> | null
  input: RefObject<HTMLTextAreaElement | null>
  info: ReactNode
  dismissLabel?: string
}

/** Keep one subtree while the available results width changes, including at effective zoom. */
export function SplitWorkspace({ children, onClose, returnFocusTo, input, info, runId, dismissLabel }: Props) {
  const panel = useRef<HTMLElement>(null)
  const opener = useRef<HTMLElement | null>(null)
  const [preferred, setPreferred] = useState(preference)
  const [bounds, setBounds] = useState(() => available())
  const { sheet, max } = bounds
  const width = clamp(preferred ?? Math.max(25, Math.min(34, bounds.preferred)), max)
  const drag = useRef<{ x: number; width: number } | null>(null)
  function resize(next: number | null) {
    const value = next == null ? null : clamp(Math.round(next), max)
    setPreferred(value)
    try {
      if (value == null) localStorage.removeItem(WIDTH_KEY)
      else localStorage.setItem(WIDTH_KEY, String(value))
    } catch { /* The current panel still resizes. */ }
  }

  useLayoutEffect(() => {
    const node = panel.current!
    const before = document.activeElement
    if (before instanceof HTMLElement && !node.contains(before)) opener.current = before
    const viewport = window.visualViewport
    const measure = () => {
      const next = available(node)
      setBounds(prev => prev.sheet === next.sheet && prev.max === next.max && prev.preferred === next.preferred ? prev : next)
      const offset = viewport?.offsetTop ?? 0
      const height = viewport?.height ?? window.innerHeight
      node.style.setProperty("--review-top", `${offset}px`)
      node.style.setProperty("--review-height", `${height}px`)
      node.style.setProperty("--review-room", `${Math.max(0, height + offset - node.getBoundingClientRect().top - 12)}px`)
    }
    measure()
    const observer = typeof ResizeObserver !== "undefined" ? new ResizeObserver(measure) : null
    observer?.observe(node.parentElement!)
    window.addEventListener("resize", measure)
    window.addEventListener("scroll", measure, { passive: true })
    viewport?.addEventListener("resize", measure)
    viewport?.addEventListener("scroll", measure)
    ;(input.current ?? node.querySelector("button"))?.focus({ preventScroll: true })
    return () => {
      observer?.disconnect()
      window.removeEventListener("resize", measure)
      window.removeEventListener("scroll", measure)
      viewport?.removeEventListener("resize", measure)
      viewport?.removeEventListener("scroll", measure)
    }
  }, [input])

  useLayoutEffect(() => {
    if (!sheet) return
    const others: HTMLElement[] = []
    const root = panel.current!
    for (let node: HTMLElement | null = root; node && node !== document.body; node = node.parentElement) {
      for (const sibling of node.parentElement?.children ?? []) {
        if (sibling !== node && sibling instanceof HTMLElement && !sibling.hasAttribute("inert")) {
          sibling.setAttribute("inert", "")
          others.push(sibling)
        }
      }
    }
    const contain = () => {
      if (!root.contains(document.activeElement)) (input.current ?? root.querySelector("button"))?.focus({ preventScroll: true })
    }
    contain()
    document.addEventListener("focusin", contain)
    return () => {
      document.removeEventListener("focusin", contain)
      for (const node of others) node.removeAttribute("inert")
    }
  }, [sheet, input])

  function close() {
    const trigger = returnFocusTo instanceof HTMLElement ? returnFocusTo : returnFocusTo?.current
    const target = trigger?.isConnected ? trigger : opener.current
    onClose()
    queueMicrotask(() => { if (target?.isConnected) target.focus({ preventScroll: true }) })
  }

  function keyDown(event: KeyboardEvent<HTMLElement>) {
    if (event.defaultPrevented || event.nativeEvent.isComposing || event.nativeEvent.keyCode === 229) return
    if (event.key === "Escape") {
      event.preventDefault()
      event.stopPropagation()
      const menu = event.currentTarget.querySelector<HTMLDetailsElement>("[data-review-info][open]")
      if (menu) {
        menu.open = false
        menu.querySelector("summary")?.focus()
      } else if (!event.repeat) close()
    }
    if (!sheet || event.key !== "Tab") return
    const items = [...event.currentTarget.querySelectorAll<HTMLElement>("button:not(:disabled), textarea, summary, [tabindex='0']")]
      .filter(el => !el.closest("[hidden], [inert]") && !el.parentElement?.closest("details:not([open]) > :not(summary)"))
    const first = items[0]
    const last = items.at(-1)
    if (event.target === (event.shiftKey ? first : last)) {
      event.preventDefault()
      ;(event.shiftKey ? last : first)?.focus()
    }
  }

  return (
    <aside ref={panel} role={sheet ? "dialog" : "complementary"} aria-modal={sheet || undefined}
      aria-label="Run review assistant" data-testid="g1e-run-assistant" data-run-id={runId} onKeyDown={keyDown}
      style={sheet ? undefined : { width: `${width}rem` }}
      className={cn("g1e-review flex min-h-0 min-w-0 flex-col border border-default bg-surface text-primary",
        sheet ? "fixed inset-0 z-50" : ["g1e-review-dock sticky ml-4", RADIUS.card])}>
      {!sheet && <div role="separator" tabIndex={0} aria-orientation="vertical" aria-label="Advisor width"
        aria-valuemin={MIN} aria-valuemax={max} aria-valuenow={width} aria-valuetext={`${width} rem`}
        className="absolute -left-4 inset-y-0 flex w-4 touch-none cursor-col-resize items-center justify-center focus-visible:outline-accent"
        onPointerDown={event => {
          if (event.button !== 0) return
          drag.current = { x: event.clientX, width }
          event.currentTarget.setPointerCapture(event.pointerId)
        }}
        onPointerMove={event => {
          if (drag.current) resize(drag.current.width + (drag.current.x - event.clientX) / rem())
        }}
        onLostPointerCapture={() => { drag.current = null }}
        onDoubleClick={() => resize(null)}
        onKeyDown={event => {
          const next = { ArrowLeft: width + 1, ArrowRight: width - 1, Home: MIN, End: max, Enter: null }
          if (Object.hasOwn(next, event.key)) {
            event.preventDefault()
            resize(next[event.key as keyof typeof next])
          }
        }}>
        <span className={cn(RADIUS.round, "h-12 w-1 bg-current opacity-30")} />
      </div>}
      <header className="relative flex shrink-0 items-center gap-1 border-b border-default px-2 py-1">
        {sheet && <Button type="button" variant="ghost" size="sm" onClick={close}
          aria-label="Back to results" data-testid="g1e-assistant-back"><ArrowLeft aria-hidden /> Back</Button>}
        <h2 className={cn(TYPE.chatDetail, "mr-auto min-w-0 font-semibold")}>Ask about this run</h2>
        {info}
        {!sheet && <>
          <Button type="button" variant="ghost" size="sm" aria-label="Reset Advisor width" title="Reset width"
            data-testid="g1e-assistant-reset-width" onClick={() => resize(null)}><RotateCcw aria-hidden /></Button>
          <Button type="button" variant="ghost" size="sm" aria-label="Close review assistant"
            data-testid="g1e-assistant-close" onClick={close}><X aria-hidden /></Button>
        </>}
      </header>
      {children}
      {dismissLabel && <Button type="button" size="sm" className="m-2 self-end" onClick={close}>{dismissLabel}</Button>}
    </aside>
  )
}
