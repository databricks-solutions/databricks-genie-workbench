/**
 * Info icons: an ⓘ on a term's first use on a screen, at most 20
 * per screen. A `TermScope` is one screen; each `TermMark` is one use, and the
 * scope picks the first use of each term in document order. A use inside
 * `hidden` (a tab panel kept mounted) isn't on the screen, so it never counts.
 */
import { createContext, Fragment, useCallback, useContext, useEffect, useId, useLayoutEffect, useMemo, useRef, useState } from "react"
import { createPortal } from "react-dom"
import type { ReactNode } from "react"
import { cn } from "@/lib/utils"
import { glossaryEntry, nameFor, termTokens } from "@/lib/genie-one-eval-glossary"
import type { GlossaryEntry } from "@/lib/genie-one-eval-glossary"
import { RADIUS, TYPE } from "./visual-tokens"

export const MAX_ICONS_PER_SCREEN = 20

interface Registry {
  register: (id: string, key: string, el: HTMLElement) => void
  unregister: (id: string) => void
  recompute: () => void
}

const RegistryContext = createContext<Registry | null>(null)
const ShownContext = createContext<ReadonlySet<string>>(new Set())

function documentOrder(a: HTMLElement, b: HTMLElement): number {
  if (a === b) return 0
  return a.compareDocumentPosition(b) & Node.DOCUMENT_POSITION_FOLLOWING ? -1 : 1
}

/** The uses that get an ⓘ: the first shown use of each term, in document order, the first `max` of those. */
function firstUses(uses: ReadonlyMap<string, { key: string; el: HTMLElement }>, max: number): Set<string> {
  const ordered = [...uses.entries()]
    .filter(([, u]) => u.el.isConnected && u.el.closest("[hidden]") == null)
    .sort(([, a], [, b]) => documentOrder(a.el, b.el))
  const seen = new Set<string>()
  const shown = new Set<string>()
  for (const [id, u] of ordered) {
    if (seen.has(u.key)) continue
    seen.add(u.key)
    if (shown.size < max) shown.add(id)
  }
  return shown
}

const sameSet = (a: ReadonlySet<string>, b: ReadonlySet<string>) => a.size === b.size && [...a].every((x) => b.has(x))

export function TermScope({ children, max = MAX_ICONS_PER_SCREEN }: { children: ReactNode; max?: number }) {
  const uses = useRef(new Map<string, { key: string; el: HTMLElement }>())
  const [shown, setShown] = useState<ReadonlySet<string>>(() => new Set())
  // Settles: an unchanged set keeps its identity, so nothing renders again.
  const recompute = useCallback(() => {
    setShown((prev) => {
      const next = firstUses(uses.current, max)
      return sameSet(prev, next) ? prev : next
    })
  }, [max])
  const register = useCallback((id: string, key: string, el: HTMLElement) => {
    uses.current.set(id, { key, el })
    recompute()
  }, [recompute])
  const unregister = useCallback((id: string) => {
    uses.current.delete(id)
    recompute()
  }, [recompute])
  useLayoutEffect(recompute)
  const registry = useMemo(() => ({ register, unregister, recompute }), [register, unregister, recompute])
  return (
    <RegistryContext.Provider value={registry}>
      <ShownContext.Provider value={shown}>{children}</ShownContext.Provider>
    </RegistryContext.Provider>
  )
}

/** One use of a term, placed right after it (or after a chip or button that names it). */
export function TermMark({ term, name }: { term: string; name?: string }) {
  const registry = useContext(RegistryContext)
  const shown = useContext(ShownContext)
  const id = useId()
  const ref = useRef<HTMLSpanElement>(null)
  const entry = glossaryEntry(term)
  useLayoutEffect(() => {
    if (registry == null || ref.current == null || entry == null) return
    registry.register(id, term, ref.current)
    return () => registry.unregister(id)
  }, [registry, id, term, entry])
  // A use that renders may have moved (a sort, a shown tab) without its scope rendering.
  useLayoutEffect(() => registry?.recompute())
  return (
    <span ref={ref} data-term-use={term}>
      {entry != null && shown.has(id) && <InfoIcon entry={entry} name={name ?? entry.names[0]} />}
    </span>
  )
}

/** Screen text with a `TermMark` after each glossary term it uses. */
export function TermText({ children }: { children: string }) {
  const tokens = termTokens(children)
  if (tokens.length === 0) return <>{children}</>
  const parts: ReactNode[] = []
  let at = 0
  for (const t of tokens) {
    const entry = glossaryEntry(t.key)
    parts.push(
      <Fragment key={t.index}>
        {children.slice(at, t.index + t.text.length)}
        <TermMark term={t.key} name={entry ? nameFor(entry, t.text) : undefined} />
      </Fragment>,
    )
    at = t.index + t.text.length
  }
  parts.push(children.slice(at))
  return <>{parts}</>
}

const EDGE_PX = 8
/** The popover's gap from its ⓘ (the old `mt-1`). */
const GAP_PX = 4

interface Box { left: number; top: number; right: number; bottom: number }

const clamp = (v: number, lo: number, hi: number) => Math.max(lo, Math.min(v, hi))

/**
 * Where a `w` × `h` popover goes, in viewport coordinates (`position: fixed`), from its ⓘ's box:
 * below the ⓘ; above it when it would cross the viewport's bottom; right-aligned to it when it
 * would cross the right edge; clamped so it never leaves the viewport.
 */
function placePopover(anchor: Box, w: number, h: number, vw: number, vh: number): { left: number; top: number } {
  const x = anchor.left + w <= vw - EDGE_PX ? anchor.left : anchor.right - w
  const y = anchor.bottom + GAP_PX + h <= vh - EDGE_PX ? anchor.bottom + GAP_PX : anchor.top - GAP_PX - h
  return { left: clamp(x, EDGE_PX, vw - EDGE_PX - w), top: clamp(y, EDGE_PX, vh - EDGE_PX - h) }
}

/** Whether `node` is `box` or inside it. */
const within = (box: HTMLElement | null, node: EventTarget | null) => node instanceof Node && box?.contains(node) === true

/**
 * The ⓘ: a 24 × 24 px button labelled "What is {name}?". Hover, click or focus
 * opens the explanation, a popover rendered into `document.body` and placed
 * from the ⓘ with `position: fixed`, so a clipped or scrolling ancestor (a
 * table's wrapper, a card) can't cut it off. It follows the ⓘ on scroll and
 * resize while open. A click pins it or closes it; Esc or a click anywhere
 * else (another ⓘ too) closes it; a click inside the popover doesn't. While
 * closed, the explanation is a visually hidden description in the ⓘ's wrapper,
 * so the button always has its description (`aria-describedby`).
 */
export function InfoIcon({ entry, name }: { entry: GlossaryEntry; name: string }) {
  const popId = useId()
  const descId = useId()
  const wrap = useRef<HTMLSpanElement>(null)
  const pop = useRef<HTMLSpanElement>(null)
  const [hover, setHover] = useState(false)
  const [focused, setFocused] = useState(false)
  const [pinned, setPinned] = useState(false)
  const [at, setAt] = useState<{ left: number; top: number } | null>(null)
  const open = hover || focused || pinned
  const close = useCallback(() => {
    setHover(false)
    setFocused(false)
    setPinned(false)
  }, [])
  useEffect(() => {
    if (!open) return
    // Captured, and stopped: Esc closes the explanation, not the panel or dialog around it.
    const onKey = (e: KeyboardEvent) => {
      if (e.key !== "Escape") return
      e.stopPropagation()
      close()
    }
    const onClick = (e: MouseEvent) => {
      if (!(within(wrap.current, e.target) || within(pop.current, e.target))) close()
    }
    document.addEventListener("keydown", onKey, true)
    document.addEventListener("click", onClick, true)
    return () => {
      document.removeEventListener("keydown", onKey, true)
      document.removeEventListener("click", onClick, true)
    }
  }, [open, close])
  useLayoutEffect(() => {
    if (!open) return
    // Measured from the ⓘ's box now, and again on every scroll (any container, hence capture) and resize.
    const place = () => {
      const a = wrap.current?.getBoundingClientRect()
      const p = pop.current
      if (a == null || p == null) return
      const next = placePopover(a, p.offsetWidth, p.offsetHeight, window.innerWidth, window.innerHeight)
      setAt((prev) => (prev?.left === next.left && prev?.top === next.top ? prev : next))
    }
    place()
    window.addEventListener("resize", place)
    window.addEventListener("scroll", place, true)
    return () => {
      window.removeEventListener("resize", place)
      window.removeEventListener("scroll", place, true)
    }
  }, [open])
  const toggle = () => {
    if (pinned) close()
    else setPinned(true)
  }
  return (
    <span
      ref={wrap}
      className="relative ml-0.5 inline-flex align-middle"
      data-term={entry.key}
      onMouseEnter={() => setHover(true)}
      onMouseLeave={() => setHover(false)}
    >
      <button
        type="button"
        aria-label={`What is ${name}?`}
        aria-describedby={open ? popId : descId}
        aria-expanded={open}
        className={cn("inline-flex h-6 w-6 items-center justify-center text-muted hover:text-accent focus-visible:outline-2 focus-visible:outline-offset-1 focus-visible:outline-accent", RADIUS.round)}
        onClick={toggle}
        onFocus={() => setFocused(true)}
        // Focus moving into the popover (a click on it) keeps the explanation open.
        onBlur={(e) => { if (!within(pop.current, e.relatedTarget)) { setFocused(false); setPinned(false) } }}
        data-testid="g1e-term-icon"
      >
        <span aria-hidden>ⓘ</span>
      </button>
      <span id={descId} data-term-explanation className="sr-only">
        <strong>{entry.term}.</strong> {entry.explanation}
      </span>
      {open && createPortal(
        <span
          ref={pop}
          id={popId}
          role="tooltip"
          tabIndex={-1}
          onBlur={(e) => { if (!within(wrap.current, e.relatedTarget)) close() }}
          style={{ position: "fixed", left: at?.left ?? 0, top: at?.top ?? 0, visibility: at == null ? "hidden" : "visible" }}
          className={cn(
            "z-50 w-72 max-w-[calc(100vw-2rem)] border border-default bg-surface px-3 py-2 text-left font-normal leading-relaxed text-secondary shadow-lg", TYPE.small, RADIUS.control,
          )}
        >
          <strong className="text-primary">{entry.term}.</strong> {entry.explanation}
        </span>,
        document.body,
      )}
    </span>
  )
}
