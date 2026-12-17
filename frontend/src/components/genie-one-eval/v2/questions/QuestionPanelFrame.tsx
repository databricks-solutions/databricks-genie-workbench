/**
 * The Question panel's frame (ux-spec Screen 8), one panel wherever it opens: the Run screen's Questions, and
 * the Benchmark. A side panel beside the table, or a page; its position, J and K, Esc, and
 * focus on its heading whenever the question, or whether it has loaded, changes.
 */
import { useEffect } from "react"
import type { ReactNode, RefObject } from "react"
import { X } from "lucide-react"
import { cn } from "@/lib/utils"
import { RADIUS } from "../shell/visual-tokens"

export interface QuestionPanelFrameProps {
  questionId: string
  /** 1-based place in the order J and K step through; null when the question isn't in it. */
  position: { index: number; total: number } | null
  /** A page with its own URL, not a side panel. */
  page: boolean
  /** The body's state, as `data-state`. */
  state: string
  /** The heading the body mounts; it takes focus when `questionId` or `state` changes. */
  headingRef: RefObject<HTMLHeadingElement | null>
  onPrev: () => void
  onNext: () => void
  onClose: () => void
  /** Absent where the panel has no page of its own: no expand control. */
  onTogglePage?: () => void
  children: ReactNode
}

function isTyping(target: EventTarget | null): boolean {
  if (!(target instanceof HTMLElement)) return false
  return target.isContentEditable || ["INPUT", "TEXTAREA", "SELECT"].includes(target.tagName)
}

export function QuestionPanelFrame({ questionId, position, page, state, headingRef, onPrev, onNext, onClose, onTogglePage, children }: QuestionPanelFrameProps) {
  // The loading heading and the loaded one are different elements: focus whichever is mounted.
  useEffect(() => { headingRef.current?.focus() }, [headingRef, questionId, state])

  useEffect(() => {
    const onKey = (event: KeyboardEvent) => {
      if (headingRef.current?.closest("[hidden]") || event.metaKey || event.ctrlKey || event.altKey || isTyping(event.target)) return
      if (event.key === "Escape") { event.preventDefault(); onClose() }
      else if (event.key === "j" || event.key === "J") { event.preventDefault(); onNext() }
      else if (event.key === "k" || event.key === "K") { event.preventDefault(); onPrev() }
    }
    window.addEventListener("keydown", onKey)
    return () => window.removeEventListener("keydown", onKey)
  }, [headingRef, onClose, onNext, onPrev])

  const hasPrev = position != null && position.index > 1
  const hasNext = position != null && position.index < position.total
  return (
    <aside
      aria-labelledby="g1e-panel-title"
      className={cn("flex flex-col bg-surface", page
        ? cn("min-h-[60vh] border border-default", RADIUS.card)
        // Above the app header (z-50), as the prototype's panel is, so its own controls are never covered.
        : "fixed inset-y-0 right-0 z-[55] w-[min(600px,96vw)] border-l border-default shadow-xl")}
      data-testid="g1e-panel"
      data-page={page || undefined}
      data-state={state}
    >
      <div className="flex items-center gap-2 border-b border-default px-4 py-2 text-secondary">
        <span className="flex-1" data-testid="g1e-panel-position">
          {position ? `Question ${position.index} of ${position.total}` : "Question"}
        </span>
        {onTogglePage && (
          <button type="button" onClick={onTogglePage} className={cn("px-1.5 py-0.5 hover:text-primary", RADIUS.control)}
            aria-label={page ? "Back to the side panel" : "Open as a page"} data-testid="g1e-panel-expand">⤢</button>
        )}
        <button type="button" onClick={onPrev} disabled={!hasPrev} className={cn("px-1.5 py-0.5 hover:text-primary disabled:opacity-40", RADIUS.control)}
          aria-label="K, previous question" aria-keyshortcuts="k" data-testid="g1e-panel-prev"><span aria-hidden="true">↑ </span>K</button>
        <button type="button" onClick={onNext} disabled={!hasNext} className={cn("px-1.5 py-0.5 hover:text-primary disabled:opacity-40", RADIUS.control)}
          aria-label="J, next question" aria-keyshortcuts="j" data-testid="g1e-panel-next"><span aria-hidden="true">↓ </span>J</button>
        <button type="button" onClick={onClose} className={cn("p-1 hover:text-primary", RADIUS.control)} aria-label="Close (Esc)" data-testid="g1e-panel-close">
          <X className="h-4 w-4" aria-hidden />
        </button>
      </div>
      <div className="flex-1 space-y-5 overflow-y-auto p-4">
        {children}
      </div>
    </aside>
  )
}
