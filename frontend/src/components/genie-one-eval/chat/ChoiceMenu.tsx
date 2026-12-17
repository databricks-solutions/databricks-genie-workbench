/**
 * chat-3aa: the side panel's menu, the app's own (ModelPicker's popover) in place of a native select. A list of choices
 * in sections, each a title, a line under it and an optional figure at its end; with `search`, a box above that filters
 * by title (a combobox: the arrows move through what's shown, Enter picks, Escape closes). A press outside closes it.
 *
 * Type, radius and font come only from the shared tokens and components.
 */
import { useEffect, useId, useMemo, useRef, useState, type KeyboardEvent, type ReactNode } from "react"
import { Check } from "lucide-react"
import { RADIUS, TYPE } from "@/components/genie-one-eval/v2/shell/visual-tokens"
import { cn } from "@/lib/utils"
import { FIELD_FOCUS } from "./field-focus"

export interface Choice {
  id: string
  title: string
  line?: string
  /** A figure at the row's end (a run's score). */
  end?: string
  selected?: boolean
}

export interface ChoiceSection {
  label?: string
  choices: readonly Choice[]
}

export function ChoiceMenu({ label, sections, onPick, onClose, search, message, empty, none, placement = "down", inline = false, testId }: {
  label: string
  sections: readonly ChoiceSection[]
  onPick: (id: string) => void
  onClose: () => void
  /** The search box's name and placeholder; absent, no search. */
  search?: { label: string; placeholder: string; focusRequest?: number }
  /** Loading or recovery replaces results, never the query or the dismiss button. */
  message?: ReactNode
  /** Shown when there is nothing to choose at all. */
  empty?: string
  /** Shown when the search matches nothing. */
  none?: string
  placement?: "up" | "down"
  /** Drawn in the flow of its parent, not as a popover: the search on top, the list filling the rest of the
   * space and scrolling. A popover is clipped by any box that scrolls, so a panel's own picker is inline. */
  inline?: boolean
  testId?: string
}) {
  const id = useId()
  const root = useRef<HTMLDivElement>(null)
  const box = useRef<HTMLInputElement>(null)
  const [query, setQuery] = useState("")
  const [active, setActive] = useState(0)

  const shown = useMemo(() => {
    const q = query.trim().toLowerCase()
    return sections
      .map((s) => ({ ...s, choices: q ? s.choices.filter((c) => c.title.toLowerCase().includes(q)) : s.choices }))
      .filter((s) => s.choices.length > 0)
  }, [sections, query])
  const flat = shown.flatMap((s) => s.choices)
  const current = active < flat.length ? active : 0
  const total = sections.reduce((n, s) => n + s.choices.length, 0)
  // Each section's first option's place in the flat list, for the arrows and the active row.
  const starts = shown.map((_, i) => shown.slice(0, i).reduce((n, prev) => n + prev.choices.length, 0))
  // A stream render can pass a new search object. Only an explicit open or retry should take focus.
  useEffect(() => {
    const first = box.current ?? root.current?.querySelector<HTMLElement>('[role="option"]')
    first?.focus()
  }, [search?.focusRequest])
  useEffect(() => {
    if (inline) return
    const away = (e: MouseEvent) => { if (!root.current?.contains(e.target as Node)) onClose() }
    document.addEventListener("mousedown", away)
    return () => document.removeEventListener("mousedown", away)
  }, [onClose, inline])

  const optionId = (i: number) => `${id}-option-${i}`
  const keys = (e: KeyboardEvent) => {
    if (e.nativeEvent.isComposing) return
    if (e.key === "Escape") { e.preventDefault(); e.stopPropagation(); onClose(); return }
    if (search && e.target !== box.current) return
    if (flat.length === 0) return
    if (e.key === "ArrowDown" || e.key === "ArrowUp") {
      e.preventDefault()
      const next = (current + (e.key === "ArrowDown" ? 1 : -1) + flat.length) % flat.length
      setActive(next)
      const row = document.getElementById(optionId(next))
      if (search) row?.scrollIntoView?.({ block: "nearest" })
      else row?.focus()
    } else if (e.key === "Enter" && search) {
      e.preventDefault()
      onPick(flat[current].id)
    }
  }

  return (
    <div ref={root} onKeyDown={keys}
      className={cn(inline ? "flex min-h-0 flex-1 flex-col" : cn("absolute left-0 right-0 z-50 border border-default bg-surface p-1.5 shadow-xl", RADIUS.card,
        placement === "up" ? "bottom-full mb-2" : "top-full mt-2"))}
      data-testid={testId}>
      {search && (
        <div className="mb-2 flex items-center gap-2">
          <input ref={box} type="search" value={query} onChange={(e) => { setQuery(e.target.value); setActive(0) }}
            role="combobox" aria-autocomplete="list" aria-expanded aria-controls={`${id}-list`} aria-label={search.label} placeholder={search.placeholder}
            aria-activedescendant={flat.length ? optionId(current) : undefined}
            className={cn(TYPE.small, "min-w-0 flex-1 border border-default bg-surface px-2.5 py-1.5 text-primary", FIELD_FOCUS, RADIUS.control)}
            data-testid={testId && `${testId}-search`} />
          {inline && <button type="button" onClick={onClose} className={cn(TYPE.small, FIELD_FOCUS, "py-1.5 text-accent")}>Cancel</button>}
        </div>
      )}
      {message}
      {!message && !flat.length && (empty || none) && (
        <p role="status" className={cn(TYPE.small, "py-2 text-muted")}>{total === 0 ? empty : none}</p>
      )}
      <div id={`${id}-list`} role="listbox" aria-label={label}
        className={cn("overflow-y-auto", inline ? "min-h-0 flex-1" : "max-h-72")}>
        {shown.map((s, si) => (
          <div key={s.label ?? si} role="group" aria-label={s.label}>
            {s.label && <p className={cn(TYPE.small, "px-2.5 pb-1 pt-2 font-medium text-muted")}>{s.label}</p>}
            {s.choices.map((c, ci) => {
              const i = starts[si] + ci
              return (
                <button key={c.id} id={optionId(i)} type="button" role="option" aria-selected={c.selected ?? false}
                  tabIndex={search ? -1 : i === current ? 0 : -1}
                  onMouseEnter={() => setActive(i)} onClick={() => onPick(c.id)}
                  className={cn("flex w-full items-start gap-2 px-2.5 py-2 text-left transition-colors focus:outline-none", RADIUS.control,
                    i === current ? "bg-elevated text-primary" : "text-secondary", c.selected && "bg-accent/10 text-primary")}
                  data-testid={testId && `${testId}-option`} data-choice={c.id}>
                  <span className="mt-0.5 flex h-4 w-4 flex-shrink-0 items-center justify-center" aria-hidden>
                    {c.selected && <Check className="h-3.5 w-3.5 text-accent" />}
                  </span>
                  <span className="min-w-0 flex-1">
                    <span className="block font-medium text-primary [overflow-wrap:anywhere]">{c.title}</span>
                    {c.line && <span className={cn(TYPE.small, "block text-muted")}>{c.line}</span>}
                  </span>
                  {c.end && <span className={cn(TYPE.small, "flex-shrink-0 tabular-nums text-secondary")}>{c.end}</span>}
                </button>
              )
            })}
          </div>
        ))}
      </div>
    </div>
  )
}
