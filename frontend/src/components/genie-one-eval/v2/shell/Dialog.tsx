/**
 * A modal dialog: labelled by its title, Escape and the backdrop close it,
 * focus moves in on open (to `[data-autofocus]`, else the first button), stays
 * inside on Tab, and goes back to where it was on close.
 */
import { useEffect, useId, useLayoutEffect, useRef } from "react"
import type { KeyboardEvent, ReactNode } from "react"
import { cn } from "@/lib/utils"
import { RADIUS, TYPE } from "./visual-tokens"

const FOCUSABLE = "button:not([disabled]), a[href], input:not([disabled]), select:not([disabled]), textarea:not([disabled]), [tabindex]:not([tabindex='-1'])"

export function Dialog({ title, onClose, children, footer, testId, workspace, scrollable = false }: {
  title: string
  onClose: () => void
  children: ReactNode
  footer: ReactNode
  testId?: string
  /** Long explanations keep the title and Close action visible while the reader scrolls. */
  scrollable?: boolean
  /** Keep the same content mounted when switching between a rail and a modal sheet. */
  workspace?: { id?: string; open: boolean; modal: boolean; closeButton: ReactNode }
}) {
  const box = useRef<HTMLDivElement>(null)
  const titleId = useId()
  const close = useRef(onClose)
  useEffect(() => { close.current = onClose }, [onClose])

  const open = workspace?.open ?? true
  const modal = workspace?.modal ?? true
  const persistent = !!workspace
  const invoker = useRef<HTMLElement | null>(null)
  useLayoutEffect(() => {
    if (!open) {
      // React restores focus during the commit. Wait until the background is interactive again.
      if (invoker.current?.isConnected) invoker.current.focus({ preventScroll: true })
      invoker.current = null
      return
    }
    const before = document.activeElement as HTMLElement | null
    if (persistent) invoker.current = before
    const first = persistent ? box.current?.querySelector("h2") :
      box.current?.querySelector<HTMLElement>("[data-autofocus]") ?? box.current?.querySelector<HTMLElement>(FOCUSABLE)
    first?.focus()
    return () => { if (!persistent && before?.isConnected) before.focus({ preventScroll: true }) }
  }, [open, persistent])

  useLayoutEffect(() => {
    if (!persistent || !open || !modal) return
    const others: HTMLElement[] = []
    for (let el = box.current?.parentElement; el && el !== document.body; el = el.parentElement) {
      for (const sibling of el.parentElement?.children ?? []) {
        if (sibling !== el && sibling instanceof HTMLElement && !sibling.hasAttribute("inert")) {
          sibling.setAttribute("inert", "")
          others.push(sibling)
        }
      }
    }
    return () => { for (const element of others) element.removeAttribute("inert") }
  }, [persistent, open, modal])

  const onKeyDown = (event: KeyboardEvent<HTMLDivElement>) => {
    if (event.defaultPrevented || (event.target as HTMLElement).closest('[role="dialog"]') !== (modal ? box.current : null)) return
    if (event.key === "Escape") {
      event.stopPropagation()
      close.current()
      return
    }
    if (!modal || event.key !== "Tab" || box.current == null) return
    const items = [...box.current.querySelectorAll<HTMLElement>(FOCUSABLE)].filter((el) =>
      !el.closest("[hidden], [inert]") && (!persistent || el.getClientRects().length > 0))
    if (items.length === 0) return
    const [head, tail] = [items[0], items[items.length - 1]]
    if (event.shiftKey && (document.activeElement === head || document.activeElement?.id === titleId)) {
      event.preventDefault()
      tail.focus()
    } else if (!event.shiftKey && document.activeElement === tail) {
      event.preventDefault()
      head.focus()
    }
  }

  return (
    <div hidden={!open} className={!open ? "hidden" : !modal ? "min-h-0 min-w-0" : persistent
      ? "fixed inset-x-0 z-50 flex justify-end top-[var(--sheet-top)] h-[var(--sheet-height)]"
      : "fixed inset-0 z-50 flex items-center justify-center p-4"}>
      {open && modal && <div className="fixed inset-0 bg-black/50" aria-hidden onClick={() => close.current()} data-testid={testId ? `${testId}-backdrop` : undefined} />}
      <div
        ref={box}
        id={workspace?.id}
        role={open && modal ? "dialog" : "region"}
        aria-modal={(open && modal) || undefined}
        aria-labelledby={titleId}
        className={persistent ? cn("relative flex h-full w-full min-w-0 flex-col gap-2", modal && "max-w-md bg-surface p-3 pb-[max(.75rem,env(safe-area-inset-bottom))] shadow-lg")
          : cn("relative z-50 w-full border border-default bg-surface shadow-lg", RADIUS.card,
            scrollable ? "flex max-h-full max-w-xl flex-col p-4 sm:p-6" : "max-w-lg p-6")}
        onKeyDown={onKeyDown}
        data-testid={testId}
      >
        {workspace ? (
          <div className="flex items-center justify-between">
            <h2 id={titleId} tabIndex={-1} className={TYPE.h3}>{title}</h2>
            {workspace.closeButton}
          </div>
        ) : <h2 id={titleId} className={TYPE.h2}>{title}</h2>}
        {scrollable && !persistent ? (
          <div className="mt-3 min-h-0 space-y-2 overflow-y-auto overscroll-contain pr-1 text-secondary"
            role="region" aria-labelledby={titleId} tabIndex={0} data-autofocus>{children}</div>
        ) : <div className={persistent ? "min-h-0 flex-1" : "mt-3 space-y-2 text-secondary"}>{children}</div>}
        {!persistent && <div className="mt-5 flex flex-wrap justify-end gap-2">{footer}</div>}
      </div>
    </div>
  )
}
