/**
 * A scope's tab row (prototype frame 03): Overview, Runs, Benchmark, Fixes, Map and Settings, every
 * one open. The current tab is the one tab stop; arrow keys, Home and End move between them (WAI-ARIA tabs).
 */
import { useRef, type KeyboardEvent } from "react"
import { cn } from "@/lib/utils"
import { SCOPE_PAGE_TABS, SCOPE_PAGE_TAB_LABEL, scopeTabId } from "./scope-tabs"
import type { ScopePageTab } from "./scope-tabs"
import { tabClass } from "./visual-tokens"

export function ScopeTabs({ active, onSelect }: { active: ScopePageTab; onSelect: (tab: ScopePageTab) => void }) {
  const buttons = useRef(new Map<ScopePageTab, HTMLButtonElement>())
  const onKeyDown = (event: KeyboardEvent<HTMLButtonElement>) => {
    const at = SCOPE_PAGE_TABS.indexOf(active)
    const n = SCOPE_PAGE_TABS.length
    const to = event.key === "ArrowRight" ? (at + 1) % n
      : event.key === "ArrowLeft" ? (at - 1 + n) % n
        : event.key === "Home" ? 0
          : event.key === "End" ? n - 1
            : null
    if (to == null) return
    event.preventDefault()
    const tab = SCOPE_PAGE_TABS[to]
    buttons.current.get(tab)?.focus()
    onSelect(tab)
  }
  return (
    <div role="tablist" aria-label="Scope views" className="flex flex-wrap gap-1 border-b border-default" data-testid="g1e-scope-tabs">
      {SCOPE_PAGE_TABS.map((t) => (
        <button
          key={t}
          ref={(el) => { if (el) buttons.current.set(t, el); else buttons.current.delete(t) }}
          type="button"
          role="tab"
          id={scopeTabId(t)}
          aria-selected={active === t}
          tabIndex={active === t ? 0 : -1}
          className={cn(tabClass(active === t), "flex flex-col items-start")}
          onClick={() => onSelect(t)}
          onKeyDown={onKeyDown}
          data-testid={scopeTabId(t)}
        >
          <span data-tab-label>{SCOPE_PAGE_TAB_LABEL[t]}</span>
        </button>
      ))}
    </div>
  )
}
