import { useRef, useState } from "react"
import type { KeyboardEvent, ReactNode } from "react"
import { EVAL_TAB_LABEL as TAB_LABEL } from "@/lib/navigation"
import type { EvalTab } from "@/lib/navigation"
import { tabClass } from "../shell/visual-tokens"

interface RunTabsProps {
  tabs: readonly EvalTab[]
  active: EvalTab
  onChange: (tab: EvalTab) => void
  /** Set while the run is running: every tab is disabled with this as its title. */
  disabledReason?: string | null
  /** The body of one tab; called only once that tab has been opened. */
  renderPanel: (tab: EvalTab) => ReactNode
}

/**
 * A run's tab strip (ux-spec Screen 5; accessibility: `tablist`, `tab` with
 * `aria-selected`, `tabpanel` with `aria-labelledby`). A body mounts the first
 * time its tab opens and stays mounted, so switching back keeps its filters
 * and doesn't refetch. Arrow keys, Home and End move between tabs.
 */
export function RunTabs({ tabs, active, onChange, disabledReason = null, renderPanel }: RunTabsProps) {
  const [opened, setOpened] = useState<Set<EvalTab>>(() => new Set([active]))
  if (!opened.has(active)) setOpened(new Set(opened).add(active))
  const buttons = useRef(new Map<EvalTab, HTMLButtonElement>())
  const disabled = disabledReason != null

  const onKeyDown = (event: KeyboardEvent<HTMLButtonElement>) => {
    const at = tabs.indexOf(active)
    const to = event.key === "ArrowRight" ? (at + 1) % tabs.length
      : event.key === "ArrowLeft" ? (at - 1 + tabs.length) % tabs.length
        : event.key === "Home" ? 0
          : event.key === "End" ? tabs.length - 1
            : null
    if (to == null) return
    event.preventDefault()
    onChange(tabs[to])
    buttons.current.get(tabs[to])?.focus()
  }

  return (
    <div>
      <div role="tablist" aria-label="Run results" className="flex flex-wrap gap-1 border-b border-default">
        {tabs.map((tab) => {
          const selected = tab === active
          return (
            <button
              key={tab}
              ref={(el) => { if (el) buttons.current.set(tab, el) }}
              type="button"
              role="tab"
              id={`g1e-detail-tab-${tab}`}
              aria-selected={selected}
              aria-controls={`g1e-detail-panel-${tab}`}
              tabIndex={selected ? 0 : -1}
              disabled={disabled}
              title={disabledReason ?? undefined}
              onClick={() => onChange(tab)}
              onKeyDown={onKeyDown}
              className={tabClass(selected)}
              data-testid={`g1e-detail-tab-${tab}`}
            >
              {TAB_LABEL[tab]}
            </button>
          )
        })}
      </div>
      {tabs.filter((tab) => opened.has(tab)).map((tab) => (
        <div
          key={tab}
          role="tabpanel"
          id={`g1e-detail-panel-${tab}`}
          aria-labelledby={`g1e-detail-tab-${tab}`}
          hidden={tab !== active}
          className="pt-4"
          data-testid={`g1e-detail-panel-${tab}`}
        >
          {renderPanel(tab)}
        </div>
      ))}
    </div>
  )
}
