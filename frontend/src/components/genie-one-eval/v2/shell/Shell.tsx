/**
 * The v2 frame around every Genie One Eval view: the breadcrumb,
 * who Genie One answered as on a scope or run view, one term scope per screen,
 * and focus to the new view's heading on a route change.
 */
import { useEffect, useLayoutEffect, useRef } from "react"
import type { ReactNode, RefObject } from "react"
import { AnsweredAs } from "./AnsweredAs"
import { Breadcrumb } from "./Breadcrumb"
import type { Crumb } from "./Breadcrumb"
import { TermScope } from "./Term"
import { TYPE } from "./visual-tokens"
import type { RunPersona } from "@/types"

const HEADING_WAIT_MS = 10_000

/**
 * Focus the view's h1 whenever `routeKey` changes, waiting for it while the
 * view loads. Focus stays where it is when the view moved it (a returned-to
 * row, a followed grant), when it's on a tab (a tablist keeps focus on its
 * tab), or when the user moved it while the view loaded.
 */
function useHeadingFocus(routeKey: string, root: RefObject<HTMLElement | null>) {
  const shown = useRef(routeKey)
  const before = useRef<Element | null>(null)
  useLayoutEffect(() => {
    before.current = document.activeElement
  }, [routeKey])
  useEffect(() => {
    if (shown.current === routeKey) return
    shown.current = routeKey
    const el = root.current
    if (el == null) return
    const claimed = () => {
      const active = document.activeElement
      if (active == null || active === document.body) return false
      // A cached destination can take focus in a child layout effect before this shell snapshots it.
      return active !== before.current || (el.contains(active) && active.matches('[role="tab"], [data-route-focus]'))
    }
    const focus = () => {
      if (claimed()) return true
      const h1 = el.querySelector("h1")
      if (h1 == null) return false
      if (!h1.hasAttribute("tabindex")) h1.setAttribute("tabindex", "-1")
      h1.focus()
      return true
    }
    if (focus()) return
    const observer = new MutationObserver(() => { if (focus()) stop() })
    const timer = setTimeout(() => stop(), HEADING_WAIT_MS)
    const stop = () => {
      observer.disconnect()
      clearTimeout(timer)
    }
    observer.observe(el, { childList: true, subtree: true })
    return stop
  }, [routeKey, root])
}

export interface ShellProps {
  crumbs: readonly Crumb[]
  /** The run's `eval_identity` on a scope or run view; undefined elsewhere. */
  evalIdentity?: string | null
  /** The run's asking group name, shown beside who answered (askingGroupNameOf). */
  askingGroupName?: string | null
  /** api 1.85: the run's personas that asked, and its pinned zone; shown beside who answered. */
  personas?: RunPersona[] | null
  userTimezone?: string | null
  routeKey: string
  children: ReactNode
}

export function Shell({ crumbs, evalIdentity, askingGroupName, personas, userTimezone, routeKey, children }: ShellProps) {
  const root = useRef<HTMLDivElement>(null)
  useHeadingFocus(routeKey, root)
  return (
    <TermScope>
      {/* data-g1e-screens: index.css's focus ring for the Screens' native controls (lane Q27f). */}
      <div ref={root} className={`space-y-4 ${TYPE.body}`} data-testid="g1e-shell" data-g1e-screens="">
        {/* Walk W13: one crumb is only the page itself, which its heading already names, so it isn't drawn. */}
        {(crumbs.length > 1 || evalIdentity !== undefined) && (
          <div className="flex flex-wrap items-center justify-between gap-x-4 gap-y-1">
            {crumbs.length > 1 && <Breadcrumb crumbs={crumbs} />}
            {evalIdentity !== undefined && (
              <AnsweredAs evalIdentity={evalIdentity} askingGroupName={askingGroupName} personas={personas} userTimezone={userTimezone} />
            )}
          </div>
        )}
        {children}
      </div>
    </TermScope>
  )
}
