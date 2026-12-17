/**
 * The breadcrumb: Genie One Eval › {Scope} › {Run} › {Question},
 * as far as the view goes. The last crumb is the current view.
 */
import { Fragment } from "react"
import type { MouseEvent } from "react"

export interface Crumb {
  label: string
  /** The crumb's URL; absent when it has no view of its own yet. */
  href?: string
  onSelect?: () => void
}

export function Breadcrumb({ crumbs }: { crumbs: readonly Crumb[] }) {
  const follow = (crumb: Crumb) => (e: MouseEvent<HTMLAnchorElement>) => {
    if (crumb.onSelect == null || e.metaKey || e.ctrlKey || e.shiftKey || e.button !== 0) return
    e.preventDefault()
    crumb.onSelect()
  }
  return (
    <nav aria-label="Breadcrumb" data-testid="g1e-breadcrumb" className="min-w-0 max-w-full">
      <ol className="flex flex-wrap items-center gap-1.5 text-muted">
        {crumbs.map((crumb, i) => {
          const last = i === crumbs.length - 1
          return (
            <Fragment key={i}>
              {i > 0 && <li aria-hidden className="text-muted">›</li>}
              <li className="min-w-0 max-w-[min(24rem,100%)] truncate">
                {last ? (
                  <span aria-current="page" className="font-medium text-primary">{crumb.label}</span>
                ) : crumb.href ? (
                  <a href={crumb.href} onClick={follow(crumb)} className="text-secondary underline-offset-4 hover:text-accent hover:underline">
                    {crumb.label}
                  </a>
                ) : (
                  <span className="text-secondary">{crumb.label}</span>
                )}
              </li>
            </Fragment>
          )
        })}
      </ol>
    </nav>
  )
}
