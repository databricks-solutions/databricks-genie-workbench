import { NOT_FORECAST_TEXT, NO_DOMAINS_SUMMARY_TEXT, countText, readableCountsOf, unreadableAssetsOf } from "@/lib/genie-one-eval-scope"
import { cn } from "@/lib/utils"
import type { Readiness, Resolution } from "@/types"
import {
  ACCESS_NOT_CHECKED_TEXT, ACCESS_UNAVAILABLE_TEXT, APP_READ_LABEL, ASKING_GROUP_READ_LABEL, COUNTING_TEXT,
  GENERATION_BLOCKED_TEXT, NO_ROUTES_TEXT, forecastText, kindCountText, ofText,
} from "./scope-copy"
import { TYPE } from "../v2/shell/visual-tokens"
import { appUnreadText, definitionReadsOf, type AccessView } from "../v2/new-scope/access-view"

/** What the figures read from: counting while the tree loads or the scope resolves, then the resolved version. */
export type YourScopeFigures =
  | { kind: "counting" }
  | { kind: "ready"; resolution: Resolution; readiness: Readiness }

export interface YourScopeProps {
  figures: YourScopeFigures
  /** Legacy routes from the saved definition. New scopes discover theirs from data. */
  routes: string[]
  /** The asking group's read of this version (ScopeAccess, the group checked); null until it's read. Never the app's. */
  /** AppUnread, of those counted, the ones the app can't read, labelled on their own. */
  access?: (Pick<AccessView, "readable" | "total"> &
    Partial<Pick<AccessView, "appUnread" | "notConfirmed" | "couldnt" | "sourceIssues" | "incomplete">>) | "unavailable" | null
  /** The asking group the read names, by its display name; null when none is checked yet. */
  askingGroup?: string | null
  /** The domain list answered with no domain, so the summary says Genie One answers without one. */
  noDomains?: boolean
}

const DATA_KINDS = new Set(["metric_view", "table", "view"])
const fieldsOf = (value: unknown): Record<string, unknown> => (value != null && typeof value === "object" ? value as Record<string, unknown> : {})
const isCount = (n: unknown): n is number => typeof n === "number" && Number.isInteger(n) && n >= 0
const countOf = (n: unknown, noun: string) => (isCount(n) ? `${n} ${noun}${n === 1 ? "" : "s"}` : `${noun}s ${countText(null).toLowerCase()}`)

/**
 * "Your scope" beside the tree (UX-v2-11.4; ux-spec Screen 2 step 1): the
 * resolved version's figures. While counting each reads "Counting…", never 0;
 * a figure that isn't a count says so.
 */
export function YourScope({ figures, routes, access = null, askingGroup = null, noDomains = false }: YourScopeProps) {
  const routeLine = routes.length > 0 ? routes.join(", ") : NO_ROUTES_TEXT
  if (figures.kind === "counting") {
    return (
      <dl className={TYPE.small} aria-busy="true" data-testid="g1e-your-scope" data-state="counting">
        <Figure id="assets" label="Assets" value={COUNTING_TEXT} />
        <Figure id="routes" label="Routes" value={routeLine} />
        <Figure id="readable" label="Access" value={COUNTING_TEXT} />
        <Figure id="keys" label="Ground truth sources" value={COUNTING_TEXT} />
      </dl>
    )
  }
  const { resolution, readiness } = figures
  const assets = (Array.isArray(resolution.assets) ? resolution.assets : []).map(fieldsOf)
  // Use the actual definition readers. A user-read agent still counts as an asset, not as an app read.
  const appRead = definitionReadsOf(resolution)
  const unreadable = appRead.unreadable
  const group = access && access !== "unavailable" ? access : null
  const unconfirmed = (group?.notConfirmed ?? 0) + (group?.couldnt ?? 0)
  const groupRead = group == null
    ? access === "unavailable" ? ACCESS_UNAVAILABLE_TEXT : ACCESS_NOT_CHECKED_TEXT
    : [
      group.total === unconfirmed ? "Unknown" : ofText(group.readable, group.total),
      unconfirmed > 0 ? `${unconfirmed} unconfirmed` : null,
      group.incomplete ? "incomplete check" : null,
      appUnreadText({ appUnread: group.appUnread ?? 0 }),
    ].filter(Boolean).join(" · ")
  const counts = readableCountsOf(resolution)
  const total = counts.total
  const otherUnreadable = counts.unreadable - unreadable
  const sources = assets.filter((a) => a.status === "ok" && DATA_KINDS.has(String(a.kind))).length
  const found = assets.filter((a) => Array.isArray(a.included_because) && a.included_because.some((reason) => reason?.via === "found_from_table"))
  const discovered = ["genie_agent", "dashboard"].flatMap((kind) => {
    const n = found.filter((a) => a.kind === kind).length
    return n ? [kindCountText(kind, n)] : []
  })
  const deprecated = assets.filter((a) => fieldsOf(a.certification).status === "deprecated").length
  const overlap = assets.filter((a) => DATA_KINDS.has(String(a.kind)) && Array.isArray(a.included_because)
    && new Set(a.included_because.map((reason) => `${reason?.via}:${reason?.ref}`)).size > 1).length
  const tables = assets.filter((a) => a.kind === "table")
  const undescribed = tables.filter((a) => a.has_comment === false).length
  const unknown = tables.filter((a) => typeof a.has_comment !== "boolean").length
  // One forecast on screen: the scope check's, the share its reasons and verdict use (13:05, order 2).
  const forecast = forecastText(readiness.scope_check?.forecast?.strong) ?? NOT_FORECAST_TEXT
  const descriptions = [
    undescribed > 0 ? `${undescribed} ${undescribed === 1 ? "table has" : "tables have"} no description` : null,
    unknown > 0 ? `${unknown} ${unknown === 1 ? "table’s description" : "tables’ descriptions"} couldn’t be checked` : null,
  ].filter(Boolean).join(" · ")
  return (
    <div className={cn("min-w-0 space-y-1 wrap-anywhere border-t border-default pt-2", TYPE.small)} data-testid="g1e-your-scope" data-state="ready">
      {unreadableAssetsOf(readiness) != null && (
        <p role="alert" className="font-medium text-danger-foreground" data-testid="g1e-your-scope-blocked">
          {GENERATION_BLOCKED_TEXT}. Check access or change your selection.
        </p>
      )}
      <dl className="space-y-1">
        <Figure
          id="assets"
          label="Assets found"
          value={[
            countText(total),
            ...(unreadable > 0 ? [`${unreadable} the app can't read`] : []),
            ...(otherUnreadable > 0 ? [`${otherUnreadable} other unreadable`] : []),
            countOf(readiness.certified_metric_views, "certified metric view"),
            countOf(tables.length, "table"),
          ].join(" · ")}
        />
        <Figure id="app-read" label={APP_READ_LABEL} value={appRead.unknown || !appRead.total ? "Unknown" : ofText(appRead.readable, appRead.total)}
          warn={appRead.unknown > 0 || appRead.readable < appRead.total} />
        <Figure id="group-read" label={askingGroup ? `${askingGroup} can read` : ASKING_GROUP_READ_LABEL} value={groupRead}
          warn={access === "unavailable" || (group != null && (!group.total || group.incomplete || group.readable < group.total))} />
      </dl>
      {appRead.personal && <p className="text-secondary" data-testid="g1e-your-scope-personal-read">{appRead.personal}</p>}
      {group?.sourceIssues && <p className="text-warning-foreground" data-testid="g1e-your-scope-source-issues">{group.sourceIssues}</p>}
      {overlap > 0 && (
        <p className="text-secondary" data-testid="g1e-your-scope-overlap">
          {overlap} {overlap === 1 ? "asset" : "assets"} included more than once, counted once.
        </p>
      )}
      {deprecated > 0 && <p className="text-warning-foreground" data-testid="g1e-your-scope-deprecated">{countOf(deprecated, "deprecated asset")} included.</p>}
      {descriptions && <p className="text-warning-foreground" data-testid="g1e-your-scope-undescribed">{descriptions}</p>}
      {noDomains && <p className="text-secondary" data-testid="g1e-your-scope-no-domains">{NO_DOMAINS_SUMMARY_TEXT}</p>}
      <details className="min-w-0" data-testid="g1e-your-scope-details">
        <summary className="cursor-pointer text-secondary">Forecast and sources</summary>
        <dl className="mt-1 space-y-1">
          <Figure id="keys" label="Ground truth sources" value={`${sources} of ${total}`} />
          <Figure id="forecast" label="Forecast" value={forecast} />
          <Figure id="routes" label="Routes" value={discovered.length ? `Found from data: ${discovered.join(", ")}` : routeLine} />
          <Figure id="pages" label="Genie One Pages in this scope" value={countText(readiness.pages)} />
        </dl>
      </details>
    </div>
  )
}

function Figure({ id, label, value, warn = false }: { id: string; label: string; value: string; warn?: boolean }) {
  return (
    <div className="flex min-w-0 flex-wrap items-baseline justify-between gap-x-3" data-testid={`g1e-your-scope-${id}`}>
      <dt className={cn("min-w-0 wrap-anywhere text-muted", TYPE.small)}>{label}</dt>
      <dd className={cn("min-w-0 wrap-anywhere text-right", warn ? "text-warning-foreground" : "text-primary")} data-testid={`g1e-your-scope-${id}-value`}>{value}</dd>
    </div>
  )
}
