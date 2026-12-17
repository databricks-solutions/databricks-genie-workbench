/**
 * the assets a scope can't read, or left out, grouped
 * instead of listed row by row. One line per kind (and reason) with its count, one grant action per group (who grants,
 * what, and one statement or step list), and an expander naming each asset by its name where a read has it, else its
 * kind and short ID, linked to its page on the workspace. Used by the Scope check, Excluded and the Access step.
 */
import { ExternalLink } from "lucide-react"
import { useState } from "react"
import { useWorkspaceHost } from "@/hooks/useWorkspaceHost"
import {
  NO_NAMES, cantReadText, excludedGroupText, grantLinesOf, groupByKind, kindNoun, scopeAssetLabel,
  shareStepsText, workspaceAssetUrl, type AssetNames,
} from "@/lib/genie-one-eval-scope-assets"
import { definitionHelpText } from "./scope-copy"
import { GrantText } from "./GrantText"
import { useAssetNames } from "./useAssetNames"
import { safeHref } from "@/lib/safe-href"
import { cn } from "@/lib/utils"
import { RADIUS, TYPE } from "../v2/shell/visual-tokens"

const SHARED_KINDS: ReadonlySet<string> = new Set(["dashboard", "genie_agent"])

/** One asset, named by the Scope check's rule, linked to its workspace page where the host and kind allow. */
export function AssetName({ refId, kind, names = NO_NAMES, testId }: { refId: string; kind: string; names?: AssetNames; testId: string }) {
  const host = useWorkspaceHost()
  const label = scopeAssetLabel(refId, kind, names)
  const href = safeHref(workspaceAssetUrl(refId, kind, host))
  return (
    <li className="min-w-0 wrap-anywhere" data-testid={testId} data-ref={refId}>
      {href ? (
        <a href={href} target="_blank" rel="noopener noreferrer" className="text-accent underline-offset-4 hover:underline">
          {label}<ExternalLink className="ml-0.5 inline h-3 w-3" aria-hidden />
        </a>
      ) : <span className="text-primary">{label}</span>}
    </li>
  )
}

/** The group's assets, folded: "Show the 27 dashboards". */
function Folded({ kind, refs, names, itemTestId }: { kind: string; refs: readonly string[]; names: AssetNames; itemTestId: string }) {
  const [open, setOpen] = useState(false)
  return (
    <details className="min-w-0" onToggle={(e) => setOpen(e.currentTarget.open)}>
      <summary className={cn("cursor-pointer text-secondary", TYPE.small)}>
        {`${open ? "Hide" : "Show"} the ${refs.length} ${kindNoun(kind, refs.length)}`}
      </summary>
      <ul className={cn("mt-1 grid gap-x-4 gap-y-0.5 sm:grid-cols-2", TYPE.small)}>
        {refs.map((ref) => <AssetName key={ref} refId={ref} kind={kind} names={names} testId={itemTestId} />)}
      </ul>
    </details>
  )
}

export interface AccessRow {
  ref: string
  kind: string
  /** The scope check's statements, absent for a sharing or tag check. */
  grant: string | null
}

/** request_access's rows, one group per kind: its count line, who grants what, one statement or step list, the assets. */
export function AccessKindGroups({ rows, names = NO_NAMES }: { rows: readonly AccessRow[]; names?: AssetNames }) {
  return (
    <ul className="min-w-0 space-y-2">
      {groupByKind(rows).map(({ kind, items }) => {
        const grants = grantLinesOf(items.map((r) => r.grant))  // Each statement once, USE CATALOG and USE SCHEMA first
        const line = kind === "genie_agent" ? `${excludedGroupText(kind, items.length)} · personal access`
          : kind === "domain" ? `${excludedGroupText(kind, items.length)} · tags not confirmed`
            : cantReadText(kind, items.length)
        return (
          <li key={kind} className={cn("min-w-0 space-y-1.5 border border-default p-2.5", RADIUS.control)}
            data-testid="g1e-scope-check-kind-group" data-kind={kind}>
            <p className="font-medium text-primary" data-testid="g1e-scope-check-kind-line">{line}</p>
            <p className={cn("text-secondary", TYPE.small)} data-testid="g1e-scope-check-kind-how">
              {definitionHelpText(kind, items.length)}
            </p>
            {kind === "dashboard" ? (
              <ol className={cn("list-decimal space-y-0.5 pl-5 text-secondary", TYPE.small)}>
                {shareStepsText(kind).map((step) => <li key={step} data-testid="g1e-scope-check-kind-step">{step}</li>)}
              </ol>
            ) : grants.length > 0 && <GrantText text={grants.join("\n")} testId="g1e-scope-check-kind-grant" />}
            <Folded kind={kind} refs={items.map((r) => r.ref)} names={names} itemTestId="g1e-scope-check-kind-item" />
          </li>
        )
      })}
    </ul>
  )
}

/** The scope check's requests, including the app's own read, in one place. */
export function AppReadGrants({ rows }: { rows: readonly AccessRow[] }) {
  const names = useAssetNames(rows.some((r) => SHARED_KINDS.has(r.kind)))
  return rows.length > 0 ? <AccessKindGroups rows={rows} names={names} /> : null
}

export interface ExcludedRow {
  ref: string
  kind: string
  reason: string
}

/** Excluded, one group per kind and reason: "27 dashboards · No metadata access", its assets folded. */
export function ExcludedGroups({ rows, reasonText, names = NO_NAMES }: {
  rows: readonly ExcludedRow[]
  reasonText: (reason: string) => string
  names?: AssetNames
}) {
  const groups = new Map<string, ExcludedRow[]>()
  for (const row of rows) groups.set(`${row.kind}\u0000${row.reason}`, [...(groups.get(`${row.kind}\u0000${row.reason}`) ?? []), row])
  return (
    <ul className="mt-1 space-y-1.5">
      {[...groups.values()].map((items) => {
        const { kind, reason } = items[0]
        return (
          <li key={`${kind}:${reason}`} className="min-w-0 space-y-0.5" data-testid="g1e-scope-excluded-group" data-kind={kind} data-reason={reason}>
            <p className="text-primary" data-testid="g1e-scope-excluded-group-line">{`${excludedGroupText(kind, items.length)} · ${reasonText(reason)}`}</p>
            <Folded kind={kind} refs={items.map((r) => r.ref)} names={names} itemTestId="g1e-scope-excluded-item" />
          </li>
        )
      })}
    </ul>
  )
}
