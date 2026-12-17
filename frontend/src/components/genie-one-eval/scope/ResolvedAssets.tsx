import { memo } from "react"
import { Badge } from "@/components/ui/badge"
import { Table, TableBody, TableCell, TableHead, TableHeader, TableRow } from "@/components/ui/table"
import { domainPathText } from "@/lib/genie-one-eval-display"
import { assetLabelsOf, certificationText, foundFromText, isReadableAsset } from "@/lib/genie-one-eval-scope"
import { scopeAssetLabel, type AssetNames } from "@/lib/genie-one-eval-scope-assets"
import { useAssetNames } from "./useAssetNames"
import type { Resolution } from "@/types"
import {
  ACCESS_HEAD_TEXT, ASSET_DETAIL_HEAD_TEXT, ASSET_DETAIL_SUMMARY_TEXT, CERTIFIED_COLUMN_TEXT, NO_READ_ACCESS_TEXT,
  READ_YES_TEXT, assetKindText, textOf,
} from "./scope-copy"
import { cn } from "@/lib/utils"
import { TYPE } from "../v2/shell/visual-tokens"

const asList = (value: unknown): unknown[] => (Array.isArray(value) ? value : [])
const fieldsOf = (value: unknown): Record<string, unknown> => (value != null && typeof value === "object" ? value as Record<string, unknown> : {})

/** Lineage has its own "Found from" line. Never call a discovered dashboard or agent a manual pick. */
function inclusionReasons(asset: Record<string, unknown>, names: AssetNames): string {
  const reasons = asList(asset.included_because).flatMap((value) => {
    const { via, ref } = fieldsOf(value)
    if (typeof ref !== "string" || !ref) return []
    switch (via) {
      case "explicit": return asset.kind === "genie_agent" || asset.kind === "dashboard" ? [] : ["Selected directly"]
      case "domain": return [`Domain: ${domainPathText(ref)}`]
      case "catalog":
      case "schema": return [`${assetKindText(via)}: ${ref}`]
      case "genie_agent":
      case "dashboard": return [`From ${scopeAssetLabel(ref, via, names)}`]
      default: return []
    }
  })
  return [...new Set(reasons)].join(" · ")
}

/**
 * Every resolved asset, folded (the approved Plan mock): its name and kind, Certified in Unity Catalog as a
 * column (the asset badge, decision 2), and whether Genie One can read it. The one list of assets: the scope check
 * shows it under its groups, and a row resolved before the check shows it alone (ReadinessSummary).
 * Count edits don't change the resolution. Rebuild this list only for a new resolution or new asset names.
 */
export const ResolvedAssets = memo(function ResolvedAssets({ resolution }: { resolution: Resolution | null }) {
  const assets = asList(resolution?.assets)
  const showReader = assets.some((entry) => fieldsOf(entry).read_as !== "app_sp")
  // A Genie Agent or dashboard is named as the Access step names it (the picker's own list), not "a Genie Agent".
  const names = useAssetNames(assets.some((entry) => ["genie_agent", "dashboard"].includes(textOf(fieldsOf(entry).kind))))
  const labels = assetLabelsOf(assets.map((entry, index) => {
    const ref = textOf(fieldsOf(entry).ref)
    return { key: `asset:${index}`, ref, kind: textOf(fieldsOf(entry).kind), title: names.get(ref) ?? null }
  }))
  return (
    <details className="min-w-0" data-testid="g1e-scope-assets-detail">
      <summary className={cn("cursor-pointer text-secondary", TYPE.small)}>
        {`${ASSET_DETAIL_SUMMARY_TEXT} (${assets.length})`}
      </summary>
      {assets.length === 0 ? null : (
        <Table className="mt-2">
          <TableHeader>
            <TableRow data-testid="g1e-scope-assets-detail-head">
              <TableHead className="min-w-0 whitespace-nowrap">{ASSET_DETAIL_HEAD_TEXT}</TableHead>
              <TableHead className="min-w-0 whitespace-nowrap">Kind</TableHead>
              <TableHead className="min-w-0 whitespace-nowrap">{CERTIFIED_COLUMN_TEXT}</TableHead>
              <TableHead className="min-w-0 whitespace-nowrap">{showReader ? "Definition access" : ACCESS_HEAD_TEXT}</TableHead>
            </TableRow>
          </TableHeader>
          <TableBody>
            {assets.map((entry, index) => {
              const asset = fieldsOf(entry)
              const noAccess = !isReadableAsset(asset)
              const found = foundFromText(asset)
              const reasons = inclusionReasons(asset, names)
              return (
                <TableRow key={index} data-testid="g1e-scope-resolved-asset">
                  <TableCell className="min-w-0 wrap-anywhere text-primary">
                    <span data-testid="g1e-scope-resolved-asset-ref">{labels.get(`asset:${index}`)}</span>
                    {found && <div className={cn("text-secondary", TYPE.small)} data-testid="g1e-scope-resolved-asset-found-from">{found}</div>}
                    {reasons && <div className={cn("text-secondary", TYPE.small)} data-testid="g1e-scope-resolved-asset-reasons">{reasons}</div>}
                  </TableCell>
                  <TableCell className={cn("min-w-0 wrap-anywhere text-secondary", TYPE.small)} data-testid="g1e-scope-resolved-asset-kind">
                    {assetKindText(textOf(asset.kind))}
                  </TableCell>
                  <TableCell className="min-w-0">
                    <Badge variant="secondary" className="min-w-0 wrap-anywhere" data-testid="g1e-scope-resolved-asset-cert">
                      {certificationText(textOf(fieldsOf(asset.certification).status))}
                    </Badge>
                  </TableCell>
                  <TableCell className="min-w-0" data-testid="g1e-scope-resolved-asset-access">
                    {showReader && (asset.read_as === "user" ? "Personal access: " : asset.read_as === "app_sp" ? "App: " : "Reader unknown: ")}
                    {noAccess
                      ? <Badge variant="warning" data-testid="g1e-scope-resolved-asset-no-access">{NO_READ_ACCESS_TEXT}</Badge>
                      : asset.status === "ok" ? READ_YES_TEXT : "Unknown"}
                  </TableCell>
                </TableRow>
              )
            })}
          </TableBody>
        </Table>
      )}
    </details>
  )
})
