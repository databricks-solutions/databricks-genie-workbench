import {
  EMPTY_RESOLUTION_TEXT,
  excludedReasonText,
} from "@/lib/genie-one-eval-scope"
import type { Readiness, Resolution } from "@/types"
import { ExcludedGroups } from "./AssetGroups"
import { ScopeCheckLine } from "./ScopeCheckPanel"
import { ResolvedAssets } from "./ResolvedAssets"
import { textOf } from "./scope-copy"
import { useAssetNames } from "./useAssetNames"
import { TYPE } from "../v2/shell/visual-tokens"

export interface ReadinessSummaryProps {
  /** Both already checked with `isResolveFor` for the version shown. */
  resolution: Resolution
  readiness: Readiness
  /** D4 decision 6: the Scope check's Re-check, a full resolve, where the screen can run one. */
  onRecheck?: () => void
  rechecking?: boolean
}

const asList = (value: unknown): unknown[] => (Array.isArray(value) ? value : [])
const fieldsOf = (value: unknown): Record<string, unknown> => (value != null && typeof value === "object" ? value as Record<string, unknown> : {})

/**
 * Readiness summary (W-05, ux-plan-f092 Screen 1 step 5): the resolved version's scope check in one line (walk
 * The Plan step draws it in full, once), every asset folded, and what was excluded with its reason. Its
 * counts are "Your scope"'s (UX-v2-11.4).
 */
export function ReadinessSummary({ resolution, readiness, onRecheck, rechecking = false }: ReadinessSummaryProps) {
  const assets = asList(resolution.assets)
  const excluded = asList(resolution.excluded)
  // A dashboard's or Genie Agent's name, where the picker's options have it.
  const names = useAssetNames(excluded.some((entry) => ["dashboard", "genie_agent"].includes(textOf(fieldsOf(entry).kind))))

  return (
    <div className="space-y-4" data-testid="g1e-scope-readiness">
      {readiness.scope_check != null && (
        <ScopeCheckLine check={readiness.scope_check} resolution={resolution} onRecheck={onRecheck} rechecking={rechecking} />
      )}
      <ResolvedAssets resolution={resolution} />

      {assets.length === 0 && (
        <p className="text-secondary" data-testid="g1e-scope-resolution-empty">{EMPTY_RESOLUTION_TEXT}</p>
      )}

      {excluded.length > 0 && (
        <div data-testid="g1e-scope-excluded">
          <h4 className={TYPE.label}>Excluded</h4>
          {/* Lane Q24: one group per kind and reason, with its count; its assets named, or their short IDs, folded. */}
          <ExcludedGroups names={names} reasonText={excludedReasonText} rows={excluded.map((entry) => {
            const item = fieldsOf(entry)
            return { ref: textOf(item.ref), kind: textOf(item.kind), reason: textOf(item.reason) }
          })} />
        </div>
      )}
    </div>
  )
}
