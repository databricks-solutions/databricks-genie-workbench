/**
 * What a scope holds, as counted chips (lane B24's rules, scopes-list-view's holdsChips): its tables, views and metric
 * views, with Genie Agents and dashboards drawn dashed because they're found from the tables it reads. UI-2: a
 * generated benchmark's card and its What it covers section read the same chips as the Scopes list did.
 */
import type { ScopeSummary } from "@/types"
import { cn } from "@/lib/utils"
import { RADIUS, TYPE } from "../v2/shell/visual-tokens"
import { holdsChips, holdsFallbackText } from "./scopes-list-view"

export function ScopeHolds({ row, testId = "g1e-scope-row-holds" }: { row: ScopeSummary; testId?: string }) {
  const chips = holdsChips(row)
  const fallback = holdsFallbackText(row)
  return (
    <div data-testid={testId}>
      {chips.length > 0 ? (
        <div className="flex flex-wrap gap-1.5">
          {chips.map((chip) => (
            <span key={chip.label} className={cn("border px-2 py-0.5 tabular-nums", RADIUS.control, TYPE.small,
              chip.note ? "border-transparent text-muted" : chip.found ? "border-dashed border-default text-secondary" : "border-default text-primary")}
              title={chip.found ? "Found from the tables the scope reads" : undefined}>
              {chip.label}
            </span>
          ))}
        </div>
      ) : fallback != null && <p className={cn("text-secondary", TYPE.small)}>{fallback}</p>}
    </div>
  )
}
