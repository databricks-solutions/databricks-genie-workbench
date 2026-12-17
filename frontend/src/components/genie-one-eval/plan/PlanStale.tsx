import { Button } from "@/components/ui/button"
import { LOAD_LATEST_TEXT, STALE_TEXT, UNSAVED_CHANGES_HEADING, UNSAVED_KEPT_TEXT } from "@/lib/genie-one-eval-scope"
import type { UnsavedEdit } from "./plan-view"
import { cn } from "@/lib/utils"
import { RADIUS, TYPE } from "../v2/shell/visual-tokens"

/** The user's unsaved count changes, listed and never sent. */
export function UnsavedEditsList({ edits, testId }: { edits: readonly UnsavedEdit[]; testId: string }) {
  return (
    <ul className="min-w-0 space-y-1 text-secondary" data-testid={testId}>
      {edits.map((edit) => (
        <li key={edit.cellId} className="min-w-0 wrap-anywhere" data-testid={`${testId}-item`} data-cell-id={edit.cellId}>
          {edit.label}: {edit.from} → {edit.to}
        </li>
      ))}
    </ul>
  )
}

export type PlanRefusal = "plan" | "estimate" | "estimate-before-start"

/**
 * The plan step's stale state (F-092-6): a reply was refused, so
 * the plan on screen may not be the scope's latest. "Load the latest" is the
 * only action: the parent reloads the whole context and validates it as a first
 * load. Unsaved changes are listed and kept, never sent.
 */
export function PlanStale({ edits, onLoadLatest, unconfirmed, reason = "plan" }: {
  edits: readonly UnsavedEdit[]
  onLoadLatest: () => void
  unconfirmed?: boolean
  reason?: PlanRefusal
}) {
  return (
    <div className={cn("min-w-0 space-y-3 border border-danger bg-danger/5 p-3", RADIUS.control)} role="alert" data-testid="g1e-plan-stale">
      <div className="flex min-w-0 flex-wrap items-center gap-3">
        <p id="g1e-plan-stale-text" className="min-w-0 text-primary wrap-anywhere">
          <span className="text-danger-foreground" data-testid="g1e-plan-stale-text">
            {unconfirmed ? "We couldn’t confirm the save. Load the latest plan to check your changes. We didn’t start generation." : STALE_TEXT}
          </span>
          {reason !== "plan" && " The estimate may not match this plan."}
          {reason === "estimate-before-start" && " Generation didn’t start."}
        </p>
        <Button variant="secondary" size="sm" onClick={onLoadLatest} data-testid="g1e-plan-load-latest">{LOAD_LATEST_TEXT}</Button>
      </div>
      {edits.length > 0 && (
        <div className="space-y-1" data-testid="g1e-plan-unsaved">
          <p className="font-medium text-primary">{UNSAVED_CHANGES_HEADING}</p>
          <p className={cn("text-muted", TYPE.small)}>{UNSAVED_KEPT_TEXT}</p>
          <UnsavedEditsList edits={edits} testId="g1e-plan-unsaved-list" />
        </div>
      )}
    </div>
  )
}
