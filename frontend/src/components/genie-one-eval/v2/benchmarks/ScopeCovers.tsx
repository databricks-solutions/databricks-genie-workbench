/**
 * What a scope held, as the benchmark it produced shows it (its card's source line, its What it covers section):
 * the scope check's word (Ready, Thin…) with its figures (questions, held out), then its assets' chips.
 */
import { cn } from "@/lib/utils"
import type { ScopeSummary } from "@/types"
import { ScopeHolds } from "../../scope/ScopeHolds"
import { STATUS_DISPLAY, scopeStatus, statusDetail } from "../../scope/scopes-list-view"
import { StatusPill } from "../shell/visual"
import { TYPE } from "../shell/visual-tokens"

export function ScopeCovers({ row, testId }: { row: ScopeSummary; testId: string }) {
  const status = scopeStatus(row)
  const display = STATUS_DISPLAY[status]
  const detail = statusDetail(row)
  return (
    <div className="space-y-1.5" data-testid={testId} data-status={status}>
      <p className="flex flex-wrap items-center gap-2">
        <StatusPill tone={display.tone} icon={display.icon} word={display.word} data-status={status} data-testid={`${testId}-status`} />
        {detail && <span className={cn("text-secondary", TYPE.small)} data-testid={`${testId}-detail`}>{detail}</span>}
      </p>
      <ScopeHolds row={row} testId={`${testId}-holds`} />
    </div>
  )
}
