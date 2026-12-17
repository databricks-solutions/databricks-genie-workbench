/**
 * FD-17 (api 1.183): the run's Genie One target, in the engine's words. A run that switched to the API after the MCP
 * route's policy refused says so; a run that stayed on MCP shows nothing. The words are the backend's, never copied here.
 */
import { AlertTriangle } from "lucide-react"
import { cn } from "@/lib/utils"
import { RADIUS } from "@/components/genie-one-eval/v2/shell/visual-tokens"
import type { RunTarget } from "@/types"

export function RunTargetNote({ target }: { target: RunTarget | null | undefined }) {
  if (!target || !target.words) return null
  return (
    <div
      className={cn("flex items-start gap-2 border border-border bg-muted/40 p-3 text-sm", RADIUS.card)}
      data-testid="g1e-run-target"
      data-switched-to={target.switched_to ?? ""}
      role="status"
    >
      <AlertTriangle className="mt-0.5 h-4 w-4 flex-shrink-0 text-muted" aria-hidden />
      <span>{target.words}</span>
    </div>
  )
}
