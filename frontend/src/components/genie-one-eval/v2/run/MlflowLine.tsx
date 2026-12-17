import { cn } from "@/lib/utils"
import { mlflowLineOf } from "@/lib/genie-one-eval"
import type { RunSummary } from "@/types"
import { TYPE } from "../shell/visual-tokens"

export const NOT_RECORDED_TEXT = "Not recorded in MLflow"

/**
 * "Not recorded in MLflow" with the backend's reason.
 * Nothing for a recorded or pending run, or a backend before 1.12.
 */
export function MlflowLine({ run, className = "" }: { run: Pick<RunSummary, "mlflow">; className?: string }) {
  const line = mlflowLineOf(run)
  if (line == null) return null
  return (
    <p className={cn(TYPE.small, "text-muted", className)} data-testid="g1e-run-mlflow">
      <span className="font-medium">{NOT_RECORDED_TEXT}.</span>
      {line.reason != null && <> <span data-testid="g1e-run-mlflow-reason">{line.reason}</span></>}
    </p>
  )
}
