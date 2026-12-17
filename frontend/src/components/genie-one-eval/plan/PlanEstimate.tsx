import type { ReactNode } from "react"
import { Button } from "@/components/ui/button"
import {
  NO_ESTIMATE_TEXT,
  SCOPES_NOT_BUILT_TEXT,
  ZERO_QUESTIONS_TEXT,
  estimatedMinutesOf,
  planTimeSplitText,
} from "@/lib/genie-one-eval-scope"
import { cn } from "@/lib/utils"
import { UpstreamError } from "../UpstreamError"
import { TermMark, TermText } from "../v2/shell/Term"
import { TYPE } from "../v2/shell/visual-tokens"
import { PlanDisclosure } from "./PlanDisclosure"
import { ESTIMATE_ERROR_TEXT, estimateLineParts, modelCallsSentence } from "./plan-view"
import type { EstimateState } from "./plan-view"

export const HOW_ESTIMATED_TEXT =
  "The model cost covers generation, possible repairs and rubric checks on a run. It’s an estimate, not a bill. Running the benchmark is a separate step."

export interface PlanEstimateProps {
  /** The estimate for the shown saved plan; `ready` only after `isEstimateFor`. */
  state: EstimateState
  onRetry: () => void
}

/** The current estimate, or why it isn't available, always stays beside the action. */
export function PlanEstimate({ state, onRetry }: PlanEstimateProps) {
  if (state.kind === "idle") return null
  if (state.kind === "loading") {
    return <p role="status" className="text-secondary" data-testid="g1e-plan-estimate-loading">Updating estimate…</p>
  }
  if (state.kind === "not_found") {
    return <p className="text-secondary" data-testid="g1e-plan-estimate-none">{NO_ESTIMATE_TEXT}</p>
  }
  if (state.kind === "not_built") {
    return <p className="text-secondary" data-testid="g1e-plan-estimate-not-built">{SCOPES_NOT_BUILT_TEXT}</p>
  }
  if (state.kind === "upstream") {
    return <UpstreamError detail={ESTIMATE_ERROR_TEXT} onRetry={onRetry} testId="g1e-plan-estimate-upstream" />
  }
  if (state.kind === "refused") {
    return (
      <div className="flex flex-wrap items-center gap-2" role="alert" data-testid="g1e-plan-estimate-refused">
        <p className="text-danger-foreground" data-testid="g1e-plan-estimate-refused-text">{state.text}</p>
        <Button variant="secondary" size="sm" onClick={onRetry} data-testid="g1e-plan-estimate-refused-retry">Try again</Button>
      </div>
    )
  }
  if (state.kind === "error") {
    return (
      <div className="flex flex-wrap items-center gap-2" role="alert" data-testid="g1e-plan-estimate-error">
        <p className="text-danger-foreground">{ESTIMATE_ERROR_TEXT}</p>
        <Button variant="secondary" size="sm" onClick={onRetry} data-testid="g1e-plan-estimate-retry">Try again</Button>
      </div>
    )
  }
  const { estimate } = state
  return (
    <section className="min-w-0 space-y-2" data-testid="g1e-plan-estimate">
      <p className="tabular-nums text-primary">
        <span className="font-medium">Saved plan estimate: </span>
        <span data-testid="g1e-plan-estimate-line">
          {estimateLineParts(estimate).map((part, i) => (
            <span key={i}>
              {i > 0 && " · "}
              {part.term != null ? <>{part.text}<TermMark term={part.term} name="Repeats" /></> : <TermText>{part.text}</TermText>}
            </span>
          ))}
        </span>
      </p>
      {estimate.questions === 0 && <p className="text-secondary" data-testid="g1e-plan-estimate-zero">{ZERO_QUESTIONS_TEXT}</p>}
    </section>
  )
}

export function EstimateDetails({ state, children }: { state: EstimateState; children: ReactNode }) {
  return (
    <PlanDisclosure id="g1e-plan-estimate-how" label="How we estimated this">
      {children}
      {state.kind === "ready" && (
        <>
          <p className={cn("text-secondary", TYPE.small)} data-testid="g1e-plan-estimate-calls">{modelCallsSentence(state.estimate)}</p>
          <p className={cn("tabular-nums text-secondary", TYPE.small)} data-testid="g1e-plan-estimate-time">{planTimeSplitText(estimatedMinutesOf(state.estimate))}</p>
        </>
      )}
      <p className={cn("text-secondary", TYPE.small)}>{HOW_ESTIMATED_TEXT}</p>
    </PlanDisclosure>
  )
}
