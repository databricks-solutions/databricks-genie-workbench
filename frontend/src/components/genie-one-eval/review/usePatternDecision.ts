import { useEffect, useRef, useState } from "react"
import { ApiError, decideGenieOneEvalPattern } from "@/lib/api"
import { confirmationLost } from "@/lib/genie-one-eval"
import {
  DECISION_FAILED_TEXT,
  DECISION_NOT_FOUND_TEXT,
  DECISION_UNCONFIRMED_TEXT,
  DECISION_UPSTREAM_TEXT,
  REVIEW_NOT_BUILT_TEXT,
  adoptDecision,
} from "@/lib/genie-one-eval-review"
import type { PatternDecision, PatternDecisionRequest, PatternDecisionValue } from "@/types"
import { failureKindOf } from "../scope/scope-copy"

export type DecisionOutcome = "saved" | "failed" | "upstream" | "not_found" | "not_built" | "unconfirmed"

export const DECISION_OUTCOME_TEXT: Readonly<Record<Exclude<DecisionOutcome, "saved">, string>> = {
  failed: DECISION_FAILED_TEXT,
  upstream: DECISION_UPSTREAM_TEXT,
  not_found: DECISION_NOT_FOUND_TEXT,
  not_built: REVIEW_NOT_BUILT_TEXT,
  unconfirmed: DECISION_UNCONFIRMED_TEXT,
}

export interface PatternDecisionState {
  /** Only ever a stored record: the one read with the pattern, or a reply that confirms what was sent. */
  stored: PatternDecision | null
  busy: PatternDecisionValue | null
  outcome: DecisionOutcome | null
  /** A reply that didn't confirm the decision closes the buttons until the patterns are read again. */
  closed: boolean
  decide: (decision: PatternDecisionValue, reason: string) => Promise<boolean>
  /** Call only with a new authoritative read; never on dismissal of a panel. */
  reset: () => void
}

/**
 * One pattern's approve or reject, shared by the review card and the Benchmark's Question panel so
 * both write and confirm a decision the same way. `decide` resolves true when the decision was stored.
 */
export function usePatternDecision(
  scopeId: string,
  patternId: string,
  initial: PatternDecision | null,
  onForbidden: () => void,
  onSaved?: (decision: PatternDecision, reset: () => void) => void,
  benchmarkVersion?: number,
): PatternDecisionState {
  // In Questions this hook lives with the version, not the dismissible panel.
  // An unknown result closes every related action until a new read.
  const [target, setTarget] = useState<string | null>(null)
  const [receipt, setStored] = useState<PatternDecision | null>(null)
  const stored = receipt?.pattern_id === patternId ? receipt : initial
  const [busy, setBusy] = useState<PatternDecisionValue | null>(null)
  const [outcome, setOutcome] = useState<DecisionOutcome | null>(null)
  const alive = useRef(true)
  const inFlight = useRef(false)

  useEffect(() => {
    alive.current = true
    return () => { alive.current = false }
  }, [])

  const closed = busy !== null || outcome === "unconfirmed" || outcome === "not_built"
  const reset = () => {
    // A matching group can request a reread before finally releases the synchronous write lock.
    setTarget(null)
    setStored(null)
    setOutcome(null)
  }
  const decide = async (decision: PatternDecisionValue, reason: string) => {
    if (!patternId || closed || inFlight.current || stored?.decision === "reject") return false
    inFlight.current = true
    setTarget(patternId)
    const trimmed = reason.trim()
    const request: PatternDecisionRequest = { decision, reason: decision === "reject" && trimmed !== "" ? trimmed : null }
    if (decision === "approve" && benchmarkVersion != null) request.benchmark_version = benchmarkVersion
    setBusy(decision)
    setOutcome(null)
    try {
      const reply = await decideGenieOneEvalPattern(scopeId, patternId, request)
      if (!alive.current) return false
      if (!reply.built) { setOutcome("not_built"); return false }
      if (!adoptDecision(reply.data, scopeId, patternId, request)) { setOutcome("unconfirmed"); return false }
      setStored(reply.data)
      setOutcome("saved")
      onSaved?.(reply.data, reset)
      return true
    } catch (err) {
      if (!alive.current) return false
      const failure = failureKindOf(err)
      if (failure === "forbidden") onForbidden()
      // A broken connection, timeout or 5xx is not a refusal. Read back
      // before allowing another write, particularly after a rejection.
      if (confirmationLost(err) || (err instanceof ApiError && err.status === 409)) setOutcome("unconfirmed")
      else setOutcome(failure === "not_found" ? "not_found" : "failed")
      return false
    } finally {
      inFlight.current = false
      if (alive.current) setBusy(null)
    }
  }

  return { stored, busy, outcome: target === patternId || closed ? outcome : null, closed, decide, reset }
}
