/**
 * Retest now: what the retest re-asks, its size, time and
 * cost, what it compares with, and Start retest. Time and cost scale the run
 * before the fixes; what isn't known says so. A refusal shows its reason here.
 */
import { useEffect, useMemo, useRef, useState } from "react"
import { Button } from "@/components/ui/button"
import { cn } from "@/lib/utils"
import {
  ApiError, getGenieOneEvalRunScorecard, retestGenieOneEvalRecommendation,
  retestGenieOneEvalRecommendations,
} from "@/lib/api"
import { errorMessage, isForbidden, missingGrantsFrom } from "@/lib/genie-one-eval"
import { comparedWithText, retestPlan, retestSizeText, retestVerdictText, retestWillAskText, settleNoteText } from "@/lib/genie-one-eval-fixes"
import { answeredAsText, questionsText, retestText } from "@/lib/genie-one-eval-v2"
import { buildAppRouteUrl } from "@/lib/navigation"
import type { Recommendation, RunSummary } from "@/types"
import { Dialog } from "../shell/Dialog"
import { useLoad } from "../results/useLoad"
import { RADIUS } from "../shell/visual-tokens"
import { useRetestContext } from "./useRetestContext"
import { RetestScope } from "./Review"

/** Walk 3: the one helper's words for the identity, as the run header says it; never its application ID. */
function identityText(before: RunSummary | null): string {
  const words = before == null ? null : answeredAsText(before.eval_identity, before.eval_principal_name)
  return words
    ? `${words}. Its earlier chats are cleared first.`
    : "Genie One answers as the same identity as the run before. Its earlier chats are cleared first."
}

export function RetestDialog({ fixes, othersAwaiting = 0, runs, guard, onClose, onStarted, onForbidden }: {
  fixes: Recommendation[]
  /** Applied fixes left out because they compare with a different run. */
  othersAwaiting?: number
  runs: readonly RunSummary[]
  guard: RunSummary | null
  onClose: () => void
  onStarted: (runId: string, label: string) => void
  onForbidden: () => void
}) {
  const [now] = useState(() => Date.now())
  const { served, before, shownGuard, ready, checking, error: contextError, retry } = useRetestContext(fixes, runs, guard, onForbidden)
  // The plan's own verdict claim: null when it can give one (or the plan isn't read yet).
  const verdictLine = served != null ? retestVerdictText(served) : null
  // A disabled Start can't take the dialog's first focus; once the check is done, focus moves to it if it's still unset.
  const startRef = useRef<HTMLButtonElement>(null)
  useEffect(() => {
    const unset = document.activeElement == null || document.activeElement === document.body
    if (!checking && unset && startRef.current != null && !startRef.current.disabled) startRef.current.focus()
  }, [checking])
  const beforeId = served?.before_run_id ?? null
  const [cost] = useLoad(beforeId, () => getGenieOneEvalRunScorecard(beforeId ?? ""), onForbidden)
  const beforeUsd = cost.status === "ready" ? cost.data.cost?.list_cost_usd ?? null : null
  // With no run before, there's no cost to read, so none is "being read".
  const costRead = beforeId == null ? "ready" : cost.status === "loading" ? "loading" : cost.status === "error" ? "error" : "ready"
  const plan = useMemo(() => retestPlan(fixes, before ? [before] : [], shownGuard, beforeUsd, now), [fixes, before, shownGuard, beforeUsd, now])
  const [starting, setStarting] = useState(false)
  // A second press before the first reply re-renders can't start a second retest: the ref is set at once.
  const inFlight = useRef(false)
  const [startError, setError] = useState<string | null>(null)
  const error = contextError ?? startError
  // Lane M24d (the missing grants link to Setup and access, where each is listed.
  const [missingGrants, setMissingGrants] = useState(false)
  const label = retestText(fixes.length)
  // A button that can't act yet is disabled, and the reason sits beside it.
  const startWhy = checking ? "Checking whether this retest can run…" : null
  const startDisabled = starting || !ready

  const start = async () => {
    if (inFlight.current || startDisabled) return
    inFlight.current = true
    setStarting(true)
    setError(null)
    try {
      const { run_id } = fixes.length === 1
        ? await retestGenieOneEvalRecommendation(fixes[0].recommendation_id)
        : await retestGenieOneEvalRecommendations({ recommendation_ids: fixes.map((f) => f.recommendation_id) })
      onStarted(run_id, label)
    } catch (err) {
      if (isForbidden(err)) return onForbidden()
      // Retest's other 409s are refusals in words; only MissingGrantsError carries missing_grants.
      const grantsBody = err instanceof ApiError && Array.isArray((err.body as { missing_grants?: unknown } | null)?.missing_grants)
      const missing = grantsBody ? missingGrantsFrom(err) : null
      setMissingGrants(missing != null)
      setError(missing
        ? `Required grants are missing${missing.length ? `: ${missing.join(", ")}` : ""}.`
        : errorMessage(err, "Couldn't start the retest."))
    } finally {
      inFlight.current = false
      setStarting(false)
    }
  }

  return (
    <Dialog
      title={fixes.length === 1 ? "Retest this fix" : `Retest ${fixes.length} applied fixes`}
      onClose={onClose}
      testId="g1e-retest-dialog"
      footer={(
        <>
          {startWhy != null && <p className="mr-auto text-secondary" role="status" data-testid="g1e-retest-checking">{startWhy}</p>}
          <Button variant="secondary" onClick={onClose} disabled={starting} data-testid="g1e-retest-cancel">Cancel</Button>
          {/* FX-16 (W52): when the retest can't give a verdict, Start is secondary: offered, never the primary action. */}
          <Button ref={startRef} variant={verdictLine != null ? "secondary" : undefined} onClick={() => void start()} disabled={startDisabled} aria-busy={starting} data-autofocus data-testid="g1e-retest-start">
            {starting ? "Starting the retest…" : "Start retest"}
          </Button>
        </>
      )}
    >
      {/* FX-16 (W52): what is asked, from the plan's own counts; the plan's verdict claim, when it can't give one. */}
      <p><RetestScope calculation={fixes.some(f => f.expected_effect?.check === "agent_calculation")} /></p>
      <p data-testid="g1e-retest-asks">
        {served != null ? retestWillAskText(served, plan.guardQuestions)
          : checking ? "Checking which questions are included…"
            : `The selection targets ${questionsText(plan.fixQuestions)}. We couldn't confirm the comparison, held-out or must-never-break questions.`}
      </p>
      {served != null && verdictLine != null && (
        <p className={cn("border border-warning bg-warning/10 p-2 text-warning-foreground", RADIUS.control)} role="note" data-testid="g1e-retest-verdict">
          {verdictLine}
        </p>
      )}
      {ready && <>
        <p className="font-medium text-primary" data-testid="g1e-retest-size">{retestSizeText(plan, costRead)}</p>
        <p className="text-secondary">Estimate for targeted and known must-never-break questions only. Other questions may add time and cost.</p>
        <p data-testid="g1e-retest-identity">{identityText(plan.before)}</p>
        <p data-testid="g1e-retest-compared">{comparedWithText(plan)}</p>
      </>}
      {plan.appliedMinutesAgo != null && (
        <p className={cn("border border-warning bg-warning/10 p-2 text-warning-foreground", RADIUS.control)} role="note" data-testid="g1e-retest-settle">
          {settleNoteText(plan.appliedMinutesAgo)}
        </p>
      )}
      {othersAwaiting > 0 && (
        <p data-testid="g1e-retest-others">
          {othersAwaiting === 1 ? "1 other applied fix compares" : `${othersAwaiting} other applied fixes compare`} with a different run, so {othersAwaiting === 1 ? "it isn't" : "they aren't"} in this retest. Retest {othersAwaiting === 1 ? "it" : "them"} from {othersAwaiting === 1 ? "its own card" : "their own cards"}.
        </p>
      )}
      {starting && <p className="text-secondary" role="status" data-testid="g1e-retest-starting">Starting the retest. Once it starts, follow its progress in Runs.</p>}
      {error && <p className="text-danger-foreground" role="alert" data-testid="g1e-retest-error">{error}</p>}
      {contextError && <Button variant="secondary" onClick={retry} data-testid="g1e-retest-retry">Retry</Button>}
      {error && missingGrants && startError != null && (
        <a className="text-accent underline" data-testid="g1e-retest-open-setup"
          href={buildAppRouteUrl({ view: "genie-one-eval", setup: true }, window.location.href)}>
          Open Setup and access
        </a>
      )}
    </Dialog>
  )
}
