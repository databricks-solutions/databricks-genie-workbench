/**
 * Home's and the set page's data: the listed question sets and the newest
 * runs (`GET /runs` takes at most 100), grouped into one entry per set.
 */
import { useCallback, useEffect, useMemo, useRef, useState } from "react"
import { listGenieOneEvalQuestionSets, listGenieOneEvalRuns, startGenieOneEvalRun } from "@/lib/api"
import { askingRefusal } from "@/lib/genie-one-eval-asking"
import {
  CLEAR_HISTORY_FORBIDDEN_TEXT, START_UPSTREAM_NOTE, UPSTREAM_TITLE, clearHistoryRefusedText, confirmationLost, errorMessage, isForbidden, isUpstream, missingGrantsFrom, runGoingText,
} from "@/lib/genie-one-eval"
import { groupSets } from "@/lib/genie-one-eval-v2"
import type { SetGroup } from "@/lib/genie-one-eval-v2"
import type { GenieOneEvalAccess } from "@/hooks/useGenieOneEvalAccess"
import type { QuestionSetInfo, RunSummary } from "@/types"

export const RUNS_LIMIT = 100

export interface SetsState {
  /** Either read is loading. Chat and the Fixes screens wait for both, as they did before (AC-WI-UX2-23.5 is Home's). */
  loading: boolean
  /** The first failed call, as thrown (the sets' before the runs'); null while loading. */
  error: unknown
  sets: QuestionSetInfo[]
  /** The question-set list is loading: Home's first paint waits for this only. */
  setsLoading: boolean
  /** The failed set-list call, as thrown; null while loading. */
  setsError: unknown
  /** The cards' runs are loading: each card shows its own loading line until they answer. */
  runsLoading: boolean
  /** The failed runs call, as thrown; null while loading. */
  runsError: unknown
  runs: RunSummary[]
  groups: SetGroup[]
  reload: () => void
  /** Reload the runs only (the cards' own retry). */
  reloadRuns: () => void
  /** Reload behind what is shown: a run ended, and the page shouldn't blank. */
  refresh: () => void
}

interface Load<T> {
  loading: boolean
  error: unknown
  value: T
  /** The attempt this state answers. */
  attempt: number
}

/**
 * The sets and the runs are two reads, neither waiting for the other. The sets answer first and show; the
 * runs fill the cards in when they answer. A failed call keeps what is shown when it was a quiet refresh; a forbidden
 * answer goes to onForbidden, as before.
 */
export function useSets(onForbidden: () => void, enabled = true): SetsState {
  const [setsLoad, setSetsLoad] = useState<Load<QuestionSetInfo[]>>({ loading: true, error: null, value: [], attempt: 0 })
  const [runsLoad, setRunsLoad] = useState<Load<RunSummary[]>>({ loading: true, error: null, value: [], attempt: 0 })
  const [attempt, setAttempt] = useState({ n: 0, quiet: false })
  const [runAttempt, setRunAttempt] = useState({ n: 0, quiet: false })
  useEffect(() => {
    if (!enabled) return
    let live = true
    listGenieOneEvalQuestionSets().then(
      (sets) => { if (live) setSetsLoad({ loading: false, error: null, value: sets, attempt: attempt.n }) },
      (err: unknown) => {
        if (!live) return
        if (isForbidden(err)) onForbidden()
        // A quiet refresh that fails keeps what is shown.
        if (attempt.quiet) setSetsLoad((prev) => ({ ...prev, attempt: attempt.n }))
        else setSetsLoad({ loading: false, error: err, value: [], attempt: attempt.n })
      },
    )
    return () => { live = false }
  }, [attempt, onForbidden, enabled])
  useEffect(() => {
    if (!enabled) return
    let live = true
    // perSet: the cards' runs in one read; no limit applies to it.
    listGenieOneEvalRuns(undefined, undefined, undefined, true).then(
      (runs) => { if (live) setRunsLoad({ loading: false, error: null, value: runs, attempt: runAttempt.n }) },
      (err: unknown) => {
        if (!live) return
        if (isForbidden(err)) onForbidden()
        if (runAttempt.quiet) setRunsLoad((prev) => ({ ...prev, attempt: runAttempt.n }))
        else setRunsLoad({ loading: false, error: err, value: [], attempt: runAttempt.n })
      },
    )
    return () => { live = false }
  }, [runAttempt, onForbidden, enabled])
  const reload = useCallback(() => {
    setAttempt((a) => ({ n: a.n + 1, quiet: false }))
    setRunAttempt((a) => ({ n: a.n + 1, quiet: false }))
  }, [])
  const reloadRuns = useCallback(() => setRunAttempt((a) => ({ n: a.n + 1, quiet: false })), [])
  const refresh = useCallback(() => {
    setAttempt((a) => ({ n: a.n + 1, quiet: true }))
    setRunAttempt((a) => ({ n: a.n + 1, quiet: true }))
  }, [])
  const sets = setsLoad.value
  const runs = runsLoad.value
  const groups = useMemo(() => groupSets(sets, runs), [sets, runs])
  const setsLoading = !enabled || setsLoad.loading || (setsLoad.attempt !== attempt.n && !attempt.quiet)
  const runsLoading = !enabled || runsLoad.loading || (runsLoad.attempt !== runAttempt.n && !runAttempt.quiet)
  const setsError = setsLoading ? null : setsLoad.error
  const runsError = runsLoading ? null : runsLoad.error
  const loading = setsLoading || runsLoading
  return {
    loading,
    error: loading ? null : (setsError ?? runsError),
    sets,
    setsLoading,
    setsError,
    runsLoading,
    runsError,
    runs,
    groups,
    reload,
    reloadRuns,
    refresh,
  }
}

/** Why a Run button can't start, in words; null when it can. */
export function runBlockedText(access: GenieOneEvalAccess): string | null {
  const config = access.config
  // The checklist reads /config after the tab is ready: null with no error is still loading, not "not set up".
  if (config == null) return access.checking || (access.error == null && (access.state === "loading" || access.state === "ready")) ? "Checking setup…" : "Setup couldn't be checked."
  if (!config.configured) return "The app isn't set up for runs yet."
  if (!config.can_start) return "A required grant is missing."
  return null
}

export interface StartError {
  error: unknown
  text: string | null
  clearHistoryText: string | null
}

/**
 * A refusal in words, for an action with no launch panel to show it (a scope's Run benchmark): the clearing
 * refusal, the missing grants, or a 502's note that starting again is safe; else the server's reason.
 */
export function startErrorText(startError: StartError): string {
  if (startError.clearHistoryText != null) return startError.clearHistoryText
  if (startError.text != null) return startError.text
  if (isUpstream(startError.error)) return `${errorMessage(startError.error, UPSTREAM_TITLE)} ${START_UPSTREAM_NOTE}`
  return errorMessage(startError.error, "Couldn't start the run.")
}

/**
 * POST /runs, with the launch panel's error handling. Home's and the set page's launch panel, and
 * a scope's Run benchmark, which leaves `repeats` to its plan, or to the server's default when unknown.
 */
export function useStartRun(access: GenieOneEvalAccess, onStarted: (runId: string) => void, onForbidden: () => void, onUpstream?: () => void) {
  const [starting, setStarting] = useState(false)
  const [startError, setStartError] = useState<StartError | null>(null)
  // A ref, not state: a second press before React re-renders the disabled button must not send a second POST.
  const inFlight = useRef(false)
  const mounted = useRef(true)
  useEffect(() => {
    mounted.current = true
    return () => { mounted.current = false }
  }, [])
  const start = async (ref: string, repeats: number | undefined, clearHistory: boolean, askingGroup?: string) => {
    if (inFlight.current) return
    inFlight.current = true
    setStarting(true)
    setStartError(null)
    try {
      // The asking group the person named (the picker); absent, the server's own choice of group.
      const { run_id } = await startGenieOneEvalRun({
        question_set_ref: ref, ...(repeats === undefined ? {} : { repeats }), clear_history: clearHistory,
        ...(askingGroup ? { asking_group: askingGroup } : {}),
      })
      if (!mounted.current) return
      if (typeof run_id !== "string" || !run_id.trim()) throw new Error("Unconfirmed run")
      onStarted(run_id)
    } catch (err) {
      if (!mounted.current) return
      // The POST /runs contract specifically reports a refused start as 502.
      // Other uncertain outcomes require a fresh read, never a second POST.
      if (confirmationLost(err) && !isUpstream(err)) {
        setStartError({ error: err, text: "We couldn’t confirm the start. Check the latest runs before trying again.", clearHistoryText: null })
        onUpstream?.()
        return
      }
      // A 403 on an opt-out is the admin-only guard (openapi 1.10), not lost
      // access: the caller passed the access check to see this panel.
      const optOutForbidden = !clearHistory && isForbidden(err)
      if (isForbidden(err) && !optOutForbidden) return onForbidden()
      // The clearing 409 and that 403 show under the box; they say nothing about grants.
      const clearHistoryText = optOutForbidden
        ? errorMessage(err, CLEAR_HISTORY_FORBIDDEN_TEXT)
        : clearHistoryRefusedText(err)
      const missing = missingGrantsFrom(err)
      const going = runGoingText(err)
      const asking = askingRefusal(err)
      const text = isUpstream(err) || clearHistoryText
        ? null
        : asking != null
          ? asking
          : going != null
            ? going
            : missing
            ? `Required grants are missing${missing.length ? `: ${missing.join(", ")}` : ""}. See the setup checklist.`
            : errorMessage(err, "Couldn't start the run.")
      setStartError({ error: err, text, clearHistoryText })
      if (missing) void access.recheck(true)
      // 502: the runs row may already be marked failed; show it in the list.
      if (isUpstream(err)) onUpstream?.()
    } finally {
      inFlight.current = false
      setStarting(false)
    }
  }
  return { starting, startError, start }
}
