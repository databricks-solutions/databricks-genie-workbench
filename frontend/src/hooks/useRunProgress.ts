import { useEffect, useRef, useState } from "react"
import { getGenieOneEvalRunProgress } from "@/lib/api"
import { isForbidden, isTerminalStatus, nextPollDelay } from "@/lib/genie-one-eval"
import type { RunProgress } from "@/types"

export interface RunProgressState {
  progress: RunProgress | null
  /** Consecutive failed polls; resets on the next success. */
  failures: number
  /** When the last poll succeeded (ms since epoch). */
  updatedAt: number | null
  forbidden: boolean
  /** The last failed poll's error; null after a success. */
  error: unknown
}

/**
 * Poll `GET /runs/{run_id}/progress` while `active`: every 5 s, backing off
 * 10, 20, 40, then 60 s on errors, paused while the tab is hidden, and
 * stopped on a terminal status, when `onTerminal` fires once.
 */
export function useRunProgress(
  runId: string,
  active: boolean,
  onTerminal?: (progress: RunProgress) => void,
): RunProgressState {
  const [progress, setProgress] = useState<RunProgress | null>(null)
  const [failures, setFailures] = useState(0)
  const [updatedAt, setUpdatedAt] = useState<number | null>(null)
  const [forbidden, setForbidden] = useState(false)
  const [error, setError] = useState<unknown>(null)
  const onTerminalRef = useRef(onTerminal)
  useEffect(() => { onTerminalRef.current = onTerminal }, [onTerminal])

  useEffect(() => {
    if (!active) return
    let cancelled = false
    let stopped = false
    let inFlight = false
    let failed = 0
    let timer: ReturnType<typeof setTimeout> | undefined

    const schedule = (ms: number) => {
      timer = setTimeout(() => { timer = undefined; void tick() }, ms)
    }

    const tick = async () => {
      if (cancelled || stopped || inFlight) return
      // Hidden tab: skip; the visibility listener resumes polling.
      if (typeof document !== "undefined" && document.hidden) return
      inFlight = true
      try {
        const next = await getGenieOneEvalRunProgress(runId)
        if (cancelled) return
        failed = 0
        setFailures(0)
        setError(null)
        setProgress(next)
        setUpdatedAt(Date.now())
        if (isTerminalStatus(next.status)) {
          stopped = true
          onTerminalRef.current?.(next)
          return
        }
        schedule(nextPollDelay(0))
      } catch (err) {
        if (cancelled) return
        if (isForbidden(err)) {
          stopped = true
          setForbidden(true)
          return
        }
        failed += 1
        setFailures(failed)
        setError(err)
        schedule(nextPollDelay(failed))
      } finally {
        inFlight = false
      }
    }

    const onVisibility = () => {
      if (document.hidden) {
        if (timer !== undefined) clearTimeout(timer)
        timer = undefined
      } else if (timer === undefined) {
        void tick()
      }
    }

    void tick()
    document.addEventListener("visibilitychange", onVisibility)
    return () => {
      cancelled = true
      if (timer !== undefined) clearTimeout(timer)
      document.removeEventListener("visibilitychange", onVisibility)
    }
  }, [runId, active])

  return { progress, failures, updatedAt, forbidden, error }
}
