import { useCallback, useEffect, useRef, useState } from "react"
import { getGenieOneEvalLatestGenerateRun } from "@/lib/api"
import { isNotFound } from "@/lib/genie-one-eval"
import type { GenerateRun } from "@/types"
import { isGenerating } from "../v2/benchmark/generate-view"

interface LostStart {
  scopeVersion: number
  planVersion: number
  previousRunId: string | null
  /** A 202 without a run ID is still an acceptance. A missing status doesn't undo that. */
  accepted: boolean
}

type Status =
  | { kind: "idle" }
  | { kind: "active"; attemptId: string }
  | { kind: "checking" | "unconfirmed"; start: LostStart }
  | { kind: "ended"; start: LostStart; attemptId: string }

export const isActiveGenerateRun = (run: Pick<GenerateRun, "status"> | null | undefined): boolean =>
  run != null && isGenerating(run)

/**
 * The normal, best-effort newest-run read is unchanged. Once a start is uncertain, however, only a fresh read can
 * release that hold. The latest run is scope-wide: it can block a start but can't prove who started it.
 */
export function usePlanRun(scopeId: string, onActive: () => void) {
  const [status, setStatus] = useState<Status>({ kind: "idle" })
  const sequence = useRef(0)
  const latest = useRef<string | null>(null)
  const beginStart = useCallback((scopeVersion: number, planVersion: number) => {
    setStatus((current) => current.kind === "ended" ? { kind: "idle" } : current)
    return { scopeVersion, planVersion, previousRunId: latest.current }
  }, [])

  const fetchLatest = useCallback((start?: LostStart) => {
    const request = ++sequence.current
    const unconfirmed = () => {
      if (start) setStatus({ kind: "unconfirmed", start })
    }
    getGenieOneEvalLatestGenerateRun(scopeId).then(
      (result) => {
        if (sequence.current !== request) return
        const run = result.built ? result.data : null
        if (!run || run.scope_id !== scopeId || typeof run.generate_run_id !== "string" || !run.generate_run_id.trim()) {
          return unconfirmed()
        }
        latest.current = run.generate_run_id
        if (isActiveGenerateRun(run)) {
          onActive()
          setStatus({ kind: "active", attemptId: run.generate_run_id })
        } else if (!start) {
          setStatus({ kind: "idle" })
        } else if (run.generate_run_id !== start.previousRunId
          && run.scope_version === start.scopeVersion && run.plan_version === start.planVersion
          && ["succeeded", "partial", "failed", "cancelled"].includes(run.status)) {
          setStatus({ kind: "ended", start, attemptId: run.generate_run_id })
        } else {
          unconfirmed()
        }
      },
      (error: unknown) => {
        if (sequence.current !== request) return
        if (isNotFound(error) && !start?.accepted) setStatus({ kind: "idle" })
        else unconfirmed()
      },
    )
  }, [scopeId, onActive])

  const readLatestRun = useCallback((start?: LostStart) => {
    if (start) setStatus({ kind: "checking", start })
    fetchLatest(start)
  }, [fetchLatest])

  useEffect(() => {
    fetchLatest()
    return () => {
      sequence.current += 1
      latest.current = null
    }
  }, [fetchLatest])

  return { status, beginStart, readLatestRun }
}
