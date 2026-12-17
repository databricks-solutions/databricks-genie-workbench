/**
 * A changes count opens its questions: `GET /runs/{run_id}/changes` gives the
 * IDs behind each count, fetched once on the first open.
 */
import { useCallback, useEffect, useRef, useState } from "react"
import { getGenieOneEvalRunChanges } from "@/lib/api"
import { isForbidden } from "@/lib/genie-one-eval"
import type { RunChanges } from "@/types"
import type { QuestionFilter } from "../../QuestionTable"
import type { ChangeKind } from "./blocks"
import { comparisonFor } from "./cohorts"

export const CHANGE_FILTER_LABEL: Readonly<Record<ChangeKind, string>> = {
  regressed: "Regressed since the baseline",
  improved: "Improved since the baseline",
  unchanged: "Unchanged since the baseline",
}

export const CHANGES_GONE_TEXT = "These runs can't be compared any more. Reload to see why."

/**
 * `withRunId` is the run the shown counts compare with: IDs from any other
 * pair (another run, or a baseline that has moved since) would open questions
 * the counts don't describe.
 */
export function useOpenChanges(runId: string | null, withRunId: string | null, onOpen: (filter: QuestionFilter, runId: string) => void, onForbidden: () => void) {
  const [error, setError] = useState<unknown>(null)
  const cache = useRef<RunChanges | null>(null)
  const request = useRef(0)
  useEffect(() => () => { request.current++ }, [runId, withRunId])
  const open = useCallback(async (kind: ChangeKind, expected?: number | null) => {
    if (runId == null || withRunId == null) return
    const attempt = ++request.current
    setError(null)
    try {
      const cached = cache.current
      const changes = cached?.run_id === runId && cached.summary.with_run_id === withRunId ? cached : await getGenieOneEvalRunChanges(runId)
      if (attempt !== request.current) return
      const comparison = comparisonFor(changes, runId, withRunId, "baseline")
      const ids = comparison?.status === "comparable" ? comparison.ids?.[kind] : null
      if (!ids?.length || (expected !== undefined && expected !== ids.length)) {
        cache.current = null
        return setError(new Error(CHANGES_GONE_TEXT))
      }
      cache.current = changes
      onOpen({ label: CHANGE_FILTER_LABEL[kind], questionIds: ids, token: `is:${kind}` }, runId)
    } catch (err) {
      if (isForbidden(err)) onForbidden()
      else if (attempt === request.current) setError(err)
    }
  }, [runId, withRunId, onOpen, onForbidden])
  return { open, error }
}
