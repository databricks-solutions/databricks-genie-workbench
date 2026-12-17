import { useCallback, useEffect, useRef, useState } from "react"
import { getGenieOneEvalRun } from "@/lib/api"
import { isForbidden } from "@/lib/genie-one-eval"
import type { RunDetail } from "@/types"

/** Owned by one keyed run visit, outside the lazy viewer. Refreshes always read again. */
export function useRunDetail(runId: string | null, onForbidden: () => void) {
  const [detail, setDetail] = useState<RunDetail | null>(null)
  const [error, setError] = useState<unknown>(null)
  const [loading, setLoading] = useState(true)
  const current = useRef<Promise<RunDetail> | null>(null)
  const load = useCallback(async () => {
    if (!runId) return
    const request = getGenieOneEvalRun(runId)
    current.current = request
    setLoading(true)
    try {
      const next = await request
      if (request !== current.current) return
      setDetail(next)
      setError(null)
    } catch (err) {
      if (request !== current.current) return
      if (isForbidden(err)) onForbidden()
      else setError(err) // Retain the last good detail, including after polling ends.
    } finally {
      if (request === current.current) {
        current.current = null
        setLoading(false)
      }
    }
  }, [runId, onForbidden])
  useEffect(() => {
    void load()
    return () => { current.current = null }
  }, [load])
  return { detail, error, loading, load }
}
