import { useEffect, useRef, useState } from "react"
import { setGenieOneEvalRunAsBaseline } from "@/lib/api"
import { errorMessage, isForbidden } from "@/lib/genie-one-eval"

/** The benchmark owns the write, so leaving Runs doesn't discard its refresh. */
export function useBaselineChange(onBaselineSet: () => void, onForbidden: () => void) {
  const [baseline, setBaseline] = useState<{ runId: string | null; error: string | null }>({ runId: null, error: null })
  const saving = useRef<string | null>(null)
  useEffect(() => () => { saving.current = null }, [])
  const setAsBaseline = async (runId: string) => {
    if (saving.current != null) return
    saving.current = runId
    setBaseline({ runId, error: null })
    try {
      await setGenieOneEvalRunAsBaseline(runId)
      if (saving.current !== runId) return
      setBaseline({ runId: null, error: null })
      onBaselineSet()
    } catch (err) {
      if (saving.current !== runId) return
      if (isForbidden(err)) return onForbidden()
      setBaseline({ runId: null, error: errorMessage(err, "Couldn't set the baseline.") })
    } finally {
      saving.current = null
    }
  }
  return { ...baseline, setAsBaseline }
}
