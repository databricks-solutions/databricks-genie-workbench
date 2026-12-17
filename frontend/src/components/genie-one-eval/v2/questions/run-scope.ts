/**
 * The scope a run ran, read at its version, as the one source the answer inventory names its readable assets
 * from. A run with no scope, or a version not read yet, gives no resolution, so the inventory names from the question
 * alone (sourceWordsOf).
 */
import { getGenieOneEvalScope } from "@/lib/api"
import type { Resolution } from "@/types"
import { useLoad } from "../results/useLoad"

/** The scope a run ran: its ID and the version it ran. */
export interface RunScopeRef {
  id: string
  version: number
}

const NO_FORBIDDEN = () => {}

/** The run's scope version's resolution, or null while it loads, when the run has no scope, or when it can't be read. */
export function useRunScopeResolution(scope: RunScopeRef | null | undefined): Resolution | null {
  const key = scope == null ? null : `run-scope:${scope.id}:${scope.version}`
  const [load] = useLoad(key, () => getGenieOneEvalScope(scope!.id, scope!.version), NO_FORBIDDEN)
  return load.status === "ready" ? load.data.resolution : null
}
