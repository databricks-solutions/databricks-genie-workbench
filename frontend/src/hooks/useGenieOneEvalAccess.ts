import { useCallback, useEffect, useRef, useState } from "react"
import { getGenieOneEvalAvailability, getGenieOneEvalConfig } from "@/lib/api"
import { errorMessage, isForbidden, isNotFound } from "@/lib/genie-one-eval"
import type { GenieOneEvalConfig } from "@/types"

/**
 * From `GET /availability` (api 1.62: settings only, no probe). `ready`: the flag is on and the caller has access.
 * `off`: the flag is off (404, or `enabled` false). `forbidden`: 403. `error`: any other failure.
 */
export type GenieOneEvalAccessState = "loading" | "ready" | "off" | "forbidden" | "error"

/**
 * Whether the header shows the tab (pre-walk review 2): when ready, and when `/availability` failed, since the
 * page then renders its error and its retry; never when the flag is off or the caller is refused.
 */
export function evalTabVisible(state: GenieOneEvalAccessState): boolean {
  return state === "ready" || state === "error"
}

/**
 * GET /config runs the grant probes, so a page load reads the copy this browser session already
 * has while it is younger than this; Check again always reads it anew. Kept in sessionStorage (this tab, this session),
 * never across sign-ins. /availability, settings only, is still read on every load: it is the gate.
 */
export const CONFIG_SESSION_TTL_MS = 10 * 60 * 1000
const CONFIG_SESSION_KEY = "g1e-config-session"

function sessionConfig(): GenieOneEvalConfig | null {
  try {
    const raw = typeof sessionStorage === "undefined" ? null : sessionStorage.getItem(CONFIG_SESSION_KEY)
    if (raw == null) return null
    const held = JSON.parse(raw) as { at?: unknown; config?: unknown }
    if (typeof held.at !== "number" || Date.now() - held.at > CONFIG_SESSION_TTL_MS || held.config == null) return null
    const config = held.config as GenieOneEvalConfig
    return config.advisor_enabled === true ? null : config
  } catch {
    return null // unreadable or unavailable storage: read /config
  }
}

function keepSessionConfig(config: GenieOneEvalConfig): void {
  try {
    if (typeof sessionStorage === "undefined") return
    // A positive capability belongs only to this viewer and page. The next
    // load must ask again, even if the checklist itself would still be fresh.
    if (config.advisor_enabled === true) sessionStorage.removeItem(CONFIG_SESSION_KEY)
    else sessionStorage.setItem(CONFIG_SESSION_KEY, JSON.stringify({ at: Date.now(), config }))
  } catch {
    // storage full or refused: the next load reads /config again
  }
}

export function resetConfigSessionForTests(): void {
  try {
    sessionStorage.removeItem(CONFIG_SESSION_KEY)
  } catch {
    // no storage in this environment
  }
}

export interface GenieOneEvalAccess {
  /** The tab's gate, from `GET /availability`. */
  state: GenieOneEvalAccessState
  /**
   * The setup checklist, from `GET /config`, read once `state` is ready. Null while it loads, and after a failed
   * read with no earlier result. A screen that needs it shows its own loading state while it's null.
   */
  config: GenieOneEvalConfig | null
  /** Why the setup check failed: `/config`'s failure, or `/availability`'s. Null otherwise. */
  error: string | null
  /** A recheck in flight; the last config stays shown. */
  checking: boolean
  /** Refetch `/availability`, then `/config`; `refresh` bypasses the probe cache. */
  recheck: (refresh?: boolean) => Promise<void>
}

/**
 * `GET /availability` decides whether the header shows the tab (hidden when off; the API is the gate).
 * `GET /config` runs the setup probes, so it loads on its own after that and never blocks the tab.
 */
export function useGenieOneEvalAccess(): GenieOneEvalAccess {
  const [state, setState] = useState<GenieOneEvalAccessState>("loading")
  const [config, setConfig] = useState<GenieOneEvalConfig | null>(null)
  const [error, setError] = useState<string | null>(null)
  const [checking, setChecking] = useState(false)
  // each /config read's turn; only the newest one's answer is kept, so a slow first load
  // can't land after Check again's and put an older checklist back.
  const latestRead = useRef(0)

  const loadConfig = useCallback(async (refresh: boolean, fromSession: boolean) => {
    const turn = ++latestRead.current
    // a page load reads the session's /config while it's within CONFIG_SESSION_TTL_MS, so the
    // grant probes don't run on every load; Check again (recheck) always reads it
    const held = fromSession ? sessionConfig() : null
    if (held != null) {
      setConfig(held)
      setError(null)
      return
    }
    try {
      const next = await getGenieOneEvalConfig(refresh)
      if (turn !== latestRead.current) return
      setConfig(next)
      setError(null)
      keepSessionConfig(next)
    } catch (err) {
      if (turn !== latestRead.current) return
      setError(errorMessage(err, "Couldn't check setup."))
    }
  }, [])

  const load = useCallback(async (refresh: boolean, fromSession = false) => {
    try {
      const availability = await getGenieOneEvalAvailability()
      if (!availability.enabled) {
        setState("off")
        return
      }
      setState("ready")
      await loadConfig(refresh, fromSession)
    } catch (err) {
      if (isNotFound(err)) setState("off")
      else if (isForbidden(err)) setState("forbidden")
      else {
        setError(errorMessage(err, "Couldn't check setup."))
        setState("error")
      }
    }
  }, [loadConfig])

  useEffect(() => {
    void load(false, true) // a page load: the session's /config when it's fresh
  }, [load])

  const recheck = useCallback(async (refresh = true) => {
    setChecking(true)
    try {
      await load(refresh)
    } finally {
      setChecking(false)
    }
  }, [load])

  return { state, config, error, checking, recheck }
}
