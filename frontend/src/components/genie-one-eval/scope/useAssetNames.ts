/**
 * The names of the dashboards and Genie Agents the app can list, read once per page from the picker's own
 * options (GET /scopes/assets, api 1.68: as the evaluation identity's record lists them), so the Scope check names an
 * asset wherever a read has its name. A read that fails or isn't built names nothing: the check falls back to the
 * asset's kind and short ID.
 */
import { useEffect, useState } from "react"
import { listGenieOneEvalScopeAssets } from "@/lib/api"
import { NO_NAMES, type AssetNames } from "@/lib/genie-one-eval-scope-assets"

let read: Promise<AssetNames> | null = null
let known: AssetNames | null = null

async function namesOf(kind: "dashboard" | "genie_agent"): Promise<[string, string][]> {
  try {
    const reply = await listGenieOneEvalScopeAssets({ kind })
    return reply.built ? reply.data.filter((o) => o.ref && o.name).map((o) => [o.ref, o.name]) : []
  } catch {
    return []
  }
}

function readNames(): Promise<AssetNames> {
  read ??= Promise.all([namesOf("dashboard"), namesOf("genie_agent")]).then((lists) => (known = new Map(lists.flat())))
  return read
}

/** For tests: forget the names read, so the next use reads them again. */
export function resetAssetNamesForTests(): void {
  read = null
  known = null
}

/** The names, once read; empty until then. `wanted` false reads nothing (a check with no dashboard or agent to name). */
export function useAssetNames(wanted = true): AssetNames {
  const [names, setNames] = useState<AssetNames>(known ?? NO_NAMES)
  useEffect(() => {
    if (!wanted) return
    let live = true
    void readNames().then((n) => { if (live) setNames(n) })
    return () => { live = false }
  }, [wanted])
  return names
}
