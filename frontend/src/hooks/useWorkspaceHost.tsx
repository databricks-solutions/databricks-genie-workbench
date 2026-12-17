/**
 * The workspace's own host, read once per page from the config the app already serves
 * (`GET /api/settings` databricks_host) and shared by every citation. null until it is read, and when it can't be: a
 * workspace object's citation then links nowhere (lib/safe-href citationLink).
 */
import { useEffect, useState } from "react"
import { getSettings } from "@/lib/api"
import { workspaceHostOf } from "@/lib/safe-href"

let read: Promise<string | null> | null = null
let known: string | null | undefined

function readHost(): Promise<string | null> {
  read ??= getSettings().then((s) => workspaceHostOf(s.databricks_host), () => null).then((host) => (known = host))
  return read
}

/** For tests: forget the host read, so the next use reads it again. */
export function resetWorkspaceHostForTests(): void {
  read = null
  known = undefined
}

export function useWorkspaceHost(): string | null {
  const [host, setHost] = useState<string | null>(known ?? null)
  useEffect(() => {
    let live = true
    void readHost().then((h) => { if (live) setHost(h) })
    return () => { live = false }
  }, [])
  return host
}
