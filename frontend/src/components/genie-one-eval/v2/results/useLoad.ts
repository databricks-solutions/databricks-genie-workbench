/**
 * One fetch's state for the v2 result screens: loading, a 501 (not in this
 * version), a failure kept for its retry, or the data. A 403 goes to the
 * page's no-access state. A null key loads nothing and stays loading.
 */
import { useCallback, useEffect, useLayoutEffect, useRef, useState } from "react"
import type { NotBuiltOr } from "@/lib/api"
import { isForbidden } from "@/lib/genie-one-eval"

export type Load<T> =
  | { status: "loading" }
  | { status: "not_built" }
  | { status: "error"; error: unknown }
  | { status: "ready"; data: T }

const LOADING = { status: "loading" } as const

export function useLoad<T>(
  key: string | null,
  fetcher: () => Promise<NotBuiltOr<T>>,
  onForbidden: () => void,
): [Load<T>, () => void] {
  const [attempt, setAttempt] = useState(0)
  const [state, setState] = useState<{ key: string; attempt: number; load: Load<T> } | null>(null)
  const latest = useRef(fetcher)
  useLayoutEffect(() => { latest.current = fetcher })
  useEffect(() => {
    if (key == null) return
    let live = true
    const settle = (load: Load<T>) => { if (live) setState({ key, attempt, load }) }
    latest.current().then(
      (result) => settle(result.built ? { status: "ready", data: result.data } : { status: "not_built" }),
      (error: unknown) => {
        if (live && isForbidden(error)) onForbidden()
        settle({ status: "error", error })
      },
    )
    return () => { live = false }
  }, [key, attempt, onForbidden])
  const retry = useCallback(() => setAttempt((n) => n + 1), [])
  const current = state != null && state.key === key && state.attempt === attempt ? state.load : LOADING
  return [current, retry]
}

/** A plain fetch as `NotBuiltOr`, for `useLoad`. */
export async function built<T>(request: Promise<T>): Promise<NotBuiltOr<T>> {
  return { built: true, data: await request }
}

// One fixed, code-only import per mounted route. A Suspense retry can hold an already
// downloaded page (and its first authorized reads) for another 300 ms. Keep the split
// and send stale chunk errors to the app boundary, independently of API access errors.
const noAccessCheck = () => undefined
export function usePageModule<T>(load: () => Promise<T>): T | null {
  const [page] = useLoad("page-module", () => built(load()), noAccessCheck)
  if (page.status === "error") throw page.error
  return page.status === "ready" ? page.data : null
}
