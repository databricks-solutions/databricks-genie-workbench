import { useCallback, useEffect, useRef, useState } from "react"

/** How long a copy button shows "Copied" before it reverts. */
export const COPIED_FLAG_MS = 2000

/**
 * A copied flag for copy buttons: `markCopied()` sets it true, and it reverts
 * to false COPIED_FLAG_MS later. A second call restarts the wait. The pending
 * timer is cleared on unmount, so no state update lands after the component is gone.
 */
export function useCopiedFlag(): [copied: boolean, markCopied: () => void] {
  const [copied, setCopied] = useState(false)
  const timer = useRef<ReturnType<typeof setTimeout> | null>(null)

  useEffect(() => () => {
    if (timer.current !== null) clearTimeout(timer.current)
  }, [])

  const markCopied = useCallback(() => {
    setCopied(true)
    if (timer.current !== null) clearTimeout(timer.current)
    timer.current = setTimeout(() => {
      timer.current = null
      setCopied(false)
    }, COPIED_FLAG_MS)
  }, [])

  return [copied, markCopied]
}
