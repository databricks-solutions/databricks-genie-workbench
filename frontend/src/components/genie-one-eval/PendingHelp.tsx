import { useEffect, useState } from "react"
import { TYPE } from "./v2/shell/visual-tokens"

/** Mount alongside the immediate busy label. Elapsed time is never evidence of success or failure. */
export function PendingHelp({ children }: { children: string }) {
  const [show, setShow] = useState(false)
  useEffect(() => {
    const id = setTimeout(() => setShow(true), 10_000)
    return () => clearTimeout(id)
  }, [])

  return show ? (
    <p className={`${TYPE.small} text-secondary`} role="status" data-testid="g1e-pending-help">{children}</p>
  ) : null
}
