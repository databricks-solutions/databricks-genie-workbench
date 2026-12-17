/**
 * While the SQL warehouse starts, the Benchmarks list's first read answers 503 warehouse_starting at
 * once (GET /benchmarks?runs=false) instead of waiting inside the request. This reads it again after its Retry-After,
 * until the warehouse runs, and says the warehouse is starting the whole time: through each wait and each read again,
 * never a flash back to the plain loading state, and never the generic "Request timed out".
 */
import { useEffect, useState } from "react"
import { isWarehouseStarting } from "@/lib/api"
import type { Load } from "../results/useLoad"

/** True while the read waits on a starting warehouse (from its first 503 until the read answers otherwise). */
export function useWarehouseWait<T>(load: Load<T>, retry: () => void): boolean {
  const wait = load.status === "error" ? isWarehouseStarting(load.error) : null
  const [starting, setStarting] = useState(false)
  // A read again after a 503 is loading: it stays "starting" until it answers.
  const now = wait != null || (load.status === "loading" && starting)
  if (now !== starting) setStarting(now)
  useEffect(() => {
    if (wait == null) return
    const timer = setTimeout(retry, wait * 1000)
    return () => clearTimeout(timer)
  }, [load, wait, retry])
  return now
}
