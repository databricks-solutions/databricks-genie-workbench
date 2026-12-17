/**
 * UI-2 ("Scope is not its own thing. It's just a way to generate benchmarks."): a scope is the
 * input of one way to make a benchmark, so what it held is read beside the benchmark it produced, from the existing
 * scopes read (GET /scopes), joined on the benchmark's scope_id; no field is added. A scope saved but not generated
 * yet is a benchmark in waiting, listed with the benchmarks, so a draft is never lost. ScopeCovers.tsx draws it.
 */
import { listGenieOneEvalScopes } from "@/lib/api"
import { isScopeSummaryRow } from "@/lib/genie-one-eval-scope"
import { scopeBenchmarkId } from "@/lib/navigation"
import type { Benchmark, ScopeSummary } from "@/types"
import { useLoad, type Load } from "../results/useLoad"

// A 403 on this read only hides what it adds: the benchmarks themselves still show (their own read's gate decides).
const IGNORE_FORBIDDEN = () => undefined

/** The scopes read, its rows that are ScopeSummary rows; a load of its own beside the benchmarks'. A null key reads nothing. */
export function useScopeSources(key: string | null): [Load<ScopeSummary[]>, () => void] {
  const [load, retry] = useLoad(key, listGenieOneEvalScopes, IGNORE_FORBIDDEN)
  if (load.status !== "ready") return [load, retry]
  const rows: unknown = load.data
  return [{ status: "ready", data: Array.isArray(rows) ? rows.filter(isScopeSummaryRow) : [] }, retry]
}

/** A generated benchmark's scope row, by its scope_id; null for any other or one the read doesn't list. */
export function scopeOfBenchmark(rows: readonly ScopeSummary[], b: Pick<Benchmark, "scope_id">): ScopeSummary | null {
  return b.scope_id == null ? null : rows.find((r) => r.scope_id === b.scope_id) ?? null
}

/** The scopes saved but not generated yet, and not already a benchmark: each one a benchmark card in waiting. */
export function draftsOf(rows: readonly ScopeSummary[], benchmarks: readonly Pick<Benchmark, "benchmark_id" | "scope_id">[]): ScopeSummary[] {
  const ids = new Set(benchmarks.map((b) => b.benchmark_id))
  const scopes = new Set(benchmarks.map((b) => b.scope_id).filter((s): s is string => s != null))
  return rows.filter((r) => typeof r.benchmark_version !== "number" && !scopes.has(r.scope_id) && !ids.has(scopeBenchmarkId(r.scope_id)))
}
