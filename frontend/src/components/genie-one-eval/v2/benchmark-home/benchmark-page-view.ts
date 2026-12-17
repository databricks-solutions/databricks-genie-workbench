/**
 * BH-1 phase 1 (a BH-1 brief): the benchmark page's words and rules, apart from its components.
 * One shape per benchmark, from the one reader (GET /benchmarks): where its questions came from, which tabs it has,
 * and the benchmark an old `?set=<ref>` link names.
 */
import type { BenchmarkTab } from "@/lib/navigation"
import { BENCHMARK_TABS } from "@/lib/navigation"
import type { Benchmark } from "@/types"

export const BENCHMARK_TAB_LABEL: Readonly<Record<BenchmarkTab, string>> = {
  overview: "Overview", questions: "Questions", runs: "Runs", fixes: "Fixes", coverage: "Coverage", settings: "Settings",
}
export const BENCHMARK_NOT_FOUND_TEXT = "This benchmark isn't listed any more. Benchmarks lists every benchmark there is."
export const ADD_QUESTIONS_TEXT = "Add questions"
export const GENERATE_TEXT = "Generate from a scope"
export const WRITE_IN_CHAT_TEXT = "Write in Chat"
export const UPLOAD_CSV_TEXT = "Upload a CSV"
// A scope is the input of a benchmark, not a place; its settings are reached from the benchmark.
export const OPEN_SCOPE_TEXT = "Scope settings"
export const IMPORTED_QUESTIONS_TEXT = "This benchmark's questions are the question set's own file, imported as it is; runs read it whole."
export const NO_VERSION_YET_TEXT = "No version saved yet: add questions to start one."

const KIND_WORDS: Readonly<Record<string, string>> = { target: "target", must_never_break: "must never break" }

/** Where its questions came from, as Home and its page label it. */
export function originText(b: Pick<Benchmark, "origin" | "source" | "name" | "kind">): string {
  const origin = b.origin ?? (b.source === "generated" ? "generated" : b.source === "imported" ? "imported" : "chat")
  if (origin === "generated") return `Generated from ${b.name}`
  if (origin === "upload") return "Uploaded"
  if (origin === "imported") return b.kind ? `Imported (${KIND_WORDS[b.kind] ?? b.kind})` : "Imported"
  return "Written in Chat"
}

/** Its tabs: Coverage only with a scope. */
export function tabsOf(b: Pick<Benchmark, "scope_id">): readonly BenchmarkTab[] {
  return BENCHMARK_TABS.filter((t) => t !== "coverage" || b.scope_id != null)
}

/** A benchmark version's dataset, `<catalog>.<schema>.benchmark_<key>__b<N>` (mlflow_conventions 1.7). */
const BENCHMARK_REF = /\.benchmark_([a-z0-9_]{1,64})__b([1-9][0-9]*)$/

/**
 * What an old `?set=<ref>` link opens: the imported set whose ref it is (shown here), or the benchmark whose version's
 * dataset it names (opened at its own page); null when no listed benchmark is it.
 */
export function benchmarkOfRef(list: readonly Benchmark[], ref: string): { shown: Benchmark } | { open: string } | null {
  const own = list.find((b) => b.question_set_ref === ref)
  if (own?.source === "imported") return { shown: own }
  if (own) return { open: own.benchmark_id }
  const key = BENCHMARK_REF.exec(ref)?.[1]
  return key && list.some((b) => b.benchmark_id === key) ? { open: key } : null
}
