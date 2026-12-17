/** The Benchmarks screens' words, apart from the components so tests and Home read the same text. */
import type { Benchmark, BenchmarkRecordItem, OriginCounts } from "@/types"

export const BENCHMARKS_TITLE = "Benchmarks"
export const OPEN_BENCHMARKS_TEXT = "Benchmarks"
// A scope is only the input of one way to make a benchmark, like Chat or a CSV.
export const NO_BENCHMARKS_TEXT = "No benchmarks yet: generate one from a scope, write one in Chat, or upload a CSV."
export const ASK_IN_CHAT_TEXT = "Ask in Chat"
export const UPLOAD_CSV_TEXT = "Upload a CSV"
export const GENERATE_FROM_SCOPE_TEXT = "Generate from a scope"
// BH-1 phase 1 (a BH-1 brief): Home's New benchmark and its fixes waiting.
export const NEW_BENCHMARK_TEXT = "New benchmark"
export const WRITE_IN_CHAT_TEXT = "Write in Chat"
/** The shared List or Cards toggle's key for this list (v2/shell/view-toggle). */
export const BENCHMARKS_VIEW_LIST = "benchmarks"
/** A scope saved but not generated yet is a benchmark in waiting; Continue opens the wizard on it. */
export const NOT_GENERATED_TEXT = "Not generated yet"
export const CONTINUE_TEXT = "Continue"
export const DRAFT_SOURCE_TEXT = "From a scope, saved"
/** SU-1 (home): held in place of the scopes not generated yet while their read is still on, so the
 * list doesn't gain its cards a few seconds after the benchmarks. */
export const DRAFTS_PENDING_TEXT = "Loading the scopes not generated yet"
export const DRAFTS_LOAD_ERROR_TEXT ="Couldn't read the benchmarks not generated yet, or what each generated one covers."
export const WHAT_IT_COVERS_TEXT = "What it covers"
export const GENERATE_NEW_VERSION_TEXT = "Generate a new version"
export const EDIT_WHAT_IT_COVERS_TEXT = "Edit what it covers"
export const COVERS_LOAD_ERROR_TEXT = "Couldn't read what this benchmark covers."
/** The scope's own version, which its benchmark's versions are generated from. */
export const coverVersionText = (scopeVersion: number): string => `Picked assets, version ${scopeVersion}`
/** "2 fixes waiting", "1 fix waiting"; NOT_RECORDED_TEXT with none recorded or none waiting. */
export function fixesWaitingCellText(n: number | null | undefined): string {
  return typeof n === "number" && n > 0 ? (n === 1 ? "1 fix waiting" : `${n} fixes waiting`) : NOT_RECORDED_TEXT
}
export const NO_VERSION_TEXT = "No version saved yet. Save questions from Chat into this benchmark."
export const NO_RUNS_TEXT = "No run of this version yet."
export const VERSION_RUN_GOING_TEXT = "A run of this version is going."
export const BENCHMARKS_LOAD_ERROR_TEXT = "Couldn't load the benchmarks."
/** The list's first read while the SQL warehouse starts (GET /benchmarks?runs=false's 503). */
export const WAREHOUSE_STARTING_TEXT = "Getting your benchmarks ready…"
export const WAREHOUSE_STARTING_DETAIL_TEXT =
  "Starting the SQL warehouse can take a few minutes. We'll check again automatically."
/** The cards' runs are read after the list (GET /benchmarks); these say each card's while they load or failed. */
export const CARD_RUNS_LOADING_LABEL = "Loading this benchmark's runs"
export const CARD_RUNS_FAILED_TEXT = "This benchmark's runs couldn't be loaded."
export const RUNS_BANNER_FAILED_TEXT = "Couldn't load the runs behind these benchmarks."
export const RUNS_LOAD_ERROR_TEXT = "Couldn't load this version's runs."
export const NOT_GRADED_TEXT = "Not graded"
export const GRADED_BY_YOU_TEXT = "Right, graded by you"
export const GRADED_BY_ANOTHER_TEXT = "Right, graded by another person"
/** Chat's words for a question graded Wrong and saved with its facts; Chat imports them. */
export const WRONG_GRADED_BY_YOU_TEXT = "Wrong, graded by you"
export const WRONG_GRADED_BY_ANOTHER_TEXT = "Wrong, graded by another person"
export const NOT_RECORDED_TEXT = "—"
/** why an authored version offers no Edit, by the editing's off reason. */
export const EDITING_OFF_TEXT: Readonly<Record<"generated" | "not_a_benchmark" | "unreadable", string>> = {
  generated: "Editing is off here: only an owner of this benchmark's scope can edit its ground truth.",
  not_a_benchmark: "Editing is off: this version isn't one this benchmark lists.",
  unreadable: "Editing is off for now: the benchmark couldn't be read. Open it again to retry.",
}
/** an authored version with no questions; Run stays off. */
export const NO_QUESTIONS_TEXT = "This version has no questions, so there's nothing to run."
/** a version's runs, cut at the read's limit. */
export const runsCappedText = (limit: number): string => `Showing the newest ${limit} runs.`

export const sourceText = (source: Benchmark["source"]): string => (source === "generated" ? "Generated from a scope" : "Authored")

export const versionsText = (latest: number | null): string => (latest == null ? "None yet" : String(latest))

export const versionLabel = (n: number): string => `Version ${n}`

/**
 * how a question came into a benchmark, the one map both benchmark screens' From
 * column reads: an authored benchmark's items (generated, chat, csv) and a generated one's (generated, real, and its
 * imported sets, which are CSV imports).
 */
export const ORIGIN_WORDS: Readonly<Record<"generated" | "real" | "chat" | "csv", string>> = {
  generated: "Generated", real: "A real question", chat: "Added in Chat", csv: "CSV import",
}
// The version counts' own words ("1 from Chat"), a count beside a source rather than a cell.
const ORIGIN_TEXT: Readonly<Record<BenchmarkRecordItem["origin"], string>> = { generated: "Generated", chat: "Chat", csv: "CSV" }

export const originText = (origin: BenchmarkRecordItem["origin"]): string => ORIGIN_WORDS[origin]

/** The latest version's questions by how they came in ("2 Chat · 1 CSV"), each nonzero origin once; a dash when the
 *  counts weren't recorded (a version saved before they were). */
export function originCountsText(counts: OriginCounts | null | undefined): string {
  if (counts == null) return NOT_RECORDED_TEXT
  const parts = (["chat", "csv", "generated"] as const)
    .filter((origin) => counts[origin] > 0)
    // Walk 3 (L3-50): "1 from Chat", never "1 Chat".
    .map((origin) => `${counts[origin]} ${origin === "generated" ? "generated" : `from ${ORIGIN_TEXT[origin]}`}`)
  if (!parts.length) return "No questions"
  // A curated version's items are generated; how many a person corrected is said beside, not added.
  const corrected = counts.corrected ?? 0
  return parts.join(" · ") + (corrected > 0 ? ` (${corrected} corrected)` : "")
}

/** The way to a generated benchmark's scope page, beside the drafts route's not-owner refusal. */
export const OPEN_SCOPE_BENCHMARK_TEXT = "Open the scope's Benchmark"
export const EDIT_GROUND_TRUTH_TEXT = "Edit the ground truth"
/** B1 (pre-walk review 2): an older version is read only; a save always starts from the newest (the drafts route). */
export function editNewestText(shown: string, newest: string): string {
  return `${shown} is read only. Edit the ground truth on the newest version, ${newest}.`
}

/** Who corrected a generated item, and when (its correction). */
export const correctedText = (by: string): string => `Corrected by ${by}`

/** Who graded the answer the version keeps. The app resolves no other person's name, so another grader reads as
 *  another person; a question no Right verdict kept was written by a person. */
export function gradedText(item: Pick<BenchmarkRecordItem, "graded_by" | "graded_by_you" | "saved_grade">): string {
  // the record's saved grade, the rule a run's reads, so a Wrong grade shows as Chat shows it.
  const grade = item.saved_grade
  if (grade?.verdict === "wrong") return grade.graded_by_you ? WRONG_GRADED_BY_YOU_TEXT : WRONG_GRADED_BY_ANOTHER_TEXT
  if (grade?.verdict === "right") return grade.graded_by_you ? GRADED_BY_YOU_TEXT : GRADED_BY_ANOTHER_TEXT
  if (!item.graded_by) return NOT_GRADED_TEXT  // a backend from before the saved grade: Right only, as before
  return item.graded_by_you ? GRADED_BY_YOU_TEXT : GRADED_BY_ANOTHER_TEXT
}
