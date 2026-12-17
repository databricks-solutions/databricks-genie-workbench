/**
 * The Generating band's words (and 13.10's Generating state): a
 * generate run's progress (benchmark.yaml 1.16 GenerateProgress) and, when it
 * stopped, why, from benchmark.yaml §8's generate_errors in plain words; and,
 * in New scope's step 4, what the finished run made (GenerateSummary).
 */
import type { GenerateProgress, GenerateRun, GenerateSummary } from "@/types"
import { knownKeyWordOf } from "./answer-key"
import type { AnswerKeyWord } from "./answer-key"
import { setAsideReasonsOf } from "./benchmark-view"
import { phaseErrorWords } from "./generate-errors"
import type { SetAsideReasons } from "./benchmark-view"
import type { ReviewSections } from "@/lib/genie-one-eval-review"

export const GENERATING_TEXT = "Creating questions…"
export const LEAVE_PAGE_TEXT = "You can leave and return from Benchmarks."
/** api 1.56: the job run's page, linked (never its number). */
export const JOB_RUN_TEXT = "Open the job run ↗"
export const GENERATED_KEPT_TEXT = "Generated questions are kept."
export const EVERY_SET_ASIDE_TEXT = "All questions were set aside. Check the reasons before trying again."
export const ADJUST_PLAN_TEXT = "Adjust the plan"
export const SHOW_SET_ASIDE_TEXT = "Show what was set aside"
export const SEE_BENCHMARK_TEXT = "See them in the Benchmark"
// Lane M24h (3 L3-23): the same number the band's first line names, never "N more" beside it.
export const setAsideMoreText = (n: number) => `${n} set aside`

export const isGenerating = (run: Pick<GenerateRun, "status">) => run.status === "queued" || run.status === "running"

export function writtenVersionOf({ benchmark_version: version }: Pick<GenerateRun, "benchmark_version">) {
  return version != null && Number.isSafeInteger(version) && version > 0 ? version : null
}

const leftText = (seconds: number) => (seconds < 60 ? "under a minute left" : `about ${Math.round(seconds / 60)} min left`)

export function isProgress(p: GenerateProgress | null | undefined): p is GenerateProgress {
  return p != null && [p.generated, p.planned, p.ready, p.set_aside].every(isCount) && p.planned > 0
    && p.generated <= p.planned && p.ready + p.set_aside === p.generated
}

export function generatingText(progress: GenerateProgress | null | undefined, stale = false): string {
  if (!isProgress(progress)) return GENERATING_TEXT
  const left = !stale && isCount(progress.seconds_left) ? ` · ${leftText(progress.seconds_left)}` : ""
  return `Generating ${progress.generated} of ${progress.planned} · ${progress.ready} kept · ${progress.set_aside} set aside${left}`
}

export const STOP_REASON_TEXT: Readonly<Record<string, string>> = {
  scope_too_large: "the scope has too many assets",
  no_experiment_folder: "the MLflow experiment folder isn't set up",
  prompt_registry_unavailable: "the prompt registry couldn't be read",
  prompt_mismatch: "a prompt doesn't match its pinned version",
  no_cells: "the plan has no questions to build",
  over_cost_cap: "it would cost more than the scope's cap",
  model_call_cap: "the scope's model-call cap",
  no_llm_endpoint: "no model endpoint is set up",
  round_trip_model_missing: "the second model that checks answers isn't set up",
  none_qualified: "no question passed the checks",
  // Pre-walk 4.11: the planner's two other refusals (scope 1.2's NOT_PLANNABLE), in words.
  scope_empty: "the scope has no domain or asset to ask about",
  semantics_missing: "an asset's columns couldn't be read",
  module_unavailable: "a step isn't available yet",
  phase_error: "a step failed",
}
export const CANCELLED_TEXT = "it was cancelled"
export const UNKNOWN_STOP_TEXT = "something went wrong"

/** The reason code: progress's `stop_reason`, else the code in the run's `error` ("<phase>: <code> <ErrorClass>"). */
export const stopCodeOf = (run: Pick<GenerateRun, "error" | "progress">): string | null =>
  run.progress?.stop_reason ?? run.error?.split(":", 2)[1]?.trim().split(/\s+/, 1)[0] ?? null

export function stopReasonOf(run: Pick<GenerateRun, "status" | "error" | "progress">): string {
  const code = stopCodeOf(run)
  // A step's failure names the step and why, the store's refusal or the error class, in words.
  if (code === "phase_error") return phaseErrorWords(run.error) ?? STOP_REASON_TEXT.phase_error
  if (code != null && Object.hasOwn(STOP_REASON_TEXT, code)) return STOP_REASON_TEXT[code]
  return run.status === "cancelled" ? CANCELLED_TEXT : UNKNOWN_STOP_TEXT
}

/** The run-time stop at the scope's model-call cap. The cap's own number isn't on the run, so the band names no N. */
export const MODEL_CALL_CAP_TEXT = "Generation stopped at the scope's model-call cap. The questions that qualified are kept."

/** A run stopped by the model-call cap: it ends partial, with what qualified kept, so the band names it apart. */
export const isModelCallCap = (run: Pick<GenerateRun, "error" | "progress">) => stopCodeOf(run) === "model_call_cap"

export const stoppedText = (run: Pick<GenerateRun, "status" | "error" | "progress">) =>
  isModelCallCap(run) ? MODEL_CALL_CAP_TEXT : `Generation stopped: ${stopReasonOf(run)}.`

export const NONE_CHECKED_TEXT = "No questions could be checked"
/** the scope's generate run couldn't be read (not "no run yet"). */
export const GENERATE_READ_ERROR_TEXT = "Couldn’t confirm generation progress. Check again before starting another generation."

/** A finished run that kept no question: every one was set aside (the band's none-checked state). */
export function everySetAside(run: Pick<GenerateRun, "status" | "error" | "progress" | "summary">): boolean {
  const stopped = run.status === "failed" || run.status === "cancelled" || isModelCallCap(run)
  return (stopped && stopCodeOf(run) === "none_qualified") ||
    (!stopped && run.summary?.qualified === 0 && run.summary.carried?.count === 0)
}

/** Pre-walk 4.10: the Certified-or-Defined line names its total, the kept questions (not the generated ones). */
export const strongOfKeptText = (strong: number, kept: number, percent: string) =>
  `${strong} of ${kept} kept (${percent}) are Certified or Defined`
/**
 * The band's count of the questions the version holds (qualified plus carried). "Kept", never "ready": the review's
 * Ready to run section is its own count (walk item 4, decision 4), which the band doesn't read.
 */
export const keptText = (n: number) => `✓ ${n} ${n === 1 ? "question" : "questions"} kept`
export const heldOutText = (h: number) => `${h} held out to check fixes fairly`

/** The band once the review list has loaded: the review's own section counts, never re-derived here (approved mock). */
export function generatedReviewText(s: ReviewSections, setAsideTotal = 0): string {
  // Lane M24h (3 L3-23): one count. Set aside is every question the run set aside (its summary), of which the
  // review lists some; generated is what's kept plus all of them, as the Benchmark counts.
  const listed = s.setAside > 0 && s.setAside < setAsideTotal ? ` (${s.setAside} listed)` : ""
  const rejected = s.rejected > 0 ? ` · ${s.rejected} rejected` : ""
  return `${s.ready} ready · ${s.needsApproval} ${s.needsApproval === 1 ? "needs" : "need"} approval · ${setAsideTotal} set aside${listed}${rejected}`
}

const isCount = (n: unknown): n is number => typeof n === "number" && Number.isSafeInteger(n) && n >= 0

export const carriedText = (carried: number, fresh: number) => `${carried} carried, ${fresh} new`

export interface GeneratedFigures {
  /** The version's size: this run's qualified items plus the carried ones (benchmark 1.23), as the Benchmark counts. */
  ready: number | null
  /** Carried from the version before; null when the summary doesn't say (before benchmark 1.23). */
  carried: number | null
  fresh: number | null
  words: Readonly<Record<AnswerKeyWord, number>> | null
  /** Certified or Defined, the headline's levels. */
  heldOut: number | null
  setAside: SetAsideReasons
  setAsideTotal: number | null
}

/** AC-WI-UX2-11.8's done line from a finished run's summary: its qualified questions by level, and what was set aside. */
export function generatedFiguresOf(summary: GenerateSummary): GeneratedFigures {
  const words: Record<AnswerKeyWord, number> = { certified: 0, defined: 0, inferred: 0, handoff: 0, not_scored: 0 }
  const carried = summary.carried
  const fresh = isCount(summary.qualified) ? summary.qualified : null
  const total = fresh != null && isCount(carried?.count) ? fresh + carried.count : null
  const size = isCount(total) ? total : null
  const setAside = setAsideReasonsOf({ summary }, [])
  const excluded = summary.excluded_by_reason
  const setAsideKnown = excluded != null && typeof excluded === "object" && !Array.isArray(excluded)
    && Object.values(excluded).every(isCount) && isCount(setAside.total)
  let known = true
  for (const split of [summary.strength_split, carried?.strength_split]) {
    for (const [strength, n] of Object.entries(split ?? {})) {
      const word = knownKeyWordOf(strength)
      if (word == null || !isCount(n)) known = false
      else words[word] += n
    }
  }
  return {
    ready: size,
    carried: carried && isCount(carried.count) ? carried.count : null,
    fresh,
    words: known && Object.values(words).reduce((sum, n) => sum + n, 0) === size ? words : null,
    heldOut: size != null && isCount(summary.holdout_count) && summary.holdout_count <= size ? summary.holdout_count : null,
    setAside,
    setAsideTotal: setAsideKnown ? setAside.total : null,
  }
}
