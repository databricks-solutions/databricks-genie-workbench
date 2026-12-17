/**
 * Run in progress (ux-spec Screen 4): the five stages, the counts in
 * asks, the time left, the live list, and what a stopped run says. A stop's
 * reason is put into words from `runs.error`'s named forms (the backend's
 * `shown_error`); anything else reads "an unexpected error", never as stored.
 */
import { HISTORY_ERROR_TEXT, HISTORY_STILL_REMOVING_TITLE, MLFLOW_STEP_WORDS } from "./genie-one-eval"
import { personText } from "./genie-one-eval-fixes"
import { arrowPtsText, headlinePct } from "./genie-one-eval-v2"
import type { EvalPhase, PhaseRunStatus, PhaseStatus, RecentAsk, RunMlflowStep, RunProgress, RunSummary } from "@/types"

export type StageKey = "prepare" | "clear_history" | "ask" | "grade" | "report"
export type StageState = "done" | "current" | "waiting" | "failed" | "stopped" | "skipped" | "unknown"

export interface Stage {
  key: StageKey
  label: string
  state: StageState
  note: string | null
}

export const WAITING_TEXT = "Waiting for the job to start (usually under a minute)"
export const LEAVE_TEXT = "You can leave this page. The run keeps going, and the scope's Home card shows its progress."
export const RESULTS_AFTER_TEXT = "Results appear when grading finishes."
export const ANOTHER_RUN_TEXT = "A run is already going for this identity."

/** The time left shows once this many asks (or, grading, questions) are done. */
export const TIME_LEFT_AFTER = 10

const PHASE_STATE: Readonly<Record<PhaseRunStatus, StageState>> = {
  succeeded: "done",
  running: "current",
  pending: "waiting",
  failed: "failed",
  cancelled: "stopped",
  skipped: "skipped",
}

const CURRENT_NOTE: Readonly<Record<EvalPhase, string>> = {
  prepare: "preparing",
  ask: "asking",
  grade: "checking answers",
  publish: "writing",
}

function phaseOf(p: Pick<RunProgress, "phases">, name: EvalPhase): PhaseStatus | null {
  return p.phases.find((ph) => ph.name === name) ?? null
}

function clockText(from: string | null, to: string | null): string | null {
  if (from == null || to == null) return null
  const s = Math.round((Date.parse(to) - Date.parse(from)) / 1000)
  if (!Number.isFinite(s) || s < 0) return null
  return `${Math.floor(s / 60)}:${String(s % 60).padStart(2, "0")}`
}

function phaseStage(p: Pick<RunProgress, "phases">, name: EvalPhase, key: StageKey, label: string): Stage {
  const ph = phaseOf(p, name)
  const state = PHASE_STATE[ph?.status ?? "pending"] ?? "waiting"
  const note = state === "current" ? CURRENT_NOTE[name] : name === "prepare" && state === "done" ? clockText(ph!.started_at, ph!.finished_at) : null
  return { key, label, state, note }
}

function clearStage(p: Pick<RunProgress, "phases" | "history">): Stage {
  const base = { key: "clear_history" as const, label: "Clear history" }
  const h = p.history
  if (h == null) {
    // Prepare finished without a record: never shown as cleared.
    return phaseOf(p, "prepare")?.status === "succeeded"
      ? { ...base, state: "unknown", note: "not recorded" }
      : { ...base, state: "waiting", note: null }
  }
  if (h.status === "skipped") return { ...base, state: "skipped", note: "turned off for this run" }
  if (h.status === "not_cleared") return { ...base, state: "failed", note: "couldn't clear" }
  const note = h.deleted == null ? "cleared" : h.deleted === 0 ? "nothing to delete" : `deleted ${h.deleted} old ${h.deleted === 1 ? "chat" : "chats"}`
  return { ...base, state: "done", note }
}

/** Prepare, Clear history, Ask Genie One, Grade, Report: Clear history shows, because it deletes the identity's earlier chats. */
export function progressStages(p: Pick<RunProgress, "phases" | "history">): Stage[] {
  return [
    phaseStage(p, "prepare", "prepare", "Prepare"),
    clearStage(p),
    phaseStage(p, "ask", "ask", "Ask Genie One"),
    phaseStage(p, "grade", "grade", "Grade"),
    phaseStage(p, "publish", "report", "Report"),
  ]
}

/** One unit throughout: asks (questions × repeats). `asks_done` counts the failed ones too. */
export function askCounts(p: Pick<RunProgress, "asks_done" | "asks_total" | "asks_failed">): { done: number; total: number | null; answered: number; failed: number } {
  return { done: p.asks_done, total: p.asks_total, answered: Math.max(0, p.asks_done - p.asks_failed), failed: p.asks_failed }
}

function leftText(startedAt: string | null, done: number, total: number | null, now: number): string | null {
  if (startedAt == null || total == null || done < TIME_LEFT_AFTER || done >= total) return null
  const spent = now - Date.parse(startedAt)
  if (!Number.isFinite(spent) || spent <= 0) return null
  const minutes = Math.max(1, Math.ceil((spent / done) * (total - done) / 60_000))
  return `about ${minutes} min left`
}

/**
 * "about 13 min left", at this run's own pace in its current phase: asks while
 * asking, questions while grading. Hidden until 10 are done, and otherwise.
 */
export function timeLeftText(p: Pick<RunProgress, "phase" | "phases" | "asks_done" | "asks_total" | "graded" | "questions_total">, now: number): string | null {
  if (p.phase === "ask") return leftText(phaseOf(p, "ask")?.started_at ?? null, p.asks_done, p.asks_total, now)
  if (p.phase === "grade") return leftText(phaseOf(p, "grade")?.started_at ?? null, p.graded, p.questions_total, now)
  return null
}

/** "6 min elapsed"; null when the start doesn't parse. */
export function elapsedText(startedAt: string, now: number): string | null {
  const ms = now - Date.parse(startedAt)
  if (!Number.isFinite(ms) || ms < 0) return null
  const minutes = Math.floor(ms / 60_000)
  if (minutes < 1) return "under 1 min elapsed"
  if (minutes < 60) return `${minutes} min elapsed`
  // Hours past the hour, days past two days; never thousands of minutes.
  if (minutes < 48 * 60) return `${Math.floor(minutes / 60)} h ${minutes % 60} min elapsed`
  const days = Math.floor(minutes / (24 * 60))
  return `${days} days elapsed`
}

const ASK_WORDS: Readonly<Record<RecentAsk["status"], { icon: "✓" | "⚠" | "✕"; text: string }>> = {
  completed: { icon: "✓", text: "answered" },
  incomplete: { icon: "⚠", text: "didn't finish" },
  failed: { icon: "✕", text: "failed" },
  error: { icon: "✕", text: "failed" },
}

/** A live row: what happened to the ask and how long it took, a graded tick, never a verdict. */
export function liveAskText(ask: RecentAsk, repeats: number): { icon: "✓" | "⚠" | "✕"; text: string } {
  const words = ASK_WORDS[ask.status] ?? ASK_WORDS.error
  const parts = [words.text]
  if (ask.latency_ms != null && ask.latency_ms >= 0) parts.push(`${Math.round(ask.latency_ms / 1000)} s`)
  if (ask.graded) parts.push("graded")
  if (repeats > 1) parts.push(`repeat ${ask.repeat}`)
  return { icon: words.icon, text: parts.join(" · ") }
}

// runs.error's named forms, as the backend's `shown_error` gives them (uc 1.11, 1.12, 1.19).
const RETEST_WORDS: Readonly<Record<string, string>> = {
  record_invalid: "the retest's record couldn't be read",
  not_target: "the question set isn't the kind a retest asks",
  version_changed: "the question set changed since the fix's run, so the retest can't compare",
  question_missing: "a question the fix covers is no longer in the question set",
  must_never_break_kind: "the must-never-break set isn't a must-never-break kind",
  must_never_break_empty: "the must-never-break set has no questions",
  question_in_both: "a question is both one the fix covers and one that must never break",
  no_experiment_folder: "a retest needs an experiment folder, and none is set",
  not_a_dataset: "a retest needs an evaluation dataset, and the question set isn't one",
  other_identity: "the fix's run answered as another identity",
}
const HISTORY_WORDS = "couldn't clear the asking group's Genie One history"
const SINGLE_ATTEMPT_WORDS: Readonly<Record<string, string>> = {
  "single_attempt: phase repair or out-of-order delivery refused": "a step was repeated or started out of order",
  "single_attempt: persona scope missing": "the scope for checking personas is missing",
  "single_attempt: persona registry unreadable": "the run couldn't check which personas are in scope",
  "single_attempt: trace repair refused": "the run can't replace an existing trace",
  "single_attempt: repeat or conversation refused": "the run can't repeat a question or continue an earlier conversation",
}
// uc 1.26, 1.28: a run over a generated benchmark version whose items or summary can't name one scope and its rules.
const BENCHMARK_ITEMS_WORDS: Readonly<Record<string, string>> = {
  item_not_found: "a question in the benchmark isn't in its stored version any more",
  scope_disagrees: "the benchmark's questions come from more than one scope",
  scope_version_disagrees: "the benchmark's questions come from more than one version of the scope",
  scope_key_mismatch: "the benchmark's questions belong to a different scope than its name says",
  calculation_mismatch: "the saved calculation couldn’t be confirmed for this version. Ask the benchmark owner to review the ground truth",
  incomplete_publication: "this version doesn’t match the saved list of questions. Ask the benchmark owner to check that the version finished saving",
  listed_twice: "this benchmark version contains two different questions with the same ID. Ask the owner to check the benchmark",
  summary_unreadable: "the benchmark version's generation record couldn't be read, so its rubric rules aren't known",
  nothing_ready: "every question in the benchmark is waiting for your approval or was rejected, so there's nothing to ask",  // uc 1.31
  context_unreadable: "an asset's description couldn't be read when the run started, so its questions couldn't be checked for leaks",  // uc 1.32
}

// a run whose job run ended while its row read running; the backend's
// genie_one_eval_jobs.JOB_END_WORDS, read from the Jobs API's states.
const JOB_END_WORDS: Readonly<Record<string, string>> = {
  timed_out: "it ran past the job's time limit",
  cancelled: "the job was cancelled in Databricks",
  failed: "the job's task failed without recording why",
  internal_error: "Databricks Jobs hit an internal error",
  unrecorded: "the job ended without recording the run's result",
}

/** The words for the part after `<phase>: `, or null outside the grammar. */
function reasonWords(phase: string, rest: string): string | null {
  const cls = /^[A-Z][A-Za-z]{0,63}$/
  if (phase === "start") return cls.test(rest) ? `the job couldn't start (${rest})` : null
  let m: RegExpMatchArray | null
  if ((m = rest.match(/^mlflow_unavailable:(\S+) [A-Z][A-Za-z]{0,63}$/))) {
    return Object.hasOwn(MLFLOW_STEP_WORDS, m[1]) ? `MLflow wasn't available while ${MLFLOW_STEP_WORDS[m[1] as RunMlflowStep]}` : null
  }
  if ((m = rest.match(/^genie_one_history (\S+)$/))) return Object.hasOwn(HISTORY_ERROR_TEXT, m[1]) ? HISTORY_WORDS : null
  if (rest === "genie_one_mcp missing") return "the asking group can't use Genie One's MCP server"
  // 5.2 (uc 1.39): the run's pinned time zone and warehouse
  if (rest === "user_timezone scope_unreadable") return "the scope's time zone couldn't be read, so relative dates couldn't be pinned"
  if (rest === "user_timezone unrecorded") return "the run was started before time zones were recorded, so it can't be asked with a pinned zone; start it again"
  if (rest === "warehouse_id unusable") return "the asking group can't use the run's SQL warehouse"
  if (rest === "run_in_progress") return "another run on the same identity was still running, so their asks would have overlapped"
  if (rest === "runs_unread") return "the identity's other runs couldn't be read, so an overlapping run couldn't be ruled out"
  if (Object.hasOwn(SINGLE_ATTEMPT_WORDS, rest)) return SINGLE_ATTEMPT_WORDS[rest]
  if ((m = rest.match(/^retest (\S+)$/))) return Object.hasOwn(RETEST_WORDS, m[1]) ? RETEST_WORDS[m[1]] : null
  if ((m = rest.match(/^benchmark_items (\S+)$/))) return Object.hasOwn(BENCHMARK_ITEMS_WORDS, m[1]) ? BENCHMARK_ITEMS_WORDS[m[1]] : null
  if (/^all [0-9]+ repeats errored$/.test(rest)) return "every ask failed"
  if (Object.hasOwn(JOB_END_WORDS, rest)) return JOB_END_WORDS[rest]  // The job ended, the run never wrote why
  if (cls.test(rest)) return `an unexpected error (${rest})`
  return null
}

const PHASES = new Set(["prepare", "ask", "grade", "publish", "start"])

function phaseOfError(error: string | null): string | null {
  const phase = error?.split(": ", 1)[0]
  return phase != null && PHASES.has(phase) && error!.startsWith(`${phase}: `) ? phase : null
}

/** A stop's reason in words: a named form as words; anything else "an unexpected error", never as stored. */
export function runErrorWords(error: string | null): string {
  const phase = phaseOfError(error)
  if (phase == null) return "an unexpected error"
  return reasonWords(phase, error!.slice(phase.length + 2)) ?? "an unexpected error"
}

export interface StopText {
  title: string
  /** The reason's longer text (clearing history), or null. */
  detail: string | null
  /** A stopped run offers Run again; a cancelled one doesn't need it. */
  runAgain: boolean
}

type StopInput = Pick<RunProgress, "status"> & {
  error?: string | null
  /** Null when the counts couldn't be read: then the text names none. */
  asks_done: number | null
  asks_total: number | null
  graded: number | null
}

function asksAt(done: number, total: number | null): string {
  return total != null ? `at ${done} of ${total} asks` : `after ${done} asks`
}

function cancelledText(p: StopInput, me: string | null): string {
  const caller = p.error?.match(/^cancel: ([A-Za-z0-9._%+@-]{1,254})(?: \(after .+\))?$/s)?.[1]
  // A job run cancelled in Databricks, not through the app, reads '<phase>: cancelled'.
  const inJobs = phaseOfError(p.error ?? null) != null && p.error!.endsWith(": cancelled")
  const by = caller != null && caller !== "unrecognised" && caller !== "unknown" ? ` by ${personText(caller, me)}`
    : inJobs ? " in Databricks" : ""
  if (p.asks_done == null) return `Cancelled${by}.`
  const graded = p.graded == null ? "" : p.graded > 0 ? " No results were published." : " Nothing was graded."
  return `Cancelled${by} ${asksAt(p.asks_done, p.asks_total)}.${graded}`
}

/** What a stopped run says (ux-spec Screen 4's states); null while it's going or once it finished. */
export function stopTextOf(p: StopInput, me: string | null): StopText | null {
  if (p.status === "cancelled") return { title: cancelledText(p, me), detail: null, runAgain: false }
  if (p.status !== "failed") return null
  const error = p.error ?? null
  const history = error?.match(/^prepare: genie_one_history (\w+)$/)?.[1]
  if (history != null && Object.hasOwn(HISTORY_ERROR_TEXT, history)) {
    return {
      title: history === "delete_failed"
        ? HISTORY_STILL_REMOVING_TITLE  // The listing's lag, said as what happened; Run again can work
        : "Stopped before asking: couldn't delete the asking group's earlier chats. Nothing was asked, so nothing is wrong yet.",
      detail: HISTORY_ERROR_TEXT[history],
      runAgain: true,
    }
  }
  const reason = runErrorWords(error)
  const phase = phaseOfError(error)
  if (phase && error?.startsWith(`${phase}: single_attempt: `)) {
    return {
      title: `Stopped: ${reason}.`,
      detail: "This run allows one attempt. Check the original job and its recorded results before taking further action.",
      runAgain: false,
    }
  }
  const before = phase === "prepare" || phase === "start" || (phase == null && p.asks_done === 0)
  let title: string
  if (before) title = `Stopped before asking: ${reason}. Nothing was asked.`
  else if (phase === "grade") title = `Stopped while grading: ${reason}.`
  else if (phase === "publish") title = `Stopped while writing the report: ${reason}.`
  else if (p.asks_done != null) title = `Stopped ${asksAt(p.asks_done, p.asks_total)}: ${reason}.`
  else title = phase === "ask" ? `Stopped while asking: ${reason}.` : `Stopped: ${reason}.`
  return { title, detail: null, runAgain: true }
}

/** "Run finished · Answer accuracy 70% (▼ 6 pts)", or just "Run finished" with no figure. */
export function doneText(run: Pick<RunSummary, "status" | "headline">, points: number | null): string {
  const head = run.status === "partial" ? "Run finished, partly" : "Run finished"
  const pct = run.headline == null ? null : headlinePct(run.headline)
  if (pct == null) return head
  return `${head} · Answer accuracy ${pct}%${points != null ? ` (${arrowPtsText(points)})` : ""}`
}

/** The newest queued or running run: an install asks as one identity, so any run going holds the Run buttons. */
export function anotherRunGoing(runs: readonly RunSummary[]): RunSummary | null {
  const going = runs.filter((r) => r.status === "queued" || r.status === "running")
  return going.sort((a, b) => Date.parse(b.started_at) - Date.parse(a.started_at))[0] ?? null
}
