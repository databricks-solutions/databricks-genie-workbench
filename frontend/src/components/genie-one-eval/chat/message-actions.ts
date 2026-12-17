/** Which button a finished step of the agent's offers in its message, read from the tool's own result. */
import type { ChatItem } from "@/components/agent-runtime/rounds"
import { isTerminalStatus } from "@/lib/genie-one-eval"
import { benchmarkCrumbLabel, runLabel, setNameOfRun } from "@/lib/genie-one-eval-v2"
import type { EvalRunStatus, QuestionSetInfo, RunSummary } from "@/types"

export type MessageAction =
  /** Older history can lack a binding. Show its proposal, never apply it to the current draft. */
  | { action: "save"; draftId?: string; revision?: number }
  | { action: "run"; draftId?: string; revision?: number; questionSetRef: string | null }
  | { action: "open_run"; runId: string }
  | { action: "mark_applied" | "retest"; runId: string; fixId: string }
  /** Chat 3 (CH2): the live answer card for one draft question (offer_try). */
  | { action: "try_question"; draftId: string; questionId: string; question: string }
  /** C3W6: a finished run's answers, each with the user's own buttons (run_results; one question when it named one). */
  | { action: "run_answers"; runId: string; questionId: string | null }
  /** chat-3ac (lane M18 finding 2): the writes the person presses, never the agent: a removal, and many adds at once. */
  | { action: "remove_question"; draftId: string; revision?: number; questionId: string; question: string }
  | { action: "add_questions"; draftId: string; revision?: number; questions: { question: string; expected_answer?: string }[] }

const obj = (v: unknown): Record<string, unknown> | null =>
  v != null && typeof v === "object" && !Array.isArray(v) ? (v as Record<string, unknown>) : null
const str = (v: unknown): string | null => (typeof v === "string" && v.trim() !== "" ? v : null)

/** A refusal or warning remains visible as activity, never permission to act. */
export function actionableResult(value: unknown) {
  const result = obj(value)
  if (!result || "error" in result || "refused" in result || "warning" in result) return null
  if ("confirm" in result && "offered" in result) return null
  return result
}

/** A benchmark's stored dataset name and ID aren't its display name. Use the run page's fallback. */
export function messageRunLabel(run: RunSummary, sets: readonly QuestionSetInfo[] | null = null) {
  const name = benchmarkCrumbLabel({
    benchmarked: !!run.benchmark_id || run.benchmark_version != null,
    version: run.benchmark_version, setName: setNameOfRun(sets, run),
  })
  return `${name} · ${runLabel(run.started_at)}`
}

/** The button a finished step offers; a refusal (an error result) or a step still running offers none, and stays a step. */
export function messageActionOf(item: ChatItem): MessageAction | null {
  if (item.role !== "tool" || item.open) return null
  const result = actionableResult(item.result)
  if (!result) return null
  const confirm = actionableResult(result.confirm)
  const draftId = str(confirm?.draft_id)
  const revision = confirm?.revision
  if (revision !== undefined && (typeof revision !== "number" || !Number.isSafeInteger(revision) || revision < 1)) return null
  if (item.tool === "ask_to_save" || item.tool === "ask_to_run") {
    const binding = { draftId: draftId ?? undefined, revision }
    if (item.tool === "ask_to_save" && confirm?.action === "save") return { action: "save", ...binding }
    if (item.tool === "ask_to_run" && confirm?.action === "run") return { action: "run", ...binding, questionSetRef: str(confirm.question_set_ref) }
    return null
  }
  if (item.tool === "run_results") {
    const runId = str(result.run_id)
    if (!runId || !isTerminalStatus(result.status as EvalRunStatus) || !Array.isArray(result.questions)) return null
    // A step read back on reload has no args: a result about one question names it.
    const only = result.questions.length === 1 ? str(obj(result.questions[0])?.question_id) : null
    return { action: "run_answers", runId, questionId: str(item.args?.question_id) ?? (item.args && Object.keys(item.args).length ? null : only) }
  }
  // chat-3ac: a removal, or many questions at once, is a card the person presses.
  if (item.tool === "remove_question") {
    const questionId = str(confirm?.question_id)
    const question = str(confirm?.question)
    return confirm?.action === "remove_question" && draftId && questionId && question
      ? { action: "remove_question", draftId, revision, questionId, question } : null
  }
  if (item.tool === "add_questions" && confirm) {
    if (confirm.action !== "add_questions" || !draftId || !Array.isArray(confirm.questions) || !confirm.questions.length) return null
    // Dropping an unreadable row would ask the person to approve a different batch.
    const questions = []
    for (const row of confirm.questions) {
      const q = obj(row)
      const question = str(q?.question)
      const answer = q?.expected_answer
      if (!question || (answer != null && typeof answer !== "string")) return null
      questions.push(answer ? { question, expected_answer: answer } : { question })
    }
    return { action: "add_questions", draftId, revision, questions }
  }
  // chat-3t: add_questions offers the first new question's live card itself, as offer_try does.
  if (item.tool === "offer_try" || item.tool === "add_questions") {
    const offered = actionableResult(result.offered)
    const draftId = str(offered?.draft_id)
    const questionId = str(offered?.question_id)
    const question = str(offered?.question)
    return offered?.action === "try_question" && draftId && questionId && question
      ? { action: "try_question", draftId, questionId, question } : null
  }
  if (item.tool !== "offer_action") return null
  const offered = actionableResult(result.offered)
  const runId = str(offered?.run_id)
  if (!offered || !runId) return null
  if (offered.action === "open_run") return { action: "open_run", runId }
  const fixId = str(offered.fix_id)
  if ((offered.action === "mark_applied" || offered.action === "retest") && fixId) return { action: offered.action, runId, fixId }
  return null
}
