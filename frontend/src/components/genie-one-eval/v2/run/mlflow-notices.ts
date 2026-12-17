/**
 * The plain words for a run's MLflow issues (api, RunDetail.mlflow_issues): why the AI judges couldn't read a
 * run's answers, and the one next step. The words come from the closed step and reason names; a recorded entry that isn't
 * one of them shows nothing, never its raw text.
 */
import type { MlflowIssue } from "@/types"

const NOT_LANDED = "not_landed"
const NOT_IN_SYNC = "not_in_sync"

/** The plain-words notices for a run's known MLflow issues, in order. Empty when none is one the run page names. */
export function mlflowNotices(issues: MlflowIssue[]): string[] {
  const out: string[] = []
  for (const issue of issues) {
    const n = issue.count ?? 0
    const reason = issue.reason ?? ""
    if (issue.step === "grade.trace_rebuild" && reason === NOT_LANDED) {
      out.push(`AI judges couldn't read ${n} ${n === 1 ? "answer" : "answers"}: their traces never reached the trace store. Check the trace-store row in Setup.`)
    } else if (issue.step === "grade.trace_rebuild" && reason.startsWith(NOT_IN_SYNC)) {
      out.push(`AI judges couldn't read ${n} ${n === 1 ? "answer" : "answers"}: the traces that reached the trace store came back different from the answers. Check the trace-store row in Setup.`)
    } else if (issue.step === "grade.feedback_missing") {
      out.push(`${n} ${n === 1 ? "result has" : "results have"} no AI judge feedback in MLflow.`)
    }
  }
  return out
}
