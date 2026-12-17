/**
 * The run's MLflow step errors, in plain words (api, RunDetail.mlflow_issues): why the AI judges couldn't
 * read a run's answers, and the one next step. The words come from the closed step and reason names; a recorded entry
 * that isn't one of them shows nothing, never its raw text.
 */
import type { MlflowIssue } from "@/types"
import { Card } from "../shell/visual"
import { mlflowNotices } from "./mlflow-notices"

export function MlflowIssuesNotice({ issues }: { issues: MlflowIssue[] | undefined }) {
  const notes = mlflowNotices(issues ?? [])
  if (notes.length === 0) return null
  return (
    <Card className="p-3 text-secondary" role="status" data-testid="g1e-summary-mlflow-issues">
      {notes.map((note) => (
        <p key={note}>{note}</p>
      ))}
    </Card>
  )
}
