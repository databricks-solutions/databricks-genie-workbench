import { listGenieOneEvalRunRecommendations } from "@/lib/api"
import { flatRecommendations } from "@/lib/genie-one-eval-v2"

export class MismatchedRun extends Error {}

/** Validate the envelope and each suggestion before handing them to a run or scope. */
export async function runRecommendations(
  runId: string,
  verificationRunId?: string,
  options?: { includeReview?: boolean },
) {
  const result = await (options?.includeReview
    ? listGenieOneEvalRunRecommendations(runId, verificationRunId, options)
    : verificationRunId
      ? listGenieOneEvalRunRecommendations(runId, verificationRunId)
      : listGenieOneEvalRunRecommendations(runId))
  if (result.built && (result.data.run_id !== runId || flatRecommendations(result.data).some((r) => r.run_id !== runId))) {
    throw new MismatchedRun("The suggestions don't match this run.")
  }
  return result
}
