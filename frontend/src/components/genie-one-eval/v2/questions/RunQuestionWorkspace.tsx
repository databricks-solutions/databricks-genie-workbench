/**
 * The question workspace as a run mounts it, with its ground-truth seam wired to ADR-112's drafts of the run's
 * own benchmark (ground-truth.ts). The Run screen mounts this; the workspace itself stays the one component.
 */
import { useMemo } from "react"
import { apiGroundTruthClient, useGroundTruthEditing, type GroundTruthClient, type GroundTruthRun } from "./ground-truth"
import { QuestionWorkspace, type QuestionWorkspaceProps } from "./QuestionWorkspace"

export function RunQuestionWorkspace({ run, groundTruthClient = apiGroundTruthClient, readBenchmarks, ...props }: Omit<QuestionWorkspaceProps, "groundTruth"> & {
  run: GroundTruthRun
  groundTruthClient?: GroundTruthClient
  readBenchmarks?: GroundTruthClient["benchmarks"]
}) {
  const client = useMemo(() => readBenchmarks ? { ...groundTruthClient, benchmarks: readBenchmarks } : groundTruthClient,
    [groundTruthClient, readBenchmarks])
  const groundTruth = useGroundTruthEditing(run, client)
  return <QuestionWorkspace {...props} groundTruth={groundTruth} />
}
