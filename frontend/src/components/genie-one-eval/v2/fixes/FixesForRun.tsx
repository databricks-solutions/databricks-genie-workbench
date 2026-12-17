/** Read the run's proposals in parallel with the separate retest context. */
import { lazy, Suspense } from "react"
import { Button } from "@/components/ui/button"
import { isForbidden, isWithheldFix, plainErrorWords, type AgentNames } from "@/lib/genie-one-eval"
import { fixStateOf, isBenchmarkFix, mergeFixes } from "@/lib/genie-one-eval-fixes"
import { flatRecommendations } from "@/lib/genie-one-eval-v2"
import type { PublicationInfo, RunRecommendations, RunSummary } from "@/types"
import { publishedId, reviewableResult, samePublication } from "../results/displayed-review"
import { useSets } from "../home/useSets"
import { useLoad } from "../results/useLoad"
import { runRecommendations } from "./run-recommendations"
import type { FixesProps } from "./Fixes"
import { Card } from "../shell/visual"

const Fixes = lazy(() => import("./Fixes").then((m) => ({ default: m.Fixes })))

export type AdvisorFixTarget = { publicationId: string; retestRunId: string | null }

/** Never resolve an Advisor link by card order, a merged representative or the latest verification. */
function exactSuggestion(data: RunRecommendations, ids: readonly string[] | undefined, target: AdvisorFixTarget) {
  if (ids?.length !== 1 || publishedId(data.publication) !== target.publicationId) return null
  const [id] = ids
  const rows = flatRecommendations(data)
  const matches = rows.filter(rec => rec.recommendation_id === id)
  if (matches.length !== 1 || data.compared_fixes?.some(rec => rec.recommendation_id === id)) return null
  const [rec] = matches
  if (isWithheldFix(rec) || isBenchmarkFix(rec) || mergeFixes(rows).members.get(id)?.length !== 1) return null
  const state = fixStateOf(rec)
  if (target.retestRunId == null) {
    return !rec.verification && (state === "proposed" || state === "applied") ? rec : null
  }
  const v = rec.verification
  return v && v.result === state && v.before_run_id === data.run_id && rec.applied?.before_run_id === data.run_id
    && v.retest_run_id === target.retestRunId && v.retest_run_id !== data.run_id ? rec : null
}

export function FixesForRun({ run, agentNames, onOpenQuestions, onForbidden, targetIds, onBackToQuestion, onAskAboutFix,
  advisorPublication, advisorTarget }: {
  run: RunSummary
  agentNames?: AgentNames
  onOpenQuestions: FixesProps["onOpenQuestions"]
  onForbidden: () => void
  targetIds?: readonly string[]
  onBackToQuestion?: () => void
  onAskAboutFix?: FixesProps["onAskAboutFix"]
  advisorPublication?: PublicationInfo | null
  advisorTarget?: AdvisorFixTarget
}) {
  const retestId = advisorTarget?.retestRunId
  const readKey = advisorTarget
    ? JSON.stringify([run.run_id, advisorTarget.publicationId, retestId, targetIds])
    : `run-fixes:${run.run_id}:review`
  const recommendations = useLoad<RunRecommendations>(
    readKey,
    async () => {
      const result = await runRecommendations(run.run_id, retestId ?? undefined, { includeReview: true })
      if (!advisorTarget || !result.built) return result
      const rec = exactSuggestion(result.data, targetIds, advisorTarget)
      if (!rec) throw new Error("The saved suggestion is unavailable.")
      if (!retestId) return result
      // A historical read omits current applications for other proposals. Don't present them as newly proposed.
      const groups = [{ owner_role: rec.owner_role, owner_ref: rec.owner_ref,
        levers: [{ lever: rec.lever, recommendations: [rec] }] }]
      return { built: true, data: { ...result.data, groups } }
    },
    onForbidden,
  )
  const data = useSets(onForbidden)
  const [result] = recommendations
  const confirmed = result.status === "ready" && reviewableResult(run, result.data)
    && samePublication(advisorPublication, result.data.publication)
  // useSets hands a refusal to the page immediately; don't keep interactive cards while it transitions.
  if (isForbidden(data.runsError) || isForbidden(data.setsError)) return null
  if (advisorTarget && result.status !== "loading" && !confirmed) {
    return (
      <Card role="alert" data-testid="g1e-linked-fix-unavailable">
        This suggested fix is unavailable for the saved selection. Reopen Fixes to check the current results.
      </Card>
    )
  }
  return (
    <>
      {retestId && <p role="status">Showing only this suggestion for the selected retest. Question review covers the whole run. Reopen Fixes for current results.</p>}
      {data.loading ? <p role="status" className="text-secondary">Checking retest availability…</p> : data.error != null && (
        <Card className="flex flex-wrap items-center gap-2 p-3" role="alert">
          <p className="text-danger-foreground">Retest unavailable. Couldn't load the runs to compare. {plainErrorWords(data.error, "")}</p>
          <Button variant="secondary" onClick={data.reload} data-testid="g1e-fixes-context-retry">Try again</Button>
        </Card>
      )}
      <Suspense fallback={<p role="status" className="text-secondary">Opening fixes…</p>}>
        <Fixes key={readKey} run={run} agentNames={agentNames} runs={data.runs} groups={data.groups} recommendations={recommendations}
          targetIds={targetIds} onBackToQuestion={onBackToQuestion} retestReady={!retestId && !data.loading && data.error == null}
          onOpenQuestions={onOpenQuestions} onRunsChanged={data.refresh} onForbidden={onForbidden}
          onAskAboutFix={confirmed ? onAskAboutFix : undefined} />
      </Suspense>
    </>
  )
}
