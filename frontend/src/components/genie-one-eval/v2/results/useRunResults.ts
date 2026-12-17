/** A finished run's results, as the Overview and the Summary read them. */
import { useCallback, useEffect, useMemo, useRef, useState } from "react"
import { getGenieOneEvalRun, getGenieOneEvalRunMatrix, getGenieOneEvalRunScorecard, getGenieOneEvalRunScorecardByLevel } from "@/lib/api"
import { isForbidden } from "@/lib/genie-one-eval"
import { historicalRecommendations } from "@/lib/genie-one-eval-fixes"
import { flatRecommendations, isRetest } from "@/lib/genie-one-eval-v2"
import type { BaselineRun, HeadlineAccuracy, LevelScorecard, Recommendation, RunRecommendations, RunSummary } from "@/types"
import { built, useLoad } from "./useLoad"
import { runRecommendations } from "../fixes/run-recommendations"
import type { LevelFigures } from "./run-accuracy"
import type { Load } from "./useLoad"

/** What the screens show of the baseline run: its name's date and its headline, for the arrow. */
export type BaselineFacts = Pick<RunSummary, "run_id" | "started_at" | "headline">

/** The baseline run's facts; nothing when the run is the baseline. From a listed run, else the
 * run detail's `baseline_run` (api 1.27) when it names that run, else read. */
export function useBaselineRun(run: RunSummary | null, known: readonly RunSummary[], onForbidden: () => void,
  given?: BaselineRun | null): Load<BaselineFacts> {
  const baselineId = run?.baseline?.run_id ?? null
  const id = baselineId === run?.run_id ? null : baselineId
  const listed: BaselineFacts | null = id == null ? null
    : known.find((r) => r.run_id === id) ?? (given?.run_id === id ? given : null)
  const [load] = useLoad<BaselineFacts>(listed == null ? id : null, () => built(getGenieOneEvalRun(id!).then((d) => d.run)), onForbidden)
  if (listed != null) return { status: "ready", data: listed }
  // The pre-walk review 3.12: with no baseline to read, the read is settled, never loading for ever
  return id == null ? NO_BASELINE : load
}

/** No baseline to read (none named, or the run is its own): settled, with nothing to show. */
const NO_BASELINE: Load<BaselineFacts> = { status: "not_built" }

/** A finished run's recommendations, flat. Requests review details in the same single read (no waterfall). */
export function useRunRecommendations(runId: string | null, onForbidden: () => void,
  verificationRunId?: string): [Load<Recommendation[]>, () => void, boolean, RunRecommendations["review"], RunRecommendations?] {
  const key = runId && verificationRunId ? `${runId}:${verificationRunId}` : runId ? `${runId}:review` : null
  const [result, retry] = useLoad(
    key,
    () => (verificationRunId
      ? runRecommendations(runId!, verificationRunId)
      : runRecommendations(runId!, undefined, { includeReview: true })),
    onForbidden,
  )
  if (result.status !== "ready") return [result, retry, false, null]
  const data = verificationRunId ? historicalRecommendations(result.data, verificationRunId) : flatRecommendations(result.data)
  return [{ status: "ready", data }, retry, !result.data.ready, result.data.review ?? null, result.data]
}

function matchesRun(card: LevelScorecard, run: RunSummary) {
  return card.run_id === run.run_id && card.benchmark_version === run.benchmark_version
    && (run.scope_id == null || card.scope_id === run.scope_id)
    && (run.scope_version == null || card.scope_version === run.scope_version)
}

/** A run's persona x domain matrix (api getRunMatrix); a null runId loads nothing. */
export function usePersonaMatrix(runId: string | null, onForbidden: () => void) {
  return useLoad(runId, () => getGenieOneEvalRunMatrix(runId!), onForbidden)
}

export interface RunHistory {
  figures: LevelFigures
  pending: boolean
  unavailable: boolean
  retry?: () => void
}

function levelKey(run: RunSummary) {
  return JSON.stringify([run.run_id, run.scope_id, run.scope_version, run.benchmark_version, run.eval_identity, run.eval_principal])
}

async function readLevel(run: RunSummary): Promise<Load<LevelScorecard>> {
  try {
    const reply = await getGenieOneEvalRunScorecardByLevel(run.run_id)
    if (!reply.built) return { status: "not_built" }
    if (!matchesRun(reply.data, run)) throw new Error("The scorecard doesn't match this benchmark version.")
    return { status: "ready", data: reply.data }
  } catch (error) {
    return { status: "error", error }
  }
}

const LOADING = { status: "loading" } as const

/** One mounted results generation. Only the full, validated card can serve both Overview and a missing trend point. */
export function useLevelFigures(runs: readonly RunSummary[], current: RunSummary | null = null) {
  const requests = useRef(new Map<string, Load<LevelScorecard>>())
  const [cards, setCards] = useState(() => new Map<string, Load<LevelScorecard>>())
  const primary = current?.benchmark_version != null ? current : null
  const missing = useMemo(() => runs.filter((r) => r.benchmark_version != null && r.headline?.levels == null
    && !isRetest(r) && (r.status === "succeeded" || r.status === "partial")), [runs])
  const request = useCallback((run: RunSummary, retry = false) => {
    const key = levelKey(run)
    const reads = requests.current
    if (retry ? reads.get(key)?.status !== "error" : reads.has(key)) return
    reads.set(key, LOADING)
    if (retry) setCards(new Map(reads))
    void readLevel(run).then((load) => {
      reads.set(key, load)
      setCards(new Map(reads))
    })
  }, [])
  useEffect(() => {
    if (primary) request(primary)
    if (!missing.length) return
    // Let this commit dispatch the active run's other checks and suggestions before the optional history.
    let live = true
    queueMicrotask(() => { if (live) missing.forEach((run) => request(run)) })
    return () => { live = false }
  }, [primary, missing, request])

  const figures = new Map<string, HeadlineAccuracy>()
  const failed: RunSummary[] = []
  let pending = false
  let unavailable = false
  for (const run of missing) {
    const load = cards.get(levelKey(run))
    if (!load || load.status === "loading") pending = true
    else if (load.status === "ready" && load.data.ready && load.data.headline) figures.set(run.run_id, load.data.headline)
    else {
      unavailable = true
      if (load.status === "error") failed.push(run)
    }
  }
  const history: RunHistory = { figures, pending, unavailable, retry: failed.length ? () => failed.forEach((run) => request(run, true)) : undefined }
  const levels = primary ? cards.get(levelKey(primary)) ?? LOADING : LOADING
  const retryLevels = () => { if (primary) request(primary, true) }
  return { history, levels, retryLevels }
}

export function useRunResults(run: RunSummary | null, onForbidden: () => void, historyRuns: readonly RunSummary[] = []) {
  const runId = run?.run_id ?? null
  const { levels, retryLevels, history } = useLevelFigures(historyRuns, run)
  useEffect(() => {
    if (levels.status === "error" && isForbidden(levels.error)) onForbidden()
  }, [levels, onForbidden])
  const [scorecard, retryScorecard] = useLoad(runId, async () => {
    const reply = await getGenieOneEvalRunScorecard(runId!)
    if (reply.built && reply.data.run_id !== runId) throw new Error("The scorecard doesn't match this run.")
    return reply
  }, onForbidden)
  const [recs, retryRecs, pending, review, recommendations] = useRunRecommendations(runId, onForbidden)
  return { run, scorecard, retryScorecard, levels, retryLevels, recs, retryRecs, pending, review, recommendations, history }
}

export type RunResultsData = ReturnType<typeof useRunResults>
