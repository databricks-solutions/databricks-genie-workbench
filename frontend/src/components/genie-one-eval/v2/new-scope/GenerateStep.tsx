/**
 * Step 4. The status band is the only poller. Don't even request patterns
 * until this generation has published a version: "latest" can be an older
 * benchmark, and the decisions apply to a scope, not just the example.
 */
import { useCallback, useLayoutEffect, useState } from "react"
import { Button } from "@/components/ui/button"
import { listGenieOneEvalScopeBenchmarks } from "@/lib/api"
import { useLoad } from "../results/useLoad"
import { CONTINUE_HELD_TEXT, ReviewByPattern } from "../../review/ReviewByPattern"
import type { ReviewSections } from "@/lib/genie-one-eval-review"
import type { BenchmarkVersionInfo, GenerateRun } from "@/types"
import { GenerateBand } from "../benchmark/GenerateBand"
import { everySetAside, generatedFiguresOf, isGenerating, writtenVersionOf } from "../benchmark/generate-view"

/** Pre-walk 4.6: the review's words when the band says every question was set aside (no version to review). */
export const EVERY_SET_ASIDE_REVIEW_TEXT = "There are no questions to approve. Adjust the plan and try again."
/** no generate run yet; Generate starts from the Plan (Back). */
export const NOTHING_GENERATED_REVIEW_TEXT = "No questions yet. Go back to the plan to generate them."

export interface GenerateStepProps {
  scopeId: string
  attemptId?: string
  savedVersion?: number
  onCreating?: (creating: boolean) => void
  onSaving?: (saving: boolean) => void
  onExit?: () => void
  onForbidden: () => void
  /** The step before, the Plan: also the band's way to adjust it. */
  onBack: () => void
  onContinue: () => void
  /** The Benchmark, where set-aside questions and their reasons live. */
  onOpenBenchmark?: (version?: number) => void
  /** The review's section counts, held by the wizard once its list loads; null until then. */
  reviewSections?: ReviewSections | null
  onReviewSections?: (sections: ReviewSections | null) => void
}

// A saved correction has no generating job. For a legacy generation with an unknown
// total, the saved version must belong to this exact job and include every known item.
function confirmedSize(rows: BenchmarkVersionInfo[] | null, scopeId: string, version: number, run: GenerateRun | null) {
  if (!Array.isArray(rows) || !rows.every((v) => v?.scope_id === scopeId && Number.isSafeInteger(v.benchmark_version)
    && v.benchmark_version > 0 && v.benchmark_version <= version)) return null
  const saved = rows.filter((v) => v.benchmark_version === version)
  const row = saved[0]
  if (saved.length !== 1 || !Number.isSafeInteger(row.item_count) || row.item_count < 0) return null
  if (run) {
    if (row.generate_run_id !== run.generate_run_id || row.scope_version !== run.scope_version || row.plan_version !== run.plan_version
      || !Number.isSafeInteger(run.scope_version) || run.scope_version <= 0 || !Number.isSafeInteger(run.plan_version) || run.plan_version <= 0) return null
    if (run.summary) {
      const { fresh, carried } = generatedFiguresOf(run.summary)
      if ((fresh != null && row.item_count < fresh) || (carried != null && row.item_count < carried)) return null
    }
  }
  return row.item_count
}

export function GenerateStep({ scopeId, attemptId, savedVersion, onForbidden, onBack, onContinue, onOpenBenchmark, reviewSections, onReviewSections, onSaving, onCreating, onExit }: GenerateStepProps) {
  const [run, setRun] = useState<GenerateRun | null>()
  const [locked, setLocked] = useState(false)
  const lockReview = useCallback((blocked: boolean) => {
    setLocked(blocked)
    onSaving?.(blocked)
  }, [onSaving])
  // A return from Run must re-confirm review, even for the same version.
  useLayoutEffect(() => {
    onReviewSections?.(null)
    onSaving?.(false)
  }, [scopeId, attemptId, onReviewSections, onSaving])
  const generating = run != null && isGenerating(run)
  const allAside = run != null && !generating && everySetAside(run)
  const written = run && writtenVersionOf(run)
  const target = savedVersion ?? (run && (run.status === "succeeded" || run.status === "partial") && !allAside ? written : null)
  const figures = savedVersion == null && target != null && run?.summary ? generatedFiguresOf(run.summary) : null
  const checkSaved = target != null && run !== undefined && !generating && figures?.ready == null
  // A saved correction can be newer than the last job. Never let a lagging version list undo a known publication.
  const superseded = checkSaved && written != null && written > target
  const [versions, retry] = useLoad(checkSaved && !superseded ? `review:${scopeId}:${target}:${run?.generate_run_id ?? ""}` : null,
    () => listGenieOneEvalScopeBenchmarks(scopeId), onForbidden)
  const count = figures?.ready ?? (checkSaved && versions.status === "ready"
    ? confirmedSize(versions.data, scopeId, target, savedVersion == null ? run : null) : null)
  const version = count != null ? target : null
  const why = savedVersion != null || run === undefined || generating ? null
    : run === null ? NOTHING_GENERATED_REVIEW_TEXT : allAside ? EVERY_SET_ASIDE_REVIEW_TEXT
      : written == null ? "This attempt has no confirmed version to review. Go back to the plan."
        : target === null ? "This attempt stopped. Open the saved benchmark to inspect the questions it kept." : null
  return (
    <div className="space-y-4" data-testid="g1e-generate-step">
      <GenerateBand
        key={`${scopeId}:${attemptId ?? ""}`}
        scopeId={scopeId}
        outcome
        progressOnly={savedVersion != null}
        attemptId={attemptId}
        onForbidden={onForbidden}
        onRunning={onCreating}
        navigationLocked={locked}
        onOpenPlan={onBack}
        onOpenBenchmark={onOpenBenchmark && version != null ? () => onOpenBenchmark(version) : undefined}
        reviewSections={reviewSections}
        onRun={setRun}
      />
      {version != null ? (
        <ReviewByPattern
          key={`${scopeId}:${run?.generate_run_id ?? "saved"}:${version}`}
          scopeId={scopeId}
          benchmarkVersion={version}
          expectedCount={count}
          expectedSetAside={figures?.setAsideTotal}
          onBack={onBack}
          onContinue={onContinue}
          onForbidden={onForbidden}
          onSaving={lockReview}
          onSections={onReviewSections}
          onInspect={onOpenBenchmark ? () => onOpenBenchmark(version) : undefined}
        />
      ) : (
        <>
          {checkSaved && (!superseded && versions.status === "loading" ? <p role="status">Checking version {target}…</p> : (
            <div className="flex flex-wrap items-center gap-2" role="alert" data-testid="g1e-saved-review-changed">
              <p>{superseded
                ? `There’s a newer benchmark (v${written}). Review its questions instead of v${target}.`
                : `We couldn’t confirm the current questions for v${target}. Check the latest questions before deciding.`}</p>
              {!superseded && <Button variant="secondary" size="sm" onClick={retry} data-testid="g1e-saved-review-retry">Check again</Button>}
              {onOpenBenchmark && <Button size="sm" onClick={() => onOpenBenchmark()}>View latest questions</Button>}
            </div>
          ))}
          {why && <p className="text-secondary" data-testid="g1e-review-not-found">{why}</p>}
          <div className="flex flex-wrap items-center justify-between gap-2" data-testid="g1e-review-footer">
            <Button variant={run === null ? "default" : "secondary"} onClick={onBack} data-testid="g1e-review-back">{run === null ? "Back to plan" : "Back"}</Button>
            {generating && (onExit
              ? <Button onClick={onExit} data-testid="g1e-review-leave">Return to Benchmarks</Button>
              : <Button disabled data-testid="g1e-review-continue-held">{CONTINUE_HELD_TEXT}</Button>)}
          </div>
        </>
      )}
    </div>
  )
}
