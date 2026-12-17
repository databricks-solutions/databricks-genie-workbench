/**
 * The Generating band (13.10's Generating state): the scope's
 * newest generate run, read every few seconds while it runs. On the Benchmark,
 * a run that stopped with no version written says why, with Try again through
 * the Plan, and a version the run wrote explains itself. In New scope's step 4
 * (`outcome`) the band also says what the finished run made: the questions
 * kept by level, or that none could be checked, or why it stopped.
 */
import { useEffect, useLayoutEffect, useRef, useState } from "react"
import { Button } from "@/components/ui/button"
import { getGenieOneEvalLatestGenerateRun } from "@/lib/api"
import { isForbidden, isNotFound } from "@/lib/genie-one-eval"
import { cn } from "@/lib/utils"
import { safeHref } from "@/lib/safe-href"  // A stored link opens only an http(s) page
import type { GenerateRun } from "@/types"
import { reviewCountsMatch, type ReviewSections } from "@/lib/genie-one-eval-review"
import { RADIUS, TYPE } from "../shell/visual-tokens"
import { TermText } from "../shell/Term"
import { LevelExplainerLink } from "../levels/LevelExplainer"
import { LevelMarker } from "../levels/LevelMarker"
import { KEY_DISPLAY, LEVELS } from "./answer-key"
import { percentText } from "./benchmark-view"
import type { SetAsideReasons } from "./benchmark-view"
import {
  ADJUST_PLAN_TEXT, EVERY_SET_ASIDE_TEXT, GENERATE_READ_ERROR_TEXT, GENERATED_KEPT_TEXT, JOB_RUN_TEXT, LEAVE_PAGE_TEXT, NONE_CHECKED_TEXT,
  SEE_BENCHMARK_TEXT, SHOW_SET_ASIDE_TEXT, carriedText, generatedFiguresOf, generatingText, heldOutText, isGenerating, keptText,
  everySetAside, generatedReviewText, isModelCallCap, isProgress, setAsideMoreText, stoppedText, strongOfKeptText, writtenVersionOf,
} from "./generate-view"

export const GENERATE_POLL_MS = 5000

function isRun(data: unknown, scopeId: string): data is GenerateRun {
  const run = data as Partial<GenerateRun> | null
  return run?.scope_id === scopeId && typeof run.generate_run_id === "string" && run.generate_run_id.trim() !== "" &&
    ["queued", "running", "succeeded", "partial", "failed", "cancelled"].includes(run.status ?? "")
}

export interface GenerateBandProps {
  scopeId: string
  /** Called once when a run this band saw running has finished, so the screen reads the new version. */
  onFinished?: () => void
  attemptId?: string
  onForbidden?: () => void
  onOpenPlan: () => void
  /** The sibling review is saving or reconciling a decision. */
  navigationLocked?: boolean
  /** New scope's step 4: show the finished run's outcome, and a stop whatever it wrote. */
  outcome?: boolean
  /** From a saved version, never attribute a different job's outcome to those questions. */
  progressOnly?: boolean
  /** Told on every read whether a run is going, so the step can hold Continue. */
  onRunning?: (running: boolean) => void
  /** The Benchmark, its set-aside reasons' home (the step's "See them in the Benchmark"); none, no link. */
  onOpenBenchmark?: () => void
  /** The review's section counts once its list has loaded (the wizard holds them); until then the band says "N kept". */
  reviewSections?: ReviewSections | null
  /** Pre-walk 4.6: told the run each read finds (null for none), so the step words the review to match the band. */
  onRun?: (run: GenerateRun | null | undefined) => void
}

export function GenerateBand({ scopeId, attemptId, onFinished, onOpenPlan, navigationLocked, outcome = false, progressOnly, onRunning, onOpenBenchmark, reviewSections = null, onRun, onForbidden }: GenerateBandProps) {
  const [run, setRun] = useState<GenerateRun | null>()
  const [failure, setFailure] = useState<"retrying" | "read" | "changed" | "denied" | null>(null)
  const [attempt, setAttempt] = useState(0)
  const expected = useRef(attemptId)
  const callbacks = useRef({ onFinished, onRunning, onRun, onForbidden })
  useLayoutEffect(() => { callbacks.current = { onFinished, onRunning, onRun, onForbidden } })
  useEffect(() => {
    let live = true
    let timer: ReturnType<typeof setTimeout> | undefined
    let wasRunning = false
    function stop(reason: "read" | "changed" | "denied" | null) {
      setFailure(reason)
      setRun(null)
      callbacks.current.onRunning?.(false)
      callbacks.current.onRun?.(reason == null ? null : undefined)
      if (reason === "denied") callbacks.current.onForbidden?.()
    }
    const tick = () => {
      getGenieOneEvalLatestGenerateRun(scopeId).then(
        (result) => {
          if (!live) return
          if (!result.built || !isRun(result.data, scopeId)) return stop("read")
          const latest = result.data
          if (outcome && expected.current && expected.current !== latest.generate_run_id) return stop("changed")
          expected.current = latest.generate_run_id
          setFailure(null)
          setRun(latest)
          callbacks.current.onRun?.(latest)
          const going = isGenerating(latest)
          callbacks.current.onRunning?.(going)
          if (wasRunning && !going) callbacks.current.onFinished?.()
          wasRunning = going
          if (going) timer = setTimeout(tick, GENERATE_POLL_MS)
        },
        (err: unknown) => {
          // A running band keeps trying. Otherwise: no run yet shows nothing; any other failure says so.
          if (!live) return
          if (isForbidden(err)) return stop("denied")
          if (isNotFound(err)) return stop(expected.current ? "read" : null)
          if (!wasRunning) return stop("read")
          setFailure("retrying")
          timer = setTimeout(tick, GENERATE_POLL_MS)
        },
      )
    }
    tick()
    return () => {
      live = false
      clearTimeout(timer)
    }
  }, [scopeId, attemptId, attempt, outcome])

  if (failure && failure !== "retrying") {
    return (
      <div className={cn("flex flex-wrap items-center gap-3 border border-default p-3", RADIUS.control)} role="alert" data-testid="g1e-generate-band-error">
        <p className="text-secondary">{failure === "changed" ? "The latest update is for another generation. Return from Benchmarks to see the latest version."
          : failure === "denied" ? "You no longer have access to this generation." : GENERATE_READ_ERROR_TEXT}</p>
        {failure !== "denied" && (
          <Button variant={outcome ? "default" : "secondary"} size="sm" onClick={() => { setFailure(null); setRun(undefined); setAttempt((n) => n + 1) }} data-testid="g1e-generate-band-retry">Check again</Button>
        )}
      </div>
    )
  }
  if (outcome && run === undefined) return <p role="status" className="min-h-14 py-3 text-secondary" data-testid="g1e-generate-checking">Checking progress…</p>
  if (run == null) return null
  if (isGenerating(run)) {
    const p = isProgress(run.progress) ? run.progress : null
    const planned = p != null && p.planned > 0 ? p.planned : null
    return (
      <div className={cn("space-y-2 border border-accent bg-accent/5 p-3", RADIUS.control)} role="status" data-testid="g1e-generate-band" data-state="generating">
        <p className="tabular-nums text-primary" data-testid="g1e-generate-band-text">
          {failure === "retrying" && "Update delayed. Retrying… Last confirmed: "}
          <TermText>{generatingText(p, failure === "retrying")}</TermText>
        </p>
        <div
          className={cn("h-1.5 overflow-hidden bg-sunken", RADIUS.round)}
          role="progressbar"
          aria-label="Questions generated"
          aria-valuemin={0}
          aria-valuemax={planned ?? undefined}
          aria-valuenow={planned != null && p ? Math.min(p.generated, planned) : undefined}
          data-testid="g1e-generate-band-bar"
        >
          {planned != null && p && <div className="h-full bg-accent" style={{ width: `${Math.round((100 * Math.min(p.generated, planned)) / planned)}%` }} />}
        </div>
        <p className={cn("text-muted", TYPE.small)}>
          {LEAVE_PAGE_TEXT}
          <JobRunLink url={run.job_run_url} />
        </p>
      </div>
    )
  }
  if (progressOnly) return null
  const capped = isModelCallCap(run) // a partial run: its version is kept, and the band still says why it stopped
  const version = writtenVersionOf(run)
  const partial = run.status === "partial"
  const stopped = run.status === "failed" || run.status === "cancelled" || partial || capped
  if (outcome && everySetAside(run)) {
    const reasons = run.summary != null ? generatedFiguresOf(run.summary).setAside : null
    return (
      <div className={cn("space-y-2 border border-warning bg-warning/5 p-3", RADIUS.control)} role="status" data-testid="g1e-generate-band" data-state="none_checked">
        <p className="text-primary" data-testid="g1e-generate-band-text">{NONE_CHECKED_TEXT}</p>
        <p className={cn("text-secondary", TYPE.small)}>{EVERY_SET_ASIDE_TEXT}</p>
        <NoneChecked reasons={reasons} onOpenPlan={onOpenPlan} />
      </div>
    )
  }
  const links = { onOpenBenchmark, navigationLocked, reviewSections }
  if (outcome && !stopped && run.summary != null && version != null) return <Done summary={run.summary} run={run} {...links} />
  if (stopped && (outcome || version == null || capped)) {
    const partialSummary = outcome && partial && version != null ? run.summary : null
    const kept = !capped && version != null && !partialSummary
    return (
      <div className={cn("flex flex-wrap items-center gap-3 border p-3", partial && version != null ? "border-warning bg-warning/5" : "border-danger bg-danger/5", RADIUS.control)} role="status" data-testid="g1e-generate-band" data-state="stopped">
        <div className="min-w-0 flex-1 space-y-1">
          <p className="min-w-0 wrap-anywhere text-primary" data-testid="g1e-generate-band-text">
            {capped && version == null ? "Generation reached the model-call limit. No version was confirmed."
              : partial && !capped ? "Only part of the plan was completed." : stoppedText(run)}
          </p>
          {/* The run is linked whether or not anything was kept: the link is how a stopped run is diagnosed (AC-11.37). */}
          {partialSummary ? <Done summary={partialSummary} run={run} {...links} partial /> : <p className={cn("text-secondary", TYPE.small)}>
            {kept && <span data-testid="g1e-generate-band-kept">{GENERATED_KEPT_TEXT}</span>}
            <JobRunLink url={run.job_run_url} />
          </p>}
        </div>
        <Button variant={outcome && version == null ? "default" : "secondary"} size="sm" disabled={navigationLocked} onClick={onOpenPlan} data-testid="g1e-generate-band-retry">
          {outcome && version != null ? ADJUST_PLAN_TEXT : "Try again"}
        </Button>
      </div>
    )
  }
  return null
}

/** The job run's page, linked; the number never shows (api 1.56). Absent without a job run URL. The one run link
 * the Plan and Generate steps share. */
export function JobRunLink({ url, testId = "g1e-generate-band-job-run" }: { url: string | null | undefined; testId?: string }) {
  if (!url) return null
  return (
    <>
      {" "}
      <a href={safeHref(url) ?? undefined} target="_blank" rel="noreferrer" className="font-medium text-accent underline-offset-2 hover:underline" data-testid={testId}>
        {JOB_RUN_TEXT}
      </a>
    </>
  )
}

/**
 * Every question set aside: the reasons one click away, not listed (the mock's allaside state). The reasons open from a
 * native disclosure, not a button: the step's one next action is Adjust the plan.
 */
function NoneChecked({ reasons, onOpenPlan }: { reasons: SetAsideReasons | null; onOpenPlan: () => void }) {
  return (
    <>
      <div className="flex flex-wrap items-center gap-3">
        <Button size="sm" onClick={onOpenPlan} data-testid="g1e-generate-band-plan">{ADJUST_PLAN_TEXT}</Button>
        {reasons != null && reasons.reasons.length > 0 && (
          <details className={cn("min-w-0", TYPE.small)} data-testid="g1e-generate-band-set-aside-details">
            <summary className="cursor-pointer font-medium text-accent underline-offset-2 hover:underline" data-testid="g1e-generate-band-show-set-aside">
              {SHOW_SET_ASIDE_TEXT}
            </summary>
            <ReasonList reasons={reasons} id="g1e-generate-band-why" />
          </details>
        )}
      </div>
    </>
  )
}

function ReasonList({ reasons, id }: { reasons: SetAsideReasons; id?: string }) {
  return (
    <ul id={id} className={cn("space-y-0.5 text-secondary", TYPE.small)} data-testid="g1e-generate-band-why">
      {reasons.reasons.map((r) => <li key={r.text} className="tabular-nums">{r.count} {r.text}</li>)}
    </ul>
  )
}

function Done({ summary, run, onOpenBenchmark, navigationLocked, reviewSections, partial }: { summary: GenerateRun["summary"] & object; run: GenerateRun; onOpenBenchmark?: () => void; navigationLocked?: boolean; reviewSections: ReviewSections | null; partial?: boolean }) {
  const [why, setWhy] = useState(false)
  const f = generatedFiguresOf(summary)
  // Pre-walk 4.9: the review's counts only when they're of this run's version; until then, the run's own kept count.
  const countsKnown = f.setAsideTotal != null
  const sections = reviewSections != null && reviewSections.benchmarkVersion === run.benchmark_version &&
    f.ready != null && countsKnown && reviewCountsMatch(reviewSections, f.ready, f.setAsideTotal)
    ? reviewSections : null
  const words = f.words
  const strong = words && words.certified + words.defined
  const unlevelled = [words && words.handoff > 0 && `${KEY_DISPLAY.handoff.word} ${words.handoff}`, words && words.not_scored > 0 && `${KEY_DISPLAY.not_scored.word} ${words.not_scored}`]
    .filter((u): u is string => typeof u === "string")
  return (
    <div className={cn("flex flex-wrap items-baseline gap-x-4 gap-y-2", !partial && "border border-default bg-surface px-4 py-3", RADIUS.card)}
      data-testid={partial ? "g1e-generate-partial" : "g1e-generate-band"} data-state="done">
      <p role={partial ? undefined : "status"} className="mr-auto font-semibold tabular-nums text-primary" data-testid={partial ? "g1e-generate-partial-counts" : "g1e-generate-band-text"}>
        {sections != null ? generatedReviewText(sections, f.setAside.total) : f.ready != null ? keptText(f.ready) : "Question count unavailable"}
      </p>
      {f.carried != null && f.carried > 0 && f.fresh != null && (
        <p className={cn("tabular-nums text-secondary", TYPE.small)} data-testid="g1e-generate-band-carried">{carriedText(f.carried, f.fresh)}</p>
      )}
      {unlevelled.map((u) => <span className={TYPE.small} key={u} data-testid="g1e-generate-band-other">{u}</span>)}
      {countsKnown && f.setAside.total > 0 && (
        <p className={cn("text-secondary", TYPE.small)}>
          <span className={sections ? "sr-only" : undefined} data-testid="g1e-generate-band-set-aside"><TermText>{setAsideMoreText(f.setAside.total)}</TermText></span>
          {!sections && " · "}
          <button
            type="button"
            className="font-medium text-accent underline-offset-2 hover:underline"
            aria-expanded={why}
            aria-controls="g1e-generate-band-why"
            onClick={() => setWhy((open) => !open)}
            data-testid="g1e-generate-band-why-toggle"
          >
            Why were questions set aside?
          </button>
        </p>
      )}
      {why && f.setAside.total > 0 && (
        <>
          <ReasonList reasons={f.setAside} id="g1e-generate-band-why" />
          {onOpenBenchmark && (
            <button
              type="button"
              className={cn("font-medium text-accent underline-offset-2 hover:underline disabled:opacity-50", TYPE.small)}
              disabled={navigationLocked}
              onClick={onOpenBenchmark}
              data-testid="g1e-generate-band-benchmark"
            >
              {SEE_BENCHMARK_TEXT}
            </button>
          )}
        </>
      )}
      <details className={cn("min-w-0 text-secondary open:basis-full", TYPE.small)}>
        <summary className="cursor-pointer font-medium">Generation details</summary>
        {words && <div className="mt-2 flex flex-wrap items-center gap-x-4 gap-y-1 tabular-nums" data-testid="g1e-generate-band-mix">
          {LEVELS.map((l) => (
            <span key={l} className="inline-flex items-center gap-1.5" data-testid="g1e-generate-band-level" data-level={l}>
              <LevelMarker word={l} /> <span>{words[l]}</span>
            </span>
          ))}
          <LevelExplainerLink />
        </div>}
        <p className="mt-1 tabular-nums" data-testid="g1e-generate-band-strong">
          <TermText>{[
            strong != null && f.ready != null ? strongOfKeptText(strong, f.ready, percentText(strong, f.ready)) : "Level breakdown unavailable",
            f.heldOut != null ? heldOutText(f.heldOut) : "Held-out count unavailable",
          ].join(" · ")}</TermText>
        </p>
        <JobRunLink url={run.job_run_url} />
      </details>
    </div>
  )
}
