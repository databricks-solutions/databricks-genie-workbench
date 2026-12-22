/**
 * A benchmark run's headline by answer-key level. The headline reads "N of M
 * Certified or Defined right" with its 95% interval and "Indicative: N questions" under the floor. Inferred and the
 * Hand-off check are their own figures beside it, never blended into it. Held-out questions sit apart: under the floor
 * they read "Too few held out to check fixes (N)", never a percentage. The words are the answer-key words' (the one
 * level marker and the "How sure is the answer key?" link), so every level screen reads the same.
 */
import type { ReactNode } from "react"
import { questionsText } from "@/lib/genie-one-eval-v2"
import { cn } from "@/lib/utils"
import type { LevelAccuracy, LevelScorecard, RunSummary, WilsonInterval } from "@/types"
import { WORD_OF_LEVEL } from "../benchmark/answer-key"
import { LevelExplainerLink } from "../levels/LevelExplainer"
import { LevelMarker } from "../levels/LevelMarker"
import type { QuestionFilter } from "../../QuestionTable"
import { TYPE } from "../shell/visual-tokens"
import { BaselineArrow, Block, LoadState, PartialTag } from "./blocks"
import { apartText, levelSplitText, noHeadlineText, notScoredText, rightOf } from "./level-headline-text"
import { awaitingText, coverageLines, reviewText, scopeCheckText } from "./benchmark-facts-text"
import { runAccuracyPct } from "./run-accuracy"
import { exactIds } from "./cohorts"
import type { Load } from "./useLoad"

const APART: readonly LevelAccuracy["level"][] = ["inferred", "handoff_check"]

/** The label the Questions list shows for the off-route count's questions (answers otherwise right, by another route: wrong since diagnosis 1.32). */
const OFF_ROUTE_LABEL = "Off-route, otherwise right"

const pct = (fraction: number): number => Math.round(fraction * 100)

function intervalText(interval: WilsonInterval | null): string | null {
  return interval == null ? null : `95% interval ${pct(interval.low)}% to ${pct(interval.high)}%`
}

function Headline({ card, points, run }: { card: LevelScorecard; points: number | null; run?: RunSummary }) {
  const h = card.headline
  if (h == null || h.value == null || h.evaluable === 0) {
    return <p className="text-primary" data-testid="g1e-level-headline-none">{noHeadlineText(card)}</p>
  }
  const split = levelSplitText(card.by_level)
  const range = intervalText(h.interval)
  const count = `${rightOf(h)} of ${h.evaluable} Certified or Defined right`
  // Frame 03-overview: the percentage is the headline, the figure the trend plots (runAccuracyPct); the count under it.
  const figure = run == null ? null : runAccuracyPct(run, new Map([[run.run_id, h]]))
  return (
    <>
      {figure != null ? (
        <>
          <p className="flex flex-wrap items-baseline gap-3">
            <span className={cn(TYPE.figure, "text-primary")} data-testid="g1e-level-headline-pct">{`${figure}%`}</span>
            <span className="text-primary" data-testid="g1e-level-headline-count">{count}</span>
            {points != null && <BaselineArrow points={points} testId="g1e-level-headline-arrow" />}
          </p>
        </>
      ) : (
        <p className="flex flex-wrap items-baseline gap-3">
          <span className={cn("font-semibold text-primary", TYPE.figure2)} data-testid="g1e-level-headline-count">{count}</span>
          {points != null && <BaselineArrow points={points} testId="g1e-level-headline-arrow" />}
        </p>
      )}
      <div className="mt-1 flex flex-wrap gap-x-4 text-secondary">
        {split != null && <p data-testid="g1e-level-headline-split">{split}</p>}
        {h.total > h.evaluable && <p>{h.total - h.evaluable} not checked</p>}
        {range != null && <p data-testid="g1e-level-headline-interval">{range}</p>}
        {h.indicative && (
          <p className="text-warning-foreground" data-testid="g1e-level-headline-indicative">
            Indicative: {questionsText(h.evaluable)}
          </p>
        )}
      </div>
    </>
  )
}

/** One figure beside the headline: its marker, its own count and interval. */
function Apart({ row }: { row: LevelAccuracy }) {
  const range = intervalText(row.interval)
  return (
    <li className="flex flex-wrap items-baseline gap-2" data-testid="g1e-level-apart" data-level={row.level}>
      <LevelMarker word={WORD_OF_LEVEL[row.level]} />
      <span data-testid="g1e-level-apart-count">{apartText(row)}</span>
      {range != null && <span className="text-secondary" data-testid="g1e-level-apart-interval">{range}</span>}
    </li>
  )
}

/** The Not scored questions (draft: no answer key), counted in no figure; their own line, never a figure. */
function NotScored({ row }: { row: LevelAccuracy | undefined }) {
  const words = notScoredText(row)
  if (words == null) return null
  return (
    <li className="flex flex-wrap items-baseline gap-2" data-testid="g1e-level-not-scored">
      <LevelMarker word="not_scored" />
      <span className="text-secondary" data-testid="g1e-level-not-scored-count">{words}</span>
    </li>
  )
}

/** Held-out questions, apart: a count only, and "Too few" under the floor, never a percentage. */
function HeldOut({ card }: { card: LevelScorecard }) {
  const { too_few: tooFew, by_level: rows } = card.held_out
  if (tooFew) {
    // Walk 3: under the floor they were still asked; say how they did, a count, never a percentage.
    const total = rows.reduce((n, row) => n + row.total, 0)
    const checked = rows.reduce((n, row) => n + row.evaluable, 0)
    const right = rows.reduce((n, row) => n + rightOf(row), 0)
    const how = checked === 0 ? "none could be checked" : `${right} of ${checked} right`
    return (
      <p className="text-secondary" data-testid="g1e-held-out-too-few">
        {`Held out, never used to choose fixes: ${how}. Too few held out to check fixes (${total}).`}
      </p>
    )
  }
  const headline = rows.filter((row) => row.level === "certified" || row.level === "defined")
  const evaluable = headline.reduce((n, row) => n + row.evaluable, 0)
  if (evaluable === 0) {
    // The pre-walk review 3.9: an empty state, never nothing
    return <p className="text-secondary" data-testid="g1e-held-out-none">No held-out Certified or Defined question could be checked.</p>
  }
  const right = headline.reduce((n, row) => n + rightOf(row), 0)
  return (
    <p className="text-secondary" data-testid="g1e-held-out">
      {`Held out, never used to choose fixes: ${right} of ${evaluable} Certified or Defined right`}
    </p>
  )
}

/** The route count: a link to the questions routed off, filtered by their route_match reason. */
function RouteCount({ offRoute, ids, onOpen }: { offRoute: number; ids: readonly string[]; onOpen?: (filter: QuestionFilter) => void }) {
  const words = `${offRoute} off-route`
  return (
    <p className="text-secondary" data-testid="g1e-level-route">
      {onOpen != null && offRoute > 0 && exactIds(ids, offRoute) ? (
        <button
          type="button"
          className="text-accent underline-offset-4 hover:underline"
          data-testid="g1e-level-off-route"
          // W73 (api 1.190): exactly the questions the count counts, never every question whose route check said off_route
          onClick={() => onOpen({ label: OFF_ROUTE_LABEL, questionIds: [...ids] })}
        >
          {words}
        </button>
      ) : <span data-testid="g1e-level-off-route">{words}</span>}
    </p>
  )
}

/** The pre-walk review 3.8: what the run covered, how its items were reviewed, and the scope check it was generated under. */
function BenchmarkFacts({ card, onOpenReview }: { card: LevelScorecard; onOpenReview?: () => void }) {
  const coverage = card.coverage == null ? [] : coverageLines(card.coverage)
  const awaiting = card.coverage?.items_awaiting_approval ?? 0
  return (
    <div className="space-y-1 text-secondary">
      {coverage.length > 0 && (
        <p data-testid="g1e-level-coverage">
          {coverage.map((line, i) => (
            <span key={line}>
              {i > 0 && " · "}
              {/* Walk 3 (L3-11): the questions waiting for approval open the review where they're approved. */}
              {onOpenReview != null && awaiting > 0 && line === awaitingText(awaiting)
                ? <button type="button" className="text-accent underline-offset-4 hover:underline" onClick={onOpenReview} data-testid="g1e-level-coverage-review">{line}</button>
                : line}
            </span>
          ))}
        </p>
      )}
      {card.scope_verdict != null && <p data-testid="g1e-level-scope-check">{scopeCheckText(card.scope_verdict)}</p>}
    </div>
  )
}

function Body({ card, onOpenQuestions, onOpenReview }: { card: LevelScorecard; onOpenQuestions?: (filter: QuestionFilter) => void; onOpenReview?: () => void }) {
  const apart = card.by_level.filter((row) => APART.includes(row.level))
  const notScored = card.by_level.find((row) => row.level === "not_scored")
  return (
    <>
      {(apart.length > 0 || notScoredText(notScored) != null) && (
        <ul className="mt-2 flex flex-wrap gap-x-4 gap-y-1" data-testid="g1e-level-apart-list">
          {apart.map((row) => <Apart key={row.level} row={row} />)}
          <NotScored row={notScored} />
        </ul>
      )}
      <div className="mt-2 space-y-1">
        {card.ready && <HeldOut card={card} />}
        {card.contaminated.count > 0 && (
          <p className="text-warning-foreground" data-testid="g1e-level-contaminated">
            {`${card.contaminated.count} not scored: found in an asset's current context`}
            {card.contaminated.asset_refs.length > 0 && ` (${card.contaminated.asset_refs.join(", ")})`}
          </p>
        )}
        <BenchmarkFacts card={card} onOpenReview={onOpenReview} />
        <div className="flex flex-wrap items-baseline gap-x-4 gap-y-1">
          {card.route_and_relay != null && <RouteCount offRoute={card.route_and_relay.off_route} ids={card.route_and_relay.off_route_ids} onOpen={onOpenQuestions} />}
          <details data-testid="g1e-level-details">
            <summary className="cursor-pointer text-secondary underline-offset-4 hover:underline">How we checked</summary>
            <p className="text-secondary" data-testid="g1e-level-review">{reviewText(card.review)}</p>
            <LevelExplainerLink />
          </details>
        </div>
      </div>
    </>
  )
}

/** The benchmark run's headline card: its level figures from the by-level scorecard, one fetch's state. */
export function LevelHeadline({ load, onRetry, onOpenQuestions, onOpenReview, points = null, run, actions }: {
  actions?: ReactNode
  /** Walk 3: opens the scope's review, where the questions waiting for approval are approved; none, plain text. */
  onOpenReview?: () => void
  load: Load<LevelScorecard>
  onRetry: () => void
  /** The card's run: with it, the headline is its percentage (as the trend plots it) and the count a line under it. */
  run?: RunSummary
  /** Opens the run's questions with a filter; with none, the counts are plain text. */
  onOpenQuestions?: (filter: QuestionFilter) => void
  /** The headline's change in points against the run it's compared with ("▼ 6 pts"); null for no arrow. */
  points?: number | null
}) {
  // The pre-walk review 3.6: a partial run's card says so, as the curated HeadlineCard does
  const partial = run?.status === "partial" || (load.status === "ready" && load.data.status === "partial")
  return (
    <Block title={<>Answer accuracy{partial && <PartialTag testId="g1e-level-headline-partial" />}</>} testId="g1e-level-headline">
      <p role="status" className="text-secondary">{load.status === "loading" && "Loading answer accuracy…"}</p>
      <div aria-busy={load.status === "loading"}>
        <LoadState
          load={load}
          notBuilt="This version of the backend doesn't report answer accuracy by level."
          failed="Couldn't load the scorecard by level."
          onRetry={onRetry}
          testId="g1e-level-headline"
        />
        {load.status === "ready" && <Headline card={load.data} points={points} run={run} />}
      </div>
      {actions && <div className="mt-3">{actions}</div>}
      {load.status === "ready" && <Body card={load.data} onOpenQuestions={onOpenQuestions} onOpenReview={onOpenReview} />}
    </Block>
  )
}
