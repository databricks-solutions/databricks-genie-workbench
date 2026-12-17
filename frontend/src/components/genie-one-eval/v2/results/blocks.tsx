/**
 * The result blocks a set's Overview and a run's Summary share (WI-UX2-04,
 * ux-spec Screens 3 and 5): one headline, what changed since the baseline,
 * suggested changes, fixes waiting, how answers were made, and what wasn't
 * measured. Both screens render these, so the two can't disagree.
 */
import { useId, useState } from "react"
import type { ReactNode } from "react"
import { Button } from "@/components/ui/button"
import { Skeleton } from "@/components/ui/skeleton"
import { RESULTS_PENDING_TEXT, errorMessage, isSelectableMeasure, isUpstream, measureTileText } from "@/lib/genie-one-eval"
import {
  arrowPtsText,
  causeRows,
  changeCounts,
  changeReasonWords,
  fixesWaitingRows,
  headlineCountText,
  headlinePct,
  NOT_MEASURED_IN_M2,
  NOTHING_IN_BOTH_TEXT,
  notEvaluableRows,
  nothingInBoth,
  PARTIAL_EXPLANATION,
  pctOf,
  questionsText,
} from "@/lib/genie-one-eval-v2"
import type { CauseRow } from "@/lib/genie-one-eval-v2"
import { cn } from "@/lib/utils"
import type { ChangeSummary, LevelScorecard, Measure, MeasureValue, Recommendation, RunBaseline, RunHeadline, Scorecard } from "@/types"
import { UpstreamError } from "../../UpstreamError"
import { TermText } from "../shell/Term"
import { exactIds } from "./cohorts"
import type { Load } from "./useLoad"
import { Card } from "../shell/visual"
import { RADIUS, TYPE } from "../shell/visual-tokens"

export function Block({ title, aside, children, testId, className }: { title: ReactNode; aside?: ReactNode; children: ReactNode; testId: string; className?: string }) {
  return (
    <Card className={cn("min-w-0 wrap-anywhere", className)} data-testid={testId}>
      <div className="mb-2 flex flex-wrap items-baseline justify-between gap-2">
        <h2 className="font-semibold text-primary">{title}</h2>
        {aside != null && <div className="min-w-0 text-secondary">{aside}</div>}
      </div>
      {children}
    </Card>
  )
}

/** A block's fetch that isn't ready: a skeleton, "not in this version", or the error with its retry. */
export function LoadState({ load, notBuilt, failed, onRetry, testId }: {
  load: Load<unknown>
  notBuilt: string
  /** "Couldn't load the scorecard.": what failed, before the error's own words. */
  failed: string
  onRetry: () => void
  testId: string
}) {
  if (load.status === "loading") return <Skeleton className="h-16 w-full" data-testid={`${testId}-loading`} />
  if (load.status === "not_built") return <p className="text-secondary" data-testid={`${testId}-not-built`}>{notBuilt}</p>
  if (load.status !== "error") return null
  if (isUpstream(load.error)) return <UpstreamError detail={errorMessage(load.error, "")} onRetry={onRetry} testId={`${testId}-upstream`} />
  const detail = errorMessage(load.error, "")
  return (
    <div className="flex flex-wrap items-center gap-3" data-testid={`${testId}-error`}>
      <p className="text-secondary">{failed}{detail && ` ${detail}`}</p>
      <Button variant="secondary" size="sm" onClick={onRetry} data-testid={`${testId}-retry`}>Try again</Button>
    </div>
  )
}

/** Every figure of a partial run carries this (ux-spec Screen 5). */
export function PartialTag({ testId = "g1e-partial-tag" }: { testId?: string }) {
  return (
    <span className={cn("ml-2 bg-warning/10 px-1.5 py-0.5 font-medium text-warning-foreground", RADIUS.control, TYPE.small)} title={PARTIAL_EXPLANATION} data-testid={testId}>
      partial: {PARTIAL_EXPLANATION}
    </span>
  )
}

/** "▼ 6 pts" in the danger colour, "▲ 3 pts" in success; the arrow carries the sign, never the colour alone. */
export function ArrowText({ points, className, testId }: { points: number; className?: string; testId?: string }) {
  const tone = points < 0 ? "text-danger-foreground" : points > 0 ? "text-success-foreground" : "text-secondary"
  return <span className={cn("font-semibold", tone, className)} data-testid={testId}>{arrowPtsText(points)}</span>
}

/** The pre-walk review 3.7: a headline's arrow, which is always against the baseline, and says so (as Home's card). */
export function BaselineArrow({ points, testId }: { points: number; testId: string }) {
  return <span className="text-secondary" data-testid={`${testId}-label`}><ArrowText points={points} testId={testId} /> vs baseline</span>
}

/**
 * Answer accuracy: the percentage, its count and the not-evaluable count with
 * its reasons. Nothing evaluable says so and shows no number. `points` is the
 * arrow against the baseline, null when there's none to show.
 */
export function HeadlineCard({ headline, points, actions }: { headline: RunHeadline; points: number | null; actions?: ReactNode }) {
  const [why, setWhy] = useState(false)
  const reasonsId = useId()
  const pct = headlinePct(headline)
  const reasons = notEvaluableRows(headline)
  return (
    <Block title={<>Answer accuracy{headline.partial && <PartialTag />}</>} testId="g1e-headline">
      {pct == null ? (
        <p className="text-primary" data-testid="g1e-headline-none">
          No questions could be checked{reasons[0] ? `: ${reasons[0].text}` : ""}.
        </p>
      ) : (
        <p className="flex flex-wrap items-baseline gap-3">
          <span className={cn(TYPE.figure, "text-primary")} data-testid="g1e-headline-pct">{pct}%</span>
          <span className="text-primary" data-testid="g1e-headline-count">{headlineCountText(headline)}</span>
          {points != null && <BaselineArrow points={points} testId="g1e-headline-arrow" />}
        </p>
      )}
      {headline.not_evaluable > 0 && (
        <div className="mt-1 text-secondary" data-testid="g1e-headline-not-evaluable">
          {headline.not_evaluable} not checked
          {reasons.length > 0 && (
            <>
              {" · "}
              <button
                type="button"
                className="text-accent underline-offset-4 hover:underline"
                aria-expanded={why}
                aria-controls={reasonsId}
                onClick={() => setWhy((v) => !v)}
                data-testid="g1e-headline-why"
              >
                Why
              </button>
            </>
          )}
          {why && (
            <ul id={reasonsId} className={cn("mt-1 space-y-0.5 text-secondary", TYPE.small)} data-testid="g1e-headline-reasons">
              {reasons.map((r) => <li key={r.code}>{questionsText(r.count)}: {r.text}</li>)}
            </ul>
          )}
        </div>
      )}
      {actions && <div className="mt-3">{actions}</div>}
    </Block>
  )
}

export type ChangeKind = "regressed" | "improved" | "unchanged"

/**
 * What changed since the baseline: the regressed, improved and unchanged
 * counts over the questions evaluable in both, each count opening its
 * questions; or why there's nothing to compare. `children` adds lines, such as
 * verified fixes.
 */
export function ChangesCard({ title, vs, baseline, onOpen, children }: {
  title: string
  vs: ChangeSummary
  baseline: RunBaseline | null
  onOpen: (kind: ChangeKind) => void
  children?: ReactNode
}) {
  const unavailable = vs.comparable && (vs.evaluable_in_both == null || vs.regressed == null || vs.improved == null || vs.unchanged == null)
  const counts = unavailable ? null : changeCounts(vs)
  const canOpen = vs.with_run_id != null && (baseline == null || baseline.run_id === vs.with_run_id)
  return (
    <Block title={<TermText>{title}</TermText>} testId="g1e-changes">
      {counts == null ? (
        <p className="text-secondary" data-testid="g1e-changes-none" data-reason={vs.reason ?? ""}>
          {unavailable ? "Comparison counts aren't available." : vs.reason === "is_baseline"
            ? baseline?.chosen_by === "first_run"
              ? "This is the first run, so it's now the baseline. The next run shows changes."
              : "This run is the baseline. Later runs are measured against it."
            : vs.reason === "no_baseline"
              ? "There's no baseline yet, so there's nothing to compare with."
              : nothingInBoth(vs)
                ? NOTHING_IN_BOTH_TEXT
                : `Not comparable with the baseline${changeReasonWords(vs.reason) ? ` (${changeReasonWords(vs.reason)})` : ""}. Compare like for like from Runs.`}
        </p>
      ) : (
        <div className="flex flex-wrap gap-x-4 gap-y-1">
          <p className="text-secondary" data-testid="g1e-changes-of">Of the {counts.evaluableInBoth} checked in both:</p>
          <ChangeButton kind="regressed" n={counts.regressed} onOpen={canOpen ? onOpen : undefined} />
          <ChangeButton kind="improved" n={counts.improved} onOpen={canOpen ? onOpen : undefined} />
          <ChangeButton kind="unchanged" n={counts.unchanged} onOpen={canOpen ? onOpen : undefined} />
          {vs.versions_differ && (
            <p className={cn("text-warning-foreground", TYPE.small)} data-testid="g1e-changes-versions-differ">
              The baseline asked another version of the question set. {vs.shared_questions == null
                ? "Only shared questions are compared." : `Comparing the ${vs.shared_questions} questions both share.`}
            </p>
          )}
        </div>
      )}
      {children}
    </Block>
  )
}

const CHANGE_MARK: Readonly<Record<ChangeKind, { icon: string; tone: string }>> = {
  regressed: { icon: "✕", tone: "font-semibold text-danger-foreground" },
  improved: { icon: "✓", tone: "font-semibold text-success-foreground" },
  unchanged: { icon: "–", tone: "text-secondary" },
}

function ChangeButton({ kind, n, onOpen }: { kind: ChangeKind; n: number; onOpen?: (kind: ChangeKind) => void }) {
  const label = `${CHANGE_MARK[kind].icon} ${n} ${kind}`
  const tone = CHANGE_MARK[kind].tone
  if (n === 0 || !onOpen) return <span className={tone} data-testid={`g1e-changes-${kind}`}>{label}</span>
  return (
    <button type="button" className={cn("underline-offset-4 hover:underline", tone)} onClick={() => onOpen(kind)} data-testid={`g1e-changes-${kind}`}>
      {label}
    </button>
  )
}

/** Suggestions group evidence by category. They neither partition nor explain every incorrect answer. */
export function CausesBlock({ load, pending, reviewCount = null, incompleteCount = null, hasVisibleReviewItems = false, onOpen, onOpenFixes, onRetry }: {
  load: Load<Recommendation[]>
  pending?: boolean
  reviewCount?: number | null
  incompleteCount?: number | null
  hasVisibleReviewItems?: boolean
  onOpen: (row: CauseRow) => void
  onOpenFixes?: () => void
  onRetry: () => void
}) {
  const rows = load.status === "ready" && !pending
    ? causeRows(load.data).filter((row) => exactIds(row.questionIds, row.questionIds.length)) : []
  const ids = rows.flatMap((row) => row.questionIds)
  const overlap = new Set(ids).size < ids.length
  const aside = onOpenFixes && <Button variant="link" size="sm" className="h-auto px-0" onClick={onOpenFixes} data-testid="g1e-run-fixes">View run fixes</Button>
  const reviewNote = reviewNoteText(reviewCount, incompleteCount, hasVisibleReviewItems)
  return (
    <Block title="Suggested changes for this run" aside={aside} testId="g1e-causes">
      <p role="status" className="text-secondary">{load.status === "loading" && "Loading suggested changes…"}</p>
      {load.status !== "ready" ? (
        <div aria-busy={load.status === "loading"}>
          <LoadState load={load} notBuilt="Suggested changes aren't available in this version." failed="Couldn't load suggested changes." onRetry={onRetry} testId="g1e-causes" />
        </div>
      ) : pending ? (
        <p className="text-secondary">Suggested changes aren't ready. <button type="button" className="text-accent" onClick={onRetry}>Try again</button></p>
      ) : load.data.length === 0 ? (
        <div className="space-y-1">
          <p className="text-secondary" data-testid="g1e-causes-none">No suggested changes were returned for this run.</p>
          {reviewNote && <p className="text-secondary" data-testid="g1e-causes-review-note">{reviewNote}</p>}
        </div>
      ) : rows.length === 0 ? (
        <p className="text-secondary">The questions behind these suggestions aren't available.</p>
      ) : (
        <>
          <p className="text-secondary">Suggestions can apply to correct answers too.{overlap && " Some questions appear in more than one group."}</p>
          <ul className="divide-y divide-default" data-testid="g1e-causes-rows">
            {rows.map((row) => (
              <li key={row.category}>
                <button
                  type="button"
                  className="grid w-full grid-cols-1 gap-1 py-2 text-left hover:bg-elevated sm:grid-cols-[minmax(0,1fr)_8rem_minmax(0,14rem)]"
                  onClick={() => onOpen(row)}
                  data-testid="g1e-causes-row"
                  data-category={row.category}
                >
                  <span className="min-w-0">
                    {row.stepLabel != null && <span className="text-secondary">{row.stepLabel} ▸ </span>}
                    <span className="font-medium text-primary">{row.label}</span>
                  </span>
                  <span className="text-secondary" data-testid="g1e-causes-count">{questionsText(row.questionIds.length)}</span>
                  <span className="min-w-0 wrap-anywhere text-secondary" data-testid="g1e-causes-owner">Owner: {row.owners.join(", ")}</span>
                </button>
              </li>
            ))}
          </ul>
        </>
      )}
    </Block>
  )
}

function reviewNoteText(reviewCount: number | null, incompleteCount: number | null, hasVisibleReviewItems = false): string | null {
  const parts: string[] = []
  if (reviewCount != null && reviewCount > 0) {
    parts.push(`${questionsText(reviewCount)} still ${reviewCount === 1 ? "needs" : "need"} review.`)
  } else if (reviewCount == null && hasVisibleReviewItems) {
    parts.push("Some questions still need review.")
  }
  if (incompleteCount != null && incompleteCount > 0) {
    parts.push(`${questionsText(incompleteCount)} couldn't be fully checked.`)
  }
  return parts.length > 0 ? parts.join(" ") : null
}

/** Fixes still proposed, by owner role; Open goes to the run's fixes. */
export function FixesWaitingCard({ waiting, reviewCount = null, incompleteCount = null, hasVisibleReviewItems = false, onOpen }: {
  waiting: Readonly<Record<string, number>>
  reviewCount?: number | null
  incompleteCount?: number | null
  hasVisibleReviewItems?: boolean
  onOpen: () => void
}) {
  const rows = fixesWaitingRows(waiting)
  const reviewNote = reviewNoteText(reviewCount, incompleteCount, hasVisibleReviewItems)
  return (
    <Block title={<TermText>Fixes waiting, by owner role</TermText>} testId="g1e-fixes-waiting">
      {rows.length === 0 ? (
        <div className="space-y-2">
          <p className="text-secondary" data-testid="g1e-fixes-waiting-none">No fixes waiting.</p>
          {reviewNote && (
            <>
              <p className="text-secondary" data-testid="g1e-fixes-waiting-review-note">{reviewNote}</p>
              <Button variant="secondary" size="sm" onClick={onOpen} data-testid="g1e-fixes-waiting-open">Open fixes</Button>
            </>
          )}
        </div>
      ) : (
        <>
          <dl className="space-y-1" data-testid="g1e-fixes-waiting-rows">
            {rows.map(([label, n]) => (
              <div key={label} className="flex justify-between gap-3" data-testid="g1e-fixes-waiting-row">
                <dt className="text-secondary">{label}</dt>
                <dd className="font-medium text-primary">{n}</dd>
              </div>
            ))}
          </dl>
          <Button variant="secondary" size="sm" className="mt-3" onClick={onOpen} data-testid="g1e-fixes-waiting-open">Open fixes</Button>
        </>
      )}
    </Block>
  )
}

function measureOf(card: Scorecard, id: Measure["id"]): Measure | null {
  return card.measures.find((m) => m.id === id) ?? null
}

function Row({ label, value, testId }: { label: ReactNode; value: ReactNode; testId: string }) {
  return (
    <div className="flex flex-wrap justify-between gap-x-3 py-0.5" data-testid={testId}>
      <dt className="text-secondary">{label}</dt>
      <dd className="text-right font-medium text-primary">{value}</dd>
    </div>
  )
}

/** A computed measure's figure and coverage; with failed questions, the figure opens them. */
function MeasureRow({ card, id, testId, onOpen }: { card: Scorecard; id: Measure["id"]; testId: string; onOpen: (measure: Measure) => void }) {
  const m = measureOf(card, id)
  if (m == null || m.status === "not_run") return null
  const t = measureTileText(m)
  const value = <>{t.figure}{t.coverage && <> <span className="font-normal text-muted">({t.coverage})</span></>}</>
  const ids = m.failed_question_ids
  const action = `Review questions that failed ${m.label}`
  return (
    <Row
      label={m.label}
      value={isSelectableMeasure(m) && ids?.length > 0 && exactIds(ids, ids.length) ? (
        <button type="button" className="text-accent underline-offset-4 hover:underline" onClick={() => onOpen(m)} data-testid={`${testId}-open`}
          aria-label={`${t.figure} · ${action}`} title={action}>{value}</button>
      ) : value}
      testId={testId}
    />
  )
}

/** Consistency as counts: the headline's, else (a benchmark run with only its by-level headline) the scorecard's measure. */
function consistencyCounts(headline: RunHeadline | null, card: Scorecard | null): { consistent: number; evaluable: number } | null {
  if (headline != null) {
    return headline.consistent == null || headline.consistency_evaluable === 0 ? null : { consistent: headline.consistent, evaluable: headline.consistency_evaluable }
  }
  const m = card == null ? null : measureOf(card, "consistency")
  return m == null || m.status !== "computed" || m.value == null || m.evaluable <= 0 ? null : { consistent: Math.round(m.value * m.evaluable), evaluable: m.evaluable }
}

/** "74% (34 of 46 evaluable)", the consistency row's form; none evaluable says so. */
function measureValueText(m: MeasureValue): string {
  if (m.value == null || m.evaluable <= 0) return "No questions could be checked"
  const passed = Math.round(m.value * m.evaluable)
  return `${pctOf(passed, m.evaluable)}% (${passed} of ${m.evaluable} evaluable)`
}

/**
 * How answers were made (Overview) or Answer quality (Summary): consistency
 * from the headline, the computed measures beside accuracy, and the AI checks,
 * whose verdicts count as any check's (JUDGE-1, api 1.195). With no headline
 * (a benchmark run's by-level headline only), consistency is the scorecard's.
 */
export function AnswersCard({ title, headline, load, levels = null, withFixConfidence, onOpenMeasure, onRetry }: {
  title: string
  headline: RunHeadline | null
  load: Load<Scorecard>
  /** A benchmark run's by-level scorecard (api 1.61): frame 03-overview's rows, each only where it returns the figure. */
  levels?: LevelScorecard | null
  withFixConfidence: boolean
  onOpenMeasure: (measure: Measure) => void
  onRetry: () => void
}) {
  const card = load.status === "ready" && load.data.ready ? load.data : null
  const counts = consistencyCounts(headline, card)
  const consistent = counts == null
    ? headline == null && card == null ? "–" : "No questions could be checked"
    : `${pctOf(counts.consistent, counts.evaluable)}% (${counts.consistent} of ${counts.evaluable} evaluable)`
  const quality = levels?.ready ? levels.answer_quality : null
  const route = levels?.ready ? levels.route_and_relay : null
  // Walk 3: these rows count every question asked, held-out ones included; the by-level headline counts only
  // the Certified or Defined questions not held out. Where the two differ, the card says what each counts.
  const headlineBase = levels?.ready && levels.headline != null ? levels.headline.evaluable : null
  const rowsBase = counts?.evaluable ?? null
  const baseNote = headlineBase != null && rowsBase != null && rowsBase !== headlineBase
    ? `These rows count every question asked (${rowsBase}), held-out ones included; the headline counts the ${headlineBase} Certified or Defined ${headlineBase === 1 ? "question" : "questions"} not held out.`
    : null
  // A <dl> holds only its term rows; each note follows it, in the same place on screen.
  return (
    <Block title={title} testId="g1e-answers">
      <dl>
        {quality != null && (
          <Row label="Reached a Certified or Defined source" value={measureValueText(quality.certified_source_share)} testId="g1e-answers-certified-source" />
        )}
        <Row label={<TermText>Consistent across repeats</TermText>} value={consistent} testId="g1e-answers-consistent" />
        {route != null && <Row label={<TermText>Off-route but right</TermText>} value={questionsText(route.off_route)} testId="g1e-answers-off-route" />}
        {quality != null && (
          // JUDGE-1 (api 1.195): the groundedness judge's figure is its verdicts', with no calibration state beside it
          <Row label="Grounded in its sources" value={measureValueText(quality.groundedness)} testId="g1e-answers-grounded" />
        )}
        {card && (
          <>
            <MeasureRow card={card} id="source_quality" testId="g1e-answers-source-quality" onOpen={onOpenMeasure} />
            {withFixConfidence && <MeasureRow card={card} id="fix_confidence" testId="g1e-answers-fix-confidence" onOpen={onOpenMeasure} />}
          </>
        )}
      </dl>
      {card && withFixConfidence && measureOf(card, "fix_confidence")?.status === "computed" && (
        <p className={cn(TYPE.small, "text-secondary")}>
          Fix confidence is the share of diagnosed questions with a “Likely” suggestion, not the chance a change will work.
        </p>
      )}
      {baseNote != null && <p className={cn("pt-1 text-muted", TYPE.small)} data-testid="g1e-answers-base">{baseNote}</p>}
      {load.status === "ready" && !load.data.ready ? (
        <p className="pt-2 text-secondary" data-testid="g1e-answers-pending">{RESULTS_PENDING_TEXT}</p>
      ) : card ? null : (
        <div className="pt-2"><LoadState load={load} notBuilt="The scorecard isn't in this version yet." failed="Couldn't load the scorecard." onRetry={onRetry} testId="g1e-answers" /></div>
      )}
    </Block>
  )
}

/** "Not measured in this run: conversation quality, …, safety.": the scorecard's not-run measures, then M2's. */
export function NotMeasured({ load }: { load: Load<Scorecard> }) {
  if (load.status !== "ready" || !load.data.ready) return null
  const names = [...load.data.measures.filter((m) => m.status === "not_run").map((m) => m.label.toLowerCase()), ...NOT_MEASURED_IN_M2]
  return <p className="text-secondary" data-testid="g1e-not-measured">Not measured in this run: {names.join(", ")}.</p>
}
