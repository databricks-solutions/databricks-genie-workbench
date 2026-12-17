import { Button } from "@/components/ui/button"
import { Card } from "@/components/ui/card"
import { Skeleton } from "@/components/ui/skeleton"
import { errorMessage, formatAbsolute, questionCount } from "@/lib/genie-one-eval"
import type { MeasureDelta, MeasureValue, QuestionDelta, RunComparison } from "@/types"

/** The compare request, from **Compare with previous** to its answer. */
export type CompareState =
  | { kind: "loading" }
  | { kind: "done"; comparison: RunComparison }
  /** 501: compare isn't built in this backend. */
  | { kind: "not_built" }
  /** 409: the runs used different question sets or versions; `detail` is the API's text. */
  | { kind: "conflict"; detail: string }
  | { kind: "error"; error: unknown }

const COMPARE_NOT_BUILT_TEXT = "Comparison isn't in this version yet."
const COMPARE_ERROR_TEXT = "Couldn't compare the runs."
const NOTHING_MOVED_TEXT = "No measure moved and no question flipped."

/** "+4.7 pts", "−2 pts": one decimal, ".0" dropped, a true minus for a fall (A-12). */
function deltaText(deltaPts: number): string {
  const rounded = Math.round(Math.abs(deltaPts) * 10) / 10
  return `${deltaPts < 0 ? "−" : "+"}${rounded} pts`
}

/** "(42 of 42 vs 40 of 42 evaluable)": this run's coverage, then the earlier one's. */
function deltaCoverageText(run: MeasureValue, other: MeasureValue): string {
  return `(${run.evaluable} of ${run.total} vs ${other.evaluable} of ${other.total} evaluable)`
}

/** Only measures that moved: a delta needs evaluable coverage in both runs, and a zero isn't a move. */
function movedMeasures(measures: MeasureDelta[]): MeasureDelta[] {
  return measures.filter((m) => m.delta_pts != null && m.delta_pts !== 0)
}

function FlippedList({ title, questions, testId }: { title: string; questions: QuestionDelta[]; testId: string }) {
  if (questions.length === 0) return null
  return (
    <div data-testid={testId}>
      <p className="text-sm text-primary">
        <span className="font-medium">{title}</span>{" "}
        <span className="text-secondary" data-testid={`${testId}-count`}>{questionCount(questions.length)}</span>
      </p>
      <ul className="mt-1 list-disc pl-5 text-sm text-secondary">
        {questions.map((q) => (
          <li key={q.question_id} data-testid={`${testId}-question`}>{q.question}</li>
        ))}
      </ul>
    </div>
  )
}

interface ComparePanelProps {
  state: CompareState
  /** The earlier run's `started_at`, for the heading. */
  withStartedAt: string
  onRetry: () => void
}

/** Deltas only (ux-spec J7): measures that moved and questions that flipped. */
export function ComparePanel({ state, withStartedAt, onRetry }: ComparePanelProps) {
  if (state.kind === "loading") {
    return (
      <div className="space-y-2" data-testid="g1e-compare" data-state="loading" aria-busy="true">
        <Skeleton className="h-4 w-1/3" />
        <Skeleton className="h-4 w-2/3" />
      </div>
    )
  }
  if (state.kind === "not_built") {
    return <p className="text-sm text-secondary" data-testid="g1e-compare-not-built">{COMPARE_NOT_BUILT_TEXT}</p>
  }
  if (state.kind === "conflict") {
    return <p className="text-sm text-secondary" data-testid="g1e-compare-conflict">{state.detail}</p>
  }
  if (state.kind === "error") {
    return (
      <Card className="p-5" data-testid="g1e-compare-error">
        <p className="text-sm font-medium text-primary">{COMPARE_ERROR_TEXT}</p>
        <p className="mt-1 text-xs text-muted">{errorMessage(state.error, "")}</p>
        <Button variant="secondary" size="sm" className="mt-3" onClick={onRetry} data-testid="g1e-compare-retry">
          Try again
        </Button>
      </Card>
    )
  }

  const { comparison } = state
  const measures = movedMeasures(comparison.measures)
  const toPass = comparison.questions.filter((q) => q.change === "flipped_to_pass")
  const toFail = comparison.questions.filter((q) => q.change === "flipped_to_fail")
  const nothing = measures.length === 0 && toPass.length === 0 && toFail.length === 0

  return (
    <section className="space-y-3" data-testid="g1e-compare" data-state="done" aria-labelledby="g1e-compare-heading">
      <h3 id="g1e-compare-heading" className="text-sm font-semibold text-primary" data-testid="g1e-compare-heading">
        Compared with run of {formatAbsolute(withStartedAt)}
      </h3>
      {comparison.target_note && (
        <p className="text-sm text-secondary" data-testid="g1e-compare-target-note">{comparison.target_note}</p>
      )}
      {nothing && <p className="text-sm text-secondary" data-testid="g1e-compare-nothing">{NOTHING_MOVED_TEXT}</p>}
      {measures.length > 0 && (
        <ul className="space-y-1">
          {measures.map((m) => (
            <li key={m.id} className="flex flex-wrap gap-x-3 text-sm" data-testid="g1e-compare-measure" data-measure={m.id}>
              <span className="text-primary">{m.label}</span>
              <span className="font-medium text-primary" data-testid="g1e-compare-measure-delta">{deltaText(m.delta_pts as number)}</span>
              <span className="text-muted" data-testid="g1e-compare-measure-coverage">{deltaCoverageText(m.run, m.with)}</span>
            </li>
          ))}
        </ul>
      )}
      <FlippedList title="Flipped to pass" questions={toPass} testId="g1e-compare-flipped-pass" />
      <FlippedList title="Flipped to fail" questions={toFail} testId="g1e-compare-flipped-fail" />
    </section>
  )
}
