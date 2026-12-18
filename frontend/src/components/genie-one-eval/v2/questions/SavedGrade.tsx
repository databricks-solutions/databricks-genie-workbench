/**
 * RM1 (lane B9's shape): beside a run question's outcome, the grade the person gave when saving
 * it into the benchmark, and a mark where the judges' verdict disagrees with it, for the person to confirm. Both
 * fields are the API's, optional: a run from before B9 shows nothing.
 */
import { cn } from "@/lib/utils"
import type { QuestionResult } from "@/types"
import { TYPE } from "../shell/visual-tokens"

const VERDICT_WORDS = { right: "Right", wrong: "Wrong" } as const

export function SavedGrade({ result, testId, onConfirm }: {
  result: Pick<QuestionResult, "saved_grade" | "disagrees"> | null
  testId: string
  /** The "confirm it" button takes the person to the answer's verdict; without it, only words show. */
  onConfirm?: () => void
}) {
  const verdict = result?.saved_grade?.verdict
  const disagrees = result?.disagrees === true
  if (verdict == null && !disagrees) return null
  return (
    <span className={cn("inline-flex flex-wrap items-center gap-2", TYPE.small)}>
      {verdict != null && (
        <span className="text-secondary" data-testid={`${testId}-saved-grade`} data-verdict={verdict}>
          {result?.saved_grade?.graded_by_you === false ? "Grade at save" : "Your grade at save"}: {VERDICT_WORDS[verdict]}
        </span>
      )}
      {disagrees && (
        <span className="font-medium text-warning-foreground" data-testid={`${testId}-disagrees`}>
          <span aria-hidden>≠ </span>The judges disagree:{" "}
          {onConfirm ? (
            <button type="button" className="underline underline-offset-2" onClick={onConfirm} data-testid={`${testId}-confirm`}>
              confirm it
            </button>
          ) : "confirm it"}
        </span>
      )}
    </span>
  )
}
