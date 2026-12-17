/** The by-level card's words (the pre-walk review 3.5, 3.8), apart from the component so Fast Refresh keeps working. */
import type { LevelAccuracy, LevelScorecard } from "@/types"
import { KEY_DISPLAY, WORD_OF_LEVEL } from "../benchmark/answer-key"

/** Right answers of a figure: its value over its evaluable questions (a figure with none has none right). */
export const rightOf = (figure: { value: number | null; evaluable: number }): number =>
  figure.value == null ? 0 : Math.round(figure.value * figure.evaluable)

/** Why a card has no headline: a failed or cancelled run says so, never "not finished". LV1: a ready run whose
 * levels hold no Certified or Defined question says the benchmark has none, never that one couldn't be checked. */
export function noHeadlineText(card: Pick<LevelScorecard, "ready" | "status"> & { by_level?: readonly LevelAccuracy[] }): string {
  if (card.ready) {
    const rows = (card.by_level ?? []).filter((r) => r.level === "certified" || r.level === "defined")
    if (rows.length > 0 && rows.every((r) => r.total === 0)) return "No Certified or Defined questions in this benchmark."
    return "No Certified or Defined question could be checked."
  }
  if (card.status === "failed") return "This run failed, so it has no answer accuracy. The question results it published are under Questions."
  if (card.status === "cancelled") return "This run was cancelled, so it has no answer accuracy."
  return "Grading isn't finished."
}

const SPLIT_WORD = { certified: "Certified", defined: "Defined" } as const // the headline's own words for its two levels

/** 3.8: Certified and Defined, each its own count, under the headline that joins them. */
export function levelSplitText(byLevel: readonly LevelAccuracy[]): string | null {
  const part = (level: "certified" | "defined") => {
    const row = byLevel.find((r) => r.level === level)
    return row == null || row.evaluable === 0 ? null : `${SPLIT_WORD[level]} ${rightOf(row)} of ${row.evaluable}`
  }
  const parts = [part("certified"), part("defined")].filter((p): p is string => p != null)
  return parts.length === 0 ? null : parts.join(" · ")
}

/** What a level with no questions says, in its glossary word: "No Inferred questions", "No Hand-off checks". */
const NONE_OF_LEVEL: Partial<Record<LevelAccuracy["level"], string>> = {
  inferred: `No ${KEY_DISPLAY.inferred.word} questions in this benchmark`,
  handoff_check: `No ${KEY_DISPLAY.handoff.word}s in this benchmark`,
}

/** A figure beside the headline: right of checked, how many couldn't be checked, or that the level holds none. */
export function apartText(row: LevelAccuracy): string {
  if (row.total === 0) {
    return NONE_OF_LEVEL[row.level] ?? `No ${KEY_DISPLAY[WORD_OF_LEVEL[row.level]].word} questions in this benchmark`
  }
  if (row.evaluable === 0) return `None of ${row.total} could be checked`
  return `${rightOf(row)} of ${row.evaluable} right`
}

/** LV1 (benchmark.yaml §1 draft): an unscored question may still have a calculation or expected answer. */
export function notScoredText(row: LevelAccuracy | undefined): string | null {
  if (row == null || row.total === 0) return null
  return row.total === 1
    ? "1 not scored: this answer wasn't checked and doesn't count toward accuracy"
    : `${row.total} not scored: these answers weren't checked and don't count toward accuracy`
}
