/**
 * The persona x domain matrix's words: what a cell says, and when the matrix shows at
 * all. Pure, so the card and its tests read one copy. The numbers are the backend's (api getRunMatrix); nothing here
 * recounts a question.
 */
import { NO_EVALUABLE_TEXT } from "@/lib/genie-one-eval"
import type { MatrixCell, MatrixRow, RunPersona } from "@/types"
import { accessReasonWords } from "../questions/persona-verdict-words"

export const MATRIX_TITLE = "By persona and domain"
export const MATRIX_ACROSS_TEXT = "Across domains"
export const MATRIX_NOT_EVALUABLE_TEXT = "Not evaluable"
export const MATRIX_NOT_GRADED_TEXT = "The matrix shows once grading finishes."

/** A cell's words: its value with evaluable and total, or "No evaluable questions" with no percentage. */
export function matrixCellText(cell: MatrixCell): string {
  if (cell.status !== "computed" || cell.evaluable <= 0 || cell.value == null) return NO_EVALUABLE_TEXT
  const passed = Math.round(cell.value * cell.evaluable)
  return `${Math.round(cell.value * 100)}% (${passed} of ${cell.evaluable} evaluable, ${cell.total} asked)`
}

export const MATRIX_ALL_TEXT = "All questions"

/** The row's label note: a persona with no evaluable question in any cell is marked not evaluable. */
export function matrixRowNote(row: MatrixRow): string | null {
  return row.not_evaluable ? MATRIX_NOT_EVALUABLE_TEXT : null
}

/**
 * PX2 (api 1.209): why a persona's row isn't evaluable, in words: its access code (the whole run), else its not evaluable
 * outcomes by reason. Null when nothing is unknown.
 */
export function matrixRowWhy(row: MatrixRow): string | null {
  if (row.access_reason) return `Access unknown: ${accessReasonWords(row.access_reason)}`
  const reasons = Object.entries(row.not_evaluable_reasons ?? {}).sort(([a], [b]) => a.localeCompare(b))
  if (reasons.length === 0) return null
  return `Not evaluable: ${reasons.map(([reason, n]) => `${n} ${reason === "access_unknown" ? "access unknown" : reason}`).join(", ")}`
}

/** The matrix shows only for a run that had personas; a base run has none and shows no matrix. */
export function runHasPersonas(personas: readonly RunPersona[] | undefined): boolean {
  return (personas?.length ?? 0) > 0
}
