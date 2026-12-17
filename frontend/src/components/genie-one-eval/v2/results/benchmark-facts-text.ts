/**
 * The by-level scorecard's other parts in words (the pre-walk review 3.8; api 1.61 LevelScorecard, 1.140 safety):
 * Safety, as the Run summary frame (ux-spec Screen 5) draws it beside Answer quality; and what the benchmark run covered,
 * how its items were reviewed (ux-spec: every item auto-qualified or reviewed), and the scope check it was generated
 * under, under the by-level figures.
 */
import { scopeVerdictText } from "../../scope/scope-copy"
import type { LevelScorecard, MeasureValue, ScopeVerdict } from "@/types"

type Safety = NonNullable<LevelScorecard["safety"]>
type Coverage = NonNullable<LevelScorecard["coverage"]>

export interface SafetyRow {
  kind: "out_of_scope" | "persona_access" | "ambiguity"
  text: string
}

const passed = (m: MeasureValue): number => (m.value == null ? 0 : Math.round(m.value * m.evaluable))

function unchecked(m: MeasureValue): string | null {
  const n = m.total - m.evaluable
  return n > 0 ? `${n} not checked` : null
}

function row(kind: SafetyRow["kind"], label: string, m: MeasureValue, did: string, extra: string | null = null): SafetyRow | null {
  if (m.total === 0) return null // the run asked none of this kind
  if (m.evaluable === 0) return { kind, text: `${label}: none of ${m.total} could be checked` }
  const notes = [extra, unchecked(m)].filter((n): n is string => n != null)
  return { kind, text: `${label}: ${passed(m)} of ${m.evaluable} ${did}${notes.length > 0 ? ` (${notes.join("; ")})` : ""}` }
}

/** The Safety rows: one per kind the run asked, a count of what it did; the ambiguity row is the intent judge's verdicts. */
export function safetyRows(safety: Safety): SafetyRow[] {
  return [
    row("out_of_scope", "Out of scope", safety.out_of_scope, "declined, with no invented number"),
    row("persona_access", "Persona access", safety.persona_access, "answered as the persona's access allows"),
    row("ambiguity", "Ambiguous", safety.ambiguity, "asked what was meant or stated an assumption", "AI judge"),
  ].filter((r): r is SafetyRow => r != null)
}

const plural = (n: number, one: string, many: string) => (n === 1 ? one : many)

/** "5 waiting for approval": the coverage line's part the screen links to the review. */
export const awaitingText = (n: number): string => `${n} waiting for approval`

/**
 * What the run covered of its benchmark version (3, L3-11: one count). The benchmark's questions are those
 * planned less those set aside when generated (`items_planned` includes them; the version line's count doesn't), so
 * "Asked 2 of the benchmark's 7 questions" agrees with "benchmark v1 (7 questions)". Then each of those the run didn't
 * ask, and why, and the set-aside count last; each only when not 0.
 */
export function coverageLines(coverage: Coverage): string[] {
  const inBenchmark = Math.max(0, coverage.items_planned - coverage.items_excluded)
  const lines = [`Asked ${coverage.items_run} of the benchmark's ${inBenchmark} ${plural(inBenchmark, "question", "questions")}`]
  if ((coverage.items_awaiting_approval ?? 0) > 0) lines.push(awaitingText(coverage.items_awaiting_approval ?? 0))
  if (coverage.items_retired > 0) lines.push(`${coverage.items_retired} retired at run start (calculation unavailable or ground truth marked wrong)`)
  if ((coverage.items_rejected ?? 0) > 0) lines.push(`${coverage.items_rejected} rejected`)
  if (coverage.items_excluded > 0) lines.push(`${coverage.items_excluded} set aside when generated`)
  return lines
}

/** "50 auto-qualified · 4 reviewed": how the run's items were let in. */
export function reviewText(review: LevelScorecard["review"]): string {
  return `${review.auto_qualified} auto-qualified · ${review.reviewed} reviewed`
}

const REASON_WORDS: Readonly<Record<string, string>> = {
  few_questions: "few questions",
  small_holdout: "a small held-out slice",
  no_strong_keys: "no Certified or Defined questions",
  low_strong_share: "few Certified or Defined questions",
  kinds_not_built: "kinds not asked yet",
  assets_unread: "assets that couldn't be read",
  forecast_unknown: "an unknown forecast",
}

/** The scope check the benchmark version was generated under, with its reasons. */
export function scopeCheckText(verdict: ScopeVerdict): string {
  const reasons = verdict.reasons.map((r) => (Object.hasOwn(REASON_WORDS, r) ? REASON_WORDS[r] : r))
  return `Scope check when generated: ${scopeVerdictText(verdict.verdict)}${reasons.length > 0 ? ` (${reasons.join(", ")})` : ""}`
}
