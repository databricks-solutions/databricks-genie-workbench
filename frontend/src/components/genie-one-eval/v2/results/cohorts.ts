import type { ChangeSummary, QuestionResult, RunChanges, RunDetail, RunHeadline } from "@/types"

/** A count can validate a supplied membership list, never stand in for one. */
export function exactIds(ids: readonly string[] | null | undefined, count: number | null): ids is readonly string[] {
  return Array.isArray(ids) && ids.length === count && ids.every((id) => typeof id === "string" && id.trim() !== "")
    && new Set(ids).size === count
}

const countKeys = ["shared_questions", "evaluable_in_both", "improved", "regressed", "unchanged"] as const
type CountedSummary = ChangeSummary & Record<typeof countKeys[number], number>

/** The three answer outcomes partition only the questions checked in both runs. */
export function hasChangeCounts(summary: ChangeSummary): summary is CountedSummary {
  const { shared_questions: shared, evaluable_in_both: checked, improved, regressed, unchanged } = summary
  const count = (n: number | null): n is number => n != null && Number.isSafeInteger(n) && n >= 0
  return summary.comparable === true && count(shared) && shared > 0 && count(checked) && checked <= shared
    && count(improved) && count(regressed) && count(unchanged) && improved + regressed + unchanged === checked
}

function changeIds(changes: RunChanges, detail?: RunDetail) {
  const { summary, regressed_ids: regressed, improved_ids: improved, unchanged_ids: unchanged,
    new_ids: added, retired_ids: retired } = changes
  if (!exactIds(regressed, summary.regressed) || !exactIds(improved, summary.improved)
    || !exactIds(unchanged, summary.unchanged) || !added || !exactIds(added, added.length)
    || !retired || !exactIds(retired, retired.length)) return null

  const current = [...regressed, ...improved, ...unchanged, ...added]
  if (new Set([...current, ...retired]).size !== current.length + retired.length) return null
  if (detail) {
    const questions = new Set(detail.questions.map((q) => q.question_id))
    // Contaminated questions can be absent from every list, so this is a bound, not equality.
    if (questions.size !== detail.questions.length || summary.shared_questions == null
      || summary.shared_questions + added.length > questions.size || current.some((id) => !questions.has(id))
      || retired.some((id) => questions.has(id))) return null
  }
  return { regressed, improved, unchanged, new: added, retired }
}

/** An explicit comparison needn't use the baseline. Baseline reads must still match the published pair.
 * Keep trustworthy totals available as text even when the membership can't support a drill. */
export function comparisonFor(changes: RunChanges, runId: string, withRunId: string,
  target: "selected" | "baseline", detail?: RunDetail) {
  const summary = changes?.summary
  if (!runId || !withRunId || runId === withRunId || changes?.run_id !== runId || summary?.with_run_id !== withRunId) return null
  if (summary.comparable === false) return { status: "not_comparable", reason: summary.reason } as const
  if (!hasChangeCounts(summary)) return null
  if (target !== "selected" && changes.baseline != null && changes.baseline.run_id !== withRunId) return null
  if (detail) {
    const { baseline, vs_baseline: published } = detail.run
    if (detail.run.run_id !== runId || !published?.comparable || published.with_run_id !== withRunId
      || (baseline && baseline.run_id !== withRunId) || published.versions_differ !== summary.versions_differ
      || countKeys.some((key) => published[key] !== summary[key])) return null
  }
  return { status: "comparable", summary, ids: changeIds(changes, detail) } as const
}

/** Only a complete curated run has one known answer population. A benchmark may also include held-out or Inferred rows. */
export function uncheckedIds(headline: RunHeadline, questions: readonly QuestionResult[] | undefined) {
  if (!questions || !headline.not_evaluable || !exactIds(questions.map((q) => q.question_id), headline.total)
    || questions.some((q) => q.redaction || q.answer_outcome === undefined)) return null
  const ids = questions.filter((q) => q.answer_outcome === null).map((q) => q.question_id)
  return ids.length === headline.not_evaluable && headline.total === headline.evaluable + ids.length ? ids : null
}
