/**
 * The Report tab's lead (ux-spec Screen 13): the report leads with
 * the headline, the main cause and the top fix, from the same run, baseline and
 * fixes the Summary reads, so the two can't disagree. The engine's report
 * follows it. Download .md and Copy carry a and the report as one
 * payload.
 */
import { causeText, fixQuestionIds, isBenchmarkFix, ownerTitle, ownerUnknown, dayText } from "@/lib/genie-one-eval-fixes"
import { NO_AGENT_NAMES, REPORT_PENDING_TEXT, recommendationTitle, type AgentNames } from "@/lib/genie-one-eval"
import { arrowPoints, causeRows, headlinePct, questionsText } from "@/lib/genie-one-eval-v2"
import type { Recommendation, RunSummary } from "@/types"

/** Screen 13's writing state. */
export const REPORT_WRITING_TEXT = "Writing the report, about 1 min"
/** The writing state as shown: Screen 13's words, then AC-WI-M2-26.4's. */
export const REPORT_WRITING_LINE = `${REPORT_WRITING_TEXT}. ${REPORT_PENDING_TEXT}.`

export interface ReportLead {
  /** "Genie One in Finance + Sales · 6 Nov 2026". */
  title: string
  /** A partial run is marked so in the title. */
  partial: boolean
  headline: string
  /** Null until the fixes have loaded. */
  cause: string | null
  /** Null until the fixes have loaded. */
  fix: string | null
}

function longDay(iso: string): string | null {
  const d = new Date(iso)
  return Number.isNaN(d.getTime()) ? null : d.toLocaleDateString("en-GB", { day: "numeric", month: "short", year: "numeric" })
}

function headlineLine(run: RunSummary, baseline: Pick<RunSummary, "started_at" | "headline"> | null): string {
  const h = run.headline
  if (h == null) return "This run has no headline."
  const pct = headlinePct(h)
  if (pct == null || h.right == null) return "No questions could be checked."
  const points = arrowPoints(run, baseline)
  const from = baseline == null ? null : dayText(baseline.started_at) ?? "the baseline"
  const change = points == null || from == null ? ""
    : points === 0 ? `, no change from ${from}`
      : `, ${points < 0 ? "down" : "up"} ${Math.abs(points)} ${Math.abs(points) === 1 ? "point" : "points"} from ${from}`
  // The pre-walk review 3.1: a benchmark run's figure is its Certified-or-Defined headline, and says so
  const of = h.levels != null ? "Certified or Defined right" : "right"
  return `Answer accuracy ${pct}% (${h.right} of ${h.evaluable} ${of})${change}.`
}

function causeLine(run: RunSummary, recs: readonly Recommendation[]): string | null {
  const top = causeRows(recs)[0]
  if (top != null) return `The main cause: ${causeText(top)} (${questionsText(top.questionIds.length)}).`
  const h = run.headline
  if (h == null || h.right == null) return null
  return h.evaluable - h.right > 0 ? "The wrong answers have no cause listed." : "No wrong answers."
}

function fixLine(recs: readonly Recommendation[], names: AgentNames): string {
  // The API lists fixes ranked; a benchmark fix corrects the answer key, not Genie One's context.
  const top = recs.find((r) => !isBenchmarkFix(r))
  if (top == null) return "No fixes proposed."
  const owner = ownerUnknown(top) ? "" : `, for ${ownerTitle(top)}`
  const n = fixQuestionIds(top).length
  return `The top fix: ${recommendationTitle(top, names)}${owner}${n > 0 ? ` (fixes ${questionsText(n)})` : ""}.`
}

/** `recs` is null until the run's fixes have loaded; `baseline` null when there's none to show; `names` from the run's citations. */
export function reportLead(
  run: RunSummary,
  baseline: Pick<RunSummary, "started_at" | "headline"> | null,
  recs: readonly Recommendation[] | null,
  names: AgentNames = NO_AGENT_NAMES,
): ReportLead {
  const name = run.question_set_name?.trim() || "this question set"
  const day = longDay(run.started_at)
  return {
    title: day == null ? `Genie One in ${name}` : `Genie One in ${name} · ${day}`,
    partial: run.status === "partial" || run.headline?.partial === true,
    headline: headlineLine(run, baseline),
    cause: recs == null ? null : causeLine(run, recs),
    fix: recs == null ? null : fixLine(recs, names),
  }
}

/** The lead as Markdown: its title, then each line known so far. */
export function leadMarkdown(lead: ReportLead): string {
  const lines = [`# ${lead.title}${lead.partial ? " (partial)" : ""}`, lead.headline, lead.cause, lead.fix]
  return lines.filter((l): l is string => l != null).join("\n\n") + "\n"
}

/** What Download .md and Copy carry: a, then the report as the API sent it. */
export function reportPayload(lead: ReportLead, report: string): string {
  return `${leadMarkdown(lead)}\n${report}`
}
