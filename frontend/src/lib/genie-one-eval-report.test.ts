import { describe, expect, it } from "vitest"
import { HIDDEN_RECOMMENDATION, recommendation, runSummary } from "@/components/genie-one-eval/fixtures"
import { REPORT_WRITING_LINE, REPORT_WRITING_TEXT, leadMarkdown, reportLead, reportPayload } from "./genie-one-eval-report"
import type { RunHeadline, RunSummary } from "@/types"

const headline = (right: number | null, evaluable: number, extra: Partial<RunHeadline> = {}): RunHeadline => ({
  right, evaluable, total: 40, value: right == null || evaluable === 0 ? null : right / evaluable,
  reason: right == null ? "nothing_evaluable" : null, not_evaluable: 40 - evaluable, not_evaluable_by_reason: {},
  partial: false, consistent: null, consistency_evaluable: 0, ...extra,
})
const VS = {
  with_run_id: "r-base", comparable: true, reason: null, versions_differ: false, shared_questions: 40,
  evaluable_in_both: 37, improved: 3, regressed: 5, unchanged: 29, delta_pts: -6,
}
const run = (over: Partial<RunSummary> = {}): RunSummary => runSummary({
  run_id: "r-new", question_set_name: "Finance + Sales", started_at: "2026-11-06T14:02:00Z", status: "succeeded",
  headline: headline(26, 37), baseline: { run_id: "r-base", chosen_by: "person", set_by: null, set_at: null },
  vs_baseline: VS, retest_of: null, ...over,
})
const BASE = runSummary({ run_id: "r-base", started_at: "2026-10-28T10:00:00Z", headline: headline(28, 37) })
const STALE = recommendation({
  recommendation_id: "a".repeat(64), category: "stale_context", action: "update_page", target_ref: "page:p-invoices",
  owner_role: "source_owner", owner_ref: "dana.lee", evidence: { step: 2, question_ids: ["q1", "q2", "q3", "q4", "q5"] },
  expected_effect: { question_ids: ["q1", "q2", "q3", "q4", "q5"] },
})
const NAMES = new Map([["p-invoices", "Invoices"]])
const BENCH = recommendation({ recommendation_id: "b".repeat(64), lever: "benchmark_fix", category: "benchmark_fix", evidence: { question_ids: ["q9"] } })

describe("wi_ux2_09 the report leads with the headline, the main cause and the top fix (AC-WI-UX2-09.5)", () => {
  it("wi_ux2_09 the title, the headline against the baseline, the main cause and the top fix, in words", () => {
    const lead = reportLead(run(), BASE, [STALE, recommendation()], NAMES)
    expect(lead).toEqual({
      title: "Genie One in Finance + Sales · 6 Nov 2026",
      partial: false,
      headline: "Answer accuracy 70% (26 of 37 right), down 6 points from 28 Oct.",
      cause: "The main cause: Stale context (5 questions).",
      fix: "The top fix: Update the Page Invoices, for dana.lee · Source owner (fixes 5 questions).",
    })
  })

  it("wi_ux2_09 up, no change, and no arrow when the pair can't be compared", () => {
    expect(reportLead(run(), runSummary({ ...BASE, headline: headline(24, 37) }), []).headline)
      .toBe("Answer accuracy 70% (26 of 37 right), up 5 points from 28 Oct.")
    expect(reportLead(run(), runSummary({ ...BASE, headline: headline(26, 37) }), []).headline)
      .toBe("Answer accuracy 70% (26 of 37 right), no change from 28 Oct.")
    expect(reportLead(run({ vs_baseline: { ...VS, comparable: false, reason: "other_identity" } }), BASE, []).headline)
      .toBe("Answer accuracy 70% (26 of 37 right).")
    expect(reportLead(run(), null, []).headline).toBe("Answer accuracy 70% (26 of 37 right).")
  })

  it("wi_ux2_09 nothing evaluable, and no headline at all, say so, never 0%", () => {
    expect(reportLead(run({ headline: headline(null, 0) }), BASE, []).headline).toBe("No questions could be checked.")
    expect(reportLead(run({ headline: null }), BASE, []).headline).toBe("This run has no headline.")
  })

  it("wi_ux2_09 a partial run is marked partial in the title", () => {
    expect(reportLead(run({ status: "partial" }), BASE, []).partial).toBe(true)
    expect(reportLead(run({ headline: headline(26, 37, { partial: true }) }), BASE, []).partial).toBe(true)
    expect(leadMarkdown(reportLead(run({ status: "partial" }), BASE, null))).toMatch(/^# Genie One in Finance \+ Sales · 6 Nov 2026 \(partial\)\n/)
  })

  it("wi_ux2_09 the cause and fix lines before the fixes load, with none, and with only a benchmark fix", () => {
    const loading = reportLead(run(), BASE, null)
    expect([loading.cause, loading.fix]).toEqual([null, null])
    // The main cause is the Summary's first cause row, a benchmark fix's included; the top fix is never one.
    expect(reportLead(run(), BASE, [BENCH])).toMatchObject({ cause: "The main cause: Benchmark fix (1 question).", fix: "No fixes proposed." })
    expect(reportLead(run(), BASE, [])).toMatchObject({ cause: "The wrong answers have no cause listed.", fix: "No fixes proposed." })
    expect(reportLead(run({ headline: headline(37, 37) }), BASE, [])).toMatchObject({ cause: "No wrong answers.", fix: "No fixes proposed." })
  })

  it("wi_ux2_09 a cause the app doesn't know reads as another cause, never its code; an owner it can't find isn't named", () => {
    const odd = recommendation({ ...STALE, category: "brand_new_category" })
    expect(reportLead(run(), BASE, [odd]).cause).toBe("The main cause: Another cause (5 questions).")
    expect(reportLead(run(), BASE, [HIDDEN_RECOMMENDATION]).fix).toBe("The top fix: Hidden from this identity: main.finance.mv_churn (fixes 1 question).")
  })

  it("wi_ux2_10 the top fix names an agent as Genie One cites it, else 'this agent', never its space ID (AC-WI-UX2-10.1)", () => {
    const seed = recommendation({ ...STALE, action: "seed_benchmark", target_ref: "agent:01f19f413ccc", owner_ref: "platform_admin:metastore" })
    expect(reportLead(run(), BASE, [seed], new Map([["01f19f413ccc", "Fleet Ops agent"]])).fix).toMatch(/^The top fix: Seed Auto-Optimize benchmarks for Fleet Ops agent\b/)
    expect(reportLead(run(), BASE, [seed]).fix).toMatch(/^The top fix: Seed Auto-Optimize benchmarks for this agent\b/)
    expect(reportLead(run(), BASE, [seed]).fix).not.toMatch(/01f19/)
    expect(reportLead(run(), BASE, [STALE]).fix).toBe("The top fix: Update this Page, for dana.lee · Source owner (fixes 5 questions).")
  })
})

describe("wi_ux2_09 Download .md and Copy carry one payload: the lead, then the report (AC-WI-UX2-09.5, AC-WI-M2-26.1)", () => {
  it("wi_ux2_09 the payload is the lead's Markdown, a blank line, then the report as the API sent it", () => {
    const lead = reportLead(run(), BASE, [STALE], NAMES)
    const report = "# Genie One Eval report\n\nScope finance.\n"
    expect(leadMarkdown(lead)).toBe([
      "# Genie One in Finance + Sales · 6 Nov 2026", "",
      "Answer accuracy 70% (26 of 37 right), down 6 points from 28 Oct.", "",
      "The main cause: Stale context (5 questions).", "",
      "The top fix: Update the Page Invoices, for dana.lee · Source owner (fixes 5 questions).", "",
    ].join("\n"))
    expect(reportPayload(lead, report)).toBe(`${leadMarkdown(lead)}\n${report}`)
    expect(reportPayload(lead, report).endsWith(report)).toBe(true)
  })

  it("wi_ux2_09 lines not known yet are left out of the Markdown, never written as blanks", () => {
    expect(leadMarkdown(reportLead(run(), BASE, null))).toBe(
      "# Genie One in Finance + Sales · 6 Nov 2026\n\nAnswer accuracy 70% (26 of 37 right), down 6 points from 28 Oct.\n")
  })

  it("wi_ux2_09 the writing state's copy is the spec's", () => {
    expect(REPORT_WRITING_TEXT).toBe("Writing the report, about 1 min")
    expect(REPORT_WRITING_LINE).toBe("Writing the report, about 1 min. The report is written when the run finishes.")
  })
})
