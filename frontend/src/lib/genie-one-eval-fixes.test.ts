import { describe, expect, it } from "vitest"
import { FIXTURE_V2, principalOf, recommendationIdOf, runIdOf } from "@/components/genie-one-eval/v2/fixtures-v2"
import { FIX_WITHHELD_TEXT, WITHHELD_PLACEHOLDER } from "@/lib/genie-one-eval"
import {
  assetBlocks,
  awaitingFixes,
  comparedWithText,
  fillSlots,
  fixesCsv,
  fixesMarkdown,
  fixQuestionIds,
  fixStateOf,
  fixVerdict,
  groupFixes,
  guardRunOf,
  knownSlotValues,
  mergeFixes,
  needsPersonText,
  openSlots,
  personText,
  retestAsksText,
  retestBatch,
  retestPlan,
  retestSizeText,
  slotParts,
  slotsOf,
} from "@/lib/genie-one-eval-fixes"
import { groupSets } from "@/lib/genie-one-eval-v2"
import type { FixState, Recommendation, RunSummary, Verification } from "@/types"

const F = FIXTURE_V2
/** A verdict's detail as uc 1.64 writes it, as counts. The fix read 6, the control 6. */
const DETAIL: Verification["detail"] = {
  control: { read: 6, recovered: 1, not_recovered: 5, p_value: 0.2 },
  fix: { read: 6 },
  held_out: { read: 2, now_pass: 1 },
  inferred: { count: 1 },
  repeatability: { count: 0 },
  worse_reason: null,
}
const fix = (n: number) => F.recommendations.find((r) => r.recommendation_id === recommendationIdOf(n))!

function withState(rec: Recommendation, fix_state: FixState | undefined, verification: Partial<Verification> | null = null): Recommendation {
  const v: Verification | null = verification == null ? null : {
    before_run_id: runIdOf(8), retest_run_id: runIdOf(9), improved: 0, regressed: 0, changed: 0, p_value: null,
    must_never_break_breaks: [], must_never_break: "checked", result: "verified", verified_at: "2026-11-07T10:00:00", ...verification,
  }
  return { ...rec, fix_state, verification: v }
}

describe("wi_ux2_07 a fix's one state, in the spec's words", () => {
  const rec = fix(1)

  it("wi_ux2_07 proposed shows its confidence word; an absent state is proposed (api 1.21)", () => {
    expect(fixVerdict(withState(fix(2), "proposed"), { me: null }).text).toBe("Proposed · Likely")
    expect(fixStateOf({ fix_state: undefined })).toBe("proposed")
  })

  it("wi_ux2_07 applied names the day and who; the signed-in person is 'you'", () => {
    expect(fixVerdict(rec, { me: null }).text).toBe("Applied 6 Nov by Dana Lee · Awaiting retest")
    expect(fixVerdict(rec, { me: "dana lee" }).text).toBe("Applied 6 Nov by you · Awaiting retest")
    expect(personText("Dana Lee", "someone else")).toBe("Dana Lee")
  })

  it("wi_ux2_07 retesting counts the retest's asks when its progress is known", () => {
    expect(fixVerdict(withState(rec, "retesting"), { me: null, retest: { done: 9, total: 30 } }).text).toBe("Retesting · 9 of 30 asks")
    expect(fixVerdict(withState(rec, "retesting"), { me: null }).text).toBe("Retesting")
  })

  it("wi_ux2_07 verified gives the counts and how must-never-break was read", () => {
    expect(fixVerdict(withState(rec, "verified", { improved: 5, regressed: 0, changed: 5 }), { me: null }).text)
      .toBe("Verified · 5 improved, 0 regressed · must-never-break held")
    expect(fixVerdict(withState(rec, "verified", { improved: 5, must_never_break: "no_set" }), { me: null }).text)
      .toBe("Verified · 5 improved, 0 regressed · no must-never-break set")
  })

  it("wi_ux2_07 no effect, regressed and not enough evidence read as the spec's table", () => {
    expect(fixVerdict(withState(rec, "no_effect", { result: "no_effect" }), { me: null }).text).toBe("No effect · 0 answers changed")
    expect(fixVerdict(withState(rec, "regressed", { result: "regressed", must_never_break_breaks: ["q-001", "q-002"] }), { me: null }).text)
      .toBe("Worse · 2 must-never-break questions now fail")
    expect(fixVerdict(withState(rec, "regressed", { result: "regressed", must_never_break_breaks: ["q-001"] }), { me: null }).text)
      .toBe("Worse · 1 must-never-break question now fails")
    expect(fixVerdict(withState(rec, "not_enough_evidence", { result: "not_enough_evidence", changed: 2 }), { me: null }).text)
      .toBe("Not enough evidence yet: 2 answers changed. Retest it once more runs have landed")
  })

  it.each([1, 0])("R6 uses paired answers, not the five affected questions minus %i Inferred", (count) => {
    const five = { ...rec, expected_effect: { question_ids: ["a", "b", "c", "d", "e"] } }
    const verdict = fixVerdict(withState(five, "no_effect", { result: "no_effect",
      detail: { ...DETAIL, fix: { read: 4 }, inferred: { count } } }), { me: null })
    expect(verdict.text).toBe("No effect · 0 of 4 comparable answers changed")
  })

  it("R6 keeps No effect below the verification minimum and doesn't infer missing pairs", () => {
    const text = (read: number | null) => fixVerdict(withState(rec, "no_effect", { result: "no_effect",
      detail: { ...DETAIL, fix: read == null ? null : { read } } }), { me: null }).text
    expect(text(1)).toBe("No effect · 0 of 1 comparable answer changed")
    expect(text(3)).toBe("No effect · 0 of 3 comparable answers changed")
    for (const read of [null, -1, NaN, 1.5]) expect(text(read)).toBe("No effect · 0 answers changed")
  })

  it("R6 distinguishes an unavailable count from zero, even when the comparison group is small", () => {
    const text = (read: number | null) => fixVerdict(withState(rec, "not_enough_evidence", {
      result: "not_enough_evidence", detail: { ...DETAIL, fix: read == null ? null : { read },
        control: { read: 1, recovered: 0, not_recovered: 1, p_value: null } },
    }), { me: null }).text
    expect(text(null)).toContain("0 answers changed")
    expect(text(null)).not.toContain("0 of")
    expect(text(0)).toContain("0 of the fix's questions and 1 control question could be compared")
  })

  it("R6 held-out results describe this run only, not a comparison with the before run", () => {
    const verdict = fixVerdict(withState(rec, "no_effect", { result: "no_effect",
      detail: { ...DETAIL, held_out: { read: 0, now_pass: 0 } } }), { me: null })
    expect(verdict.lines).toContain("No held-out answers checked in this run")
  })

  it("RT-3 verified names the fix against its control, and its held-out and Inferred parts on their own lines", () => {
    const r = fixVerdict(withState(rec, "verified", { improved: 5, regressed: 0, changed: 5, detail: DETAIL }), { me: null })
    expect(r.text).toBe("Verified · 5 of 6 comparable answers went from wrong to right · must-never-break held")
    expect(r.lines).toContain("1 of 6 other answers went from wrong to right")
    expect(r.lines).toContain("1 of 2 held-out answers right in this run, not counted")
    expect(r.lines).toContain("1 Inferred question not counted")
  })

  it("RT-3 Worse names the reason the engine decided, in RT-1's order", () => {
    const worse = (over: object, extra: object = {}) =>
      fixVerdict(withState(rec, "regressed", { result: "regressed", improved: 0, regressed: 4, changed: 4, ...extra,
        detail: { ...DETAIL, ...over } }), { me: null }).text
    expect(worse({ worse_reason: "recovered_less_than_control", control: { read: 6, recovered: 6, not_recovered: 0, p_value: null } }))
      .toBe("Worse · 0 of 6 answers improved, compared with 6 of 6 in the comparison group")
    expect(worse({ worse_reason: "more_regressed_than_improved" })).toBe("Worse · 4 of 4 changed answers went from right to wrong")
    expect(fixVerdict(withState(rec, "regressed", { result: "regressed", must_never_break_breaks: ["q-001"],
      detail: { ...DETAIL, worse_reason: "must_never_break" } }), { me: null }).text)
      .toBe("Worse · 1 must-never-break question now fails")
  })

  it("RT-3 Not enough evidence names the MIN_READ floor for each group that is short of it", () => {
    const r = fixVerdict(withState(rec, "not_enough_evidence", { result: "not_enough_evidence", changed: 2,
      detail: { ...DETAIL, fix: { read: 2 } } }), { me: null })
    expect(r.text).toBe("Not enough evidence yet: 2 of the fix's questions and 6 control questions could be compared (verification needs 4 in each group). "
      + "Retest it once more runs have landed")
    expect(r.lines).toContain("1 Inferred question not counted")
  })

  it("W55 (FX-15): the floor names the numbers in plain words, and says why Inferred questions never decide", () => {
    const r = fixVerdict(withState(rec, "not_enough_evidence", { result: "not_enough_evidence", changed: 0,
      detail: { ...DETAIL, fix: { read: 0 }, control: { read: 0, recovered: 0, not_recovered: 0, p_value: null }, inferred: { count: 3 } } }),
    { me: null })
    expect(r.text).toBe("Not enough evidence yet: 0 of the fix's questions and 0 control questions could be compared (verification needs 4 in each group). "
      + "Retest it once more runs have landed")
    expect(r.lines).toContain("3 Inferred questions not counted")
  })

  it("wi_ux2_07 not enough evidence never reads Verified, and an unread must-never-break says so", () => {
    const text = fixVerdict(withState(rec, "not_enough_evidence", { result: "not_enough_evidence", must_never_break: "unproven", changed: 6 }), { me: null }).text
    expect(text).toMatch(/couldn't be checked/)
    expect(text).not.toMatch(/Verified/)
  })

  it("wi_ux2_07 a verdict shows only the numbers its own verification carries, never a 0 made up", () => {
    const another = { result: "verified" as const, improved: 6, changed: 6, must_never_break_breaks: ["q-001"] }
    for (const verification of [null, another]) {
      expect(fixVerdict(withState(rec, "no_effect", verification), { me: null }).text).toBe("No effect")
      expect(fixVerdict(withState(rec, "regressed", verification), { me: null }).text).toBe("Worse")
      expect(fixVerdict(withState(rec, "not_enough_evidence", verification), { me: null }).text)
        .toBe("Not enough evidence yet. Retest it once more runs have landed")
    }
    expect(fixVerdict(withState(rec, "verified", { result: "no_effect", improved: 6 }), { me: null }).text).toBe("Verified")
  })

  it("wi_ux2_07 must-never-break reads held only when it was checked", () => {
    for (const must_never_break of ["not_read", "unproven"] as const) {
      expect(fixVerdict(withState(rec, "verified", { improved: 5, changed: 5, must_never_break }), { me: null }).text)
        .toBe("Verified · 5 improved, 0 regressed")
    }
  })

  it("wi_ux2_07 a state this version doesn't know reads 'Status not known', never a guess", () => {
    expect(fixStateOf({ fix_state: "graduated" as FixState })).toBeNull()
    expect(fixVerdict(withState(rec, "graduated" as FixState), { me: null }).text).toBe("Status not known")
  })
})

describe("wi_ux2_07 missing information is never a placeholder on screen", () => {
  const grant = "GRANT SELECT ON TABLE main.finance.t1 TO `<evaluation-identity>`;\nGRANT SELECT ON TABLE main.finance.t2 TO `<evaluation-identity>`;\n"

  it("wi_ux2_07 in SQL one slot is one value wherever it appears; the run's identity fills it", () => {
    expect(slotsOf(grant)).toEqual([{ key: "<evaluation-identity>", token: "<evaluation-identity>", label: "evaluation identity" }])
    const known = knownSlotValues({ eval_identity: "eval_sp", eval_principal: principalOf(1) })
    expect(fillSlots(grant, "application/sql", {}, known)).not.toMatch(/</)
    expect(openSlots(grant, "application/sql", {}, known)).toEqual([])
  })

  it("wi_ux2_07 the identity is known only for an evaluation SP that recorded its principal", () => {
    expect(knownSlotValues({ eval_identity: "obo_user", eval_principal: null })).toEqual({})
    expect(knownSlotValues({ eval_identity: "eval_sp", eval_principal: "  " })).toEqual({})
    expect(knownSlotValues(null)).toEqual({})
  })

  it("wi_ux2_07 in a draft each slot is its own blank, numbered when a label repeats", () => {
    // The consolidation's two cells read by their place, cited then expected.
    const draft = "| Cited | Expected |\n|---|---|\n| <definition> | <definition> |\n"
    expect(slotsOf(draft, "text/markdown").map((s) => s.label)).toEqual(["cited source's definition", "expected source's definition"])
    expect(slotsOf("<extended description> and <extended description>", "text/markdown").map((s) => s.label))
      .toEqual(["extended description", "extended description (2)"])
    const [a, b] = slotsOf(draft, "text/markdown")
    expect(fillSlots(draft, "text/markdown", { [a.key]: "gross", [b.key]: "net" })).toContain("| gross | net |")
  })

  it("wi_ux2_07 the engine's own slots read as what to write; '<none listed>' is words, not a blank", () => {
    const page = "**Definition:** <to be written by the curator>\n\n**Related assets:** <none listed>\n"
    expect(slotsOf(page, "text/markdown").map((s) => s.label)).toEqual(["definition"])
    expect(slotParts(page, "text/markdown").filter((p) => "text" in p).map((p) => ("text" in p ? p.text : "")).join("")).toContain("none listed")
    expect(needsPersonText(slotsOf(page, "text/markdown"))).toBe("Needs a person: we don't know the definition. Fill it in, then copy.")
  })

  it("wi_ux2_07 an unfilled slot stays open, so Copy stays off", () => {
    expect(openSlots("COMMENT ON TABLE t IS '<extended description>';", "application/sql", { "<extended description>": "  " })).toHaveLength(1)
  })
})

describe("wi_ux2_07 several assets: a block and a Copy per asset", () => {
  it("wi_ux2_07 SQL with several statements splits, comments kept with their statement", () => {
    const sql = "-- first\nGRANT SELECT ON TABLE a TO `x`;\n-- second\nGRANT SELECT ON TABLE b TO `x`;\n"
    expect(assetBlocks(sql, "application/sql")).toEqual(["-- first\nGRANT SELECT ON TABLE a TO `x`;", "-- second\nGRANT SELECT ON TABLE b TO `x`;"])
  })

  it("wi_ux2_07 one statement, or any text that isn't SQL, is one block", () => {
    expect(assetBlocks(fix(1).proposed_content, "application/sql")).toEqual([fix(1).proposed_content])
    expect(assetBlocks("a;\nb;\n", "text/markdown")).toEqual(["a;\nb;\n"])
  })
})

describe("wi_ux2_07 grouping", () => {
  it("wi_ux2_07 by owner keeps the API's order; owners nobody found go last, in Who owns this?", () => {
    const orphan = { ...fix(2), recommendation_id: recommendationIdOf(9), owner_role: "source_owner", owner_ref: "platform_admin:metastore" }
    const sections = groupFixes([orphan, fix(1), fix(2)], "owner")
    expect(sections.map((s) => s.title)).toEqual(["Dana Lee · Source owner", "Curator · finance-curators", "Who owns this?"])
    expect(sections.at(-1)?.unknownOwner).toBe(true)
  })

  it("wi_ux2_07 by cause orders the causes by the step they sit at, then by name", () => {
    const sections = groupFixes([fix(4), fix(1), fix(2)], "cause")
    const steps = sections.map((s) => s.fixes[0].evidence.step as number)
    expect(steps).toEqual([2, 2, 4])
    expect(sections[0].title.localeCompare(sections[1].title)).toBeLessThan(0)
  })
})

describe("wi_ux2_07 Retest now: what it asks, how long, against what", () => {
  const runs = F.runs
  const groups = groupSets(F.questionSets, runs)
  const target = groups[0]

  it("wi_ux2_07 the guard is the set's newest must-never-break run that isn't a retest; none for a target-less set", () => {
    const guardRun: RunSummary = { ...F.current, run_id: runIdOf(20), set_kind: "must_never_break", questions_total: 10, retest_of: null }
    const withGuard = groupSets(F.questionSets, [...runs, guardRun])
    const tgt = withGuard.find((g) => g.key.endsWith("|target")) ?? null
    expect(guardRunOf(withGuard, tgt)?.run_id).toBe(runIdOf(20))
    expect(guardRunOf(groups, target)).toBeNull()
    expect(guardRunOf(groups, null)).toBeNull()
  })

  it("wi_ux2_07 the plan re-asks the fix's questions plus must-never-break, with the before run's repeats", () => {
    const guard: RunSummary = { ...F.current, run_id: runIdOf(20), questions_total: 10 }
    const plan = retestPlan([fix(1)], runs, guard, 4, Date.parse("2026-11-07T10:00:00"))
    const own = (fix(1).expected_effect.question_ids as string[]).length
    expect(plan.questions).toBe(own + 10)
    expect(plan.before?.run_id).toBe(runIdOf(8))
    expect(retestAsksText(plan)).toBe(`Re-asks the ${own} questions this fix should change, plus the 10 questions that must never break, so a regression elsewhere shows up too.`)
    expect(retestSizeText(plan)).toMatch(new RegExp(`^${own + 10} questions × 2 repeats · `))
    expect(comparedWithText(plan)).toMatch(/^Compared with: the run before the fix was applied \(6 Nov, 14:02\)$/)
  })

  it("wi_ux2_07 an unknown time or cost says so, never a number", () => {
    const plan = retestPlan([fix(1)], runs, null, null, Date.parse("2026-11-07T10:00:00"))
    expect(retestSizeText(plan)).toMatch(/time not known yet · cost not known yet$/)
    expect(retestAsksText(plan)).toMatch(/no must-never-break run yet/)
  })

  it("wi_ux2_07 an application under 10 minutes old is flagged, an older one isn't", () => {
    const at = Date.parse(fix(1).applied!.applied_at)
    expect(retestPlan([fix(1)], runs, null, null, at + 4 * 60_000).appliedMinutesAgo).toBe(4)
    expect(retestPlan([fix(1)], runs, null, null, at + 11 * 60_000).appliedMinutesAgo).toBeNull()
  })

  it("wi_ux2_07 Retest applied fixes takes those applied against one run; benchmark fixes never wait", () => {
    const a = fix(1)
    const b = { ...fix(2), fix_state: "not_enough_evidence" as const, applied: { ...a.applied!, before_run_id: runIdOf(8) } }
    const c = { ...fix(2), recommendation_id: recommendationIdOf(7), fix_state: "applied" as const, applied: { ...a.applied!, before_run_id: runIdOf(6) } }
    const bench = { ...fix(2), recommendation_id: recommendationIdOf(8), lever: "benchmark_fix" as const, fix_state: "applied" as const }
    const awaiting = awaitingFixes([a, b, c, bench, fix(3)])
    expect(awaiting.map((r) => r.recommendation_id)).toEqual([a, b, c].map((r) => r.recommendation_id))
    expect(retestBatch(awaiting).map((r) => r.recommendation_id)).toEqual([a, b].map((r) => r.recommendation_id))
  })
})

describe("wi_ux2_07 Export list", () => {
  const verified = withState(fix(1), "verified", { improved: 6, changed: 6,
    detail: { ...DETAIL, direct: { schema_version: 1, kind: "agent_calculation", recovered: 0, still_missing: 6, excluded: 0, reason: null } } })

  const formats = [
    ["Markdown", (r: Recommendation) => fixesMarkdown("Fixes", [r], null)],
    ["CSV", (r: Recommendation) => fixesCsv([r], null)],
  ] as const

  it.each(formats)("%s separates the direct result from answer impact, even with a protected break", (_, exportFix) => {
    const output = exportFix(verified)
    expect(output).toContain("Calculation and final answer: 0 matched, 6 still wrong.")
    expect(output).toContain("Answer impact: Verified · 6 of 6 comparable answers")
    expect(output).toContain("went from failing to passing the benchmark check")
    expect(output).not.toContain("comparable answers went from wrong to right")
    const broken = exportFix(withState(verified, "regressed", {
      ...verified.verification, result: "regressed", must_never_break_breaks: ["private-question"],
    }))
    expect(broken).toContain("Answer impact: Worse")
    expect(broken.indexOf("1 must-never-break question now fails")).toBeGreaterThan(-1)
    expect(broken.indexOf("1 must-never-break question now fails")).toBeLessThan(broken.indexOf("Calculation and final answer"))
    expect(broken).not.toContain("private-question")
  })

  it.each(formats)("%s distinguishes unknown from zero and omits withheld content and evidence", (_, exportFix) => {
    const legacy = exportFix(withState(verified, "verified", { must_never_break: "unproven" }))
    expect(legacy).toContain("Direct check unavailable")
    expect(legacy).toContain("must-never-break questions couldn't be checked")
    expect(legacy).toContain("Answer impact: Verified")
    for (const hidden of [{ target_ref: WITHHELD_PLACEHOLDER }, { proposed_content: WITHHELD_PLACEHOLDER }]) {
      const withheld = exportFix({ ...verified, target_ref: "table:private-target", owner_ref: "private-owner",
        proposed_content: "private-text", ...hidden })
      expect(withheld).toContain(FIX_WITHHELD_TEXT)
      expect(withheld).not.toMatch(/private-|Verified|6 still wrong|6 comparable|withheld:/)
    }
  })

  it("wi_ux2_07 Markdown is grouped by owner with each fix's state, benchmark fixes apart", () => {
    const bench = { ...fix(2), recommendation_id: recommendationIdOf(8), lever: "benchmark_fix" as const, title: "x" }
    const md = fixesMarkdown("Fixes", [fix(1), fix(2), bench], null)
    expect(md).toMatch(/^# Fixes\n\n## Dana Lee · Source owner\n\n### 1\. /)
    expect(md).toContain("Applied 6 Nov by Dana Lee · Awaiting retest")
    expect(md).toContain("## Benchmark fixes (the ground truth looked wrong)")
  })

  it("wi_ux2_07 CSV has a header, one row per fix, and quotes a cell with a comma, quote or line break", () => {
    const csv = fixesCsv([fix(1)], null)
    const lines = csv.split("\r\n")
    expect(lines[0]).toBe("Owner,Fix,Status,Cause,Questions,Benchmark fix,Ready to apply")
    expect(csv).toContain('"COMMENT ON TABLE finance.fct_invoices_v1 IS\n\'Deprecated: superseded by finance.mv_revenue. Use mv_revenue for net revenue.\';"')
    expect(csv.endsWith("\r\n")).toBe(true)
  })
})

describe("P1 8: one card per fix, not one per question split", () => {
  /** A near-duplicate: the same fix for the same owner and cause, asked a different slice of the questions. */
  const split = (id: string, question_ids: string[], over: Partial<Recommendation> = {}): Recommendation => ({
    ...fix(4), recommendation_id: id, expected_effect: { question_ids }, ...over,
  })

  it("the same owner, cause and fix, split by question count, is one fix asked the union of its questions", () => {
    const recs = [split("a1", ["q1", "q2"]), split("a2", ["q2", "q3"]), split("a3", ["q4"])]
    const { fixes, members } = mergeFixes(recs)
    expect(fixes).toHaveLength(1)
    expect(fixes[0].recommendation_id).toBe("a1")
    expect(fixQuestionIds(fixes[0])).toEqual(["q1", "q2", "q3", "q4"])
    expect(members.get("a1")!.map((r) => r.recommendation_id)).toEqual(["a1", "a2", "a3"])
  })

  it("one owner and one cause, but a different fix (its title or text), stays a card of its own", () => {
    const { fixes } = mergeFixes([split("b1", ["q1"]), split("b2", ["q2"], { target_ref: "agent:other_agent" })])
    expect(fixes.map((r) => r.recommendation_id)).toEqual(["b1", "b2"])
  })

  it("a split whose members differ in state stays split: a card never shows another member's state", () => {
    const { fixes } = mergeFixes([withState(split("c1", ["q1"]), "applied"), withState(split("c2", ["q2"]), "proposed")])
    expect(fixes).toHaveLength(2)
  })

  it("a merged fix is one card in each grouping, and an unmerged recommendation is returned as it was", () => {
    const only = fix(1)
    const recs = [split("d1", ["q1"]), split("d2", ["q2"]), only]
    const { fixes, members } = mergeFixes(recs)
    expect(fixes).toHaveLength(2)
    expect(fixes[1]).toBe(only)
    expect(members.get(only.recommendation_id)).toEqual([only])
    const sections = groupFixes(fixes, "owner")
    expect(sections.flatMap((s) => s.fixes)).toHaveLength(2)
  })
})

// Lane M24i (the the wait before a fair retest is one number, SETTLE_MINUTES, in every line
// that names it (the Mark applied toast and the retest dialog's note), never a second literal.
describe("M24i the settle wait reads from one source", async () => {
  const fixes = await import("./genie-one-eval-fixes")
  it("M24i the toast and the dialog's note name SETTLE_MINUTES", () => {
    expect(fixes.MARKED_APPLIED_TEXT).toContain(`about ${fixes.SETTLE_MINUTES} minutes`)
    expect(fixes.settleNoteText(3)).toBe(
      `Applied 3 minutes ago. Applied fixes may take a few minutes to reach Genie One; waiting until ${fixes.SETTLE_MINUTES} minutes have passed gives a fairer retest.`)
    expect(fixes.settleNoteText(0)).toMatch(/^Applied under a minute ago\./)
    expect(fixes.settleNoteText(1)).toMatch(/^Applied 1 minute ago\./)
  })
})
