import { readFileSync } from "node:fs"
import { dirname, join } from "node:path"
import { fileURLToPath } from "node:url"
import { describe, expect, it } from "vitest"
import { FIXTURE_V2, FIX_STATE_VARIANTS, recommendationIdOf, runIdOf } from "@/components/genie-one-eval/v2/fixtures-v2"
import { MIN_READ, fixVerdict } from "@/lib/genie-one-eval-fixes"
import {
  arrowPoints,
  arrowPtsText,
  causeRows,
  durationText,
  fixCounts,
  fixesWaitingText,
  groupOfRef,
  groupSets,
  headlineCountText,
  headlinePct,
  identityKeyOf,
  notComparableText,
  notEvaluableRows,
  ownerShortText,
  setKeyOf,
  setNameOfRun,
  setStateOf,
  shownRunOf,
  sortGroups,
  runSizeText,
  trendRuns,
  versionText,
} from "@/lib/genie-one-eval-v2"
import type { MustNeverBreakStatus, QuestionSetInfo, Recommendation, RunSummary, VerificationResult, VerificationWorseReason } from "@/types"

const F = FIXTURE_V2

function setOf(over: Partial<QuestionSetInfo>): QuestionSetInfo {
  return { ref: "/Volumes/demo/sets/a.yaml", name: "a", scope: "a", kind: "target", question_count: 3, version: "v", error: null, ...over }
}

function runOf(over: Partial<RunSummary>): RunSummary {
  return { ...F.current, ...over }
}

describe("wi_ux2_03 Home's cards", () => {
  it("wi_ux2_03 keys a set by its scope and kind, as the backend keys its baseline", () => {
    expect(setKeyOf("finance-sales", "target")).toBe("finance_sales|target")
    expect(setKeyOf("finance_sales", "target")).toBe(setKeyOf("finance-sales", "target"))
    expect(setKeyOf("finance", "must_never_break")).not.toBe(setKeyOf("finance", "target"))
  })

  it("wi_ux2_03 groups every version of a set and its runs, newest run first", () => {
    const groups = groupSets(F.questionSets, [...F.runs].reverse())
    expect(groups).toHaveLength(1)
    expect(groups[0].name).toBe("Finance + Sales")
    expect(groups[0].runs.map((r) => r.run_id)).toEqual(F.runs.map((r) => r.run_id))
    expect(groupOfRef(groups, F.raw.setRef)).toBe(groups[0])
  })

  it("wi_ux2_03 a set with a validation error is no card; a run of an unlisted set keeps one, named without its version label", () => {
    const sets = [setOf({ ref: "bad", name: "bad", scope: "bad", error: "no questions" })]
    const run = runOf({ question_set_ref: "gone", question_set_name: "old_set (v0a1b2c3d)" })
    const groups = groupSets(sets, [run])
    expect(groups.map((g) => [g.name, g.current])).toEqual([["old_set", null]])
    expect(groupOfRef(groups, "gone")).toBe(groups[0])
    expect(groupOfRef(groups, "bad")).toBeNull()
  })

  it("walk W11: a benchmark run's card is its scope and version, never its dataset's table name", () => {
    const ref = "main.genie_one_eval.benchmark_slice_2__b1"
    const run = runOf({ question_set_ref: ref, question_set_name: ref, scope_id: "slice-2", benchmark_version: 1 })
    const [g] = groupSets([], [run])
    expect(g.name).toBe("slice-2 · benchmark v1")
    expect(setNameOfRun([], run)).toBe("slice-2 · benchmark v1")
    // An authored benchmark, or a run that didn't record its scope, reads its key and the version in the ref.
    const authored = runOf({ question_set_ref: "main.genie_one_eval.benchmark_q3_review__b4", question_set_name: "main.genie_one_eval.benchmark_q3_review__b4", scope_id: null, benchmark_version: null, benchmark_id: "q3_review" })
    expect(groupSets([], [authored])[0].name).toBe("q3_review · benchmark v4")
    expect(groupSets([], [{ ...authored, benchmark_id: null }])[0].name).toBe("q3_review · benchmark v4")
  })

  it("walk W11: two cards of one name say what tells them apart", () => {
    const target = setOf({ ref: "/Volumes/demo/sets/ops.yaml", name: "ops", scope: "airline-ops", kind: "target" })
    const mnb = setOf({ ref: "/Volumes/demo/sets/ops_mnb.yaml", name: "ops_mnb", scope: "airline-ops", kind: "must_never_break" })
    expect(groupSets([target, mnb], []).map((g) => g.name)).toEqual(["airline-ops · Target", "airline-ops · Must never break"])
    // Same kind, different home: a YAML file and an evaluation dataset whose kind isn't known.
    const dataset = setOf({ ref: "main.genie_one_eval.dataset_airline_ops", name: "airline_ops", scope: "airline-ops", kind: null, source: "dataset" })
    expect(groupSets([target, dataset], []).map((g) => g.name)).toEqual(["airline-ops · Target, YAML file", "airline-ops · kind not known, evaluation dataset"])
    // A name used once is left alone.
    expect(groupSets([target], []).map((g) => g.name)).toEqual(["airline-ops"])
  })

  it("wi_ux2_03 the state is the newest run's while it runs or failed, else the shown run's change (G-JDG-20)", () => {
    expect(setStateOf([])).toBe("not_run")
    expect(setStateOf([runOf({ status: "running" }), F.current])).toBe("running")
    expect(setStateOf([runOf({ status: "failed" }), F.current])).toBe("failed")
    expect(setStateOf([F.current])).toBe("regressed")
    expect(setStateOf([F.baselineRun])).toBe("baseline")
    const vs = F.current.vs_baseline!
    expect(setStateOf([runOf({ vs_baseline: { ...vs, regressed: 0 } })])).toBe("improved")
    expect(setStateOf([runOf({ vs_baseline: { ...vs, regressed: 0, improved: 0 } })])).toBe("unchanged")
    expect(setStateOf([runOf({ vs_baseline: { ...vs, comparable: false, reason: "other_identity" } })])).toBe("not_comparable")
    expect(setStateOf([runOf({ status: "cancelled" }), F.current])).toBe("regressed")
  })

  it("wi_ux2_03 a retest is never the shown run: it asked only its fixes' questions", () => {
    const retest = F.runs.find((r) => r.retest_of != null)!
    expect(shownRunOf([retest, F.current])).toBe(F.current)
    expect(shownRunOf([retest])).toBeNull()
  })

  it("wi_ux2_03 'Needs attention' puts regressed, running, failed, not run, then the rest by name (G-JDG-20)", () => {
    const g = (name: string, runs: RunSummary[]) => ({ key: name, name, current: null, versions: [], runs })
    const groups = [
      g("a fine", [F.baselineRun]), g("b not run", []), g("c failed", [runOf({ status: "failed" })]),
      g("d running", [runOf({ status: "queued" })]), g("e regressed", [F.current]),
    ]
    expect(sortGroups(groups, "attention").map((x) => x.name)).toEqual(["e regressed", "d running", "c failed", "b not run", "a fine"])
    expect(sortGroups(groups, "name").map((x) => x.name)).toEqual(["a fine", "b not run", "c failed", "d running", "e regressed"])
  })
})

describe("wi_ux2_04 the headline and its change", () => {
  it("wi_ux2_04 nothing evaluable has no percentage and no count, never 0", () => {
    const none = { right: null, evaluable: 0 }
    expect(headlinePct(none)).toBeNull()
    expect(headlineCountText(none)).toBeNull()
    expect(headlinePct({ right: 26, evaluable: 37 })).toBe(70)
    expect(headlineCountText({ right: 26, evaluable: 37 })).toBe("26 of 37 right")
  })

  it("wi_ux2_04 the arrow is the difference of the two shown percentages, and only for a comparable pair (G-JDG-09, G-JDG-22)", () => {
    expect(arrowPoints(F.current, F.baselineRun)).toBe(-6)
    expect(arrowPtsText(-6)).toBe("▼ 6 pts")
    expect(arrowPtsText(0)).toBe("no change")
    expect(arrowPoints(F.baselineRun, F.baselineRun)).toBeNull()
    expect(arrowPoints(F.current, null)).toBeNull()
    const oldest = F.runs[F.runs.length - 1]
    expect(oldest.vs_baseline?.comparable).toBe(false)
    expect(arrowPoints(oldest, F.baselineRun)).toBeNull()
  })

  it("wi_ux2_04 a pair that can't be compared says why in words", () => {
    expect(notComparableText("other_identity")).toBe("not comparable (another identity)")
    expect(notComparableText("nothing_shared")).toBe("not comparable (no questions in common)")
    expect(notComparableText("later_reason")).toBe("not comparable (later_reason)")
    expect(notComparableText(null)).toBe("not comparable")
  })

  it("wi_ux2_04 not-evaluable reasons read in words, most first; not_graded and a bare outcome have words too", () => {
    const rows = notEvaluableRows({ not_evaluable_by_reason: { not_graded: 1, reference_no_access: 3, not_evaluable: 2, zero: 0 } })
    expect(rows.map((r) => [r.code, r.count])).toEqual([["reference_no_access", 3], ["not_evaluable", 2], ["not_graded", 1]])
    expect(rows.map((r) => r.text).every((t) => !/^[a-z_]+$/.test(t))).toBe(true)
  })
})

describe("wi_ux2_04 causes and fixes waiting", () => {
  it("wi_ux2_04 groups the run's fixes by category, with distinct questions, the step and the owner", () => {
    const rows = causeRows(F.recommendations.filter((r) => r.run_id === F.current.run_id))
    expect(rows.map((r) => [r.stepLabel, r.label, r.questionIds.length, r.owners.join(", ")])).toEqual([
      ["Finding the sources", "Stale context", 5, "Dana Lee"],
      ["Finding the sources", "Missing context", 3, "Curator"],
      ["Querying", "Wrong query inside an agent", 3, "Agent author"],
    ])
  })

  it("wi_ux2_04 two fixes of one category count a question once", () => {
    const rec = F.recommendations[0]
    const twin = { ...rec, recommendation_id: "f".repeat(64), evidence: { ...rec.evidence, question_ids: [...(rec.evidence.question_ids as string[]).slice(0, 2), "q-new"] } }
    const [row] = causeRows([rec, twin])
    expect(row.questionIds).toHaveLength(6)
  })

  it("wi_ux2_04 an asset owner shows by name; every other role, and a fallback owner, by its role", () => {
    expect(ownerShortText("source_owner", "Dana Lee")).toBe("Dana Lee")
    expect(ownerShortText("source_owner", "platform_admin:no_owner_visible")).toBe("Source owner")
    expect(ownerShortText("curator", "finance-curators")).toBe("Curator")
    expect(ownerShortText("agent_author", "Revenue agent")).toBe("Agent author")
  })

  it("wi_ux2_04 fixes waiting read by owner role, most first, or none (walk W12: in words, never 'Curator 1')", () => {
    expect(fixesWaitingText(F.current.fixes_waiting!)).toBe("1 fix waiting for the agent author · 1 fix waiting for the curator")
    expect(fixesWaitingText({ curator: 2, agent_author: 1, source_owner: 0 })).toBe("2 fixes waiting for the curator · 1 fix waiting for the agent author")
    expect(fixesWaitingText({ curator: 1 })).toBe("1 fix waiting for the curator")
    expect(fixesWaitingText({})).toBe("No fixes waiting")
  })
})

describe("wi_ux2_08 the runs table and trend", () => {
  it("wi_ux2_08 the trend plots runs with a percentage answered as the baseline's identity, oldest first (G-JDG-22)", () => {
    const plotted = trendRuns(F.runs, F.baselineRun)
    expect(plotted.map((r) => r.run_id)).toEqual(F.raw.runs.filter((r) => r.plot).map((r) => runIdOf(r.n)).reverse())
    expect(trendRuns(F.runs, null)).toEqual([])
  })

  it("wi_ux2_08 a version shows as the set's label, else the digest's first 7", () => {
    expect(versionText({ question_set_name: "finance (v0a1b2c3d)", question_set_version: "ffff" })).toBe("v0a1b2c3d")
    expect(versionText({ question_set_name: "finance", question_set_version: "0123456789abcdef" })).toBe("v 01234567")
    expect(versionText({ question_set_name: "finance", question_set_version: "4a1a4d3f" })).toBe("v 4a1a4d3f")
    expect(versionText({ question_set_name: "finance", question_set_version: null })).toBe("–")
  })

  // "2 questions × 2" for a 7-question version. The header counts the
  // run's questions with their units, and says how many of the version's prepare left out, and why (api 1.143).
  it("h1 the run's size names its units and the questions prepare left out", () => {
    const size = (over: Partial<RunSummary>) => runSizeText({ questions_total: 2, repeats: 2, questions_left_out: null, ...over })
    expect(size({})).toBe("2 questions × 2 repeats")
    expect(size({ questions_total: 1, repeats: 1 })).toBe("1 question × 1 repeat")
    expect(size({ questions_total: null })).toBe("2 repeats")
    expect(size({ questions_left_out: { awaiting_approval: 4, rejected: 0, retired: 1 } }))
      .toBe("2 of 7 questions × 2 repeats · 5 left out: 4 waiting for approval, 1 with no working calculation")
    expect(size({ questions_left_out: { awaiting_approval: 0, rejected: 1, retired: 0 } }))
      .toBe("2 of 3 questions × 2 repeats · 1 left out: 1 rejected")
    expect(size({ questions_left_out: undefined })).toBe("2 questions × 2 repeats")  // an earlier backend
  })

  it("wi_ux2_08 a duration reads in minutes, and not before the run ends", () => {
    expect(durationText("2026-11-06T14:02:00Z", "2026-11-06T14:19:00Z")).toBe("17 min")
    expect(durationText("2026-11-06T14:02:00Z", "2026-11-06T15:07:00Z")).toBe("1 h 5 min")
    expect(durationText("2026-11-06T14:02:00Z", null)).toBeNull()
  })
})

describe("wi_ux2_01 a run's set by its current name (batch C review P2)", () => {
  const run = { question_set_ref: "/Volumes/c/s/v/finance.yaml", question_set_name: "finance (v0a1b2c3d)" }
  const listed = (over: Partial<QuestionSetInfo>): QuestionSetInfo => ({
    ref: run.question_set_ref, name: "finance", scope: "finance-revenue", kind: "target", question_count: 5, version: "v", error: null, ...over,
  })

  it("wi_ux2_01 the listed set's scope, else its name, as its page shows it", () => {
    expect(setNameOfRun([listed({})], run)).toBe("finance-revenue")
    expect(setNameOfRun([listed({ scope: null, name: "finance-v2 (v0a1b2c3d)" })], run)).toBe("finance-v2")
  })

  it("wi_ux2_01 a set no longer listed, broken, or a list not loaded falls back to the name the run stored", () => {
    expect(setNameOfRun([], run)).toBe("finance")
    expect(setNameOfRun([listed({ error: "questions[0].id: required" })], run)).toBe("finance")
    expect(setNameOfRun(null, run)).toBe("finance")
    expect(setNameOfRun([listed({ ref: "/Volumes/c/s/v/other.yaml" })], run)).toBe("finance")
  })
})

describe("core harness: the frontend's Recommend cases", () => {
  it("G-REC-10 the pipeline line counts cumulatively: a verified fix also counts as applied (AC-WI-UX2-07.2)", () => {
    expect(fixCounts(F.fixStates.default))
      .toEqual({ proposed: 4, applied: 2, verified: 1, awaiting: 1, notEnough: 0, retesting: 0, noEffect: 0, regressed: 0 })
    for (const variant of FIX_STATE_VARIANTS) {
      const states = F.fixStates[variant]
      const c = fixCounts(states)
      expect(c.proposed).toBe(states.length)
      expect(c.applied).toBe(c.verified + c.awaiting + c.retesting + c.noEffect + c.regressed)
    }
  })

  // The engine's verdicts (`verify/verdict.py`), each read by `decide` over six fix questions and six control
  // questions, as uc 1.64's detail_json carries them. The expectations are what `decide` returns.
  const six = Array.from({ length: 6 }, (_, i) => `q${i}`)
  type Rec11 = { result: VerificationResult; fix: number; control: number; recovered: number; improved: number
    regressed: number; guard?: MustNeverBreakStatus; breaks?: string[]; worse?: VerificationWorseReason | null }
  const rec = (o: Rec11): Recommendation => ({
    ...F.recommendations.find((r) => r.recommendation_id === recommendationIdOf(1))!,
    expected_effect: { schema_version: 1, question_ids: six },
    fix_state: o.result,
    verification: {
      before_run_id: runIdOf(8), retest_run_id: runIdOf(9), improved: o.improved, regressed: o.regressed,
      changed: o.improved + o.regressed, p_value: null, must_never_break_breaks: o.breaks ?? [],
      must_never_break: o.guard ?? "checked", result: o.result, verified_at: "2026-11-07T10:00:00",
      detail: { control: { read: o.control, recovered: o.recovered, not_recovered: o.control - o.recovered, p_value: null },
        fix: { read: o.fix }, held_out: { read: 0, now_pass: 0 }, inferred: { count: 0 }, repeatability: { count: 0 },
        worse_reason: o.worse ?? null },
    },
  })
  // Lane M24i (the only an action that exists: Retest now, once more runs have landed.
  const retest = "Retest it once more runs have landed"
  const cases: [string, Recommendation, string, string][] = [
    ["a break wins whatever the fix did", rec({ result: "regressed", fix: 6, control: 6, recovered: 0, improved: 6, regressed: 0,
      breaks: ["g1"], worse: "must_never_break" }), "bad", "Worse · 1 must-never-break question now fails"],
    ["nothing read in both runs", rec({ result: "not_enough_evidence", fix: 0, control: 0, recovered: 0, improved: 0, regressed: 0 }),
      "warn", `Not enough evidence yet: 0 of the fix's questions and 0 control questions could be compared (verification needs 4 in each group). ${retest}`],
    ["nothing changed, checked", rec({ result: "no_effect", fix: 6, control: 6, recovered: 0, improved: 0, regressed: 0 }),
      "neutral", "No effect · 0 of 6 comparable answers changed"],
    ["nothing changed, no set", rec({ result: "no_effect", fix: 6, control: 6, recovered: 0, improved: 0, regressed: 0, guard: "no_set" }),
      "neutral", "No effect · 0 of 6 comparable answers changed"],
    ["nothing changed, unproven", rec({ result: "not_enough_evidence", fix: 6, control: 6, recovered: 0, improved: 0, regressed: 0, guard: "unproven" }),
      "warn", `Not enough evidence yet: the must-never-break questions couldn't be checked. ${retest}`],
    ["nothing changed, not read", rec({ result: "not_enough_evidence", fix: 6, control: 6, recovered: 0, improved: 0, regressed: 0, guard: "not_read" }),
      "warn", `Not enough evidence yet: the must-never-break questions weren't asked. ${retest}`],
    ["improved, unproven", rec({ result: "not_enough_evidence", fix: 6, control: 6, recovered: 0, improved: 6, regressed: 0, guard: "unproven" }),
      "warn", `Not enough evidence yet: the must-never-break questions couldn't be checked. ${retest}`],
    ["improved, not read", rec({ result: "not_enough_evidence", fix: 6, control: 6, recovered: 0, improved: 6, regressed: 0, guard: "not_read" }),
      "warn", `Not enough evidence yet: the must-never-break questions weren't asked. ${retest}`],
    ["6 of 6 recovered, control 1 of 6, no set", rec({ result: "verified", fix: 6, control: 6, recovered: 1, improved: 6, regressed: 0, guard: "no_set" }),
      "ok", "Verified · 6 of 6 comparable answers went from wrong to right · no must-never-break set"],
    ["6 of 6 recovered, control 6 of 6: not clear", rec({ result: "not_enough_evidence", fix: 6, control: 6, recovered: 6, improved: 6, regressed: 0 }),
      "warn", `Not enough evidence yet: 6 of 6 answers improved, compared with 6 of 6 in the comparison group. ${retest}`],
    ["the fix's own questions got worse, no control", rec({ result: "regressed", fix: 6, control: 0, recovered: 0, improved: 0, regressed: 6,
      worse: "more_regressed_than_improved" }), "bad", "Worse · 6 of 6 changed answers went from right to wrong"],
    ["3 of 3 improved, fix read only 3", rec({ result: "not_enough_evidence", fix: 3, control: 6, recovered: 0, improved: 3, regressed: 0 }),
      "warn", `Not enough evidence yet: 3 of the fix's questions and 6 control questions could be compared (verification needs 4 in each group). ${retest}`],
    ["5 of 6 improved, 1 regressed, control 0 of 6", rec({ result: "verified", fix: 6, control: 6, recovered: 0, improved: 5, regressed: 1 }),
      "ok", "Verified · 5 of 6 comparable answers went from wrong to right · must-never-break held"],
    ["the fix recovers less than its control", rec({ result: "regressed", fix: 6, control: 6, recovered: 6, improved: 0, regressed: 0,
      worse: "recovered_less_than_control" }), "bad", "Worse · 0 of 6 answers improved, compared with 6 of 6 in the comparison group"],
    ["6 of 6 recovered, control read 4 and 0 recovered", rec({ result: "verified", fix: 6, control: 4, recovered: 0, improved: 6, regressed: 0 }),
      "ok", "Verified · 6 of 6 comparable answers went from wrong to right · must-never-break held"],
  ]

  it.each(cases)("G-REC-11 the engine's verdict reads as the spec's: %s", (_, r, tone, text) => {
    expect(fixVerdict(r, { me: null })).toMatchObject({ tone, text })
  })

  it("G-REC-11 MIN_READ is verify/verdict.py's (RT-1, the floor each group must read in both runs)", () => {
    const here = dirname(fileURLToPath(import.meta.url))
    const engine = readFileSync(join(here, "../../../packages/genie-one-eval/src/genie_one_eval/verify/verdict.py"), "utf8")
    expect(engine.match(/^MIN_READ = (\d+)$/m)?.[1]).toBe(String(MIN_READ))
  })
})

// The same table as test_wi_ux2_18_api.py's G-JDG-24 case: each run is [eval_identity, eval_principal],
// and the runs that pair are a with b and c with d; e pairs with nothing; f to j have no key.
const IDENTITY_CASES: [string, string | null, string | null][] = [
  ["a", "app", null], ["b", "app", "ignored"], ["c", "eval_sp", "eval-sp-fixture"],
  ["d", "eval_sp", " EVAL-SP-FIXTURE "], ["e", "eval_sp", "another-sp"], ["f", "eval_sp", ""],
  ["g", "eval_sp", null], ["h", "eval_sp", "   "], ["i", null, "eval-sp-fixture"], ["j", "other", "eval-sp-fixture"],
]
const IDENTITY_PAIRS = ["a b", "c d"]

describe("a group run is never compared with an app or evaluation principal run, or the reverse", () => {
  it("the group's key differs from the app's and the evaluation principal's, even with the same principal", () => {
    const group = identityKeyOf({ eval_identity: "group", eval_principal: "grp-1" } as Pick<RunSummary, "eval_identity" | "eval_principal">)
    expect(group).not.toBeNull()
    expect(group).not.toBe(identityKeyOf({ eval_identity: "eval_sp", eval_principal: "grp-1" } as Pick<RunSummary, "eval_identity" | "eval_principal">))
    expect(group).not.toBe(identityKeyOf({ eval_identity: "app", eval_principal: null } as Pick<RunSummary, "eval_identity" | "eval_principal">))
    expect(identityKeyOf({ eval_identity: "group", eval_principal: null } as Pick<RunSummary, "eval_identity" | "eval_principal">)).toBeNull()
  })
})

describe("wi_ux2_08 the frontend's identity key is the backend's (DUP-4)", () => {
  it("G-JDG-24 identityKeyOf pairs exactly the runs the backend's identity_key pairs", () => {
    const key = (identity: string | null, principal: string | null) =>
      identityKeyOf({ eval_identity: identity, eval_principal: principal } as Pick<RunSummary, "eval_identity" | "eval_principal">)
    const pairs = IDENTITY_CASES.flatMap(([n, i, p], at) => IDENTITY_CASES.slice(at + 1).flatMap(([m, j, q]) => {
      const k = key(i, p)
      return k != null && k === key(j, q) ? [`${n} ${m}`] : []
    }))
    expect(pairs).toEqual(IDENTITY_PAIRS)
    expect(IDENTITY_CASES.filter(([, i, p]) => key(i, p) == null).map(([n]) => n)).toEqual(["f", "g", "h", "i", "j"])
  })
})
