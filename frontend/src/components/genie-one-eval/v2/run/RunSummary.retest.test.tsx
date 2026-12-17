// @vitest-environment jsdom
/**
 * Walk 3: a retest's Summary. It compares with the run before the fix (RunSummary
 * Retest_before_run_id, api 1.147). Only matching verifications describe this retest. The questions it re-asked
 * include held-out ones, not just the pairs that decide the verdict. Synthetic data only.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { QuestionResult, Recommendation, RunDetail, RunSummary as RunSummaryData, Verification } from "@/types"
import { recommendation, runSummary } from "../../fixtures"
import { FIX_WITHHELD_TEXT, WITHHELD_PLACEHOLDER } from "@/lib/genie-one-eval"
import { runLabel } from "@/lib/genie-one-eval-v2"
import { resetMeForTests } from "../shell/useMe"

const api = vi.hoisted(() => ({
  getGenieOneEvalRun: vi.fn(),
  listGenieOneEvalRunRecommendations: vi.fn(),
  getGenieOneEvalRunScorecard: vi.fn(),
  getGenieOneEvalRunScorecardByLevel: vi.fn(),
  getGenieOneEvalRunPersonaMatrix: vi.fn(),
  getCurrentUser: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { RunSummary } from "./RunSummary"
import { RetestSummary } from "./RetestSummary"

const RETEST = "00000000-0000-4000-8000-0000000000b2"
const BEFORE = "00000000-0000-4000-8000-0000000000b1"
const REC = "f".repeat(64)
const OTHER = "e".repeat(64)
const LATER = RETEST.slice(0, -1) + "3"
const unavailable = "Couldn't compare the answers for this fix."

const fixOf = (id: string, over: Partial<Recommendation> = {}): Recommendation => recommendation({
  recommendation_id: id, run_id: BEFORE, fix_state: "no_effect", expected_effect: { schema_version: 1, question_ids: ["q-held"] },
  applied: { applied_by: "dana@example.com", applied_at: "2026-12-06T09:00:00Z", before_run_id: BEFORE },
  verification: { before_run_id: BEFORE, retest_run_id: RETEST, improved: 0, regressed: 0, changed: 0, p_value: null,
    must_never_break_breaks: [], must_never_break: "no_set", result: "no_effect", verified_at: "2026-12-06T10:00:00Z" },
  ...over,
})
const verdict = (changes: Partial<Verification> = {}): Verification => ({ ...fixOf(REC).verification!, ...changes })
const pairs = {
  fix: { read: 4 }, control: { read: 4, recovered: 0, not_recovered: 4, p_value: null },
  held_out: { read: 2, now_pass: 1 }, inferred: { count: 1 }, repeatability: { count: 0 },
}
const question = (id: string, outcome: QuestionResult["outcome"], answer: QuestionResult["answer_outcome"]): QuestionResult => ({
  question_id: id, question: id, kind: "target", outcome, answer_outcome: answer,
  inconsistent: false, repeats_errored: 0, checks: [], repeats: [],
})
const retestRun = (over: Partial<RunSummaryData> = {}): RunSummaryData => runSummary({
  run_id: RETEST, status: "succeeded", headline: null, benchmark_version: 1, retest_of: [REC],
  retest_before_run_id: BEFORE, baseline: null, vs_baseline: null, started_at: "2026-12-06T09:30:00Z", ...over,
} as Partial<RunSummaryData>)
const detailOf = (run: RunSummaryData, questions: QuestionResult[] = [question("q-held", "fail", "fail")]): RunDetail =>
  ({ run: { ...run, questions_total: questions.length }, questions, asks_failed: 0, error: null, job_run_url: null })

function respond(recommendations: Recommendation[], run_id = BEFORE, ready = true) {
  api.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: true, data: {
    run_id, status: "succeeded", ready,
    groups: [{ owner_role: "curator", owner_ref: "x", levers: [{ lever: "page", recommendations }] }],
  } })
}

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  resetMeForTests()
  api.getCurrentUser.mockResolvedValue({ email: "me@example.com", is_admin: false, groups: [], auth_source: "obo" })
  api.getGenieOneEvalRun.mockImplementation(async (id: string) => ({ run: runSummary({ run_id: id, started_at: "2026-12-06T08:00:00Z" }), questions: [] }))
  respond([fixOf(REC), fixOf(OTHER, { fix_state: "proposed", verification: null })])
  api.getGenieOneEvalRunScorecard.mockReturnValue(new Promise(() => {}))
  api.getGenieOneEvalRunScorecardByLevel.mockReturnValue(new Promise(() => {}))
  api.getGenieOneEvalRunPersonaMatrix.mockReturnValue(new Promise(() => {}))
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

const q = (id: string) => host.querySelector<HTMLElement>(`[data-testid="${id}"]`)
const qa = (id: string) => [...host.querySelectorAll<HTMLElement>(`[data-testid="${id}"]`)]
async function show(detail: RunDetail, handlers = { onOpenRun: vi.fn(), onOpenTab: vi.fn() }) {
  await act(async () => root.render(<RunSummary detail={detail} onForbidden={vi.fn()} onOpenQuestions={vi.fn()} {...handlers} />))
  for (let i = 0; i < 8; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
  return handlers
}

describe("L3-51 a retest's Summary", () => {
  it("L3-51 compares with the run before the fix, by its date, and opens it", async () => {
    const h = await show(detailOf(retestRun()))
    expect(q("g1e-retest-compared")?.textContent).toMatch(/^Compared with the run before the fix: /)
    expect(host.textContent).not.toMatch(/no baseline yet/i)
    await act(async () => q("g1e-retest-before")!.click())
    expect(h.onOpenRun).toHaveBeenCalledWith(BEFORE)
  })

  it("L3-51 says each retested fix's verdict as Fixes reads it, only the retested ones, each opening the fix", async () => {
    const h = await show(detailOf(retestRun()))
    expect(api.listGenieOneEvalRunRecommendations).toHaveBeenCalledWith(BEFORE, RETEST)
    const rows = qa("g1e-retest-fix")
    expect(rows).toHaveLength(1)
    expect(rows[0].querySelector('[data-testid="g1e-retest-fix-verdict"]')?.textContent).toContain("No effect · 0 answers changed")
    expect(rows[0].textContent).toContain("Comparison details unavailable")
    await act(async () => rows[0].querySelector<HTMLButtonElement>('[data-testid="g1e-retest-fix-open"]')!.click())
    expect(h.onOpenRun).toHaveBeenCalledWith(BEFORE, { tab: "recommendations", recommendationIds: [REC] })
  })

  it("L3-51 counts the questions it re-asked as its own, the held-out one included, and opens them", async () => {
    const h = await show(detailOf(retestRun(), [question("q-held", "fail", "fail"), question("q-2", "pass", "pass"), question("q-3", "not_evaluable", null)]))
    expect(q("g1e-retest-questions")?.textContent).toContain("3 questions")
    expect(q("g1e-retest-questions")?.textContent).toContain("1 right, 1 wrong, 1 not checked")
    expect(host.textContent).not.toMatch(/No questions could be checked/)
    await act(async () => q("g1e-retest-open-questions")!.click())
    expect(h.onOpenTab).toHaveBeenCalledWith("questions")
  })

  it("L3-55 names the run before the fix by its date from the retest's own summary, never reading that run (walk 3)", async () => {
    // Dev: the card read "Compared with the run before the fix: run before the fix" while the before run's detail read
    // hadn't answered. The date comes with the retest now (api 1.148 retest_before_started_at).
    api.getGenieOneEvalRun.mockReturnValue(new Promise(() => {}))
    await show(detailOf(retestRun({ retest_before_started_at: "2026-12-06T08:00:00Z" } as Partial<RunSummaryData>)))
    expect(q("g1e-retest-before")?.textContent).toBe(runLabel("2026-12-06T08:00:00Z").replace(/^Run of/, "run of"))
    expect(api.getGenieOneEvalRun).not.toHaveBeenCalled()
  })

  it("L3-55 from a backend before that field, it reads the run for its date, and says the run before by its ID meanwhile", async () => {
    api.getGenieOneEvalRun.mockReturnValue(new Promise(() => {}))
    await show(detailOf(retestRun()))
    expect(q("g1e-retest-before")?.textContent).toBe(`run ${BEFORE.slice(0, 8)}`)
  })

  it("L3-51 from a backend before the field, it says it can't find the run before, and still counts its questions", async () => {
    await show(detailOf(retestRun({ retest_before_run_id: undefined } as Partial<RunSummaryData>)))
    expect(q("g1e-retest-compared")?.textContent).toBe("The run before the fix isn't recorded for this retest.")
    expect(api.listGenieOneEvalRunRecommendations).not.toHaveBeenCalled()
    expect(q("g1e-retest-questions")?.textContent).toContain("1 wrong")
    expect(host.textContent).toContain(unavailable)
  })
})

describe("R6 historical evidence", () => {
  it("limits Verified to answer impact even when the source check still fails", async () => {
    const question_ids = ["net", "east", "west", "south", "inferred"]
    respond([fixOf(REC, { expected_effect: { question_ids }, fix_state: "verified", verification: verdict({
      result: "verified", improved: 4, changed: 4, detail: pairs,
    }) })])
    const answer = question("net", "fail", "pass")
    answer.checks = [{ check_id: "citation_match", outcome: "fail", reason: null }]
    await show(detailOf(retestRun(), [
      answer, ...question_ids.slice(1).map(id => question(id, "pass", "pass")),
      ...["c1", "c2", "c3", "c4"].map(id => question(id, "fail", "fail")),
      question("held1", "pass", "pass"), question("held2", "fail", "fail"),
    ]))
    const summary = q("g1e-retest-summary")!
    expect(summary.textContent).toContain("Did the change work? Better answers alone don't prove it.")
    const row = q("g1e-retest-fix-verdict")!
    expect(row.textContent).toContain("Answer impact: Verified · 4 of 4 comparable answers")
    expect(row.querySelector('[data-tone="ok"]')).toBeNull()
    expect(row.textContent).toContain("1 of 2 held-out answers right in this run")
    expect(summary.textContent).toContain("Held-out results show this run only, not improvement.")
    expect(q("g1e-retest-questions")?.textContent).toContain("Answers: 6 right, 5 wrong. All checks: 5 passed, 6 failed")
  })

  it.each([
    ["empty", { read: 0 }, "Couldn't compare"],
    ["unknown", null, "Comparison details unavailable"],
  ] as const)("doesn't describe an %s comparison as zero improvement", async (_, fix, message) => {
    respond([fixOf(REC, { fix_state: "not_enough_evidence", verification: verdict({
      result: "not_enough_evidence", detail: { ...pairs, fix },
    }) })])
    await show(detailOf(retestRun()))
    const row = q("g1e-retest-fix")!
    expect(row.textContent).toContain(message)
    expect(row.textContent).not.toMatch(/0 improved|No effect|0 of 0/)
  })

  it("shows a protected break before another suggestion's answer gain", async () => {
    respond([
      fixOf(REC, { fix_state: "verified", verification: verdict({ result: "verified", improved: 4, changed: 4, detail: pairs }) }),
      fixOf(OTHER, { fix_state: "regressed", verification: verdict({
        result: "regressed", must_never_break: "checked", must_never_break_breaks: ["guard"],
        detail: { ...pairs, worse_reason: "must_never_break" },
      }) }),
    ])
    await show(detailOf(retestRun({ retest_of: [REC, OTHER] })))
    const rows = qa("g1e-retest-fix-verdict")
    expect(rows[0].textContent).toContain("Worse · 1 must-never-break question now fails")
    expect(rows[1].textContent).toContain("Verified · 4 of 4 comparable answers")
  })

  it("opens the original proposal for a chosen baseline, without showing a direct check", async () => {
    api.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: true, data: {
      run_id: BEFORE, status: "succeeded", ready: true, groups: [], compared_fixes: [fixOf(REC, { run_id: LATER })],
    } })
    const h = await show(detailOf(retestRun()))
    expect(q("g1e-retest-fix-verdict")?.textContent).toContain("Answer impact: No effect")
    expect(q("g1e-retest-fix")?.textContent).toContain("Direct check unavailable")
    await act(async () => q("g1e-retest-fix-open")!.click())
    expect(h.onOpenRun).toHaveBeenCalledWith(LATER, { tab: "recommendations", recommendationIds: [REC] })
  })

  it.each([
    { applied: null }, { verification: verdict({ before_run_id: LATER }) },
    { verification: verdict({ retest_run_id: LATER }) },
    { verification: verdict({ detail: { ...pairs, direct: {
      schema_version: 1, kind: "agent_calculation", recovered: 4, still_missing: 0, excluded: 0, reason: null,
    } } }) },
  ])("rejects unbound alternate-baseline cards: %j", async (changes) => {
    api.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: true, data: {
      run_id: BEFORE, status: "succeeded", ready: true, groups: [],
      compared_fixes: [fixOf(REC, { run_id: LATER, ...changes })],
    } })
    await show(detailOf(retestRun()))
    expect(host.textContent).toContain(unavailable)
    expect(q("g1e-retest-fix-open")).toBeNull()
  })

  it("explains an unproven comparison without claiming zero improvement", async () => {
    respond([fixOf(REC, { fix_state: "applied", verification: null })])
    await show(detailOf(retestRun()))
    expect(q("g1e-retest-fix-verdict")?.textContent).toContain("Couldn't compare")
    expect(q("g1e-retest-fix")?.textContent).not.toMatch(/Verified|0 improved|0 regressed|No effect/)
    expect(q("g1e-retest-fix-open")).not.toBeNull()
  })

  it("does not attribute the newest verification to an older retest of the same suggestion", async () => {
    respond([fixOf(REC, { fix_state: "verified", verification: verdict({
      result: "verified", retest_run_id: LATER, improved: 4, changed: 4, detail: pairs,
    }) })])
    await show(detailOf(retestRun()))
    expect(q("g1e-retest-fix-verdict")?.textContent).toContain(unavailable)
    expect(q("g1e-retest-fix")?.textContent).not.toMatch(/Verified|4 of 4|How we checked/)
    await show(detailOf(retestRun({ run_id: LATER })))
    expect(q("g1e-retest-fix-verdict")?.textContent).toContain("Verified")
  })

  it.each([
    ["different before run", { verification: verdict({ before_run_id: LATER }) }],
    ["reapplied after this run", { applied: { applied_by: "Dana", applied_at: "2026-12-06T11:00:00Z", before_run_id: BEFORE } }],
    ["current application without a verdict", { fix_state: "applied", verification: null }],
    ["inconsistent state", { fix_state: "verified" }],
  ] as const)("won't use the current card as evidence: %s", async (_, changes) => {
    respond([fixOf(REC, changes)])
    await show(detailOf(retestRun()))
    expect(q("g1e-retest-fix-verdict")?.textContent).toContain(unavailable)
    expect(q("g1e-retest-fix")?.textContent).not.toMatch(/No effect|Verified|Awaiting retest/)
  })

  it.each([
    ["no matching suggestion", [fixOf(OTHER)], BEFORE],
    ["wrong response", [fixOf(REC)], LATER],
    ["wrong source", [fixOf(REC, { run_id: LATER })], BEFORE],
    ["ambiguous source", [fixOf(REC), fixOf(REC)], BEFORE],
  ] as const)("does not silently substitute a card: %s", async (_, recs, source) => {
    respond([...recs], source)
    await show(detailOf(retestRun()))
    expect(host.textContent).toContain(unavailable)
    expect(q("g1e-retest-fix-open")).toBeNull()
  })

  it("keeps unread fix IDs and pending recommendations distinct", async () => {
    respond([], BEFORE, false)
    await show(detailOf(retestRun({ retest_of: [] })))
    expect(host.textContent).toContain(unavailable)
    expect(host.textContent).not.toContain("Retest of 0 fixes")
    expect(api.listGenieOneEvalRunRecommendations).not.toHaveBeenCalled()
    await show(detailOf(retestRun()))
    expect(host.textContent).toMatch(/grading finishes/i)
  })

  it("does not expose a withheld fix, its status or a route to it", async () => {
    respond([fixOf(REC, { proposed_content: WITHHELD_PLACEHOLDER })])
    await show(detailOf(retestRun()))
    expect(host.textContent).toContain(FIX_WITHHELD_TEXT)
    expect(host.textContent).not.toContain("No effect")
    expect(q("g1e-retest-fix-open")).toBeNull()
  })

  it("distinguishes no guard set, a guard not asked, and no comparable control answers", async () => {
    respond([fixOf(REC, { fix_state: "not_enough_evidence", verification: verdict({
      result: "not_enough_evidence", must_never_break: "not_read",
      detail: { ...pairs, fix: null, control: { read: 0, recovered: 0, not_recovered: 0, p_value: null } },
    }) })])
    await show(detailOf(retestRun()))
    const row = q("g1e-retest-fix")!
    expect(row.querySelector('[data-testid="g1e-retest-fix-verdict"]')?.textContent).toContain("must-never-break questions weren't asked")
    expect(row.textContent).toContain("No other answers could be compared")
    expect(row.textContent).not.toMatch(/No must-never-break set|0 of 0|Retest it once|0 comparable/)
  })

  it("doesn't bury regressions behind an improvement or mistake partial checks for a complete run", async () => {
    respond([fixOf(REC, { fix_state: "verified", verification: verdict({
      result: "verified", improved: 5, regressed: 1, changed: 6, detail: { ...pairs, fix: { read: 6 } },
    }) })])
    await show(detailOf(retestRun({ status: "partial" })))
    expect(q("g1e-retest-summary")?.textContent).toContain("incomplete")
    expect(q("g1e-retest-fix-verdict")?.textContent).toContain("1 answer went from right to wrong")
  })

  it("counts an answer as right even if a citation failed; the two results stay separate", async () => {
    const answer = question("q", "fail", "pass")
    answer.saved_grade = { verdict: "wrong", graded_by_you: true }
    answer.checks = [{ check_id: "citation_match", outcome: "fail", reason: null }]
    await show(detailOf(retestRun(), [answer]))
    expect(q("g1e-retest-questions")?.textContent).toContain("Answers: 1 right, 0 wrong")
    expect(q("g1e-retest-questions")?.textContent).toContain("All checks: 0 passed, 1 failed")
    expect(host.textContent).toContain("answer accuracy, not sources")
  })

  it("shows a blocked answer separately from other wrong answers", async () => {
    const blocked = question("q", "fail", "fail")
    blocked.access_blocked = { asset: null, missing: [], grant_sql: [] }
    await show(detailOf(retestRun(), [blocked, question("r", "fail", "fail")]))
    expect(q("g1e-retest-questions")?.textContent).toContain("0 right, 1 wrong, 1 blocked")
  })

  it("does not infer legacy answer grades from the overall checks", async () => {
    await show(detailOf(retestRun(), [question("q", "fail", undefined)]))
    expect(q("g1e-retest-questions")?.textContent).toContain("Answer results unavailable")
    expect(q("g1e-retest-questions")?.textContent).not.toMatch(/\d (right|wrong)/)
    await show(detailOf(retestRun(), [question("q", "fail", undefined), question("r", "pass", "pass")]))
    expect(q("g1e-retest-questions")?.textContent).toContain("1 unavailable")
    await show(detailOf(retestRun(), []))
    expect(q("g1e-retest-questions")?.textContent).toContain("Question results unavailable")
  })

  it("reports overlapping fixes separately, with the recorded groups, exclusions and no invented changed IDs", async () => {
    const expected_effect = { question_ids: ["a", "b", "c", "d", "e"] }
    respond([
      fixOf(REC, { expected_effect, fix_state: "verified", verification: verdict({ result: "verified", improved: 4, changed: 4, detail: pairs }) }),
      fixOf(OTHER, { expected_effect, verification: verdict({ detail: pairs }) }),
    ])
    await show(detailOf(retestRun({ retest_of: [REC, OTHER] })))
    const block = q("g1e-retest-summary")!
    expect(block.querySelector("h2")?.textContent).toBe("Did the answers improve?")
    expect(block.textContent).toMatch(/overlap/)
    const [first, second] = qa("g1e-retest-fix")
    expect(first.textContent).toContain("4 of 4 comparable answers went from wrong to right")
    expect(second.textContent).toContain("0 of 4 comparable answers changed")
    expect(first.textContent).toContain("1 Inferred question not counted")
    expect(first.textContent).toContain("1 of 2 held-out answers right")
    expect(first.querySelector("summary")?.textContent).toBe("How we checked")
    const evidence = first.querySelector("details")!.textContent
    expect(evidence).toContain("5 affected questions")
    expect(evidence).toContain("4 comparable answers")
    expect(evidence).toContain("4 improved, 0 regressed")
    expect(evidence).toContain("0 of 4 other answers")
    expect(evidence).toContain("No must-never-break set")
    expect(block.textContent).not.toContain("View changed answers")
  })

  it("keeps a broken guard visible, even when another guard couldn't be checked", async () => {
    respond([fixOf(REC, { fix_state: "regressed", verification: verdict({ result: "regressed",
      must_never_break: "unproven", must_never_break_breaks: ["guard"],
      detail: { ...pairs, worse_reason: "must_never_break" } }) })])
    const onOpenQuestions = vi.fn()
    const guard = { ...question("guard", "fail", "fail"), kind: "must_never_break" as const }
    await act(async () => root.render(<RetestSummary detail={detailOf(retestRun(), [guard])}
      onOpenQuestions={onOpenQuestions} onOpenTab={vi.fn()} onForbidden={vi.fn()} />))
    const row = q("g1e-retest-fix")!
    expect(row.querySelector('[data-testid="g1e-retest-fix-verdict"]')?.textContent).toContain("Worse · 1 must-never-break question now fails")
    expect(row.textContent).toContain("couldn't be checked")
    await act(async () => q("g1e-retest-broken")!.click())
    expect(onOpenQuestions).toHaveBeenCalledWith({ label: "Must-never-break questions that broke", questionIds: ["guard"] })
  })
})
