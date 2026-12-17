// @vitest-environment jsdom
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { ApiError } from "@/lib/api"
import { groupSets } from "@/lib/genie-one-eval-v2"
import { FIX_WITHHELD_TEXT, REPORT_WITHHELD_TEXT, WITHHELD_PLACEHOLDER } from "@/lib/genie-one-eval"
import type { Recommendation, RetestPlanView, RunRecommendations, RunSummary } from "@/types"
import { FIXTURE_V2, principalOf, recommendationIdOf, runIdOf } from "../fixtures-v2"
import { runDetail } from "../../fixtures"
import { resetMeForTests } from "../shell/useMe"

const api = vi.hoisted(() => ({
  listGenieOneEvalRunRecommendations: vi.fn(),
  markGenieOneEvalRecommendationApplied: vi.fn(),
  retestGenieOneEvalRecommendation: vi.fn(),
  retestGenieOneEvalRecommendations: vi.fn(),
  getGenieOneEvalRunScorecard: vi.fn(),
  getGenieOneEvalRunProgress: vi.fn(),
  getCurrentUser: vi.fn(),
  downloadGenieOneEvalRecommendationArtifact: vi.fn(),
  planGenieOneEvalRetest: vi.fn(),
  getGenieOneEvalRun: vi.fn(),
  listGenieOneEvalOwnerEntries: vi.fn(),
  listGenieOneEvalRuns: vi.fn(),
  listGenieOneEvalQuestionSets: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))
const saved = vi.hoisted(() => ({ saveTextFile: vi.fn() }))
vi.mock("@/lib/genie-one-eval", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/genie-one-eval")>()), ...saved }))

import { Fixes } from "./Fixes"
import { FixesForRun } from "./FixesForRun"
import { MARK_WITH_BLANKS_TEXT } from "./FixCard"
import { RetestDialog } from "./RetestDialog"

const F = FIXTURE_V2
const RUN = F.current
const fix = (n: number) => F.recommendations.find((r) => r.recommendation_id === recommendationIdOf(n))!

function planFor(ids: string[]): RetestPlanView {
  const selected = F.recommendations.filter((r) => ids.includes(r.recommendation_id))
  const questions = [...new Set(selected.flatMap((r) => r.expected_effect.question_ids as string[]))].sort()
  return {
    recommendation_ids: [...ids].sort(), question_ids: questions, before_run_id: RUN.run_id, must_never_break_run_id: null,
    control: { count: 4 }, held_out: { count: 0 }, decisive: { fix: questions.length, control: 4 },
    can_verdict: true, verdict_reason: null, reachable: ["verified", "no_effect", "regressed"],
  }
}

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  resetMeForTests()
  api.getCurrentUser.mockResolvedValue({ email: "someone@example.com", is_admin: false, groups: [], auth_source: "obo" })
  api.listGenieOneEvalRunRecommendations.mockImplementation(async (id: string) => ({ built: true, data: F.recommendationsOf(id) }))
  api.getGenieOneEvalRunScorecard.mockImplementation(async (id: string) => ({ built: true, data: F.scorecardOf(id) }))
  api.getGenieOneEvalRunProgress.mockReturnValue(new Promise(() => {}))
  api.planGenieOneEvalRetest.mockReset().mockImplementation(async ({ recommendation_ids }) => planFor(recommendation_ids))
  api.getGenieOneEvalRun.mockReset().mockReturnValue(new Promise(() => {}))
  api.listGenieOneEvalOwnerEntries.mockResolvedValue({ built: true, data: { domains: [] } })
  api.listGenieOneEvalRuns.mockResolvedValue(F.runs)
  api.listGenieOneEvalQuestionSets.mockResolvedValue(F.questionSets)
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

function recsOf(recs: Recommendation[], over: Partial<RunRecommendations> = {}): RunRecommendations {
  return { run_id: RUN.run_id, status: "succeeded", ready: true, groups: [{ owner_role: "x", owner_ref: "x", levers: [{ lever: "x", recommendations: recs }] }], ...over }
}
async function settle() {
  for (let i = 0; i < 4; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
}
async function render(opts: { recs?: RunRecommendations; runs?: RunSummary[]; run?: RunSummary; onMarkedApplied?: (rec: Recommendation) => void } = {}) {
  if (opts.recs) api.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: true, data: opts.recs })
  const runs = opts.runs ?? F.runs
  const onOpenQuestions = vi.fn()
  const onRunsChanged = vi.fn()
  await act(async () => root.render(
    <Fixes run={opts.run ?? RUN} runs={runs} groups={groupSets(F.questionSets, runs)} onOpenQuestions={onOpenQuestions} onRunsChanged={onRunsChanged} onMarkedApplied={opts.onMarkedApplied} onForbidden={vi.fn()} />,
  ))
  await settle()
  return { onOpenQuestions, onRunsChanged }
}
const q = (testId: string, within: ParentNode = host) => within.querySelector<HTMLElement>(`[data-testid="${testId}"]`)
const qa = (testId: string, within: ParentNode = host) => [...within.querySelectorAll<HTMLElement>(`[data-testid="${testId}"]`)]
const text = (testId: string, within: ParentNode = host) => q(testId, within)?.textContent ?? null
const cardOf = (n: number) => host.querySelector<HTMLElement>(`[data-testid="g1e-fix-card"][data-recommendation-id="${recommendationIdOf(n)}"]`)!
const click = async (el: HTMLElement | null) => {
  await act(async () => el!.click())
  await settle()
}
const review = (card: HTMLElement) => click(card.querySelector("summary"))

describe("R4 related recommendations in the source run", () => {
  const onForbidden = vi.fn()
  const back = vi.fn()
  const show = (targetIds: readonly string[], run = RUN) => act(async () => root.render(
    <FixesForRun run={run} targetIds={targetIds} onBackToQuestion={back} onOpenQuestions={vi.fn()} onForbidden={onForbidden} />,
  ))
  const scroll = vi.fn()
  const original = HTMLElement.prototype.scrollIntoView
  beforeEach(() => { HTMLElement.prototype.scrollIntoView = scroll })
  afterEach(() => { HTMLElement.prototype.scrollIntoView = original })

  it.each([5, 50])("focuses the last of %i cards once after loading, before retest context, without writing", async (count) => {
    let resolve!: (reply: unknown) => void
    let finish!: (runs: RunSummary[]) => void
    api.listGenieOneEvalRuns.mockReturnValue(new Promise((done) => { finish = done }))
    api.listGenieOneEvalRunRecommendations.mockReturnValue(new Promise((done) => { resolve = done }))
    const recs = Array.from({ length: count }, (_, i) => ({
      ...fix(1), recommendation_id: recommendationIdOf(i + 1), target_ref: `table:schema.test.asset_${i}`,
    }))
    await show([recommendationIdOf(count)])
    expect(api.listGenieOneEvalRunRecommendations).toHaveBeenCalledExactlyOnceWith(RUN.run_id, undefined, { includeReview: true })
    expect(scroll).not.toHaveBeenCalled()
    await act(async () => resolve({ built: true, data: recsOf(recs) }))
    const last = cardOf(count)
    expect(document.activeElement).toBe(q("g1e-fix-title", last))
    expect(scroll.mock.instances).toEqual([document.activeElement])
    expect(q("g1e-fix-change", last)?.hasAttribute("open")).toBe(true)
    expect(qa("g1e-fix-content")).toHaveLength(1)
    expect(q("g1e-fix-retest")).toBeNull()
    expect(q("g1e-fixes-retest-all")).toBeNull()
    const other = q("g1e-fixes-group-cause")!
    other.focus()
    await act(async () => finish(F.runs))
    await show([recommendationIdOf(count)])
    expect(document.activeElement).toBe(other)
    expect(scroll).toHaveBeenCalledTimes(1)
    expect(q("g1e-fix-retest", last)).not.toBeNull()
    await click(q("g1e-fixes-back"))
    expect(back).toHaveBeenCalledOnce()
    expect(api.planGenieOneEvalRetest).not.toHaveBeenCalled()
    expect(api.markGenieOneEvalRecommendationApplied).not.toHaveBeenCalled()
  })

  it("keeps the chosen member's evidence with its own same-run questions; ignores foreign and unrelated texts", async () => {
    const part = (n: number) => ({
      ...fix(4), recommendation_id: recommendationIdOf(n), expected_effect: { question_ids: [`q-${n}`] },
      evidence: { items: [{ kind: "note", detail: `Evidence ${n}` }] },
      source_questions: [
        { question_id: `q-${n}`, run_id: RUN.run_id, text: `Source ${n}`, run_started_at: null },
        { question_id: "q-2", run_id: runIdOf(99), text: "Wrong run", run_started_at: null },
        { question_id: `q-${3 - n}`, run_id: RUN.run_id, text: "Wrong member", run_started_at: null },
      ],
    })
    api.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: true, data: recsOf([part(1), part(2)]) })
    await show([recommendationIdOf(2)])
    expect(document.activeElement).toBe(q("g1e-fix-title", cardOf(1)))
    expect(qa("g1e-fix-card")).toHaveLength(1)
    expect(qa("g1e-fix-part").map((p) => [text("g1e-fix-evidence", p), text("g1e-fix-question-link", p)]))
      .toEqual([["Evidence 1", "Source 1"], ["Evidence 2", "Source 2"]])
    expect(qa("g1e-fix-part").map((p) => p.textContent?.includes("Related to this question"))).toEqual([false, true])
    expect(host.textContent).not.toMatch(/Wrong (run|member)/)
    expect(qa("g1e-fix-question-link").map((a) => new URL((a as HTMLAnchorElement).href).searchParams.get("q"))).toEqual(["q-1", "q-2"])
  })

  it("offers explicit choices including benchmark corrections and reports unavailable IDs without substituting", async () => {
    const correction = { ...fix(1), lever: "benchmark_fix" as const, category: "benchmark_fix", action: "fix_reference" }
    api.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: true, data: recsOf([fix(4), correction, fix(2)]) })
    await show([1, 2, 2, 99].map(recommendationIdOf))
    expect(document.activeElement).toBe(q("g1e-fixes-related-heading"))
    expect(text("g1e-fixes-related")).toMatch(/unavailable/i)
    const choices = qa("g1e-fixes-choice")
    expect(choices).toHaveLength(2)
    const page = choices.find((c) => c.textContent?.includes("finance_margin"))!
    expect(page.textContent).toMatch(/Curator.*Likely/)
    await click(page)
    expect(document.activeElement).toBe(q("g1e-fix-title", cardOf(2)))
    await click(q("g1e-fixes-other"))
    expect(document.activeElement).toBe(q("g1e-fixes-related-heading"))
    await click(choices.find((c) => c !== page)!)
    const bench = q("g1e-fixes-benchmark-item")!
    expect(document.activeElement).toBe(bench.querySelector("h3"))
    expect(bench.querySelector("details")?.open).toBe(true)
    expect(bench.textContent).not.toContain("Mark applied")
    expect(api.markGenieOneEvalRecommendationApplied).not.toHaveBeenCalled()
  })

  it("doesn't redirect to another run's card, even on a late response or a partial ID match", async () => {
    let resolve!: (reply: unknown) => void
    const next = { ...RUN, run_id: runIdOf(90) }
    api.listGenieOneEvalRunRecommendations.mockReturnValueOnce(new Promise((done) => { resolve = done }))
      .mockResolvedValue({ built: true, data: recsOf([{ ...fix(4), run_id: next.run_id }], { run_id: next.run_id }) })
    await show([recommendationIdOf(2)])
    await show([recommendationIdOf(4).slice(1)], next)
    await act(async () => resolve({ built: true, data: recsOf([fix(2)]) }))
    expect(text("g1e-fixes-related")).toMatch(/unavailable/i)
    expect(cardOf(2)).toBeNull()
    expect(document.activeElement).not.toBe(q("g1e-fix-title", cardOf(4)))
    await click(q("g1e-fixes-back"))
    expect(back).toHaveBeenCalledOnce()
  })

  it("rejects a recommendation from another run even when the ID matches", async () => {
    api.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: true, data: recsOf([fix(3)]) })
    await show([recommendationIdOf(3)])
    expect(q("g1e-fixes-error")).not.toBeNull()
    expect(text("g1e-fixes-error")).toContain("don't match this run")
    expect(q("g1e-fix-card")).toBeNull()
    expect(q("g1e-fixes-back")).not.toBeNull()
  })

  it("a failed comparison read doesn't hide fixes or enable a retest; retry doesn't re-read or refocus the fix", async () => {
    api.listGenieOneEvalRuns.mockRejectedValueOnce(new ApiError("Upstream", 502))
    await show([recommendationIdOf(1)])
    expect(document.activeElement).toBe(q("g1e-fix-title", cardOf(1)))
    expect(q("g1e-fix-retest")).toBeNull()
    await click(q("g1e-fixes-context-retry"))
    expect(q("g1e-fix-retest")).not.toBeNull()
    expect(api.listGenieOneEvalRunRecommendations).toHaveBeenCalledTimes(1)
    expect(scroll).toHaveBeenCalledTimes(1)
  })

  it("removes the card on delayed access refusal, even while the other comparison request is pending", async () => {
    let deny!: (reason: unknown) => void
    api.listGenieOneEvalRuns.mockReturnValueOnce(new Promise((_, reject) => { deny = reject }))
    api.listGenieOneEvalQuestionSets.mockReturnValueOnce(new Promise(() => {}))
    await show([recommendationIdOf(2)])
    expect(q("g1e-fix-content")).not.toBeNull()
    await act(async () => deny(new ApiError("Forbidden", 403)))
    expect(onForbidden).toHaveBeenCalledOnce()
    expect(q("g1e-fix-card")).toBeNull()
    expect(api.markGenieOneEvalRecommendationApplied).not.toHaveBeenCalled()
  })

  it("preserves typed blanks and focus through late live owner grouping, regrouping and closing review", async () => {
    let resolve!: (reply: unknown) => void
    api.listGenieOneEvalOwnerEntries.mockReturnValueOnce(new Promise((done) => { resolve = done }))
    api.listGenieOneEvalRunRecommendations.mockResolvedValueOnce({ built: true, data: recsOf([
      { ...fix(2), proposed_content: "Definition: <definition>" }, fix(1),
    ]) })
    await show([recommendationIdOf(2)])
    const input = q("g1e-fix-slot-input") as HTMLInputElement
    input.focus()
    await act(async () => {
      Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!.call(input, "Net of returns")
      input.dispatchEvent(new Event("input", { bubbles: true }))
    })
    await act(async () => resolve({ built: true, data: { domains: [
      { tag_key: "finance_margin", business_owners: [{ name: "New owner" }], technical_owners: [] },
    ] } }))
    expect(document.activeElement).toBe(input)
    expect(text("g1e-fix-owner", cardOf(2))).toContain("New owner")
    await click(q("g1e-fixes-group-cause"))
    await review(cardOf(2))
    await review(cardOf(2))
    expect((q("g1e-fix-slot-input") as HTMLInputElement).value).toBe("Net of returns")
    expect(scroll).toHaveBeenCalledTimes(1)
    expect(api.markGenieOneEvalRecommendationApplied).not.toHaveBeenCalled()
  })

  it("never offers withheld questions, review or batch retest", async () => {
    const hidden = { ...fix(1), target_ref: WITHHELD_PLACEHOLDER, proposed_content: WITHHELD_PLACEHOLDER }
    api.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: true, data: recsOf([hidden]) })
    await show([recommendationIdOf(1)])
    expect(text("g1e-fix-withheld")).toBe(FIX_WITHHELD_TEXT)
    expect(q("g1e-fix-change")).toBeNull()
    expect(q("g1e-fix-question-link")).toBeNull()
    expect(q("g1e-fixes-retest-all")).toBeNull()
    expect(q("g1e-fixes-back")).not.toBeNull()
  })
})

describe("wi_ux2_07 the list (AC-WI-UX2-07.1, 07.2)", () => {
  it("wi_ux2_07 the run's fixes, by owner, numbered in order, each with its status pill", async () => {
    await render()
    expect(api.listGenieOneEvalRunRecommendations).toHaveBeenCalledWith(RUN.run_id, undefined, { includeReview: true })
    expect(qa("g1e-fixes-section").map((s) => s.querySelector("h2")?.textContent)).toEqual(["Dana Lee · Source owner", "Curator · finance-curators", "Agent author · Revenue agent"])
    expect(qa("g1e-fix-title").map((t) => t.textContent?.slice(0, 3))).toEqual(["1. ", "2. ", "3. "])
    expect(qa("g1e-fix-card").map((c) => c.getAttribute("data-recommendation-id"))).toEqual([1, 2, 4].map(recommendationIdOf))
    expect(text("g1e-fix-status", cardOf(1))).toBe("◐ Applied 6 Nov by Dana Lee · Awaiting retest")
    expect(text("g1e-fix-status", cardOf(2))).toBe("○ Proposed · Likely")
  })

  it("wi_ux2_07 the pipeline is cumulative: a fix past Proposed counts as applied", async () => {
    await render()
    // Lane M24d (the the count is every fix a retest is for, a retested one short of evidence too.
    expect(text("g1e-fixes-pipeline")).toBe("Proposed 3→Applied 1→Verified 0 · To retest 1 · Not enough evidence 0 · No effect 0 · Worse 0")
  })

  it("wi_ux2_07 By cause regroups the same cards by their cause", async () => {
    await render()
    await click(q("g1e-fixes-group-cause"))
    expect(q("g1e-fixes-group-cause")?.getAttribute("aria-pressed")).toBe("true")
    expect(qa("g1e-fix-card")).toHaveLength(3)
    expect(qa("g1e-fixes-section")).toHaveLength(3)
  })

  it("wi_ux2_07 Questions it should fix opens this run's Questions filtered to them", async () => {
    const { onOpenQuestions } = await render()
    await click(q("g1e-fix-questions", cardOf(2)))
    expect(onOpenQuestions).toHaveBeenCalledWith(RUN.run_id, { label: expect.any(String), questionIds: fix(2).expected_effect.question_ids })
  })

  it("wi_ux2_07 a seeds fix offers its file, never its JSON on screen", async () => {
    await render()
    const note = q("g1e-fix-ground-truth-note", cardOf(4))
    expect(note?.textContent).toContain("Check the ground truth before using these questions")
    expect(note?.closest("details, [hidden]")).toBeNull()
    expect(q("g1e-fix-ground-truth-note", cardOf(2))).toBeNull()
    await review(cardOf(4))
    expect(text("g1e-fix-seeds", cardOf(4))).toContain("Auto-Optimize")
    expect(q("g1e-fix-content", cardOf(4))).toBeNull()
    expect(text("g1e-fix-download", cardOf(4))).toBe("Download seeds")
  })

  it("acknowledges one download and confirms only browser handoff, clearing the receipt on a failed retry", async () => {
    let finish!: (reply: unknown) => void
    api.downloadGenieOneEvalRecommendationArtifact.mockReturnValue(new Promise((done) => { finish = done }))
    await render()
    await review(cardOf(4))
    const button = q("g1e-fix-download", cardOf(4))!
    const status = () => q("g1e-fix-download-status", cardOf(4))
    await act(async () => { button.click(); button.click() })
    expect(api.downloadGenieOneEvalRecommendationArtifact).toHaveBeenCalledExactlyOnceWith(recommendationIdOf(4))
    expect(button.getAttribute("aria-busy")).toBe("true")
    expect(button.textContent).toBe("Download seeds")
    expect(status()?.getAttribute("role")).toBe("status")
    expect(status()?.textContent).toBe("Preparing download…")
    expect(saved.saveTextFile).not.toHaveBeenCalled()
    const file = { built: true, data: { body: "{}", media_type: "application/json", filename: "seeds.json" } }
    await act(async () => finish(file))
    expect(saved.saveTextFile).toHaveBeenCalledExactlyOnceWith("{}", "application/json", "seeds.json")
    expect(status()?.textContent).toBe("Download started")
    api.downloadGenieOneEvalRecommendationArtifact.mockResolvedValueOnce(file)
    saved.saveTextFile.mockImplementationOnce(() => { throw new Error("No handoff") })
    await click(button)
    expect(q("g1e-fix-download-error", cardOf(4))?.getAttribute("role")).toBe("alert")
    expect(status()?.textContent).toBe("")
    expect(button.hasAttribute("disabled")).toBe(false)
    expect(api.markGenieOneEvalRecommendationApplied).not.toHaveBeenCalled()
  })

  it("doesn't hand off a stale download after navigation to another run", async () => {
    let finish!: (reply: unknown) => void
    api.downloadGenieOneEvalRecommendationArtifact.mockReturnValueOnce(new Promise((done) => { finish = done }))
    await render()
    await review(cardOf(4))
    await click(q("g1e-fix-download", cardOf(4)))
    await render({ run: { ...RUN, run_id: runIdOf(123) } })
    await act(async () => finish({ built: true, data: { body: "{}", filename: "seeds.json" } }))
    expect(saved.saveTextFile).not.toHaveBeenCalled()
  })
})

// Lane M24i (the a scope's Fixes reads each finished run's fixes; one run that can't be read
// leaves the others' fixes listed and names that run, never failing the whole list.
describe("M24i a scope's Fixes with one run unread", () => {
  it("keeps a not-ready response distinct from an empty list when a different run is ready", async () => {
    const older = { ...RUN, run_id: runIdOf(30) }
    api.listGenieOneEvalRunRecommendations.mockImplementation(async (run_id: string) => ({
      built: true, data: recsOf([], { run_id, ready: run_id === older.run_id }),
    }))
    await act(async () => root.render(<Fixes run={RUN} scopeRuns={[RUN, older]} runs={[RUN, older]} groups={[]}
      onForbidden={vi.fn()} onOpenQuestions={vi.fn()} onRunsChanged={vi.fn()} />))
    expect(text("g1e-fixes-pending")).toContain("not ready")
    expect(host.textContent).not.toContain("No suggested changes")
  })

  it.each([1, 5, 20])("reads each of %i scope runs once, keeps the newest, and reads only the source run on a targeted entry", async (count) => {
    const scopeRuns = Array.from({ length: count }, (_, i) => ({ ...RUN, run_id: runIdOf(30 + i) }))
    const recs = scopeRuns.map(({ run_id }, i) => ({ ...fix(4), recommendation_id: recommendationIdOf(30 + i), run_id }))
    api.listGenieOneEvalRunRecommendations.mockImplementation(async (run_id: string) => ({
      built: true, data: recsOf(recs.filter((rec) => rec.run_id === run_id), { run_id }),
    }))
    const props = { scopeRuns, runs: scopeRuns, groups: [], onOpenQuestions: vi.fn(), onRunsChanged: vi.fn(), onForbidden: vi.fn() }
    await act(async () => root.render(<Fixes {...props} run={scopeRuns[0]} />))
    expect(api.listGenieOneEvalRunRecommendations.mock.calls.map(([id]) => id)).toEqual(scopeRuns.map((r) => r.run_id))
    expect(qa("g1e-fix-card")).toEqual([cardOf(30)])
    api.listGenieOneEvalRunRecommendations.mockClear()
    await act(async () => root.render(<Fixes {...props} run={scopeRuns[count - 1]} targetIds={[recs[count - 1].recommendation_id]} />))
    expect(api.listGenieOneEvalRunRecommendations).toHaveBeenCalledExactlyOnceWith(scopeRuns[count - 1].run_id, undefined, { includeReview: true })
    expect(document.activeElement).toBe(q("g1e-fix-title", cardOf(29 + count)))
  })

  it("M24i lists the readable runs' fixes and names the run that couldn't be read, with Try again", async () => {
    const [newer, older] = [F.runs[0], { ...F.runs[0], run_id: runIdOf(30), started_at: "2026-11-01T09:30:00Z" }]
    api.listGenieOneEvalRunRecommendations.mockImplementation(async (id: string) => {
      if (id === older.run_id) throw new ApiError("Upstream", 502)
      return { built: true, data: F.recommendationsOf(id) }
    })
    await act(async () => root.render(
      <Fixes run={newer} scopeRuns={[newer, older]} runs={F.runs} groups={groupSets(F.questionSets, F.runs)}
        onOpenQuestions={vi.fn()} onRunsChanged={vi.fn()} onForbidden={vi.fn()} />,
    ))
    await settle()
    expect(q("g1e-fixes-error")).toBeNull()
    expect(qa("g1e-fix-card").length).toBeGreaterThan(0)
    expect(text("g1e-fixes-unread")).toMatch(/^Couldn't read the fixes from the run of 1 Nov/)
    expect(q("g1e-fixes-unread-retry")).not.toBeNull()
  })

  it("M24i when every run fails, the list says so with Try again", async () => {
    api.listGenieOneEvalRunRecommendations.mockRejectedValue(new ApiError("Upstream", 502))
    await act(async () => root.render(
      <Fixes run={F.runs[0]} scopeRuns={[F.runs[0]]} runs={F.runs} groups={groupSets(F.questionSets, F.runs)}
        onOpenQuestions={vi.fn()} onRunsChanged={vi.fn()} onForbidden={vi.fn()} />,
    ))
    await settle()
    expect(q("g1e-fixes-error")).not.toBeNull()
  })

  it("never batches fixes from separate source runs, even if applied against the same comparison", async () => {
    const older = { ...RUN, run_id: runIdOf(30) }
    api.listGenieOneEvalRunRecommendations.mockImplementation(async (run_id: string) => ({
      built: true, data: recsOf([run_id === RUN.run_id ? fix(1) :
        { ...fix(1), run_id, recommendation_id: recommendationIdOf(99), target_ref: "table:another" }], { run_id }),
    }))
    await act(async () => root.render(<Fixes run={RUN} scopeRuns={[RUN, older]} runs={[RUN, older]} groups={[]}
      onForbidden={vi.fn()} onOpenQuestions={vi.fn()} onRunsChanged={vi.fn()} />))
    expect(qa("g1e-fix-retest")).toHaveLength(2)
    await click(q("g1e-fixes-retest-all"))
    expect(api.planGenieOneEvalRetest).toHaveBeenCalledExactlyOnceWith({ recommendation_ids: [recommendationIdOf(1)] })
  })
})

describe("wi_ux2_07 Mark applied (AC-WI-UX2-07.3)", () => {
  it("keeps concurrent marks busy on their own cards, ignores double activation and settles independently", async () => {
    const pending = new Map<string, (rec: Recommendation) => void>()
    api.markGenieOneEvalRecommendationApplied.mockImplementation((id: string) =>
      new Promise<Recommendation>((resolve) => { pending.set(id, resolve) }))
    await render()
    const mark = (n: number) => q("g1e-fix-mark-applied", cardOf(n))!
    await act(async () => { mark(2).click(); mark(2).click(); mark(4).click() })
    expect(api.markGenieOneEvalRecommendationApplied.mock.calls).toEqual([[recommendationIdOf(2)], [recommendationIdOf(4)]])
    for (const n of [2, 4]) {
      expect(mark(n).getAttribute("aria-busy")).toBe("true")
      expect(mark(n).getAttribute("aria-label")).toBe("Mark applied")
      expect(mark(n).textContent).toBe("Marking…")
      expect(mark(n).hasAttribute("disabled")).toBe(true)
    }
    expect(q("g1e-fixes-toast")).toBeNull()
    const finish = (n: number) => act(async () => pending.get(recommendationIdOf(n))!({
      ...fix(n), fix_state: "applied", applied: fix(1).applied,
    }))
    await finish(4)
    expect(text("g1e-fix-status", cardOf(4))).toContain("Applied")
    expect(mark(2).hasAttribute("disabled")).toBe(true)
    await finish(2)
    expect(text("g1e-fix-status", cardOf(2))).toContain("Applied")
  })

  it("wi_ux2_07 records it, shows the card applied by you, and says what happens next", async () => {
    api.getCurrentUser.mockResolvedValue({ email: "dana.lee@example.com", is_admin: false, groups: [], auth_source: "obo" })
    api.markGenieOneEvalRecommendationApplied.mockResolvedValue({
      ...fix(2), fix_state: "applied", applied: { applied_by: "dana.lee@example.com", applied_at: "2026-11-07T10:00:00", before_run_id: RUN.run_id },
    })
    await render()
    await click(q("g1e-fix-mark-applied", cardOf(2)))
    expect(api.markGenieOneEvalRecommendationApplied).toHaveBeenCalledExactlyOnceWith(recommendationIdOf(2))
    expect(text("g1e-fix-status", cardOf(2))).toBe("◐ Applied 7 Nov by you · Awaiting retest")
    expect(text("g1e-fixes-toast")).toMatch(/^ⓘMarked applied\. A retest gives its verdict\./)
    expect(text("g1e-fixes-retest-all")).toBe("Retest applied fixes (2)")
  })

  it("previews the named calculation check separately from the answer verdict", async () => {
    const rec = fix(1)
    await render({ recs: recsOf([{ ...rec, expected_effect: { ...rec.expected_effect, check: "agent_calculation" } }]) })
    await click(q("g1e-fix-retest"))
    expect(text("g1e-retest-dialog")).toContain("calculation and final answer")
    expect(text("g1e-retest-dialog")).not.toContain("other specific issue")
    expect(api.retestGenieOneEvalRecommendation).not.toHaveBeenCalled()
  })

  it("a fresh retest read supersedes the local Mark applied response", async () => {
    api.markGenieOneEvalRecommendationApplied.mockResolvedValue({ ...fix(2), fix_state: "applied", applied: fix(1).applied })
    await render()
    await click(q("g1e-fix-mark-applied", cardOf(2)))
    await click(q("g1e-fix-retest", cardOf(2)))
    api.retestGenieOneEvalRecommendation.mockResolvedValue({ run_id: runIdOf(9), job_run_id: 1 })
    api.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: true, data: recsOf([{ ...fix(2), fix_state: "retesting" }]) })
    await click(q("g1e-retest-start"))
    expect(text("g1e-fix-status", cardOf(2))).toContain("Retesting")
    expect(q("g1e-fix-retest")).toBeNull()
  })

  it("P1 8 marking a merged card applied marks every recommendation it is one fix of", async () => {
    const dup = (n: number, ids: string[]) => ({ ...fix(4), recommendation_id: recommendationIdOf(20 + n), expected_effect: { question_ids: ids } })
    api.markGenieOneEvalRecommendationApplied.mockImplementation(async (id: string) => ({ ...fix(4), recommendation_id: id, fix_state: "applied", applied: { applied_by: "dana.lee@example.com", applied_at: "2026-11-07T10:00:00", before_run_id: RUN.run_id } }))
    await render({ recs: recsOf([dup(1, ["q1"]), dup(2, ["q2"])]) })
    await click(q("g1e-fix-mark-applied"))
    expect(api.markGenieOneEvalRecommendationApplied.mock.calls.map((c) => c[0])).toEqual([recommendationIdOf(21), recommendationIdOf(22)])
  })

  it("Chat request l: onMarkedApplied hears each recommendation once every member landed, and never on a refusal", async () => {
    const dup = (n: number, ids: string[]) => ({ ...fix(4), recommendation_id: recommendationIdOf(20 + n), expected_effect: { question_ids: ids } })
    api.markGenieOneEvalRecommendationApplied.mockImplementation(async (id: string) => ({ ...fix(4), recommendation_id: id, fix_state: "applied", applied: { applied_by: "dana.lee@example.com", applied_at: "2026-11-07T10:00:00", before_run_id: RUN.run_id } }))
    const onMarkedApplied = vi.fn()
    await render({ recs: recsOf([dup(1, ["q1"]), dup(2, ["q2"])]), onMarkedApplied })
    await click(q("g1e-fix-mark-applied"))
    expect(onMarkedApplied.mock.calls.map((c) => [c[0].recommendation_id, c[0].fix_state])).toEqual([
      [recommendationIdOf(21), "applied"], [recommendationIdOf(22), "applied"]])

    await act(async () => root.unmount()); root = createRoot(host)
    api.markGenieOneEvalRecommendationApplied.mockReset()
    api.markGenieOneEvalRecommendationApplied.mockResolvedValueOnce({ ...fix(4), recommendation_id: recommendationIdOf(21), fix_state: "applied" })
      .mockRejectedValueOnce(new ApiError("Not found", 404))
    const second = vi.fn()
    await render({ recs: recsOf([dup(1, ["q1"]), dup(2, ["q2"])]), onMarkedApplied: second })
    await click(q("g1e-fix-mark-applied"))
    expect(second).not.toHaveBeenCalled()
    // Lane M24d (the a part-failed merged card says how much landed, never a bare refusal.
    expect(qa("g1e-fix-mark-error").map((e) => e.textContent)).toEqual([
      "Marked 1 of 2 parts of this fix applied; couldn't mark the rest. Not found. Mark it applied again to finish."])
  })

  it("wi_ux2_07 a refusal shows on that card only", async () => {
    api.markGenieOneEvalRecommendationApplied.mockRejectedValue(new ApiError("Not found", 404))
    await render()
    await click(q("g1e-fix-mark-applied", cardOf(2)))
    expect(text("g1e-fix-mark-error", cardOf(2))).toBe("Couldn't mark it applied. Not found")
    expect(q("g1e-fix-mark-error", cardOf(1))).toBeNull()
  })
})

describe("lane Q26g (walk 3 L3-41): Mark applied with blanks left asks what was done", () => {
  const blank = () => ({ ...fix(2), lever: "page", artifact: { ...fix(2).artifact, media_type: "text/markdown" },
    proposed_content: "| Cited | Expected |\n|---|---|\n| <cited source definition> | <expected source definition> |\n" })

  it("with blanks left, the first press asks; Yes, I made the change records it", async () => {
    api.markGenieOneEvalRecommendationApplied.mockResolvedValue({ ...blank(), fix_state: "applied" })
    await render({ recs: recsOf([blank()]) })
    await click(q("g1e-fix-mark-applied"))
    expect(api.markGenieOneEvalRecommendationApplied).not.toHaveBeenCalled()
    expect(text("g1e-fix-mark-confirm-text")).toBe(MARK_WITH_BLANKS_TEXT)
    await click(q("g1e-fix-mark-confirm-yes"))
    expect(api.markGenieOneEvalRecommendationApplied).toHaveBeenCalledOnce()
  })

  it("Not yet records nothing", async () => {
    await render({ recs: recsOf([blank()]) })
    await click(q("g1e-fix-mark-applied"))
    await click(q("g1e-fix-mark-confirm-no"))
    expect(q("g1e-fix-mark-confirm-text")).toBeNull()
    expect(api.markGenieOneEvalRecommendationApplied).not.toHaveBeenCalled()
  })
})

describe("FX-15 (W49, W53): the retest start is off while it can't act, and busy once pressed", () => {
  const plan = planFor([recommendationIdOf(1)])

  it.each([new ApiError("Upstream", 502), new TypeError("Failed to fetch")])("R7 a failed plan leaves Start off until an explicit, successful retry (%s)", async (error) => {
    let finish!: (p: RetestPlanView) => void
    api.planGenieOneEvalRetest.mockRejectedValueOnce(error).mockReturnValueOnce(new Promise((done) => { finish = done }))
    await render()
    await click(q("g1e-fix-retest", cardOf(1)))
    const start = q("g1e-retest-start") as HTMLButtonElement
    expect(start.disabled).toBe(true)
    expect(text("g1e-retest-error")).toMatch(/couldn't/i)
    expect(text("g1e-retest-asks")).not.toMatch(/no control|no must-never-break/i)
    await click(start)
    await click(q("g1e-retest-retry"))
    expect(start.disabled).toBe(true)
    expect(api.planGenieOneEvalRetest).toHaveBeenCalledTimes(2)
    await act(async () => finish(plan))
    expect(start.disabled).toBe(false)
    expect(q("g1e-retest-error")).toBeNull()
    expect(api.retestGenieOneEvalRecommendation).not.toHaveBeenCalled()
  })

  it.each([
    ["a different fix", { recommendation_ids: [recommendationIdOf(2)] }],
    ["a different comparison run", { before_run_id: runIdOf(49) }],
    ["different questions with the same count", { question_ids: ["other", ...plan.question_ids.slice(1)] }],
    ["duplicate questions", { question_ids: [plan.question_ids[1], ...plan.question_ids.slice(1)] }],
    ["an unknown comparison count", { control: { count: null } }],
    ["an invalid comparison count", { control: { count: -1 } }],
    ["more decisive controls than planned", { decisive: { fix: 1, control: 5 } }],
    ["more decisive targets than planned", { decisive: { fix: plan.question_ids.length + 1, control: 4 } }],
    ["a missing held-out count", { held_out: undefined }],
    ["a missing guard field", { must_never_break_run_id: undefined }],
    ["an invalid guard ID", { must_never_break_run_id: "" }],
    ["missing verdict context", { decisive: undefined }],
    ["contradictory verdict context", { reachable: [] }],
    ["an incomplete answer", null],
  ] as const)("R7 rejects %s without starting a job", async (_, over) => {
    api.planGenieOneEvalRetest.mockResolvedValueOnce(over && { ...plan, ...over })
    await render()
    await click(q("g1e-fix-retest", cardOf(1)))
    const start = q("g1e-retest-start") as HTMLButtonElement
    expect(start.disabled).toBe(true)
    await click(start)
    expect(api.getGenieOneEvalRun).not.toHaveBeenCalled()
    expect(q("g1e-retest-retry")).not.toBeNull()
    expect(api.retestGenieOneEvalRecommendation).not.toHaveBeenCalled()
  })

  it("R7 the list cannot replace a comparison run the planner says is unavailable", async () => {
    api.planGenieOneEvalRetest.mockResolvedValueOnce({ ...plan, can_verdict: false, reachable: [], verdict_reason: "no_before_run" })
    await render()
    await click(q("g1e-fix-retest", cardOf(1)))
    expect((q("g1e-retest-start") as HTMLButtonElement).disabled).toBe(true)
    expect(text("g1e-retest-error")).toContain("run before")
    await click(q("g1e-retest-retry"))
    expect(api.planGenieOneEvalRetest).toHaveBeenCalledTimes(2)
    expect((q("g1e-retest-start") as HTMLButtonElement).disabled).toBe(false)
  })

  it("R7 a confirmed zero and an explicit absence of guards are not failed reads", async () => {
    api.planGenieOneEvalRetest.mockResolvedValueOnce({ ...plan, control: { count: 0 }, decisive: { fix: 5, control: 0 },
      can_verdict: false, reachable: ["no_effect"], verdict_reason: "control_below_min_read" })
    await render()
    await click(q("g1e-fix-retest", cardOf(1)))
    expect(text("g1e-retest-asks")).toContain("no control questions")
    expect(text("g1e-retest-asks")).toContain("No must-never-break run is included")
    expect(text("g1e-retest-verdict")).toContain("It can still show No effect")
    expect((q("g1e-retest-start") as HTMLButtonElement).disabled).toBe(false)
  })

  it("R7 changing the application invalidates a successful plan even for the same recommendation", async () => {
    const onForbidden = vi.fn()
    const show = (rec: Recommendation) => act(async () => root.render(
      <RetestDialog fixes={[rec]} runs={F.runs} guard={null} onForbidden={onForbidden} onClose={vi.fn()} onStarted={vi.fn()} />,
    ))
    await show(fix(1))
    expect((q("g1e-retest-start") as HTMLButtonElement).disabled).toBe(false)
    api.planGenieOneEvalRetest.mockRejectedValueOnce(new ApiError("Forbidden", 403))
    await show({ ...fix(1), applied: { ...fix(1).applied!, applied_at: "2026-11-07T12:00:00" } })
    expect((q("g1e-retest-start") as HTMLButtonElement).disabled).toBe(true)
    expect(onForbidden).toHaveBeenCalledOnce()
    expect(api.retestGenieOneEvalRecommendation).not.toHaveBeenCalled()
  })

  it("R7 requires the complete selected batch, not a plan for just the first member", async () => {
    api.planGenieOneEvalRetest.mockResolvedValueOnce(plan)
    await render({ recs: recsOf([fix(1), { ...fix(2), fix_state: "applied", applied: fix(1).applied }]) })
    await click(q("g1e-fixes-retest-all"))
    await click(q("g1e-retest-start"))
    expect(api.retestGenieOneEvalRecommendations).not.toHaveBeenCalled()
    expect(q("g1e-retest-retry")).not.toBeNull()
  })

  it("R7 waits for the named guard, rejects a missing count or wrong ID, then retries the read without starting", async () => {
    const guardId = runIdOf(40)
    api.planGenieOneEvalRetest.mockResolvedValue({ ...plan, must_never_break_run_id: guardId })
    let finish!: (v: unknown) => void
    api.getGenieOneEvalRun.mockReturnValueOnce(new Promise((done) => { finish = done }))
      .mockResolvedValueOnce(runDetail({}, { run_id: runIdOf(41), questions_total: 7 }))
      .mockResolvedValueOnce(runDetail({}, { run_id: guardId, questions_total: 7, set_kind: "must_never_break" }))
    await render()
    await click(q("g1e-fix-retest", cardOf(1)))
    const start = q("g1e-retest-start") as HTMLButtonElement
    expect(start.disabled).toBe(true)
    await act(async () => finish(runDetail({}, { run_id: guardId, questions_total: null })))
    expect(start.disabled).toBe(true)
    expect(text("g1e-retest-error")).toContain("must-never-break")
    await click(q("g1e-retest-retry"))
    expect(start.disabled).toBe(true)
    await click(q("g1e-retest-retry"))
    expect(start.disabled).toBe(false)
    expect(text("g1e-retest-asks")).toContain("7 questions that must never break")
    expect(api.retestGenieOneEvalRecommendation).not.toHaveBeenCalled()
  })

  it("R7 a comparison run outside the list must be readable and match before starting", async () => {
    api.getGenieOneEvalRun.mockRejectedValueOnce(new ApiError("Upstream", 502)).mockResolvedValueOnce(runDetail({}, RUN))
    await render({ runs: [] })
    await click(q("g1e-fix-retest", cardOf(1)))
    const start = q("g1e-retest-start") as HTMLButtonElement
    expect(start.disabled).toBe(true)
    await click(q("g1e-retest-retry"))
    expect(start.disabled).toBe(false)
    expect(api.retestGenieOneEvalRecommendation).not.toHaveBeenCalled()
  })

  it("W49: Start retest is disabled with its reason beside it while the plan is read, and enabled when it passes", async () => {
    let answer: (v: unknown) => void = () => {}
    api.planGenieOneEvalRetest.mockReturnValue(new Promise((resolve) => { answer = resolve }))
    await render()
    await click(q("g1e-fix-retest", cardOf(1)))
    expect((q("g1e-retest-start") as HTMLButtonElement).disabled).toBe(true)
    expect(text("g1e-retest-checking")).toBe("Checking whether this retest can run…")
    await act(async () => answer(plan))
    expect((q("g1e-retest-start") as HTMLButtonElement).disabled).toBe(false)
    expect(q("g1e-retest-checking")).toBeNull()
  })

  it("W52: the dialog says what it asks from the plan's counts, and when it can't give a verdict says so before Start", async () => {
    api.planGenieOneEvalRetest.mockResolvedValue({ ...plan, control: { count: 2 }, held_out: { count: 1 },
      decisive: { fix: 0, control: 0 }, can_verdict: false, verdict_reason: "fix_all_inferred", reachable: [] })
    await render()
    await click(q("g1e-fix-retest", cardOf(1)))
    expect(text("g1e-retest-asks")).toMatch(/2 control questions that failed before and the fix doesn't touch, and 1 held-out question/)
    expect(text("g1e-retest-verdict")).toContain(`This retest can't give a verdict: all ${plan.question_ids.length} of the fix's questions are Inferred, so they don't decide the verdict.`)
    expect((q("g1e-retest-start") as HTMLButtonElement).disabled).toBe(false) // offered, as the secondary action
  })

  it("W53: while the start is in flight the button says so, is disabled, and a second press starts nothing", async () => {
    api.planGenieOneEvalRetest.mockResolvedValue(plan)
    let finish: (v: unknown) => void = () => {}
    api.retestGenieOneEvalRecommendation.mockReturnValue(new Promise((resolve) => { finish = resolve }))
    await render()
    await click(q("g1e-fix-retest", cardOf(1)))
    const start = q("g1e-retest-start") as HTMLButtonElement
    await click(start)
    await click(start)
    expect(api.retestGenieOneEvalRecommendation).toHaveBeenCalledTimes(1)
    expect(start.textContent).toBe("Starting the retest…")
    expect(start.disabled).toBe(true)
    expect(text("g1e-retest-starting")).toBe("Starting the retest. Once it starts, follow its progress in Runs.")
    await act(async () => finish({ run_id: runIdOf(9), job_run_id: 1 }))
    expect(text("g1e-fixes-toast")).toContain("Retest started. Find it in Runs")
  })
})

describe("wi_ux2_07 Retest now (AC-WI-UX2-07.4, 07.5)", () => {
  it("wi_ux2_07 the dialog says what it re-asks, its size and what it compares with, then starts one retest", async () => {
    api.retestGenieOneEvalRecommendation.mockResolvedValue({ run_id: runIdOf(9), job_run_id: 1 })
    const { onRunsChanged } = await render()
    await click(q("g1e-fix-retest", cardOf(1)))
    const dialog = q("g1e-retest-dialog")!
    expect(dialog.getAttribute("role")).toBe("dialog")
    expect(dialog.getAttribute("aria-modal")).toBe("true")
    expect(document.getElementById(dialog.getAttribute("aria-labelledby")!)?.textContent).toBe("Retest this fix")
    expect(document.activeElement).toBe(q("g1e-retest-start"))
    const own = (fix(1).expected_effect.question_ids as string[]).length
    expect(text("g1e-retest-asks")).toContain(`${own} questions`)
    expect(text("g1e-retest-asks")).toContain("No must-never-break run is included")
    expect(text("g1e-retest-asks")).not.toContain("no other questions")
    expect(dialog.textContent).toContain("answers improved")
    expect(dialog.textContent).not.toContain("base answer accuracy")
    expect(text("g1e-retest-size")).toBe(`${own} questions × 2 repeats · time not known yet · cost not known yet`)
    // Walk 3: the identity by the one helper's words, never its application ID.
    expect(text("g1e-retest-identity")).toBe("Asked as the asking group. Its earlier chats are cleared first.")
    expect(text("g1e-retest-identity")).not.toContain(principalOf(1))
    expect(text("g1e-retest-compared")).toMatch(/^Compared with: the run before the fix was applied \(6 Nov, 14:02\)$/)
    await click(q("g1e-retest-start"))
    expect(api.retestGenieOneEvalRecommendation).toHaveBeenCalledExactlyOnceWith(recommendationIdOf(1))
    expect(q("g1e-retest-dialog")).toBeNull()
    // Lane M24d (the the run's name reads as a name, not a quotation.
    expect(text("g1e-fixes-toast")).toBe("ⓘRetest started. Find it in Runs as Retest of 1 fix.Dismiss")
    expect(onRunsChanged).toHaveBeenCalledOnce()
  })

  // Lane M24d (the the dialog reads the retest's plan from the server, so a must-never-break
  // run older than the capped runs list is still the one it names, with its questions.
  it("M24d the dialog names the server's must-never-break run, even one the runs list doesn't hold", async () => {
    const guardId = runIdOf(40)
    api.planGenieOneEvalRetest.mockResolvedValue({ ...planFor([recommendationIdOf(1)]), must_never_break_run_id: guardId })
    api.getGenieOneEvalRun.mockImplementation(async (id: string) => runDetail({}, { ...F.runs[1], run_id: id, questions_total: 7, set_kind: "must_never_break" }))
    await render()
    await click(q("g1e-fix-retest", cardOf(1)))
    expect(api.planGenieOneEvalRetest).toHaveBeenCalledWith({ recommendation_ids: [recommendationIdOf(1)] })
    expect(api.getGenieOneEvalRun).toHaveBeenCalledWith(guardId)
    expect(text("g1e-retest-asks")).toMatch(/Plus the 7 questions that must never break/)
  })

  // Lane M24d (the the cost says it's being read, and a read that failed says so.
  it("M24d the retest's cost reads as being read while it loads, and as unread when its read fails", async () => {
    api.getGenieOneEvalRunScorecard.mockReturnValue(new Promise(() => {}))
    await render()
    await click(q("g1e-fix-retest", cardOf(1)))
    expect(text("g1e-retest-size")).toMatch(/cost being read…$/)
    await act(async () => q("g1e-retest-dialog")!.dispatchEvent(new KeyboardEvent("keydown", { key: "Escape", bubbles: true })))
    api.getGenieOneEvalRunScorecard.mockRejectedValue(new ApiError("Upstream", 502))
    await act(async () => root.unmount()); root = createRoot(host)
    await render()
    await click(q("g1e-fix-retest", cardOf(1)))
    expect(text("g1e-retest-size")).toMatch(/cost couldn't be read$/)
    expect((q("g1e-retest-start") as HTMLButtonElement).disabled).toBe(false)
  })

  // Missing grants link to Setup and access, where they're listed.
  it("M24d a missing-grants refusal links to Setup and access", async () => {
    api.retestGenieOneEvalRecommendation.mockRejectedValue(new ApiError("Missing grants", 409, null, { detail: "x", missing_grants: ["a.b"] }))
    await render()
    await click(q("g1e-fix-retest", cardOf(1)))
    await click(q("g1e-retest-start"))
    const link = q("g1e-retest-open-setup") as HTMLAnchorElement | null
    expect(link?.textContent).toBe("Open Setup and access")
    expect(link?.getAttribute("href")).toContain("setup=1")
  })

  // Lane H1b (3 L3-44): on dev the refusal showed only after Start, pressed while the plan was still being read.
  it("h1b Start stays off while the retest's plan is being checked, then a refusal shows without pressing it", async () => {
    let refuse: (err: unknown) => void = () => {}
    api.planGenieOneEvalRetest.mockReturnValue(new Promise((_, reject) => { refuse = reject }))
    await render()
    await click(q("g1e-fix-retest", cardOf(1)))
    expect((q("g1e-retest-start") as HTMLButtonElement).disabled).toBe(true)
    expect(text("g1e-retest-checking")).toBe("Checking whether this retest can run…")
    await act(async () => refuse(new ApiError("The run before this fix recorded no scope, so a retest can't find the set's must-never-break questions", 409)))
    expect(text("g1e-retest-error")).toBe("The run before this fix recorded no scope, so a retest can't find the set's must-never-break questions")
    expect((q("g1e-retest-start") as HTMLButtonElement).disabled).toBe(true)
    expect(q("g1e-retest-checking")).toBeNull()
    expect(api.retestGenieOneEvalRecommendation).not.toHaveBeenCalled()
  })

  it("h1b Start turns on once the plan answers", async () => {
    let answer: (plan: unknown) => void = () => {}
    api.planGenieOneEvalRetest.mockReturnValue(new Promise((resolve) => { answer = resolve }))
    await render()
    await click(q("g1e-fix-retest", cardOf(1)))
    expect((q("g1e-retest-start") as HTMLButtonElement).disabled).toBe(true)
    await act(async () => answer(planFor([recommendationIdOf(1)])))
    expect((q("g1e-retest-start") as HTMLButtonElement).disabled).toBe(false)
  })

  it("M24d a plan the server refuses says why before Start, and Start stays off", async () => {
    api.planGenieOneEvalRetest.mockRejectedValue(new ApiError("This fix has no finished run of its question set before it to compare with", 409))
    await render()
    await click(q("g1e-fix-retest", cardOf(1)))
    expect(text("g1e-retest-error")).toBe("This fix has no finished run of its question set before it to compare with")
    expect((q("g1e-retest-start") as HTMLButtonElement).disabled).toBe(true)
  })

  it("wi_ux2_07 a refusal says why in the dialog, and Escape closes it", async () => {
    api.retestGenieOneEvalRecommendation.mockRejectedValue(new ApiError("Another run is going for this identity. Try again when it finishes.", 409))
    await render()
    await click(q("g1e-fix-retest", cardOf(1)))
    await click(q("g1e-retest-start"))
    expect(text("g1e-retest-error")).toBe("Another run is going for this identity. Try again when it finishes.")
    await act(async () => q("g1e-retest-dialog")!.dispatchEvent(new KeyboardEvent("keydown", { key: "Escape", bubbles: true })))
    expect(q("g1e-retest-dialog")).toBeNull()
  })

  it("wi_ux2_07 Retest applied fixes takes the fixes applied against one run, as one retest", async () => {
    const two = { ...fix(2), fix_state: "applied" as const, applied: { applied_by: "Dana Lee", applied_at: "2026-11-06T17:00:00", before_run_id: runIdOf(8) } }
    api.retestGenieOneEvalRecommendations.mockResolvedValue({ run_id: runIdOf(9), job_run_id: 1 })
    await render({ recs: recsOf([fix(1), two]) })
    await click(q("g1e-fixes-retest-all"))
    expect(document.getElementById(q("g1e-retest-dialog")!.getAttribute("aria-labelledby")!)?.textContent).toBe("Retest 2 applied fixes")
    await click(q("g1e-retest-start"))
    expect(api.retestGenieOneEvalRecommendations).toHaveBeenCalledExactlyOnceWith({ recommendation_ids: [recommendationIdOf(1), recommendationIdOf(2)] })
  })

  it("wi_ux2_07 Retest applied fixes shows only when a fix awaits one", async () => {
    await render({ recs: recsOf([fix(2)]) })
    expect(q("g1e-fixes-retest-all")).toBeNull()
  })

  it("wi_ux2_07 a fix being retested shows the retest's asks as they come in", async () => {
    api.getGenieOneEvalRunProgress.mockResolvedValue({ status: "running", phase: "ask", phases: [], questions_total: 15, asks_total: 30, asks_done: 9, asks_failed: 0, graded: 0, job_run_url: null })
    const going: RunSummary = { ...F.runs[1], run_id: runIdOf(9), status: "running", retest_of: [recommendationIdOf(1)] }
    await render({ recs: recsOf([{ ...fix(1), fix_state: "retesting" }]), runs: [going, ...F.runs] })
    expect(api.getGenieOneEvalRunProgress).toHaveBeenCalledWith(runIdOf(9))
    expect(text("g1e-fix-status", cardOf(1))).toBe("◐ Retesting · 9 of 30 asks")
    expect(q("g1e-fix-retest", cardOf(1))).toBeNull()
  })

  // Lane M24d (the when the retest ends, the fixes are read again, so its verdict shows
  // without a reload.
  it("M24d when the retest ends, the list is read again and the verdict shows", async () => {
    api.getGenieOneEvalRunProgress.mockResolvedValue({ status: "succeeded", phase: "publish", phases: [], questions_total: 15, asks_total: 30, asks_done: 30, asks_failed: 0, graded: 30, job_run_url: null })
    const going: RunSummary = { ...F.runs[1], run_id: runIdOf(9), status: "running", retest_of: [recommendationIdOf(1)] }
    api.listGenieOneEvalRunRecommendations
      .mockResolvedValueOnce({ built: true, data: recsOf([{ ...fix(1), fix_state: "retesting" }]) })
      .mockResolvedValue({ built: true, data: recsOf([{ ...fix(1), fix_state: "verified", verification: {
        before_run_id: runIdOf(8), retest_run_id: runIdOf(9), improved: 5, regressed: 0, changed: 5, p_value: 0.03,
        must_never_break_breaks: [], must_never_break: "checked" as const, result: "verified" as const, verified_at: "2026-11-07T10:00:00" } }]) })
    const { onRunsChanged } = await render({ runs: [going, ...F.runs] })
    await settle()
    expect(api.listGenieOneEvalRunRecommendations.mock.calls.length).toBeGreaterThanOrEqual(2)
    expect(text("g1e-fix-status", cardOf(1))).toMatch(/^✓ Verified/)
    expect(onRunsChanged).toHaveBeenCalled()
  })

  // A fix with no finished run before it can't be retested, so it isn't offered.
  it("M24d an applied fix with no run before it offers no Retest", async () => {
    const applied = { ...fix(1), fix_state: "applied" as const, applied: { ...(fix(1).applied ?? { applied_by: "dana@example.com", applied_at: "2026-11-06T10:00:00" }), before_run_id: null } }
    await render({ recs: recsOf([applied]) })
    expect(q("g1e-fix-retest", cardOf(1))).toBeNull()
  })
})

describe("wi_ux2_07 verdicts (AC-WI-UX2-07.3, 07.6)", () => {
  const verdict = (result: "verified" | "no_effect" | "regressed", over: object = {}) => ({
    before_run_id: runIdOf(8), retest_run_id: runIdOf(9), improved: 5, regressed: 0, changed: 5, p_value: 0.03,
    must_never_break_breaks: [], must_never_break: "checked" as const, result, verified_at: "2026-11-07T10:00:00", ...over,
  })

  const publication = { source: "published" as const, publication_id: "c".repeat(64), policy_version: "1.0" }
  const review = { state: "complete" as const, clean_confirmed: false, items: [], question_count: 0, incomplete_count: 0 }

  it.each(["matched", "different publication", "different baseline", "missing verification", "withheld", "absent review"])(
    "only offers Advisor for the exact displayed retest: %s", async mode => {
      const ask = vi.fn()
      const verification = mode === "missing verification" ? null : verdict("verified", {
        before_run_id: mode === "different baseline" ? runIdOf(99) : RUN.run_id, retest_run_id: runIdOf(98),
      })
      const rec = { ...fix(1), fix_state: "verified" as const, verification }
      api.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: true,
        data: recsOf([rec], { status: RUN.status, publication,
          review: mode === "absent review" ? null : mode === "withheld" ? { ...review, state: "partial", question_count: null } : review }) })
      await act(async () => root.render(<FixesForRun run={RUN} onOpenQuestions={vi.fn()} onForbidden={vi.fn()}
        advisorPublication={mode === "different publication" ? { ...publication, publication_id: "a".repeat(64) } : publication}
        onAskAboutFix={ask} />))
      await settle()
      const button = q("g1e-fix-ask")
      if (mode === "matched") {
        await click(button)
        expect(ask).toHaveBeenCalledWith(rec.recommendation_id, button, runIdOf(98))
      } else expect(button).toBeNull()
      expect(api.planGenieOneEvalRetest).not.toHaveBeenCalled()
      expect(api.markGenieOneEvalRecommendationApplied).not.toHaveBeenCalled()
    })

  it("wi_ux2_07 shows only the linked verification, not unrelated proposals missing their current state", async () => {
    const rec = { ...fix(1), fix_state: "verified" as const, verification: verdict("verified") }
    api.listGenieOneEvalRunRecommendations.mockResolvedValue({
      built: true, data: recsOf([fix(2), rec], { publication, review }),
    })
    const open = vi.fn()
    await act(async () => root.render(<FixesForRun run={RUN} targetIds={[rec.recommendation_id]}
      advisorPublication={publication} advisorTarget={{ publicationId: publication.publication_id, retestRunId: runIdOf(9) }}
      onOpenQuestions={open} onForbidden={vi.fn()} />))
    await settle()
    expect(qa("g1e-fix-card").map(card => card.dataset.recommendationId)).toEqual([rec.recommendation_id])
    expect(q("g1e-fix-mark-applied")).toBeNull()
    expect(open).not.toHaveBeenCalled()
    await click([...cardOf(1).querySelectorAll("button")].find(b => b.textContent === "View retest answers")!)
    expect(open).toHaveBeenCalledExactlyOnceWith(runIdOf(9), undefined)
  })

  it.each(["newer retest", "baseline", "application", "state", "publication", "policy", "withheld", "duplicate",
    "merged", "missing", "unavailable review", "benchmark correction"])(
    "wi_ux2_07 refuses an Advisor link instead of opening a different or ambiguous fix: %s", async fault => {
      const rec = { ...fix(1), fix_state: "verified" as const, verification: verdict("verified") }
      const other = { ...rec, recommendation_id: recommendationIdOf(99) }
      const changes: Record<string, Partial<Recommendation>> = {
        "newer retest": { verification: verdict("verified", { retest_run_id: runIdOf(10) }) },
        baseline: { verification: verdict("verified", { before_run_id: runIdOf(6) }) },
        application: { applied: { ...rec.applied!, before_run_id: runIdOf(6) } },
        state: { fix_state: "regressed" },
        withheld: { proposed_content: WITHHELD_PLACEHOLDER },
        "benchmark correction": { lever: "benchmark_fix" },
      }
      const rows = fault === "duplicate" ? [rec, { ...rec, target_ref: "table:other" }]
        : fault === "merged" ? [other, rec] : fault === "missing" ? [other] : [{ ...rec, ...changes[fault] }]
      api.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: true, data: recsOf(rows, {
        publication: fault === "publication" ? { ...publication, publication_id: "b".repeat(64) }
          : fault === "policy" ? { ...publication, policy_version: "2.0" } : publication,
        review: fault === "unavailable review" ? { ...review, state: "unavailable" } : review,
      }) })
      await act(async () => root.render(<FixesForRun run={RUN} targetIds={[rec.recommendation_id]}
        advisorPublication={publication} advisorTarget={{ publicationId: publication.publication_id, retestRunId: runIdOf(9) }}
        onOpenQuestions={vi.fn()} onForbidden={vi.fn()} />))
      await settle()
      expect(qa("g1e-fix-card")).toHaveLength(0)
      expect(text("g1e-linked-fix-unavailable")).toMatch(/unavailable/i)
      expect(q("g1e-fix-content")).toBeNull()
      expect(api.listGenieOneEvalRunRecommendations).toHaveBeenCalledExactlyOnceWith(RUN.run_id, runIdOf(9), { includeReview: true })
      expect(api.markGenieOneEvalRecommendationApplied).not.toHaveBeenCalled()
      expect(api.planGenieOneEvalRetest).not.toHaveBeenCalled()
    })

  it("wi_ux2_07 verified says who applied it and which retest verified it", async () => {
    await render({ recs: recsOf([{ ...fix(1), fix_state: "verified", verification: verdict("verified") }]) })
    expect(text("g1e-fix-status", cardOf(1))).toBe("✓ Verified · 5 improved, 0 regressed · must-never-break held")
    expect(text("g1e-fix-verified-line", cardOf(1))).toBe("Applied 6 Nov by Dana Lee · verified by the retest of 7 Nov")
  })

  it.each([
    ["required_citation", 0, 2, "Required source: 0 restored, 2 still missing."],
    ["agent_calculation", 2, 0, "Calculation and final answer: 2 matched, 0 still wrong."],
    ["agent_calculation", null, null, "Couldn’t verify the calculation and final answer."],
  ] as const)("keeps the measured issue distinct from answer impact: %s %s", async (kind, recovered, still_missing, label) => {
    const direct = { kind, schema_version: 1, recovered, still_missing, excluded: recovered == null ? 2 : 0,
      reason: recovered == null ? "incomplete" : null }
    await render({ recs: recsOf([{ ...fix(1), fix_state: "verified",
      verification: verdict("verified", { detail: { direct, fix: { read: 5 },
        control: { read: 5, recovered: 0, not_recovered: 5, p_value: 0.03 },
        held_out: { read: 1, now_pass: 1 }, inferred: { count: 0 }, repeatability: { count: 0 } } }) }]) })
    expect(cardOf(1).textContent).toContain(label)
    expect(cardOf(1).textContent).toContain("Answer impact")
    expect(text("g1e-fix-status", cardOf(1))).not.toContain("✓")
  })

  it("wi_ux2_07 no effect asks why, and the fix can be applied again", async () => {
    await render({ recs: recsOf([{ ...fix(1), fix_state: "no_effect", verification: verdict("no_effect", { improved: 0, changed: 0 }) }]) })
    expect(text("g1e-fix-no-effect-why", cardOf(1))).toMatch(/^Why might this be\?/)
    expect(text("g1e-fix-mark-applied", cardOf(1))).toBe("Mark applied again")
  })

  // Lane M24d (the a "no effect" fix can be retested again, after the wait its words ask for.
  it("M24d no effect offers Retest now beside Mark applied again", async () => {
    await render({ recs: recsOf([{ ...fix(1), fix_state: "no_effect", verification: verdict("no_effect", { improved: 0, changed: 0 }) }]) })
    expect(q("g1e-fix-retest", cardOf(1))).not.toBeNull()
  })

  // A regressed fix is to be reverted, so it never offers to mark the same fix applied again.
  it("M24d regressed says how to revert and offers no Mark applied again", async () => {
    await render({ recs: recsOf([{ ...fix(1), fix_state: "regressed", verification: verdict("regressed", { must_never_break_breaks: ["q-050"] }) }]) })
    expect(text("g1e-fix-regressed", cardOf(1))).toMatch(/To revert/)
    expect(q("g1e-fix-mark-applied", cardOf(1))).toBeNull()
  })

  it("wi_ux2_07 regressed links the broken must-never-break questions in the retest, and says how to revert", async () => {
    const { onOpenQuestions } = await render({ recs: recsOf([{ ...fix(1), fix_state: "regressed", verification: verdict("regressed", { must_never_break_breaks: ["q-050", "q-051"] }) }]) })
    expect(text("g1e-fix-status", cardOf(1))).toBe("✕ Worse · 2 must-never-break questions now fail")
    expect(text("g1e-fix-regressed", cardOf(1))).toMatch(/To revert, restore the comment it replaced\. See the 2 questions that broke$/)
    await click(q("g1e-fix-regressed-list", cardOf(1)))
    expect(onOpenQuestions).toHaveBeenCalledWith(runIdOf(9), { label: "Must-never-break questions that broke", questionIds: ["q-050", "q-051"] })
  })

  it("keeps a guard warning visible even alongside a positive recorded result", async () => {
    const { onOpenQuestions } = await render({ recs: recsOf([{ ...fix(1), fix_state: "verified",
      verification: verdict("verified", { must_never_break_breaks: ["q-3"] }) }]) })
    expect(text("g1e-fix-regressed")).toContain("must-never-break")
    expect(text("g1e-fix-regressed")).not.toContain("To revert")
    await click(q("g1e-fix-regressed-list"))
    expect(onOpenQuestions).toHaveBeenCalledWith(runIdOf(9), expect.objectContaining({ questionIds: ["q-3"] }))
  })
})

describe("wi_ux2_07 the states (AC-WI-UX2-07.7, ux-spec Screen 10's state table)", () => {
  it("wi_ux2_07 missing information: a field per slot, Copy off until filled, never a placeholder in the text", async () => {
    const writeText = vi.fn(async () => {})
    Object.assign(navigator, { clipboard: { writeText } })
    const slotted = { ...fix(1), proposed_content: "COMMENT ON TABLE finance.fct_refunds IS '<extended description>';" }
    await render({ recs: recsOf([slotted]) })
    const card = cardOf(1)
    expect(text("g1e-fix-blanks", card)).toMatch(/blank/)
    await review(card)
    expect(text("g1e-fix-needs-person", card)).toMatch(/^Needs a person: we don't know the extended description\. Fill it in, then copy\./)
    expect(text("g1e-fix-content", card)).toBe("COMMENT ON TABLE finance.fct_refunds IS '[extended description: needs a person]';")
    expect((q("g1e-fix-copy", card) as HTMLButtonElement | null)?.disabled ?? true).toBe(true)
    const input = q("g1e-fix-slot-input", card) as HTMLInputElement
    await act(async () => {
      Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!.call(input, "Refunds by order")
      input.dispatchEvent(new Event("input", { bubbles: true }))
    })
    expect(text("g1e-fix-content", card)).toBe("COMMENT ON TABLE finance.fct_refunds IS 'Refunds by order';")
    expect(text("g1e-fix-needs-person", card)).toMatch(/^Filled in\. Check the values, then copy\./)
  })

  it("wi_ux2_07 the evaluation principal of a history run fills the slot; the copied SQL has no placeholder", async () => {
    const writeText = vi.fn(async () => {})
    Object.assign(navigator, { clipboard: { writeText } })
    const grant = { ...fix(1), lever: "access" as const, fix_state: "proposed" as const, proposed_content: "GRANT SELECT ON TABLE finance.t TO `<evaluation-identity>`;" }
    // A history run (before asking groups) asked as the evaluation principal: its principal fills the old slot.
    const history = { ...RUN, eval_identity: "eval_sp" as const, eval_principal: principalOf(1) }
    await render({ recs: recsOf([grant]), run: history, runs: F.runs.map((r) => (r.run_id === RUN.run_id ? history : r)) })
    await review(cardOf(1))
    await click(q("g1e-fix-copy", cardOf(1)))
    expect(writeText).toHaveBeenCalledWith(`GRANT SELECT ON TABLE finance.t TO \`${principalOf(1)}\`;`)
  })

  it("wi_ux2_07 several assets: a block and a Copy per statement", async () => {
    const two = { ...fix(1), fix_state: "proposed" as const, proposed_content: "COMMENT ON TABLE a IS 'x';\nCOMMENT ON TABLE b IS 'y';" }
    await render({ recs: recsOf([two]) })
    await review(cardOf(1))
    expect(qa("g1e-fix-block", cardOf(1))).toHaveLength(2)
    expect(qa("g1e-fix-copy-block", cardOf(1)).map((b) => b.getAttribute("aria-label"))).toEqual(["Copy statement 1 of 2", "Copy statement 2 of 2"])
    expect(q("g1e-fix-copy", cardOf(1))).toBeNull()
  })

  it("wi_ux2_07 an owner nobody found is named on its own card, with what to do, never as a banner above the list (HW-2)", async () => {
    const orphan = { ...fix(2), owner_ref: "platform_admin:metastore", target_ref: "table:finance.fct_refunds" }
    await render({ recs: recsOf([orphan, fix(1)]) })
    // The owner group keeps its heading; the banner above the list is gone, so the note sits inside a card.
    expect(qa("g1e-fixes-no-owner").every((n) => n.closest("[data-testid='g1e-fix-card']") !== null)).toBe(true)
    const card = qa("g1e-fix-card").find((c) => c.getAttribute("data-recommendation-id") === orphan.recommendation_id)!
    expect(card.querySelector("[data-testid='g1e-fixes-no-owner']")?.textContent).toBe("No owner found. Ask a workspace admin to assign one.")
  })

  it("wi_ux2_10 an agent fix is titled by the agent's cited name, and Who owns this? never prints a space ID (AC-WI-UX2-10.1)", async () => {
    const seed = (n: number, space: string) => ({ ...fix(n), owner_ref: "platform_admin:metastore", action: "seed_benchmark", target_ref: `agent:${space}` })
    api.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: true, data: recsOf([seed(1, "01f19f413ccc"), seed(2, "01f19fbc2c1d")]) })
    await act(async () => root.render(
      <Fixes run={RUN} runs={F.runs} groups={groupSets(F.questionSets, F.runs)} agentNames={new Map([["01f19f413ccc", "Fleet Ops agent"]])} onOpenQuestions={vi.fn()} onRunsChanged={vi.fn()} onForbidden={vi.fn()} />,
    ))
    await settle()
    expect(qa("g1e-fix-title").map((t) => t.textContent)).toEqual([
      "1. Seed Auto-Optimize benchmarks for Fleet Ops agent",
      "2. Seed Auto-Optimize benchmarks for this agent",
    ])
    expect(qa("g1e-fixes-no-owner").map((n) => n.textContent)).toEqual([
      "No owner found. Ask a workspace admin to assign one.", "No owner found. Ask a workspace admin to assign one.",
    ])
    expect(host.textContent).not.toMatch(/01f19/)
  })

  it("wi_ux2_10 the recommendations name their agents, over names the screen passes, with no run detail read (api 1.29, AC-WI-UX2-10.4)", async () => {
    const seed = (n: number, space: string) => ({ ...fix(n), owner_ref: "platform_admin:metastore", action: "seed_benchmark", target_ref: `agent:${space}` })
    const recs = { ...recsOf([seed(1, "01f19f413ccc"), seed(2, "01f19fbc2c1d")]), agent_names: { "01f19fbc2c1d": "Revenue agent" } }
    api.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: true, data: recs })
    await act(async () => root.render(
      <Fixes run={RUN} runs={F.runs} groups={groupSets(F.questionSets, F.runs)} agentNames={new Map([["01f19f413ccc", "Fleet Ops agent"]])} onOpenQuestions={vi.fn()} onRunsChanged={vi.fn()} onForbidden={vi.fn()} />,
    ))
    await settle()
    expect(qa("g1e-fix-title").map((t) => t.textContent)).toEqual([
      "1. Seed Auto-Optimize benchmarks for this agent",
      "2. Seed Auto-Optimize benchmarks for Revenue agent",
    ])
  })

  it("wi_ux2_07 no suggestions doesn't explain away misses; opens all answers from this run", async () => {
    const { onOpenQuestions } = await render({ recs: recsOf([]) })
    expect(text("g1e-fixes-none")).toContain("No suggested changes were returned for this run")
    expect(host.textContent).not.toContain("Every miss")
    await click(q("g1e-fixes-look"))
    expect(onOpenQuestions).toHaveBeenCalledWith(RUN.run_id)
  })

  it("Task 1 characterization: a zero-proposal succeeded run with empty groups and no review payload renders only g1e-fixes-none without a differentiated review queue", async () => {
    const emptyRunRecs: RunRecommendations = {
      run_id: RUN.run_id,
      status: "succeeded",
      ready: true,
      groups: [],
    }
    const { onOpenQuestions } = await render({ recs: emptyRunRecs })
    expect(q("g1e-fixes-none")).not.toBeNull()
    expect(text("g1e-fixes-none")).toContain("No suggested changes were returned for this run")
    expect(qa("g1e-fix-card")).toHaveLength(0)
    expect(q("g1e-review-queue")).toBeNull()
    expect(qa("g1e-review-item")).toHaveLength(0)
    expect(host.textContent).not.toMatch(/questions need review|Improve benchmark|Investigate/i)
    await click(q("g1e-fixes-look"))
    expect(onOpenQuestions).toHaveBeenCalledExactlyOnceWith(RUN.run_id)
  })

  it("reviewing the proposal is first, names its limits and doesn't mark, download or plan anything", async () => {
    await render({ recs: recsOf([{ ...fix(2), confidence: "Possible" }]) })
    const change = q("g1e-fix-change")!
    expect(change.querySelector("summary")?.textContent).toBe("Review proposed change")
    expect(change.compareDocumentPosition(q("g1e-fix-mark-applied")!) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
    expect(q("g1e-fix-content")).toBeNull()
    expect(host.textContent).toContain("a lead to investigate")
    expect(host.textContent).toContain("This records a change you already made. It doesn't make the change.")
    await review(cardOf(2))
    expect(q("g1e-fix-content")).not.toBeNull()
    expect(host.textContent).not.toMatch(/only an AI|ready to (run|paste|apply)|Fixes \d+ questions/)
    expect(api.markGenieOneEvalRecommendationApplied).not.toHaveBeenCalled()
    expect(api.downloadGenieOneEvalRecommendationArtifact).not.toHaveBeenCalled()
    expect(api.planGenieOneEvalRetest).not.toHaveBeenCalled()
  })

  it("an author reviews benchmark-only corrections without a claim of no fixes", async () => {
    await render({ recs: recsOf([{ ...fix(2), lever: "benchmark_fix" }]) })
    expect(host.textContent).toContain("Review the benchmark corrections below")
    expect(host.textContent).not.toMatch(/No fixes proposed|Every miss|Mark applied/)
  })

  it("P1 8 near-duplicate recommendations for one agent and one cause are one card, asked their union of questions", async () => {
    const dup = (n: number, ids: string[]) => ({ ...fix(4), recommendation_id: recommendationIdOf(20 + n), expected_effect: { question_ids: ids } })
    await render({ recs: recsOf([dup(1, ["q1", "q2"]), dup(2, ["q2", "q3"]), dup(3, ["q4"])]) })
    expect(qa("g1e-fix-card")).toHaveLength(1)
    expect(qa("g1e-fixes-section")).toHaveLength(1)
    expect(qa("g1e-fix-card")[0].textContent).toContain("View 4 questions")
  })

  it("wi_ux2_07 benchmark fixes sit apart, uncounted, and can't be marked applied", async () => {
    const bench = { ...fix(2), recommendation_id: recommendationIdOf(8), lever: "benchmark_fix" as const, category: "benchmark_fix", proposed_content: "# Reference query to review\n\nCheck the key." }
    await render({ recs: recsOf([fix(1), bench]) })
    expect(text("g1e-fixes-pipeline")).toMatch(/^Proposed 1→/)
    expect(qa("g1e-fix-card")).toHaveLength(1)
    expect(qa("g1e-fixes-benchmark-item")).toHaveLength(1)
    expect(q("g1e-fix-mark-applied", q("g1e-fixes-benchmark")!)).toBeNull()
  })

  it("wi_ux2_07 grading not finished, not built and failed each say so, the failure with Try again", async () => {
    await render({ recs: recsOf([], { ready: false }) })
    expect(text("g1e-fixes-pending")).toBe("Fixes appear when grading finishes.")
    api.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: false, detail: "" })
    await act(async () => root.render(<Fixes run={F.runs[2]} runs={F.runs} groups={[]} onOpenQuestions={vi.fn()} onRunsChanged={vi.fn()} onForbidden={vi.fn()} />))
    await settle()
    expect(text("g1e-fixes-not-built")).toBe("Fixes aren't in this version yet.")
    api.listGenieOneEvalRunRecommendations.mockRejectedValue(new ApiError("boom", 500))
    await act(async () => root.render(<Fixes run={F.runs[3]} runs={F.runs} groups={[]} onOpenQuestions={vi.fn()} onRunsChanged={vi.fn()} onForbidden={vi.fn()} />))
    await settle()
    expect(text("g1e-fixes-error")).toBe("Couldn't load the fixes. boomTry again")
  })

  it("lane M7 a failed read is in plain words and never shows a URL or an API path", async () => {
    for (const error of [new ApiError("Not found: /api/genie-one-eval/runs/r-1/recommendations", 404),
      new TypeError("Failed to fetch https://workspace.example.com/api/genie-one-eval/runs/r-1/recommendations")]) {
      api.listGenieOneEvalRunRecommendations.mockRejectedValue(error)
      await act(async () => root.render(<Fixes run={F.runs[3]} runs={F.runs} groups={[]} onOpenQuestions={vi.fn()} onRunsChanged={vi.fn()} onForbidden={vi.fn()} />))
      await settle()
      expect(text("g1e-fixes-error")).not.toMatch(/https?:\/\/|\/api\//)
      await act(async () => root.render(<></>))
    }
  })
})

describe("wi_ux2_07 Export list (AC-WI-UX2-07.8)", () => {
  it("wi_ux2_07 Markdown and CSV download grouped by owner; PDF prints the list", async () => {
    const print = vi.spyOn(window, "print").mockImplementation(() => {})
    await render()
    await click(q("g1e-fixes-export"))
    expect(q("g1e-fixes-export-menu")?.getAttribute("role")).toBe("menu")
    await click(q("g1e-fixes-export-md"))
    expect(saved.saveTextFile).toHaveBeenLastCalledWith(expect.stringMatching(/^# Fixes from the run of 6 Nov, 14:02\n\n## Dana Lee · Source owner/), "text/markdown", "fixes.md")
    await click(q("g1e-fixes-export"))
    await click(q("g1e-fixes-export-csv"))
    expect(saved.saveTextFile).toHaveBeenLastCalledWith(expect.stringMatching(/^Owner,Fix,Status/), "text/csv", "fixes.csv")
    await click(q("g1e-fixes-export"))
    await click(q("g1e-fixes-export-pdf"))
    expect(print).toHaveBeenCalledOnce()
    expect(q("g1e-fixes")?.hasAttribute("data-print-root")).toBe(true)
  })

  it("Q27f the menu works by keyboard: it opens on its first item, arrows move, Escape closes and returns to Export", async () => {
    await render()
    const key = async (k: string, shiftKey = false) => act(async () => {
      document.activeElement!.dispatchEvent(new KeyboardEvent("keydown", { key: k, shiftKey, bubbles: true }))
    })
    await click(q("g1e-fixes-export"))
    expect(document.activeElement).toBe(q("g1e-fixes-export-md"))
    await key("ArrowDown")
    expect(document.activeElement).toBe(q("g1e-fixes-export-pdf"))
    await key("ArrowUp")
    await key("ArrowUp")
    expect(document.activeElement).toBe(q("g1e-fixes-export-csv"))
    await key("Escape")
    expect(q("g1e-fixes-export-menu")).toBeNull()
    expect(document.activeElement).toBe(q("g1e-fixes-export"))
    expect(q("g1e-fixes-export")?.getAttribute("aria-expanded")).toBe("false")
  })

  it("Q27f each menu item is a menuitem, and Tab leaves the menu closed", async () => {
    await render()
    await click(q("g1e-fixes-export"))
    expect([...q("g1e-fixes-export-menu")!.querySelectorAll("[role=menuitem]")].map((b) => b.textContent)).toEqual(["Markdown", "PDF (print)", "CSV"])
    await act(async () => { document.activeElement!.dispatchEvent(new KeyboardEvent("keydown", { key: "Tab", bubbles: true })) })
    expect(q("g1e-fixes-export-menu")).toBeNull()
  })
})

describe("wi_m3_22 a withheld fix is an explained state, not fix content (AC-WI-M3-22.5, lane M17, Q21)", () => {
  // api 1.123: the list withholds a fix whose questions are redacted for the caller, as its download is.
  const withheld = (rec: Recommendation): Recommendation => ({
    ...rec, proposed_content: WITHHELD_PLACEHOLDER, target_ref: WITHHELD_PLACEHOLDER, evidence: {}, open_asset_url: null,
  })

  it("does not offer ground truth guidance or a download for withheld questions", async () => {
    await render({ recs: recsOf([withheld(fix(4))]) })
    expect(text("g1e-fix-withheld", cardOf(4))).toBe(FIX_WITHHELD_TEXT)
    expect(q("g1e-fix-ground-truth-note", cardOf(4))).toBeNull()
    expect(q("g1e-fix-download", cardOf(4))).toBeNull()
  })

  it("wi_m3_22 the card says why, in the withheld report's words, and offers no Copy, Download, Mark applied or link", async () => {
    await render({ recs: recsOf([withheld(fix(2)), fix(1)]) })
    const card = cardOf(2)
    expect(text("g1e-fix-withheld", card)).toBe(FIX_WITHHELD_TEXT)
    for (const id of ["g1e-fix-content", "g1e-fix-copy", "g1e-fix-download", "g1e-fix-mark-applied", "g1e-fix-open-asset", "g1e-fix-retest", "g1e-fix-needs-person"]) {
      expect(q(id, card), id).toBeNull()
    }
    expect(card.textContent).not.toContain(WITHHELD_PLACEHOLDER)
    expect(q("g1e-fix-withheld", cardOf(1))).toBeNull()
  })

  it("wi_m3_22 the fix and the report share their words for what can't be read", () => {
    const shared = (a: string, b: string) => a.split(" ").filter((w) => b.split(" ").includes(w)).join(" ")
    expect(shared(FIX_WITHHELD_TEXT, REPORT_WITHHELD_TEXT)).toContain("isn't shown to you")
    expect(shared(FIX_WITHHELD_TEXT, REPORT_WITHHELD_TEXT)).toContain("an asset you can't read")
  })

  it("wi_m3_22 a withheld benchmark fix shows the same explained state, not the placeholder as text", async () => {
    const bench = { ...withheld(fix(1)), lever: "benchmark_fix" }
    await render({ recs: recsOf([bench, fix(2)]) })
    const item = q("g1e-fixes-benchmark-item")!
    expect(text("g1e-fix-withheld", item)).toBe(FIX_WITHHELD_TEXT)
    expect(item.textContent).not.toContain(WITHHELD_PLACEHOLDER)
  })
})

describe("Task 4: truthful Fixes states, ReviewQueue, and scope review lazy-loading", () => {
  it("shows 'No problems found in the checks performed.' ONLY when clean_confirmed is true", async () => {
    await render({
      recs: {
        ...recsOf([]),
        review: { state: "complete", clean_confirmed: true, question_count: 0, incomplete_count: 0, items: [] },
      },
    })
    expect(text("g1e-fixes-clean")).toContain("No problems found in the checks performed.")
    expect(q("g1e-review-partial")).toBeNull()
    expect(q("g1e-review-queue")).toBeNull()
  })

  it("shows neutral scope-limited copy when holdout_present precludes clean_confirmed", async () => {
    await render({
      recs: {
        ...recsOf([]),
        review: { state: "complete", clean_confirmed: false, holdout_present: true, question_count: 0, incomplete_count: 0, items: [] },
      },
    })
    expect(q("g1e-fixes-clean")).toBeNull()
    expect(text("g1e-fixes-holdout-clean")).toContain("No problems found in the visible checks.")
    expect(text("g1e-fixes-holdout-clean")).toContain("Held-out questions are evaluated separately")
    expect(q("g1e-review-partial")).toBeNull()
  })

  it("renders Review-only state for Flight Q1 + Q2 without incomplete banner and opens exact question", async () => {
    const { onOpenQuestions } = await render({
      recs: {
        ...recsOf([]),
        review: {
          state: "complete",
          clean_confirmed: false,
          question_count: 2,
          incomplete_count: 0,
          items: [
            {
              question_id: "flight-year-1",
              primary: "investigate",
              reasons: [
                { direction: "investigate", code: "check_definition", check_id: "correctness", asker_ref: "base", repeat: 1 },
                { direction: "investigate", code: "compare_sources", check_id: "citation_match", asker_ref: "base", repeat: 1, answer_passed: false },
              ],
            },
            {
              question_id: "flight-year-2",
              primary: "improve_benchmark",
              reasons: [
                { direction: "improve_benchmark", code: "add_expectation", asker_ref: "base" },
                { direction: "investigate", code: "verify_claims", check_id: "groundedness", asker_ref: "base", repeat: 1 },
              ],
            },
          ],
        },
      },
    })
    expect(text("g1e-fixes-summary")).toBe("0 suggested fixes · 2 questions need review")
    expect(q("g1e-review-partial")).toBeNull()
    expect(q("g1e-fixes-clean")).toBeNull()
    expect(qa("g1e-review-item")).toHaveLength(2)
    expect(text("g1e-review-queue")).toContain("Investigate")
    expect(text("g1e-review-queue")).toContain("Improve benchmark")
    expect(text("g1e-review-queue")).not.toContain("Different source used")
    await click(qa("g1e-review-open")[0])
    expect(onOpenQuestions).toHaveBeenCalledWith(RUN.run_id, expect.objectContaining({
      questionIds: ["flight-year-1"],
      openQuestion: true,
      repeat: 1,
    }))
  })

  it("differentiates compare_sources with passed answer as 'Answer passed · Expected source not cited'", async () => {
    await render({
      recs: {
        ...recsOf([]),
        review: {
          state: "complete",
          clean_confirmed: false,
          question_count: 1,
          incomplete_count: 0,
          items: [
            {
              question_id: "q-passed-missing-source",
              primary: "investigate",
              reasons: [{ direction: "investigate", code: "compare_sources", check_id: "citation_match", answer_passed: true }],
            },
          ],
        },
      },
    })
    expect(text("g1e-review-queue")).toContain("Answer passed · Expected source not cited")
    expect(text("g1e-review-queue")).not.toContain("Different source used")
  })

  it("renders Mixed state separating Suggested fixes from Also worth checking and never includes review items in pipeline or exports", async () => {
    await render({
      recs: {
        ...recsOf([fix(1)]),
        review: {
          state: "complete",
          clean_confirmed: false,
          question_count: 2,
          incomplete_count: 0,
          items: [
            { question_id: "q-rev-1", primary: "investigate", reasons: [{ direction: "investigate", code: "verify_claims", check_id: "groundedness" }] },
            { question_id: "q-rev-2", primary: "improve_benchmark", reasons: [{ direction: "improve_benchmark", code: "add_expectation" }] },
          ],
        },
      },
    })
    expect(text("g1e-fixes-summary")).toBe("1 suggested fix · 2 questions need review")
    expect(text("g1e-fixes-pipeline")).toMatch(/^Proposed 1→/)
    expect(qa("g1e-fix-card")).toHaveLength(1)
    expect(q("g1e-fixes-also-worth-checking")).not.toBeNull()
    expect(text("g1e-fixes-also-worth-checking")).toContain("Also worth checking")
    expect(qa("g1e-review-item")).toHaveLength(2)
    await click(q("g1e-fixes-export"))
    await click(q("g1e-fixes-export-csv"))
    const csvCall = saved.saveTextFile.mock.calls.at(-1)?.[0] as string
    expect(csvCall).not.toContain("q-rev-1")
    expect(csvCall).not.toContain("q-rev-2")
  })

  it("shows first 5 review items with 'Show all N' when count is known and handles partial withheld vs retryable incomplete", async () => {
    const heldOutId = "0123456789abcdef0123456789abcdef"
    const items = Array.from({ length: 7 }, (_, i) => ({
      question_id: i === 5 ? heldOutId : `q-item-${i + 1}`,
      question_label: i === 0 ? "Which route is busiest?" : undefined,
      primary: "investigate" as const,
      reasons: [{ direction: "investigate" as const, code: "check_answer_difference" as const }],
    }))
    const { onOpenQuestions } = await render({
      recs: {
        ...recsOf([]),
        review: { state: "partial", clean_confirmed: false, question_count: 7, incomplete_count: 1, items },
      },
    })
    expect(text("g1e-review-partial")).toContain("1 question had an incomplete or errored attempt")
    expect(qa("g1e-review-item")).toHaveLength(5)
    expect(text("g1e-review-toggle-all")).toBe("Show all 7")
    await click(q("g1e-review-toggle-all"))
    expect(qa("g1e-review-item")).toHaveLength(7)
    expect(text("g1e-review-queue")).not.toContain(heldOutId)
    expect(text("g1e-review-question-id")).toBe("Which route is busiest?")
    const sixth = qa("g1e-review-item")[5]
    expect(text("g1e-review-question-id", sixth)).toBe("Review question 6")
    await click(q("g1e-review-open", sixth))
    expect(onOpenQuestions).toHaveBeenCalledWith(RUN.run_id, expect.objectContaining({ questionIds: [heldOutId] }))

    // Withheld partial: unknown counts never say "Show all N" or reveal hidden totals
    await click(q("g1e-review-toggle-all"))
    await render({
      recs: {
        ...recsOf([]),
        review: { state: "partial", clean_confirmed: false, question_count: null, incomplete_count: null, items },
      },
    })
    expect(text("g1e-review-partial")).toContain("under your current access")
    expect(text("g1e-review-toggle-all")).toBe("Show 2 more")
  })

  it("renders generic label with no inferred link for unknown review code and opens failing turn for conversations", async () => {
    const { onOpenQuestions } = await render({
      recs: {
        ...recsOf([]),
        review: {
          state: "complete",
          clean_confirmed: false,
          question_count: 2,
          incomplete_count: 0,
          items: [
            {
              question_id: "q-unknown",
              primary: "investigate",
              reasons: [{ direction: "investigate", code: "future_unknown_code" as unknown as "review_failed_check" }],
            },
            {
              question_id: "q-conv",
              primary: "investigate",
              reasons: [{ direction: "investigate", code: "check_answer_difference", turn: 2 }],
            },
          ],
        },
      },
    })
    const rows = qa("g1e-review-item")
    expect(rows[0].textContent).toContain("Review check evidence")
    expect(q("g1e-review-open", rows[0])).toBeNull()
    expect(q("g1e-review-open", rows[1])?.textContent).toBe("Review turn 2")
    await click(q("g1e-review-open", rows[1]))
    expect(onOpenQuestions).toHaveBeenCalledWith(RUN.run_id, expect.objectContaining({
      questionIds: ["q-conv"],
      openQuestion: true,
      turn: 2,
    }))
  })

  it("in scope mode, never fetches include_review across N runs and lazy-loads only the explicitly selected run", async () => {
    const scopeRuns = Array.from({ length: 10 }, (_, i) => ({
      ...RUN,
      run_id: runIdOf(40 + i),
      started_at: `2026-11-${String(10 + i).padStart(2, "0")}T10:00:00Z`,
    }))
    api.listGenieOneEvalRunRecommendations.mockImplementation(async (run_id: string, _ver?: string, opts?: { includeReview?: boolean }) => ({
      built: true,
      data: {
        ...recsOf([], { run_id }),
        ...(opts?.includeReview ? {
          review: {
            state: "complete" as const,
            clean_confirmed: false,
            question_count: 1,
            incomplete_count: 0,
            items: [{ question_id: "q-scope-rev", primary: "improve_benchmark" as const, reasons: [{ direction: "improve_benchmark" as const, code: "add_expectation" as const }] }],
          },
        } : {}),
      },
    }))
    await act(async () => root.render(
      <Fixes run={scopeRuns[0]} scopeRuns={scopeRuns} runs={scopeRuns} groups={[]}
        onOpenQuestions={vi.fn()} onRunsChanged={vi.fn()} onForbidden={vi.fn()} />,
    ))
    await settle()
    // Zero includeReview calls on initial N-run scope load!
    expect(api.listGenieOneEvalRunRecommendations.mock.calls.every((c) => c[2] == null)).toBe(true)
    expect(q("g1e-scope-review-select")).not.toBeNull()
    expect(q("g1e-review-queue")).toBeNull()

    api.listGenieOneEvalRunRecommendations.mockClear()
    const select = q("g1e-scope-review-select") as HTMLSelectElement
    await act(async () => {
      const setter = Object.getOwnPropertyDescriptor(HTMLSelectElement.prototype, "value")!.set!
      setter.call(select, scopeRuns[3].run_id)
      select.dispatchEvent(new Event("change", { bubbles: true }))
    })
    await settle()
    expect(api.listGenieOneEvalRunRecommendations).toHaveBeenCalledExactlyOnceWith(scopeRuns[3].run_id, undefined, { includeReview: true })
    expect(q("g1e-review-queue")).not.toBeNull()
    expect(q("g1e-review-item")?.dataset.questionId).toBe("q-scope-rev")
    expect(text("g1e-review-queue")).not.toContain("q-scope-rev")
    expect(text("g1e-review-question-id")).toBe("Review question 1")
  })
})
