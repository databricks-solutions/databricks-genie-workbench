// @vitest-environment jsdom
/**
 * The prototype's invariants over an screen, asserted on
 * that screen as rendered from the fixture. Invariants over screens still to
 * land (Questions, the question panel, Fixes, the screens) stay on the
 * fixture's data in consistency.test.tsx.
 */
import { act, type ReactNode } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { GenieOneEvalAccess } from "@/hooks/useGenieOneEvalAccess"
import { GLOSSARY } from "@/lib/genie-one-eval-glossary"
import { groupSets } from "@/lib/genie-one-eval-v2"
import type { QuestionFilter } from "../QuestionTable"
import { auditTerms } from "./consistency"
import { FIXTURE_V2 as F } from "./fixtures-v2"

const api = vi.hoisted(() => ({
  listGenieOneEvalQuestionSets: vi.fn(),
  listGenieOneEvalRuns: vi.fn(),
  getGenieOneEvalRun: vi.fn(),
  getGenieOneEvalRunProgress: vi.fn(),
  getGenieOneEvalRunScorecard: vi.fn(),
  listGenieOneEvalRunRecommendations: vi.fn(),
  getGenieOneEvalRunChanges: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { Home } from "./home/Home"
import { RunSummary } from "./run/RunSummary"
import { RunsTab } from "./set/RunsTab"
import { SetPage } from "./set/SetPage"
import { Shell } from "./shell/Shell"

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  api.listGenieOneEvalQuestionSets.mockResolvedValue(sets)
  api.listGenieOneEvalRuns.mockResolvedValue(F.runs)
  api.getGenieOneEvalRun.mockImplementation(async (id: string) => F.detailOf(id))
  api.getGenieOneEvalRunProgress.mockReturnValue(new Promise(() => {}))
  api.getGenieOneEvalRunScorecard.mockImplementation(async (id: string) => ({ built: true, data: F.scorecardOf(id) }))
  api.listGenieOneEvalRunRecommendations.mockImplementation(async (id: string) => ({ built: true, data: F.recommendationsOf(id) }))
  api.getGenieOneEvalRunChanges.mockResolvedValue(F.changes)
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

const ACCESS: GenieOneEvalAccess = { state: "ready", config: F.config, error: null, checking: false, recheck: vi.fn(async () => {}) }
const noop = () => {}
const sets = F.questionSets.map((s) => s.ref === F.raw.setRef ? { ...s, version: F.current.question_set_version } : s)
const openQuestions = vi.fn<(runId: string, filter?: QuestionFilter) => void>()

async function render(node: ReactNode, route: string, evalIdentity?: string) {
  await act(async () => root.render(<Shell crumbs={[{ label: "Genie One Eval" }]} routeKey={route} evalIdentity={evalIdentity}>{node}</Shell>))
  for (let i = 0; i < 4; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) })
}
const home = () => render(<Home access={ACCESS} onOpenSet={noop} onRunSet={noop} onOpenRun={noop} onOpenSetup={noop} onForbidden={noop} />, "#/home")
const summary = () => render(
  <RunSummary detail={F.detailOf(F.current.run_id)} onForbidden={noop} onOpenQuestions={(filter) => openQuestions(F.current.run_id, filter)}
    onOpenTab={noop} onOpenRun={noop} grants={[]} onOpenGrant={noop} />,
  "#/run/summary", "eval_sp",
)
const overview = () => render(
  <SetPage access={ACCESS} data={{ loading: false, error: null, setsLoading: false, setsError: null, runsLoading: false, runsError: null,
    sets, runs: F.runs, groups: groupSets(sets, F.runs), reload: noop, reloadRuns: noop, refresh: noop }}
    setRef={F.raw.setRef} tab="overview" onTabChange={noop} onOpenRun={(id, open) => openQuestions(id, open?.filter)}
    onForbidden={noop} onOpenSetup={noop} />,
  "#/scope/overview",
)
const runs = () => render(<RunsTab group={groupSets(F.questionSets, F.runs)[0]} onOpenRun={noop} onForbidden={noop} onBaselineSet={noop} />, "#/scope/runs")
const q = (testId: string) => host.querySelector(`[data-testid="${testId}"]`)
const qa = (testId: string) => [...host.querySelectorAll(`[data-testid="${testId}"]`)]
const text = (testId: string) => q(testId)?.textContent ?? null

describe("wi_ux2_02 the prototype's invariants on the rendered M2 screens (AC-WI-UX2-02.2)", () => {
  it("wi_ux2_02 homeCard on the rendered Home: the set's card is the headline, its arrow and its not-evaluable count", async () => {
    await home()
    const [fin] = F.raw.scopes
    const card = q("g1e-home-card")!
    expect(qa("g1e-home-card")).toHaveLength(F.questionSets.length)
    expect(card.querySelector("[data-testid='g1e-home-card-pct']")?.textContent).toBe(`${fin.acc}%`)
    expect(card.querySelector("[data-testid='g1e-home-card-count']")?.textContent).toBe(`${fin.right} of ${fin.denom} right`)
    expect(card.querySelector("[data-testid='g1e-home-card-not-evaluable']")?.textContent).toMatch(new RegExp(`^${fin.notEval} not evaluable`))
    expect(card.querySelector("[data-testid='g1e-home-card-arrow']")?.textContent).toBe(`▼ ${-fin.delta!} pts`)
  })

  it("wi_ux2_02 chartOrder on the rendered Home: the sparkline reads the trend, oldest first", async () => {
    await home()
    expect(q("g1e-sparkline")?.getAttribute("aria-label"))
      .toBe(`Answer accuracy over the last ${F.trend.length} comparable runs: ${F.trend.map((t) => `${t.value}%`).join(", ")}`)
  })

  for (const [screen, show] of [["the run's Summary", summary], ["the set's Overview", overview]] as const) {
    it(`wi_ux2_02 headline26of37 and notEvaluable4 on ${screen}`, async () => {
      await show()
      expect(text("g1e-headline-pct")).toBe(`${F.counts.headline}%`)
      expect(text("g1e-headline-count")).toBe(`${F.counts.gtRight} of ${F.counts.gtEval} right`)
      expect(text("g1e-headline-arrow")).toBe(`▼ ${-F.counts.delta} pts`)
      expect(text("g1e-headline-not-evaluable")).toBe(`${F.counts.notEval} not checked · Why`)
      await act(async () => (q("g1e-headline-why") as HTMLButtonElement).click())
      expect(text("g1e-headline-reasons")).toContain(`${F.counts.notEval} questions:`)
      expect(text("g1e-headline-reasons")).toContain("can't read the reference data")
    })

    it(`wi_ux2_02 whatChanged5plus7plus25 on ${screen}`, async () => {
      await show()
      expect(text("g1e-changes-regressed")).toContain(`${F.counts.regressed} regressed`)
      expect(text("g1e-changes-improved")).toContain(`${F.counts.improved} improved`)
      expect(text("g1e-changes-unchanged")).toBe(`– ${F.counts.unchanged} unchanged`)
    })

    it(`wi_ux2_02 repeats41of46 on ${screen}`, async () => {
      await show()
      const checks = q("g1e-answers")!.closest("details")!
      expect(checks.querySelector("summary")?.textContent).toContain("Other checks")
      await act(async () => checks.querySelector("summary")!.click())
      expect(checks.open).toBe(true)
      expect(q("g1e-answers-consistent")?.querySelector("dd")?.textContent).toBe(F.text.repeats)
    })

    it(`wi_ux2_02 wrong13is11plus2 on ${screen}: suggestions link 11 of 13 misses, without claiming the other two have no cause`, async () => {
      await show()
      expect(text("g1e-causes")).toContain("Suggested changes for this run")
      expect(text("g1e-causes")).toContain("Suggestions can apply to correct answers too.")
      const rows = qa("g1e-causes-row")
      expect(rows).toHaveLength(3)
      const linked = new Set<string>()
      for (const row of rows) {
        const rec = F.recommendations.find((r) => r.run_id === F.current.run_id && r.category === row.getAttribute("data-category"))!
        const ids = rec.expected_effect.question_ids as string[]
        expect(row.querySelector("[data-testid='g1e-causes-count']")?.textContent).toBe(`${ids.length} questions`)
        await act(async () => (row as HTMLButtonElement).click())
        expect(openQuestions).toHaveBeenLastCalledWith(F.current.run_id, expect.objectContaining({ questionIds: ids }))
        ids.forEach((id) => linked.add(id))
      }
      const m3 = F.causes.find((c) => c.step === "Understanding the question")!
      const wrong = F.facts.filter((f) => f.outcome === "wrong")
      expect(wrong).toHaveLength(13)
      expect(linked.size).toBe(11)
      expect(wrong.filter((f) => !linked.has(f.question_id)).map((f) => f.why)).toEqual([m3.cause, m3.cause])
      expect(text("g1e-causes")).not.toContain(m3.cause)
      expect(linked.size + m3.n).toBe(F.counts.wrong)
      expect(text("g1e-causes-unplaced")).toBeNull()
      expect(host.textContent).not.toContain("have no cause listed")
    })
  }

  it("wi_ux2_02 asks120: NIGHT-1 took the asks line off the run's Summary (the This run card is gone)", async () => {
    await summary()
    expect(text("g1e-this-run-asks")).toBeNull()
  })

  it("wi_ux2_02 runsRowsRound on the rendered Runs: each scored row's accuracy rounds as the fixture's", async () => {
    await runs()
    const shown = new Map(qa("g1e-runs-row").map((r) => [r.getAttribute("data-run-id"), r.querySelector("[data-testid='g1e-runs-accuracy']")?.textContent ?? null]))
    expect(qa("g1e-runs-row").map((r) => r.getAttribute("data-run-id"))).toEqual(F.runsRows.map((r) => r.run_id))
    for (const row of F.runsRows.filter((r) => r.accuracy != null)) expect(shown.get(row.run_id), row.when).toBe(row.accuracy)
  })

  it("wi_ux2_02 runsArrowsVsBaseline on the rendered Runs: each v3 arrow is the shown percentages' difference", async () => {
    await runs()
    const v3 = F.runsRows.filter((r) => r.version === "v3" && r.pct != null)
    const vs = v3.map((r) => host.querySelector(`[data-testid="g1e-runs-row"][data-run-id="${r.run_id}"] [data-testid="g1e-runs-vs"]`)?.textContent)
    expect(vs).toEqual(v3.map((r) => r.vs))
  })

  it("wi_ux2_02 chartIsTableRows and chartOrder on the rendered Runs: the chart plots the fixture's points, baseline where it falls", async () => {
    await runs()
    const marks = [...host.querySelectorAll("[data-testid='g1e-trend-point'],[data-testid='g1e-trend-baseline']")]
      .map((m) => m.getAttribute("data-testid") === "g1e-trend-baseline" ? "★" : "•")
    expect(marks).toEqual(F.trend.map((t) => t.baseline ? "★" : "•"))
    expect(host.querySelector("#g1e-trend-caption")?.textContent).toMatch(new RegExp(`^Answer accuracy over ${F.trend.length} comparable runs`))
  })

  for (const [route, show] of [["#/home", home], ["#/run/summary", summary], ["#/scope/overview", overview], ["#/scope/runs", runs]] as const) {
    it(`wi_ux2_02 infoIconsMax20PerRoute and infoIconFirstUseOnly on the rendered ${route}`, async () => {
      await show()
      const audit = auditTerms(route, host, GLOSSARY)
      expect(audit.icons).toBeLessThanOrEqual(20)
      expect(audit.problems).toEqual([])
    })
  }
})
