// @vitest-environment jsdom
/**
 * Section 9 (P1) regression tests:
 * - Independent, disabled-by-default Advisor gating:
 *   When `advisorEnabled` is omitted/false, ZERO dead Advisor buttons render on
 *   BenchmarkPage (generated, authored, imported) or RunScreen (Summary, Fixes, QuestionWorkspace),
 *   and ZERO Advisor inference/cancel calls fire on load, open, restore, or navigation.
 * - Generated benchmarks (`ScopeResults` -> `BenchmarkPage`) report the exact displayed
 *   current-version run (NEVER an inferred latest run from another version), bind `RunAssistant`
 *   to that exact run on Overview, and hide the single-run trigger on multi-run scope `fixes`.
 * - Write-in-Chat drafts stay completely untouched.
 */
import { act, useEffect } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { GenieOneEvalAccess } from "@/hooks/useGenieOneEvalAccess"
import type { ReviewChatStreamHandlers } from "@/lib/api"
import type { EvalQuestionsRoute } from "@/lib/navigation"
import type { Benchmark, ReviewChatTurnRequest, RunSummary } from "@/types"
import { CONFIG_EXAMPLE, QUESTION_DETAIL_EXAMPLE, RUN_DETAIL_EXAMPLE, runSummary } from "../../fixtures"
import { FIXTURE_V2, runIdOf } from "../fixtures-v2"

const apiMock = vi.hoisted(() => ({
  getCurrentUser: vi.fn(async () => null),
  listBenchmarks: vi.fn(),
  listBenchmarkVersions: vi.fn(),
  listBenchmarkVersionItems: vi.fn(),
  getGenieOneEvalRunScorecardByLevel: vi.fn(),
  getGenieOneEvalRun: vi.fn(),
  getGenieOneEvalRunQuestion: vi.fn(),
  listGenieOneEvalRunVerdicts: vi.fn(),
  getGenieOneEvalRunScorecard: vi.fn(),
  listGenieOneEvalRunRecommendations: vi.fn(),
  streamGenieOneEvalReviewTurn: vi.fn(),
  getGenieOneEvalReviewSession: vi.fn(),
  cancelGenieOneEvalReviewTurn: vi.fn(),
}))

const mockState = vi.hoisted(() => ({
  runs: [] as RunSummary[],
  scopeShownRun: null as RunSummary | null,
}))

vi.mock("@/lib/api", async (importOriginal) => ({
  ...(await importOriginal<typeof import("@/lib/api")>()),
  ...apiMock,
}))

vi.mock("../scope-page/ScopeResults", async () => {
  const { RunResults } = await import("../results/RunResults")
  const noop = () => {}
  return {
    ScopeResults: ({ onShownRun, tab }: { onShownRun?: (run: RunSummary | null) => void; tab: string }) => {
      useEffect(() => {
        onShownRun?.(tab === "overview" ? mockState.scopeShownRun : null)
      }, [onShownRun, tab])
      return tab === "overview" && mockState.scopeShownRun
        ? <RunResults run={mockState.scopeShownRun} baseline={null} onForbidden={noop} onOpenAnswers={noop}
            onOpenQuestions={noop} onOpenFixes={noop} />
        : <div data-testid="stub-scope-results" data-tab={tab} />
    },
  }
})
vi.mock("../home/useSets", async (importOriginal) => ({
  ...(await importOriginal<typeof import("../home/useSets")>()),
  useSets: () => ({
    loading: false,
    error: null,
    groups: [
      {
        key: "imported",
        name: "finance_target",
        current: {
          ref: "/Volumes/main/demo/question_sets/finance_target.yaml",
          name: "finance_target",
          scope: null,
          kind: "target",
          question_count: 2,
          version: null,
          error: null,
          source: "volume",
        },
        versions: [{ ref: IMPORTED.question_set_ref, name: IMPORTED.name, version: RUN_IMPORTED.question_set_version,
          scope: null, kind: "target", question_count: 2, error: null, source: "volume" }],
        runs: mockState.runs.filter(r => r.question_set_ref === IMPORTED.question_set_ref),
      },
    ],
    sets: [],
    runs: mockState.runs,
    reload: vi.fn(),
    refresh: vi.fn(),
  }),
}))

import { BenchmarkPage } from "./BenchmarkPage"
import { RunScreen } from "../run/RunScreen"

const GENERATED: Benchmark = {
  benchmark_id: "finance_revenue",
  name: "Finance revenue",
  owner: "owner@example.com",
  source: "generated",
  origin: "generated",
  question_set_ref: "main.demo.benchmark_finance_revenue__b3",
  kind: null,
  scope_id: "finance-revenue",
  latest_version: 3,
  created_at: "2026-11-05T09:52:00Z",
}

const AUTHORED: Benchmark = {
  benchmark_id: "finance_checks",
  name: "Finance checks",
  owner: "member@example.com",
  source: "authored",
  origin: "chat",
  question_set_ref: "main.demo.benchmark_finance_checks__b2",
  kind: null,
  scope_id: null,
  latest_version: 2,
  created_at: "2026-12-04T10:00:00Z",
}

const IMPORTED: Benchmark = {
  benchmark_id: "set_0123456789ab",
  name: "finance_target",
  owner: "",
  source: "imported",
  origin: "imported",
  question_set_ref: "/Volumes/main/demo/question_sets/finance_target.yaml",
  kind: "target",
  scope_id: null,
  latest_version: 1,
  created_at: "1970-01-01T00:00:00Z",
}

const RUN_GEN_V3 = runSummary({
  run_id: "33333333-3333-4333-8333-333333333333",
  benchmark_id: GENERATED.benchmark_id,
  eval_identity: "group", eval_principal: "example-group",
  scope_id: "finance-revenue",
  benchmark_version: 3,
  question_set_ref: GENERATED.question_set_ref!,
  status: "succeeded",
  eval_principal_name: "Finance Analysts",
})

const RUN_AUTH_V2 = runSummary({
  run_id: "22222222-2222-4222-8222-222222222222",
  benchmark_id: AUTHORED.benchmark_id,
  eval_identity: "group", eval_principal: "example-author",
  question_set_ref: AUTHORED.question_set_ref!,
  benchmark_version: 2,
  status: "succeeded",
  eval_principal_name: "Authored Analysts",
})

const RUN_IMPORTED = runSummary({
  run_id: "11111111-1111-4111-8111-111111111111",
  eval_identity: "group", eval_principal: "example-reader",
  question_set_ref: IMPORTED.question_set_ref!,
  headline: { right: 1, evaluable: 2, total: 2, value: 0.5, reason: null, not_evaluable: 0,
    not_evaluable_by_reason: {}, partial: false, consistent: null, consistency_evaluable: 0 },
  status: "succeeded",
  eval_principal_name: "Imported Analysts",
})

const ACCESS: GenieOneEvalAccess = {
  state: "ready",
  config: CONFIG_EXAMPLE,
  error: null,
  checking: false,
  recheck: vi.fn(async () => {}),
}

let host: HTMLDivElement
let root: Root
const publication = { source: "published", publication_id: "d".repeat(64), policy_version: "1.0" }
const publishedDetail = { ...RUN_DETAIL_EXAMPLE, run: RUN_GEN_V3, benchmark_version: 3, publication }

beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
  vi.clearAllMocks()
  mockState.runs = [RUN_AUTH_V2, RUN_IMPORTED]
  mockState.scopeShownRun = RUN_GEN_V3
  apiMock.listBenchmarks.mockResolvedValue([GENERATED, AUTHORED, IMPORTED])
  apiMock.listBenchmarkVersions.mockResolvedValue([
    { benchmark_id: AUTHORED.benchmark_id, version: 2, dataset_ref: AUTHORED.question_set_ref, item_count: 2 },
  ])
  apiMock.listBenchmarkVersionItems.mockResolvedValue([{ item_id: "i1" }, { item_id: "i2" }])
  apiMock.getGenieOneEvalRun.mockResolvedValue(publishedDetail)
  apiMock.getGenieOneEvalRunScorecardByLevel.mockResolvedValue({ built: false })
  apiMock.getGenieOneEvalRunScorecard.mockImplementation(async (run_id: string) => ({
    built: true,
    data: { run_id, status: "succeeded", ready: true, measures: [], publication },
  }))
  apiMock.listGenieOneEvalRunRecommendations.mockImplementation(async (run_id: string) => ({
    built: true,
    data: { run_id, status: "succeeded", ready: true, groups: [], publication,
      review: { state: "complete", clean_confirmed: true, items: [], question_count: 0, incomplete_count: 0 } },
  }))
  apiMock.streamGenieOneEvalReviewTurn.mockReturnValue(vi.fn())
})

afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
  vi.unstubAllGlobals()
})

const basePageProps = {
  access: ACCESS,
  onTabChange: vi.fn(),
  onOpenRun: vi.fn(),
  onOpenSetup: vi.fn(),
  onForbidden: vi.fn(),
  onOpenScopeStep: vi.fn(),
  onBackToBenchmarks: vi.fn(),
  onOpenBenchmark: vi.fn(),
}

async function waitForSelector(rootEl: HTMLElement, selector: string, timeoutMs = 2000): Promise<HTMLElement> {
  const deadline = Date.now() + timeoutMs
  while (Date.now() < deadline) {
    const found = rootEl.querySelector<HTMLElement>(selector)
    if (found) return found
    await act(async () => {
      await new Promise((r) => setTimeout(r, 15))
    })
  }
  const last = rootEl.querySelector<HTMLElement>(selector)
  if (!last) throw new Error(`Timed out waiting for ${selector}`)
  return last
}

async function click(name: string) {
  const button = await waitForSelector(host, `[data-testid='g1e-${name}']`)
  await act(async () => button.click())
}

describe("Section 9: Advisor gating & displayed-run binding", () => {
  it.each(["available", "unavailable"])("rechecks the same Advisor link after changing attempts: repeat 2 is %s", async state => {
    vi.stubGlobal("scrollTo", vi.fn())
    const runId = RUN_GEN_V3.run_id
    const repeats = [1, 2].map(repeat => ({
      ...QUESTION_DETAIL_EXAMPLE.repeats[0], repeat, final_answer: `Answer from try ${repeat}.`, scores: [],
    }))
    const question = {
      ...QUESTION_DETAIL_EXAMPLE, run_id: runId, question_id: "q1", publication, held_out: false,
      review_findings: [], diagnosis: null, recommendation_ids: [], repeats,
    }
    apiMock.getGenieOneEvalRun.mockResolvedValue({ ...publishedDetail, questions: [{
      ...question, repeats_errored: 0, repeats: repeats.map(({ repeat, status }) => ({
        repeat, status, error_code: null, deep_link: null, citations: [],
      })),
    }] })
    apiMock.listGenieOneEvalRunVerdicts.mockResolvedValue({ run_id: runId, verdicts: [] })
    apiMock.getGenieOneEvalRunQuestion.mockResolvedValue({ built: true, data: question })
    await act(async () => root.render(<RunScreen runId={runId} tab="overview" advisorEnabled
      onBack={vi.fn()} onForbidden={vi.fn()} />))
    await click("ask-about-run")
    await click("assistant-starter")
    await click("assistant-send")
    const [body, stream] = apiMock.streamGenieOneEvalReviewTurn.mock.calls[0] as [ReviewChatTurnRequest, ReviewChatStreamHandlers]
    const session = "a".repeat(32)
    const user = { role: "user", turn_id: body.turn_id, content: body.message, verified: true,
      evidence_citations: [], guide_citations: [], ui_elements: [] }
    const reply = { ...user, role: "assistant" as const, content: "Compare the second answer.",
      evidence_citations: [{ handle: "ev:review:q1", label: "Recorded answer" }],
      ui_elements: [{ kind: "answer" as const, question_id: "q1", repeat_num: 2, label: "Compare answer" }] }
    await act(async () => {
      stream.onSession?.(session)
      stream.onMessage(reply)
      stream.onDone?.({ turn_id: body.turn_id, status: "completed" })
    })
    apiMock.getGenieOneEvalReviewSession.mockResolvedValue({ session_id: session, run_id: runId, asker: "base",
      publication_id: publication.publication_id, active_turn_id: null, messages: [user, reply] })

    const expectAnswer = (repeat: number) => {
      const shown = host.querySelector("[data-testid='g1e-ws-repeat']:not([hidden])")
      expect({
        pressed: host.querySelector(`[data-testid='g1e-ws-repeat-${repeat}']`)?.getAttribute("aria-pressed"),
        repeat: shown?.getAttribute("data-repeat"),
        answer: shown?.querySelector("[data-testid='g1e-ws-answered-text']")?.textContent,
      }).toEqual({ pressed: "true", repeat: String(repeat), answer: `Answer from try ${repeat}.` })
    }
    await click("assistant-dest-answer")
    await waitForSelector(host, "[data-testid='g1e-workspace'][data-state='ready']")
    expectAnswer(2)
    await click("ws-repeat-1")
    expectAnswer(1)
    await click("ws-explain-answer")
    expect(host.querySelector("[data-testid='g1e-assistant-context']")?.textContent).toContain("Attempt 1")
    expect(host.querySelector("[data-testid='g1e-assistant-restore']")).toBeNull()
    expect(apiMock.getGenieOneEvalReviewSession.mock.calls).toEqual([[session], [session]])
    if (state === "unavailable") {
      apiMock.getGenieOneEvalRunQuestion.mockResolvedValue({ built: true, data: { ...question, repeats: [repeats[0]] } })
    }
    await click("assistant-dest-answer")
    await waitForSelector(host, "[data-testid='g1e-workspace'][data-state='ready']")
    if (state === "unavailable") {
      expect(host.querySelector("[data-testid='g1e-ws-answered-text']")).toBeNull()
      expect(host.querySelector("[data-testid='g1e-ws-link-unavailable']")?.textContent).toContain("no longer available")
      expect(host.querySelector("[data-testid='g1e-ws-repeat']")).toBeNull()
      expect(host.querySelector("[data-testid='g1e-ws-explain-answer']")).toBeNull()
    } else {
      expectAnswer(2)
    }
    expect(apiMock.getGenieOneEvalReviewSession.mock.calls).toEqual([[session], [session], [session]])
    expect(apiMock.getGenieOneEvalRunQuestion.mock.calls).toEqual([[runId, "q1"], [runId, "q1"]])
    expect(apiMock.streamGenieOneEvalReviewTurn).toHaveBeenCalledOnce()
  })

  it.each([
    ["questions", "local"],
    ["recommendations", "local"],
    ["recommendations", "browser"],
    ["recommendations", "changed asker"],
  ] as const)("returns from a typed answer only to the authorized selection from %s (%s)", async (tab, mode) => {
    vi.stubGlobal("scrollTo", vi.fn())
    const runId = RUN_GEN_V3.run_id
    const question = {
      ...QUESTION_DETAIL_EXAMPLE, run_id: runId, question_id: "q1", publication, held_out: false,
      review_findings: [], diagnosis: null, recommendation_ids: [],
      repeats: [1, 2].map(repeat => ({ ...QUESTION_DETAIL_EXAMPLE.repeats[0], repeat, scores: [] })),
    }
    const run = { ...RUN_GEN_V3, personas: [{ persona_id: "other", name: "Other", role_group: "Other group", status: "ok" }] }
    apiMock.getGenieOneEvalRun.mockResolvedValue({ ...publishedDetail, run, questions: [{ ...question, repeats_errored: 0 }] })
    apiMock.listGenieOneEvalRunVerdicts.mockResolvedValue({ run_id: runId, verdicts: [] })
    apiMock.getGenieOneEvalRunQuestion.mockResolvedValue({ built: true, data: question })
    if (tab === "recommendations") {
      apiMock.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: true, data: {
        run_id: runId, status: "succeeded", ready: true, groups: [], publication,
        review: { state: "complete", clean_confirmed: false, question_count: 1, incomplete_count: 0,
          items: [{ question_id: "q1", primary: "investigate",
            reasons: [{ direction: "investigate", code: "check_definition", check_id: "correctness", repeat: 1 }] }] },
      } })
    }
    const onTabChange = vi.fn()
    const routes: EvalQuestionsRoute[] = []
    const onRoute = mode === "browser" ? (route: EvalQuestionsRoute) => { routes.push(route); render(route) } : undefined
    const render = (route?: EvalQuestionsRoute) => root.render(
      <RunScreen runId={runId} tab={route ? "questions" : tab} advisorEnabled
        questionsRoute={route} onQuestionsRouteChange={onRoute}
        onTabChange={onTabChange} onBack={vi.fn()} onForbidden={vi.fn()} />)
    await act(async () => render())
    const row = await waitForSelector(host, tab === "recommendations"
      ? "[data-testid='g1e-review-open']" : "[data-testid='g1e-q-row'] [data-open]")
    await act(async () => { row.focus(); row.click() })
    await click("ws-repeat-2")
    const wrong = "[data-testid='g1e-ws-filter'][data-filter='wrong']"
    await act(async () => host.querySelector<HTMLButtonElement>(wrong)!.click())
    await click("ws-explain-answer")
    await click("assistant-starter")
    await click("assistant-send")
    const [body, h] = apiMock.streamGenieOneEvalReviewTurn.mock.calls[0] as [ReviewChatTurnRequest, ReviewChatStreamHandlers]
    const session = "a".repeat(32)
    const user = { role: "user", turn_id: body.turn_id, content: body.message, verified: true,
      evidence_citations: [], guide_citations: [], ui_elements: [] }
    const reply = { ...user, role: "assistant" as const, content: "Compare these sources.",
      evidence_citations: [{ handle: "saved", label: "Recorded answer" }],
      ui_elements: [{ kind: "sources" as const, question_id: "q1", repeat_num: 2, label: "Compare sources" }] }
    await act(async () => {
      h.onSession?.(session)
      h.onMessage(reply)
      h.onDone?.({ turn_id: body.turn_id, status: "completed" })
    })
    const input = () => host.querySelector<HTMLTextAreaElement>("[data-testid='g1e-assistant-input']")!
    await act(async () => {
      Object.getOwnPropertyDescriptor(HTMLTextAreaElement.prototype, "value")!.set!.call(input(), "But 8 is there…")
      input().dispatchEvent(new Event("input", { bubbles: true }))
      input().setSelectionRange(4, 5)
    })
    apiMock.getGenieOneEvalReviewSession.mockResolvedValue({ session_id: session, run_id: runId, asker: "base",
      publication_id: publication.publication_id, active_turn_id: null, messages: [user, reply] })
    await click("assistant-dest-sources")
    await waitForSelector(host, "[data-testid='g1e-ws-repeat']:not([hidden]) details[open][data-testid='g1e-ws-sources-details']")
    expect(host.querySelector("[data-testid='g1e-ws-back']")?.textContent).toBe("Back to review")
    if (mode === "changed asker") {
      apiMock.getGenieOneEvalRunQuestion.mockResolvedValue({ built: true, data: { ...question, persona: "other" } })
    }
    if (onRoute) await act(async () => render(routes[0]))
    else await click("ws-back")
    expect(host.textContent).not.toContain("This selection is no longer available")
    await waitForSelector(host, "[data-testid='g1e-workspace'][data-state='ready']")
    expect(apiMock.getGenieOneEvalRunQuestion.mock.calls).toEqual([[runId, "q1"], [runId, "q1"], [runId, "q1"]])
    expect(apiMock.getGenieOneEvalReviewSession.mock.calls).toEqual([[session], [session]])
    expect(apiMock.streamGenieOneEvalReviewTurn).toHaveBeenCalledOnce()
    if (mode === "changed asker") {
      expect(host.querySelector("[data-testid='g1e-ws-link-unavailable']")).not.toBeNull()
      expect(host.querySelector("[data-testid='g1e-ws-repeat']")).toBeNull()
      return
    }
    expect(host.querySelector(wrong)?.getAttribute("aria-pressed")).toBe("true")
    expect(host.querySelector("[data-testid='g1e-ws-repeat']:not([hidden])")?.getAttribute("data-repeat")).toBe("2")
    expect(host.querySelector("[data-testid='g1e-ws-sources-details'][open]")).toBeNull()
    expect(document.activeElement).toBe(host.querySelector("[data-testid='g1e-assistant-dest-sources']"))
    expect([input().value, input().selectionStart, input().selectionEnd]).toEqual(["But 8 is there…", 4, 5])
    await click("assistant-close")
    expect(document.activeElement).toBe(host.querySelector("[data-testid='g1e-ws-explain-answer']"))
    if (tab === "recommendations") {
      expect(host.querySelector("[data-testid='g1e-ws-back']")?.textContent).toBe("Back to Fixes")
      if (onRoute) await act(async () => render())
      else {
        await click("ws-back")
        expect(onTabChange).toHaveBeenLastCalledWith("recommendations")
      }
      expect(host.querySelector("[data-testid='g1e-workspace']")).toBeNull()
      await act(async () => new Promise<void>(resolve => requestAnimationFrame(() => resolve())))
      expect(document.activeElement).toBe(row)
    }
  })

  it("wi_ux2_07 opens the reply's original retest after clearing focus and publishing a later verdict", async () => {
    const runId = RUN_GEN_V3.run_id
    const first = runIdOf(91)
    const later = runIdOf(92)
    const fix = FIXTURE_V2.recommendations[0]
    let latest = first
    apiMock.listGenieOneEvalRunRecommendations.mockImplementation(async (id: string, retestId = latest) => {
      const result = retestId === first ? "verified" : "regressed"
      const rec = {
        ...fix, run_id: id, fix_state: result, applied: { ...fix.applied, before_run_id: id },
        verification: { before_run_id: id, retest_run_id: retestId, result, improved: 5, regressed: 0, changed: 5,
          p_value: 0.03, must_never_break_breaks: [], must_never_break: "checked", verified_at: "2026-11-07T10:00:00" },
      }
      return { built: true, data: { run_id: id, status: "succeeded", ready: true, publication,
        groups: [{ levers: [{ recommendations: [rec] }] }],
        review: { state: "complete", clean_confirmed: false, items: [], question_count: 0, incomplete_count: 0 } } }
    })
    await act(async () => root.render(<RunScreen runId={runId} tab="recommendations" advisorEnabled
      onBack={vi.fn()} onForbidden={vi.fn()} />))
    await click("fix-ask")
    await click("assistant-starter")
    await click("assistant-send")
    const [body, stream] = apiMock.streamGenieOneEvalReviewTurn.mock.calls[0] as [ReviewChatTurnRequest, ReviewChatStreamHandlers]
    expect(body).toMatchObject({ focus_retest_run_id: first, focus_recommendation_id: fix.recommendation_id })
    const session = "a".repeat(32)
    const user = { role: "user", turn_id: body.turn_id, content: body.message, verified: true,
      evidence_citations: [], guide_citations: [], ui_elements: [] }
    const reply = { ...user, role: "assistant" as const, content: "See this retest.",
      evidence_citations: [{ handle: `ev:fix:${fix.recommendation_id}`, label: "Saved proposal" }],
      ui_elements: [{ kind: "suggestion" as const, recommendation_id: fix.recommendation_id, label: "Open suggested fix" }] }
    await act(async () => {
      stream.onSession?.(session)
      stream.onMessage(reply)
      stream.onDone?.({ turn_id: body.turn_id, status: "completed" })
    })
    await click("assistant-back-whole-run")
    latest = later
    apiMock.getGenieOneEvalReviewSession.mockResolvedValue({ session_id: session, run_id: runId, asker: "base",
      publication_id: publication.publication_id, active_turn_id: null, messages: [user, reply] })
    await click("assistant-dest-suggestion")
    expect(apiMock.listGenieOneEvalRunRecommendations.mock.calls).toEqual([
      [runId, undefined, { includeReview: true }], [runId, first, { includeReview: true }],
    ])
    const title = await waitForSelector(host, "[data-testid='g1e-fix-title']")
    expect(document.activeElement).toBe(title)
    expect(title.closest("article, [role='article']")?.getAttribute("data-state")).toBe("verified")
    expect(apiMock.streamGenieOneEvalReviewTurn).toHaveBeenCalledOnce()
  })

  it.each([
    { question_count: null, incomplete_count: 1 },
    { question_count: 0, incomplete_count: null },
    { question_count: 1, incomplete_count: 0 },
    { question_count: 0, incomplete_count: -1 },
  ])("withholds both Overview entries for unreconciled review counts %j without extra reads", async counts => {
    apiMock.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: true, data: {
      run_id: RUN_GEN_V3.run_id, status: "succeeded", ready: true, groups: [], publication,
      review: { state: "partial", clean_confirmed: false, items: [], ...counts },
    } })
    await act(async () => root.render(<>
      <RunScreen runId={RUN_GEN_V3.run_id} tab="overview" advisorEnabled onBack={vi.fn()} onForbidden={vi.fn()} />
      <BenchmarkPage {...basePageProps} benchmarkId={GENERATED.benchmark_id} tab="overview" advisorEnabled />
    </>))
    await waitForSelector(host, "[data-testid='g1e-summary']")
    expect(apiMock.listGenieOneEvalRunRecommendations).toHaveBeenCalledTimes(2)
    expect(host.querySelector("[data-testid='g1e-detail-export']")).not.toBeNull()
    expect(host.querySelectorAll("[data-testid$='ask-about-run']")).toHaveLength(0)
    expect(apiMock.streamGenieOneEvalReviewTurn).not.toHaveBeenCalled()
  })

  it("waits for the existing Summary review and permits a known partial result with a notice", async () => {
    const run = { ...RUN_GEN_V3, status: "partial" as const }
    apiMock.getGenieOneEvalRun.mockResolvedValue({ ...publishedDetail, run })
    let finish!: (value: unknown) => void
    apiMock.listGenieOneEvalRunRecommendations.mockReturnValue(new Promise(resolve => { finish = resolve }))
    await act(async () => root.render(<RunScreen runId={run.run_id} tab="overview" advisorEnabled
      onBack={vi.fn()} onForbidden={vi.fn()} />))
    await waitForSelector(host, "[data-testid='g1e-summary']")
    const ask = "[data-testid='g1e-ask-about-run']"
    expect(host.querySelector(ask)).toBeNull()
    await act(async () => finish({ built: true, data: {
      run_id: run.run_id, status: run.status, ready: true, groups: [], publication,
      review: { state: "partial", clean_confirmed: false, items: [], question_count: 0, incomplete_count: 1 },
    } }))
    const opener = await waitForSelector(host, ask)
    await act(async () => opener.click())
    await waitForSelector(host, "[data-testid='g1e-assistant-partial-notice']")
    expect(host.querySelector("[data-testid='g1e-assistant-send']")).not.toBeNull()
    expect(apiMock.listGenieOneEvalRunRecommendations).toHaveBeenCalledOnce()
  })

  it("never substitutes the current publication for the revision selected on Overview", async () => {
    await act(async () => root.render(<RunScreen runId={RUN_GEN_V3.run_id} tab="recommendations" advisorEnabled
      linkedPublicationId={"b".repeat(64)} onBack={vi.fn()} onForbidden={vi.fn()} />))
    expect(host.querySelector("[data-testid='g1e-linked-result-unavailable']")).not.toBeNull()
    expect(apiMock.listGenieOneEvalRunRecommendations).not.toHaveBeenCalled()
  })
  it.each([null, { source: "legacy" }, { source: "unavailable" }, { ...publication, policy_version: null }])(
    "withholds Send when the displayed result cannot prove its publication: %j", async (unproven) => {
      apiMock.getGenieOneEvalRun.mockResolvedValue({ ...publishedDetail, publication: unproven })
      await act(async () => root.render(<RunScreen runId={RUN_GEN_V3.run_id} tab="overview" advisorEnabled
        onBack={vi.fn()} onForbidden={vi.fn()} />))
      expect(host.querySelector("[data-testid='g1e-detail-export']")).not.toBeNull()
      expect(host.querySelector("[data-testid='g1e-ask-about-run']")).toBeNull()
    })

  it.each([
    [GENERATED, RUN_GEN_V3], [AUTHORED, RUN_AUTH_V2], [IMPORTED, RUN_IMPORTED],
  ] as const)("sends only the recorded selection on $name Overview", async (benchmark, run) => {
    await act(async () => root.render(<BenchmarkPage {...basePageProps} benchmarkId={benchmark.benchmark_id} tab="overview" advisorEnabled />))
    const opener = await waitForSelector(host, "[data-testid='g1e-benchmark-ask-about-run']")
    await act(async () => opener.click())
    const starter = await waitForSelector(host, "[data-testid='g1e-assistant-starter']")
    await act(async () => starter.click())
    await act(async () => host.querySelector<HTMLElement>("[data-testid='g1e-assistant-close']")!.click())
    await act(async () => opener.click())
    expect(apiMock.streamGenieOneEvalReviewTurn).not.toHaveBeenCalled()
    expect((host.querySelector("textarea") as HTMLTextAreaElement).value).toBe(starter.textContent)
    await act(async () => host.querySelector<HTMLElement>("[data-testid='g1e-assistant-send']")!.click())
    expect(apiMock.streamGenieOneEvalReviewTurn).toHaveBeenCalledExactlyOnceWith(expect.objectContaining({
      run_id: run.run_id, publication_id: publication.publication_id,
      benchmark_id: benchmark.benchmark_id, benchmark_version: benchmark.latest_version,
    }), expect.anything())
    expect(apiMock.listGenieOneEvalRunRecommendations).toHaveBeenCalledTimes(1)
    expect(apiMock.getGenieOneEvalRun).not.toHaveBeenCalled()
  })

  it.each(["fixes"] as const)(
    "offers the Advisor on a Chat-written benchmark's %s, whose runs carry the version only in the dataset name",
    async (tab) => {
      // The runner records benchmark_version only for a scope's generated benchmark; a Chat-written one's run names
      // its version in question_set_ref (benchmark_<key>__b<N>), as the backend's review context reads it.
      const recorded = { ...RUN_AUTH_V2, benchmark_version: null }
      mockState.runs = [recorded, RUN_IMPORTED]
      await act(async () => root.render(<BenchmarkPage {...basePageProps} benchmarkId={AUTHORED.benchmark_id} tab={tab} advisorEnabled />))
      const opener = await waitForSelector(host, "[data-testid='g1e-benchmark-ask-about-run']")
      await act(async () => opener.click())
      const starter = await waitForSelector(host, "[data-testid='g1e-assistant-starter']")
      await act(async () => starter.click())
      await act(async () => host.querySelector<HTMLElement>("[data-testid='g1e-assistant-send']")!.click())
      expect(apiMock.streamGenieOneEvalReviewTurn).toHaveBeenCalledExactlyOnceWith(expect.objectContaining({
        run_id: recorded.run_id, benchmark_id: AUTHORED.benchmark_id, benchmark_version: 2,
      }), expect.anything())
    })

  it("cannot borrow Overview focus from another version or a different publication source", async () => {
    mockState.scopeShownRun = { ...RUN_GEN_V3, benchmark_version: 2 }
    await act(async () => root.render(<BenchmarkPage {...basePageProps} benchmarkId={GENERATED.benchmark_id} tab="overview" advisorEnabled />))
    expect(host.querySelector("[data-testid='g1e-benchmark-ask-about-run']")).toBeNull()
    apiMock.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: true, data: {
      run_id: RUN_GEN_V3.run_id, status: "succeeded", ready: true, groups: [], publication: { source: "legacy" },
    } })
    mockState.scopeShownRun = RUN_GEN_V3
    await act(async () => root.render(<BenchmarkPage key="second" {...basePageProps} benchmarkId={GENERATED.benchmark_id} tab="overview" advisorEnabled />))
    expect(host.querySelector("[data-testid='g1e-benchmark-ask-about-run']")).toBeNull()
  })

  it("does not infer a displayed result when the imported file has no saved headline", async () => {
    mockState.runs = [{ ...RUN_IMPORTED, headline: null }]
    await act(async () => root.render(<BenchmarkPage {...basePageProps} benchmarkId={IMPORTED.benchmark_id} tab="overview" advisorEnabled />))
    expect(host.querySelector("[data-testid='g1e-set-no-headline']")).not.toBeNull()
    expect(host.querySelector("[data-testid='g1e-benchmark-ask-about-run']")).toBeNull()
    expect(apiMock.listGenieOneEvalRunRecommendations).not.toHaveBeenCalled()
  })
  it.each([
    ["generated", GENERATED.benchmark_id],
    ["authored", AUTHORED.benchmark_id],
    ["imported", IMPORTED.benchmark_id],
  ])("renders ZERO dead Advisor buttons on %s BenchmarkPage when advisorEnabled is omitted/false", async (_kind, id) => {
    await act(async () => {
      root.render(<BenchmarkPage {...basePageProps} benchmarkId={id} tab="overview" />)
    })
    expect(host.querySelector("[data-testid='g1e-benchmark-ask-about-run']")).toBeNull()
    expect(host.querySelector("[data-testid='g1e-run-assistant']")).toBeNull()
    expect(apiMock.streamGenieOneEvalReviewTurn).not.toHaveBeenCalled()
  })

  it("renders ZERO dead Advisor buttons on RunScreen when advisorEnabled is omitted/false", async () => {
    await act(async () => {
      root.render(
        <RunScreen
          runId={RUN_GEN_V3.run_id}
          tab="overview"
          onBack={vi.fn()}
          onForbidden={vi.fn()}
        />,
      )
    })
    expect(host.querySelector("[data-testid='g1e-ask-about-run']")).toBeNull()
    expect(host.querySelector("[data-testid='g1e-run-assistant']")).toBeNull()
    expect(apiMock.streamGenieOneEvalReviewTurn).not.toHaveBeenCalled()
  })

  it("binds generated BenchmarkPage Advisor to exact displayed current-version run and hides on multi-run Fixes", async () => {
    await act(async () => {
      root.render(
        <BenchmarkPage
          {...basePageProps}
          benchmarkId={GENERATED.benchmark_id}
          tab="overview"
          advisorEnabled={true}
        />,
      )
    })

    const btn = host.querySelector<HTMLButtonElement>("[data-testid='g1e-benchmark-ask-about-run']")
    expect(btn).not.toBeNull()
    await act(async () => btn!.click())
    const assistant = await waitForSelector(host, "[data-testid='g1e-run-assistant']")
    // Opening the panel makes ZERO inference calls!
    expect(apiMock.streamGenieOneEvalReviewTurn).not.toHaveBeenCalled()
    expect(assistant.getAttribute("data-run-id")).toBe(RUN_GEN_V3.run_id)
    expect(host.querySelector("[data-testid='g1e-assistant-meta']")?.textContent).toContain("Finance revenue")
    expect(host.querySelector("[data-testid='g1e-assistant-meta']")?.textContent).toContain("v3")
    expect(host.querySelector("[data-testid='g1e-assistant-meta']")?.textContent).toContain("As Finance Analysts")

    // Multi-run generated Fixes tab does NOT falsely bind one run's button to a cross-run list!
    await act(async () => {
      root.render(
        <BenchmarkPage
          {...basePageProps}
          benchmarkId={GENERATED.benchmark_id}
          tab="fixes"
          advisorEnabled={true}
        />,
      )
    })
    expect(host.querySelector("[data-testid='g1e-benchmark-ask-about-run']")).toBeNull()
    expect(host.querySelector("[data-testid='g1e-run-assistant']")).toBeNull()
  })

  it("enables RunScreen Advisor cleanly when advisorEnabled=true without firing inference on load or open", async () => {
    await act(async () => {
      root.render(
        <RunScreen
          runId={RUN_GEN_V3.run_id}
          tab="overview"
          advisorEnabled={true}
          onBack={vi.fn()}
          onForbidden={vi.fn()}
        />,
      )
    })

    const btn = await waitForSelector(host, "[data-testid='g1e-ask-about-run']")
    expect(apiMock.streamGenieOneEvalReviewTurn).not.toHaveBeenCalled()

    await act(async () => btn.click())
    const assistant = await waitForSelector(host, "[data-testid='g1e-run-assistant']")
    expect(apiMock.streamGenieOneEvalReviewTurn).not.toHaveBeenCalled()
    expect(assistant.getAttribute("data-run-id")).toBe(
      RUN_GEN_V3.run_id,
    )
    await act(async () => assistant.querySelector<HTMLElement>("[data-testid='g1e-assistant-starter']")!.click())
    await act(async () => assistant.querySelector<HTMLElement>("[data-testid='g1e-assistant-send']")!.click())
    expect(apiMock.streamGenieOneEvalReviewTurn.mock.calls[0][0]).toMatchObject({
      run_id: RUN_GEN_V3.run_id, publication_id: publication.publication_id,
      benchmark_id: GENERATED.benchmark_id, benchmark_version: 3, focus_retest_run_id: null,
    })
  })
})
