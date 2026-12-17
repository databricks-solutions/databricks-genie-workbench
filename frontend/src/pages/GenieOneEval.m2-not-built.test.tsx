// @vitest-environment jsdom
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import {
  CONFIG_EXAMPLE,
  QUESTION_SETS_EXAMPLE,
  RUN_DETAIL_EXAMPLE,
  RUN_ID,
  RUN_PROGRESS_EXAMPLE,
  runSummary,
  settleLazyTabs,
} from "@/components/genie-one-eval/fixtures"
import type { GenieOneEvalAccess } from "@/hooks/useGenieOneEvalAccess"
import type { QuestionSetInfo, RunSummary } from "@/types"
import { GenieOneEval } from "./GenieOneEval"

// The view through the real lib/api.ts, against a backend whose routes
// are the WI-M2-28 stubs. The paths are the six x-milestone M2
// operations of api/openapi.yaml 1.2.
const M2_PATH = /\/api\/genie-one-eval\/(runs\/[^/?]+\/(questions\/|scorecard|recommendations|report|compare)|recommendations\/)/

const M2_RUN: RunSummary = runSummary({
  set_kind: "target",
  answer_accuracy: { value: 0.75, evaluable: 4, total: 5 },
})
// A backend before the fields: neither key is sent.
const M1_RUN: RunSummary = runSummary({ run_id: "0b1c2d3e-4f5a-4b6c-8d7e-9f0a1b2c3d4e", started_at: "2026-10-28T10:00:00Z" })
delete M1_RUN.set_kind
delete M1_RUN.answer_accuracy
const QUESTION_SETS: QuestionSetInfo[] = [
  QUESTION_SETS_EXAMPLE[0],
  { ...QUESTION_SETS_EXAMPLE[0], ref: "finance_regression", name: "finance_regression", source: "dataset" },
]

let requested: string[]
let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  requested = []
  vi.stubGlobal(
    "fetch",
    vi.fn(async (url: string) => {
      requested.push(url)
      const reply = (status: number, body: unknown) => ({
        ok: status === 200,
        status,
        statusText: String(status),
        headers: new Headers({ "Content-Type": "application/json" }),
        json: async () => body,
        text: async () => JSON.stringify(body),
      })
      if (M2_PATH.test(url)) return reply(501, { detail: "Not built yet" })
      if (url.startsWith("/api/genie-one-eval/runs?")) return reply(200, [M2_RUN, M1_RUN])
      if (url === "/api/genie-one-eval/question-sets") return reply(200, QUESTION_SETS)
      if (url === `/api/genie-one-eval/runs/${RUN_ID}`) return reply(200, { ...RUN_DETAIL_EXAMPLE, run: M2_RUN })
      if (url === `/api/genie-one-eval/runs/${RUN_ID}/progress`) return reply(200, RUN_PROGRESS_EXAMPLE)
      return reply(404, { detail: "Not Found" })
    }),
  )
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
  vi.unstubAllGlobals()
})

const access: GenieOneEvalAccess = { state: "ready", config: CONFIG_EXAMPLE, error: null, checking: false, recheck: vi.fn(async () => {}) }
const qa = (testId: string) => [...host.querySelectorAll(`[data-testid="${testId}"]`)]

async function render(runId?: string, questionSet?: string, scopeTab?: "overview" | "runs") {
  await act(async () => root.render(
    <GenieOneEval access={access} runId={runId} questionSet={questionSet} scopeTab={scopeTab} onOpenRun={() => {}} onBackToRuns={() => {}} onOpenSet={() => {}} />,
  ))
  await settleLazyTabs()
}
async function click(testId: string) {
  await act(async () => (host.querySelector(`[data-testid="${testId}"]`) as HTMLButtonElement).click())
  await settleLazyTabs()
}

describe("wi_m2_28 the M1 view with the M2 routes not built (AC-08)", () => {
  it("wi_m2_28 the set's page shows runs with and without the M2 fields, and calls no M2 route", async () => {
    // BH-1 phase 1 (a BH-1 brief): Home lists benchmarks through GET /benchmarks; a set's own
    // page (an old ?set= link the reader names no benchmark for) still reads the routes only.
    await render(undefined, QUESTION_SETS[0].ref, "runs")
    const rows = qa("g1e-runs-row")
    expect(rows).toHaveLength(2)
    // A backend before 1.21 sends no headline: no figure, never a stale one.
    expect(qa("g1e-runs-accuracy").map((cell) => cell.textContent)).toEqual(["–", "–"])
    await render(undefined, QUESTION_SETS[0].ref, "overview")
    await click("g1e-set-run")
    const options = [...(host.querySelector('[data-testid="g1e-launch-set"]') as HTMLSelectElement).options]
    expect(options.map((o) => o.value)).toEqual(["/Volumes/main/genie_one_eval/question_sets/finance.yaml", "finance_regression"])
    expect(requested.length).toBeGreaterThan(0)
    expect(requested.filter((url) => M2_PATH.test(url))).toEqual([])
  })

  // Superseded twice: by WI-M2-14 (requirements 003 A-08), when Run detail
  // began asking for the scorecard, and by WI-M2-22 and WI-M2-26 (requirements
  // 004 A-14), when Recommendations and Report began asking for theirs.
  // Superseded a third time by WI-UX2-04: a run without a headline (a backend
  // before 1.21) has a Summary that shows no results, so it asks for none.
  // Superseded a fourth time by WI-UX2-07: the Recommendations tab is Fixes,
  // and its not-built state says so in its words.
  it("wi_m2_22 with the M2 routes not built, every tab of a run says so and asks only for its own route (requirements 004 A-14)", async () => {
    await render(RUN_ID)
    expect(qa("g1e-detail").map((el) => el.getAttribute("data-state"))).toEqual(["succeeded"])
    expect(qa("g1e-summary-none")).toHaveLength(1)
    // Use every tab, then check the whole request list: a request any of them
    // makes on interaction counts.
    await click("g1e-summary-open-questions")
    expect(qa("g1e-q-row")).toHaveLength(RUN_DETAIL_EXAMPLE.questions.length)
    await click("g1e-detail-tab-recommendations")
    expect(host.querySelector("[data-testid='g1e-fixes-not-built']")?.textContent).toBe("Fixes aren't in this version yet.")
    await click("g1e-detail-tab-report")
    expect(host.querySelector("[data-testid='g1e-report-not-built']")?.textContent).toBe("The report isn't in this version yet.")
    await click("g1e-detail-tab-overview")
    expect(requested).toContain(`/api/genie-one-eval/runs/${RUN_ID}`)
    expect(requested.filter((url) => M2_PATH.test(url))).toEqual([
      `/api/genie-one-eval/runs/${RUN_ID}/recommendations?include_review=true`,
      `/api/genie-one-eval/runs/${RUN_ID}/report`,
    ])
  })

  // The drawer is the v2 panel now; the default sort puts misses first, so the row is picked by id.
  it("wi_m2_22 with the question route not built, a row's question view says so (NIGHT-1: a row opens the full view)", async () => {
    await render(RUN_ID)
    await click("g1e-summary-open-questions")
    const first = RUN_DETAIL_EXAMPLE.questions[0].question_id
    await act(async () => (host.querySelector(`[data-question-id='${first}'] [data-testid='g1e-q-open']`) as HTMLButtonElement).click())
    // The full view is its own lazy chunk: wait for it to land.
    await vi.waitFor(async () => {
      await settleLazyTabs()
      expect(host.querySelector("[data-testid='g1e-ws-not-built']")).not.toBeNull()
    }, { timeout: 5000 })
    expect(host.querySelector("[data-testid='g1e-ws-not-built']")?.textContent).toBe("Question details aren't in this version yet.")
    expect(requested.filter((url) => /\/questions\//.test(url))).toEqual([`/api/genie-one-eval/runs/${RUN_ID}/questions/${RUN_DETAIL_EXAMPLE.questions[0].question_id}`])
  })

  it("wi_m2_28 the M2 path pattern matches every M2 route and no M1 route", () => {
    const m2 = ["questions/q1", "scorecard", "recommendations", "report", "compare?with=x"].map((p) => `/api/genie-one-eval/runs/${RUN_ID}/${p}`)
    m2.push(`/api/genie-one-eval/recommendations/${"a".repeat(64)}/artifact`)
    const m1 = ["/api/genie-one-eval/config", "/api/genie-one-eval/question-sets", "/api/genie-one-eval/runs?limit=20", `/api/genie-one-eval/runs/${RUN_ID}`, `/api/genie-one-eval/runs/${RUN_ID}/progress`]
    expect(m2.filter((url) => !M2_PATH.test(url))).toEqual([])
    expect(m1.filter((url) => M2_PATH.test(url))).toEqual([])
  })
})
