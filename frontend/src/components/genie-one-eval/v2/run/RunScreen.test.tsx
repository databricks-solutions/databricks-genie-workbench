// @vitest-environment jsdom
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { ApiError } from "@/lib/api"
import type { RunHeadline } from "@/types"
import { RUN_DETAIL_EXAMPLE, RUN_ID, runDetail, runProgress, scorecard, settleLazyTabs } from "../../fixtures"

const api = vi.hoisted(() => ({
  getGenieOneEvalRun: vi.fn(),
  getGenieOneEvalRunProgress: vi.fn(),
  getGenieOneEvalRunScorecard: vi.fn(),
  getGenieOneEvalRunReport: vi.fn(),
  listGenieOneEvalRuns: vi.fn(),
  listGenieOneEvalRunRecommendations: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { RunScreen } from "./RunScreen"

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  api.getGenieOneEvalRunScorecard.mockResolvedValue({ built: false, detail: "Not built yet" })
  api.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: false, detail: "Not built yet" })
  // A stopped run reads its counts once; unless a case gives them, that read fails and the stop names none.
  api.getGenieOneEvalRunProgress.mockRejectedValue(new ApiError("Not mocked", 500))
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
  vi.useRealTimers()
})

const RUNNING = runDetail({ questions: [], asks_failed: 0 }, { status: "running", phase: "ask", finished_at: null })

/** The fixture's 3 of 4 evaluable as api 1.21's headline. */
const HEADLINE: RunHeadline = {
  right: 3, evaluable: 4, total: 5, value: 0.75, reason: null, not_evaluable: 1,
  not_evaluable_by_reason: { not_graded: 1 }, partial: false, consistent: null, consistency_evaluable: 0,
}

// These cases are about the Questions tab, so they open on it; Summary is
// RunTabs.test.tsx's. The v2 table keeps the
// checks and the Genie One link under Columns: each case turns every column on.
async function render(onForbidden = vi.fn()) {
  await act(async () => root.render(<RunScreen runId={RUN_ID} tab="questions" onBack={() => {}} onForbidden={onForbidden} />))
  await settleLazyTabs()
  await showAllColumns()
  return onForbidden
}
async function showAllColumns() {
  for (const box of host.querySelectorAll<HTMLInputElement>("[data-testid^='g1e-q-column-']")) {
    if (!box.checked) await act(async () => box.click())
  }
}
/** A row by its question, since the default sort puts the misses first. */
const rowOf = (id: string) => host.querySelector(`[data-testid="g1e-q-row"][data-question-id="${id}"]`)!
async function renderOn(tab: "overview") {
  await act(async () => root.render(<RunScreen runId={RUN_ID} tab={tab} onBack={() => {}} onForbidden={vi.fn()} />))
  await settleLazyTabs()
}
async function advance(ms: number) {
  await act(async () => { await vi.advanceTimersByTimeAsync(ms) })
  await settleLazyTabs()
}
const q = (testId: string) => host.querySelector(`[data-testid="${testId}"]`)
const qa = (testId: string) => [...host.querySelectorAll(`[data-testid="${testId}"]`)]

describe("wi_ux2_07 Advisor eligibility on a published run", () => {
  it.each(["withheld", "missing", "legacy", "unavailable", "different publication", "different policy", "redacted question"])(
    "keeps Summary without offering Send for %s evidence", async fault => {
      const publication = { source: "published" as const, publication_id: "a".repeat(64), policy_version: "1.0" }
      const detail = runDetail({ publication }, { eval_identity: "group", eval_principal: "group", eval_principal_name: "Analysts", headline: HEADLINE })
      if (fault === "redacted question") detail.questions = detail.questions.map(question => ({
        ...question, redaction: { reason: "cites_unreadable_asset", owner_check_incomplete: false },
      }))
      api.getGenieOneEvalRun.mockResolvedValue(detail)
      api.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: true, data: {
        run_id: RUN_ID, status: detail.run.status, groups: [], ready: true,
        publication: fault === "different publication" ? { ...publication, publication_id: "b".repeat(64) }
          : fault === "different policy" ? { ...publication, policy_version: "2.0" } : publication,
        review: fault === "missing" ? null : {
          state: fault === "unavailable" ? "unavailable" : "partial", clean_confirmed: false,
          derived_legacy: fault === "legacy", question_count: fault === "withheld" ? null : 0, incomplete_count: 1, items: [],
        },
      } })
      await act(async () => root.render(<RunScreen runId={RUN_ID} tab="overview" advisorEnabled
        onBack={vi.fn()} onForbidden={vi.fn()} />))
      await settleLazyTabs()
      expect(q("g1e-summary")).not.toBeNull()
      expect(api.listGenieOneEvalRunRecommendations).toHaveBeenCalledExactlyOnceWith(RUN_ID, undefined, { includeReview: true })
      expect(q("g1e-ask-about-run")).toBeNull()
    })
})

describe("wi_m1_15 run progress (WI-M1-15)", () => {
  it("wi_m1_15 wi_ux2_09 a running run shows the five stages and the asks (AC-WI-M1-15.3, AC-WI-UX2-09.1)", async () => {
    vi.useFakeTimers()
    api.getGenieOneEvalRun.mockResolvedValue(RUNNING)
    api.getGenieOneEvalRunProgress.mockResolvedValue(runProgress())
    await render()
    expect(q("g1e-detail")?.getAttribute("data-state")).toBe("running")
    expect(["prepare", "clear_history", "ask", "grade", "report"].map((s) => q(`g1e-stage-${s}`)?.getAttribute("data-state")))
      .toEqual(["done", "unknown", "current", "waiting", "waiting"])
    expect(q("g1e-progress-asks")?.textContent).toBe("6 of 10 asks")
    expect(q("g1e-progress-counts")?.textContent).toBe("✓ 5 answered · ✕ 1 failed")
    expect(q("g1e-progress-live")?.closest("[aria-live]")?.getAttribute("aria-live")).toBe("polite")
    expect(q("g1e-detail-results-pending")?.textContent).toBe("Results appear when grading finishes")
    expect((q("g1e-detail-tab-questions") as HTMLButtonElement).disabled).toBe(true)
    // CV1 F: the one primary "Job run" link is the header's; the progress card doesn't repeat it.
    const job = q("g1e-detail-sub")?.querySelector("a") as HTMLAnchorElement
    expect(job.textContent).toBe("Job run (opens new tab)")
    expect(job.target).toBe("_blank")
    expect(job.rel).toBe("noopener noreferrer")
  })

  it("CV1 F: a running run shows one Job run link on the page, never a second one of the same weight", async () => {
    vi.useFakeTimers()
    api.getGenieOneEvalRun.mockResolvedValue(RUNNING)
    api.getGenieOneEvalRunProgress.mockResolvedValue(runProgress())
    await render()
    expect(q("g1e-detail")?.getAttribute("data-state")).toBe("running")
    const jobLinks = [...host.querySelectorAll("a")].filter((a) => a.textContent === "Job run (opens new tab)")
    expect(jobLinks).toHaveLength(1)
    expect(q("g1e-progress-job-run")).toBeNull()
  })

  it("wi_m1_15 polls every 5 seconds and stops when the run ends, then loads results", async () => {
    vi.useFakeTimers()
    api.getGenieOneEvalRun.mockResolvedValueOnce(RUNNING).mockResolvedValue(RUN_DETAIL_EXAMPLE)
    api.getGenieOneEvalRunProgress
      .mockResolvedValueOnce(runProgress())
      .mockResolvedValueOnce(runProgress({ asks_done: 9 }))
      .mockResolvedValue(runProgress({ status: "partial", phase: "publish" }))
    await render()
    expect(api.getGenieOneEvalRunProgress).toHaveBeenCalledTimes(1)
    await advance(4_999)
    expect(api.getGenieOneEvalRunProgress).toHaveBeenCalledTimes(1)
    await advance(1)
    expect(api.getGenieOneEvalRunProgress).toHaveBeenCalledTimes(2)
    expect(q("g1e-progress-asks")?.textContent).toBe("9 of 10 asks")
    await advance(5_000)
    expect(api.getGenieOneEvalRunProgress).toHaveBeenCalledTimes(3)
    expect(api.getGenieOneEvalRun).toHaveBeenCalledTimes(2)
    await advance(60_000)
    expect(api.getGenieOneEvalRunProgress).toHaveBeenCalledTimes(3)
    expect(q("g1e-progress")).toBeNull()
    expect(qa("g1e-q-row")).toHaveLength(2)
  })

  it("wi_m1_15 backs off on errors and shows Lost contact after the second failure", async () => {
    vi.useFakeTimers()
    api.getGenieOneEvalRun.mockResolvedValue(RUNNING)
    api.getGenieOneEvalRunProgress
      .mockResolvedValueOnce(runProgress())
      .mockRejectedValueOnce(new ApiError("Request timed out. Please try again.", 408))
      .mockRejectedValueOnce(new ApiError("Request timed out. Please try again.", 408))
      .mockResolvedValue(runProgress())
    await render()
    await advance(5_000) // fails once: next try in 10 s
    expect(api.getGenieOneEvalRunProgress).toHaveBeenCalledTimes(2)
    expect(q("g1e-progress-updated")?.textContent).not.toContain("Lost contact")
    await advance(9_999)
    expect(api.getGenieOneEvalRunProgress).toHaveBeenCalledTimes(2)
    await advance(1) // fails twice: next try in 20 s
    expect(api.getGenieOneEvalRunProgress).toHaveBeenCalledTimes(3)
    expect(q("g1e-progress-updated")?.textContent).toBe("Lost contact, retrying")
    await advance(20_000) // succeeds: back to 5 s
    expect(api.getGenieOneEvalRunProgress).toHaveBeenCalledTimes(4)
    expect(q("g1e-progress-updated")?.textContent).not.toContain("Lost contact")
    await advance(5_000)
    expect(api.getGenieOneEvalRunProgress).toHaveBeenCalledTimes(5)
  })

  it("wi_m1_15 stops polling while the tab is hidden and resumes when visible", async () => {
    vi.useFakeTimers()
    api.getGenieOneEvalRun.mockResolvedValue(RUNNING)
    api.getGenieOneEvalRunProgress.mockResolvedValue(runProgress())
    await render()
    let hidden = true
    vi.spyOn(document, "hidden", "get").mockImplementation(() => hidden)
    await act(async () => { document.dispatchEvent(new Event("visibilitychange")) })
    await advance(30_000)
    expect(api.getGenieOneEvalRunProgress).toHaveBeenCalledTimes(1)
    hidden = false
    await act(async () => { document.dispatchEvent(new Event("visibilitychange")) })
    expect(api.getGenieOneEvalRunProgress).toHaveBeenCalledTimes(2)
  })

  it("wi_m1_15 a finished run doesn't poll", async () => {
    vi.useFakeTimers()
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({}, { status: "succeeded" }))
    await render()
    await advance(30_000)
    expect(api.getGenieOneEvalRunProgress).not.toHaveBeenCalled()
  })
})

describe("wi_m1_15 review round 1 (WI-M1-15)", () => {
  it("wi_m1_15 terminal progress, then a failed results fetch, shows Try again; the retry loads results", async () => {
    vi.useFakeTimers()
    api.getGenieOneEvalRun
      .mockResolvedValueOnce(RUNNING)
      .mockRejectedValueOnce(new ApiError("Request timed out. Please try again.", 408))
      .mockResolvedValue(RUN_DETAIL_EXAMPLE)
    api.getGenieOneEvalRunProgress.mockResolvedValue(runProgress({ status: "partial", phase: "publish" }))
    await render()
    expect(api.getGenieOneEvalRun).toHaveBeenCalledTimes(2)
    expect(qa("g1e-q-row")).toHaveLength(0)
    expect(q("g1e-detail-load-error")?.textContent).toContain("Couldn't load this run.")
    await act(async () => (q("g1e-detail-retry") as HTMLButtonElement).click())
    expect(api.getGenieOneEvalRun).toHaveBeenCalledTimes(3)
    expect(q("g1e-detail-load-error")).toBeNull()
    expect(qa("g1e-q-row")).toHaveLength(2)
  })

  it("wi_m1_15 the header follows the latest progress: queued becomes running", async () => {
    vi.useFakeTimers()
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({ questions: [], asks_failed: 0 }, { status: "queued", phase: null, finished_at: null }))
    api.getGenieOneEvalRunProgress
      .mockResolvedValueOnce(runProgress({ status: "queued", phase: null }))
      .mockResolvedValue(runProgress())
    await render()
    expect(q("g1e-run-status")?.textContent).toBe("◐ Waiting to start")
    expect(q("g1e-run-status")?.getAttribute("data-status")).toBe("queued")
    await advance(5_000)
    expect(q("g1e-run-status")?.textContent).toBe("◐ Running")
    expect(q("g1e-run-status")?.getAttribute("data-status")).toBe("running")
    expect(api.getGenieOneEvalRun).toHaveBeenCalledTimes(1)
  })

  // Superseded by WI-UX2-04: the figure is the Summary's headline (api 1.21
  // `headline`), never the header's, and never questions_passed or answer_accuracy.
  it("wi_m1_19 a finished run with zero evaluable questions says so and shows no score", async () => {
    // Run eea48140: 5 of 5 "passed" on citations alone, no evaluable row check.
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({}, {
      status: "succeeded", questions_passed: 5, questions_evaluable: 5,
      answer_accuracy: { value: null, evaluable: 0, total: 5 },
      headline: { ...HEADLINE, right: null, evaluable: 0, total: 5, value: null, reason: "nothing_evaluable", not_evaluable: 5, not_evaluable_by_reason: { not_graded: 5 } },
    }))
    await renderOn("overview")
    expect(q("g1e-headline-none")?.textContent).toMatch(/^No questions could be checked/)
    expect(host.querySelector("[data-testid='g1e-detail']")?.textContent).not.toMatch(/\d+%/)
  })

  it("wi_m1_19 the figure reads the headline, not questions_passed of questions_evaluable", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({}, {
      status: "succeeded", questions_passed: 5, questions_evaluable: 5,
      answer_accuracy: { value: 0.5, evaluable: 2, total: 5 },
      headline: { ...HEADLINE, right: 1, evaluable: 2, total: 5, value: 0.5, not_evaluable: 3, not_evaluable_by_reason: { not_graded: 3 } },
    }))
    await renderOn("overview")
    expect(q("g1e-headline-pct")?.textContent).toBe("50%")
    expect(q("g1e-headline-count")?.textContent).toBe("1 of 2 right")
  })

  it("wi_m1_19 without a headline no figure shows anywhere on the run", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({}, { status: "succeeded" }))
    await renderOn("overview")
    expect(q("g1e-summary-none")).not.toBeNull()
    expect(host.querySelector("[data-testid='g1e-detail']")?.textContent).not.toMatch(/\d+%/)
    expect(host.querySelector("[data-testid='g1e-detail']")?.textContent).not.toContain("Accuracy")
  })

  it.each([
    ["main.finance.revenue", "it can't read main.finance.revenue. Grant it USE CATALOG, USE SCHEMA and SELECT on that object, or fix the query."],
    [null, "it can't read the reference data. Grant it USE CATALOG, USE SCHEMA and SELECT on the objects the query reads, or fix the query."],
  ])("wi_m1_20 a reference query the app can't read (object %j) says who, what and which grants, never the raw code", async (object, rest) => {
    const [q13] = RUN_DETAIL_EXAMPLE.questions
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({
      asks_failed: 0,
      questions: [{ ...q13, outcome: "not_evaluable", checks: [
        { check_id: "rows_match", outcome: "not_evaluable", reason: "reference_no_access", object },
        { check_id: "citation_match", outcome: "pass", reason: null },
      ] }],
    }, { status: "succeeded" }))
    await render()
    const row = rowOf("q13")
    const reason = row.querySelector("[data-testid='g1e-q-reason-rows_match']")?.textContent
    expect(reason).toBe(`The reference query can't run as the app service principal: ${rest}`)
    expect(row.textContent).not.toContain("reference_no_access")
  })

  it("wi_m1_15 reserved names as reason codes render as the raw code", async () => {
    const [q13] = RUN_DETAIL_EXAMPLE.questions
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({
      asks_failed: 0,
      questions: [{ ...q13, outcome: "not_evaluable", checks: [
        { check_id: "rows_match", outcome: "not_evaluable", reason: "__proto__" },
        { check_id: "citation_match", outcome: "not_evaluable", reason: "constructor" },
      ] }],
    }, { status: "succeeded" }))
    await render()
    const row = rowOf("q13")
    expect(row.querySelector("[data-testid='g1e-q-reason-rows_match']")?.textContent).toBe("__proto__")
    expect(row.querySelector("[data-testid='g1e-q-reason-citation_match']")?.textContent).toBe("constructor")
  })

  it("wi_m1_15 a finished run shows its accuracy with coverage", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({}, { status: "succeeded", headline: HEADLINE }))
    await renderOn("overview")
    expect(q("g1e-headline-pct")?.textContent).toBe("75%")
    expect(q("g1e-headline-count")?.textContent).toBe("3 of 4 right")
    expect(q("g1e-headline-not-evaluable")?.textContent).toContain("1 not checked")
  })

  it.each(["succeeded", "failed"])("discloses only routine group runs on demand (%s)", async (status) => {
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({
      asking_runs: [{ group_name: "Sales", asking_run_id: "child", status }],
    }, { status: "succeeded", headline: HEADLINE }))
    await renderOn("overview")
    const group = q("g1e-asking-runs")!
    expect(group.textContent).toContain("Sales")
    expect(group.closest("details:not([open])") !== null).toBe(status === "succeeded")
  })
})

describe("wi_m1_15 upstream 502 (WI-M1-15, openapi 1.1)", () => {
  it("wi_m1_15 a 502 on GET /runs/{run_id} shows the Upstream state with its detail and Try again", async () => {
    api.getGenieOneEvalRun
      .mockRejectedValueOnce(new ApiError("The SQL warehouse statement failed.", 502))
      .mockResolvedValue(RUN_DETAIL_EXAMPLE)
    await render()
    expect(q("g1e-detail-upstream")?.textContent).toContain("A Databricks call failed.")
    expect(q("g1e-detail-upstream-detail")?.textContent).toBe("The SQL warehouse statement failed.")
    await act(async () => (q("g1e-detail-upstream-retry") as HTMLButtonElement).click())
    expect(qa("g1e-q-row")).toHaveLength(2)
  })

  it("wi_m1_15 a 502 on progress shows the Upstream state, keeps retrying, and clears on success", async () => {
    vi.useFakeTimers()
    api.getGenieOneEvalRun.mockResolvedValue(RUNNING)
    api.getGenieOneEvalRunProgress
      .mockResolvedValueOnce(runProgress())
      .mockRejectedValueOnce(new ApiError("The Jobs API get_run call failed.", 502))
      .mockResolvedValue(runProgress({ asks_done: 8 }))
    await render()
    await advance(5_000)
    expect(q("g1e-detail-progress-upstream-detail")?.textContent).toBe("The Jobs API get_run call failed.")
    expect(q("g1e-detail-progress-upstream")?.textContent).toContain("Retrying automatically.")
    await advance(10_000)
    expect(api.getGenieOneEvalRunProgress).toHaveBeenCalledTimes(3)
    expect(q("g1e-detail-progress-upstream")).toBeNull()
    expect(q("g1e-progress-asks")?.textContent).toBe("8 of 10 asks")
  })
})

describe("wi_m1_15 per-question table (WI-M1-15)", () => {
  it("wi_m1_15 shows each outcome, the checks, citations and a deep link in a new tab", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({ asks_failed: 0 }, { status: "succeeded" }))
    await render()
    const rows = [rowOf("q13"), rowOf("q05")]
    expect(rows.map((r) => r.querySelector("[data-testid='g1e-q-outcome']")?.textContent)).toEqual(["✓ Calculation matched", "? Not evaluable"])
    // wi_ux2_10: each outcome is the shared status pill.
    expect(rows.map((r) => r.querySelector("[data-testid='g1e-q-outcome']")?.getAttribute("data-tone"))).toEqual(["right", "neutral"])
    expect(rows.map((r) => r.querySelector("[data-testid='g1e-q-cell-rows_match'] [data-testid='g1e-outcome']")?.textContent)).toEqual(["pass", "not evaluable"])
    expect(rows[1].textContent).not.toContain("not_evaluable")
    // Parity P1 2: a query result is Genie One's own step, not a source, so q13's Cited reads – (its source link: QuestionsTable.test.tsx).
    expect(rows[0].querySelector("[data-testid='g1e-q-cited']")?.textContent).toBe("–")
    const deep = rows[0].querySelector("[data-testid='g1e-q-deep-link']") as HTMLAnchorElement
    expect(deep.href).toBe(RUN_DETAIL_EXAMPLE.questions[0].repeats[0].deep_link)
    expect(deep.target).toBe("_blank")
    expect(deep.rel).toBe("noopener noreferrer")
    // Who asked is the shell's run header now (WI-UX2-01): GenieOneEval.shell.test.tsx.
  })

  it("wi_m1_15 each check shows its reason in plain words, and an unknown code as itself", async () => {
    const [q13, q05] = RUN_DETAIL_EXAMPLE.questions
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({
      questions: [
        { ...q13, outcome: "fail", answer_outcome: "fail", checks: [
          { check_id: "rows_match", outcome: "fail", reason: "rows_differ" },
          { check_id: "citation_match", outcome: "not_evaluable", reason: "no_expected_sources" },
        ] },
        { ...q05, checks: [
          { check_id: "rows_match", outcome: "not_evaluable", reason: "repeat_error" },
          { check_id: "citation_match", outcome: "not_evaluable", reason: "a_code_from_a_newer_engine" },
        ] },
      ],
    }, { status: "partial" }))
    await render()
    const [first, second] = [rowOf("q13"), rowOf("q05")]
    const reason = (row: Element, id: string) => row.querySelector(`[data-testid='g1e-q-reason-${id}']`)?.textContent
    expect(reason(first, "rows_match")).toBe("No set of the answer's columns reproduces the reference rows")
    expect(reason(first, "citation_match")).toBe("The question has no expected sources to compare citations with")
    expect(reason(second, "rows_match")).toBe("The repeat errored before the check could run")
    expect(reason(second, "citation_match")).toBe("a_code_from_a_newer_engine")
  })

  // page_time_unknown is freshness's, which the table has no column for: QuestionDrawer.test renders it.
  it("wi_m1_15 each shown-complete not-evaluable code renders its plain words, not the code (§6.4)", async () => {
    const [q13, q05] = RUN_DETAIL_EXAMPLE.questions
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({
      questions: [
        { ...q13, checks: [
          { check_id: "rows_match", outcome: "not_evaluable", reason: "handoff_unread" },
          { check_id: "consistency", outcome: "not_evaluable", reason: "repeat_not_completed" },
        ] },
        { ...q05, checks: [
          { check_id: "rows_match", outcome: "not_evaluable", reason: "handoff_result_incomplete" },
          { check_id: "consistency", outcome: "not_evaluable", reason: "no_answer_evidence" },
        ] },
      ],
    }, { status: "succeeded" }))
    await render()
    const [first, second] = [rowOf("q13"), rowOf("q05")]
    const reason = (row: Element, id: string) => row.querySelector(`[data-testid='g1e-q-reason-${id}']`)?.textContent
    expect(reason(first, "rows_match")).toBe("The answer cites a Genie Agent, but no completed hand-off has been read, so the agent's rows are unknown")
    expect(reason(first, "consistency")).toBe("A repeat didn't finish, so there's no full answer to compare")
    expect(reason(second, "rows_match")).toBe("The Genie Agent's query is known, but its result isn't shown to be complete")
    expect(reason(second, "consistency")).toBe("A repeat has no headline value, so agreement can't be shown")
  })

  it("wi_m1_15 result_set_incomplete renders its plain words in the row check, not the code (§6.4)", async () => {
    const [q13] = RUN_DETAIL_EXAMPLE.questions
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({
      questions: [
        { ...q13, checks: [{ check_id: "rows_match", outcome: "not_evaluable", reason: "result_set_incomplete" }] },
      ],
    }, { status: "succeeded" }))
    await render()
    const row = rowOf("q13")
    expect(row.querySelector("[data-testid='g1e-q-reason-rows_match']")?.textContent)
      .toBe("Genie One's query results aren't shown to be complete, so the rows can't be checked")
    expect(row.textContent).not.toContain("result_set_incomplete")
  })

  it("wi_m1_15 a check without a reason shows no reason line", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({}, { status: "succeeded" }))
    await render()
    expect(rowOf("q13").querySelector("[data-testid^='g1e-q-reason-']")).toBeNull()
  })

  // v2 has no inline expand (ux-spec Screen 6): the Repeats column shows each repeat.
  it("wi_m1_15 the Repeats column shows each repeat, and an errored one with its code", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(RUN_DETAIL_EXAMPLE)
    await render()
    const repeats = rowOf("q05").querySelector("[data-testid='g1e-q-cell-repeats']")?.textContent
    expect(repeats).toContain("Repeat 1")
    expect(repeats).toMatch(/Repeat \d errored: timeout/)
  })

  it("wi_m1_15 a run with errored repeats shows the partial banner and marks the questions", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(RUN_DETAIL_EXAMPLE)
    await render()
    expect(q("g1e-detail-partial")?.textContent).toContain("1 of 10 repeats errored. Measures use the rest.")
    const rows = [rowOf("q13"), rowOf("q05")]
    expect(rows.map((r) => r.getAttribute("data-errored"))).toEqual([null, "true"])
    expect(rows[1].querySelector("[data-testid='g1e-q-errored']")?.textContent).toBe("1 repeat errored")
  })

  it("wi_m1_15 wi_ux2_09 a failed run says where it stopped in words, never the stored error, with the job run link", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({ error: "prepare: question set not found", asks_failed: 0, questions: [] }, { status: "failed" }))
    await render()
    const card = q("g1e-detail-failed")!
    expect(q("g1e-stop-title")?.textContent).toBe("Stopped before asking: an unexpected error. Nothing was asked.")
    expect(card.textContent).not.toContain("question set not found")
    expect(card.querySelector("a")?.getAttribute("href")).toBe(RUN_DETAIL_EXAMPLE.job_run_url)
  })

  it("wi_ux2_09 failed while asking: Stopped at n of total asks with the reason, and Run again (AC-WI-UX2-09.3)", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({ error: "ask: TimeoutError", asks_failed: 0, questions: [] }, { status: "failed" }))
    api.getGenieOneEvalRunProgress.mockResolvedValue(runProgress({ status: "failed", asks_done: 38, asks_total: 120 }))
    const runAgain = vi.fn()
    await act(async () => root.render(<RunScreen runId={RUN_ID} tab="questions" onBack={() => {}} onForbidden={vi.fn()} onRunAgain={runAgain} />))
    await settleLazyTabs()
    expect(q("g1e-stop-title")?.textContent).toBe("Stopped at 38 of 120 asks: an unexpected error (TimeoutError).")
    await act(async () => (q("g1e-stop-run-again") as HTMLButtonElement).click())
    expect(runAgain).toHaveBeenCalledWith(expect.objectContaining({ run_id: RUN_DETAIL_EXAMPLE.run.run_id }))
  })

  it("wi_m1_15 a fail outcome shows next to pass and not evaluable, with a badge per check", async () => {
    const [q13, q05] = RUN_DETAIL_EXAMPLE.questions
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({
      asks_failed: 0,
      questions: [
        q13,
        { ...q13, question_id: "q21", outcome: "fail", answer_outcome: "fail", checks: [
          { check_id: "rows_match", outcome: "fail", reason: "rows_differ" },
          { check_id: "citation_match", outcome: "pass", reason: null },
        ] },
        q05,
      ],
    }, { status: "succeeded" }))
    await render()
    const badges = (row: Element) => [
      row.querySelector("[data-testid='g1e-q-outcome']")?.textContent,
      ...[...row.querySelectorAll("[data-testid='g1e-outcome']")].map((b) => b.textContent),
    ]
    // Each row: the answer's outcome, then rows_match, then citation_match; misses sort first.
    expect(qa("g1e-q-row").map(badges)).toEqual([
      ["✕ Wrong", "fail", "pass"],
      ["? Not evaluable", "not evaluable", "not evaluable"],
      ["✓ Calculation matched", "pass", "pass"],
    ])
  })

  it("wi_m1_15 the Questions tab shows a table skeleton while the results load", async () => {
    vi.useFakeTimers()
    let resolve!: (detail: typeof RUN_DETAIL_EXAMPLE) => void
    api.getGenieOneEvalRun
      .mockResolvedValueOnce(RUNNING)
      .mockReturnValueOnce(new Promise((r) => { resolve = r }))
    api.getGenieOneEvalRunProgress.mockResolvedValue(runProgress({ status: "succeeded", phase: "publish" }))
    await render()
    expect(api.getGenieOneEvalRun).toHaveBeenCalledTimes(2)
    expect(q("g1e-detail-results-loading")).not.toBeNull()
    expect(q("g1e-detail-results-pending")).toBeNull()
    expect(qa("g1e-q-row")).toHaveLength(0)
    await act(async () => resolve(runDetail({ asks_failed: 0 }, { status: "succeeded" })))
    expect(q("g1e-detail-results-loading")).toBeNull()
    expect(qa("g1e-q-row")).toHaveLength(2)
  })

  it("wi_m1_15 a failed run with published results still shows the question table below the error card", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({ error: "grade: warehouse stopped", asks_failed: 0 }, { status: "failed" }))
    await render()
    const card = q("g1e-detail-failed")!
    expect(q("g1e-stop-title")?.textContent).toBe("Stopped while grading: an unexpected error.")
    expect(card.textContent).not.toContain("warehouse stopped")
    const table = q("g1e-q-table")!
    expect(table).not.toBeNull()
    expect(card.compareDocumentPosition(table) & Node.DOCUMENT_POSITION_FOLLOWING).toBeTruthy()
    // The default sort: not evaluable before right.
    expect(qa("g1e-q-row").map((r) => r.getAttribute("data-question-id"))).toEqual(["q05", "q13"])
  })

  it("wi_m1_15 loading shows skeletons and a failed fetch offers Try again", async () => {
    api.getGenieOneEvalRun.mockReturnValueOnce(new Promise(() => {}))
    await render()
    expect(q("g1e-detail")?.getAttribute("data-state")).toBe("loading")
    await act(async () => root.unmount())
    root = createRoot(host)
    api.getGenieOneEvalRun.mockRejectedValueOnce(new ApiError("Boom", 500)).mockResolvedValue(RUN_DETAIL_EXAMPLE)
    await render()
    expect(host.textContent).toContain("Couldn't load this run.")
    await act(async () => (q("g1e-detail-retry") as HTMLButtonElement).click())
    expect(qa("g1e-q-row")).toHaveLength(2)
  })

  it("wi_m1_15 a 403 hands off to the no-access state", async () => {
    api.getGenieOneEvalRun.mockRejectedValue(new ApiError("Forbidden", 403))
    const onForbidden = await render()
    expect(onForbidden).toHaveBeenCalled()
  })
})

describe("wi_m2_26 the Report tab in Run detail (WI-M2-26)", () => {
  it("wi_m2_26 a running run's Report tab says the report is written when the run finishes, and asks for none (AC-WI-M2-26.4)", async () => {
    vi.useFakeTimers()
    api.getGenieOneEvalRun.mockResolvedValue(RUNNING)
    api.getGenieOneEvalRunProgress.mockResolvedValue(runProgress())
    // A fetch would wait, not throw, so only the not-called assertions can catch it.
    api.getGenieOneEvalRunReport.mockReturnValue(new Promise(() => {}))
    api.listGenieOneEvalRuns.mockReturnValue(new Promise(() => {}))
    await act(async () => root.render(<RunScreen runId={RUN_ID} tab="report" onBack={() => {}} onForbidden={vi.fn()} />))
    await settleLazyTabs()
    expect(q("g1e-detail-report-pending")?.textContent).toBe("Writing the report, about 1 min. The report is written when the run finishes.")
    expect(q("g1e-detail-results-pending")).toBeNull()
    expect(api.getGenieOneEvalRunReport).not.toHaveBeenCalled()
    expect(api.listGenieOneEvalRuns).not.toHaveBeenCalled()
  })

  it("wi_m2_26 a queued run's Report tab says the report is written when the run finishes, and asks for none (AC-15)", async () => {
    vi.useFakeTimers()
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({ questions: [], asks_failed: 0 }, { status: "queued", phase: null, finished_at: null }))
    api.getGenieOneEvalRunProgress.mockResolvedValue(runProgress({ status: "queued" }))
    api.getGenieOneEvalRunReport.mockReturnValue(new Promise(() => {}))
    api.listGenieOneEvalRuns.mockReturnValue(new Promise(() => {}))
    await act(async () => root.render(<RunScreen runId={RUN_ID} tab="report" onBack={() => {}} onForbidden={vi.fn()} />))
    await settleLazyTabs()
    expect(q("g1e-detail-report-pending")?.textContent).toBe("Writing the report, about 1 min. The report is written when the run finishes.")
    expect(q("g1e-report-none")).toBeNull()
    expect(api.getGenieOneEvalRunReport).not.toHaveBeenCalled()
  })

  it("wi_m2_26 a finished run's Report tab hands the run to the report view", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(RUN_DETAIL_EXAMPLE)
    api.getGenieOneEvalRunReport.mockResolvedValue({ built: true, data: { run_id: RUN_ID, status: "partial", report: "# finance\n", report_ref: null } })
    api.listGenieOneEvalRuns.mockResolvedValue([])
    await act(async () => root.render(<RunScreen runId={RUN_ID} tab="report" onBack={() => {}} onForbidden={vi.fn()} />))
    await settleLazyTabs()
    expect(api.getGenieOneEvalRunReport).toHaveBeenCalledWith(RUN_ID)
    expect(api.listGenieOneEvalRuns).toHaveBeenCalledWith(100, RUN_DETAIL_EXAMPLE.run.question_set_ref)
    expect(q("g1e-report-text")?.querySelector("h3")?.textContent).toBe("finance")  // Below the report's h2 title
  })

  it("wi_m2_26 a run that finishes on its Report tab then loads its report (F-055 R-01 late)", async () => {
    vi.useFakeTimers()
    api.getGenieOneEvalRun.mockResolvedValueOnce(RUNNING).mockResolvedValue(RUN_DETAIL_EXAMPLE)
    api.getGenieOneEvalRunProgress
      .mockResolvedValueOnce(runProgress())
      .mockResolvedValue(runProgress({ status: "partial", phase: "publish" }))
    api.getGenieOneEvalRunReport.mockResolvedValue({ built: true, data: { run_id: RUN_ID, status: "partial", report: "# finance\n", report_ref: null } })
    api.listGenieOneEvalRuns.mockResolvedValue([])
    await act(async () => root.render(<RunScreen runId={RUN_ID} tab="report" onBack={() => {}} onForbidden={vi.fn()} />))
    await settleLazyTabs()
    expect(q("g1e-detail-report-pending")?.textContent).toBe("Writing the report, about 1 min. The report is written when the run finishes.")
    expect(api.getGenieOneEvalRunReport).not.toHaveBeenCalled()
    await advance(5_000)
    expect(q("g1e-detail-report-pending")).toBeNull()
    expect(api.getGenieOneEvalRunReport).toHaveBeenCalledTimes(1)
    expect(api.getGenieOneEvalRunReport).toHaveBeenCalledWith(RUN_ID)
    expect(q("g1e-report-text")?.querySelector("h3")?.textContent).toBe("finance")  // Below the report's h2 title
  })
})

describe("wi_m2_32 history clearing in Run detail (AC-WI-M2-32.3, 32.4, 32.5)", () => {
  const CANT_CLEAR = "The run stopped before asking anything: it couldn't clear the asking group's Genie One history. Nothing was asked."
  const HISTORY: Record<string, string> = {
    preview_off: "The run stopped before asking anything: the Genie One API preview is off, so it couldn't clear the asking group's history. A workspace admin can turn on the preview, or start the run with history clearing off.",
    run_in_progress: "The run stopped before asking anything: another run on the same identity was still running, and clearing would have deleted its conversations. Start this one again when that run finishes.",
    forbidden: CANT_CLEAR,
    // What happened and what to do
    delete_failed: "The run deletes the asking group's earlier Genie One chats before it asks, and asks only once Genie One no longer lists them. After 10 minutes Genie One still listed some (it can take several minutes to remove them), or a delete failed. Run again in a few minutes; if it stops the same way again, open the job run.",
    error: CANT_CLEAR,
  }

  for (const [reason, text] of Object.entries(HISTORY)) {
    it(`wi_m2_32 a run failed by prepare: genie_one_history ${reason} shows its ux-spec text, not the stored error`, async () => {
      const error = `prepare: genie_one_history ${reason}`
      api.getGenieOneEvalRun.mockResolvedValue(runDetail({ error, asks_failed: 0, questions: [] }, { status: "failed" }))
      await render()
      const card = q("g1e-detail-failed")!
      expect(q("g1e-detail-history-error")?.textContent).toBe(text)
      expect(card.textContent).not.toContain(error)
      expect(card.querySelector("a")?.getAttribute("href")).toBe(RUN_DETAIL_EXAMPLE.job_run_url)
    })
  }

  // Not a history stop: no reason's text, and never as stored (G-SHR-09).
  for (const [error, title] of [
    ["prepare: genie_one_history something_new", "Stopped before asking: an unexpected error. Nothing was asked."],
    ["prepare: question set not found", "Stopped before asking: an unexpected error. Nothing was asked."],
    ["ask: genie_one_history preview_off", "Stopped while asking: couldn't clear the asking group's Genie One history."],
  ]) {
    it(`wi_m2_32 wi_ux2_09 "${error}" reads in words, never as stored`, async () => {
      api.getGenieOneEvalRun.mockResolvedValue(runDetail({ error, asks_failed: 0, questions: [] }, { status: "failed" }))
      await render()
      expect(q("g1e-detail-history-error")).toBeNull()
      expect(q("g1e-stop-title")?.textContent).toBe(title)
      expect(q("g1e-detail-failed")?.textContent).not.toContain(error)
    })
  }

  // "2 questions × 2" for a 7-question version, nothing said about the 5.
  it("h1 the header counts the run's questions with units, and the version's questions prepare left out", async () => {
    const left = { awaiting_approval: 5, rejected: 0, retired: 0 }
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({ error: "prepare: genie_one_history delete_failed", asks_failed: 0, questions: [] },
      { status: "failed", questions_total: 2, repeats: 2, questions_left_out: left }))
    await renderOn("overview")  // the Summary tab carries the run's header
    expect(q("g1e-detail-size")?.textContent).toBe("2 of 7 questions × 2 repeats · 5 left out: 5 waiting for approval")
    expect(q("g1e-stop-title")?.textContent).toBe("Stopped before asking: Genie One is still removing the asking group's earlier chats. Nothing was asked.")
    expect(q("g1e-detail-history-error")?.textContent).toContain("Run again in a few minutes")
  })

  // Lane H1b (3 L3-29): a benchmark run's meta names its benchmark version as the breadcrumb does, from
  // benchmark_version alone; with no version yet, no "–" segment.
  it("h1b a benchmark run's meta reads its benchmark version, never the dataset's hash", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({}, { status: "succeeded", benchmark_version: 1, question_set_version: "0c0cf411" + "0".repeat(56) }))
    await renderOn("overview")
    expect(q("g1e-detail-version")?.textContent).toBe("benchmark v1")
  })

  it("h1b a run with no version yet shows no dash", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({}, { status: "queued", benchmark_version: null, question_set_version: null, question_set_name: "finance", questions_total: null, repeats: 2 }))
    api.getGenieOneEvalRunProgress.mockReturnValue(new Promise(() => {}))
    await renderOn("overview")
    expect(q("g1e-detail-version")).toBeNull()
    expect(q("g1e-detail-sub")?.textContent).toMatch(/^2 repeats · started by /)
  })

  it("wi_m2_32 deep_links expired on RunDetail reaches the Questions table", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({ deep_links: "expired", deep_links_expired: true }))
    await render()
    expect(q("g1e-q-deep-link")).toBeNull()
    expect(q("g1e-q-deep-link-expired")?.textContent).toBe("Genie One link expired: a later run cleared this identity's history.")
  })

  it("wi_m2_32 deep_links live on RunDetail shows Open in Genie One with no note", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({ deep_links: "live" }))
    await render()
    expect(q("g1e-q-deep-link")?.textContent).toBe("Open in Genie One")
    expect(q("g1e-q-deep-link-unknown")).toBeNull()
    expect(q("g1e-q-deep-link-expired")).toBeNull()
  })

  for (const [label, detail] of [
    ["absent, with the deprecated deep_links_expired false", runDetail({ deep_links_expired: false })],
    ["absent", RUN_DETAIL_EXAMPLE],
    ["a value the contract doesn't name", runDetail({ deep_links: "gone" as unknown as "live" })],
  ] as const) {
    it(`wi_m2_32 deep_links ${label} on RunDetail reads unknown: the link and the may-have-expired text`, async () => {
      api.getGenieOneEvalRun.mockResolvedValue(detail)
      await render()
      expect(q("g1e-q-deep-link")?.textContent).toBe("Open in Genie One")
      expect(q("g1e-q-deep-link-unknown")?.textContent).toBe(
        "This link may have expired: the run records can't show whether a later run cleared this identity's history.",
      )
      expect(q("g1e-q-deep-link-expired")).toBeNull()
    })
  }

  for (const [answers, text] of [
    [4, "4 answers cite an earlier Genie One conversation of this identity, so earlier answers may have shaped them."],
    [1, "1 answer cites an earlier Genie One conversation of this identity, so earlier answers may have shaped it."],
  ] as const) {
    it(`wi_m2_32 Summary shows the earlier-conversation line for ${answers}, and the figures don't change`, async () => {
      api.getGenieOneEvalRun.mockResolvedValue(runDetail({}, { status: "succeeded", headline: HEADLINE }))
      api.getGenieOneEvalRunScorecard.mockResolvedValue({ built: true, data: scorecard({ run_id: RUN_ID, earlier_conversation_answers: answers }) })
      await renderOn("overview")
      const figures = () => `${q("g1e-headline")?.textContent}|${q("g1e-answers")?.textContent}`
      const before = figures()
      expect(q("g1e-headline-pct")).not.toBeNull()
      expect(q("g1e-overview-earlier-conversation")?.textContent).toBe(text)
      api.getGenieOneEvalRunScorecard.mockResolvedValue({ built: true, data: scorecard({ run_id: RUN_ID }) })
      await act(async () => root.unmount())
      root = createRoot(host)
      await renderOn("overview")
      expect(q("g1e-overview-earlier-conversation")).toBeNull()
      expect(figures()).toBe(before)
    })
  }

  for (const answers of [0, undefined]) {
    it(`wi_m2_32 Summary shows no earlier-conversation line for ${answers}`, async () => {
      api.getGenieOneEvalRun.mockResolvedValue(runDetail({}, { status: "succeeded", headline: HEADLINE }))
      api.getGenieOneEvalRunScorecard.mockResolvedValue({ built: true, data: scorecard({ run_id: RUN_ID, earlier_conversation_answers: answers }) })
      await renderOn("overview")
      expect(q("g1e-summary")).not.toBeNull()
      expect(q("g1e-overview-earlier-conversation")).toBeNull()
    })
  }
})

describe("wi_ux2_10 each run tab has its own header (AC-WI-UX2-10.5, the frames)", () => {
  async function renderTab(tab: "overview" | "questions" | "recommendations" | "report") {
    await act(async () => root.render(<RunScreen runId={RUN_ID} tab={tab} onBack={() => {}} onForbidden={vi.fn()} />))
    await settleLazyTabs()
  }

  it.each([["questions", "Questions"], ["recommendations", "Fixes"], ["report", "Report"]] as const)(
    "wi_ux2_10 the %s tab's H1 is %s, without the run's status, subtitle or actions",
    async (tab, title) => {
      await renderTab(tab)
      expect(q("g1e-detail-title")?.textContent).toBe(title)
      expect(q("g1e-run-status")).toBeNull()
      expect(q("g1e-detail-sub")).toBeNull()
      expect(q("g1e-detail-set-baseline")).toBeNull()
      expect(q("g1e-detail-export")).toBeNull()
    },
  )

  it("wi_ux2_10 the Summary tab carries the run's header: its name, a status pill, the subtitle and the actions", async () => {
    await renderTab("overview")
    expect(q("g1e-detail-title")?.textContent).toMatch(/^Run of /)
    const pill = q("g1e-run-status")!
    expect(pill.getAttribute("data-status")).toBe("succeeded")
    expect(pill.getAttribute("data-tone")).toBe("right")
    expect(pill.classList).toContain("rounded-full")
    expect(q("g1e-detail-sub")).not.toBeNull()
    expect(q("g1e-detail-export")).not.toBeNull()
  })
})
