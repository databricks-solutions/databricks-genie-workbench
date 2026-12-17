// @vitest-environment jsdom
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { ApiError } from "@/lib/api"
import { FIX_WITHHELD_TEXT, WITHHELD_PLACEHOLDER, formatAbsolute } from "@/lib/genie-one-eval"
import type { Recommendation, RunComparison, RunReport, RunSummary } from "@/types"
import { RUN_SUMMARY_EXAMPLE, recommendation, runDetail } from "./fixtures"

const api = vi.hoisted(() => ({
  getGenieOneEvalRunReport: vi.fn(),
  compareGenieOneEvalRuns: vi.fn(),
  listGenieOneEvalRuns: vi.fn(),
  getGenieOneEvalRun: vi.fn(),
  listGenieOneEvalRunRecommendations: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { ReportTab } from "./ReportTab"

// Fixtures from api/openapi.yaml 1.7: getRunReport and compareRuns examples.
const THIS_ID = "7c9e6679-7425-40de-944b-e07fc1f90ae7"
const PREV_ID = "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b"
const SET_REF = "main.genie_one_eval.dataset_finance_revenue"
const SET_VERSION = "b5bb9d8014a0f9b1d61e21e796d78dccdf1352f23cd32812f4850b878ae4944c"

function summary(overrides: Partial<RunSummary> = {}): RunSummary {
  return {
    ...RUN_SUMMARY_EXAMPLE,
    run_id: THIS_ID,
    question_set_ref: SET_REF,
    question_set_name: "finance-revenue",
    question_set_version: SET_VERSION,
    started_at: "2026-11-05T10:00:00Z",
    finished_at: "2026-11-05T10:09:30Z",
    ...overrides,
  }
}
const THIS_RUN = summary()
const PREV_RUN = summary({ run_id: PREV_ID, started_at: "2026-10-29T10:00:00Z", finished_at: "2026-10-29T10:09:00Z" })

const REPORT_TEXT = "# finance-revenue, run of 5 Nov\n\nAnswer accuracy 95% (40 of 42 evaluable)\n\nEvery diagnosis is provisional.\n"
/** REPORT_TEXT as the page shows it: rendered, each block on its line, no Markdown left. */
const REPORT_SHOWN = "finance-revenue, run of 5 Nov\nAnswer accuracy 95% (40 of 42 evaluable)\nEvery diagnosis is provisional."
const REPORT_EXAMPLE: RunReport = {
  run_id: THIS_ID,
  status: "succeeded",
  report: REPORT_TEXT,
  report_ref: `/Volumes/main/genie_one_eval/raw/${THIS_ID}/report.md`,
}
const COMPARISON_EXAMPLE: RunComparison = {
  run_id: THIS_ID,
  with_run_id: PREV_ID,
  question_set_ref: SET_REF,
  question_set_version: SET_VERSION,
  measures: [
    { id: "answer_accuracy", label: "Answer accuracy", run: { value: 0.952, evaluable: 42, total: 42 }, with: { value: 0.905, evaluable: 40, total: 42 }, delta_pts: 4.7 },
    { id: "conversation_quality", label: "Conversation quality", run: { value: null, evaluable: 0, total: 42 }, with: { value: null, evaluable: 0, total: 42 }, delta_pts: null },
  ],
  questions: [
    { question_id: "q-07", question: "Top 5 regions by bookings?", run_outcome: "pass", with_outcome: "fail", change: "flipped_to_pass" },
    { question_id: "q-19", question: "Churn rate last month?", run_outcome: "fail", with_outcome: "pass", change: "flipped_to_fail" },
  ],
}
/** The example plus a fall, a zero move, and questions that didn't flip. */
const COMPARISON_WIDE: RunComparison = {
  ...COMPARISON_EXAMPLE,
  measures: [
    ...COMPARISON_EXAMPLE.measures,
    { id: "source_quality", label: "Source quality", run: { value: 0.5, evaluable: 30, total: 42 }, with: { value: 0.52, evaluable: 31, total: 42 }, delta_pts: -2.0 },
    { id: "consistency", label: "Consistency", run: { value: 0.8, evaluable: 42, total: 42 }, with: { value: 0.8, evaluable: 42, total: 42 }, delta_pts: 0 },
  ],
  questions: [
    ...COMPARISON_EXAMPLE.questions,
    { question_id: "q-20", question: "Bookings by quarter?", run_outcome: "fail", with_outcome: "pass", change: "flipped_to_fail" },
    { question_id: "q-21", question: "Pipeline by stage?", run_outcome: "fail", with_outcome: "pass", change: "flipped_to_fail" },
    { question_id: "q-02", question: "Revenue last year?", run_outcome: "pass", with_outcome: "pass", change: "unchanged" },
    { question_id: "q-03", question: "Margin by product?", run_outcome: "not_evaluable", with_outcome: "pass", change: "coverage_changed" },
  ],
}

let host: HTMLDivElement
let root: Root
let writeText: ReturnType<typeof vi.fn>
let createObjectURL: ReturnType<typeof vi.fn>
let revokeObjectURL: ReturnType<typeof vi.fn>
let clicked: { href: string; download: string }[]

beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  api.getGenieOneEvalRunReport.mockResolvedValue({ built: true, data: REPORT_EXAMPLE })
  api.listGenieOneEvalRuns.mockResolvedValue([THIS_RUN, PREV_RUN])
  api.compareGenieOneEvalRuns.mockResolvedValue({ built: true, data: COMPARISON_EXAMPLE })
  api.getGenieOneEvalRun.mockReturnValue(new Promise(() => {}))
  api.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: true, data: { run_id: THIS_ID, status: "succeeded", ready: true, groups: [] } })
  writeText = vi.fn().mockResolvedValue(undefined)
  Object.defineProperty(navigator, "clipboard", { value: { writeText }, configurable: true })
  createObjectURL = vi.fn(() => "blob:report-1")
  revokeObjectURL = vi.fn()
  Object.assign(URL, { createObjectURL, revokeObjectURL })
  clicked = []
  vi.spyOn(HTMLAnchorElement.prototype, "click").mockImplementation(function (this: HTMLAnchorElement) {
    clicked.push({ href: this.getAttribute("href") ?? "", download: this.download })
  })
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
  vi.restoreAllMocks()
})

async function flush() {
  for (let i = 0; i < 3; i++) await act(async () => { await Promise.resolve() })
}
async function render(run: RunSummary = THIS_RUN, onForbidden = vi.fn()) {
  await act(async () => root.render(<ReportTab run={run} onForbidden={onForbidden} />))
  await flush()
  return onForbidden
}
async function click(testId: string) {
  const el = q(testId) as HTMLButtonElement | null
  expect(el, testId).not.toBeNull()
  await act(async () => { el!.click() })
  await flush()
}
const q = (testId: string) => host.querySelector(`[data-testid="${testId}"]`)
const qa = (testId: string) => [...host.querySelectorAll(`[data-testid="${testId}"]`)]
const text = (testId: string) => q(testId)?.textContent ?? null
const compareButton = () => q("g1e-report-compare") as HTMLButtonElement
function readBlob(blob: Blob): Promise<string> {
  return new Promise((resolve, reject) => {
    const reader = new FileReader()
    reader.onload = () => resolve(reader.result as string)
    reader.onerror = () => reject(reader.error)
    reader.readAsText(blob)
  })
}

describe("Report retest evidence", () => {
  const rec = recommendation({ recommendation_id: "rec-1", run_id: PREV_ID, fix_state: "verified", verification: {
    before_run_id: PREV_ID, retest_run_id: THIS_ID, improved: 6, regressed: 0, changed: 6, p_value: 0.02,
    must_never_break: "checked", must_never_break_breaks: [], result: "verified", verified_at: "2026-11-05T10:09:30Z",
    detail: {
      direct: { schema_version: 1, kind: "agent_calculation", recovered: 0, still_missing: 6, excluded: 0, reason: null },
      control: { read: 6, recovered: 0, not_recovered: 6, p_value: 0.02 }, fix: { read: 6 },
      held_out: { read: 0, now_pass: 0 }, inferred: { count: 0 }, repeatability: { count: 0 },
    },
  } })
  const retest = summary({ retest_of: ["rec-1"], retest_before_run_id: PREV_ID })
  const load = (recommendations: Recommendation[], source = PREV_ID) => {
    api.listGenieOneEvalRunRecommendations.mockImplementation(async (run_id: string) => ({
      built: true, data: { run_id, status: "succeeded", ready: true, groups: run_id === source
        ? [{ owner_role: "curator", owner_ref: "owner", levers: [{ lever: "page", recommendations }] }] : [] },
    }))
  }

  it("carries the exact pair through screen, print, Copy and Markdown, with protected failures first", async () => {
    const broken = { ...rec, recommendation_id: "broken", fix_state: "regressed" as const, verification: {
      ...rec.verification!, result: "regressed" as const, must_never_break_breaks: ["private-question"], detail: null,
    } }
    load([rec, broken])
    await render({ ...retest, retest_of: ["rec-1", "broken"] })
    expect(api.listGenieOneEvalRunRecommendations).toHaveBeenCalledWith(PREV_ID, THIS_ID)
    await click("g1e-report-copy")
    await click("g1e-report-download")
    await click("g1e-report-download-md")
    const copied = writeText.mock.calls[0][0] as string
    expect(copied).toBe(await readBlob(createObjectURL.mock.calls[0][0] as Blob))
    expect(copied.endsWith(REPORT_TEXT)).toBe(true)
    for (const output of [host.querySelector("[data-print-root]")!.textContent!, copied]) {
      expect(output).toContain("Calculation and final answer: 0 matched, 6 still wrong.")
      expect(output).toContain("Answer impact: Verified · 6 of 6 comparable answers")
      expect(output).toContain("1 must-never-break question now fails")
      expect(output.indexOf("1 must-never-break question now fails")).toBeLessThan(output.indexOf("Calculation and final answer"))
      expect(output).not.toContain("private-question")
    }
  })

  it.each([
    ["newer pair", [{ ...rec, verification: { ...rec.verification!, retest_run_id: "other" } }]],
    ["reapplied", [{ ...rec, applied: { applied_at: "2026-11-06T01:00:00Z", applied_by: "owner", before_run_id: PREV_ID } }]],
    ["duplicate", [rec, rec]],
    ["missing", []],
  ] as const)("doesn't borrow an answer or direct result from a %s recommendation", async (_, records) => {
    load([...records])
    await render(retest)
    await click("g1e-report-copy")
    for (const output of [host.textContent, writeText.mock.calls[0][0]]) {
      expect(output).toContain("Direct check unavailable")
      expect(output).not.toMatch(/Verified|6 still wrong/)
    }
  })

  it("exports only answer impact when the before run was chosen separately", async () => {
    const compared = { ...rec, run_id: "origin",
      applied: { before_run_id: PREV_ID, applied_at: "2025-11-05T09:00:00Z", applied_by: "owner" },
      verification: { ...rec.verification!, detail: { ...rec.verification!.detail!, direct: null } } }
    api.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: true, data: {
      run_id: PREV_ID, status: "succeeded", ready: true, groups: [], compared_fixes: [compared],
    } })
    await render(retest)
    await click("g1e-report-copy")
    for (const output of [host.textContent, writeText.mock.calls[0][0]]) {
      expect(output).toContain("Answer impact: Verified · 6 of 6 comparable answers")
      expect(output).toContain("Direct check unavailable")
      expect(output).not.toContain("6 still wrong")
    }
  })

  it("shows the authorized result on its originating run, without disclosing a withheld fix", async () => {
    const visible = { ...rec, run_id: THIS_ID, verification: { ...rec.verification!, before_run_id: THIS_ID, retest_run_id: "later" } }
    load([{ ...visible, recommendation_id: "private-id", proposed_content: WITHHELD_PLACEHOLDER,
      target_ref: "table:private-target", owner_ref: "private-owner" }, visible], THIS_ID)
    await render()
    await click("g1e-report-copy")
    for (const output of [host.textContent, writeText.mock.calls[0][0] as string]) {
      expect(output).toContain(FIX_WITHHELD_TEXT)
      expect(output.match(/6 still wrong/g)).toHaveLength(1)
      expect(output.match(/Answer impact: Verified/g)).toHaveLength(1)
      expect(output).not.toContain("private-")
    }
  })

  it("never exports a previous report while switching to another retest", async () => {
    load([rec])
    await render(retest)
    api.getGenieOneEvalRunReport.mockReturnValue(new Promise(() => {}))
    await render({ ...retest, run_id: "other-retest" })
    expect(q("g1e-report-copy")).toBeNull()
    expect(q("g1e-report-body")).toBeNull()
  })
})

describe("wi_m2_26 Report tab: the report (AC-09, AC-WI-M2-26.1)", () => {
  it("wi_m2_26 requests the run's report and renders it in the page, never as its source (AC-WI-M2-26.1 amended, AC-WI-UX2-09.5)", async () => {
    await render()
    expect(api.getGenieOneEvalRunReport).toHaveBeenCalledWith(THIS_ID)
    const shown = q("g1e-report-text")!
    expect(shown.tagName).not.toBe("PRE")
    // The report's "#" sits below its h2 title; no second h1 on the page.
    expect(shown.querySelector("h1")).toBeNull()
    expect(shown.querySelector("h3")?.textContent).toBe("finance-revenue, run of 5 Nov")
    expect(shown.textContent?.trim()).toBe(REPORT_SHOWN)
    expect(shown.textContent).not.toMatch(/^#|\*\*/m)
  })

  it("wi_m2_26 a report holding <b> and <script> adds no element", async () => {
    const hostile = "# Run\n<b>bold</b> <script>window.__g1eInjected = 1</script><img src=x onerror=alert(1)>"
    api.getGenieOneEvalRunReport.mockResolvedValue({ built: true, data: { ...REPORT_EXAMPLE, report: hostile } })
    await render()
    expect(q("g1e-report-text")?.querySelector("h3")?.textContent).toBe("Run")
    expect(host.querySelector("b, script, img")).toBeNull()
    expect((window as { __g1eInjected?: number }).__g1eInjected).toBeUndefined()
  })

  it("qualifies a historical retest on screen and in exports without rewriting the original report", async () => {
    const original = `${REPORT_TEXT}\n| Measure | Result | Evaluable |\n|---|---|---|\n| Fix confidence | 100% | 1 of 1 evaluable |\n`
    api.getGenieOneEvalRunReport.mockResolvedValue({ built: true, data: { ...REPORT_EXAMPLE, report: original } })
    await render(summary({ retest_of: ["rec-1"] }))
    await click("g1e-report-copy")
    await click("g1e-report-download")
    await click("g1e-report-download-md")
    const copied = writeText.mock.calls[0][0] as string
    expect(copied).toBe(await readBlob(createObjectURL.mock.calls[0][0] as Blob))
    expect(copied.endsWith(original)).toBe(true)
    for (const output of [text("g1e-report-body"), copied]) {
      expect(output).toContain("Answer impact: this retest covers selected questions")
      expect(output).toContain("Better answers don't prove a particular change worked.")
      expect(output).toContain("Held-out results show this run only, not improvement.")
      expect(output).toContain("share of diagnosed questions with a Likely suggestion, not the probability")
    }
    expect(api.compareGenieOneEvalRuns).not.toHaveBeenCalled()
  })

  it("doesn't repeat explanations already in the published report", async () => {
    const report = `${REPORT_TEXT}\n| Fix confidence | 100% | 1 of 1 evaluable |\n\n` +
      "Fix confidence: the share of diagnosed questions with a Likely suggestion, not the probability that a fix will work.\n\n" +
      "Answer impact: this retest covers selected questions, not the full benchmark. Better answers don't prove a particular change worked. Held-out results show this run only, not improvement.\n"
    api.getGenieOneEvalRunReport.mockResolvedValue({ built: true, data: { ...REPORT_EXAMPLE, report } })
    await render(summary({ retest_of: ["rec-1"] }))
    await click("g1e-report-copy")
    for (const output of [text("g1e-report-body")!, writeText.mock.calls[0][0] as string]) {
      expect(output.match(/Answer impact:/g)).toHaveLength(1)
      expect(output.match(/Fix confidence:/g)).toHaveLength(1)
    }
  })

  it("wi_m2_26 Download .md and Copy carry one payload: the report's lead, then the report as the API sent it", async () => {
    await render()
    await click("g1e-report-download")
    await click("g1e-report-download-md")
    expect(createObjectURL).toHaveBeenCalledTimes(1)
    const blob = createObjectURL.mock.calls[0][0] as Blob
    expect(blob.type).toBe("text/markdown")
    expect(clicked).toEqual([{ href: "blob:report-1", download: "report-7c9e6679.md" }])
    expect(text("g1e-report-download-status")).toBe("Download started")
    expect(revokeObjectURL).toHaveBeenCalledWith("blob:report-1")
    await click("g1e-report-copy")
    expect(writeText).toHaveBeenCalledTimes(1)
    const copied = writeText.mock.calls[0][0] as string
    const downloaded = await readBlob(blob)
    expect(downloaded.startsWith("# Genie One in finance-revenue · 5 Nov 2026\n")).toBe(true)
    expect(downloaded.endsWith(`\n${REPORT_TEXT}`)).toBe(true)
    expect(copied).toBe(downloaded)
    expect(text("g1e-report-copy")).toBe("Copied")
  })
})

describe("wi_m2_26 Report tab: Running and Finished, no report (AC-15, ux-spec Report tab)", () => {
  const NONE = "No report was written for this run."
  const PENDING = "Writing the report, about 1 min. The report is written when the run finishes."
  const nullReport = (status: RunReport["status"]) => ({ built: true, data: { ...REPORT_EXAMPLE, status, report: null, report_ref: null } })
  const controls = () => ({
    download: q("g1e-report-download") != null,
    copy: q("g1e-report-copy") != null,
    compare: q("g1e-report-compare") != null,
  })

  it.each(["queued", "running"] as const)("wi_m2_26 no-report %s: the Running sentence only, and no control", async (status) => {
    api.getGenieOneEvalRunReport.mockResolvedValue(nullReport(status))
    await render(summary({ status, finished_at: null }))
    expect(text("g1e-report-pending")).toBe(PENDING)
    expect(q("g1e-report-none")).toBeNull()
    expect(controls()).toEqual({ download: false, copy: false, compare: false })
  })

  it.each(["succeeded", "partial"] as const)("wi_m2_26 no-report %s: says no report was written, keeps Compare, no Download or Copy", async (status) => {
    api.getGenieOneEvalRunReport.mockResolvedValue(nullReport(status))
    await render(summary({ status }))
    expect(q("g1e-report")?.getAttribute("data-state")).toBe("no_report")
    expect(text("g1e-report-none")).toBe(NONE)
    expect(q("g1e-report-pending")).toBeNull()
    expect(q("g1e-report-text")).toBeNull()
    expect(controls()).toEqual({ download: false, copy: false, compare: true })
    expect(compareButton().disabled).toBe(false)
    await click("g1e-report-compare")
    expect(api.compareGenieOneEvalRuns).toHaveBeenCalledWith(THIS_ID, PREV_ID)
    expect(host.textContent).toContain("Answer accuracy")
  })

  it("wi_m3_22_5 a withheld report says why in plain words, never that no report was written, and offers no download", async () => {
    api.getGenieOneEvalRunReport.mockResolvedValue({ built: true, data: { ...REPORT_EXAMPLE, status: "succeeded", report: null, report_ref: null, withheld: true } })
    await render(summary({ status: "succeeded" }))
    expect(q("g1e-report")?.getAttribute("data-state")).toBe("withheld")
    expect(text("g1e-report-withheld")).toMatch(/can't read/)
    expect(q("g1e-report-none")).toBeNull()
    expect(controls()).toMatchObject({ download: false, copy: false })
  })

  it("wi_m2_26 no-report succeeded with no earlier run: Compare is disabled with its usual tooltip", async () => {
    api.getGenieOneEvalRunReport.mockResolvedValue(nullReport("succeeded"))
    api.listGenieOneEvalRuns.mockResolvedValue([THIS_RUN])
    await render()
    expect(text("g1e-report-none")).toBe(NONE)
    expect(compareButton().disabled).toBe(true)
    expect(q("g1e-report-compare-wrap")?.getAttribute("title")).toBe("No earlier run of this question set")
    expect(api.compareGenieOneEvalRuns).not.toHaveBeenCalled()
  })

  it.each(["failed", "cancelled"] as const)("wi_m2_26 no-report %s: says no report was written, and shows no Download, Copy or Compare", async (status) => {
    api.getGenieOneEvalRunReport.mockResolvedValue(nullReport(status))
    await render(summary({ status }))
    expect(text("g1e-report-none")).toBe(NONE)
    expect(q("g1e-report-pending")).toBeNull()
    expect(controls()).toEqual({ download: false, copy: false, compare: false })
    expect(api.compareGenieOneEvalRuns).not.toHaveBeenCalled()
  })

  it("wi_m2_26 no-report with a report: the text, Download .md, Copy and Compare, and neither null-report sentence", async () => {
    await render()
    expect(text("g1e-report-text")?.trim()).toBe(REPORT_SHOWN)
    expect(controls()).toEqual({ download: true, copy: true, compare: true })
    expect(text("g1e-report-download")).toBe("Download ▾")
    expect(text("g1e-report-copy")).toBe("Copy")
    expect(q("g1e-report-none")).toBeNull()
    expect(q("g1e-report-pending")).toBeNull()
  })
})

describe("wi_m2_26 Report tab: states (AC-12, ux-spec Report tab)", () => {
  it("wi_m2_26 Loading shows a text skeleton", async () => {
    api.getGenieOneEvalRunReport.mockReturnValue(new Promise(() => {}))
    await render()
    expect(q("g1e-report")?.getAttribute("data-state")).toBe("loading")
    expect(q("g1e-report-loading")).not.toBeNull()
    expect(q("g1e-report-text")).toBeNull()
  })

  it("wi_m2_26 Running: a null report shows the pending text", async () => {
    api.getGenieOneEvalRunReport.mockResolvedValue({ built: true, data: { ...REPORT_EXAMPLE, status: "running", report: null, report_ref: null } })
    await render(summary({ status: "running", finished_at: null }))
    expect(text("g1e-report-pending")).toBe("Writing the report, about 1 min. The report is written when the run finishes.")
    expect(q("g1e-report-text")).toBeNull()
  })

  it("wi_m2_26 Failed: the error card with its message, and Try again refetches", async () => {
    api.getGenieOneEvalRunReport
      .mockRejectedValueOnce(new ApiError("Request timed out. Please try again.", 408))
      .mockResolvedValue({ built: true, data: REPORT_EXAMPLE })
    await render()
    expect(q("g1e-report-error")?.textContent).toContain("Couldn't load the report.")
    expect(text("g1e-report-error-detail")).toBe("Request timed out. Please try again.")
    await click("g1e-report-retry")
    expect(api.getGenieOneEvalRunReport).toHaveBeenCalledTimes(2)
    expect(text("g1e-report-text")?.trim()).toBe(REPORT_SHOWN)
  })

  it("wi_m2_26 502 shows the Upstream state, and its retry refetches", async () => {
    api.getGenieOneEvalRunReport
      .mockRejectedValueOnce(new ApiError("Reading the report from the volume failed", 502))
      .mockResolvedValue({ built: true, data: REPORT_EXAMPLE })
    await render()
    expect(q("g1e-report-error")).toBeNull()
    expect(text("g1e-report-upstream-detail")).toBe("Reading the report from the volume failed")
    await click("g1e-report-upstream-retry")
    expect(api.getGenieOneEvalRunReport).toHaveBeenCalledTimes(2)
    expect(text("g1e-report-text")?.trim()).toBe(REPORT_SHOWN)
  })

  it("wi_m2_26 501 shows that the report isn't in this version yet", async () => {
    api.getGenieOneEvalRunReport.mockResolvedValue({ built: false, detail: "Not built yet" })
    await render()
    expect(text("g1e-report-not-built")).toBe("The report isn't in this version yet.")
  })

  it("wi_m2_26 403 on the report calls onForbidden", async () => {
    api.getGenieOneEvalRunReport.mockRejectedValue(new ApiError("Forbidden", 403))
    const onForbidden = await render()
    expect(onForbidden).toHaveBeenCalled()
  })
})

describe("wi_m2_26 Report tab: compare (AC-10, AC-WI-M2-26.2)", () => {
  it("wi_m2_26 looks for the previous run with limit=100 and the run's question_set_ref (AC-WI-M2-26.2, architect 7154cc65)", async () => {
    await render()
    expect(api.listGenieOneEvalRuns).toHaveBeenCalledTimes(1)
    expect(api.listGenieOneEvalRuns).toHaveBeenCalledWith(100, SET_REF)
    expect(compareButton().disabled).toBe(false)
    expect(api.compareGenieOneEvalRuns).not.toHaveBeenCalled()
  })

  it("wi_m2_26 an older run opened from the Runs list finds its own predecessor past newer runs (Q-03, ux-spec J7)", async () => {
    // Newest first, as GET /runs answers: two later runs, then this one, then its predecessor and an older one.
    const OLDER_ID = "0b1c2d3e-4f5a-4b6c-8d7e-9f0a1b2c3d4e"
    const list = [
      summary({ run_id: "11111111-1111-4111-8111-111111111111", started_at: "2026-11-12T10:00:00Z" }),
      summary({ run_id: "22222222-2222-4222-8222-222222222222", started_at: "2026-11-08T10:00:00Z" }),
      THIS_RUN,
      PREV_RUN,
      summary({ run_id: OLDER_ID, started_at: "2026-10-20T10:00:00Z" }),
    ]
    api.listGenieOneEvalRuns.mockResolvedValue(list)
    await render()
    expect(compareButton().disabled).toBe(false)
    await click("g1e-report-compare")
    expect(api.compareGenieOneEvalRuns).toHaveBeenCalledWith(THIS_ID, PREV_ID)
  })

  it("wi_m2_26 Compare with previous requests compare with the earlier run's id and shows the deltas", async () => {
    await render()
    await click("g1e-report-compare")
    expect(api.compareGenieOneEvalRuns).toHaveBeenCalledTimes(1)
    expect(api.compareGenieOneEvalRuns).toHaveBeenCalledWith(THIS_ID, PREV_ID)
    expect(text("g1e-compare-heading")).toBe(`Compared with run of ${formatAbsolute(PREV_RUN.started_at)}`)
    const rows = qa("g1e-compare-measure")
    expect(rows).toHaveLength(1)
    expect(rows[0].textContent).toContain("Answer accuracy")
    expect(rows[0].querySelector('[data-testid="g1e-compare-measure-delta"]')?.textContent).toBe("+4.7 pts")
    expect(rows[0].querySelector('[data-testid="g1e-compare-measure-coverage"]')?.textContent).toBe("(42 of 42 vs 40 of 42 evaluable)")
    expect(text("g1e-compare-flipped-pass-count")).toBe("1 question")
    expect(qa("g1e-compare-flipped-pass-question").map((e) => e.textContent)).toEqual(["Top 5 regions by bookings?"])
    expect(text("g1e-compare-flipped-fail-count")).toBe("1 question")
    expect(qa("g1e-compare-flipped-fail-question").map((e) => e.textContent)).toEqual(["Churn rate last month?"])
  })

  it("wi_m2_26 deltas only: no null-delta or zero-delta measure, no question that didn't flip", async () => {
    api.compareGenieOneEvalRuns.mockResolvedValue({ built: true, data: COMPARISON_WIDE })
    await render()
    await click("g1e-report-compare")
    expect(qa("g1e-compare-measure").map((e) => e.getAttribute("data-measure"))).toEqual(["answer_accuracy", "source_quality"])
    expect(q("g1e-compare")?.textContent).not.toContain("Conversation quality")
    expect(q("g1e-compare")?.textContent).not.toContain("Consistency")
    expect(qa("g1e-compare-measure-delta").map((e) => e.textContent)).toEqual(["+4.7 pts", "−2 pts"])
    expect(text("g1e-compare-flipped-fail-count")).toBe("3 questions")
    const shown = [...qa("g1e-compare-flipped-pass-question"), ...qa("g1e-compare-flipped-fail-question")].map((e) => e.textContent)
    expect(shown).toEqual(["Top 5 regions by bookings?", "Churn rate last month?", "Bookings by quarter?", "Pipeline by stage?"])
    expect(q("g1e-compare")?.textContent).not.toContain("Revenue last year?")
    expect(q("g1e-compare")?.textContent).not.toContain("Margin by product?")
  })

  it("wi_m2_26 Partial: the report keeps its own note and compare skips measures with no evaluable coverage", async () => {
    const partialReport = `${REPORT_TEXT}\n2 of 84 repeats errored. Measures use the rest.\n`
    api.getGenieOneEvalRunReport.mockResolvedValue({ built: true, data: { ...REPORT_EXAMPLE, status: "partial", report: partialReport } })
    await render(summary({ status: "partial" }))
    expect(text("g1e-report-text")?.trim()).toBe(`${REPORT_SHOWN}\n2 of 84 repeats errored. Measures use the rest.`)
    // A partial run is marked "partial" in the title.
    expect(text("g1e-report-title")).toBe("Genie One in finance-revenue · 5 Nov 2026partial: Some repeats errored. The figure covers what was answered.")
    expect(q("g1e-report-title")?.querySelector("[data-testid='g1e-report-partial']")).not.toBeNull()
    await click("g1e-report-compare")
    expect(qa("g1e-compare-measure").map((e) => e.getAttribute("data-measure"))).toEqual(["answer_accuracy"])
    expect(q("g1e-compare")?.textContent).not.toContain("Conversation quality")
  })

  it("wi_m2_26 nothing moved and nothing flipped says so", async () => {
    api.compareGenieOneEvalRuns.mockResolvedValue({
      built: true,
      data: {
        ...COMPARISON_WIDE,
        measures: COMPARISON_WIDE.measures.filter((m) => m.delta_pts == null || m.delta_pts === 0),
        questions: COMPARISON_WIDE.questions.filter((x) => x.change === "unchanged" || x.change === "coverage_changed"),
      },
    })
    await render()
    await click("g1e-report-compare")
    expect(text("g1e-compare-nothing")).toBe("No measure moved and no question flipped.")
    expect(qa("g1e-compare-measure")).toHaveLength(0)
  })

  it("wi_m2_26 a compare 409 shows its detail", async () => {
    const detail = "These runs used different question sets or versions, so they can't be compared"
    // As the real client builds it: the message and the parsed body (api.ts).
    api.compareGenieOneEvalRuns.mockRejectedValue(new ApiError(detail, 409, null, { detail }))
    await render()
    await click("g1e-report-compare")
    expect(text("g1e-compare-conflict")).toBe(detail)
    expect(q("g1e-compare-retry")).toBeNull()
  })

  it("wi_m2_26 a compare 501 says comparison isn't in this version yet", async () => {
    api.compareGenieOneEvalRuns.mockResolvedValue({ built: false, detail: "Not built yet" })
    await render()
    await click("g1e-report-compare")
    expect(text("g1e-compare-not-built")).toBe("Comparison isn't in this version yet.")
  })

  it("wi_m2_26 a failed compare shows Couldn't compare the runs. and Try again asks again", async () => {
    api.compareGenieOneEvalRuns
      .mockRejectedValueOnce(new ApiError("Request timed out. Please try again.", 408))
      .mockResolvedValue({ built: true, data: COMPARISON_EXAMPLE })
    await render()
    await click("g1e-report-compare")
    expect(q("g1e-compare-error")?.textContent).toContain("Couldn't compare the runs.")
    await click("g1e-compare-retry")
    expect(api.compareGenieOneEvalRuns).toHaveBeenCalledTimes(2)
    expect(api.compareGenieOneEvalRuns).toHaveBeenLastCalledWith(THIS_ID, PREV_ID)
    expect(qa("g1e-compare-measure")).toHaveLength(1)
  })

  it("wi_m2_26 a compare 403 calls onForbidden", async () => {
    api.compareGenieOneEvalRuns.mockRejectedValue(new ApiError("Forbidden", 403))
    const onForbidden = await render()
    await click("g1e-report-compare")
    expect(onForbidden).toHaveBeenCalled()
  })
})

describe("wi_m2_26 Report tab: no earlier run (AC-11, AC-WI-M2-26.3)", () => {
  it("wi_m2_26 Empty: no earlier run disables Compare with the tooltip, and no compare is requested", async () => {
    api.listGenieOneEvalRuns.mockResolvedValue([THIS_RUN])
    await render()
    const button = compareButton()
    expect(button.disabled).toBe(true)
    expect(button.title).toBe("No earlier run of this question set")
    await click("g1e-report-download")
    await click("g1e-report-copy")
    await click("g1e-report-compare")
    expect(q("g1e-compare")).toBeNull()
    expect(api.compareGenieOneEvalRuns).not.toHaveBeenCalled()
  })

  it.each<[string, Partial<RunSummary>]>([
    ["failed", { status: "failed" }],
    ["cancelled", { status: "cancelled" }],
    ["running", { status: "running", finished_at: null }],
    ["a different question_set_name (another YAML version)", { question_set_name: "finance-revenue (v1a2b3c4d)" }],
    ["started after this run", { started_at: "2026-11-06T10:00:00Z" }],
    ["a retest (it asked only its fixes' questions)", { retest_of: ["rec-1"] }],
    ["answered as another identity", { eval_identity: "eval_sp", eval_principal: "eval-sp-fixture" }],
    ["answered as an unknown identity", { eval_identity: null }],
  ])("wi_m2_26 an earlier run that is %s isn't the previous run", async (_name, overrides) => {
    api.listGenieOneEvalRuns.mockResolvedValue([THIS_RUN, { ...PREV_RUN, ...overrides }])
    await render()
    expect(compareButton().disabled).toBe(true)
    expect(compareButton().title).toBe("No earlier run of this question set")
    await click("g1e-report-compare")
    expect(api.compareGenieOneEvalRuns).not.toHaveBeenCalled()
  })

  it("wi_ux2_08 a retest has no previous run: its figures cover only its fixes' questions", async () => {
    api.listGenieOneEvalRuns.mockResolvedValue([THIS_RUN, PREV_RUN])
    await render(summary({ retest_of: ["rec-1"] }))
    expect(compareButton().disabled).toBe(true)
    expect(compareButton().title).toBe("No earlier run of this question set")
    expect(api.listGenieOneEvalRuns).not.toHaveBeenCalled()
  })

  it("keeps the report usable and explains a pending or failed comparison lookup beside the button", async () => {
    let fail!: (error: Error) => void
    api.listGenieOneEvalRuns.mockReturnValueOnce(new Promise((_, reject) => { fail = reject }))
    await render()
    expect(text("g1e-report-text")?.trim()).toBe(REPORT_SHOWN)
    expect(compareButton().getAttribute("aria-busy")).toBe("true")
    expect(q("g1e-report-compare-wrap")?.querySelector("[role='status']")?.textContent).toBe("Looking for an earlier run…")
    await act(async () => fail(new ApiError("Missing", 404)))
    expect(compareButton().disabled).toBe(true)
    expect(text("g1e-report-compare-wrap")).toContain("Couldn't look for an earlier run.")
    expect(api.getGenieOneEvalRunReport).toHaveBeenCalledTimes(1)
    expect(api.compareGenieOneEvalRuns).not.toHaveBeenCalled()
  })

  it("wi_ux2_08 the evaluation identity pairs on its principal, case and spacing aside, like the backend's identity_key", async () => {
    const sp = { eval_identity: "eval_sp" as const, eval_principal: "eval-sp-fixture" }
    api.listGenieOneEvalRuns.mockResolvedValue([THIS_RUN, { ...PREV_RUN, ...sp, eval_principal: " EVAL-SP-FIXTURE " }])
    await render(summary(sp))
    expect(compareButton().disabled).toBe(false)
  })

  it("wi_m2_26 a partial earlier run is the previous run", async () => {
    api.listGenieOneEvalRuns.mockResolvedValue([THIS_RUN, { ...PREV_RUN, status: "partial" }])
    await render()
    expect(compareButton().disabled).toBe(false)
    expect(compareButton().title).toBe("")
  })

  it("wi_m2_26 a failed runs lookup disables Compare with its own tooltip", async () => {
    api.listGenieOneEvalRuns.mockRejectedValue(new ApiError("Request timed out. Please try again.", 408))
    await render()
    expect(compareButton().disabled).toBe(true)
    expect(compareButton().title).toBe("Couldn't look for an earlier run.")
    await click("g1e-report-compare")
    expect(api.compareGenieOneEvalRuns).not.toHaveBeenCalled()
  })

  it("wi_m2_26 with an earlier run, no compare is requested until Compare with previous is pressed", async () => {
    await render()
    await click("g1e-report-download")
    await click("g1e-report-copy")
    expect(q("g1e-compare")).toBeNull()
    expect(api.compareGenieOneEvalRuns).not.toHaveBeenCalled()
  })
})

// api 1.13 (F-073 option (c)): like for like only.
const VERSIONS_DETAIL = "These runs used different versions of finance-revenue (v1a2b3c4d and v5e6f7a8b), so they aren't compared like for like."
const UNNAMED_DETAIL = "These runs used different versions of finance-revenue (v1a2b3c4d and an unnamed version), so they aren't compared like for like."
const SETS_DETAIL = "These runs used different question sets or versions, so they can't be compared"
const conflict = (detail: unknown) => new ApiError(typeof detail === "string" ? detail : "An error occurred", 409, null, { detail })

/** Nothing of a comparison's result is on screen: no heading, measure, delta, flip or retry. */
function expectNoDeltas() {
  expect(q("g1e-compare-heading")).toBeNull()
  expect(qa("g1e-compare-measure")).toHaveLength(0)
  expect(qa("g1e-compare-measure-delta")).toHaveLength(0)
  expect(q("g1e-compare-nothing")).toBeNull()
  expect(q("g1e-compare-retry")).toBeNull()
  expect(host.textContent).not.toContain("Compared with run of")
  expect(host.textContent).not.toContain("pts")
}

// architect's R6 ruling: the previous run has the same question_set_name,
// which carries the YAML version's label; question_set_version is the per-pin digest.
describe("wi_m2_26 the previous run is matched by question_set_name, not the digest (AC-WI-M2-26.2, R6)", () => {
  const LABEL = "airline-m1-smoke-agent (ved9ed82c)"
  const DIGEST_THIS = "ad9c7c3b".padEnd(64, "0")
  const DIGEST_PREV = "753075cb".padEnd(64, "0")
  const labelled = (overrides: Partial<RunSummary>) => summary({ question_set_name: LABEL, ...overrides })

  it("wi_m2_26 two runs with one name and different digests pair, and Compare asks for that pair", async () => {
    const thisRun = labelled({ question_set_version: DIGEST_THIS })
    const prev = labelled({ run_id: PREV_ID, started_at: PREV_RUN.started_at, finished_at: PREV_RUN.finished_at, question_set_version: DIGEST_PREV })
    api.listGenieOneEvalRuns.mockResolvedValue([thisRun, prev])
    await render(thisRun)
    expect(compareButton().disabled).toBe(false)
    await click("g1e-report-compare")
    expect(api.compareGenieOneEvalRuns).toHaveBeenCalledExactlyOnceWith(THIS_ID, PREV_ID)
  })

  it("wi_m2_26 two runs whose names differ don't pair, even with the same digest", async () => {
    const thisRun = labelled({ question_set_version: DIGEST_THIS })
    const prev = summary({
      run_id: PREV_ID, started_at: PREV_RUN.started_at, finished_at: PREV_RUN.finished_at,
      question_set_name: "airline-m1-smoke-agent (v0b1c2d3e)", question_set_version: DIGEST_THIS,
    })
    api.listGenieOneEvalRuns.mockResolvedValue([thisRun, prev])
    await render(thisRun)
    expect(compareButton().disabled).toBe(true)
    expect(compareButton().title).toBe("No earlier run of this question set")
    await click("g1e-report-compare")
    expect(api.compareGenieOneEvalRuns).not.toHaveBeenCalled()
  })

  // F-055an unknown name never matches, even an equal one.
  it.each<[string, unknown, unknown]>([
    ["both empty", "", ""],
    ["both the same whitespace-only name", "   ", "   "],
    ["two different whitespace-only names", "   ", " \t\n"],
    ["both undefined", undefined, undefined],
    ["both null", null, null],
    ["a known name and a blank one", LABEL, "  "],
    ["a blank name and a known one", "", LABEL],
    ["a known name and a null one", LABEL, null],
    ["a mismatched pair of known names", LABEL, "airline-m1-smoke-agent (v0b1c2d3e)"],
  ])("wi_m2_26 an unknown or mismatched name gives no previous run: %s", async (_case, thisName, prevName) => {
    const thisRun = summary({ question_set_name: thisName as string, question_set_version: DIGEST_THIS })
    const prev = summary({
      run_id: PREV_ID, started_at: PREV_RUN.started_at, finished_at: PREV_RUN.finished_at,
      question_set_name: prevName as string, question_set_version: DIGEST_THIS,
    })
    api.listGenieOneEvalRuns.mockResolvedValue([thisRun, prev])
    await render(thisRun)
    await click("g1e-report-compare")
    expect(compareButton().disabled).toBe(true)
    expect(compareButton().title).toBe("No earlier run of this question set")
    expect(api.compareGenieOneEvalRuns).not.toHaveBeenCalled()
  })

  it("wi_m2_26 a name-matched pair that /compare refuses shows the 409 detail in place of the deltas", async () => {
    const thisRun = labelled({ question_set_version: DIGEST_THIS })
    const prev = labelled({ run_id: PREV_ID, started_at: PREV_RUN.started_at, finished_at: PREV_RUN.finished_at, question_set_version: DIGEST_PREV })
    api.listGenieOneEvalRuns.mockResolvedValue([thisRun, prev])
    api.compareGenieOneEvalRuns.mockRejectedValue(conflict(UNNAMED_DETAIL))
    await render(thisRun)
    await click("g1e-report-compare")
    expect(text("g1e-compare-conflict")).toBe(UNNAMED_DETAIL)
    expectNoDeltas()
  })
})

describe("wi_m2_03 Compare is like for like only (AC-WI-M2-03.15, api 1.13)", () => {
  it.each([["both labels", VERSIONS_DETAIL], ["an unnamed version", UNNAMED_DETAIL], ["different sets", SETS_DETAIL]])(
    "wi_m2_03 a different-versions 409 shows its detail in place of the deltas: %s",
    async (_case, detail) => {
      api.compareGenieOneEvalRuns.mockRejectedValue(conflict(detail))
      await render()
      await click("g1e-report-compare")
      expect(text("g1e-compare-conflict")).toBe(detail)
      expectNoDeltas()
    },
  )

  it.each([["absent", undefined], ["empty", ""], ["blank", "  "], ["not a string", { code: "x" }]])(
    "wi_m2_03 a 409 with no detail never shows deltas: %s",
    async (_case, detail) => {
      api.compareGenieOneEvalRuns.mockRejectedValue(conflict(detail))
      await render()
      await click("g1e-report-compare")
      expect(text("g1e-compare-conflict")).toBe("These runs can't be compared like for like.")
      expectNoDeltas()
    },
  )

  it("wi_m2_03 an earlier run on another version is never compared", async () => {
    const otherVersion = summary({
      run_id: PREV_ID, started_at: "2026-10-29T10:00:00Z", finished_at: "2026-10-29T10:09:00Z",
      question_set_name: "finance-revenue (v1a2b3c4d)", question_set_version: "c".repeat(64),
    })
    api.listGenieOneEvalRuns.mockResolvedValue([summary({ question_set_name: "finance-revenue (v5e6f7a8b)" }), otherVersion])
    await render(summary({ question_set_name: "finance-revenue (v5e6f7a8b)" }))
    expect(compareButton().disabled).toBe(true)
    expect(q("g1e-report-compare-wrap")?.getAttribute("title")).toBe("No earlier run of this question set")
    await act(async () => { compareButton().click() })
    await flush()
    expect(api.compareGenieOneEvalRuns).not.toHaveBeenCalled()
    expect(q("g1e-compare")).toBeNull()
  })

  it("wi_m2_03 an earlier run on the same version is sent to the backend, whose answer decides", async () => {
    api.compareGenieOneEvalRuns.mockRejectedValue(conflict(VERSIONS_DETAIL))
    await render()
    await click("g1e-report-compare")
    expect(api.compareGenieOneEvalRuns).toHaveBeenCalledWith(THIS_ID, PREV_ID)
    expect(text("g1e-compare-conflict")).toBe(VERSIONS_DETAIL)
  })
})

describe("wi_ux2_09 the Report leads with the headline, the main cause and the top fix (AC-WI-UX2-09.5, ux-spec Screen 13)", () => {
  const headline = (right: number, evaluable: number) => ({
    right, evaluable, total: 42, value: right / evaluable, reason: null, not_evaluable: 42 - evaluable,
    not_evaluable_by_reason: {}, partial: false, consistent: null, consistency_evaluable: 0,
  })
  const LED = summary({
    headline: headline(26, 37),
    baseline: { run_id: PREV_ID, chosen_by: "person", set_by: null, set_at: null },
    vs_baseline: { with_run_id: PREV_ID, comparable: true, reason: null, versions_differ: false, shared_questions: 42, evaluable_in_both: 37, improved: 1, regressed: 3, unchanged: 33, delta_pts: -6 },
  })
  const STALE = recommendation({
    category: "stale_context", action: "update_page", target_ref: "page:p-invoices", owner_role: "curator", owner_ref: "finance-curators",
    evidence: { step: 2, question_ids: ["q1", "q2", "q3", "q4", "q5"] }, expected_effect: { question_ids: ["q1", "q2", "q3", "q4", "q5"] },
  })
  beforeEach(() => {
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({}, { ...PREV_RUN, headline: headline(28, 37) }))
    api.listGenieOneEvalRunRecommendations.mockResolvedValue({
      built: true,
      data: { run_id: THIS_ID, status: "succeeded", ready: true, groups: [{ owner_role: "curator", owner_ref: "finance-curators", levers: [{ lever: "page", recommendations: [STALE] }] }] },
    })
  })

  it("wi_ux2_09 the lead comes first, from the run, its baseline and its fixes, then the report rendered", async () => {
    await render(LED)
    expect(text("g1e-report-title")).toBe("Genie One in finance-revenue · 5 Nov 2026")
    expect(text("g1e-report-headline")).toBe("Answer accuracy 70% (26 of 37 right), down 6 points from 29 Oct.")
    expect(text("g1e-report-cause")).toBe("The main cause: Stale context (5 questions).")
    expect(text("g1e-report-fix")).toBe("The top fix: Update this Page, for Curator · finance-curators (fixes 5 questions).")
    const order = ["g1e-report-title", "g1e-report-headline", "g1e-report-cause", "g1e-report-fix", "g1e-report-text"].map((id) => q(id)!)
    for (let i = 1; i < order.length; i++) {
      expect(order[i - 1].compareDocumentPosition(order[i]) & Node.DOCUMENT_POSITION_FOLLOWING, `${i}`).toBeTruthy()
    }
    expect(api.getGenieOneEvalRun).toHaveBeenCalledWith(PREV_ID)
    expect(api.listGenieOneEvalRunRecommendations).toHaveBeenCalledWith(THIS_ID, undefined, { includeReview: true })
  })

  it("wi_ux2_09 Download .md and Copy carry the lead's lines, then the report", async () => {
    await render(LED)
    await click("g1e-report-copy")
    expect(writeText.mock.calls[0][0]).toBe([
      "# Genie One in finance-revenue · 5 Nov 2026", "",
      "Answer accuracy 70% (26 of 37 right), down 6 points from 29 Oct.", "",
      "The main cause: Stale context (5 questions).", "",
      "The top fix: Update this Page, for Curator · finance-curators (fixes 5 questions).", "",
      REPORT_TEXT,
    ].join("\n"))
  })

  it("wi_ux2_09 before the fixes load, the lead shows the headline and no cause or fix line, never a blank", async () => {
    api.listGenieOneEvalRunRecommendations.mockReturnValue(new Promise(() => {}))
    await render(LED)
    expect(text("g1e-report-headline")).toBe("Answer accuracy 70% (26 of 37 right), down 6 points from 29 Oct.")
    expect([q("g1e-report-cause"), q("g1e-report-fix")]).toEqual([null, null])
  })

  it.each(["running", "succeeded"] as const)("wi_ux2_09 with no report written (%s), the tab reads no fixes and no baseline: the lead waits for a report", async (status) => {
    api.getGenieOneEvalRunReport.mockResolvedValue({ built: true, data: { ...REPORT_EXAMPLE, status, report: null, report_ref: null } })
    await render(LED)
    expect(qa("g1e-report-lead")).toHaveLength(0)
    expect(api.listGenieOneEvalRunRecommendations).not.toHaveBeenCalled()
    expect(api.getGenieOneEvalRun).not.toHaveBeenCalled()
  })

  it("wi_ux2_09 Download offers Markdown and PDF; PDF prints the report alone, through the print view", async () => {
    const print = vi.fn()
    vi.stubGlobal("print", print)
    await render(LED)
    expect(q("g1e-report-download-menu")).toBeNull()
    await click("g1e-report-download")
    expect(qa("g1e-report-download-menu").map((m) => [...m.querySelectorAll("[role=menuitem]")].map((b) => b.textContent))).toEqual([["Markdown", "PDF (print)"]])
    await click("g1e-report-download-pdf")
    expect(print).toHaveBeenCalledOnce()
    expect(createObjectURL).not.toHaveBeenCalled()
    expect(q("g1e-report-download-menu")).toBeNull()
    expect(q("g1e-report-body")?.hasAttribute("data-print-root")).toBe(true)
    expect(q("g1e-report-body")?.contains(q("g1e-report-lead"))).toBe(true)
    expect(q("g1e-report-download")?.parentElement?.className).toContain("print:hidden")
    vi.unstubAllGlobals()
  })
})
