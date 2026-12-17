// @vitest-environment jsdom
// F-055 at api 1.13: every read of the Report
// tab fails closed. The slice-004 cases stay in ReportTab.test.tsx; this file has
// its own copy of that file's setup so the two can change apart.
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { ApiError } from "@/lib/api"
import { formatAbsolute } from "@/lib/genie-one-eval"
import type { RunComparison, RunReport, RunSummary } from "@/types"
import { RUN_SUMMARY_EXAMPLE } from "./fixtures"

const api = vi.hoisted(() => ({
  getGenieOneEvalRunReport: vi.fn(),
  compareGenieOneEvalRuns: vi.fn(),
  listGenieOneEvalRuns: vi.fn(),
  getGenieOneEvalRun: vi.fn(),
  listGenieOneEvalRunRecommendations: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

// Each render of react-markdown parses its whole text; this counts those renders (passes them through unchanged).
const markdown = vi.hoisted(() => ({ parses: 0 }))
vi.mock("react-markdown", async (importOriginal) => {
  const mod = await importOriginal<typeof import("react-markdown")>()
  const Original = mod.default
  function CountingMarkdown(props: Parameters<typeof Original>[0]) {
    markdown.parses++
    return Original(props)
  }
  return { ...mod, default: CountingMarkdown }
})

import { ReportTab } from "./ReportTab"

// Fixtures from api/openapi.yaml 1.13: getRunReport and compareRuns examples.
const THIS_ID = "7c9e6679-7425-40de-944b-e07fc1f90ae7"
const PREV_ID = "3f2b8c1e-0a4d-4e8f-9b6a-1c2d3e4f5a6b"
const NEWER_ID = "11111111-1111-4111-8111-111111111111"
const STRANGER_ID = "99999999-9999-4999-8999-999999999999"
const SET_REF = "main.genie_one_eval.dataset_finance_revenue"
const SET_VERSION = "b5bb9d8014a0f9b1d61e21e796d78dccdf1352f23cd32812f4850b878ae4944c"
const OTHER_VERSION = "c".repeat(64)
const LABELLED = "finance-revenue (v5e6f7a8b)"
const OTHER_LABEL = "finance-revenue (v1a2b3c4d)"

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
// compareRuns' 1.13 409 for different versions (the contract's x-example-versions shape).
const VERSIONS_DETAIL = "These runs used different versions of finance-revenue (v1a2b3c4d and v5e6f7a8b), so they aren't compared like for like."
const conflict = (detail: unknown) => new ApiError(typeof detail === "string" ? detail : "An error occurred", 409, null, { detail })
const reportOf = (overrides: Partial<RunReport>) => ({ built: true, data: { ...REPORT_EXAMPLE, ...overrides } })
/** A report in F-041's shape: many sections, a table, long lines, non-ASCII. */
const LONG_REPORT = [
  "# finance-revenue (v5e6f7a8b), run of 5 Nov",
  "",
  "| Measure | Value | Evaluable |",
  "|---|---|---|",
  "| Answer accuracy | 95% | 40 of 42 |",
  "| Conversation quality | not run | 0 of 42 |",
  "",
  "## Failing questions",
  ...Array.from({ length: 300 }, (_, i) =>
    `- q-${String(i).padStart(3, "0")}: the answer cited main.finance.revenue, but the expected rows came from main.finance.bookings — owner: Finance data team, recommendation: Likely`),
  "",
  "Cost: 84 Genie calls, 12 warehouse statements, 42 grader calls · billing pending",
  "Every diagnosis is provisional.",
  "",
].join("\n")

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

describe("wi_m2_26 F-055 at api 1.13: the report read (R-01)", () => {
  it("wi_m2_26 a long report renders whole, its table as a table, and Download and Copy carry every line", async () => {
    api.getGenieOneEvalRunReport.mockResolvedValue(reportOf({ report: LONG_REPORT }))
    await render()
    const shown = q("g1e-report-text")!
    expect(shown.querySelectorAll("tbody tr")).toHaveLength(LONG_REPORT.split("\n").filter((l) => l.startsWith("| ") && !l.startsWith("| Measure")).length)
    expect(shown.textContent).not.toContain("|---")
    expect(shown.querySelectorAll("li")).toHaveLength(300)
    expect(shown.textContent).toContain("Every diagnosis is provisional.")
    await click("g1e-report-copy")
    const copied = writeText.mock.calls[0][0] as string
    expect(copied.endsWith(`\n${LONG_REPORT}`)).toBe(true)
    await click("g1e-report-download")
    await click("g1e-report-download-md")
    expect(clicked).toEqual([{ href: "blob:report-1", download: "report-7c9e6679.md" }])
    const blob = createObjectURL.mock.calls[0][0] as Blob
    expect(await readBlob(blob)).toBe(copied)
  })

  it("wi_m2_26 a report is parsed once, not again on each Copy or Download (the page's own clicks)", async () => {
    api.getGenieOneEvalRunReport.mockResolvedValue(reportOf({ report: LONG_REPORT }))
    await render()
    expect(q("g1e-report-text")).not.toBeNull()
    markdown.parses = 0
    await click("g1e-report-copy")
    await click("g1e-report-download")
    await click("g1e-report-download-md")
    expect(clicked).toEqual([{ href: "blob:report-1", download: "report-7c9e6679.md" }])
    expect(markdown.parses, "parses during Copy and Download").toBe(0)
    expect(q("g1e-report-text")!.querySelectorAll("li")).toHaveLength(300)
  })

  it.each([["empty", ""], ["whitespace", "  \n\t\n"]])("wi_m2_26 a blank report reads as no report written: %s", async (_case, blank) => {
    api.getGenieOneEvalRunReport.mockResolvedValue(reportOf({ report: blank }))
    await render()
    expect(text("g1e-report-none")).toBe("No report was written for this run.")
    expect(q("g1e-report-text")).toBeNull()
    expect(q("g1e-report-download")).toBeNull()
    expect(q("g1e-report-copy")).toBeNull()
    expect(compareButton().disabled).toBe(false)
  })

  it("wi_m2_26 a report for another run is never shown", async () => {
    const theirs = "# someone else's run\n"
    api.getGenieOneEvalRunReport
      .mockResolvedValueOnce(reportOf({ run_id: STRANGER_ID, report: theirs }))
      .mockResolvedValue({ built: true, data: REPORT_EXAMPLE })
    await render()
    expect(host.textContent).not.toContain("someone else's run")
    expect(q("g1e-report-error"), "the report's error card").not.toBeNull()
    expect(q("g1e-report-error")!.textContent).toContain("Couldn't load the report.")
    expect(q("g1e-report-text")).toBeNull()
    expect(q("g1e-report-download")).toBeNull()
    await click("g1e-report-retry")
    expect(text("g1e-report-text")?.trim()).toBe(REPORT_SHOWN)
  })

  it.each(["failed", "cancelled"] as const)("wi_m2_26 a failed or cancelled run with a report shows no Compare: %s", async (status) => {
    api.getGenieOneEvalRunReport.mockResolvedValue(reportOf({ status }))
    await render(summary({ status }))
    expect(text("g1e-report-text")?.trim()).toBe(REPORT_SHOWN)
    expect(q("g1e-report-download")).not.toBeNull()
    expect(q("g1e-report-copy")).not.toBeNull()
    expect(q("g1e-report-compare")).toBeNull()
    expect(q("g1e-compare")).toBeNull()
    expect(api.compareGenieOneEvalRuns).not.toHaveBeenCalled()
  })
})

describe("wi_m2_26 F-055 at api 1.13: the previous run (R-02)", () => {
  it("wi_m2_26 an earlier run on another version of the set is never the previous run", async () => {
    const thisRun = summary({ question_set_name: LABELLED })
    api.listGenieOneEvalRuns.mockResolvedValue([
      thisRun,
      summary({ run_id: PREV_ID, started_at: PREV_RUN.started_at, question_set_name: OTHER_LABEL, question_set_version: OTHER_VERSION }),
    ])
    await render(thisRun)
    expect(compareButton().disabled).toBe(true)
    expect(q("g1e-report-compare-wrap")?.getAttribute("title")).toBe("No earlier run of this question set")
    await act(async () => { compareButton().click() })
    await flush()
    expect(api.compareGenieOneEvalRuns).not.toHaveBeenCalled()
  })

  it("wi_m2_26 the previous run is the newest earlier run on the same version, past newer runs on others", async () => {
    const thisRun = summary({ question_set_name: LABELLED })
    api.listGenieOneEvalRuns.mockResolvedValue([
      thisRun,
      summary({ run_id: NEWER_ID, started_at: "2026-11-01T10:00:00Z", question_set_name: OTHER_LABEL, question_set_version: OTHER_VERSION }),
      summary({ run_id: PREV_ID, started_at: PREV_RUN.started_at, question_set_name: LABELLED }),
    ])
    await render(thisRun)
    await click("g1e-report-compare")
    expect(api.compareGenieOneEvalRuns).toHaveBeenCalledTimes(1)
    expect(api.compareGenieOneEvalRuns).toHaveBeenCalledWith(THIS_ID, PREV_ID)
    expect(text("g1e-compare-heading")).toBe(`Compared with run of ${formatAbsolute(PREV_RUN.started_at)}`)
  })

  it("wi_m2_26 a listed run of another question set is never the previous run", async () => {
    api.listGenieOneEvalRuns.mockResolvedValue([THIS_RUN, { ...PREV_RUN, question_set_ref: "/Volumes/main/genie_one_eval/question_sets/other.yaml" }])
    await render()
    expect(compareButton().disabled).toBe(true)
    expect(q("g1e-report-compare-wrap")?.getAttribute("title")).toBe("No earlier run of this question set")
    expect(api.compareGenieOneEvalRuns).not.toHaveBeenCalled()
  })

  it("wi_m2_26 a full page of 100 newer runs leaves Compare disabled, and asks for no second page", async () => {
    const newer = Array.from({ length: 100 }, (_, i) =>
      summary({ run_id: `${String(i).padStart(8, "0")}-0000-4000-8000-000000000000`, started_at: new Date(Date.parse(THIS_RUN.started_at) + (i + 1) * 60_000).toISOString() }))
    api.listGenieOneEvalRuns.mockResolvedValue(newer)
    await render()
    expect(api.listGenieOneEvalRuns).toHaveBeenCalledTimes(1)
    expect(api.listGenieOneEvalRuns).toHaveBeenCalledWith(100, SET_REF)
    expect(compareButton().disabled).toBe(true)
    expect(q("g1e-report-compare-wrap")?.getAttribute("title")).toBe("No earlier run of this question set")
  })
})

describe("wi_m2_26 F-055 at api 1.13: the comparison (R-03)", () => {
  it("wi_m2_26 a compare 409 for different versions shows its detail, never deltas", async () => {
    api.compareGenieOneEvalRuns.mockRejectedValue(conflict(VERSIONS_DETAIL))
    await render()
    await click("g1e-report-compare")
    expect(text("g1e-compare-conflict")).toBe(VERSIONS_DETAIL)
    expectNoDeltas()
  })

  it.each([["run_id", { run_id: STRANGER_ID }], ["with_run_id", { with_run_id: STRANGER_ID }]] as const)(
    "wi_m2_26 a comparison of another pair is never shown as this run's: %s differs",
    async (_field, overrides) => {
      api.compareGenieOneEvalRuns
        .mockResolvedValueOnce({ built: true, data: { ...COMPARISON_EXAMPLE, ...overrides } })
        .mockResolvedValue({ built: true, data: COMPARISON_EXAMPLE })
      await render()
      await click("g1e-report-compare")
      // Nothing of the comparison shows; the error state keeps its Try again.
      expect(q("g1e-compare-heading")).toBeNull()
      expect(qa("g1e-compare-measure")).toHaveLength(0)
      expect(q("g1e-compare-flipped-pass")).toBeNull()
      expect(q("g1e-compare-flipped-fail")).toBeNull()
      expect(host.textContent).not.toContain("Compared with run of")
      expect(host.textContent).not.toContain("pts")
      expect(q("g1e-compare-error"), "the compare error card").not.toBeNull()
      expect(q("g1e-compare-error")!.textContent).toContain("Couldn't compare the runs.")
      await click("g1e-compare-retry")
      expect(api.compareGenieOneEvalRuns).toHaveBeenCalledTimes(2)
      expect(text("g1e-compare-heading")).toBe(`Compared with run of ${formatAbsolute(PREV_RUN.started_at)}`)
    },
  )

  it("wi_m2_26 a comparison for the pair on one version under another digest is still shown (A-05)", async () => {
    api.compareGenieOneEvalRuns.mockResolvedValue({ built: true, data: { ...COMPARISON_EXAMPLE, question_set_version: OTHER_VERSION } })
    await render()
    await click("g1e-report-compare")
    expect(q("g1e-compare-error")).toBeNull()
    expect(qa("g1e-compare-measure")).toHaveLength(1)
  })

  it("wi_m2_26 Compare is disabled while its request is in flight", async () => {
    let answer: (value: unknown) => void = () => {}
    api.compareGenieOneEvalRuns.mockReturnValue(new Promise((resolve) => { answer = resolve }))
    await render()
    await click("g1e-report-compare")
    expect(compareButton().disabled).toBe(true)
    expect(q("g1e-compare")?.getAttribute("data-state")).toBe("loading")
    await act(async () => { compareButton().click() })
    expect(api.compareGenieOneEvalRuns).toHaveBeenCalledTimes(1)
    await act(async () => { answer({ built: true, data: COMPARISON_EXAMPLE }) })
    await flush()
    expect(compareButton().disabled).toBe(false)
    expect(qa("g1e-compare-measure")).toHaveLength(1)
  })
})
