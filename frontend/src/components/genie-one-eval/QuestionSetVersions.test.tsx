// @vitest-environment jsdom
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { hasVersionLabel } from "@/lib/genie-one-eval"
import type { QuestionSetInfo, RunSummary } from "@/types"
import { RUN_ID, runDetail, runSummary, settleLazyTabs } from "./fixtures"

const api = vi.hoisted(() => ({
  getGenieOneEvalRun: vi.fn(),
  getGenieOneEvalRunProgress: vi.fn(),
  getGenieOneEvalRunScorecard: vi.fn(),
  getGenieOneEvalRunReport: vi.fn(),
  listGenieOneEvalRuns: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { RunLaunchPanel } from "./RunLaunchPanel"
import { RunScreen } from "./v2/run/RunScreen"
import { RunsTab } from "./v2/set/RunsTab"

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  api.getGenieOneEvalRunScorecard.mockResolvedValue({ built: false, detail: "Not built yet" })
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

const q = (testId: string) => host.querySelector(`[data-testid="${testId}"]`)
const qa = (testId: string) => [...host.querySelectorAll(`[data-testid="${testId}"]`)]

// GET /question-sets as api 1.13 lists them: a YAML file, then the scope's
// versions newest first, then its plain-named dataset.
const DIGEST_NEW = "9f8e7d6c5b4a39281706f5e4d3c2b1a09f8e7d6c5b4a39281706f5e4d3c2b1a0"
const DIGEST_OLD = "0a1b2c3d4e5f60718293a4b5c6d7e8f90a1b2c3d4e5f60718293a4b5c6d7e8f9"
const SETS: QuestionSetInfo[] = [
  { ref: "/Volumes/main/genie_one_eval/question_sets/finance.yaml", name: "finance", scope: "finance-revenue", kind: "target", question_count: 12, version: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", error: null, source: "volume" },
  { ref: "main.genie_one_eval.dataset_finance_revenue__v5e6f7a8b", name: "finance-revenue (v5e6f7a8b)", scope: "finance-revenue", kind: "target", question_count: 12, version: DIGEST_NEW, error: null, source: "dataset" },
  { ref: "main.genie_one_eval.dataset_finance_revenue__v1a2b3c4d", name: "finance-revenue (v1a2b3c4d)", scope: "finance-revenue", kind: "target", question_count: 11, version: DIGEST_OLD, error: null, source: "dataset" },
  { ref: "main.genie_one_eval.dataset_finance_revenue", name: "finance_revenue", scope: "finance-revenue", kind: "target", question_count: 10, version: "b5bb9d8014a0f9b1d61e21e796d78dccdf1352f23cd32812f4850b878ae4944c", error: null, source: "dataset" },
]

async function renderPicker(sets: QuestionSetInfo[]) {
  await act(async () => root.render(
    <RunLaunchPanel
      questionSets={sets} loading={false} loadError={null} canStart starting={false}
      startError={null} startErrorText={null} onRetry={() => {}} onStart={() => {}}
    />,
  ))
}
const options = () => [...host.querySelectorAll("[data-testid='g1e-launch-set'] option")] as HTMLOptionElement[]

describe("wi_m2_03 question sets and runs show scope and version (AC-WI-M2-03.14, condition 5)", () => {
  it("wi_m2_03 the picker keeps the backend's order and names", async () => {
    await renderPicker(SETS)
    expect(options().map((o) => o.value)).toEqual(SETS.map((s) => s.ref))
    expect(options().map((o) => o.textContent)).toEqual([
      "finance (v e3b0c442, 12 questions)",
      "finance-revenue (v5e6f7a8b) · 12 questions",
      "finance-revenue (v1a2b3c4d) · 11 questions",
      "finance_revenue (v b5bb9d80, 10 questions)",
    ])
  })

  it("wi_m2_03 with versions first, the default is the newest version, as sent", async () => {
    await renderPicker(SETS.slice(1))
    expect((q("g1e-launch-set") as HTMLSelectElement).value).toBe(SETS[1].ref)
  })

  it("wi_m2_03 an older version listed first is not re-sorted", async () => {
    const reversed = [SETS[2], SETS[1]]
    await renderPicker(reversed)
    expect(options().map((o) => o.value)).toEqual(reversed.map((s) => s.ref))
    expect((q("g1e-launch-set") as HTMLSelectElement).value).toBe(SETS[2].ref)
  })

  it("wi_m2_03 an invalid set keeps its error text even with a label-like name", async () => {
    await renderPicker([{ ...SETS[1], question_count: null, version: null, error: "questions[0].id: required" }])
    expect(options()[0].textContent).toBe("finance-revenue (v5e6f7a8b) (invalid: questions[0].id: required)")
  })

  it.each([
    ["finance-revenue (v5e6f7a8b)", true],
    ["a b (v00000000)", true],
    ["finance-revenue (v5E6F7A8B)", false],
    ["finance-revenue (v5e6f7a8)", false],
    ["finance-revenue (v5e6f7a8b0)", false],
    ["finance-revenue (v5e6f7a8b) old", false],
    ["finance-revenue(v5e6f7a8b)", false],
    ["finance-revenue (5e6f7a8b)", false],
    ["finance-revenue__v5e6f7a8b", false],
    ["finance", false],
  ])("wi_m2_03 only a ( v + 8 lowercase hex ) ending counts as a label: %s", (name, labelled) => {
    expect(hasVersionLabel(name)).toBe(labelled)
  })

  // The set page's Runs tab is the runs list now: its version
  // column carries the label, and the run's sub-line carries it on Run detail.
  const renderRuns = async (runs: RunSummary[]) => {
    const group = { key: "finance_revenue|target", name: "finance-revenue", current: null, versions: [], runs }
    await act(async () => root.render(<RunsTab group={group} onOpenRun={() => {}} onForbidden={() => {}} onBaselineSet={() => {}} />))
  }

  it("wi_m2_03 runs on two versions show both labels as sent, with no digest chip", async () => {
    await renderRuns([
      runSummary({ run_id: "r-new", started_at: "2026-11-03T10:00:00Z", question_set_name: "finance-revenue (v5e6f7a8b)", question_set_version: DIGEST_NEW }),
      runSummary({ run_id: "r-old", started_at: "2026-11-02T10:00:00Z", question_set_name: "finance-revenue (v1a2b3c4d)", question_set_version: DIGEST_OLD }),
    ])
    expect(qa("g1e-runs-version").map((c) => c.textContent)).toEqual(["v5e6f7a8b", "v1a2b3c4d"])
    expect(host.textContent).not.toContain(`v ${DIGEST_NEW.slice(0, 8)}`)
    expect(host.textContent).not.toContain(`v ${DIGEST_OLD.slice(0, 8)}`)
  })

  it.each([["a digest", "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855", "v e3b0c442"], ["no version", null, "–"]])(
    "wi_m2_03 an unlabelled run keeps its digest chip: %s",
    async (_case, version, chip) => {
      await renderRuns([runSummary({ question_set_name: "finance", question_set_version: version })])
      expect(qa("g1e-runs-version")[0].textContent).toBe(chip)
    },
  )

  it("wi_m2_03 run detail's version is the label as sent, never the digest", async () => {
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({}, { question_set_name: "finance-revenue (v5e6f7a8b)", question_set_version: DIGEST_NEW }))
    await act(async () => root.render(<RunScreen runId={RUN_ID} tab="overview" onBack={() => {}} onForbidden={() => {}} />))
    await settleLazyTabs()
    expect(host.querySelector("[data-testid='g1e-detail-version']")?.textContent).toBe("v5e6f7a8b")
    expect(host.textContent).not.toContain(`v ${DIGEST_NEW.slice(0, 8)}`)
  })
})
