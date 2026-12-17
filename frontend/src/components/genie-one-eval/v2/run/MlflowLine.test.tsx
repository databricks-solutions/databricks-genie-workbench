// @vitest-environment jsdom
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { mlflowLineOf } from "@/lib/genie-one-eval"
import type { RunMlflow, RunSummary } from "@/types"
import { RUN_DETAIL_EXAMPLE, RUN_ID, runDetail, runProgress, runSummary, settleLazyTabs } from "../../fixtures"

const api = vi.hoisted(() => ({
  getGenieOneEvalRun: vi.fn(),
  getGenieOneEvalRunProgress: vi.fn(),
  getGenieOneEvalRunScorecard: vi.fn(),
  getGenieOneEvalRunReport: vi.fn(),
  listGenieOneEvalRuns: vi.fn(),
  listGenieOneEvalRunRecommendations: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

import { RunsTab } from "../set/RunsTab"
import { RunScreen } from "./RunScreen"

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
  vi.useRealTimers()
})

const q = (testId: string) => host.querySelector(`[data-testid="${testId}"]`)
const mlflow = (status: RunMlflow["status"], reason: RunMlflow["reason"] = null, step: RunMlflow["step"] = null): RunMlflow =>
  ({ status, reason, step })
/** A value a newer backend might send, outside 1.12's enums. */
const loose = (value: Record<string, unknown>) => value as unknown as RunMlflow

/** The set page's Runs tab is the runs list now. */
async function renderList(run: RunSummary) {
  const group = { key: "finance|target", name: run.question_set_name, current: null, versions: [], runs: [run] }
  await act(async () => root.render(<RunsTab group={group} onOpenRun={() => {}} onForbidden={() => {}} onBaselineSet={() => {}} />))
}
async function renderDetail(run: Partial<RunSummary>) {
  api.getGenieOneEvalRun.mockResolvedValue(runDetail({}, run))
  await act(async () => root.render(<RunScreen runId={RUN_ID} tab="questions" onBack={() => {}} onForbidden={() => {}} />))
  await settleLazyTabs()
}

// [case, mlflow, the line's text or null for no line]
const CASES: [string, RunMlflow | undefined, string | null][] = [
  ["no_experiment_folder", mlflow("not_recorded", "no_experiment_folder"), "Not recorded in MLflow. No experiment folder was set for this run."],
  ["mlflow_unavailable with its step", mlflow("not_recorded", "mlflow_unavailable", "dataset_pin"),
    "Not recorded in MLflow. MLflow wasn't available while pinning the dataset's version, so the run stopped before asking."],
  ["mlflow_unavailable with no step", mlflow("not_recorded", "mlflow_unavailable"), "Not recorded in MLflow. MLflow wasn't available, so the run stopped before asking."],
  ["mlflow_unavailable with a step outside the enum", loose({ status: "not_recorded", reason: "mlflow_unavailable", step: "evaluate" }),
    "Not recorded in MLflow. MLflow wasn't available, so the run stopped before asking."],
  ["stopped_before_mlflow", mlflow("not_recorded", "stopped_before_mlflow"), "Not recorded in MLflow. The run stopped before it reached MLflow. See the run's error."],
  ["reason unknown", mlflow("not_recorded", "unknown"), "Not recorded in MLflow."],
  ["reason null", mlflow("not_recorded"), "Not recorded in MLflow."],
  ["a reason outside the enum", loose({ status: "not_recorded", reason: "quota", step: null }), "Not recorded in MLflow."],
  ["recorded", mlflow("recorded"), null],
  ["recorded with a stray reason", loose({ status: "recorded", reason: "no_experiment_folder", step: "run" }), null],
  ["pending", mlflow("pending"), null],
  ["a status outside the enum", loose({ status: "archived", reason: "no_experiment_folder", step: null }), null],
  ["no mlflow field (a pre-1.12 backend)", undefined, null],
]

describe("wi_m2_35 Not recorded in MLflow (AC-WI-M2-35.7, 35.8)", () => {
  it.each(CASES)("wi_m2_35 the runs list: %s", async (_case, value, expected) => {
    await renderList(runSummary({ mlflow: value }))
    expect(q("g1e-run-mlflow")?.textContent ?? null).toBe(expected)
  })

  it.each(CASES)("wi_m2_35 run detail: %s", async (_case, value, expected) => {
    await renderDetail({ mlflow: value })
    expect(q("g1e-run-mlflow")?.textContent ?? null).toBe(expected)
  })

  it("wi_m2_35 the Summary tab shows the line once: the run's header carries it on every tab", async () => {
    api.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: false, detail: "Not built yet" })
    api.getGenieOneEvalRun.mockResolvedValue(runDetail({}, {
      mlflow: mlflow("not_recorded", "no_experiment_folder"),
      headline: { right: 3, evaluable: 4, total: 4, value: 0.75, reason: null, not_evaluable: 0, not_evaluable_by_reason: {}, partial: false, consistent: null, consistency_evaluable: 0 },
    }))
    await act(async () => root.render(<RunScreen runId={RUN_ID} tab="overview" onBack={() => {}} onForbidden={() => {}} />))
    await settleLazyTabs()
    expect(host.querySelector("[data-testid='g1e-summary']")).not.toBeNull()
    expect(host.querySelectorAll("[data-testid='g1e-run-mlflow']")).toHaveLength(1)
  })

  it("wi_m2_35 an mlflow field of null shows no line (a backend that sends null)", async () => {
    await renderList(runSummary({ mlflow: null as unknown as RunMlflow }))
    expect(q("g1e-run-mlflow")).toBeNull()
    expect(mlflowLineOf({ mlflow: null as unknown as RunMlflow })).toBeNull()
  })

  it("wi_m2_35 the reason sentence is only the backend's: no reason, no sentence", () => {
    expect(mlflowLineOf({ mlflow: mlflow("not_recorded", "unknown") })).toEqual({ reason: null })
    expect(mlflowLineOf({ mlflow: mlflow("not_recorded") })).toEqual({ reason: null })
  })

  it("wi_m2_35 detail shows the reason once the poll returns not_recorded", async () => {
    vi.useFakeTimers()
    const running = runDetail({ questions: [], asks_failed: 0 }, { status: "running", phase: "prepare", finished_at: null, mlflow: mlflow("pending") })
    const failed = runDetail({ ...RUN_DETAIL_EXAMPLE, error: "prepare: mlflow_unavailable:experiment RestException" },
      { status: "failed", mlflow: mlflow("not_recorded", "mlflow_unavailable", "experiment") })
    api.getGenieOneEvalRun.mockResolvedValueOnce(running).mockResolvedValue(failed)
    api.getGenieOneEvalRunProgress.mockResolvedValueOnce(runProgress({ status: "running", phase: "prepare" }))
      .mockResolvedValue(runProgress({ status: "failed", phase: "prepare" }))
    await act(async () => root.render(<RunScreen runId={RUN_ID} tab="questions" onBack={() => {}} onForbidden={() => {}} />))
    await settleLazyTabs()
    expect(q("g1e-run-mlflow")).toBeNull()
    await act(async () => { await vi.advanceTimersByTimeAsync(5_000) })
    await settleLazyTabs()
    expect(q("g1e-run-mlflow")?.textContent).toBe("Not recorded in MLflow. MLflow wasn't available while setting up the experiment, so the run stopped before asking.")
  })
})
