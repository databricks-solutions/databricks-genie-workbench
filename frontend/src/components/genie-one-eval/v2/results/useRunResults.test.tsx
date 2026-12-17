// @vitest-environment jsdom
/**
 * WI-UX2-10, api 1.27: the run screens take the baseline run's start and headline from the
 * run detail's `baseline_run`, and read the baseline run only when the detail doesn't give it.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { BaselineRun, RunSummary } from "@/types"
import { runDetail, runSummary } from "../../fixtures"
import type { Load } from "./useLoad"

const getRun = vi.fn()
vi.mock("@/lib/api", async (importOriginal) => ({
  ...(await importOriginal<typeof import("@/lib/api")>()),
  getGenieOneEvalRun: (id: string) => getRun(id),
}))

const { useBaselineRun } = await import("./useRunResults")

const RUN = "run-a"
const BASE = "run-b"
const run = runSummary({ run_id: RUN, baseline: { run_id: BASE, chosen_by: "first_run", set_by: null, set_at: null } })
const given: BaselineRun = { run_id: BASE, started_at: "2026-10-29T10:00:00Z", headline: run.headline ?? null }

let root: Root
let host: HTMLDivElement

const onForbidden = () => {}
const NONE: RunSummary[] = []

function Probe(props: { run: RunSummary | null; known?: RunSummary[]; given?: BaselineRun | null }) {
  return <pre>{JSON.stringify(useBaselineRun(props.run, props.known ?? NONE, onForbidden, props.given))}</pre>
}

async function render(props: Parameters<typeof Probe>[0]): Promise<Load<Pick<RunSummary, "run_id" | "started_at" | "headline">>> {
  await act(async () => root.render(<Probe {...props} />))
  await act(async () => { await Promise.resolve() })
  return JSON.parse(host.textContent ?? "null")
}

beforeEach(() => {
  getRun.mockReset()
  host = document.createElement("div")
  root = createRoot(host)
})
afterEach(() => act(() => root.unmount()))

describe("wi_ux2_10 useBaselineRun", () => {
  it("takes the detail's baseline_run and reads nothing", async () => {
    const seen = await render({ run, given })

    expect(getRun).not.toHaveBeenCalled()
    expect(seen).toEqual({ status: "ready", data: given })
  })

  it("reads the baseline run when the detail doesn't give it", async () => {
    const baseline = runSummary({ run_id: BASE, started_at: "2026-10-28T09:00:00Z" })
    getRun.mockResolvedValue(runDetail({}, baseline))

    const seen = await render({ run })

    expect(getRun).toHaveBeenCalledWith(BASE)
    expect(seen.status === "ready" && seen.data.started_at).toBe("2026-10-28T09:00:00Z")
  })

  it("reads the baseline run when the detail's names another run", async () => {
    getRun.mockResolvedValue(runDetail({}, runSummary({ run_id: BASE })))

    await render({ run, given: { ...given, run_id: "run-c" } })

    expect(getRun).toHaveBeenCalledWith(BASE)
  })

  it("reads the baseline run when the detail gives none for a run with another baseline", async () => {
    getRun.mockResolvedValue(runDetail({}, runSummary({ run_id: BASE })))

    await render({ run, given: null })

    expect(getRun).toHaveBeenCalledWith(BASE)
  })

  it("reads nothing for a run that is its own baseline", async () => {
    await render({ run: { ...run, baseline: { ...run.baseline!, run_id: RUN } }, given: null })

    expect(getRun).not.toHaveBeenCalled()
  })

  it("takes a listed run before the detail's", async () => {
    const listed = runSummary({ run_id: BASE, started_at: "2026-10-27T08:00:00Z" })

    const seen = await render({ run, known: [listed], given })

    expect(getRun).not.toHaveBeenCalled()
    expect(seen).toEqual({ status: "ready", data: listed })
  })
})
