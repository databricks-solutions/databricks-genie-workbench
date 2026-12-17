// @vitest-environment jsdom
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { ChangeSummary, RunSummary } from "@/types"
import { runSummary } from "../fixtures"

const api = vi.hoisted(() => ({
  listGenieOneEvalQuestionSets: vi.fn(),
  listGenieOneEvalRuns: vi.fn(),
  getGenieOneEvalRunChanges: vi.fn(),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))

/** The Screens fix list, as the panel mounts it: these tests pin what the panel hands it, not the list itself. */
const fixes = vi.hoisted(() => ({ props: [] as Record<string, unknown>[] }))
vi.mock("@/components/genie-one-eval/v2/fixes/Fixes", () => ({
  Fixes: (props: Record<string, unknown>) => {
    fixes.props.push(props)
    return <div data-testid="screens-fixes" data-run={(props.run as RunSummary).run_id} />
  },
}))

import { ChatPanel } from "./ChatPanel"

const A = "c0ffee00-feed-4ace-8bad-decafbad0001"
const B = "c0ffee00-feed-4ace-8bad-decafbad0002"
const COMPARABLE: ChangeSummary = {
  with_run_id: B, comparable: true, reason: null, versions_differ: false, shared_questions: 40,
  evaluable_in_both: 37, improved: 3, regressed: 1, unchanged: 33, delta_pts: 5,
}
const RUN_A = runSummary({ run_id: A, question_set_name: "finance", started_at: "2026-11-30T10:00:00Z", vs_baseline: COMPARABLE })
const RUN_B = runSummary({ run_id: B, question_set_name: "ops", started_at: "2026-11-29T09:00:00Z", vs_baseline: null })

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.clearAllMocks()
  fixes.props = []
  api.listGenieOneEvalQuestionSets.mockResolvedValue([])
  api.listGenieOneEvalRuns.mockResolvedValue([RUN_A, RUN_B])
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

const q = (id: string) => host.querySelector<HTMLElement>(`[data-testid="${id}"]`)

async function render(props: Partial<Parameters<typeof ChatPanel>[0]> = {}) {
  const onSelectRun = vi.fn()
  await act(async () => root.render(<ChatPanel selectedRunId={null} onSelectRun={onSelectRun} {...props} />))
  return onSelectRun
}

describe("Chat 2: the panel's fixes", () => {
  it("offers the newest runs to pick, by set and time", async () => {
    await render()

    const options = [...host.querySelectorAll<HTMLOptionElement>('[data-testid="g1e-chat-run-picker"] option')]
    expect(options.map((o) => o.value)).toEqual(["", A, B])
    expect(options[1].textContent).toContain("finance")
    expect(options[1].textContent).toContain("Run of 30 Nov")
  })

  it("picking a run tells the chat", async () => {
    const onSelectRun = await render()

    const picker = q("g1e-chat-run-picker") as HTMLSelectElement
    await act(async () => {
      picker.value = B
      picker.dispatchEvent(new Event("change", { bubbles: true }))
    })

    expect(onSelectRun).toHaveBeenCalledWith(B)
  })

  it("shows the chosen run's fixes with the Screens list, given the runs it compares with", async () => {
    await render({ selectedRunId: A })

    expect(q("screens-fixes")?.dataset.run).toBe(A)
    const props = fixes.props.at(-1)!
    expect((props.runs as RunSummary[]).map((r) => r.run_id)).toEqual([A, B])
  })

  it("shows what changed since the baseline with the Screens card", async () => {
    await render({ selectedRunId: A })

    expect(q("g1e-changes-of")?.textContent).toBe("Of the 37 checked in both:")
  })

  it("opening a fix's questions opens the run in Screens", async () => {
    const onOpenRun = vi.fn()
    await render({ selectedRunId: A, onOpenRun })

    const open = fixes.props.at(-1)!.onOpenQuestions as (runId: string, filter?: unknown) => void
    await act(async () => open(A, { label: "From this fix", questionIds: ["q1"], token: "fix:x" }))

    expect(onOpenRun).toHaveBeenCalledWith(A, { filter: { label: "From this fix", questionIds: ["q1"], token: "fix:x" } })
  })

  it("without a way to open Screens, says where to look instead of doing nothing", async () => {
    await render({ selectedRunId: A })

    const open = fixes.props.at(-1)!.onOpenQuestions as (runId: string) => void
    await act(async () => open(A))

    expect(q("g1e-chat-open-note")?.textContent).toContain("Benchmarks")
  })

  it("with no run chosen, says how to choose one", async () => {
    await render()

    expect(q("screens-fixes")).toBeNull()
    expect(q("g1e-chat-panel-hint")?.textContent).toContain("Pick a run")
  })

  it("with no runs at all, says so", async () => {
    api.listGenieOneEvalRuns.mockResolvedValue([])
    await render()

    expect(q("g1e-chat-panel-hint")?.textContent).toContain("No runs yet")
  })

  it("a run the list no longer holds isn't shown as someone else's", async () => {
    await render({ selectedRunId: "c0ffee00-feed-4ace-8bad-decafbad0009" })

    expect(q("screens-fixes")).toBeNull()
    expect(q("g1e-chat-panel-hint")?.textContent).toContain("isn't among the newest runs")
  })

  it("a failed read says so and offers to try again", async () => {
    api.listGenieOneEvalRuns.mockRejectedValue(new Error("boom"))
    await render()

    expect(q("g1e-chat-panel-error")?.textContent).toContain("Couldn't load the runs")
    expect(q("g1e-chat-panel-retry")).not.toBeNull()
  })

  it("a retest started from the Screens list reloads the runs and tells the chat", async () => {
    const onNote = vi.fn()
    await render({ selectedRunId: A, onNote })
    const props = fixes.props.at(-1)!
    const before = api.listGenieOneEvalRuns.mock.calls.length

    await act(async () => (props.onRunsChanged as () => void)())

    expect(onNote).toHaveBeenCalledWith({ kind: "retest_started" })
    expect(api.listGenieOneEvalRuns.mock.calls.length).toBeGreaterThan(before)
  })

  it("a run just started (not yet in the list) is read in by one quiet refresh, then shown", async () => {
    const C = "c0ffee00-feed-4ace-8bad-decafbad0003"
    const RUN_C = runSummary({ run_id: C, question_set_name: "Chat questions", started_at: "2026-12-03T10:00:00Z" })
    await render()
    api.listGenieOneEvalRuns.mockResolvedValue([RUN_C, RUN_A, RUN_B])
    const before = api.listGenieOneEvalRuns.mock.calls.length

    await render({ selectedRunId: C })

    expect(api.listGenieOneEvalRuns.mock.calls.length).toBe(before + 1)
    expect(q("screens-fixes")?.dataset.run).toBe(C)
  })

  it("a run still missing after that refresh is said to be gone, and isn't refreshed again", async () => {
    await render({ selectedRunId: "c0ffee00-feed-4ace-8bad-decafbad0009" })
    const after = api.listGenieOneEvalRuns.mock.calls.length
    await render({ selectedRunId: "c0ffee00-feed-4ace-8bad-decafbad0009" })

    expect(api.listGenieOneEvalRuns.mock.calls.length).toBe(after)
    expect(q("g1e-chat-panel-hint")?.textContent).toContain("isn't among the newest runs")
  })

  it("each fix the Screens list marks applied is told to the chat, by its recommendation", async () => {
    const onNote = vi.fn()
    await render({ selectedRunId: A, onNote })
    const props = fixes.props.at(-1)!

    await act(async () => {
      ;(props.onMarkedApplied as (rec: { recommendation_id: string }) => void)({ recommendation_id: "ab".repeat(32) })
      ;(props.onMarkedApplied as (rec: { recommendation_id: string }) => void)({ recommendation_id: "cd".repeat(32) })
    })

    expect(onNote.mock.calls).toEqual([
      [{ kind: "fix_marked_applied", recommendation_id: "ab".repeat(32) }],
      [{ kind: "fix_marked_applied", recommendation_id: "cd".repeat(32) }],
    ])
  })
})
