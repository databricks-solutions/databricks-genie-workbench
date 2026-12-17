// @vitest-environment jsdom
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, expect, it, vi } from "vitest"
import { groupSets } from "@/lib/genie-one-eval-v2"
import type { Draft } from "@/types"
import { recommendation, runSummary, RUN_ID } from "../fixtures"
import { MessageActionCard } from "./MessageActions"
import type { MessageAction } from "./message-actions"
import { useDraft } from "./useDraft"

const api = vi.hoisted(() => ({
  getAskingGroupChoice: vi.fn(async () => null),
  listGenieOneEvalRunRecommendations: vi.fn(),
  markGenieOneEvalRecommendationApplied: vi.fn(),
}))
vi.mock("@/lib/api", async (original) => ({ ...await original<typeof import("@/lib/api")>(), ...api }))

const draft: Draft = {
  draft_id: "d1", revision: 4, owner: "tester", name: "Sales", created_at: "", updated_at: "",
  benchmark_id: "sales", base_version: 2,
  questions: [{ id: "q1", question: "Revenue?", expected_answer: null, expected_facts: [], expected_sources: [] }],
}
const target = { draftId: draft.draft_id, revision: draft.revision }
const saved = { benchmark_id: "sales", version: 3, question_set_ref: "main.demo.benchmark_sales__b3", skipped: 0 }
const started = { run_id: RUN_ID, job_run_id: 7 }
const fix = recommendation({ recommendation_id: "f1", run_id: RUN_ID, lever: "comment", fix_state: "proposed" })
const applied = { ...fix, fix_state: "applied" }
const mark = api.markGenieOneEvalRecommendationApplied
const client = { read: vi.fn(async () => draft), edit: vi.fn(), save: vi.fn(), startRun: vi.fn(), versionItems: vi.fn(async () => []) }
const onNote = vi.fn(), onRun = vi.fn(), onFixesChanged = vi.fn()
const runs = [runSummary()]
const sets = { sets: [], runs, groups: groupSets([], runs), loading: false, error: null, setsLoading: false, runsLoading: false,
  setsError: null, runsError: null, reload: vi.fn(), reloadRuns: vi.fn(), refresh: vi.fn() }
const live = { client: { stream: vi.fn(), verdict: vi.fn(), current: vi.fn() }, sessionId: "s", runId: null, onStarted: vi.fn() }
let root: Root
let host: HTMLDivElement

function Write({ action }: { action: MessageAction }) {
  const state = useDraft({ client, draftId: draft.draft_id, changed: 0, onNote, onRun })
  return <>
    <output>{state.saved ? `Saved ${state.saved.version}` : "Unsaved"}</output>
    <MessageActionCard action={action} ctx={{ draft: state, sets, live, onNote, onFixesChanged, fixesRead: 0, onForbidden: vi.fn() }} />
  </>
}

beforeEach(() => {
  vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true)
  vi.clearAllMocks()
  host = document.createElement("div")
  root = createRoot(host)
  api.listGenieOneEvalRunRecommendations.mockResolvedValue({ built: true, data: { run_id: RUN_ID, ready: true, status: "succeeded",
    groups: [{ owner_role: fix.owner_role, owner_ref: fix.owner_ref, levers: [{ lever: fix.lever,
      recommendations: [fix, { ...fix, recommendation_id: "f2" }] }] }] } })
})
afterEach(() => {
  act(() => root.unmount())
  vi.unstubAllGlobals()
})

async function press(action: MessageAction) {
  await act(async () => root.render(<Write action={action} />))
  client.versionItems.mockClear()
  const name = action.action.replace("_", "-")
  await act(async () => host.querySelector<HTMLButtonElement>(`[data-testid="g1e-chat-message-${name}"]`)!.click())
}

it.each([
  {}, { ...saved, benchmark_id: "other", question_set_ref: "main.demo.benchmark_other__b3" },
  { ...saved, version: 1, question_set_ref: "main.demo.benchmark_sales__b1" },
  { ...saved, version: 2, question_set_ref: "main.demo.benchmark_sales__b2" },
  { ...saved, version: 5, question_set_ref: "main.demo.benchmark_sales__b5" },
  { ...saved, version: "3" }, { ...saved, version: 2.5 }, { ...saved, question_set_ref: " " },
  { ...saved, question_set_ref: "main.demo.benchmark_other__b3" }, { ...saved, question_set_ref: "main.demo.benchmark_sales__b2" },
  ...[
    "main.demo.dataset_other", "ref", "/Volumes/main/demo/sales.yaml", "benchmark_sales__b3",
    "demo.benchmark_sales__b3", "extra.main.demo.benchmark_sales__b3", "/path/main.demo.benchmark_sales__b3",
    "main..benchmark_sales__b3", "main.bad-schema.benchmark_sales__b3", "main.demo.benchmark_sales__b03",
    ` ${saved.question_set_ref}`, `${saved.question_set_ref} `, `${saved.question_set_ref}\n`,
  ].map((question_set_ref) => ({ ...saved, question_set_ref })),
  { ...saved, skipped: undefined }, { ...saved, skipped: -1 }, { ...saved, skipped: 0.5 }, { ...saved, skipped: 2 },
])("keeps both surfaces unsaved on an unconfirmed Save %j", async (reply) => {
  client.save.mockResolvedValueOnce(reply)
  await press({ action: "save", ...target })
  expect(host.querySelector("output")?.textContent).toBe("Unsaved")
  expect(host.textContent).not.toContain("Saved")
  expect(host.querySelector("[role=alert]")?.textContent).toMatch(/couldn’t confirm the save/i)
  expect(client.save).toHaveBeenCalledOnce()
  expect(client.read).toHaveBeenCalledOnce()
  expect(client.versionItems).not.toHaveBeenCalled()
  expect(onNote).not.toHaveBeenCalled()
})

it.each(["Sales", "a".repeat(65), "sales__v0123abcd", "sales/other"])("rejects an invalid new benchmark key %s even if the suffix matches", async (benchmark_id) => {
  client.read.mockResolvedValueOnce({ ...draft, benchmark_id: null, base_version: null })
  client.save.mockResolvedValueOnce({ ...saved, benchmark_id, question_set_ref: `main.demo.benchmark_${benchmark_id}__b3` })
  await press({ action: "save", ...target })
  expect(host.querySelector("output")?.textContent).toBe("Unsaved")
  expect(host.querySelector("[role=alert]")?.textContent).toMatch(/couldn’t confirm the save/i)
  expect(client.versionItems).not.toHaveBeenCalled()
  expect(onNote).not.toHaveBeenCalled()
})

it("confirms the exact normalized key and multi-digit version in a qualified benchmark name", async () => {
  const benchmark_id = `q4-us-${"a".repeat(58)}`
  const question_set_ref = `Main_1.Demo2.benchmark_q4_us_${"a".repeat(58)}__b12`
  client.read.mockResolvedValueOnce({ ...draft, benchmark_id, base_version: 11 })
  client.save.mockResolvedValueOnce({ ...saved, benchmark_id, version: 12, question_set_ref })
  await press({ action: "save", ...target })
  expect(host.querySelector("output")?.textContent).toBe("Saved 12")
  expect(client.versionItems).toHaveBeenCalledExactlyOnceWith(benchmark_id, 12)
  expect(onNote).toHaveBeenCalledExactlyOnceWith({ kind: "draft_saved", draft_id: "d1", revision: 4, question_set_ref })
})

it("requires a benchmark identity even when the draft has no target yet", async () => {
  client.read.mockResolvedValueOnce({ ...draft, benchmark_id: null, base_version: null })
  client.save.mockResolvedValueOnce({ benchmark_id: " ", version: 1, question_set_ref: "ref", skipped: 0 })
  await press({ action: "save", ...target })
  expect(host.querySelector("output")?.textContent).toBe("Unsaved")
  expect(onNote).not.toHaveBeenCalled()
})

it("rejects a different version on an explicit retry after a first-save timeout and read-back", async () => {
  client.read.mockResolvedValueOnce({ ...draft, benchmark_id: null, base_version: null })
    .mockResolvedValueOnce({ ...draft, base_version: 1 })
  client.save.mockRejectedValueOnce({ status: 408 }).mockResolvedValueOnce(saved)
  await press({ action: "save", ...target })
  expect(client.save).toHaveBeenCalledOnce()
  await press({ action: "save", ...target })
  expect(client.save).toHaveBeenCalledTimes(2)
  expect(host.querySelector("output")?.textContent).toBe("Unsaved")
  expect(onNote).not.toHaveBeenCalled()
})

it.each([
  {}, { run_id: RUN_ID }, { ...started, run_id: " " }, { ...started, run_id: 12 }, { ...started, run_id: "not-a-run" },
  { ...started, job_run_id: "7" }, { ...started, job_run_id: 1.5 }, { ...started, job_run_id: 0 },
])("does not announce or open an unconfirmed Run %j", async (reply) => {
  client.startRun.mockResolvedValueOnce(reply)
  await press({ action: "run", ...target, questionSetRef: saved.question_set_ref })
  expect(host.querySelector("[role=alert]")?.textContent).toMatch(/couldn’t confirm.*check runs/i)
  expect(host.textContent).not.toContain("Run started")
  expect(client.startRun).toHaveBeenCalledOnce()
  expect(onNote).not.toHaveBeenCalled()
  expect(onRun).not.toHaveBeenCalled()
})

it.each([
  {}, { ...applied, run_id: "another" }, { ...applied, recommendation_id: "f2" }, fix, { ...applied, target_ref: "different" },
])("stops the batch at an unconfirmed Mark #%#", async (reply) => {
  mark.mockResolvedValueOnce(reply).mockResolvedValue({ ...applied, recommendation_id: "f2" })
  await press({ action: "mark_applied", runId: RUN_ID, fixId: "f1" })
  expect(host.querySelector("[role=alert]")?.textContent).toMatch(/couldn’t confirm.*check fixes/i)
  expect(host.textContent).not.toMatch(/Marked applied|1 of 2/)
  expect(mark).toHaveBeenCalledExactlyOnceWith("f1")
  expect(onNote).not.toHaveBeenCalled()
  expect(onFixesChanged).not.toHaveBeenCalled()
})

it("counts only the confirmed member if the second Mark repeats the first receipt", async () => {
  mark.mockResolvedValue(applied)
  await press({ action: "mark_applied", runId: RUN_ID, fixId: "f1" })
  expect(host.querySelector("[role=alert]")?.textContent).toMatch(/1 of 2.*confirm.*fixes/i)
  expect(mark).toHaveBeenCalledTimes(2)
  expect(onNote).not.toHaveBeenCalled()
  expect(onFixesChanged).not.toHaveBeenCalled()
})

it("announces a matching save and opens the confirmed run exactly once", async () => {
  client.save.mockResolvedValueOnce(saved)
  client.startRun.mockResolvedValueOnce(started)
  await press({ action: "save", ...target })
  expect(host.textContent).toContain("Saved as version 3")
  await press({ action: "run", ...target, questionSetRef: saved.question_set_ref })
  expect(host.textContent).toContain("Run started")
  expect(onNote.mock.calls).toEqual([
    [{ kind: "draft_saved", draft_id: "d1", revision: 4, question_set_ref: saved.question_set_ref }],
    [{ kind: "run_started", run_id: RUN_ID }],
  ])
  expect(onRun).toHaveBeenCalledExactlyOnceWith(RUN_ID)
})
