// @vitest-environment jsdom
// W9 Chat's first save, "Save as a new benchmark" with a name, then the chat's next
// round. After a save the panel says what was saved and offers Open the benchmark, through the round that follows; a
// further press never makes a second benchmark: Save waits until the draft changes, and then writes the next version
// of the same benchmark. Synthetic ids and names only.
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { AgentStream, AgentStreamHandlers } from "@/components/agent-runtime/rounds"
import type { Draft } from "@/types"
import { ApiError } from "@/lib/api"

const api = vi.hoisted(() => ({
  listGenieOneEvalQuestionSets: vi.fn(async () => []),
  listGenieOneEvalRuns: vi.fn(async () => []),
  getModels: vi.fn(async () => []),
  getGenieOneEvalRun: vi.fn(async () => { throw new Error("not read in this test") }),
  listGenieOneEvalRunRecommendations: vi.fn(async () => ({ built: false, detail: "" })),
}))
vi.mock("@/lib/api", async (importOriginal) => ({ ...(await importOriginal<typeof import("@/lib/api")>()), ...api }))
vi.mock("@/components/genie-one-eval/v2/shell/useMe", () => ({ useMe: () => null }))
vi.mock("@/hooks/useRunProgress", () => ({
  useRunProgress: () => ({ progress: null, failures: 0, updatedAt: null, forbidden: false, error: null }),
}))

import ChatFace from "./index"
import { OPEN_BENCHMARK_TEXT, SAVE_NEW_TEXT, SAVE_TIMED_OUT_TEXT } from "./chat-copy"
import type { DraftClient } from "./draft-types"
import { answerScript, fakeLiveAsk } from "./live-ask-fake"

const DRAFT = "d1".repeat(16)
const BENCH = "bench_w9"
const NAME = "Store checks"

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  const data = new Map<string, string>()
  vi.stubGlobal("localStorage", {
    getItem: (k: string) => data.get(k) ?? null,
    setItem: (k: string, v: string) => { data.set(k, v) },
    removeItem: (k: string) => { data.delete(k) },
  })
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
  vi.unstubAllGlobals()
})

const q = (id: string) => host.querySelector<HTMLElement>(`[data-testid="${id}"]`)
const settle = async () => { for (let i = 0; i < 6; i++) await act(async () => { await new Promise((r) => setTimeout(r, 0)) }) }

/** The server's draft store, as save_draft keeps it: a save sets the draft's target (benchmark and version). */
function server() {
  let row: Draft = {
    draft_id: DRAFT, name: "Chat questions", owner: "a", revision: 2, created_at: "", updated_at: "",
    benchmark_id: null, base_version: null,
    questions: [{ id: "q1", question: "How many stores opened?", expected_answer: "Four.", expected_facts: [], expected_sources: [], graded_by: "u" }],
  }
  let benchmarks = 0
  let savedRevision: number | null = null
  let loseNextReply = false
  const client: Required<Pick<DraftClient, "read" | "edit" | "save" | "startRun" | "benchmarks" | "versionItems">> = {
    read: vi.fn(async () => row),
    edit: vi.fn(async (_id: string, revision: number) => { row = { ...row, revision: revision + 1 }; return row }),
    save: vi.fn(async (_id: string, revision: number, name?: string) => {
      void name
      const reply = () => ({ benchmark_id: row.benchmark_id!, version: row.base_version!, question_set_ref: `main.demo.benchmark_${row.benchmark_id}__b${row.base_version}`, skipped: 0 })
      // As the core: the revision it saved answers the same reply, writing nothing.
      if (row.benchmark_id && savedRevision === revision) return reply()
      // A draft with no target starts a new benchmark (a second one, if pressed again without one).
      if (!row.benchmark_id) { benchmarks += 1; row = { ...row, benchmark_id: benchmarks === 1 ? BENCH : `${BENCH}_${benchmarks}`, base_version: 0 } }
      row = { ...row, base_version: (row.base_version ?? 0) + 1 }
      savedRevision = revision
      if (loseNextReply) { loseNextReply = false; throw new ApiError("Request timed out. Please try again.", 408) }
      return reply()
    }),
    startRun: vi.fn(),
    benchmarks: vi.fn(async () => (row.benchmark_id ? [{ benchmark_id: row.benchmark_id, name: NAME, owner: "a", source: "authored" as const,
      scope_id: null, latest_version: row.base_version, created_at: "2026-12-04T10:00:00Z" }] : [])),
    versionItems: vi.fn(async () => [{ question_id: "q1", graded_by: "u" }] as never),
  }
  return { client, benchmarksMade: () => benchmarks, loseNextReply: () => { loseNextReply = true } }
}

function scripted() {
  const turns: { body: unknown; h: AgentStreamHandlers }[] = []
  const stream: AgentStream = (body, h) => { turns.push({ body, h }); return () => {} }
  return { turns, stream }
}

/** A round of the chat: the agent read the draft again (its tool's draft_changed), then ended. */
async function round(h: AgentStreamHandlers, revision: number) {
  await act(async () => {
    h.onEvent({ event: "session", data: { session_id: "c".repeat(32) } })
    h.onEvent({ event: "draft_changed", data: { draft_id: DRAFT, revision } })
    h.onEvent({ event: "message", data: { content: "Over to you." } })
    h.onEvent({ event: "done", data: { needs_continuation: false } })
  })
  await settle()
}

async function typeName(text: string) {
  const box = q("g1e-chat-draft-benchmark-name") as HTMLInputElement
  await act(async () => {
    Object.getOwnPropertyDescriptor(HTMLInputElement.prototype, "value")!.set!.call(box, text)
    box.dispatchEvent(new Event("input", { bubbles: true }))
  })
}

async function say(text: string) {
  const box = q("chat-input") as HTMLTextAreaElement
  await act(async () => {
    Object.getOwnPropertyDescriptor(HTMLTextAreaElement.prototype, "value")!.set!.call(box, text)
    box.dispatchEvent(new Event("input", { bubbles: true }))
  })
  await act(async () => q("chat-send")!.click())
}

async function startWithDraft(s = server()) {
  const { turns, stream } = scripted()
  const onOpenBenchmark = vi.fn()
  await act(async () => root.render(<ChatFace stream={stream} drafts={s.client} onOpenBenchmark={onOpenBenchmark} sessions={null} />))
  await say("Add a question")
  await round(turns[0].h, 2)
  return { s, turns, onOpenBenchmark }
}

describe("W9 Chat's first save: what was saved stays said, and no second press makes a duplicate", () => {
  it("after Save as a new benchmark, the panel says version 1 and offers Open the benchmark, through the chat's next round", async () => {
    const { s, turns, onOpenBenchmark } = await startWithDraft()
    expect(q("g1e-chat-draft-save")?.textContent).toBe(SAVE_NEW_TEXT)
    await typeName(NAME)
    await act(async () => q("g1e-chat-draft-save")!.click())
    await settle()
    expect(s.client.save).toHaveBeenCalledWith(DRAFT, 2, NAME)

    // The panel's note starts the chat's next round; its tool reads the draft again (now targeting the benchmark).
    expect(turns.length).toBe(2)
    expect(q("g1e-chat-status")?.textContent).toBe("Thinking…")
    expect(host.querySelectorAll('[data-testid="chat-user-message"]')).toHaveLength(1)
    expect(host.querySelectorAll('[data-testid="chat-edit"]')).toHaveLength(1)
    await round(turns[1].h, 2)

    expect(q("g1e-chat-draft-saved-version")?.textContent).toBe("Saved as version 1 of the benchmark.")
    const open = q("g1e-chat-draft-open-benchmark")
    expect(open?.textContent).toBe(OPEN_BENCHMARK_TEXT)
    await act(async () => open!.click())
    expect(onOpenBenchmark).toHaveBeenCalledWith(BENCH, 1)
  })

  it("a second press with the draft unchanged saves nothing: Save waits for a change", async () => {
    const { s, turns } = await startWithDraft()
    await typeName(NAME)
    await act(async () => q("g1e-chat-draft-save")!.click())
    await settle()
    await round(turns[1].h, 2)

    const save = q("g1e-chat-draft-save") as HTMLButtonElement
    expect(save.disabled).toBe(true)
    await act(async () => save.click())
    await settle()
    expect(s.client.save).toHaveBeenCalledTimes(1)
    expect(s.benchmarksMade()).toBe(1)
  })

  it("once the draft changes, Save writes the same benchmark's next version, never a new benchmark", async () => {
    const { s, turns } = await startWithDraft()
    await typeName(NAME)
    await act(async () => q("g1e-chat-draft-save")!.click())
    await settle()
    await round(turns[1].h, 2)

    // The agent edits the draft in the person's next round: its next revision.
    await act(async () => { await s.client.edit(DRAFT, 2, []) })
    await say("Add the year to q1")
    await round(turns[turns.length - 1].h, 3)
    const save = q("g1e-chat-draft-save") as HTMLButtonElement
    expect(save.disabled).toBe(false)
    expect(q("g1e-chat-draft-saved")?.textContent).toContain("not in version 1")
    expect(save.textContent).toContain("Save as version 2")
    expect(q("g1e-chat-workspace-toggle")?.textContent).toContain("Review & save")
    await act(async () => save.click())
    await settle()
    expect(s.client.save).toHaveBeenCalledTimes(2)
    expect(s.client.save).toHaveBeenLastCalledWith(DRAFT, 3, undefined)
    expect(s.benchmarksMade()).toBe(1)
    expect(q("g1e-chat-draft-saved-version")?.textContent).toBe("Saved as version 2 of the benchmark.")
  })

  it("a save whose reply is lost (timed out) after the server wrote it: the panel reads the draft again, says so, and the next press answers the same version, no new benchmark", async () => {
    const s = server()
    s.loseNextReply()
    const { turns } = await startWithDraft(s)
    await typeName(NAME)
    await act(async () => q("g1e-chat-draft-save")!.click())
    await settle()

    expect(host.textContent).not.toContain("Something went wrong with the draft. Try again.")
    expect(q("g1e-chat-draft-error")?.textContent).toBe(SAVE_TIMED_OUT_TEXT)
    // The draft read again names its benchmark: the footer saves into it, and asks no new name.
    expect(q("g1e-chat-draft-save")?.textContent).toBe(`Save to ${NAME}`)
    expect(q("g1e-chat-draft-benchmark-name")).toBeNull()
    void turns
    await act(async () => q("g1e-chat-draft-save")!.click())
    await settle()
    expect(s.benchmarksMade()).toBe(1)
    expect(s.client.save).toHaveBeenLastCalledWith(DRAFT, 2, undefined)  // into the benchmark the draft now targets
    expect(q("g1e-chat-draft-saved-version")?.textContent).toBe("Saved as version 1 of the benchmark.")
  })
})

describe("Return from Questions to the correct benchmark in Chat", () => {
  const target = { benchmarkId: BENCH, name: NAME, version: 2, question: { id: "q1", text: "Net revenue?" } }
  async function open(options: { mismatch?: boolean; dirty?: boolean; incomplete?: boolean; facts?: string[]; failedItems?: boolean } = {}) {
    const { stream, turns } = scripted()
    const live = fakeLiveAsk(answerScript({ end: options.incomplete ? "incomplete" : "done" }))
    const question = { id: "q1", question: "Net revenue?", origin: "chat" as const, expected_answer: "$3M",
      expected_facts: options.facts ?? [], expected_sources: [], graded_by: "a", verdict_trace_id: "old" }
    const row: Draft = { draft_id: DRAFT, name: NAME, owner: "a", revision: 4, created_at: "", updated_at: "",
      benchmark_id: BENCH, base_version: options.mismatch ? 3 : 2, questions: [question] }
    let fail = options.failedItems
    const client: DraftClient = {
      read: vi.fn(async () => row), create: vi.fn(), startRun: vi.fn(),
      drafts: vi.fn(async () => [{ ...row, base_version: 2, question_count: 1, revision_saved: !options.dirty }]),
      versions: vi.fn(async () => [{ benchmark_id: BENCH, version: 2, dataset_ref: "dataset2", created_at: null, item_count: 1 }]),
      versionItems: vi.fn(async () => {
        if (fail) { fail = false; throw new Error("Offline") }
        return [{ question_id: "q1", question: question.question, origin: "chat", graded_by: "a" }] as never
      }),
      edit: vi.fn<DraftClient["edit"]>(async (_, revision, edits) => ({ ...row, revision: revision + 1, questions: [{
        ...question, expected_answer: "$4.2M", verdict_trace_id: "tr-1", expected_facts: edits[1]?.expected_facts ?? question.expected_facts,
      }] })),
      save: vi.fn(async () => ({ benchmark_id: BENCH, version: 3, question_set_ref: `main.demo.benchmark_${BENCH}__b3`, skipped: 0 })),
    }
    await act(async () => root.render(<ChatFace entry={target} stream={stream} drafts={client} live={live} sessions={null} />))
    await settle()
    return { client, live, turns }
  }

  async function ask() {
    vi.useFakeTimers()
    try {
      await act(async () => q("g1e-live-ask")!.click())
      await act(async () => vi.advanceTimersByTimeAsync(50))
    } finally {
      vi.useRealTimers()
    }
  }

  it("asks only on request, keeps feedback separate, then explicitly updates the draft and saves the new version once", async () => {
    const { client, live, turns } = await open()
    expect(q("g1e-live-answer")?.textContent).toContain("Net revenue?")
    expect(live.asked).toEqual([])
    expect(turns).toHaveLength(0)
    expect(client.create).not.toHaveBeenCalled()
    expect((q("g1e-chat-draft-save") as HTMLButtonElement).disabled).toBe(true)
    await ask()
    expect(live.asked).toEqual([{ draft_id: DRAFT, question_id: "q1", question: "Net revenue?" }])
    await act(async () => q("g1e-live-right")!.click())
    expect(client.edit).not.toHaveBeenCalled()
    expect(q("g1e-use-ground-truth")?.textContent).toContain("Use as ground truth")
    await act(async () => { const use = q("g1e-use-ground-truth")!; use.click(); use.click() })
    expect(client.edit).toHaveBeenCalledTimes(1)
    expect(client.edit).toHaveBeenCalledWith(DRAFT, 4, [{ op: "accept_answer", question_id: "q1", observation_ref: "obs-1" }])
    expect(q("g1e-chat-draft-save")?.textContent).toContain("Save as version 3")
    expect(client.save).not.toHaveBeenCalled()
    await act(async () => q("g1e-chat-draft-save")!.click())
    expect(client.save).toHaveBeenCalledWith(DRAFT, 5, undefined)
    expect(q("g1e-chat-draft-saved-version")?.textContent).toContain("version 3")
    expect(turns[0].body).toMatchObject({ notes: expect.arrayContaining([{ kind: "draft_opened", draft_id: DRAFT }]) })
    expect(live.asked).toHaveLength(1)
  })

  it("keeps the benchmark binding on both Retry and the next message after a refused handoff", async () => {
    const { turns } = await open()
    await say("Add a question about returns")
    const refusal = { status: 422, message: "notes[0]: no such draft" }
    await act(async () => turns[0].h.onDrop(refusal))
    await act(async () => q("chat-retry")!.click())
    await act(async () => turns[1].h.onDrop(refusal))
    await say("Add a question about revenue")
    expect(turns).toHaveLength(3)
    for (const turn of turns) expect(turn.body).toMatchObject({ notes: [{ kind: "draft_opened", draft_id: DRAFT }] })
  })

  it("keeps the binding when a connection drops before the session starts and the user types again", async () => {
    const { turns } = await open()
    await say("Add a question about returns")
    await act(async () => turns[0].h.onDrop())
    await say("Add a question about revenue")
    expect(turns[1].body).toMatchObject({ notes: [{ kind: "draft_opened", draft_id: DRAFT }] })
  })

  it("recovers a newer draft without asking again or encouraging a duplicate question", async () => {
    const { client, live } = await open({ dirty: true })
    expect(q("g1e-chat-draft-save")?.textContent).toContain("Save as version 3")
    expect(client.read).toHaveBeenCalledTimes(1)
    expect(live.asked).toHaveLength(0)
    expect(client.create).not.toHaveBeenCalled()
  })

  it("creates a targeted draft only if absent, never asks on entry and refuses a changed saved question", async () => {
    const { client } = await open()
    const { openBenchmarkDraft } = await import("./benchmark-entry")
    const draft = await client.read(DRAFT)
    const create = vi.fn(async () => ({ ...draft, revision: 1 }))
    const fresh = { ...client, drafts: async () => [], create }
    expect(await openBenchmarkDraft(target, fresh, () => true)).toMatchObject({ unchanged: true, draft: { benchmark_id: BENCH } })
    expect(create).toHaveBeenCalledWith(NAME, BENCH)
    expect(await openBenchmarkDraft({ ...target, resumeId: DRAFT }, fresh, () => true)).toBeNull()
    expect(await openBenchmarkDraft({ ...target, question: { id: "q1", text: "Another question?" } }, fresh, () => true)).toBeNull()
    expect(await openBenchmarkDraft(target, fresh, () => false)).toBeNull()
    expect(create).toHaveBeenCalledTimes(1)
  })

  it("does not offer to keep an incomplete answer", async () => {
    const { client } = await open({ incomplete: true })
    await ask()
    await act(async () => q("g1e-live-right")!.click())
    expect(q("g1e-use-ground-truth")).toBeNull()
    expect(client.edit).not.toHaveBeenCalled()
  })

  it.each(["keep", "clear"])("requires an explicit choice to %s old facts and applies it in the same revision", async (choice) => {
    const { client } = await open({ facts: ["$3M"] })
    await ask()
    await act(async () => q("g1e-live-right")!.click())
    const use = q("g1e-use-ground-truth") as HTMLButtonElement
    expect(use.disabled).toBe(true)
    const options = host.querySelectorAll<HTMLInputElement>('input[type="radio"]')
    await act(async () => options[choice === "keep" ? 0 : 1].click())
    await act(async () => use.click())
    expect(client.edit).toHaveBeenCalledWith(DRAFT, 4, [
      { op: "accept_answer", question_id: "q1", observation_ref: "obs-1" },
      ...(choice === "clear" ? [{ op: "edit", question_id: "q1", expected_facts: [] }] : []),
    ])
    expect(q("g1e-use-ground-truth")).toBeNull()
    expect(client.save).not.toHaveBeenCalled()
    await act(async () => q("g1e-live-wrong")!.click())
    expect(client.edit).toHaveBeenCalledTimes(1)
    expect(q("g1e-answer-judging")?.textContent).toContain("still in your draft")
  })

  it("checks the saved question before offering an ask and recovers without starting a second draft", async () => {
    const { client, live } = await open({ failedItems: true })
    expect(q("g1e-live-ask")).toBeNull()
    await act(async () => q("g1e-recheck-saved-question")!.click())
    expect(q("g1e-live-ask")).not.toBeNull()
    expect(client.versionItems).toHaveBeenCalledTimes(2)
    expect(client.create).not.toHaveBeenCalled()
    expect(live.asked).toHaveLength(0)
  })

  it("a Wrong replay gives feedback, not a new draft grade", async () => {
    const { client } = await open()
    await ask()
    await act(async () => q("g1e-live-wrong")!.click())
    expect(q("g1e-use-ground-truth")).toBeNull()
    expect(client.edit).not.toHaveBeenCalled()
    expect(client.save).not.toHaveBeenCalled()
  })

  it("doesn't switch to a newer version silently", async () => {
    const { client, turns } = await open({ mismatch: true })
    expect(host.querySelector('[role="alert"]')?.textContent).toContain("latest version")
    expect(q("g1e-live-ask")).toBeNull()
    expect(client.edit).not.toHaveBeenCalled()
    expect(turns).toHaveLength(0)
  })
})
