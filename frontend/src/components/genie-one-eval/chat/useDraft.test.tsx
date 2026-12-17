// @vitest-environment jsdom
/** chat-3aq: Save waits for a grade the person pressed (its keep is the draft's edit), then writes the version from the
 * revision that holds the grade. A version is written once, so a save that read the draft before the keep landed
 * would write it ungraded. */
import { act, useEffect } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { Draft } from "@/types"
import type { DraftClient } from "./draft-types"
import { useDraft, type DraftActions } from "./useDraft"

function draftAt(revision: number, graded: boolean): Draft {
  const question = { id: "q1", question: "Revenue?", expected_answer: graded ? "4.2M" : null, expected_facts: [],
    expected_sources: [], origin: "chat", needs_facts: false, personas: {},
    graded_by: graded ? "42" : null, verdict_trace_id: graded ? "tr-1" : null, verdict_assessment_id: graded ? "a-1" : null }
  return { draft_id: "d1", name: "Revenue", owner: "42", revision, questions: [question], created_at: "", updated_at: "",
    benchmark_id: null, base_version: null, dropped_citations: [] } as unknown as Draft
}

let root: Root
let container: HTMLDivElement
let actions: DraftActions | null

function Probe({ client, draftId = "d1", changed = 0, onNote = vi.fn(), restored }: Partial<Parameters<typeof useDraft>[0]> & { client: DraftClient }) {
  const current = useDraft({ client, draftId, changed, onNote, onRun: vi.fn(), restored })
  // The hook's latest actions leave the render through an effect, so the render itself stays pure.
  useEffect(() => {
    actions = current
  })
  return null
}

beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  container = document.createElement("div")
  document.body.appendChild(container)
  root = createRoot(container)
  actions = null
})

afterEach(() => {
  act(() => root.unmount())
  container.remove()
})

describe("chat-3aq: Save and a grade pressed just before it", () => {
  it("a late save cannot cancel the in-flight read of a newer draft or relabel it saved", async () => {
    const first = draftAt(2, false)
    const changed = { ...draftAt(3, false), benchmark_id: "b", base_version: 1 }
    let finish!: () => void
    let release!: () => void
    const client: DraftClient = {
      read: vi.fn<DraftClient["read"]>().mockResolvedValueOnce(first).mockImplementationOnce(() =>
        new Promise((resolve) => { release = () => resolve(changed) })),
      save: () => new Promise((resolve) => {
        finish = () => resolve({ benchmark_id: "b", version: 1, question_set_ref: "main.demo.benchmark_b__b1", skipped: 0 })
      }),
      edit: vi.fn(), startRun: vi.fn(),
    }
    await act(async () => root.render(<Probe client={client} />))
    await act(async () => { void actions!.save() })
    await act(async () => root.render(<Probe client={client} changed={1} />))
    await act(async () => finish())
    await act(async () => release())
    expect(actions!.saved?.revision).toBe(2)
    expect(actions!.draft?.revision).toBe(3)
    expect(actions!.canSave).toBe(true)
  })

  it("waits for the grade and writes the revision that holds it, never the one read before the keep landed", async () => {
    let current = draftAt(1, false)
    const client = {
      read: vi.fn(async () => current),
      edit: vi.fn(),
      save: vi.fn(async (_id: string, revision: number) => ({ question_set_ref: "main.demo.benchmark_b1__b1", version: 1, skipped: 0, benchmark_id: "b1", revision })),
      startRun: vi.fn(),
    } as unknown as DraftClient & { save: ReturnType<typeof vi.fn>; read: ReturnType<typeof vi.fn> }

    await act(async () => { root.render(<Probe client={client} />) })
    expect(actions?.draft?.revision).toBe(1)

    // The person's Right: the verdict is pressed, and its keep (an edit to the draft) is still to land.
    let finishGrade!: () => void
    const grade = new Promise<void>((resolve) => { finishGrade = resolve })
    act(() => actions!.trackGrade!(grade))

    let saving!: Promise<boolean>
    await act(async () => { saving = actions!.save() })
    expect(client.save).not.toHaveBeenCalled()  // Save waits for the grade
    expect(actions!.finishingGrades).toBe(true)

    // The keep lands: the draft is at revision 2 and holds the grade.
    current = draftAt(2, true)
    await act(async () => { finishGrade(); await saving })

    expect(client.save).toHaveBeenCalledTimes(1)
    expect(actions!.finishingGrades).toBe(false)
    expect(client.save.mock.calls[0].slice(0, 2)).toEqual(["d1", 2])  // the revision that holds the grade
  })

  it("a save with no grade pressed saves the draft as it is, at once", async () => {
    const client = {
      read: vi.fn(async () => draftAt(1, false)),
      edit: vi.fn(),
      save: vi.fn(async (_id: string, revision: number) => ({ question_set_ref: "main.demo.benchmark_b1__b1", version: 1, skipped: 0, benchmark_id: "b1", revision })),
      startRun: vi.fn(),
    } as unknown as DraftClient & { save: ReturnType<typeof vi.fn>; read: ReturnType<typeof vi.fn> }

    await act(async () => { root.render(<Probe client={client} />) })
    await act(async () => { await actions!.save() })

    expect(client.save.mock.calls[0].slice(0, 2)).toEqual(["d1", 1])
  })
})

describe("Notebook writes belong to one draft and revision", () => {
  const receipt = { benchmark_id: "b", version: 3, skipped: 1, question_set_ref: "main.demo.benchmark_b__b3" }
  const makeClient = () => ({
    read: vi.fn(async () => draftAt(1, false)), edit: vi.fn(),
    save: vi.fn(async () => receipt), startRun: vi.fn(),
  })

  it("deduplicates both surfaces even before React commits and keeps the receipt after an edit", async () => {
    const client = makeClient()
    const onNote = vi.fn()
    await act(async () => root.render(<Probe client={client} onNote={onNote} />))
    await act(async () => { await Promise.all([actions!.save(), actions!.save()]) })
    await act(async () => { await actions!.save() })
    expect(client.save).toHaveBeenCalledTimes(1)
    expect(onNote).toHaveBeenCalledTimes(1)
    expect(actions!.draft).toMatchObject({ benchmark_id: "b", base_version: 3 })
    client.read.mockResolvedValue({ ...draftAt(2, true), benchmark_id: "b", base_version: 3 })
    await act(async () => root.render(<Probe client={client} changed={1} />))
    expect(actions!.saved).toMatchObject({ version: 3, skipped: 1, revision: 1 })
    expect(actions!.canSave).toBe(true)
    expect(client.startRun).not.toHaveBeenCalled()
  })

  it("does not adopt an unconfirmed owner or duplicated IDs from the post-grade read", async () => {
    const client = makeClient()
    await act(async () => root.render(<Probe client={client} />))
    const next = draftAt(2, true)
    for (const invalid of [{ ...next, owner: "different" }, { ...next, questions: [...next.questions, ...next.questions] }]) {
      client.read.mockResolvedValueOnce(invalid)
      await act(async () => {
        actions!.trackGrade!(Promise.resolve())
        await actions!.save()
      })
      expect(client.save).not.toHaveBeenCalled()
      expect(actions!.draft!.revision).toBe(1)
      expect(actions!.problem).toMatch(/changed|confirm/i)
    }
  })

  it("does not save to a changed target after settling a grade", async () => {
    const client = makeClient()
    await act(async () => root.render(<Probe client={client} />))
    client.read.mockResolvedValue({ ...draftAt(3, true), benchmark_id: "different", base_version: 2 })
    await act(async () => {
      actions!.trackGrade!(Promise.resolve())
      await actions!.save()
    })
    expect(client.save).not.toHaveBeenCalled()
    expect(actions!.problem).toMatch(/changed/i)
    expect(actions!.draft?.benchmark_id).toBe("different")
  })

  it("clears a failed pre-save read after reload without claiming a version", async () => {
    const client = makeClient()
    await act(async () => root.render(<Probe client={client} />))
    client.read.mockRejectedValueOnce({ status: 502 })
    await act(async () => {
      actions!.trackGrade!(Promise.resolve())
      await actions!.save()
    })
    expect(actions!.problemAt).toBe("save")
    expect(actions!.saving).toBe(false)
    await act(async () => { await actions!.retryRead!() })
    expect(actions!.problem).toBeNull()
    expect(actions!.saved).toBeNull()
    expect(actions!.canSave).toBe(true)
    expect(client.save).not.toHaveBeenCalled()
  })

  it("ignores a slow read, old grade callbacks and a late receipt after switching drafts", async () => {
    const client = makeClient()
    const onNote = vi.fn()
    await act(async () => root.render(<Probe client={client} onNote={onNote} />))
    const first = actions!
    let finish!: (v: typeof receipt) => void
    client.save.mockImplementationOnce(() => new Promise((resolve) => { finish = resolve }))
    act(() => { first.setBenchmarkName!("First"); void first.save() })
    let stale!: (d: Draft) => void
    client.read.mockImplementationOnce(() => new Promise((resolve) => { stale = resolve }))
    await act(async () => root.render(<Probe client={client} changed={1} />))
    client.read.mockResolvedValue({ ...draftAt(1, false), draft_id: "d2" })
    await act(async () => root.render(<Probe client={client} draftId="d2" />))
    await act(async () => { finish(receipt); stale(draftAt(9, true)); await first.markNeedsFacts!("q1") })
    expect(actions!.draft?.draft_id).toBe("d2")
    expect(actions!.benchmarkName).not.toBe("First")
    expect(actions!.saved).toBeNull()
    expect(client.edit).not.toHaveBeenCalled()
    expect(onNote).not.toHaveBeenCalled()
  })

  it("serializes opposite grade edits at the server's latest revision, even with a lagging read", async () => {
    const client = makeClient()
    let server = draftAt(1, false)
    let finish!: () => void
    client.edit.mockImplementationOnce(() => new Promise<Draft>((resolve) => {
      finish = () => { server = draftAt(2, true); resolve(server) }
    })).mockImplementationOnce(async (_id: string, revision: number) => {
      if (revision !== server.revision) throw { status: 409 }
      server = draftAt(3, false)
      server.questions[0].needs_facts = true
      return server
    })
    let stale!: (d: Draft) => void
    await act(async () => root.render(<Probe client={client} />))
    client.read.mockImplementationOnce(() => new Promise((resolve) => { stale = resolve }))
    await act(async () => root.render(<Probe client={client} changed={1} />))
    await act(async () => { void actions!.acceptAnswer!("q1", "obs"); void actions!.markNeedsFacts!("q1") })
    expect(client.edit).toHaveBeenCalledTimes(1)
    await act(async () => finish())
    await act(async () => stale(draftAt(1, false)))
    expect(client.edit).toHaveBeenLastCalledWith("d1", 2, [{ op: "edit", question_id: "q1", needs_facts: true }])
    expect(actions!.draft).toEqual(server)
    expect(server.questions[0].needs_facts).toBe(true)
    expect(actions!.busy).toBe(false)
  })

  it("matches an older restored reference, never the draft's newer version", async () => {
    const client = {
      ...makeClient(),
      versions: vi.fn(async () => [3, 2].map((version) => ({
        benchmark_id: "b", version, dataset_ref: `ref${version}`, item_count: null, created_at: null,
      }))),
      versionItems: vi.fn(async () => []),
    }
    client.read.mockResolvedValue({ ...draftAt(4, false), benchmark_id: "b", base_version: 3 })
    await act(async () => root.render(<Probe client={client} restored={{ revision: 2, question_set_ref: "ref2" }} />))
    expect(client.versionItems).toHaveBeenCalledExactlyOnceWith("b", 2)
    expect(actions!.savedTarget).toEqual({ benchmarkId: "b", version: 2 })
  })

  it("doesn't infer a target or a zero count when the restored ref cannot be matched", async () => {
    const client = { ...makeClient(), versions: vi.fn(async () => []), versionItems: vi.fn(async () => []) }
    client.read.mockResolvedValue({ ...draftAt(4, false), benchmark_id: "b", base_version: 3 })
    await act(async () => root.render(<Probe client={client} restored={{ revision: 2, question_set_ref: "ref2" }} />))
    expect(client.versionItems).not.toHaveBeenCalled()
    expect(actions!.savedTarget).toBeNull()
    expect(actions!.savedItems).toBeNull()
    expect(actions!.savedItemsStatus).toBe("unavailable")
  })

  it("preserves a known restored target when a later draft edit leaves that version untouched", async () => {
    const client = { ...makeClient(), versionItems: vi.fn(async () => []) }
    const restored = { revision: 1, question_set_ref: "ref2" }
    client.read.mockResolvedValue({ ...draftAt(1, false), benchmark_id: "b", base_version: 2 })
    await act(async () => root.render(<Probe client={client} restored={restored} />))
    client.read.mockResolvedValue({ ...draftAt(2, true), benchmark_id: "b", base_version: 2 })
    await act(async () => root.render(<Probe client={client} restored={restored} changed={1} />))
    expect(actions!.savedTarget).toEqual({ benchmarkId: "b", version: 2 })
    expect(client.versionItems).toHaveBeenCalledTimes(1)
  })

  it("keeps an ambiguous save visible if read-back fails and only retries the read", async () => {
    const client = makeClient()
    await act(async () => root.render(<Probe client={client} />))
    client.save.mockRejectedValueOnce({ status: 408 })
    client.read.mockRejectedValueOnce({ status: 502 })
    await act(async () => { await actions!.save() })
    expect(actions!.problem).toMatch(/may have finished/)
    expect(actions!.canSave).toBe(false)
    client.read.mockResolvedValue({ ...draftAt(1, false), benchmark_id: "b", base_version: 3 })
    await act(async () => { await actions!.retryRead!() })
    expect(actions!.canSave).toBe(true)
    expect(actions!.namesBenchmark).toBe(false)
    expect(client.save).toHaveBeenCalledTimes(1)
  })
})

describe("CH-2: a live turn attaches to its parent item, never as a question of its own", () => {
  const turnOne = { turn: 1, question: "Revenue?", expected_answer: null, expected_facts: [], expected_sources: [],
    expected_tools: [], needs_facts: false, graded_by: null, verdict_trace_id: null, verdict_assessment_id: null }

  function clientAt(draft: Draft) {
    return {
      read: vi.fn(async () => draft),
      edit: vi.fn(async () => draft),
      save: vi.fn(),
      startRun: vi.fn(),
    } as unknown as DraftClient & { edit: ReturnType<typeof vi.fn> }
  }

  it("attachTurn writes one add_turn edit on the parent item, with no add", async () => {
    const client = clientAt(draftAt(1, false))
    await act(async () => { root.render(<Probe client={client} />) })

    await act(async () => { await actions!.attachTurn!("q1", 2, "run:q1:1") })

    expect(client.edit).toHaveBeenCalledTimes(1)
    expect(client.edit.mock.calls[0].slice(0, 2)).toEqual(["d1", 1])
    expect(client.edit.mock.calls[0][2]).toEqual([{ op: "add_turn", question_id: "q1", turn: 2, observation_ref: "run:q1:1" }])
  })

  it("saveConversation writes only the turns the item doesn't hold yet, each as an add_turn on the parent", async () => {
    const base = draftAt(1, false)
    const held = { ...base, questions: [{ ...base.questions[0], turns: [turnOne, { ...turnOne, turn: 2 }] }] } as unknown as Draft
    const client = clientAt(held)
    await act(async () => { root.render(<Probe client={client} />) })

    await act(async () => { await actions!.saveConversation!("q1", ["run:q1:1", "run:q1:2", "run:q1:3"], "Find the region") })

    const edits = client.edit.mock.calls[0][2] as { op: string; question_id?: string; turn?: number }[]
    expect(edits.map((e) => [e.op, e.question_id, e.turn])).toEqual([["add_turn", "q1", 3]])
  })

  it("saveConversation with no item in the draft adds nothing: no question of its own", async () => {
    const client = clientAt(draftAt(1, false))
    await act(async () => { root.render(<Probe client={client} />) })

    let ok = true
    await act(async () => { ok = await actions!.saveConversation!("q9", ["run:q9:1", "run:q9:2"]) })

    expect(ok).toBe(false)
    expect(client.edit).not.toHaveBeenCalled()
  })
})
