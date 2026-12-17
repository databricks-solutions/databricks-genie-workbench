// @vitest-environment jsdom
/** Where the chat's draft saves, from GET /benchmarks. */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { Benchmark, Draft } from "@/types"
import type { DraftClient } from "./draft-types"
import { SaveInto } from "./SaveInto"

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

const bench = (benchmark_id: string, name: string, source: Benchmark["source"]): Benchmark =>
  ({ benchmark_id, name, owner: "a", source, scope_id: null, latest_version: 1, created_at: "" })
const client = (create = vi.fn()): DraftClient => ({
  read: vi.fn(), edit: vi.fn(), save: vi.fn(), startRun: vi.fn(), create,
  benchmarks: vi.fn(async () => [bench("finance", "Finance questions", "authored"), bench("gen", "Generated set", "generated")]),
})
const draft = (benchmark_id: string | null): Draft =>
  ({ draft_id: "d1", name: "Chat questions", owner: "a", revision: 1, questions: [], created_at: "", updated_at: "", benchmark_id })
const picker = () => host.querySelector<HTMLSelectElement>('[data-testid="g1e-chat-save-into-picker"]')!

describe("Save into", () => {
  it("offers a new benchmark and the authored ones only: a generated benchmark takes no draft", async () => {
    await act(async () => root.render(<SaveInto client={client()} draft={null} draftId={null} name="Chat questions" onOpened={vi.fn()} />))

    expect([...picker().options].map((o) => o.value)).toEqual(["", "finance"])
  })

  it("a draft's target is fixed once the draft exists, and shown", async () => {
    await act(async () => root.render(<SaveInto client={client()} draft={draft("finance")} draftId="d1" name="Chat questions" onOpened={vi.fn()} />))

    expect(picker().value).toBe("finance")
    expect(picker().disabled).toBe(true)
  })

  it("request v: picking a benchmark before a draft exists opens the draft from it", async () => {
    const opened = draft("finance")
    const create = vi.fn(async () => opened)
    const onOpened = vi.fn()
    await act(async () => root.render(<SaveInto client={client(create)} draft={null} draftId={null} name="Chat questions" onOpened={onOpened} />))

    expect(picker().disabled).toBe(false)
    await act(async () => {
      picker().value = "finance"
      picker().dispatchEvent(new Event("change", { bubbles: true }))
    })

    expect(create).toHaveBeenCalledWith("Chat questions", "finance")
    expect(onOpened).toHaveBeenCalledWith(opened)
  })
})
