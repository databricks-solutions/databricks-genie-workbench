// W9 a draft's save waits for its warehouse statements. At the 30 s default its reply
// was lost while the write went on, so the panel said nothing was saved and a second press made a second benchmark.
import { afterEach, describe, expect, it, vi } from "vitest"
import { saveQuestionSetDraft } from "./api"

afterEach(() => {
  vi.useRealTimers()
  vi.unstubAllGlobals()
})

describe("W9 saveQuestionSetDraft waits for the save's statements", () => {
  it("doesn't give up at the 30 s default; it waits past one warehouse statement's bound (180 s)", async () => {
    vi.useFakeTimers()
    let signal: AbortSignal | undefined
    vi.stubGlobal("fetch", vi.fn((_url: string, init?: RequestInit) => {
      signal = init?.signal ?? undefined
      return new Promise(() => {})  // the save is still writing
    }))
    void saveQuestionSetDraft("d".repeat(32), { revision: 2 }).catch(() => {})
    await vi.advanceTimersByTimeAsync(181_000)
    expect(signal).toBeDefined()
    expect(signal!.aborted).toBe(false)
  })
})
