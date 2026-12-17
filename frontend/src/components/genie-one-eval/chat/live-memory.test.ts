import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { MAX_KEPT_ANSWERS, readLiveAnswer, rememberLiveAnswer } from "./live-memory"
import type { LiveAnswer } from "./live-ask"

const done = (ref: string): LiveAnswer => ({ phase: "done", started: { run_id: "r", observation_ref: ref, question_id: "q", contamination: { possibly: false, marked_run_id: null } } as never,
  commentary: ["working"], answer: `answer ${ref}`, citations: [], status: "completed", error: null })

describe("chat-3v: what a tab keeps of its live answers stays bounded", () => {
  let kept: Map<string, string>
  let full = false
  beforeEach(() => {
    kept = new Map()
    full = false
    vi.stubGlobal("sessionStorage", {
      getItem: (k: string) => kept.get(k) ?? null,
      setItem: (k: string, v: string) => { if (full && !kept.has(k)) throw new Error("QuotaExceededError"); kept.set(k, v) },
      removeItem: (k: string) => { kept.delete(k) },
    })
  })
  afterEach(() => vi.unstubAllGlobals())

  it("keeps the newest answers only, the oldest dropped first", () => {
    for (let i = 1; i <= MAX_KEPT_ANSWERS + 5; i++) rememberLiveAnswer("s1", `q${i}`, done(`s1:q${i}`))

    expect(readLiveAnswer("s1", "q1")).toBeNull()
    expect(readLiveAnswer("s1", "q5")).toBeNull()
    expect(readLiveAnswer("s1", "q6")?.answer).toBe("answer s1:q6")
    expect(readLiveAnswer("s1", `q${MAX_KEPT_ANSWERS + 5}`)).not.toBeNull()
    expect([...kept.keys()].filter((k) => !k.endsWith(".index")).length).toBe(MAX_KEPT_ANSWERS)
  })

  it("asking the same question again replaces its answer, never adds one", () => {
    rememberLiveAnswer("s1", "q1", done("s1:q1:a"))
    rememberLiveAnswer("s1", "q1", done("s1:q1:b"))

    expect(readLiveAnswer("s1", "q1")?.started?.observation_ref).toBe("s1:q1:b")
    expect([...kept.keys()].filter((k) => !k.endsWith(".index")).length).toBe(1)
  })

  it("a full storage drops the oldest answer and tries once more, never throwing", () => {
    rememberLiveAnswer("s1", "q1", done("s1:q1"))
    full = true
    kept.set("pad", "x")  // something else fills it

    expect(() => rememberLiveAnswer("s1", "q2", done("s1:q2"))).not.toThrow()
  })
})
