/** Chat 3: the live ask's stream, folded into the answer the card shows (lane L3's shapes). */
import { describe, expect, it } from "vitest"
import { answerScript } from "./live-ask-fake"
import { ASKING_ANSWER, applyLiveAsk, asDraftSource, citedSources, droppedLiveAsk, type LiveAskEvent } from "./live-ask"

const fold = (events: readonly LiveAskEvent[]) => events.reduce(applyLiveAsk, ASKING_ANSWER)

describe("the live answer", () => {
  it("replaces, never appends: each commentary item's text, and the whole final answer", () => {
    const s = fold(answerScript())

    expect(s.commentary).toEqual(["Looking for revenue in the sales tables.", "Summing net amounts for last quarter."])
    expect(s.answer).toBe("Revenue last quarter was **$4.2M**, up 8% on the quarter before.")
    expect(s.phase).toBe("done")
    expect(s.status).toBe("completed")
  })

  it("keeps a citation once per kind and ref, and only one that names a source is a source", () => {
    const s = fold(answerScript())

    expect(s.citations.map((c) => c.ref)).toEqual(["main.sales.orders", "https://example.com/q", "agent-sales"])
    expect(citedSources(s).map((c) => c.label)).toEqual(["sales.orders", "Sales agent"])
  })

  it("keeps the started event: the run for later asks, the observation to judge, and the contamination flag", () => {
    const s = fold(answerScript({ possibly: true }))

    expect(s.started).toMatchObject({ run_id: "run-i1", observation_ref: "obs-1", contamination: { possibly: true } })
  })

  it("an error ends it with its message, never its code, and nothing after the end counts", () => {
    const s = fold([...answerScript({ end: "error" }), { event: "final_answer", data: { text: "late" } }])

    expect(s.phase).toBe("error")
    expect(s.error).toBe("Genie One couldn't finish this answer.")
    expect(s.answer).not.toBe("late")
    expect(JSON.stringify(s)).not.toContain("GENIE_ONE_FAILED")
  })

  it("a stream that ends with neither done nor error is dropped; an ended one stays as it ended", () => {
    expect(droppedLiveAsk(fold(answerScript().slice(0, 3))).phase).toBe("dropped")
    expect(droppedLiveAsk(fold(answerScript())).phase).toBe("done")
    // CW8a: before started, nothing streamed: the request failed, which is an error with words, not a drop.
    const refused = droppedLiveAsk(ASKING_ANSWER)
    expect(refused.phase).toBe("error")
    expect(refused.error).toBeTruthy()
  })

  it("a commentary item past the end fills the gap, and a bad index is ignored", () => {
    const s = fold([{ event: "commentary", data: { index: 2, text: "c" } }, { event: "commentary", data: { index: -1, text: "x" } }])

    expect(s.commentary).toEqual(["", "", "c"])
  })

  it("a cited source a question can expect keeps its kind; a dashboard or a web page can't be expected yet", () => {
    expect(asDraftSource({ kind: "agent", ref: "a1" })).toEqual({ kind: "agent", ref: "a1" })
    expect(asDraftSource({ kind: "table_or_metric_view", ref: "main.s.t" })).toEqual({ kind: "table_or_metric_view", ref: "main.s.t" })
    expect(asDraftSource({ kind: "dashboard", ref: "d1" })).toBeNull()
    expect(asDraftSource({ kind: "web", ref: "https://x" })).toBeNull()
  })
})
