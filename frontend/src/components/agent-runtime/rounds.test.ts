import { describe, expect, it } from "vitest"
import { EMPTY_ROUNDS, applyEvent, type AgentEvent, type RoundsState } from "./rounds"

function run(events: AgentEvent[], from: RoundsState = EMPTY_ROUNDS): RoundsState {
  return events.reduce(applyEvent, from)
}

describe("contract f: the shared rounds reducer", () => {
  it("keeps the session the stream names", () => {
    expect(run([{ event: "session", data: { session_id: "s1" } }]).sessionId).toBe("s1")
  })

  it("streams deltas into one assistant item and replaces it with the final message", () => {
    const s = run([
      { event: "message_delta", data: { content: "Hel" } },
      { event: "message_delta", data: { content: "lo <tool_call>x</tool_call>" } },
      { event: "message", data: { content: "Hello", ui_elements: null } },
    ])
    expect(s.items).toEqual([{ id: "i1", role: "assistant", text: "Hello", open: false }])
  })

  it("closes the streamed text before a tool step and marks the step done on its result", () => {
    const s = run([
      { event: "message_delta", data: { content: "Looking" } },
      { event: "tool_call", data: { tool: "list_question_sets", args: {} } },
      { event: "tool_result", data: { tool: "list_question_sets", result: {} } },
    ])
    expect(s.items).toEqual([
      { id: "i1", role: "assistant", text: "Looking", open: false },
      { id: "i2", role: "tool", text: "list_question_sets", tool: "list_question_sets", args: {}, result: {}, open: false },
    ])
  })

  it("CH5: a tool step keeps its arguments and its result, so a face can show it as a card", () => {
    const s = run([
      { event: "tool_call", data: { tool: "offer_action", args: { action: "open_run", run_id: "r1" } } },
      { event: "tool_call", data: { tool: "list_runs", args: "not an object" } },
      { event: "tool_result", data: { tool: "offer_action", result: { offered: { action: "open_run", run_id: "r1" } } } },
    ])
    expect(s.items[0]).toMatchObject({ args: { action: "open_run", run_id: "r1" }, result: { offered: { action: "open_run", run_id: "r1" } }, open: false })
    expect(s.items[1]).toMatchObject({ args: {}, open: true })
    expect(s.items[1].result).toBeUndefined()
  })

  it("shows thinking and step words as the status, and clears it when the turn ends", () => {
    let s = run([{ event: "thinking", data: { message: "Thinking…", step: null, round: 0 } }])
    expect(s.status).toBe("Thinking…")
    s = run([{ event: "step", data: { label: "Building plan" } }], s)
    expect(s.status).toBe("Building plan")
    expect(run([{ event: "done", data: { needs_continuation: true } }], s).status).toBe("Building plan")
    expect(run([{ event: "done", data: { needs_continuation: false } }], s).status).toBeNull()
  })

  it("adds an error as its own item", () => {
    expect(run([{ event: "error", data: { message: "Agent exceeded maximum tool rounds" } }]).items).toEqual([
      { id: "i1", role: "error", text: "Agent exceeded maximum tool rounds", open: false },
    ])
  })

  it("ignores heartbeats and an agent's own events", () => {
    const s = run([{ event: "heartbeat", data: { tool: "x" } }, { event: "draft_changed", data: { revision: 2 } }])
    expect(s).toEqual(EMPTY_ROUNDS)
  })

  it("never takes non-text content as text", () => {
    expect(run([{ event: "message_delta", data: { content: { a: 1 } } }]).items).toEqual([])
  })
})
