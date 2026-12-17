import { describe, expect, it } from "vitest"
import { STREAM_FAILED_TEXT, plainStreamWords } from "./stream-words"

describe("chat-3r: what a failed turn says is plain words, never what the server raised", () => {
  it.each([
    ["Error code: 400 - {'error': {'message': 'bad request', 'type': 'invalid_request_error'}}"],
    ["RuntimeError"],
    ["The call failed: ConnectionError"],
    ["POST https://example.com/serving-endpoints/x/invocations failed"],
    ["Traceback (most recent call last):\n  File \"x.py\", line 1"],
    ["x".repeat(400)],
    [""],
  ])("%s becomes the plain failure line", (raw) => {
    const words = plainStreamWords(raw)

    expect(words).not.toMatch(/Error\b|Exception|https?:|\{|Traceback/)
    expect(words.length).toBeGreaterThan(0)
  })

  it("a route's own plain sentence is kept", () => {
    expect(plainStreamWords("Genie One Eval is turned off for this workspace.")).toBe("Genie One Eval is turned off for this workspace.")
  })

  it("a sentence ending in a class keeps its words, the class dropped", () => {
    expect(plainStreamWords("Reading the runs failed: TimeoutError")).not.toContain("TimeoutError")
  })

  it("an empty or raw message is the one failure line, which points to Retry", () => {
    expect(plainStreamWords("")).toBe(STREAM_FAILED_TEXT)
  })

  it.each(["notes[0]: no such answer", "notes[12]: no such revision", "notes[1]: {internal detail}"])(
    "a refused update explains what the assistant missed without claiming a draft outcome: %s", (raw) => {
      const words = plainStreamWords(raw)
      expect(words).toMatch(/assistant.*update/i)
      expect(words).not.toMatch(/notes\[|no such|internal|draft|saved|retry/i)
    })

  it("the live answer card keeps its own failure copy", () => {
    expect(plainStreamWords("notes[0]: no such answer", "Ask again.")).toBe("Ask again.")
  })
})
