// @vitest-environment jsdom
import { act } from "react"
import { describe, expect, it, vi } from "vitest"
import { writeChat } from "../assistant/write-test"
import { messageActionOf } from "./message-actions"

const tool = "ask_to_save"
const confirm = { action: "save", draft_id: "draft", revision: 2 }
const partial = "[read][link]\n\n[link]: https://example.test/par"

describe("Write: interrupted turns and ambiguous results", () => {
  const { host, get, send, emit, click, turns } = writeChat()

  it("binds the next result only to the new call, leaving the stopped step unconfirmed", async () => {
    await send("First")
    await emit("tool_call", { tool })
    await click("chat-stop")
    await send("Second")
    await emit("tool_call", { tool })
    await act(async () => turns[0].handlers.onEvent({ event: "tool_result", data: { tool, result: { confirm } } }))
    expect(get("chat-card")).toBeNull()
    await emit("tool_result", { tool, result: { confirm } })
    await emit("done")
    expect([...get("chat-transcript").children].map((row) => row.getAttribute("data-kind")))
      .toEqual(["user", "tools", "user", "card"])
    expect(get("chat-tool-step").dataset.state).toBe("unconfirmed")
  })

  it("does not resume stale progress or an old pending tool on Send", async () => {
    await send("First")
    await emit("step", { label: "Checking the old draft" })
    await emit("tool_call", { tool })
    await click("chat-stop")
    await send("Second")
    expect.soft(get("g1e-chat-status").textContent).toBe("Thinking…")
    expect(get("chat-tool-step").dataset.state).toBe("unconfirmed")
  })

  it("does not turn an interrupted draft edit into a receipt", async () => {
    await send("Edit")
    await emit("tool_call", { tool: "edit_question" })
    await click("chat-stop")
    expect(get("chat-card")).toBeNull()
    expect(get("chat-tool-step").dataset.state).toBe("unconfirmed")
  })

  it.each([{ refused: true }, { warning: "unconfirmed" }, { error: "upstream" }])(
    "never turns conflicting choices into Send chips: %j", async (conflict) => {
      await send("Pick")
      await emit("tool_call", { tool: "offer_choices" })
      await emit("tool_result", { tool: "offer_choices", result: { ...conflict, offered: ["Yes"] } })
      await emit("done")
      expect(get("chat-suggestion")).toBeNull()
      expect(get("chat-tool-step").dataset.state).toBe("warning" in conflict ? "warning" : "error")
    },
  )

  it("keeps a warning visible instead of offering Save", async () => {
    await send("Save")
    await emit("tool_call", { tool })
    await emit("tool_result", { tool, result: { warning: "unconfirmed", confirm } })
    await emit("done")
    expect(get("chat-card")).toBeNull()
    expect(get("chat-tool-step").dataset.state).toBe("warning")
  })

  it("rejects contradictory action results even when read outside the transcript", () => {
    const item = { id: "call", role: "tool" as const, tool, text: tool, open: false }
    for (const conflict of [{ refused: true }, { warning: "unconfirmed" }, { error: null }, { offered: ["Yes"] }]) {
      expect(messageActionOf({ ...item, result: { ...conflict, confirm } })).toBeNull()
    }
  })

  it.each(["chat-stop", "error"])("keeps a partial reference inert after %s and later sends", async (end) => {
    await send("Read")
    await emit("message_delta", { content: partial })
    await act(async () => { await vi.dynamicImportSettled() })
    const reply = get("chat-assistant-message")
    expect(get("g1e-md-body")).toBeTruthy()
    expect(reply.querySelector("a[href]")).toBeNull()
    if (end === "chat-stop") await click(end)
    else {
      await emit("error", { message: "Interrupted" })
      await emit("done")
    }
    expect.soft(reply.querySelector("a[href]")).toBeNull()
    await send("Next")
    expect.soft(reply.hasAttribute("aria-busy")).toBe(false)
    expect.soft(reply.querySelector('[data-testid="chat-copy"]')).toBeTruthy()
    await emit("message_delta", { content: partial })
    await emit("done")
    expect(reply.querySelector("a[href]")).toBeNull()
    expect(host.querySelectorAll('.g1e-write-markdown a[href="https://example.test/par"]')).toHaveLength(1)
  })

  it("keeps the last delta even if the stream drops before React paints it", async () => {
    await send("Read")
    await emit("message_delta", { content: "Notes\n\n" })
    await act(async () => {
      turns[0].handlers.onEvent({ event: "message_delta", data: { content: partial } })
      turns[0].handlers.onDrop()
      await vi.dynamicImportSettled()
    })
    const reply = get("chat-assistant-message")
    expect(reply.textContent).toContain("https://example.test/par")
    expect(reply.querySelector("a[href]")).toBeNull()
  })
})
