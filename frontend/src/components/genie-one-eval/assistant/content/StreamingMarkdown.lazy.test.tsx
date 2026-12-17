// @vitest-environment jsdom
import { act } from "react"
import { createRoot } from "react-dom/client"
import { expect, it, vi } from "vitest"
import { StreamingMarkdown } from "./StreamingMarkdown"

const gate = vi.hoisted(() => {
  let reject!: () => void
  const pending = new Promise<never>((_, fail) => { reject = () => fail(new Error("chunk unavailable")) })
  return { load: vi.fn(() => pending), reject }
})
vi.mock("@/components/agent-runtime/chat-ui/markdown-loader", () => ({ loadMarkdown: gate.load }))

it("loads only for a reply; slow and rejected imports keep the latest original selectable", async () => {
  vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true)
  const host = document.createElement("div")
  document.body.append(host)
  const caught = vi.fn()
  const root = createRoot(host, { onCaughtError: caught })
  try {
    expect(gate.load).not.toHaveBeenCalled()
    const part = "First **words"
    await act(async () => root.render(<StreamingMarkdown text={part} streaming />))
    await act(async () => { await vi.dynamicImportSettled() })
    expect(gate.load).toHaveBeenCalledOnce()
    expect(host.textContent).toBe(part)
    await act(async () => { gate.reject(); await vi.dynamicImportSettled() })
    expect(caught).toHaveBeenCalled()
    const original = `${part}**\n\n<img src="/never">`
    await act(async () => root.render(<StreamingMarkdown text={original} streaming={false} />))
    expect(host.querySelector("img")).toBeNull()
    const range = document.createRange()
    range.selectNodeContents(host.querySelector(".select-text")!)
    document.getSelection()!.removeAllRanges()
    document.getSelection()!.addRange(range)
    expect(document.getSelection()?.toString()).toBe(original)
    expect(gate.load).toHaveBeenCalledOnce()
  } finally {
    await act(async () => root.unmount())
    host.remove()
    vi.unstubAllGlobals()
  }
})
