import { act } from "react"
import { createRoot } from "react-dom/client"
import { afterEach, beforeEach, vi } from "vitest"
import type { AgentStream, AgentStreamHandlers } from "@/components/agent-runtime/rounds"
import ChatFace from "../chat"

vi.mock("@/components/genie-one-eval/v2/shell/useMe", () => ({ useMe: () => null }))
vi.mock("@/lib/api", async (original) => ({ ...await original<typeof import("@/lib/api")>(), getModels: async () => [] }))

/** Exercise the mounted Write owner; withhold acknowledgement until the test releases it. */
export function writeChat() {
  const host = document.createElement("div")
  const turns: { message: string; handlers: AgentStreamHandlers; abort: () => void }[] = []
  const stream: AgentStream = ({ message }, handlers) => {
    const abort = vi.fn()
    turns.push({ message, handlers, abort })
    return abort
  }
  let root: ReturnType<typeof createRoot>
  beforeEach(async () => {
    vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true)
    turns.length = 0
    document.body.append(host)
    root = createRoot(host)
    await act(async () => root.render(<ChatFace sessions={null} stream={stream} />))
  })
  afterEach(async () => {
    await act(async () => root.unmount())
    host.remove()
    vi.restoreAllMocks()
    vi.unstubAllGlobals()
  })
  const get = (id: string) => host.querySelector<HTMLElement>(`[data-testid="${id}"]`)!
  const box = () => get("chat-input") as HTMLTextAreaElement
  const click = (id: string) => act(async () => get(id).click())
  const type = (text: string, inputType = "insertText") => act(async () => {
    Object.getOwnPropertyDescriptor(HTMLTextAreaElement.prototype, "value")!.set!.call(box(), text)
    box().dispatchEvent(new InputEvent("input", { inputType, bubbles: true }))
  })
  const send = async (text: string) => { await type(text); await click("chat-send") }
  const emit = (event: string, data: Record<string, unknown> = {}) =>
    act(async () => turns.at(-1)!.handlers.onEvent({ event, data }))
  return { host, get, box, click, type, send, turns, emit }
}
