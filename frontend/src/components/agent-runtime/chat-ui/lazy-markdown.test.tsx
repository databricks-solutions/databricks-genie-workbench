// @vitest-environment jsdom
/** chat-3y: the Markdown renderer loads lazily. A reply's words never wait on it, and the composer starts loading it. */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, expect, it, vi } from "vitest"

const gate = vi.hoisted(() => {
  let open: () => void = () => {}
  const arrived = new Promise<void>((r) => { open = r })
  return { arrived, open: () => open(), asked: false }
})
vi.mock("@/components/genie-one-eval/v2/Markdown", async () => {
  gate.asked = true
  await gate.arrived
  return { Markdown: ({ text }: { text: string }) => <div data-testid="rendered">{text}</div> }
})

import { AssistantMessage, ChatComposer } from "./index"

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

it("focusing the composer starts the renderer loading; a reply's words show before it arrives, then render", async () => {
  await act(async () => root.render(<ChatComposer value="" onChange={() => {}} onSend={() => {}} placeholder="Ask" />))
  expect(gate.asked).toBe(false)

  await act(async () => host.querySelector("textarea")!.focus())
  expect(gate.asked).toBe(true)

  const words = "Twelve stores opened."
  await act(async () => root.render(<AssistantMessage text={words} streaming />))
  const message = host.querySelector('[data-testid="chat-assistant-message"]')!
  expect(message.textContent).toContain(words)
  expect(host.querySelector('[data-testid="rendered"]')).toBeNull()

  await act(async () => { gate.open(); await new Promise((r) => setTimeout(r, 0)) })
  expect(host.querySelector('[data-testid="rendered"]')?.textContent).toBe(words)
})
