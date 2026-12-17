// @vitest-environment jsdom
/**
 * Create Agent's chat as it behaves today, pinned before it moves onto the shared chat UI
 * (agent-runtime/chat-ui), so the move changes how it looks and never what it does. Each test drives the component
 * through streamAgentChat's callbacks, as the backend's events arrive.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import type { AgentChatCallbacks } from "@/lib/api"

const api = vi.hoisted(() => ({
  streamAgentChat: vi.fn(),
  fetchCreatePreflight: vi.fn(),
  calls: [] as { message: string; cb: AgentChatCallbacks; abort: ReturnType<typeof vi.fn> }[],
}))
vi.mock("@/lib/api", async (importOriginal) => ({
  ...(await importOriginal<typeof import("@/lib/api")>()),
  streamAgentChat: api.streamAgentChat,
  fetchCreatePreflight: api.fetchCreatePreflight,
}))

import { CreateAgentChat } from "@/components/CreateAgentChat"

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  api.calls = []
  api.streamAgentChat.mockReset()
  api.streamAgentChat.mockImplementation((message: string, _s: unknown, _sel: unknown, cb: AgentChatCallbacks) => {
    const abort = vi.fn()
    api.calls.push({ message, cb, abort })
    return abort
  })
  api.fetchCreatePreflight.mockResolvedValue({ warehouses_available: true, obo_enabled: true, app_name: "app" })
  const data = new Map<string, string>()
  vi.stubGlobal("sessionStorage", {
    getItem: (k: string) => data.get(k) ?? null, setItem: (k: string, v: string) => { data.set(k, v) },
    removeItem: (k: string) => { data.delete(k) },
  })
  Element.prototype.scrollIntoView = vi.fn()
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
})

const input = () => host.querySelector<HTMLTextAreaElement>("textarea[placeholder]")!
const buttonNamed = (name: string) =>
  [...host.querySelectorAll<HTMLButtonElement>("button")].find((b) => b.getAttribute("aria-label") === name || b.textContent?.trim() === name) ?? null

async function type(text: string) {
  await act(async () => {
    Object.getOwnPropertyDescriptor(HTMLTextAreaElement.prototype, "value")!.set!.call(input(), text)
    input().dispatchEvent(new Event("input", { bubbles: true }))
  })
}

async function key(k: string, shift = false) {
  await act(async () => {
    input().dispatchEvent(new KeyboardEvent("keydown", { key: k, shiftKey: shift, bubbles: true, cancelable: true }))
  })
}

async function mount() {
  await act(async () => root.render(<CreateAgentChat onCreated={() => {}} />))
}

describe("CW5: Create Agent's chat today (characterization)", () => {
  it("starts empty with its title and three suggestions; a suggestion is sent as the message", async () => {
    await mount()

    expect(host.textContent).toContain("Create a Genie Agent")
    const first = buttonNamed("Build an agent for NYC taxi trip analysis using samples.nyctaxi")
    expect(first).not.toBeNull()
    expect(buttonNamed("Create a sales analytics agent from samples.tpch")).not.toBeNull()
    expect(buttonNamed("Explore retail data with samples.tpcds")).not.toBeNull()

    await act(async () => first!.click())

    expect(api.calls.map((c) => c.message)).toEqual(["Build an agent for NYC taxi trip analysis using samples.nyctaxi"])
  })

  it("Enter sends the message; Shift+Enter doesn't", async () => {
    await mount()
    await type("Make a sales agent")

    await key("Enter", true)
    expect(api.calls).toHaveLength(0)

    await key("Enter")
    expect(api.calls.map((c) => c.message)).toEqual(["Make a sales agent"])
    expect(host.textContent).toContain("Make a sales agent")
  })

  it("while streaming, Stop aborts the stream and the composer comes back", async () => {
    await mount()
    await type("Make a sales agent")
    await key("Enter")

    const stop = buttonNamed("Stop streaming")
    expect(stop).not.toBeNull()
    await act(async () => stop!.click())

    expect(api.calls[0].abort).toHaveBeenCalled()
    expect(buttonNamed("Stop streaming")).toBeNull()
    expect(buttonNamed("Send message")).not.toBeNull()
  })

  it("the agent's reply renders as Markdown, a table included", async () => {
    await mount()
    await type("Make a sales agent")
    await key("Enter")

    await act(async () => {
      api.calls[0].cb.onMessage("Here's the **plan**:\n\n| Table | Rows |\n|---|---|\n| orders | 12 |")
      api.calls[0].cb.onDone(false)
    })

    expect(host.querySelector("strong")?.textContent).toBe("plan")
    expect(host.querySelector("table td")?.textContent).toBe("orders")
  })

  it("an error says something went wrong, with its message", async () => {
    await mount()
    await type("Make a sales agent")
    await key("Enter")

    await act(async () => {
      api.calls[0].cb.onError("The model endpoint refused the request.")
      api.calls[0].cb.onDone(false)
    })

    expect(host.textContent).toContain("Something went wrong")
    expect(host.textContent).toContain("The model endpoint refused the request.")
  })

  it("a message typed while the agent works is queued, then sent when it finishes", async () => {
    await mount()
    await type("Make a sales agent")
    await key("Enter")
    await type("Use samples.tpch")
    await key("Enter")

    expect(host.textContent).toContain("Queued:")
    expect(api.calls).toHaveLength(1)

    await act(async () => {
      api.calls[0].cb.onMessage("Done.")
      api.calls[0].cb.onDone(false)
    })
    // The queue drains on the next animation frame.
    await act(async () => { await new Promise((r) => requestAnimationFrame(() => r(null))) })

    expect(api.calls.map((c) => c.message)).toEqual(["Make a sales agent", "Use samples.tpch"])
  })

  it("CW5: it's on the shared chat interface: its messages, its composer and its pane", async () => {
    await mount()
    await type("Make a sales agent")
    await key("Enter")
    await act(async () => {
      api.calls[0].cb.onMessage("Here's the plan.")
      api.calls[0].cb.onDone(false)
    })

    expect(host.querySelector('[data-testid="chat-user-message"]')?.textContent).toContain("Make a sales agent")
    expect(host.querySelector('[data-testid="chat-assistant-message"]')?.textContent).toContain("Here's the plan.")
    expect(host.querySelector('[data-testid="chat-composer"]')).not.toBeNull()
    expect(host.querySelector('[data-testid="chat-pane"]')?.getAttribute("role")).toBe("log")
    expect(host.querySelector('[data-testid="chat-copy"]')).not.toBeNull()
  })

  it("a reply's choices (a single select) show under it, and picking one sends it", async () => {
    await mount()
    await type("Make a sales agent")
    await key("Enter")
    await act(async () => {
      api.calls[0].cb.onMessage("Which catalog?", [{ type: "single_select", id: "catalog", label: "Catalog",
        options: [{ value: "samples", label: "samples" }, { value: "main", label: "main" }] }])
      api.calls[0].cb.onDone(false)
    })

    const choice = buttonNamed("main") ?? [...host.querySelectorAll<HTMLButtonElement>("button")].find((b) => b.textContent?.includes("main")) ?? null
    expect(choice).not.toBeNull()
    expect(host.querySelector('[data-testid="chat-assistant-message"]')?.contains(choice)).toBe(true)

    await act(async () => choice!.click())
    await act(async () => { await new Promise((r) => requestAnimationFrame(() => r(null))) })

    expect(api.calls.length).toBe(2)
  })

  it("a tool call shows as its own line, finished once its result arrives", async () => {
    await mount()
    await type("Make a sales agent")
    await key("Enter")

    await act(async () => {
      api.calls[0].cb.onToolCall("discover_catalogs", {})
    })
    const line = [...host.querySelectorAll("button")].find((b) => b.querySelector(".animate-spin"))
    expect(line).toBeTruthy()

    await act(async () => api.calls[0].cb.onToolResult("discover_catalogs", { catalogs: ["main"] }))

    expect([...host.querySelectorAll("button")].some((b) => b.querySelector(".animate-spin"))).toBe(false)
  })

  it("RW2: its tool line is the shared chat-ui's ToolStep, the row the Genie One Eval chat uses too", async () => {
    await mount()
    await type("Make a sales agent")
    await key("Enter")

    await act(async () => {
      api.calls[0].cb.onToolCall("discover_catalogs", {})
      api.calls[0].cb.onToolResult("discover_catalogs", { catalogs: ["main"] })
    })

    const step = host.querySelector('[data-testid="chat-tool-step"]')
    expect(step?.getAttribute("data-state")).toBe("done")
    await act(async () => step!.querySelector("button")!.click())
    expect(step?.querySelector('[data-testid="chat-tool-json"]')?.textContent).toContain('"main"')
  })
})
