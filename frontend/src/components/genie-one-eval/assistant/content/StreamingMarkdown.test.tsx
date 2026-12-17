// @vitest-environment jsdom
import { act } from "react"
import { createRoot } from "react-dom/client"
import { describe, expect, it, vi } from "vitest"
import { loadMarkdown } from "@/components/agent-runtime/chat-ui/markdown-loader"
import { WriteTranscript } from "../../chat/WriteTranscript"
import { writeChat } from "../write-test"

const renders = vi.hoisted(() => vi.fn<(text: string) => void>())
vi.mock("react-markdown", async (original) => {
  const { default: Markdown } = await original<typeof import("react-markdown")>()
  return { default: (props: React.ComponentProps<typeof Markdown>) => {
    renders(props.children ?? "")
    return <Markdown {...props} />
  } }
})

describe("Write authoring replies", () => {
  const { host, get, emit, send, click, turns } = writeChat()
  const start = async (content: string) => {
    await send("Explain")
    await loadMarkdown()
    await emit("message_delta", { content })
    await act(async () => { await vi.dynamicImportSettled() })
    expect(get("g1e-md-body")).toBeTruthy()
  }

  it("repairs open emphasis only while streaming and copies the original on interruption", async () => {
    const content = "Keep **these words"
    await start(content)
    expect(host.querySelector("strong")?.textContent).toBe("these words")
    expect(get("chat-copy")).toBeNull()
    await emit("done")
    expect(get("g1e-md-body").textContent).toBe(content)
    const writeText = vi.fn().mockResolvedValue(undefined)
    Object.defineProperty(navigator, "clipboard", { configurable: true, value: { writeText } })
    try {
      await click("chat-copy")
      expect(writeText).toHaveBeenCalledWith(content)
      expect(turns).toHaveLength(1)
    } finally {
      Reflect.deleteProperty(navigator, "clipboard")
    }
  })

  it("keeps a partial link inert despite GFM autolinking its destination", async () => {
    await start("See [notes](https://example.test/par")
    expect(get("chat-assistant-message").querySelector("a[href]")).toBeNull()
    await emit("message_delta", { content: "t)" })
    await emit("done")
    expect(get("chat-assistant-message").querySelector("a")?.getAttribute("href")).toBe("https://example.test/part")
  })

  it("keeps a half-row readable without inventing a missing cell", async () => {
    await start("| Year | Count |\n| --- | --- |\n| 2024 | 10 |\n| 202")
    expect(host.querySelectorAll("td")).toHaveLength(2)
    expect(get("chat-assistant-message").textContent).toContain("202")
    const region = host.querySelector("table")!.parentElement!
    expect(region.getAttribute("role")).toBe("region")
    expect(region.getAttribute("aria-label")).toMatch(/table/i)
    expect(region.tabIndex).toBe(0)
    await emit("message_delta", { content: "5 | 12 |" })
    await emit("done")
    expect([...host.querySelectorAll("td")].map((cell) => cell.textContent)).toEqual(["2024", "10", "2025", "12"])
  })

  it("never reparses the selected paragraph for a growing tail or the terminal replacement", async () => {
    const prefix = "Stay here.\n\n"
    await start(prefix + "Then")
    const paragraph = get("g1e-md-body").querySelector("p")!
    const range = document.createRange()
    range.selectNodeContents(paragraph)
    document.getSelection()!.removeAllRanges()
    document.getSelection()!.addRange(range)
    expect(document.getSelection()?.toString()).toBe("Stay here.")
    renders.mockClear()
    for (let n = 0; n < 12; n++) await emit("message_delta", { content: "." })
    await emit("message", { content: prefix + "Replacement." })
    await emit("done")
    expect(renders.mock.calls.some(([text]) => text === "Replacement.")).toBe(true)
    expect(renders.mock.calls.filter(([text]) => text.includes("Stay here."))).toHaveLength(0)
    expect(get("g1e-md-body").querySelector("p")).toBe(paragraph)
    expect(document.getSelection()?.toString()).toBe("Stay here.")
    expect(get("chat-assistant-message").textContent).toContain("Replacement.")
    expect(get("chat-assistant-message").textContent).not.toContain("Then")
  })

  it("labels code, copies only its contents, and offers selection on clipboard refusal", async () => {
    const code = "select *\nfrom flights;\n"
    const content = `Two snippets.\n\n\`\`\`sql\n${code}\`\`\`\n\n~~~\nsecond\n~~~`
    const writeText = vi.fn().mockRejectedValueOnce(new Error("denied")).mockResolvedValue(undefined)
    Object.defineProperty(navigator, "clipboard", { configurable: true, value: { writeText } })
    try {
      await start(content)
      await emit("done")
      const buttons = host.querySelectorAll<HTMLButtonElement>('button[aria-label="Copy code"]')
      expect(buttons).toHaveLength(2)
      expect(buttons[0].parentElement?.textContent).toContain("sql")
      expect(host.querySelector('pre[role="region"][aria-label="sql code"]')?.getAttribute("tabindex")).toBe("0")
      await act(async () => buttons[0].click())
      expect(writeText).toHaveBeenCalledWith(code)
      expect(buttons[0].textContent).toBe("Copy")
      const select = [...host.querySelectorAll("button")].find((button) => button.textContent === "Select code")
      await act(async () => select!.click())
      expect(document.getSelection()?.toString()).toBe(code)
      await act(async () => buttons[0].click())
      expect(buttons[0].textContent).toBe("Copied")
      await act(async () => buttons[1].click())
      expect(writeText).toHaveBeenLastCalledWith("second\n")
      await click("chat-copy")
      expect(writeText).toHaveBeenLastCalledWith(content)
      expect(turns).toHaveLength(1)
    } finally {
      Reflect.deleteProperty(navigator, "clipboard")
    }
  })

  it("keeps adjacent documents independent and copies the unmodified originals", async () => {
    const first = "Read [that][link]."
    const second = "[link]: /details\n\nFollow-up."
    await start(first)
    await emit("message", { content: first })
    await emit("message", { content: second })
    await emit("done")
    expect(get("chat-assistant-message").querySelector("a")).toBeNull()
    const writeText = vi.fn().mockResolvedValue(undefined)
    Object.defineProperty(navigator, "clipboard", { configurable: true, value: { writeText } })
    try {
      await click("chat-copy")
      expect(writeText).toHaveBeenCalledWith(`${first}\n\n${second}`)
    } finally {
      Reflect.deleteProperty(navigator, "clipboard")
    }
  })

  it("keeps code focus through a new paragraph and copies actual source line endings", async () => {
    const code = "x = 1\r\n\r\n\r\nprint(x)\r\n"
    await start(`\`\`\`python\r\n${code}\`\`\``)
    const button = host.querySelector<HTMLButtonElement>('button[aria-label="Copy code"]')!
    button.focus()
    await emit("message_delta", { content: "\r\n\r\nNext." })
    expect(document.activeElement).toBe(button)
    const writeText = vi.fn().mockResolvedValue(undefined)
    Object.defineProperty(navigator, "clipboard", { configurable: true, value: { writeText } })
    try {
      await act(async () => button.click())
      expect(writeText).toHaveBeenCalledWith(code)
      await emit("message", { content: "```sql\nselect 2" })
      await emit("done")
      await act(async () => host.querySelector<HTMLButtonElement>('button[aria-label="Copy code"]')!.click())
      expect(writeText).toHaveBeenLastCalledWith("select 2")
    } finally {
      Reflect.deleteProperty(navigator, "clipboard")
    }
  })

  it("contains a renderer exception to that message without losing later turns or original Copy", async () => {
    const original = "**Bad render**"
    const writeText = vi.fn().mockResolvedValue(undefined)
    Object.defineProperty(navigator, "clipboard", { configurable: true, value: { writeText } })
    const log = vi.spyOn(console, "error").mockImplementation(() => {})
    try {
      await start("Prior **answer**.")
      await emit("done")
      renders.mockImplementation((text) => {
        if (text === original) throw new Error("Broken renderer")
      })
      await send("Again?")
      await emit("message", { content: original })
      await emit("done")
      expect(log).toHaveBeenCalled()
      const replies = host.querySelectorAll('[data-testid="chat-assistant-message"]')
      expect(replies[0].querySelector("strong")?.textContent).toBe("answer")
      expect(replies[1].querySelector(".select-text")?.textContent).toBe(original)
      await act(async () => replies[1].querySelector<HTMLButtonElement>('[data-testid="chat-copy"]')!.click())
      expect(writeText).toHaveBeenCalledWith(original)
      await send("Next?")
      await emit("message", { content: "**Recovered**" })
      await emit("done")
      expect([...host.querySelectorAll("strong")].at(-1)?.textContent).toBe("Recovered")
      expect(turns).toHaveLength(3)
    } finally {
      renders.mockReset()
      log.mockRestore()
      Reflect.deleteProperty(navigator, "clipboard")
    }
  })
})

it("parses only the tail through 200 updates after 50 exchanges", async () => {
  vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true)
  const host = document.createElement("div")
  const root = createRoot(host)
  const history = Array.from({ length: 50 }, (_, i) => [
    { role: "user" as const, id: `u${i}`, text: `Question ${i}`, open: false },
    { role: "assistant" as const, id: `a${i}`, text: `Answer ${i}`, open: false },
  ]).flat()
  const show = (n: number) => {
    const tail = { id: "tail", text: `Finished\n\nUpdating ${n}`, role: "assistant" as const, open: true }
    root.render(<WriteTranscript items={[...history, tail]} progress={null} busy
      onEdit={vi.fn()} onRetry={vi.fn()} renderToolCard={() => null} renderToolError={() => null} />)
  }
  try {
    await act(async () => show(0))
    await act(async () => { await vi.dynamicImportSettled() })
    expect(host.querySelectorAll('[data-testid="g1e-md-body"]')).toHaveLength(52)
    const first = host.querySelector('[data-testid="g1e-md-body"]')
    renders.mockClear()
    for (let i = 1; i <= 200; i++) act(() => show(i))
    expect(renders.mock.calls.map(([s]) => s)).toEqual(Array.from({ length: 200 }, (_, i) => `Updating ${i + 1}`))
    expect(host.querySelector('[data-testid="g1e-md-body"]')).toBe(first)
  } finally {
    act(() => root.unmount())
    vi.unstubAllGlobals()
  }
}, 30000)
