// @vitest-environment jsdom
import { act } from "react"
import { describe, expect, it, vi } from "vitest"
import { writeChat } from "../write-test"

describe("Write reading position", () => {
  const { get, host, send, emit, turns, click } = writeChat()
  it("reserves Jump's row before streaming pushes real content past the threshold", async () => {
    await send("Compare")
    const log = get("chat-pane")
    const slot = get("chat-jump-slot")
    expect(get("chat-jump")).toBeNull()
    expect(slot).toBeTruthy()
    expect(slot.className).toContain("h-8")
    expect(slot.className).toContain("shrink-0")
    const siblings = [...log.parentElement!.children]
    Object.defineProperties(log, { clientHeight: { value: 727 }, scrollHeight: { value: 820 } })
    await emit("message_delta", { content: "More rows" })
    expect(get("chat-jump").parentElement).toBe(slot)
    expect([...log.parentElement!.children]).toEqual(siblings)
  })

  it("keeps the last line of text and inline Edit above the reply in a short pane", async () => {
    await send("Previous")
    await emit("done")
    const log = get("chat-pane")
    Object.defineProperties(log, { clientHeight: { value: 103 }, scrollHeight: { value: 1500 } })
    const original = HTMLElement.prototype.getBoundingClientRect
    vi.spyOn(HTMLElement.prototype, "getBoundingClientRect").mockImplementation(function (this: HTMLElement) {
      if (this.closest("[data-question-turn]")?.textContent?.includes("Current")) {
        const start = 500 - log.scrollTop
        if (this.tagName === "P") return new DOMRect(0, start + 4, 300, 162)
        if (this.tagName === "BUTTON") return new DOMRect(300, start + 134, 50, 32)
        // Extra trailing space must not push actual text above the fold.
        return new DOMRect(0, start, 350, 198)
      }
      return original.call(this)
    })
    await send("Current")
    const edit = get("chat-edit")
    const bubble = edit.closest("article")!
    const text = bubble.querySelector("p")!.getBoundingClientRect()
    expect(text.bottom).toBeGreaterThanOrEqual(32)
    expect(text.bottom).toBeLessThanOrEqual(103 - 37)
    expect(edit.getBoundingClientRect().top).toBeGreaterThanOrEqual(0)
    expect(bubble.className).toContain("items-end")
  })

  it("protects the pin from browser clamping while a placeholder shrinks before a receipt", async () => {
    await send("Previous")
    await emit("done")
    const log = get("chat-pane")
    const extent = get("chat-reserve").parentElement!
    let contentHeight = 435
    Object.defineProperties(log, {
      clientHeight: { value: 107 },
      scrollHeight: { get: () => Math.max(contentHeight, parseFloat(extent.style.minHeight) || 0) },
    })
    const original = HTMLElement.prototype.getBoundingClientRect
    vi.spyOn(HTMLElement.prototype, "getBoundingClientRect").mockImplementation(function (this: HTMLElement) {
      if (this.dataset.testid === "chat-user-message") return new DOMRect(0, 331 - log.scrollTop, 200, 40)
      return original.call(this)
    })
    await send("Revise")
    const pin = log.scrollTop
    expect(pin).toBe(323)
    // Chrome clamps scrollTop during layout, before the resize observer runs.
    contentHeight = 375
    expect(log.scrollHeight - log.clientHeight).toBeGreaterThanOrEqual(pin)
    expect(extent).not.toBe(log)
  })

  it.each(["wrap", "scroll before failure", "scroll after failure"])("reveals Retry only while still reading the sent turn: %s", async (scenario) => {
    let resize = () => {}
    vi.stubGlobal("ResizeObserver", class {
      constructor(private notify: () => void) {}
      observe(el: HTMLElement) { if (el.dataset.testid === "chat-pane") resize = this.notify }
      disconnect() {}
    })
    await send("Previous")
    await emit("done")
    const log = get("chat-pane")
    let height = 129
    Object.defineProperties(log, { clientHeight: { get: () => height }, scrollHeight: { value: 1200 } })
    const original = HTMLElement.prototype.getBoundingClientRect
    vi.spyOn(HTMLElement.prototype, "getBoundingClientRect").mockImplementation(function (this: HTMLElement) {
      if (this.dataset.testid === "chat-user-message") return new DOMRect(0, 500 - log.scrollTop, 300, 82)
      if (this.dataset.kind === "error") return new DOMRect(0, 600 - log.scrollTop, 300, 56)
      return original.call(this)
    })
    await send("Compare")
    const away = () => act(async () => { log.scrollTop = 200; log.dispatchEvent(new Event("scroll")) })
    if (scenario === "scroll before failure") await away()
    await act(async () => turns.at(-1)!.handlers.onDrop({ status: 429, message: "Busy" }))
    expect(get("chat-retry")).toBeTruthy()
    if (scenario === "scroll after failure") await away()
    height -= 24
    await act(async () => resize())
    if (scenario !== "wrap") expect(log.scrollTop).toBe(200)
    else {
      const bounds = get("chat-error").closest("li")!.getBoundingClientRect()
      expect(bounds.top).toBeGreaterThanOrEqual(0)
      expect(bounds.bottom).toBeLessThanOrEqual(height)
    }
  })

  it("excludes the reserve, offers Jump beyond 48px only, and focuses the log at real end", async () => {
    await send("Where?")
    const log = get("chat-pane")
    const reserve = get("chat-reserve")
    expect(reserve).toBeTruthy()
    Object.defineProperty(reserve, "offsetHeight", { value: 200 })
    Object.defineProperties(log, { clientHeight: { value: 300 }, scrollHeight: { value: 900 } })
    const scroll = (top: number) => act(async () => { log.scrollTop = top; log.dispatchEvent(new Event("scroll")) })
    await scroll(352)
    expect(get("chat-jump")).toBeNull()
    await scroll(351)
    expect(get("chat-jump").textContent).toBe("Jump to latest")
    await click("chat-jump")
    expect(log.scrollTop).toBe(400)
    expect(document.activeElement).toBe(log)
    expect(get("chat-jump")).toBeNull()
  })

  it.each([60, 600])("pins a %ipx question once, leaving the start of the reply visible", async (height) => {
    await send("Previous")
    await emit("done")
    const log = get("chat-pane")
    Object.defineProperties(log, { clientHeight: { value: 300 }, scrollHeight: { value: 1500 } })
    const original = HTMLElement.prototype.getBoundingClientRect
    vi.spyOn(HTMLElement.prototype, "getBoundingClientRect").mockImplementation(function (this: HTMLElement) {
      if (this.dataset.testid === "chat-user-message" && this.textContent?.includes("Current")) {
        return new DOMRect(0, 500 - log.scrollTop, 200, height)
      }
      return original.call(this)
    })
    await send("Current")
    expect(log.scrollTop).toBeGreaterThanOrEqual(500 - 16)
    expect(500 + height - log.scrollTop).toBeLessThanOrEqual(220)
    expect(500 + height - log.scrollTop).toBeGreaterThan(0)
    log.scrollTop = 50
    await act(async () => { log.dispatchEvent(new Event("scroll")) })
    await emit("message_delta", { content: "More" })
    await act(async () => { window.dispatchEvent(new Event("resize")) })
    expect(log.scrollTop).toBe(50)
  })

  it("offers the original Markdown for selection on clipboard failure and only confirms a successful copy", async () => {
    const original = "Some **text**."
    const writeText = vi.fn().mockRejectedValueOnce(new Error("denied")).mockResolvedValueOnce(undefined)
    Object.defineProperty(navigator, "clipboard", { configurable: true, value: { writeText } })
    try {
      await send("Explain")
      await emit("message", { content: original })
      await emit("done")
      const button = get("chat-copy")
      expect(button.title).toBe("Copy")
      expect(button.className).toContain("focus-visible:opacity-100")
      expect(button.className).toContain("[@media(hover:none)]:opacity-100")
      await click("chat-copy")
      expect(button.getAttribute("aria-label")).toBe("Copy this message")
      expect(get("chat-copy-select")).toBeTruthy()
      await click("chat-copy-select")
      expect(document.getSelection()?.toString()).toBe(original)
      await click("chat-copy")
      expect(writeText).toHaveBeenCalledWith(original)
      expect(button.getAttribute("aria-label")).toBe("Copied")
      expect(get("chat-copy-select")).toBeNull()
    } finally {
      Reflect.deleteProperty(navigator, "clipboard")
    }
  })

  it("navigates repeated visible questions by order without another send or a tool entry", async () => {
    for (let i = 0; i < 8; ++i) {
      await send("Again?")
      await emit("message", { content: "Answer." })
      await emit("done")
    }
    expect(get("chat-outline")).toBeTruthy()
    await act(async () => get("chat-outline").querySelector("summary")!.click())
    const questions = get("chat-outline").querySelectorAll("button")
    expect(questions).toHaveLength(8)
    expect(questions[1].textContent).toMatch(/^2.*Again\?/)
    await act(async () => questions[1].click())
    expect(document.activeElement).toBe(host.querySelectorAll("[data-testid=chat-user-message]")[1])
    expect(get("chat-outline").hasAttribute("open")).toBe(false)
    expect(turns).toHaveLength(8)
  })

  it("retains selected text at its offset when late layout above it changes", async () => {
    await send("Previous")
    await emit("message", { content: "Read this." })
    await emit("done")
    await send("Current")
    const log = get("chat-pane")
    const article = get("chat-assistant-message")
    Object.defineProperties(log, { clientHeight: { value: 300 }, scrollHeight: { value: 1500 } })
    const range = document.createRange()
    range.selectNodeContents(article)
    const selection = document.getSelection()!
    selection.removeAllRanges()
    selection.addRange(range)
    let offset = 54
    vi.spyOn(article, "getBoundingClientRect").mockImplementation(() => new DOMRect(0, offset - log.scrollTop, 300, 52))
    log.scrollTop = 50
    await act(async () => { log.dispatchEvent(new Event("scroll")) })
    offset += 100
    await emit("message_delta", { content: "More" })
    expect(selection.toString()).toContain("Read this.")
    expect(article.getBoundingClientRect().top).toBe(4)
    selection.removeAllRanges()
  })
})
