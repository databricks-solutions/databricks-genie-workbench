// @vitest-environment jsdom
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { ChatPane } from "./chat-ui"
import { useStickToBottom } from "./useStickToBottom"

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
  vi.unstubAllGlobals()
})

/** jsdom lays nothing out: the pane's sizes are set by hand, as a browser would measure them. */
function size(el: HTMLElement, { scrollHeight, clientHeight }: { scrollHeight: number; clientHeight: number }) {
  Object.defineProperty(el, "scrollHeight", { configurable: true, get: () => scrollHeight })
  Object.defineProperty(el, "clientHeight", { configurable: true, get: () => clientHeight })
}

function Pane({ items }: { items: string[] }) {
  const { ref, onScroll, pinned, jump } = useStickToBottom<HTMLDivElement>(items)
  return (
    <div>
      <div ref={ref} onScroll={onScroll} data-testid="pane">{items.map((t) => <p key={t}>{t}</p>)}</div>
      {!pinned && <button onClick={jump} data-testid="jump">Jump to latest</button>}
    </div>
  )
}

const pane = () => host.querySelector<HTMLDivElement>('[data-testid="pane"]')!

describe("CW1: the chat stream keeps the newest message in view", () => {
  it("follows new messages while the reader is at the bottom", async () => {
    await act(async () => root.render(<Pane items={["a"]} />))
    size(pane(), { scrollHeight: 1000, clientHeight: 400 })

    await act(async () => root.render(<Pane items={["a", "b"]} />))

    expect(pane().scrollTop).toBe(1000)
    expect(host.querySelector('[data-testid="jump"]')).toBeNull()
  })

  it("stops following once the reader scrolls up, and offers a jump to the latest", async () => {
    await act(async () => root.render(<Pane items={["a"]} />))
    size(pane(), { scrollHeight: 1000, clientHeight: 400 })
    pane().scrollTop = 100
    await act(async () => pane().dispatchEvent(new Event("scroll")))

    await act(async () => root.render(<Pane items={["a", "b"]} />))

    expect(pane().scrollTop).toBe(100)
    const jump = host.querySelector<HTMLButtonElement>('[data-testid="jump"]')
    expect(jump).not.toBeNull()

    await act(async () => jump!.click())

    expect(pane().scrollTop).toBe(1000)
    expect(host.querySelector('[data-testid="jump"]')).toBeNull()
  })

  it("scrolling back to the bottom by hand follows again", async () => {
    await act(async () => root.render(<Pane items={["a"]} />))
    size(pane(), { scrollHeight: 1000, clientHeight: 400 })
    pane().scrollTop = 100
    await act(async () => pane().dispatchEvent(new Event("scroll")))
    pane().scrollTop = 590
    await act(async () => pane().dispatchEvent(new Event("scroll")))

    await act(async () => root.render(<Pane items={["a", "b"]} />))

    expect(pane().scrollTop).toBe(1000)
  })
})

describe("Eval reading position", () => {
  async function mount() {
    let resize: () => void
    const observe = vi.fn()
    const disconnect = vi.fn()
    vi.stubGlobal("ResizeObserver", class {
      constructor(callback: () => void) { resize = callback }
      observe = observe
      disconnect = disconnect
    })
    const items = ["same transcript"]
    const render = (announce: string | null) => act(async () => root.render(
      <ChatPane evalMode content={items} jumpText="Jump to latest" announce={announce}>
        <div><p>Earlier turn</p><section aria-busy={!announce || undefined}>Live answer</section></div>
      </ChatPane>))
    await render(null)
    const log = host.querySelector<HTMLElement>('[role="log"]')!
    const answer = log.querySelector("section")!
    expect(observe).toHaveBeenCalledWith(log)
    expect(observe).toHaveBeenCalledWith(log.firstElementChild)
    answer.getBoundingClientRect = () => new DOMRect(0, 700 - log.scrollTop, 300, log.scrollHeight - 700)
    const grow = async (scrollHeight: number, clientHeight = 400) => {
      size(log, { scrollHeight, clientHeight })
      await act(async () => resize())
    }
    const jump = () => host.querySelector<HTMLButtonElement>('[data-testid="chat-jump"]')
    return { log, grow, jump, render, disconnect }
  }

  it("follows nested growth and pane resizes only up to the start of a long reply, then lets the reader jump", async () => {
    const { log, grow, jump, render, disconnect } = await mount()
    expect(log.getAttribute("aria-live")).toBe("off")
    expect(log.getAttribute("aria-label")).toBe("Conversation")
    expect(host.querySelector('[role="status"]')?.textContent).toBe("")
    await grow(800)
    expect(log.scrollTop).toBe(400)
    await grow(900, 350)
    expect(log.scrollTop).toBe(550)
    expect(jump()).toBeNull()
    await grow(1300)
    expect(log.scrollTop).toBe(700)
    await render("Genie One answered.")
    await grow(1600)
    expect(log.scrollTop).toBe(700)
    expect(host.querySelector('[role="status"]')?.textContent).toBe("Genie One answered.")
    await act(async () => jump()!.click())
    expect(log.scrollTop).toBeGreaterThanOrEqual(1200)
    expect(jump()).toBeNull()
    await grow(1800)
    expect(log.scrollTop).toBe(1400)
    await act(async () => root.render(null))
    expect(disconnect).toHaveBeenCalled()
  })

  it("doesn't pull the reader out of earlier turns, and removes Jump when content fits again", async () => {
    const { log, grow, jump } = await mount()
    await grow(900)
    log.scrollTop = 100
    await act(async () => log.dispatchEvent(new Event("scroll")))
    await grow(930)
    expect(log.scrollTop).toBe(100)
    expect(jump()).not.toBeNull()
    await grow(350)
    expect(jump()).toBeNull()
  })

  it("doesn't scroll away from selected text", async () => {
    const { log, grow, jump } = await mount()
    await grow(800)
    const selection = document.getSelection()!
    selection.selectAllChildren(log.querySelector("p")!)
    await grow(920)
    expect(log.scrollTop).toBe(400)
    expect(jump()).not.toBeNull()
    selection.removeAllRanges()
  })
})
