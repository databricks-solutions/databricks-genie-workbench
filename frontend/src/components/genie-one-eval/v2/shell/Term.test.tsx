// @vitest-environment jsdom
import { act } from "react"
import type { ReactNode } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { TermScope, TermText } from "./Term"

// The popover's edge and gap, as Term.tsx places it.
const EDGE_PX = 8
const GAP_PX = 4

// The popover's box in jsdom: its width (w-72) and a measured height.
const POP_W = 288
const POP_H = 80

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  vi.spyOn(HTMLElement.prototype, "offsetWidth", "get").mockReturnValue(POP_W)
  vi.spyOn(HTMLElement.prototype, "offsetHeight", "get").mockReturnValue(POP_H)
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(async () => {
  await act(async () => root.unmount())
  host.remove()
  vi.restoreAllMocks()
})

async function render(node: ReactNode) {
  await act(async () => root.render(node))
}

const rect = (left: number, top: number, w: number, h: number) =>
  ({ left, top, right: left + w, bottom: top + h, width: w, height: h, x: left, y: top, toJSON: () => ({}) }) as DOMRect

const tipOf = () => document.querySelector<HTMLElement>('[role="tooltip"]')
const clipOf = () => host.querySelector<HTMLElement>('[data-testid="clip"]')
const iconOf = () => host.querySelector<HTMLButtonElement>('[data-testid="g1e-term-icon"]')!

/** A term in an `overflow: hidden` box, the way a plan table's scroll wrapper clips it. */
function Clipped() {
  return (
    <div data-testid="clip" style={{ overflow: "hidden", width: 200, height: 40 }}>
      <TermScope><p><TermText>Baseline</TermText></p></TermScope>
    </div>
  )
}

/** Renders the clipped term, places its ⓘ at `at`, and opens it by click. */
async function openAt(at: DOMRect) {
  await render(<Clipped />)
  const icon = iconOf()
  icon.parentElement!.getBoundingClientRect = () => at
  await act(async () => icon.click())
  return tipOf()!
}

describe("wi_ux2_01 the popover is portaled out of the screen (the Plan grid clips it)", () => {
  it("the open explanation is in document.body, not inside the clipped container, fixed and inside the viewport", async () => {
    const tip = await openAt(rect(100, 10, 24, 24))
    expect(clipOf()!.contains(tip)).toBe(false)
    expect(tip.parentElement).toBe(document.body)
    expect(tip.style.position).toBe("fixed")
    const left = parseFloat(tip.style.left)
    const top = parseFloat(tip.style.top)
    expect(left).toBeGreaterThanOrEqual(EDGE_PX)
    expect(top).toBeGreaterThanOrEqual(EDGE_PX)
    expect(left + POP_W).toBeLessThanOrEqual(window.innerWidth - EDGE_PX)
    expect(top + POP_H).toBeLessThanOrEqual(window.innerHeight - EDGE_PX)
  })

  it("by default it sits below the ⓘ, aligned to its left edge", async () => {
    const tip = await openAt(rect(100, 10, 24, 24))
    expect(tip.style.left).toBe("100px")
    expect(tip.style.top).toBe(`${10 + 24 + GAP_PX}px`)
  })

  it("flips left, right-aligned to the ⓘ, when it would cross the right edge", async () => {
    const right = window.innerWidth - 40
    const tip = await openAt(rect(right, 10, 24, 24))
    expect(parseFloat(tip.style.left)).toBe(right + 24 - POP_W)
    expect(tip.style.top).toBe(`${10 + 24 + GAP_PX}px`)
  })

  it("flips up, above the ⓘ, when it would cross the bottom edge", async () => {
    const top = window.innerHeight - 40
    const tip = await openAt(rect(100, top, 24, 24))
    expect(tip.style.left).toBe("100px")
    expect(parseFloat(tip.style.top)).toBe(top - GAP_PX - POP_H)
  })

  it("flips both ways at the bottom-right corner", async () => {
    const tip = await openAt(rect(window.innerWidth - 30, window.innerHeight - 30, 24, 24))
    // Right-aligned to the ⓘ would end at 1018px, past the edge, so it's clamped to EDGE_PX inside.
    expect(parseFloat(tip.style.left)).toBe(window.innerWidth - EDGE_PX - POP_W)
    expect(parseFloat(tip.style.top)).toBe(window.innerHeight - 30 - GAP_PX - POP_H)
  })

  it("a click that focuses the popover (a mouse click on it) keeps it open", async () => {
    const tip = await openAt(rect(100, 10, 24, 24))
    await act(async () => { tip.focus() })
    expect(tipOf()).toBe(tip)
  })

  it("clamps to the viewport's left edge when the ⓘ is at it", async () => {
    const tip = await openAt(rect(0, 10, 24, 24))
    expect(tip.style.left).toBe(`${EDGE_PX}px`)
  })

  it("repositions on scroll, from any scrolling container (capture), and on resize", async () => {
    const tip = await openAt(rect(100, 10, 24, 24))
    iconOf().parentElement!.getBoundingClientRect = () => rect(300, 200, 24, 24)
    await act(async () => { clipOf()!.dispatchEvent(new Event("scroll")) })
    expect(tip.style.left).toBe("300px")
    expect(tip.style.top).toBe(`${200 + 24 + GAP_PX}px`)
    iconOf().parentElement!.getBoundingClientRect = () => rect(50, 60, 24, 24)
    await act(async () => { window.dispatchEvent(new Event("resize")) })
    expect(tip.style.left).toBe("50px")
    expect(tip.style.top).toBe(`${60 + 24 + GAP_PX}px`)
  })

})

describe("wi_ux2_01 the popover's dismissal and clicks (portaled, so its clicks count as inside)", () => {
  it("Esc closes it", async () => {
    await openAt(rect(100, 10, 24, 24))
    expect(tipOf()).not.toBeNull()
    await act(async () => { document.dispatchEvent(new KeyboardEvent("keydown", { key: "Escape", bubbles: true })) })
    expect(tipOf()).toBeNull()
  })

  it("a click outside it, on the page, closes it", async () => {
    await openAt(rect(100, 10, 24, 24))
    await act(async () => { document.body.click() })
    expect(tipOf()).toBeNull()
  })

  it("a click inside the popover doesn't close it", async () => {
    const tip = await openAt(rect(100, 10, 24, 24))
    await act(async () => { tip.click() })
    expect(tipOf()).toBe(tip)
  })

  it("aria-describedby names the explanation at every moment: the description closed, the popover open", async () => {
    await render(<Clipped />)
    const icon = iconOf()
    const described = () => document.getElementById(icon.getAttribute("aria-describedby") ?? "")
    expect(described()?.textContent).toMatch(/^Baseline\. /)
    await act(async () => icon.click())
    expect(icon.getAttribute("aria-describedby")).toBe(tipOf()!.id)
    expect(described()).toBe(tipOf())
    await act(async () => icon.click())
    expect(described()?.textContent).toMatch(/^Baseline\. /)
  })
})
