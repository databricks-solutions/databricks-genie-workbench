// @vitest-environment jsdom
/**
 * How it works (v2): the two paths and the toggle, the live miniature per step, the traveller, keyboard stepping,
 * accessible names, and the diagram's paints as the shared tokens (so both themes follow the page).
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it } from "vitest"
import { HOW_STEPS, STATIONS } from "./how-steps"
import { HOW_TITLE, HowItWorks, type Focus } from "./HowItWorks"

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  ;(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(() => {
  act(() => root.unmount())
  host.remove()
})

const q = <T extends Element = HTMLElement>(id: string) => host.querySelector<T>(`[data-testid="${id}"]`)
const headline = () => q("g1e-how-headline")?.textContent ?? ""
const key = (k: string) => act(async () => q("g1e-how-it-works")!.dispatchEvent(new KeyboardEvent("keydown", { key: k, bubbles: true })))
const current = () => host.querySelector<HTMLButtonElement>('[aria-current="step"]')
const focus = (f: Focus) => act(async () => q<HTMLButtonElement>(`g1e-how-focus-${f}`)!.click())
const pick = (id: string) => act(async () => q<HTMLButtonElement>(`g1e-how-step-${id}`)!.click())
const position = () => q("g1e-how-position")!.textContent

async function render() {
  await act(async () => root.render(<HowItWorks />))
}

describe("How it works (UI-1): both paths, one toggle", () => {
  it("renders the title, the two paths laid out together, and the first step", async () => {
    await render()

    expect(host.querySelector("h2")?.textContent).toBe(HOW_TITLE)
    expect(q("g1e-how-step-chat-write")).not.toBeNull()
    expect(q("g1e-how-step-scope")).not.toBeNull()
    expect(headline()).toBe(HOW_STEPS[0].headline)
    expect(current()?.getAttribute("data-testid")).toBe("g1e-how-step-chat-write")
  })

  it("the toggle focuses one path; the benchmark and the shared steps stay in view with either", async () => {
    await render()

    await focus("chat")
    expect(q("g1e-how-focus-chat")!.getAttribute("aria-pressed")).toBe("true")
    expect(q("g1e-how-step-scope")).toBeNull()
    expect(q("g1e-how-step-chat-grade")).not.toBeNull()
    expect(q("g1e-how-step-benchmark")).not.toBeNull()
    expect(q("g1e-how-step-retest")).not.toBeNull()
    expect(position()).toBe("1 of 9")

    await focus("benchmarks")
    expect(q("g1e-how-step-chat-grade")).toBeNull()
    expect(q("g1e-how-step-review")).not.toBeNull()
    expect(q("g1e-how-step-benchmark")).not.toBeNull()
    expect(headline()).toBe(HOW_STEPS[3].headline)  // the first step in view for this path, Scope
    expect(position()).toBe("1 of 10")

    await focus("both")
    expect(position()).toMatch(/of 13$/)
  })

  it("dims the path not in focus, and draws its lines only, never by colour alone", async () => {
    await render()

    await focus("chat")
    const bench = host.querySelector<SVGGElement>('[data-track="benchmarks"]')!
    expect(bench.getAttribute("opacity")).toBe("0.35")
    expect(host.querySelector('[data-track="chat"]')!.getAttribute("opacity")).toBe("1")
    expect(host.querySelector('[data-track="shared"]')!.getAttribute("opacity")).toBeNull()
  })
})

describe("How it works (UI-1): each step shows its real screen element, and the traveller moves to it", () => {
  it("each step's headline, lines and source show, with the miniature for that step", async () => {
    await render()

    for (const s of HOW_STEPS) {
      await pick(s.id)
      expect(headline()).toBe(s.headline)
      const lines = [...host.querySelectorAll("[data-testid='g1e-how-step-text'] li")].map((li) => li.textContent)
      expect(lines).toEqual([...s.lines])
      expect(host.textContent, s.id).not.toContain("Source:")
      expect(q(`g1e-how-mini-${s.miniature}`), s.id).not.toBeNull()
      expect(q("g1e-how-miniature")!.textContent).toContain("A synthetic example")
      expect(q("g1e-how-miniature")!.textContent, s.id).not.toMatch(/\b(?:answer[ -]keys?|Inferred keys?)\b/i)
      if (s.id === "plan") expect(q("g1e-how-miniature")!.textContent).toContain("Ground truth forecast")
      if (s.id === "grade") expect(q("g1e-how-miniature")!.textContent).toContain("No separate facts check")
    }
  })

  it("the traveller sits on the active step's station, and moves with a transition that reduced motion turns off", async () => {
    await render()

    await pick("chat-grade")
    const traveller = q<SVGGElement>("g1e-how-traveller")!
    expect(traveller.style.transform).toBe(`translate(${STATIONS["chat-grade"].x}px, ${STATIONS["chat-grade"].y}px)`)
    expect(traveller.getAttribute("class")).toContain("transition-transform")
    expect(traveller.getAttribute("class")).toContain("motion-reduce:transition-none")
    await pick("retest")
    expect(traveller.style.transform).toBe(`translate(${STATIONS.retest.x}px, ${STATIONS.retest.y}px)`)
  })

  it("the active station is marked by its border and weight, and the step's word is on the diagram", async () => {
    await render()

    await pick("fixes")
    const station = host.querySelector('[data-station="fixes"]')!
    expect(station.getAttribute("data-active")).toBe("true")
    expect(station.querySelector("text")!.textContent).toBe("Fixes")
    expect(host.querySelector('[data-station="scope"]')!.getAttribute("data-active")).toBeNull()
  })
})

describe("How it works (UI-1): keyboard stepping and accessible names", () => {
  it("the arrow keys, Home and End step through the tab in order, and stop at the ends", async () => {
    await render()

    await key("ArrowRight")
    expect(current()?.getAttribute("data-testid")).toBe("g1e-how-step-chat-answer")
    await key("End")
    expect(headline()).toBe(HOW_STEPS[12].headline)
    await key("ArrowRight")
    expect(position()).toBe("13 of 13")
    await key("Home")
    expect(headline()).toBe(HOW_STEPS[0].headline)
    await key("ArrowLeft")
    expect(position()).toBe("1 of 13")
  })

  it("the arrow keys step within the path in view", async () => {
    await render()

    await focus("benchmarks")
    await key("End")
    expect(position()).toBe("10 of 10")
    await key("ArrowUp")
    expect(current()?.getAttribute("data-testid")).toBe("g1e-how-step-fixes")
  })

  it("every step button has an accessible name with its path, its place in the tab and its name", async () => {
    await render()

    expect(q("g1e-how-step-chat-write")!.getAttribute("aria-label")).toBe("Write in Chat, step 1 of 13: Write")
    expect(q("g1e-how-step-retest")!.getAttribute("aria-label")).toBe("After the benchmark, for both, step 13 of 13: Retest")
    expect(q("g1e-how-focus-chat")!.textContent).toBe("Write in Chat")
    expect(q("g1e-how-focus-benchmarks")!.textContent).toBe("Benchmark a scope")
  })

  it("the Previous and Next buttons name the step they go to, and disable at the ends", async () => {
    await render()

    expect(q<HTMLButtonElement>("g1e-how-prev")!.disabled).toBe(true)
    await act(async () => q<HTMLButtonElement>("g1e-how-next")!.click())
    expect(q("g1e-how-next")!.textContent).toBe("Next: Mark Right or Wrong")
    expect(q("g1e-how-prev")!.textContent).toBe("Previous: Write")
  })
})

describe("How it works (UI-1): the diagram's paints are the shared tokens, so both themes follow the page", () => {
  it("no hex, rgb or hsl in the diagram, and every paint is a CSS variable from the page's tokens", async () => {
    await render()

    const svg = q<SVGElement>("g1e-how-diagram")!
    const paints = [...svg.querySelectorAll("[fill],[stroke]")].flatMap((el) => [el.getAttribute("fill"), el.getAttribute("stroke")])
      .filter((v): v is string => v != null && v !== "none")
    expect(paints.length).toBeGreaterThan(0)
    for (const paint of paints) expect(paint).toMatch(/^var\(--/)
    expect(svg.outerHTML).not.toMatch(/#[0-9a-fA-F]{3,8}\b|rgb\(|hsl\(/)
  })

  it("the miniatures use no literal colour either", async () => {
    await render()

    for (const s of HOW_STEPS) {
      await pick(s.id)
      const html = q("g1e-how-miniature")!.innerHTML
      expect(html, s.id).not.toMatch(/#[0-9a-fA-F]{3,8}\b|rgb\(|hsl\(/)
    }
  })
})
