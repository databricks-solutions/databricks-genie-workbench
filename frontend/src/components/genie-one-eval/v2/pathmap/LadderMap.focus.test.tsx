// @vitest-environment jsdom
/**
 * W71 (a bucket-B): given keyboard focus, each node of the run map is
 * focusable and its tooltip shows on focus as on hover. HW-3's ladder drew the run map's nodes as role=img with no
 * tabindex, and their full name only in a title, which never shows on focus. Synthetic data only.
 */
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it } from "vitest"
import type { FlowModel, FlowNode } from "./flow-model"
import { LadderMap } from "./LadderMap"

const node = (key: string, label: string, column: number, step: number | null): FlowNode => ({
  key, label, column, grade: step != null ? "matched" : "missing", word: step != null ? "Reached" : "Not reached",
  step, touched: 0, wrongOrder: false,
})
const MODEL: FlowModel = {
  observed: [node("a|o", "finance.revenue_metrics_with_a_long_name", 3, 1), node("b|o", "finance.orders", 4, 2)],
  expected: [node("c|e", "finance.revenue_certified", 3, null)],
  placed: true, shaded: false,
}

let host: HTMLDivElement
let root: Root
beforeEach(() => {
  host = document.createElement("div")
  document.body.appendChild(host)
  root = createRoot(host)
})
afterEach(() => {
  act(() => root.unmount())
  host.remove()
})

const nodes = () => [...host.querySelectorAll<HTMLElement>("[data-flow-id]")]
const tooltip = () => host.querySelector('[role="tooltip"]')?.textContent ?? null

describe("wi_m3b_02 W71: the run map's ladder is keyboard reachable, its tooltip on focus as on hover", () => {
  it("every node takes keyboard focus, read-only or pickable", () => {
    act(() => root.render(<LadderMap model={MODEL} question="Revenue by quarter?" />))
    expect(nodes()).toHaveLength(3)
    expect(nodes().every((n) => n.tabIndex === 0)).toBe(true)
    act(() => root.render(<LadderMap model={MODEL} question="Revenue by quarter?" onPick={() => {}} />))
    expect(nodes().every((n) => n.tabIndex === 0)).toBe(true)
  })

  it("focus shows the node's tooltip, with its full name and words, the same as hover", () => {
    act(() => root.render(<LadderMap model={MODEL} question="Revenue by quarter?" />))
    const first = nodes()[0]
    expect(tooltip()).toBeNull()
    act(() => first.focus())
    const onFocus = tooltip()
    expect(onFocus).toContain("finance.revenue_metrics_with_a_long_name")
    expect(onFocus).toContain("Reached")
    act(() => first.blur())
    expect(tooltip()).toBeNull()
    act(() => { first.parentElement!.dispatchEvent(new MouseEvent("mouseover", { bubbles: true })) })
    expect(tooltip()).toBe(onFocus)
  })
})
