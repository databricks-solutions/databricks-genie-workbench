// @vitest-environment jsdom
// NIGHT-1 item 6 Genie One's answer, readable. A result table's headers never wrap one
// letter per line (no wrap, truncated with their full name as the title); its numbers sit right-aligned, read as figures
// where the caller asks, a year column's left as written (L3-21's year rule); a long answer shows its first few
// blocks with Show all. Synthetic figures only.
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it } from "vitest"
import { Markdown } from "./Markdown"

const LONG_HEADER = "total_net_revenue_after_refunds_and_credits"
const TABLE = [
  `| Region | year | ${LONG_HEADER} |`, "| --- | --- | --- |",
  "| North | 2025 | 3.02467891E8 |", "| South | 2024 | 12500 |",
].join("\n")
const PARAGRAPHS = (n: number) => Array.from({ length: n }, (_, i) => `Paragraph ${i + 1} of the answer.`).join("\n\n")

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

const fmt = (n: number) => n.toLocaleString(undefined, { maximumFractionDigits: 10 })
const headers = () => [...host.querySelectorAll<HTMLTableCellElement>("th")]
const rows = () => [...host.querySelectorAll("tbody tr")].map((tr) => [...tr.querySelectorAll<HTMLTableCellElement>("td")])
const blocks = () => [...host.querySelector("[data-testid='g1e-md-body']")!.children] as HTMLElement[]
const toggle = () => host.querySelector<HTMLButtonElement>("[data-testid='g1e-md-show-all']")

describe("NIGHT-1 item 6 a result table reads", () => {
  it("NIGHT-1 each header keeps one line, truncated, its full name as the title", async () => {
    await act(async () => root.render(<Markdown text={TABLE} />))
    const long = headers()[2]
    expect(long.getAttribute("title")).toBe(LONG_HEADER)
    expect(long.className).toContain("whitespace-nowrap")
    expect(long.querySelector("span")?.className).toContain("truncate")
    expect(host.querySelector("table")?.parentElement?.className).toContain("overflow-x-auto")
  })

  it("NIGHT-1 a number sits right-aligned; words don't", async () => {
    await act(async () => root.render(<Markdown text={TABLE} />))
    const [north] = rows()
    expect(north[0].dataset.numeric).toBeUndefined()
    expect(north[2].dataset.numeric).toBe("true")
    expect(north[2].className).toContain("text-right")
  })

  it("NIGHT-1 with readable numbers, a figure groups its thousands, and a year column stays as written", async () => {
    await act(async () => root.render(<Markdown text={TABLE} readableNumbers />))
    const [north, south] = rows()
    expect(north[1].textContent).toBe("2025")
    expect(north[2].textContent).toBe(fmt(302467891))
    expect(south[2].textContent).toBe(fmt(12500))
  })
})

describe("NIGHT-1 item 6 a long answer collapses after a few blocks", () => {
  it("NIGHT-1 past the limit, the rest is hidden behind Show all, and Show less folds it again", async () => {
    await act(async () => root.render(<Markdown text={PARAGRAPHS(7)} collapseAfter={4} />))
    expect(blocks().map((b) => b.hidden)).toEqual([false, false, false, false, true, true, true])
    expect(toggle()?.textContent).toBe("Show all")
    expect(toggle()?.getAttribute("aria-expanded")).toBe("false")
    await act(async () => toggle()!.click())
    expect(blocks().every((b) => !b.hidden)).toBe(true)
    expect(toggle()?.textContent).toBe("Show less")
    await act(async () => toggle()!.click())
    expect(blocks().filter((b) => b.hidden)).toHaveLength(3)
  })

  it("NIGHT-1 within the limit, or with no limit, nothing is hidden and there's no Show all", async () => {
    await act(async () => root.render(<Markdown text={PARAGRAPHS(4)} collapseAfter={4} />))
    expect(blocks().some((b) => b.hidden)).toBe(false)
    expect(toggle()).toBeNull()
    await act(async () => root.render(<Markdown text={PARAGRAPHS(7)} />))
    expect(blocks().some((b) => b.hidden)).toBe(false)
    expect(toggle()).toBeNull()
  })
})
