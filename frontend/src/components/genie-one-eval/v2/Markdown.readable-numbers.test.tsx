// @vitest-environment jsdom
// W29 a result table's raw number in scientific notation ("3.02467891E8") reads as a figure in the live
// answer, with its raw value as the cell's title. Synthetic figures only.
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it } from "vitest"
import { Markdown } from "./Markdown"
import { readableNumber } from "./markdown-sources"

const TABLE = ["| Route | Trips |", "| --- | --- |", "| North | 3.02467891E8 |", "| South | 12 |", "| Label | 2025 total |"].join("\n")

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

const cells = () => [...host.querySelectorAll<HTMLTableCellElement>("td")]

// W84 (the walk): a binary float's noise shows as digits the source never held ("14,082,128.780000001"). The noise
// goes; a real value keeps its digits.
describe("W84 a float artifact reads as the decimal it stands for", () => {
  const fmt = (n: number) => n.toLocaleString(undefined, { maximumFractionDigits: 10 })

  it("trims the binary noise to the shortest form", () => {
    expect(readableNumber("14082128.780000001")).toBe(fmt(14082128.78))
    expect(readableNumber("0.30000000000000004")).toBe(fmt(0.3))
    expect(readableNumber("1234.5600000000002")).toBe(fmt(1234.56))
  })

  it("keeps a real value's digits, however many there are", () => {
    expect(readableNumber("14082128.78")).toBe(fmt(14082128.78))
    expect(readableNumber("0.1234567")).toBe(fmt(0.1234567))
    expect(readableNumber("-2.5")).toBe(fmt(-2.5))
    expect(readableNumber("100000")).toBe(fmt(100000))
  })

  it("in a result table: the cell reads the trimmed figure, its raw value in the title", async () => {
    await act(async () => root.render(<Markdown text={"| Region | Revenue |\n| --- | --- |\n| EMEA | 14082128.780000001 |"} readableNumbers />))
    const [, figure] = cells()
    expect(figure.textContent).toBe(fmt(14082128.78))
    expect(figure.getAttribute("title")).toBe("14082128.780000001")
  })
})

describe("W29 a plain number reads as a figure", () => {
  it("drops the exponent and groups the thousands, in the reader's locale", () => {
    expect(readableNumber("3.02467891E8")).toBe((302467891).toLocaleString(undefined, { maximumFractionDigits: 10 }))
    expect(readableNumber("3.02467891E8")).not.toMatch(/e/i)
  })

  it("drops trailing zeros, and keeps a fraction", () => {
    expect(readableNumber("3.50")).toBe((3.5).toLocaleString(undefined, { maximumFractionDigits: 10 }))
    expect(readableNumber("-2000")).toBe((-2000).toLocaleString(undefined, { maximumFractionDigits: 10 }))
  })

  it("leaves what isn't a plain number, and a magnitude too large or too small to read so, as it is", () => {
    expect(readableNumber("Stores")).toBeNull()
    expect(readableNumber("2025 total")).toBeNull()
    expect(readableNumber("1,234")).toBeNull()
    expect(readableNumber("1e15")).toBeNull()
    expect(readableNumber("0.0000000000001")).toBeNull()
  })

  it("in the live answer's table: the cell shows the figure, its raw value in the title", async () => {
    await act(async () => root.render(<Markdown text={TABLE} readableNumbers />))

    // The body's cells, row by row: North, its figure; South, 12; Label, "2025 total" (words: left as written).
    const [, figure, , small, , words] = cells()
    expect(figure.textContent).toBe((302467891).toLocaleString(undefined, { maximumFractionDigits: 10 }))
    expect(figure.getAttribute("title")).toBe("3.02467891E8")
    expect(small.textContent).toBe("12")
    expect(words.textContent).toBe("2025 total")
    expect(words.getAttribute("title")).toBeNull()
  })

  it("off elsewhere (Screens): the table's cells stay as written", async () => {
    await act(async () => root.render(<Markdown text={TABLE} />))

    const [, figure] = cells()
    expect(figure.textContent).toBe("3.02467891E8")
    expect(figure.getAttribute("title")).toBeNull()
  })
})
