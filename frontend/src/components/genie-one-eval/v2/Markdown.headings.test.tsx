// @vitest-environment jsdom
// W2 an answer's Markdown headings sit below every card's heading (h3), so no page gets a
// second h1 and no answer outranks the card it's in. One rule, in the renderer. Synthetic text only.
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it } from "vitest"
import { Markdown } from "./Markdown"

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

const levels = () => [...host.querySelectorAll("h1, h2, h3, h4, h5, h6")].map((h) => [h.tagName, h.textContent])

describe("W2 an answer's headings sit below its card's", () => {
  it("renders # as h4, ## as h5 and every deeper heading as h6", async () => {
    const text = ["# Revenue", "Some words.", "## By region", "### North", "#### Detail", "###### Deepest"].join("\n\n")
    await act(async () => root.render(<Markdown text={text} />))
    expect(levels()).toEqual([["H4", "Revenue"], ["H5", "By region"], ["H6", "North"], ["H6", "Detail"], ["H6", "Deepest"]])
  })

  it("starts one below the heading its container names (a section's h2: # is h3)", async () => {
    await act(async () => root.render(<Markdown text={"# Report\n\n## Findings"} headingLevel={2} />))
    expect(levels()).toEqual([["H3", "Report"], ["H4", "Findings"]])
  })

  it("never renders an h1, h2 or h3", async () => {
    await act(async () => root.render(<Markdown text={"# One\n\n## Two\n\n### Three"} />))
    expect(host.querySelectorAll("h1, h2, h3")).toHaveLength(0)
  })
})
