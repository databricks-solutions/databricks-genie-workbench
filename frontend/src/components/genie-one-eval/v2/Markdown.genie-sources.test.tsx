// @vitest-environment jsdom
// Genie One's Pages and knowledge snippets, named in a source block's type line or a
// :citation directive, read as their kind, and link when the answer's citations carry a link (EL-1's rule). A source
// Genie One gives nothing for reads "a Genie One source we couldn't open", never "not available". Synthetic text.
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it } from "vitest"
import { Markdown } from "./Markdown"
import { UNOPENED_SOURCE_TEXT } from "./markdown-sources"

const PAGE = "7a1b2c3d-0000-4000-8000-f63af1abb502"
const HOST = "workspace.example.com"
const ANSWER = [
  "Each leg counts as one flight [Flight-Count Disambiguation](#source-b7-0-3), per :citation[knowledge_snippet.snip-01f0].",
  "Also [Gone](#source-b7-0-4).",
  "",
  '<a id="source-b7-0-3"></a> **Source 3: Flight-Count Disambiguation**',
  `KNOWLEDGE_PAGE: ${PAGE}`,
  '<a id="source-b7-0-4"></a> **Source 4: Gone**',
  "This source is unavailable in this response.",
].join("\n")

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

const items = () => [...host.querySelectorAll<HTMLElement>("[data-testid='g1e-answer-source']")]

describe("lane B25 (C1): Genie One's Pages and knowledge snippets", () => {
  it("names a Page and a knowledge snippet by kind, and an unopened source in words, never 'not available'", async () => {
    await act(async () => root.render(<Markdown text={ANSWER} />))
    const [page, gone, snippet] = items()
    expect(page.textContent).toContain("Flight-Count Disambiguation")
    expect(page.textContent).toContain("Page")
    expect(gone.textContent).toContain(UNOPENED_SOURCE_TEXT)
    expect(snippet.textContent).toContain("Knowledge snippet")
    expect(host.textContent).not.toMatch(/not available/i)
  })

  it("links a source by its citation's link under EL-1's rule", async () => {
    const citations = [{ kind: "page", ref: PAGE, url: `https://${HOST}/one/discover/pages/${PAGE}` },
      { kind: "snippet", ref: "snip-01f0", url: "javascript:alert(1)" }]
    await act(async () => root.render(<Markdown text={ANSWER} citations={citations} workspaceHost={HOST} />))
    const [page, , snippet] = items()
    expect(page.querySelector("a")?.getAttribute("href")).toBe(`https://${HOST}/one/discover/pages/${PAGE}`)
    expect(snippet.querySelector("a")).toBeNull()  // no safe link, so the name stays text
  })
})
