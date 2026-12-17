// @vitest-environment jsdom
// Genie One's answer carries source blocks, `<a id="source-<id>"></a> **Source N: <name>**` then `<TYPE>: <ref>`.
// The one answer renderer (Screens and Chat) never shows those anchor tags as text: the blocks become a sources footer,
// each source by its name and kind, and an in-answer link to one jumps to it in the page. Behaviour only; synthetic text.
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it } from "vitest"
import { displayProblems } from "@/lib/genie-one-eval-display"
import { Markdown } from "./Markdown"

const AGENT = "01f1eecd000000000000000000000ab1"
const ANSWER = [
  "Southwest operated **1,380,086** flights. Query Result [Synthetic Flight Operations (twin)](#source-a1-0-2)",
  "The count follows [Flight-Count Disambiguation](#source-a1-0-3).",
  "",
  '<a id="source-a1-0-2"></a> **Source 2: Synthetic Flight Operations (twin)**',
  `GENIE_SPACE: ${AGENT}`,
  '<a id="source-a1-0-3"></a> **Source 3: Flight-Count Disambiguation**',
  "This source is unavailable in this response.",
].join("\n")

// The human's live answer on dev, in its exact shapes (synthetic names and IDs): an escaped heading, a line
// and a blank line before the type line, and an inline :citation directive.
const PAGE = "7a1b2c3d-0000-4000-8000-f63af1abb502"
const REAL = [
  "Southwest operated **1,380,086** flights [Synthetic Flight Operations \\(twin\\)](#source-b7-0-2).",
  `Each leg counts as one flight :citation[knowledge_page.${PAGE}].`,
  "",
  '<a id="source-b7-0-2"></a>',
  "**Source 2: Synthetic Flight Operations \\(twin\\)**",
  "",
  "The space that answered the count.",
  "",
  `GENIE_SPACE: ${AGENT}`,
  "",
  "Counts are by leg.",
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

async function render(text: string) {
  await act(async () => root.render(<Markdown text={text} testId="md" />))
}

describe("lane Q8: source blocks in an answer", () => {
  it("never shows the anchor tags, the type line or an ID as text", async () => {
    await render(ANSWER)
    const shown = host.textContent ?? ""
    expect(shown).not.toContain("<a")
    expect(shown).not.toContain("GENIE_SPACE")
    expect(shown).not.toContain(AGENT)
    // Only the source blocks' own problems: Genie's "Query Result" wording in the answer is its text, not a block's.
    expect(displayProblems(host.querySelector("[data-testid='g1e-answer-sources']")?.textContent ?? "")).toEqual([])
  })

  it("lists each source in a footer, in order, by its name, with the source's anchor", async () => {
    await render(ANSWER)
    const items = [...host.querySelectorAll<HTMLElement>("[data-testid='g1e-answer-source']")]
    expect(items.map((i) => i.id)).toEqual(["source-a1-0-2", "source-a1-0-3"])
    expect(items[0].textContent).toContain("Synthetic Flight Operations (twin)")
    expect(items.map((i) => i.dataset.available)).toEqual(["true", "false"])
  })

  it("keeps a link to a source in the page, never a new tab", async () => {
    await render(ANSWER)
    const link = [...host.querySelectorAll<HTMLAnchorElement>("a")].find((a) => a.getAttribute("href") === "#source-a1-0-2")!
    expect(link).toBeTruthy()
    expect(link.getAttribute("target")).toBeNull()
  })

  it("still renders the answer's own markdown", async () => {
    await render(ANSWER)
    expect(host.querySelector("strong")?.textContent).toBe("1,380,086")
  })

  it("hides a stray source anchor that has no block", async () => {
    await render('Flights rose.\n\n<a id="source-a1-0-9"></a>')
    expect(host.textContent).not.toContain("<a")
    expect(host.querySelector("[data-testid='g1e-answer-sources']")).toBeNull()
  })

  it("lane Q11 an escaped heading, with lines before its type line, reads as its source: no escapes, no type line, no ID", async () => {
    await render(REAL)
    const shown = host.textContent ?? ""
    expect(shown).not.toContain("GENIE_SPACE")
    expect(shown).not.toContain(AGENT)
    expect(shown).not.toContain("\\(")
    const first = host.querySelector<HTMLElement>("[data-testid='g1e-answer-source']")!
    expect(first.id).toBe("source-b7-0-2")
    expect(first.textContent).toContain("Synthetic Flight Operations (twin)")
    expect(first.dataset.available).toBe("true")
    expect(shown).toContain("Counts are by leg.")
  })

  it("lane Q11 a :citation directive is a link to its footer entry, never raw text", async () => {
    await render(REAL)
    expect(host.textContent).not.toContain(":citation[")
    expect(host.textContent).not.toContain(PAGE)
    const links = [...host.querySelectorAll<HTMLAnchorElement>("[data-testid='md'] a")].filter((a) => a.getAttribute("href") !== "#source-b7-0-2")
    expect(links).toHaveLength(1)
    const target = links[0].getAttribute("href")!.slice(1)
    const entry = [...host.querySelectorAll<HTMLElement>("[data-testid='g1e-answer-source']")].find((e) => e.id === target)
    expect(entry).toBeTruthy()
    expect(entry!.dataset.available).toBe("true")
    expect(links[0].getAttribute("target")).toBeNull()
  })

  it("lane Q11 an unavailable block never takes the next block's type line; a directive of an unknown kind says so", async () => {
    await render([
      "See [Gone](#source-b7-0-2) and [Ops](#source-b7-0-3) :citation[notebook.abc].", "",
      '<a id="source-b7-0-2"></a> **Source 2: Gone**', "This source is unavailable in this response.",
      '<a id="source-b7-0-3"></a> **Source 3: Ops**', `GENIE_SPACE: ${AGENT}`,
    ].join("\n"))
    const items = [...host.querySelectorAll<HTMLElement>("[data-testid='g1e-answer-source']")]
    expect(items.map((i) => i.dataset.available)).toEqual(["false", "true", "false"])
    expect(host.textContent).not.toContain(":citation[")
    expect(host.textContent).not.toContain("unavailable in this response")
  })

  it("leaves an answer with no sources as it was, external links in a new tab", async () => {
    await render("See [the docs](https://docs.example.com).")
    expect(host.querySelector("[data-testid='g1e-answer-sources']")).toBeNull()
    expect(host.querySelector("a")?.getAttribute("target")).toBe("_blank")
  })
})
