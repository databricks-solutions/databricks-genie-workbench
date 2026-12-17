// @vitest-environment jsdom
// Walk 3 L3-36 (request ac): a source whose name holds a bracketed tag, "[dev …] Airline Commercial
// Revenue", is kept whole: the answer's link text, its Sources entry, and the parse that places an earlier
// conversation by its link. Synthetic names; the shared fixture (g1e-citations.fixture.json) holds the backend's read.
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it } from "vitest"
import fixture from "@/lib/g1e-citations.fixture.json"
import { Markdown } from "./Markdown"
import { splitSources } from "./markdown-sources"

const HOST = "workspace.example.com"
const AGENT = "0123456789abcdef0123456789abcdef"
const THREAD = "01f0c0ffee0000000000000000000009"
const ANSWER = [
  "Revenue rose [[dev team] Commercial Revenue](#source-b7-0-2).",
  `It matches [[dev team] Revenue check](https://${HOST}/one/chat/threads/${THREAD}).`,
  "",
  '<a id="source-b7-0-2"></a> **Source 2: [dev team] Commercial Revenue**',
  `GENIE_SPACE: ${AGENT}`,
  '<a id="source-b7-0-3"></a> **Source 3: [dev team] Revenue check**',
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

describe("L3-36 a bracketed source name is kept whole", () => {
  it("L3-36 the Sources entries name each source whole, an earlier conversation placed by its bracketed link", () => {
    const { sources } = splitSources(ANSWER, { workspaceHost: HOST })
    expect(sources.map((s) => [s.name, s.citationKind])).toEqual([
      ["[dev team] Commercial Revenue", "agent"],
      ["[dev team] Revenue check", "conversation"],
    ])
  })

  it("L3-36 the answer's link reads the whole name, its inner brackets as text", async () => {
    await act(async () => root.render(<Markdown text={ANSWER} workspaceHost={HOST} />))
    const links = [...host.querySelectorAll("p a")].map((a) => a.textContent)
    expect(links).toEqual(["[dev team] Commercial Revenue", "[dev team] Revenue check"])
    expect(host.querySelector("p")?.textContent).toBe("Revenue rose [dev team] Commercial Revenue.\nIt matches [dev team] Revenue check.")
  })

  // Dev's raw shape: Genie One links only the bracket tag and cuts its own block's name at the first "]".
  const SPACE = "01f05a1e5a1e00000000000000000002"
  const ANCHOR = "source-5a1e5a1e-0000-4000-8000-000000000001-0-2"
  const RAW = `Revenue is reported in Schedule P-1.2 filings. Query Result [[dev team](#${ANCHOR}) Airline Commercial Revenue]` +
    `\n\n<a id="${ANCHOR}"></a> **Source 1: \\[dev team**\nGENIE_SPACE: ${SPACE}\n`
  const TITLE = "[dev team] Airline Commercial Revenue"

  it("L3-36 Genie One's cut link reads as one link to its source, the tag and the rest together", async () => {
    await act(async () => root.render(<Markdown text={RAW} />))
    const p = host.querySelector("p")!
    expect(p.textContent).toBe("Revenue is reported in Schedule P-1.2 filings. [dev team] Airline Commercial Revenue")
    expect([...p.querySelectorAll("a")].map((a) => [a.textContent, a.getAttribute("href")])).toEqual([[TITLE, `#${ANCHOR}`]])
  })

  it("L3-36 with the answer's citations, the source's title names its link and its Sources entry", async () => {
    const citations = [{ kind: "agent", ref: SPACE, url: `#${ANCHOR}`, label: TITLE }]
    await act(async () => root.render(<Markdown text={RAW} citations={citations} />))
    expect(host.querySelector("p a")?.textContent).toBe(TITLE)
    const entry = host.querySelector<HTMLElement>("[data-testid='g1e-answer-source']")!
    expect(entry.textContent).toContain(TITLE)
    expect(entry.textContent).not.toMatch(/\[dev team(?!\])/)
  })

  it("L3-36 parity: the backend's parse of the same answer names it whole (the shared fixture)", () => {
    const shared = fixture.answers.find((a) => a.name === "bracketed_agent_name")!
    expect(shared.citations.map((c) => [c.kind, c.label])).toEqual([["agent", "[dev team] Commercial Revenue"]])
    const { sources } = splitSources(shared.text, { workspaceHost: shared.host })
    expect(sources.find((s) => `#${s.id}` === shared.citations[0].url)?.name).toBe("[dev team] Commercial Revenue")
  })
})
