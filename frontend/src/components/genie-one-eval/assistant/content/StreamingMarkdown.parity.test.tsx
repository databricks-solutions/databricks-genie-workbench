// @vitest-environment jsdom
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, expect, it, vi } from "vitest"
import { Markdown } from "../../v2/Markdown"
import MarkdownBlocks from "./MarkdownBlocks"
import { streamingBlocks } from "./streaming-blocks"

let host: HTMLElement
let root: Root
beforeEach(async () => {
  vi.stubGlobal("IS_REACT_ACT_ENVIRONMENT", true)
  host = document.createElement("div")
  document.body.append(host)
  root = createRoot(host)
  // Resolve the same lazy import as Write before exercising synchronous token boundaries.
  await act(async () => root.render(<MarkdownBlocks text="Warm" streaming={false} />))
  await act(async () => { await vi.dynamicImportSettled() })
})
afterEach(() => {
  act(() => root.unmount())
  host.remove()
  vi.unstubAllGlobals()
})

// Compare the actual Markdown elements, omitting only range containers and Write's
// additional keyboard scrollbox attributes / code controls (covered in the owner tests).
function contents() {
  const copy = host.cloneNode(true) as HTMLElement
  for (const region of copy.querySelectorAll('[role="region"]')) {
    for (const attr of ["role", "tabindex", "aria-label"]) region.removeAttribute(attr)
  }
  for (const control of copy.querySelectorAll('[aria-label="Copy code"]')) control.parentElement!.parentElement!.remove()
  const nodes = [...copy.querySelectorAll('[data-testid="g1e-md-body"] > *, [data-testid="g1e-answer-sources"]')]
  return nodes.map((node) => node.outerHTML)
}

it.each([
  "A \\*literal\\* and \\`tick. **Real**. metric_name__id",
  "e\u0301 👩🏾‍💻 🇯🇵 🧑‍🚀\n\n_another_",
  "One\n\n- two\n  - sub\n\n    more\n\n- three\n\nEnd",
  "One\n\n> two\n>\n> - three\n>   - four\n\nDone",
  "| Name | Qty |\n| --- | ---: |\n| a\\|b | 001 |\n| c | 9 |",
  "Name | Qty\r\n-----|----\r\na | 2024\r\nb | 0007",
  "P\n\n```sql\nselect `a` \n\nfrom b\n```\n\n`unclosed",
  "~~~txt\n*not prose*\n\n```js\n\nunterminated",
  "````txt\n```\n\nstill fenced\n````",
  "[notes][n]\n\nText.\n\n[n]: /relative",
  "[notes][n]\n\n[n]:\n  https://example.test/x",
  "Footnote[^a]\n\n[^a]: See **here**.",
  "# Top\n\n## Next\n\n### Again\n\nQuery Result",
  "See :citation[snippet.r]\n\n<a id=\"source-s\"></a> **Source 7: Notes**\nSNIPPET: r",
  "![chart](https://example.test/chart) <img src='/asset'>",
  "<video src='/movie'></video>\n\n<script>bad()</script>",
  "[external](https://example.test/path_(ref))",
  "[external](https://example.test/a\\)b)",
  "[external](https://example.test/a\n  \"A title\")",
  "[https://example.test/a](https://example.test/b)",
  "Visit https://example.test/place",
  "Find www.example.test/foo",
  `An email ${["me", "example.test"].join("@")}`,
  "See <https://example.test/notes>",
  "[safe](javascript:alert(1))",
])("renders the original with v2 parity after every UTF-16 split of %s", (source) => {
  act(() => root.render(<Markdown text={source} className="text-primary" />))
  const expected = contents()
  const links = [...host.querySelectorAll("a[href]")].map((a) => a.getAttribute("href"))
  for (let at = 0; at <= source.length; at++) {
    const prefix = source.slice(0, at)
    expect(streamingBlocks(prefix, true).map((part) => part.source).join("")).toBe(prefix)
    act(() => root.render(<MarkdownBlocks text={prefix} streaming />))
    expect(host.querySelector("img, video, iframe, script, audio, source")).toBeNull()
    for (const a of host.querySelectorAll("a[href]")) {
      const href = a.getAttribute("href")
      if (!href?.startsWith("#source-")) expect(links, `partial link at ${at}`).toContain(href)
    }
    act(() => root.render(<MarkdownBlocks text={prefix + source.slice(at)} streaming={false} />))
    expect(contents(), `split at ${at}`).toEqual(expected)
  }
})

it("invalidates the changed range, keeps peers, and resolves late definitions across boundaries", () => {
  const show = (text: string) => act(() => root.render(<MarkdownBlocks text={text} streaming />))
  show("First\n\nOld\n\nSee [note].")
  const first = host.querySelector("p")
  const third = host.querySelectorAll("p")[2]
  show("First\n\nNew\n\nSee [note].")
  expect(host.querySelector("p")).toBe(first)
  expect(host.querySelectorAll("p")[2]).toBe(third)
  expect(host.textContent).not.toContain("Old")
  show("First\n\nNew\n\nSee [note].\n\n[note]: /example")
  expect(host.querySelector("a[href]")).toBeNull()
  show("First\n\nNew\n\nSee [note].\n\n[note]: /example\n")
  expect(host.querySelector("a")?.getAttribute("href")).toBe("/example")
  show("First\n\nNew\n\nSee [note].")
  expect(host.querySelector("a")).toBeNull()
})

it.each(["", "> "])("never pads a streaming table row at any split (prefix '%s')", (prefix) => {
  const header = `${prefix}| Route | Count |\n${prefix}| --- | ---: |\n`
  const row = `${prefix}| A\\|B | 012 |`
  for (let i = 0; i <= row.length; i++) {
    const text = header + row.slice(0, i)
    act(() => root.render(<MarkdownBlocks text={text} streaming />))
    const values = [...host.querySelectorAll("td")].map((cell) => cell.textContent)
    if (i <= row.indexOf("0")) expect(values, text).toEqual([])
    if (values.length) {
      expect(values[0]).toBe("A|B")
      expect(values[1]).toBe(row.slice(row.indexOf("0"), i).replace(/\s*\|?$/, ""))
    }
  }
})

it.each([
  "See [notes](https://example.test/par",
  "See [notes](https://example.test/par\n",
  "[notes](https://example.test/par\n\nOther text.",
  "See <https://example.test/par",
  "![chart](https://example.test/chart",
])("does not activate a destination on an interrupted reply: %s", (text) => {
  act(() => root.render(<MarkdownBlocks text={text} streaming={false} />))
  expect(host.querySelector("a[href], img")).toBeNull()
  expect(host.textContent).toContain("example.test")
})
