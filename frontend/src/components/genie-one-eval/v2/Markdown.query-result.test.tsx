// @vitest-environment jsdom
// Walk 3 L3-21: Genie One ends a sentence with its citation label "Query Result" for a query-result source,
// with no link (dev run 5bfde345, g-7c9d156634c7c2d0). It's never prose: a chip to the repeat's query result when the
// screen has one to open, else dropped. Synthetic text in the answer's shape.
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest"
import { Markdown } from "./Markdown"

const ANSWER = "Passengers fell roughly 4.4%. Query Result\n- **COVID impact** cut the spring months.\n- Recovery began in June. Query Result\n"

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

const chips = () => [...host.querySelectorAll<HTMLButtonElement>("[data-testid='g1e-md-query-result']")]

describe("L3-21 Genie One's 'Query Result' label is a chip or nothing, never prose", () => {
  it("L3-21 with a result to open, each label is a chip that opens it", async () => {
    const open = vi.fn()
    await act(async () => root.render(<Markdown text={ANSWER} onOpenQueryResult={open} />))
    expect(chips()).toHaveLength(2)
    expect(chips()[0].closest("p")?.textContent).toContain("Passengers fell roughly 4.4%.")
    await act(async () => chips()[1].click())
    expect(open).toHaveBeenCalledOnce()
    expect(host.querySelector("strong")?.textContent).toBe("COVID impact")
  })

  it("L3-21 with none, the label is dropped and the sentence reads as Genie One wrote it", async () => {
    await act(async () => root.render(<Markdown text={ANSWER} />))
    expect(chips()).toHaveLength(0)
    expect(host.textContent).not.toContain("Query Result")
    expect(host.textContent).toContain("Passengers fell roughly 4.4%.")
    expect(host.textContent).toContain("Recovery began in June.")
  })

  // Chat on dev: the label after a sentence's end, mid-line, before a citation link.
  const CHAT = "Reserves are reported in Schedule P-1.2 filings. Query Result [[dev team] Commercial Revenue](#source-b7-0-2).\n\n" +
    '<a id="source-b7-0-2"></a> **Source 2: [dev team] Commercial Revenue**\nGENIE_SPACE: 0123456789abcdef0123456789abcdef\n'

  it("L3-21 a label after a sentence and before a citation is dropped where there's no chip, the citation kept", async () => {
    await act(async () => root.render(<Markdown text={CHAT} />))
    const p = host.querySelector("p")!
    expect(p.textContent).toBe("Reserves are reported in Schedule P-1.2 filings. [dev team] Commercial Revenue.")
    expect(p.querySelector("a")?.textContent).toBe("[dev team] Commercial Revenue")
  })

  it("L3-21 the same label is a chip where the screen has a result to open", async () => {
    await act(async () => root.render(<Markdown text={CHAT} onOpenQueryResult={vi.fn()} />))
    expect(chips()).toHaveLength(1)
    expect(host.querySelector("p")?.textContent).toBe("Reserves are reported in Schedule P-1.2 filings. Query result [dev team] Commercial Revenue.")
  })

  it("L3-21 the words in a sentence of their own are left alone", async () => {
    await act(async () => root.render(<Markdown text="Open the Query Result tab to see it." />))
    expect(host.textContent).toBe("Open the Query Result tab to see it.")
  })
})
