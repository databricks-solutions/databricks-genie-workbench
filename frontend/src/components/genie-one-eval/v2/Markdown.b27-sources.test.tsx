// @vitest-environment jsdom
// Lane B27 (a1). Genie One's real answer, sanitized: a knowledge snippet's block has no type
// line, and an earlier conversation's block says it is unavailable while the answer links its thread. The footer reads
// them as the backend's parse does (the shared fixture, g1e-citations.fixture.json), keeps a snippet's text out of the
// body, and numbers each entry once, from 1. Synthetic text, IDs and host only.
import { act } from "react"
import { createRoot, type Root } from "react-dom/client"
import { afterEach, beforeEach, describe, expect, it } from "vitest"
import fixture from "@/lib/g1e-citations.fixture.json"
import { Markdown } from "./Markdown"
import { EARLIER_CONVERSATION_TEXT, UNOPENED_SOURCE_TEXT, splitSources } from "./markdown-sources"

const REAL = fixture.answers.find((a) => a.name === "snippet_without_type_line")!
const SNIPPET_TEXT = "The DOT on-time definition is"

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

describe("lane B27 W2: a knowledge snippet's block with no type line", () => {
  it("parity: each footer entry is the citation the backend's parse reads from the same answer", () => {
    const { sources } = splitSources(REAL.text, { workspaceHost: REAL.host })
    for (const c of REAL.citations) {
      const entry = c.url.startsWith("#") ? sources.find((s) => `#${s.id}` === c.url) : sources.find((s) => s.name === c.label)
      expect(entry, c.url).toBeTruthy()
      expect([entry!.citationKind, entry!.ref]).toEqual([c.kind, c.ref])
    }
  })

  it("is named a Knowledge snippet, its text kept for the footer and never in the answer's body", async () => {
    const { body, sources } = splitSources(REAL.text, { workspaceHost: REAL.host })
    expect(body).not.toContain(SNIPPET_TEXT)
    const snippet = sources.find((s) => s.citationKind === "snippet")!
    expect(snippet.kind).toBe("Knowledge snippet")
    expect(snippet.text).toContain("`arr_del15 = 0`")

    await act(async () => root.render(<Markdown text={REAL.text} workspaceHost={REAL.host} testId="md" />))
    const entry = items().find((i) => i.textContent?.includes("Knowledge snippet"))!
    expect(entry.dataset.available).toBe("true")
    expect(entry.textContent).not.toContain(UNOPENED_SOURCE_TEXT)
    const details = entry.querySelector<HTMLDetailsElement>("[data-testid='g1e-answer-source-text']")!
    expect(details.open).toBe(false)  // collapsed
    expect(details.textContent).toContain(SNIPPET_TEXT)
    expect(details.querySelector("code")?.textContent).toBe("arr_del15 = 0")
    // Outside the footer, the snippet's text appears nowhere.
    const footer = host.querySelector("[data-testid='g1e-answer-sources']")!
    expect((host.textContent ?? "").replace(footer.textContent ?? "", "")).not.toContain(SNIPPET_TEXT)
  })

  it("a line of the snippet's text shaped like a type line doesn't make it typed; a known type line does", () => {
    const block = (line: string) => ['See [Knowledge snippet](#source-c4-0-3).', "",
      '<a id="source-c4-0-3"></a>', "Source 3: Knowledge snippet", line].join("\n")
    const [lookalike] = splitSources(block("Definition: arr_del15")).sources
    expect([lookalike.citationKind, lookalike.ref, lookalike.text]).toEqual(["snippet", "c4-0-3", "Definition: arr_del15"])
    const [typed] = splitSources(block("KNOWLEDGE_SNIPPET: snip-01f0")).sources
    expect([typed.citationKind, typed.ref, typed.text]).toEqual(["snippet", "snip-01f0", null])
  })
})

describe("lane B27 W3: an earlier Genie One conversation", () => {
  it("reads Earlier conversation when the answer's own link goes to its thread, and links it", async () => {
    await act(async () => root.render(<Markdown text={REAL.text} workspaceHost={REAL.host} citations={REAL.citations} />))
    const entry = items().find((i) => i.textContent?.includes("Alaska 2023 on-time arrival rate"))!
    expect(entry.textContent).toContain(EARLIER_CONVERSATION_TEXT)
    expect(entry.textContent).not.toContain(UNOPENED_SOURCE_TEXT)
    expect(entry.querySelector("a")?.getAttribute("href")).toBe(`https://${REAL.host}/one/chat/threads/01f0c0ffee0000000000000000000005`)
  })

  it("reads it from the answer's conversation citation alone, or from a link with no host", () => {
    const cited = splitSources(REAL.text, { citations: REAL.citations }).sources.find((s) => s.name.startsWith("Alaska"))!
    expect(cited.kind).toBe(EARLIER_CONVERSATION_TEXT)
    const relative = REAL.text.replace(`https://${REAL.host}/one/chat/threads/`, "/one/chat/threads/")
    expect(splitSources(relative).sources.find((s) => s.name.startsWith("Alaska"))!.citationKind).toBe("conversation")
  })

  it("doesn't guess: another host, a query result's link, or nothing at all keeps a source we couldn't open", () => {
    const unplaced = (text: string, workspaceHost: string | null = REAL.host) =>
      splitSources(text, { workspaceHost }).sources.find((s) => s.name.startsWith("Alaska"))!.kind
    expect(unplaced(REAL.text, "other.example.com")).toBeNull()
    expect(unplaced(REAL.text, null)).toBeNull()
    expect(unplaced(REAL.text.replace("0005)", "0005#embed-query_q1)"))).toBeNull()
    expect(unplaced(REAL.text.replace("[Alaska 2023 on-time arrival rate](", "[the earlier answer]("))).toBeNull()
  })
})

describe("lane B27 W6: one number per footer entry, the one its link reads", () => {
  it("numbers the entries from 1 in order, with no list number of its own", async () => {
    await act(async () => root.render(<Markdown text={REAL.text} workspaceHost={REAL.host} />))
    expect(items().map((i) => i.textContent?.match(/^Source (\d+):/)?.[1])).toEqual(["1", "2", "3"])
    expect(host.querySelector<HTMLElement>("[data-testid='g1e-answer-sources']")!.style.listStyleType).toBe("none")
  })

  it("a directive's link reads its entry's number", async () => {
    const text = [`Each leg is one flight :citation[knowledge_snippet.snip-01f0].`, REAL.text].join("\n")
    await act(async () => root.render(<Markdown text={text} testId="md" />))
    const link = [...host.querySelectorAll<HTMLAnchorElement>("a")].find((a) => a.textContent?.startsWith("Source "))!
    const entry = items().find((i) => `#${i.id}` === link.getAttribute("href"))!
    expect(entry.textContent?.startsWith(`${link.textContent}:`)).toBe(true)
    expect(link.textContent).toBe("Source 4")
  })
})
