import { describe, expect, it } from "vitest"
import { kindNotKeptText, snippetNotKeptText } from "./chat-copy"
import { notKeptLines, snippetLead } from "./not-kept"
import { splitSources } from "@/components/genie-one-eval/v2/markdown-sources"

// The words a Right's keep leaves out are plain text; Markdown's escapes never show in them.
describe("a snippet's lead", () => {
  it("is its first words, unescaped and as plain text, ending with an ellipsis", () => {
    const raw = "On \\`rtpa\\_catalog\\_v2\\`, rows count once per leg flown, and diverted legs count at their landing."

    expect(snippetLead(raw)).toBe("On rtpa_catalog_v2, rows count once per leg flown…")
  })

  it("is at most eight words and sixty characters, cut at a word", () => {
    const lead = snippetLead("Every single flight leg that is flown on the same ticket counts once toward the route total, always")!

    expect(lead.endsWith("…")).toBe(true)
    expect(lead.split(" ").length).toBeLessThanOrEqual(8)
    expect(lead.length).toBeLessThanOrEqual(61)
    expect(lead).not.toMatch(/\\|`/)
  })

  it("is null for a snippet with no text, and skips blank lines before its first words", () => {
    expect(snippetLead(null)).toBeNull()
    expect(snippetLead("  \n\nA flight counts once.")).toBe("A flight counts once…")
  })
})

describe("the not-kept line for a snippet", () => {
  it("names the snippet by its lead, never its escaped text", () => {
    const answer = [
      `Revenue was **$4.2M** [Knowledge snippet](#source-s1).`,
      "",
      '<a id="source-s1"></a>', "Source 1: Knowledge snippet", "On \\`rtpa\\_catalog\\_v2\\`, rows count once per leg flown.",
    ].join("\n")

    const [line] = notKeptLines([{ kind: "snippet", ref: "s1" }], answer)

    expect(line).toBe(snippetNotKeptText("On rtpa_catalog_v2, rows count once per leg flown…"))
    expect(line).not.toContain("\\")
    expect(line).not.toContain("`")
  })
})

describe("the other names a keep leaves out", () => {
  it("never substitutes an opaque ref or a citation anchor for a missing name", () => {
    const ref = "a1".repeat(16)
    const lines = notKeptLines([{ kind: "dashboard", ref }, { kind: "unknown", ref: "#source-a" }], null,
      [{ kind: "dashboard", ref, label: ref }, { kind: "unknown", ref: "#source-a", label: "#source-a" }])

    expect(lines).toEqual([kindNotKeptText("Dashboard", "dashboard"), kindNotKeptText("Source", "unknown")])
  })

  it("keeps a readable web address when no other name is available", () => {
    const ref = "https://example.com/report"
    expect(notKeptLines([{ kind: "web", ref }], null)).toEqual([kindNotKeptText(ref, "web")])
  })

  it("are plain text: a cited label's escapes are undone", () => {
    const [line] = notKeptLines([{ kind: "web", ref: "k2" }], null,
      [{ kind: "web", ref: "k2", label: "Revenue \\(Q4\\) sheet" }])

    expect(line).toBe(kindNotKeptText("Revenue (Q4) sheet", "web"))
  })

  it("a citation's title is the footer's plain name", () => {
    const answer = [
      '<a id="source-a1"></a>', "Source 1: Sales agent", "GENIE_SPACE: ref1",
    ].join("\n")

    const { sources } = splitSources(answer, { citations: [{ kind: "agent", ref: "ref1", label: "Sales \\_ agent" }] })

    expect(sources[0].name).toBe("Sales _ agent")
  })
})
