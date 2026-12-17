// A suggested benchmark name reads as a name: never a source name cut at its bracket, and never a
// question cut mid-phrase. Synthetic names only.
import { describe, expect, it } from "vitest"
import type { Draft, DraftSource } from "@/types"
import { suggestBenchmarkName } from "./benchmark-name"

type Source = DraftSource
const agent = (name: string): Source => ({ kind: "agent", ref: "a0".repeat(16), name })
const draftOf = (question: string, sources: Source[] = []): Pick<Draft, "questions"> => ({
  questions: [{ id: "q1", question, expected_answer: null, expected_facts: [], expected_sources: sources }],
})

describe("suggestBenchmarkName", () => {
  it("keeps a bracketed source name whole", () => {
    expect(suggestBenchmarkName(draftOf("Q?", [agent("[dev team] Sales Revenue")]))).toContain("[dev team] Sales Revenue")
  })

  it("never suggests a source name cut at its bracket", () => {
    const name = suggestBenchmarkName(draftOf("Q?", [agent("[dev team")]))
    expect(name).not.toContain("[dev team")
  })

  it("never cuts the question mid-phrase: the whole question, or nothing", () => {
    const long = "What was our passenger revenue in thousands of USD for each year of the last decade?"
    const name = suggestBenchmarkName(draftOf(long))
    expect(name === "" || long.startsWith(name)).toBe(true)
    expect(name === "" || name.length === long.replace(/[?.!]+$/, "").length).toBe(true)
  })

  it("never names it after a snippet or a page: their names are labels, not what the questions are about", () => {
    const snippet: Source = { kind: "snippet", ref: "6f1c2d3e-0000-4000-8000-000000000001", name: "Knowledge snippet" }
    const page: Source = { kind: "page", ref: "https://example.com/doc", name: "Query Result" }
    const name = suggestBenchmarkName(draftOf("Revenue by region?", [snippet, snippet, page]))

    expect(name).not.toContain("Knowledge snippet")
    expect(name).not.toContain("Query Result")
    expect(name).toBe(suggestBenchmarkName(draftOf("Revenue by region?")))
  })

  it("names it after the asset the questions expect, over a more-cited snippet", () => {
    const snippet: Source = { kind: "snippet", ref: "6f1c2d3e-0000-4000-8000-000000000001", name: "Knowledge snippet" }
    const name = suggestBenchmarkName(draftOf("Q?", [snippet, snippet, agent("Sales Revenue")]))

    expect(name).toContain("Sales Revenue")
  })

  it("never names it after an asset's ref when it has no display name", () => {
    expect(suggestBenchmarkName(draftOf("Revenue by region?", [{ kind: "agent", ref: "a0".repeat(16) }]))).not.toContain("a0a0")
  })

  it("a short question is suggested whole", () => {
    expect(suggestBenchmarkName(draftOf("Revenue by region?"))).toBe("Revenue by region")
  })
})
