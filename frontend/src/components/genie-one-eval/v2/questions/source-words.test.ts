// A source of kind table_or_metric_view (the kind citations and expected sources use) is named by its Unity
// Catalog name, as a table or metric view is, never as "an asset". One name per ref, one grade per
// source line, one word per fact. Behaviour only; synthetic names.
import { describe, expect, it } from "vitest"
import type { ObservationView, PathEvent, QuestionDetail, QuestionSources } from "@/types"
import { expectedSourcesBlock, nameWords, pathReadOf, repeatSourcesOf, SOURCE_FACT_SENTENCE, SOURCE_FACT_WORDS, sourceFactOf, sourceWords, sourceWordsOf } from "./source-words"

describe("a source's words", () => {
  it("names a table_or_metric_view source by its last name part", () => {
    expect(sourceWords({ kind: "table_or_metric_view", ref: "main.finance.mv_revenue", label: null })).toContain("mv_revenue")
  })

  it("still names one from its clean label when it has one", () => {
    expect(sourceWords({ kind: "table_or_metric_view", ref: "main.finance.mv_revenue", label: "Revenue" })).toContain("Revenue")
  })
})

const READ: PathEvent = { seq: 2, kind: "sql_table", ref: "table:finance.commercial_yield", label: "commercial_yield", at: null }
const HANDOFF: PathEvent = { seq: 3, kind: "handoff", ref: "agent:0123456789abcdef0123456789abcdef", label: "Airline Flight Operations", at: null }

describe("W17: one grade of a source line, one word for each fact", () => {
  it("is cited when the repeat's rule doesn't list it missing, whatever the path holds", () => {
    expect(sourceFactOf("finance.commercial_yield", false, [])).toBe("cited")
    expect(sourceFactOf("finance.commercial_yield", false, [READ])).toBe("cited")
  })

  it("is read but not cited when the path reads it and the rule lists it missing, not used otherwise", () => {
    expect(sourceFactOf("finance.commercial_yield", true, [READ])).toBe("read_not_cited")
    expect(sourceFactOf("main.finance.commercial_yield", true, [READ])).toBe("not_used")
    expect(sourceFactOf("finance.commercial_yield", true, [])).toBe("not_used")
  })

  it("reads a Genie Agent's hand-off by its ID, and never a query result or a citation as a read", () => {
    expect(pathReadOf("0123456789abcdef0123456789abcdef", [HANDOFF])).toBe(HANDOFF)
    expect(pathReadOf("finance.commercial_yield", [{ ...READ, kind: "citation" }])).toBeNull()
  })

  it("has one word for each fact without equating an agent match to a direct citation or use", () => {
    expect(SOURCE_FACT_WORDS).toEqual({
      cited: "Matched", read_not_cited: "Read, not cited", not_used: "No read observed",
      via_table: "Matched via table", unconfirmed: "Source unconfirmed",
    })
    expect(SOURCE_FACT_SENTENCE.cited).toBe("The source matched the expectation.")
    expect(SOURCE_FACT_SENTENCE.not_used).toBe("The recorded path shows no read of this source.")
    expect(SOURCE_FACT_SENTENCE.unconfirmed).toContain("can't confirm")
  })

  it("takes the repeat's own lists, or the question's when they show that repeat, or none", () => {
    const repeat = { repeat: 2, outcome: "fail", expected: [], cited: [], extra: [], missing: [{ kind: "table_or_metric_view", ref: "x.y.z", name: null, label: null }] }
    const sources = { outcome: "fail", answer_status: "checked", repeat: 1, expected: [], cited: [], missing: [], extra: [],
      per_repeat: [{ repeat: 1, outcome: "pass", expected: [], cited: [], extra: [], missing: [] }, repeat] } as unknown as QuestionSources
    expect(repeatSourcesOf(sources, 2)?.missing).toHaveLength(1)
    expect(repeatSourcesOf(sources, 1)?.missing).toHaveLength(0)
    expect(repeatSourcesOf({ ...sources, per_repeat: undefined } as QuestionSources, 1)?.outcome).toBe("fail")
    expect(repeatSourcesOf({ ...sources, per_repeat: undefined } as QuestionSources, 2)).toBeNull()
    expect(repeatSourcesOf(null, 1)).toBeNull()
  })
})

describe("W14, W15, W13: one name source, a snippet's words", () => {
  const AGENT = "0123456789abcdef0123456789abcdef"
  const detail = {
    sources: { outcome: "fail", answer_status: "checked", repeat: 1,
      expected: [{ kind: "agent", ref: AGENT, name: "Airline Flight Operations", label: null }], cited: [], missing: [], extra: [] },
  } as unknown as QuestionDetail

  it("names a Genie Agent by the name the question gives, never by its ID", () => {
    const words = sourceWordsOf(detail, null)
    expect(nameWords(AGENT, "agent", words)).toBe("Airline Flight Operations")
    expect(nameWords(AGENT, "agent", sourceWordsOf(null, null))).toBe("a Genie Agent")
  })

  it("names a read by its Unity Catalog name, as a table or metric view is named, never 'an asset'", () => {
    expect(nameWords("finance.commercial_yield", "table_or_metric_view", sourceWordsOf(null, null))).toBe("commercial_yield")
  })

  it("gives a snippet its citation's description and the text of its block in the answer, never its anchor", () => {
    const observation = {
      final_answer: "Revenue is up.\n\n<a id=\"source-1249baaa\"></a>\n**Source 1: Knowledge snippet**\nA flight counts once per leg flown.",
      citations: [{ kind: "snippet", ref: "1249baaa", label: "Flight-count notes", url: "" }],
    } as unknown as ObservationView
    expect(sourceWordsOf(null, observation).snippets.get("1249baaa")).toEqual({ title: "Flight-count notes", text: "A flight counts once per leg flown." })
  })

  it("gives no title for a generic snippet label, and no text when the answer holds none", () => {
    const observation = { final_answer: "Revenue is up.", citations: [{ kind: "snippet", ref: "abc", label: "Knowledge snippet", url: "" }] } as unknown as ObservationView
    expect(sourceWordsOf(null, observation).snippets.get("abc")).toEqual({ title: null, text: null })
  })
})

describe("the expected sources under the expected answer", () => {
  const agent = { kind: "agent" as const, ref: "0123456789abcdef0123456789abcdef", label: null, name: "Flight Operations" }
  const table = { kind: "table_or_metric_view" as const, ref: "main.flights.legs", label: null }

  it("names a single expected Genie Agent as the route, which an answer must go through", () => {
    expect(expectedSourcesBlock([agent, table])).toEqual({ title: "Expected route",
      items: ["Through the Genie Agent Flight Operations"],
      note: "An answer that doesn't go through it is wrong, even when its figures are right." })
  })

  it("lists other expected sources by kind, without claiming the verdict", () => {
    const block = expectedSourcesBlock([table, { ...agent, ref: "fedcba9876543210fedcba9876543210", name: "Other" }, agent])
    expect(block?.title).toBe("Expected sources")
    expect(block?.items).toHaveLength(3)
    expect(block?.items[0]).toContain("Table or metric view: legs")
    expect(block?.note).toBeNull()
  })

  it("shows nothing when no source is expected", () => {
    expect(expectedSourcesBlock([])).toBeNull()
    expect(expectedSourcesBlock(undefined)).toBeNull()
  })
})
