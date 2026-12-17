import { describe, expect, it } from "vitest"
import { streamingBlocks } from "./streaming-blocks"

describe("safe source ranges", () => {
  const bodies = (text: string) => streamingBlocks(text, false).map((part) => part.source)
  it.each([
    "```sql\nselect 1\n\nfrom t\n```",
    "~~~~text\n~~~\n\nliteral\n~~~~",
    "- a\n  - nested\n\n    continued\n\n- b",
    "1. one\n\n2. two\n   > more",
    "> a\n>\n> b",
    "    indented\n\n    still code",
    "| who | why |\n| --- | --- |\n| a | b |",
  ])("keeps %s together", (block) => {
    expect(bodies(`First\n\n${block}\n\nLast`).join("")).toBe(`First\n\n${block}\n\nLast`)
    expect(bodies(`First\n\n${block}\n\nLast`).some((part) => part.includes(block))).toBe(true)
  })

  it.each([
    "[read][this]\n\n[this]: /path", "One[^a].\n\n[^a]: note", "Hi :citation[snippet.ref]\n\nNext.",
    "See [details](#source-1).\n\n<a id=\"source-1\"></a> **Source 1: Flights**\nTABLE: fact",
    "<!-- first\n\nsecond -->\n\nThird",
  ])("uses one document for distant bindings: %s", (text) => {
    expect(bodies(text)).toEqual([text])
  })

  it.each([
    ["A **strong", "A **strong**"], ["A *word", "A *word*"], ["A _word", "A _word_"],
    ["A __strong", "A __strong__"], ["Try `a_b", "Try `a_b`"], ["Try ``a`b", "Try ``a`b``"],
    ["`a_b`", "`a_b`"], ["metric_view_name", "metric_view_name"], ["user__id", "user__id"],
    ["a * b", "a * b"], ["escaped \\*star", "escaped \\*star"], ["a \\`tick", "a \\`tick"],
    ["```sql\nselect *", "```sql\nselect *"], ["~~~sql\n`id", "~~~sql\n`id"],
    ["> ```sql\n> **x", "> ```sql\n> **x"], ["- ~~~text\n  `foo", "- ~~~text\n  `foo"],
    ["A `foo\\`bar", "A `foo\\`bar"], ["Try `x\\`", "Try `x\\`"],
    ["`path\\", "`path\\"], ["- * ", "- * "], ["*hi\\", "*hi\\"],
  ])("repairs only an unambiguous open tail: %s", (text, display) => {
    expect(streamingBlocks(text, true).at(-1)?.markdown).toBe(display)
    expect(streamingBlocks(text, false).at(-1)?.markdown).toBe(text)
  })
})
