// W10 an expected answer saved from Genie One's Markdown reads, in a table, as a plain
// preview: no heading marks, emphasis, table rules or "Query Result" label. One helper; synthetic text only.
import { describe, expect, it } from "vitest"
import { answerPreviewText } from "./markdown-sources"

const ANSWER = [
  "## Store openings", "",
  "**Four** stores opened in Q3. Query Result", "",
  "| Store | Opened |", "| --- | --- |", "| Austin | July |", "| Denver | *August* |", "",
  "- See [the store list](https://example.com/stores) for `store_id` values",
].join("\n")

describe("W10 answerPreviewText", () => {
  it("reads Genie One's Markdown as its plain words, on one line", () => {
    expect(answerPreviewText(ANSWER)).toBe(
      "Store openings · Four stores opened in Q3. · Store, Opened · Austin, July · Denver, August · See the store list for store_id values")
  })

  it("leaves no Markdown marks behind", () => {
    expect(answerPreviewText(ANSWER)).not.toMatch(/##|\*\*|\| ?---|Query Result|\]\(|`/)
  })

  it("keeps plain text as it is", () => {
    expect(answerPreviewText("About 3.9 million dollars.")).toBe("About 3.9 million dollars.")
  })

  it("drops an answer's source blocks", () => {
    const sourced = 'Four stores.\n\n<a id="source-1"></a> **Source 1: Stores**\nTABLE: main.demo.stores'
    expect(answerPreviewText(sourced)).toBe("Four stores.")
  })
})
