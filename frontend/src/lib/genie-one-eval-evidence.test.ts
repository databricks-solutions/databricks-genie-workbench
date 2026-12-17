import { describe, expect, it } from "vitest"
import { COMMENT_FILL, commentChangeOf, fillSegments, fixEvidenceOf, mergeEvidenceLines } from "./genie-one-eval-evidence"

const diff = (current: string | null, proposed: string) =>
  ({ kind: "comment_diff", ref: "table:synthetic.schema.asset", detail: JSON.stringify({ current, proposed }) })

describe("W43: a comment_diff item is the proposed change, never a Why line", () => {
  it("reads the before and after, and leaves it out of Why", () => {
    const out = fixEvidenceOf([diff("Old text", `Old text\n\n${COMMENT_FILL}`)])
    expect(out.comment).toEqual({ current: "Old text", proposed: `Old text\n\n${COMMENT_FILL}` })
    expect(out.why).toEqual([])
  })

  it("a table with no comment yet has a null current", () => {
    expect(fixEvidenceOf([diff(null, COMMENT_FILL)]).comment?.current).toBeNull()
    expect(commentChangeOf(JSON.stringify({ current: "  ", proposed: "x" }))?.current).toBeNull()
  })

  it("an unreadable comment_diff is not a change, and its text is not shown as JSON either", () => {
    const out = fixEvidenceOf([{ kind: "comment_diff", ref: null, detail: "{not json" }])
    expect(out.comment).toBeNull()
    expect(out.why).toEqual(["{not json"])
  })
})

describe("W43: other structured evidence is a labelled line, never raw JSON", () => {
  it("a JSON object detail reads as Label: key value pairs", () => {
    const out = fixEvidenceOf([{ kind: "stale_context", ref: null, detail: JSON.stringify({ asset_count: 2, mode: "chat" }) }])
    expect(out.why).toEqual(["Stale context: asset count 2; mode chat"])
  })

  it("nested values read as a count or details, and a JSON array reads as a count", () => {
    const out = fixEvidenceOf([
      { kind: "vague_context", ref: null, detail: JSON.stringify({ sources: [1, 2, 3], scope: { a: 1 }, note: null }) },
      { kind: "unsupported_claim", ref: null, detail: JSON.stringify(["x"]) },
    ])
    expect(out.why).toEqual([
      "Vague context: sources 3 items; scope details; note none",
      "Unsupported claim: value 1 item",
    ])
  })

  it("a plain text detail stays as written, and a structured object as an object detail is labelled too", () => {
    const out = fixEvidenceOf([
      { kind: "stale_context", ref: null, detail: "The description is older than the source." },
      { kind: "out_of_scope_source", ref: null, detail: { table: "x" } },
    ])
    expect(out.why).toEqual(["The description is older than the source.", "Out of scope source: table x"])
  })

  it("an item with no detail, or a non-list evidence, gives no Why line", () => {
    expect(fixEvidenceOf([{ kind: "stale_context", ref: null, detail: "  " }, { kind: "x" }])).toEqual({ why: [], comment: null })
    expect(fixEvidenceOf(undefined)).toEqual({ why: [], comment: null })
  })
})

describe("W51: identical evidence lines merge into one, with the count", () => {
  const outside = (ref: string) => ({ kind: "out_of_scope_source", ref: null, detail: `The answer used ${ref}, outside this scope.` })

  it("three identical out-of-scope answers read as one line with the short name", () => {
    const item = outside("synthetic.schema.asset")
    expect(fixEvidenceOf([item, item, item]).why).toEqual(["3 answers used asset, outside this scope."])
  })

  it("different assets stay on their own lines, each merged by its count", () => {
    const why = fixEvidenceOf([outside("s.c.a"), outside("s.c.b"), outside("s.c.a")]).why
    expect(why).toEqual(["2 answers used a, outside this scope.", "The answer used s.c.b, outside this scope."])
  })

  it("an agent handoff repeated reads with its count, and other repeated lines read as a count", () => {
    const handed = { kind: "out_of_scope_agent", ref: null, detail: "Genie One handed the question to synthetic.schema.agent, outside this scope." }
    expect(fixEvidenceOf([handed, handed]).why).toEqual(["2 questions were handed to agent, outside this scope."])
    expect(mergeEvidenceLines(["Same line.", "Same line.", "Other."])).toEqual(["Same line. (2 times)", "Other."])
  })
})

describe("W43: the fill-in placeholder is its own segment", () => {
  it("splits the proposed text so the placeholder is highlighted", () => {
    expect(fillSegments(`Old\n\n${COMMENT_FILL}`)).toEqual([
      { text: "Old\n\n", fill: false },
      { text: COMMENT_FILL, fill: true },
    ])
    expect(fillSegments(COMMENT_FILL)).toEqual([{ text: COMMENT_FILL, fill: true }])
    expect(fillSegments("no placeholder")).toEqual([{ text: "no placeholder", fill: false }])
  })
})
