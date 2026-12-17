import { describe, expect, it } from "vitest"
import fixture from "./g1e-citations.fixture.json"
import { namesASource } from "./genie-one-eval"
import type { Citation } from "@/types"

const citation = (kind: string): Citation => ({ kind, ref: "r", label: "l", url: "https://example.com/x" } as Citation)

describe("rules_citations: the frontend reads the one rule (genie_one_eval.rules.citations, ADR-059 AD-5)", () => {
  it.each(fixture.cases.map((c) => [c.kind, c.names_a_source] as const))("rules_citations namesASource(%s) is %s", (kind, expected) => {
    expect(namesASource(citation(kind))).toBe(expected)
  })
})
