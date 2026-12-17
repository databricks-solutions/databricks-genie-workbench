/**
 * Lane Q26i (the From column means one thing on both benchmark screens, how a question came
 * into the benchmark, read from one map: Generated, A real question, Added in Chat, CSV import.
 */
import { readFileSync } from "node:fs"
import { dirname, join } from "node:path"
import { fileURLToPath } from "node:url"
import { describe, expect, it } from "vitest"
import { GLOSSARY, termTokens } from "@/lib/genie-one-eval-glossary"
import { ORIGIN_WORDS, originText } from "./benchmarks-view"

const here = dirname(fileURLToPath(import.meta.url))

describe("q26i B6 one origin map for both benchmark screens", () => {
  it("names each way a question comes in", () => {
    expect({ ...ORIGIN_WORDS }).toEqual({ generated: "Generated", real: "A real question", chat: "Added in Chat", csv: "CSV import" })
    expect(originText("chat")).toBe("Added in Chat")
    expect(originText("csv")).toBe("CSV import")
    expect(originText("generated")).toBe("Generated")
  })

  it("the Benchmark screen reads the same map, with no words of its own for From", () => {
    const source = readFileSync(join(here, "../benchmark/BenchmarkScreen.tsx"), "utf8")
    expect(source).toContain("ORIGIN_WORDS")
    expect(source).not.toMatch(/"A real question"|IMPORTED_FROM_TEXT = "Import"/)
  })

  it("A real question is a glossary term", () => {
    expect(GLOSSARY.find((e) => e.key === "real_question")?.term).toBe("A real question")
    expect(termTokens("A real question").map((t) => t.key)).toEqual(["real_question"])
  })
})
