import { readFileSync, readdirSync } from "node:fs"
import { dirname, join } from "node:path"
import { fileURLToPath } from "node:url"
import { describe, expect, it } from "vitest"
import { OLD_WORDS } from "../quality-rules"
import { KEY_DISPLAY, LEVELS, knownKeyWordOf } from "./answer-key"

/**
 * AC-WI-UX2-20.4, the scope lead's half: New scope, the Benchmark, the plan andcopy, the glossary, the UX
 * spec and the prototype say no old level word. The result screens are a (quality-gate.test.tsx).
 *
 * Kept, by name, because none is a level:
 * - "Governed tag(s)": Unity Catalog's own term for the tags a domain is read from.
 * - "Routing" as the diagnosis's cause step, and the spec's section on URL routing. Lane Q26i: the rule
 *   (quality-rules OLD_WORDS) matches only the level's phrase, "Routing key(s)", so Routing alone passes.
 * - "draft" as a saved draft, a drafted label, or a fix draft.
 * - A reading map's key (`governed: "certified"`) or a `KeyStrength` list: the stored word a row was written with,
 *   read as its level and never shown.
 */
const root = join(dirname(fileURLToPath(import.meta.url)), "../../../../../..")
const GUIDE_TERMS = "docs/docs/platform/genie-one-eval/guide/reference.md"
const SCREEN_DIRS = ["scope", "plan", "review", "v2/new-scope", "v2/benchmark"].map((d) => `frontend/src/components/genie-one-eval/${d}`)
const LIBS = ["genie-one-eval-scope.ts", "genie-one-eval-review.ts", "genie-one-eval-glossary.ts"].map((f) => `frontend/src/lib/${f}`)

const KEPT: readonly (string | RegExp)[] = [
  /\bgoverned tags?\b/gi,
  /\bgoverned tag key\b/g,
  "Routing ### 2",
  "| Routing | Query string",
  "save as draft",
  "Reads each draft with its evidence",
  "never shows a draft in an agreement figure",
  "Added to a fix draft",
]
const READING = /^\s*(governed|trusted|corroborated|routing|draft): "|\bKeyStrength\[\]/

const sources = (dir: string): string[] => readdirSync(join(root, dir), { withFileTypes: true }).flatMap((e) =>
  e.isDirectory() ? sources(`${dir}/${e.name}`) : /\.tsx?$/.test(e.name) && !/\.test\.tsx?$/.test(e.name) ? [`${dir}/${e.name}`] : [])

function oldWords(file: string, text: string, code: boolean): string[] {
  return text.split("\n").flatMap((line, i) => {
    if (code && (/^\s*(\/\/|\*|\/\*)/.test(line) || READING.test(line))) return []
    const rest = KEPT.reduce<string>((l, kept) => l.replaceAll(kept, ""), line)
    return OLD_WORDS.test(rest) ? [`${file}:${i + 1}: ${line.trim().slice(0, 120)}`] : []
  })
}

describe("wi_ux2_20 no old level word in New scope, the Benchmark, the glossary, the UX spec or the prototype (AC-WI-UX2-20.4)", () => {
  it("wi_ux2_20 the check flags each old level word and keeps Unity Catalog's Governed tags", () => {
    const planted = ["26 of 37 governed or trusted right", "Trusted 12", "14 corroborated questions", "<span>Routing key</span>", "Draft key"]
    expect(planted.map((line) => oldWords("x", line, false).length)).toEqual(planted.map(() => 1))
    expect(oldWords("x", "Governed tags couldn't be read · the domain's governed tag key", false)).toEqual([])
    expect(oldWords("x", "Governed tags and a governed key", false)).toHaveLength(1)
  })

  it("wi_r_o 'draft' in ordinary copy passes; the old level phrase 'Draft key' still fails (Chat request o)", () => {
    expect(oldWords("x", "Your draft question set has 4 questions", false)).toEqual([])
    expect(oldWords("x", "Save this draft, then run it from the panel", false)).toEqual([])
    expect(oldWords("x", "Draft key", false)).toHaveLength(1)
    expect(oldWords("x", "Each draft key is Certified", false)).toHaveLength(1)
  })

  it("wi_ux2_20 the screens and the copy they read say Certified, Defined or Inferred, never an old word", () => {
    const files = [...SCREEN_DIRS.flatMap(sources), ...LIBS]
    expect(files.length).toBeGreaterThan(30)
    expect(files.flatMap((f) => oldWords(f, readFileSync(join(root, f), "utf8"), true))).toEqual([])
  })

  it("wi_ux2_20 the guide's terms table says no old level word", () => {
    expect(oldWords(GUIDE_TERMS, readFileSync(join(root, GUIDE_TERMS), "utf8"), false)).toEqual([])
  })
})

// A level is defined once. Every screen's word and explanation for a level is the
// glossary's, and the Plan and the review's labels are the Benchmark's, all from that one home.
describe("wi_ux2_22 one definition per level, the glossary's", () => {
  it("reads stored aliases without adding levels or assuming how an Inferred question was generated", () => {
    expect(LEVELS).toEqual(["certified", "defined", "inferred"])
    expect(["governed", "trusted", "corroborated", "routing", "draft"].map(knownKeyWordOf))
      .toEqual(["certified", "certified", "inferred", "handoff", "not_scored"])
    for (const code of ["", "new_level", "constructor", "__proto__"]) expect(knownKeyWordOf(code)).toBeNull()
    expect(KEY_DISPLAY.inferred.vouches).toBe("The calculation or source needs confirmation. Shown apart from the headline")
    for (const { word, vouches } of Object.values(KEY_DISPLAY)) {
      expect(`${word} ${vouches}`).not.toMatch(/\bkeys?\b|vouches|two AI models/i)
    }
  })

  it("wi_ux2_22 each on-screen word and explanation are its glossary entry's", async () => {
    const { GLOSSARY } = await import("@/lib/genie-one-eval-glossary")
    const keyOf = { certified: "certified", defined: "defined", inferred: "inferred", handoff: "handoff_check", not_scored: "not_scored" } as const
    for (const [word, key] of Object.entries(keyOf)) {
      const entry = GLOSSARY.find((e) => e.key === key)!
      const shown = KEY_DISPLAY[word as keyof typeof KEY_DISPLAY]
      expect([shown.word, shown.vouches], word).toEqual([entry.term, entry.explanation])
    }
  })
})
