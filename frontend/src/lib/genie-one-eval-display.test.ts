/**
 * The display guard's table ("A display guard"): each shape a person must never read on screen,
 * with its positives and its negatives. The shapes are the ones the rule names; the fixture IDs are synthetic.
 *
 * Decisions, written here so the table and the rule can't drift apart:
 * - an ID is a full UUID, a UUID prefix (8 hex, dash, 4 hex), or a bare run of 16 or more hex characters. The synthetic
 *   style `c-feedfacecafe00a1` is an ID: its 16 hex characters match the bare-run shape, the `c-` a short prefix.
 * - 8 hex with no dash (`deadbeef`) is a word, not an ID: real words of that shape exist, so the rule needs a shape it can name.
 * - a long number is 10 or more digits in a run; 9 digits, dates and percentages are numbers a person reads.
 * - a three-part path is `a.b.c` with letters, bare or back-quoted. Two parts (`Node.js`) and e-mail addresses are not.
 */
import { readFileSync } from "node:fs"
import { dirname, join } from "node:path"
import { fileURLToPath } from "node:url"
import { describe, expect, it } from "vitest"
import { CONTRADICTORY_PAIRS, DISPLAY_RULES, assetChipText, assetDisplayName, displayProblems, displayRuleNames, readableLabel } from "./genie-one-eval-display"

export const FIXTURE = join(dirname(fileURLToPath(import.meta.url)), "genie-one-eval-display.fixture.json")
const PAIR_TEXTS = [...CONTRADICTORY_PAIRS.map(([a, b]) => `${a}\n${b}`), "Setup needed"]

/** The fixture the walk's Python port reads: the rules' names and patterns, the pairs, and each case's rule names. */
export function fixtureOf() {
  const texts = [...POSITIVES.map(([t]) => t), ...NEGATIVES, ...PAIR_TEXTS]
  return {
    rules: DISPLAY_RULES.map(([name, pattern]) => ({ name, pattern: pattern.source, flags: pattern.flags })),
    pairs: CONTRADICTORY_PAIRS,
    cases: texts.map((text) => ({ text, rules: displayRuleNames(text) })),
  }
}

const POSITIVES: readonly [string, string][] = [
  ["Run 00000000-0000-4000-8000-000000000009", "a UUID"],
  ["Space feedface-cafe on the card", "a UUID prefix"],
  ["c-feedfacecafe00a1", "a hex ID"],
  ["Genie space 0123456789abcdef0123456789abcdef", "a Genie space ID"],
  ["Rows 1234567890", "a long number"],
  ["https://workspace.example/?o=1234567890123456", "a long number"],
  ["Total 12345678901.5", "a long number"],
  ["Version v.0123456789abcdef01", "a hex ID"],
  ["Coverage of main.finance.mv_revenue", "a three-part path"],
  ["Table `main`.`demo`.`orders` has 3 rows", "a three-part path"],
  ["<b>bold</b> answer", "markup"],
  ["<!-- Genie thinking --> answer", "markup"],
  ["SELECT id, total FROM main.demo.orders", "raw SQL"],
  ["select * from orders", "raw SQL"],
  ["Cited: Query Result", "a Genie step type"],
  ["Knowledge snippet, 2 steps", "a Genie step type"],
  ["knowledge Snippet", "a Genie step type"],
]

const NEGATIVES: readonly string[] = [
  "Run 2026-11-19",
  "Rows 123456789",
  "Margin 0.7575757575757576",
  "Revenue 1234.5678901234",
  "Ratio 3.14159265358979323846264338327950288",
  "Share of 70% answers",
  "Canvas 1440 × 900",
  "deadbeef and facade and decade",
  "c-feedface",
  "Select the scope from the list",
  "Query results are summarised below",
  "Ask dana.okafor@corp.example for access",
  "Node.js and v1.2.3",
  "Settings → Overview",
  "A domain of two parts: main.demo",
  "Answer keys: Certified, Defined, Inferred",
  "",
]

describe("the display rule names what a person must never read (M21)", () => {
  it.each(POSITIVES)("displays no %s: %j", (text, rule) => {
    expect(displayRuleNames(text)).toContain(rule)
    expect(displayProblems(text).length).toBeGreaterThan(0)
  })

  it.each(NEGATIVES)("reads %j as words, with no problem", (text) => {
    expect(displayRuleNames(text)).toEqual([])
    expect(displayProblems(text)).toEqual([])
  })

  it("reports every match on a line, not only the first, so one allowed match hides nothing after it", () => {
    const problems = displayProblems("Run 1234567890 and 2345678901 on main.demo.one, main.demo.two")
    expect(problems).toEqual(expect.arrayContaining(["a long number: 1234567890", "a long number: 2345678901", "a three-part path: main.demo.one", "a three-part path: main.demo.two"]))
  })

  it("names the matched shape, so a finding can be read (its digit groups also read as a long number)", () => {
    const problems = displayProblems("Fine line\nRun 00000000-0000-4000-8000-000000000009")
    expect(problems).toContain("a UUID: 00000000-0000-4000-8000-000000000009")
    expect(problems).not.toContain("a UUID prefix: 00000000-0000")
  })
})

describe("the fixture pins the rule for the walk's Python port (single source: this table)", () => {
  it("is the table's own rules, pairs and case results, no more and no less", () => {
    expect(JSON.parse(readFileSync(FIXTURE, "utf8"))).toEqual(fixtureOf())
  })
})

describe("readableLabel: a panel label is shown only as words (parity P1 1)", () => {
  it("returns the label as it is when it is words", () => {
    expect(readableLabel("Ran the metric view")).toBe("Ran the metric view")
  })

  it("returns null for markup, an HTML comment, or raw SQL", () => {
    expect(readableLabel("<!-- thinking -->")).toBeNull()
    expect(readableLabel("<span>Understood</span>")).toBeNull()
    expect(readableLabel("SELECT a FROM t")).toBeNull()
    expect(readableLabel("select a from t")).toBeNull()
  })
})

describe("contradictory copy pairs (parity P1s 5 and 7)", () => {
  it("lists the known pairs, small and explicit", () => {
    expect(CONTRADICTORY_PAIRS).toEqual([
      ["Setup needed", "Everything a run needs is in place"],
      ["Domains come later", "Finance"],
    ])
  })

  it("names a pair only when both of its texts are on the same screen", () => {
    expect(displayRuleNames("Setup needed\nEverything a run needs is in place")).toContain("contradictory copy")
    expect(displayRuleNames("Setup needed")).not.toContain("contradictory copy")
    expect(displayRuleNames("Setup needed and Everything a run needs is in place on one line")).toContain("contradictory copy")
  })
})

describe("m21 assetDisplayName: an asset in words, one rule for every screen", () => {
  it.each([
    ["main.finance.orders", "table", "orders"],
    ["main.finance.v_orders", "view", "v_orders"],
    ["main.finance.mv_revenue", "metric_view", "mv_revenue"],
    ["0123456789abcdef0123456789abcdef", "genie_agent", "a Genie Agent"],
    ["01ef0123456789ab", "dashboard", "a dashboard"],
    ["00000000-0000-4000-8000-000000000101", "page", "a Page"],
    ["main", "catalog", "main"],
    ["main.finance", "schema", "finance"],
    ["whatever", "unknown_kind", "an asset"],
    ["whatever", undefined, "an asset"],
  ] as const)("m21 assetDisplayName(%s, %s) is %s", (ref, kind, expected) => {
    expect(assetDisplayName(ref, kind)).toBe(expected)
    expect(displayProblems(assetDisplayName(ref, kind))).toEqual([])
  })

  it("m21 a known title wins over the kind's words, unless it is itself an ID", () => {
    expect(assetDisplayName("0123456789abcdef0123456789abcdef", "genie_agent", "Finance agent")).toBe("Finance agent")
    expect(assetDisplayName("0123456789abcdef0123456789abcdef", "genie_agent", "0123456789abcdef0123456789abcdef")).toBe("a Genie Agent")
  })
})

describe("assetChipText: an asset's chip, named or by its kind alone (walk item 3)", () => {
  const AGENT = "0123456789abcdef0123456789abcdef"
  it("a Genie Agent with no name reads as its kind alone, never 'Genie Agent a Genie Agent' or its ID", () => {
    expect(assetChipText(AGENT, "genie_agent", "Genie Agent", { withKind: true })).toBe("Genie Agent")
    expect(assetChipText(AGENT, "genie_agent", "Genie Agent")).toBe("Genie Agent")
  })
  it("a named asset reads its kind then its name, or its name alone when the kind is not wanted", () => {
    expect(assetChipText("main.finance.orders", "table", "Table", { withKind: true })).toBe("Table orders")
    expect(assetChipText("main.finance.orders", "table", "Table")).toBe("orders")
  })
  it("a dashboard with no name reads as its kind alone, and an unknown kind reads as its kind's code", () => {
    expect(assetChipText("01ef0123456789ab", "dashboard", "Dashboard", { withKind: true })).toBe("Dashboard")
    expect(assetChipText("whatever", "unknown_kind", "unknown_kind")).toBe("unknown_kind")
  })
})
