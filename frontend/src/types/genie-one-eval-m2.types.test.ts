import { readFileSync } from "node:fs"
import { dirname, join } from "node:path"
import { fileURLToPath } from "node:url"
import ts from "typescript"
import { describe, expect, it } from "vitest"
import { loadContract } from "../../test-support/g1e-contract"
import { mismatches, parse, parseFollowing, type Schema } from "../../test-support/g1e-parity"

const here = dirname(fileURLToPath(import.meta.url))
const tsSource = readFileSync(join(here, "index.ts"), "utf8")
// api 1.77: index.ts re-exports the ported OntologyGraph types; they are checked where they are written.
const followed = parseFollowing(tsSource, (relative) => readFileSync(join(here, relative), "utf8"))

// Null where files are stripped (upstream); throws where they are present but broken.
const contract = loadContract<{ info: { version: string }; components: { schemas: Record<string, Schema> } }>(
  "api/openapi.yaml",
)
const schemas = contract?.components.schemas ?? {}
const contractNames = new Set(Object.keys(schemas))

// The response schemas architect's notice lists as new in 1.2
//.
const M2_SCHEMAS = [
  "QuestionDetail", "ObservationView", "PathEvent", "MissingSource", "QueryItemView", "HandoffView",
  "ObservationError", "CheckScore", "Diagnosis", "SecondaryFinding", "Scorecard", "Measure", "MeasureValue",
  "LayerCount", "RunCost", "RunRecommendations", "OwnerGroup", "LeverGroup", "Recommendation", "Artifact",
  "RunReport", "RunComparison", "MeasureDelta", "QuestionDelta",
  // api 1.23: ObservationView.query_results' items.
  "QueryResultView",
  // api 1.24: QuestionDetail.reference.
  "ReferenceView", "ReferenceResultView",
]

describe("wi_m2_28 the parity reader (AC-09, review P1-2)", () => {
  // The sample's only contract schemas: T, and Inner, which b and d reference.
  const named = new Set(["T", "Inner"])
  const schema: Schema = {
    required: ["a", "b", "d", "e", "f"],
    properties: {
      a: { type: "string", enum: ["x", "y"] },
      b: { oneOf: [{ $ref: "#/components/schemas/Inner" }, { type: "null" }] },
      c: { type: ["integer", "null"] },
      d: { type: "array", items: { $ref: "#/components/schemas/Inner" } },
      e: { type: "object", additionalProperties: { type: "integer" } },
      f: { type: ["object", "null"] },
    },
  }
  const good = [
    'export type Ab = "x" |',
    '  "y"',
    "",
    "export interface Inner {",
    "  z: string",
    "}",
    "",
    "export interface T {",
    "  a: Ab",
    "  /** Doc. */",
    "  b: Inner | null",
    "  c?: number | null",
    "  d: Inner[]",
    "  e: Record<string, number>",
    "  f: Record<string, unknown> | null",
    "}",
  ].join("\n")

  it("wi_m2_28 accepts a mirror and follows multi-line type aliases", () => {
    expect(mismatches(good, "T", schema, named)).toEqual([])
  })

  it("retains the schema as well as the field name in a property reference", () => {
    const pointer = { required: ["handles"], properties: {
      handles: { type: "array", items: { $ref: "#/components/schemas/Inner/properties/z" } },
    } }
    const mirror = 'export interface T { handles: Inner["z"][] }'
    expect(mismatches(mirror, "T", pointer, named)).toEqual([])
    for (const other of ['Other["z"]', 'Inner["other"]', "z", "string"]) {
      expect(mismatches(mirror.replace('Inner["z"]', other), "T", pointer, named)).toHaveLength(1)
    }
  })

  it.each([
    ["a dropped field", good.replace("  c?: number | null\n", ""), /fields \[a, b, d, e, f\], contract \[a, b, c, d, e, f\]/],
    ["an optional made required", good.replace("c?:", "c:"), /T\.c: required here, optional in the contract/],
    ["a required made optional", good.replace("a:", "a?:"), /T\.a: optional here, required in the contract/],
    ["a dropped | null", good.replace("b: Inner | null", "b: Inner"), /T\.b: .* is Inner, contract Inner \| null/],
    ["an enum value lost", good.replace(' |\n  "y"', ""), /T\.a: values x, contract enum x \| y/],
    ["the wrong referenced type", good.replace("b: Inner | null", "b: Other | null"), /T\.b: .* is Other \| null, contract Inner \| null/],
    ["an array made a single value", good.replace("d: Inner[]", "d: Inner"), /T\.d: .* is Inner, contract Inner\[\]/],
    ["a nested array", good.replace("d: Inner[]", "d: Inner[][]"), /T\.d: .* is Inner\[\]\[\], contract Inner\[\]/],
    ["number made string", good.replace("c?: number | null", "c?: string | null"), /T\.c: .* is null \| string, contract null \| number/],
    ["a map's value type", good.replace("Record<string, number>", "Record<string, string>"), /T\.e: .* is Record<string, string>, contract Record<string, number>/],
    ["a map made a list", good.replace("e: Record<string, number>", "e: number[]"), /T\.e: .* is number\[\], contract Record<string, number>/],
    ["no interface", good.replace("interface T", "interface U"), /no `export interface T`/],
  ])("wi_m2_28 rejects %s", (_label, source, expected) => {
    expect(mismatches(source, "T", schema, named).join("\n")).toMatch(expected)
  })
})

describe("wi_m3b_05 the parity reader follows a type re-export (api 1.77)", () => {
  const named = new Set(["G", "Inner"])
  const schema: Schema = {
    required: ["a", "s"],
    properties: { a: { type: "string" }, s: { type: "string", enum: ["x", "y"] }, n: { $ref: "#/components/schemas/Inner" } },
  }
  const index = 'export type { G, Inner } from "./ported"\n'
  const ported = [
    'export type S = "x" | "y"',
    "export interface Inner {",
    "  z: string",
    "}",
    "export interface G {",
    "  a: string",
    "  s: S",
    "  n?: Inner",
    "}",
  ].join("\n")
  const follow = (source: string) => parseFollowing(index, (relative) => {
    expect(relative).toBe("./ported.ts")
    return source
  })

  it("wi_m3b_05 reads a re-exported interface from its file, with that file's aliases", () => {
    expect(mismatches(follow(ported), "G", schema, named)).toEqual([])
  })

  it.each([
    ["a renamed field", ported.replace("  a: string", "  b: string"), /fields \[b, s, n\], contract \[a, s, n\]/],
    ["a dropped field", ported.replace("  n?: Inner\n", ""), /fields \[a, s\], contract \[a, s, n\]/],
    ["an enum value lost", ported.replace(' | "y"', ""), /G\.s: values x, contract enum x \| y/],
  ])("wi_m3b_05 rejects %s in the re-exported file", (_label, source, expected) => {
    expect(mismatches(follow(source), "G", schema, named).join("\n")).toMatch(expected)
  })

  it("wi_m3b_05 throws when the re-exported file doesn't declare the name", () => {
    expect(() => follow(ported.replace("interface G", "interface H"))).toThrow(/declares no G/)
  })

  it("wi_m3b_05 without the re-export, the interface is missing", () => {
    expect(mismatches(parseFollowing("", () => ported), "G", schema, named).join("\n")).toMatch(/no `export interface G`/)
  })
})

describe.skipIf(contract == null)("wi_m2_28 types/index.ts mirrors api/openapi.yaml 1.x (AC-WI-M2-28.5, AC-01, AC-02)", () => {
  it("wi_m2_28 reads contract major 1, at least 1.2", () => {
    const [major, minor] = contract!.info.version.split(".").map(Number)
    expect(major).toBe(1)
    expect(minor).toBeGreaterThanOrEqual(2)
  })

  it("wi_m2_28 the contract has every M2 response schema the notice lists", () => {
    expect(M2_SCHEMAS.filter((name) => !(name in schemas))).toEqual([])
  })

  for (const [name, schema] of Object.entries(schemas)) {
    it(`wi_m2_28 ${name} matches the contract field for field`, () => {
      expect(mismatches(followed, name, schema, contractNames)).toEqual([])
    })
  }

  it("wi_m2_28 the M2 fields of RunSummary and QuestionSetInfo are optional", () => {
    const optional = (name: string) =>
      parse(tsSource).interfaces.get(name)!.members.filter(ts.isPropertySignature)
        .filter((f) => f.questionToken != null).map((f) => f.name.getText())
    expect(optional("RunSummary")).toEqual([
      "set_kind", "answer_accuracy", "mlflow", "scope_id", "scope_version", "benchmark_version",
      // api 1.21
      "headline", "baseline", "vs_baseline", "eval_principal", "eval_principal_name",  // api 1.75: eval_principal_name
      "user_timezone", "personas",  // api 1.85 (lane P5): the run's pinned zone and the personas that asked
      "fixes_waiting", "retest_of",
      "retest_before_run_id",  // api 1.147 (lane Q27h, walk 3 L3-51)
      "retest_before_started_at",  // api 1.148 (lane Q27h, walk 3 L3-55)
      "benchmark_id", "dataset_ref",  // api 1.104 (lane Q5)
      "follow_ups_held",  // api 1.125 (lane Q21)
      "questions_left_out",  // api 1.143 (lane H1)
      "error",  // api 1.185 (lane TIDY): the stop reason on the Benchmarks card
    ])
    expect(optional("QuestionSetInfo")).toEqual(["source"])
  })
})
