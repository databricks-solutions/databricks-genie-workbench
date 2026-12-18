import { readFileSync } from "node:fs"
import { dirname, join } from "node:path"
import { fileURLToPath } from "node:url"
import ts from "typescript"
import { describe, expect, it } from "vitest"
import { loadContract } from "../../test-support/g1e-contract"
import { mismatches, parse, type Schema } from "../../test-support/g1e-parity"

const here = dirname(fileURLToPath(import.meta.url))
const tsSource = readFileSync(join(here, "index.ts"), "utf8")

// Null where files are stripped (upstream); throws where they are present but broken.
const contract = loadContract<{ info: { version: string }; components: { schemas: Record<string, Schema> } }>(
  "api/openapi.yaml",
)
const schemas = contract?.components.schemas ?? {}
const contractNames = new Set(Object.keys(schemas))

// The schemas new in api 1.15 (CHANGELOG "api/openapi.yaml v1.15"; architect's notice
// requests/app-frontend/2026-11-05-architect-app-frontend-m3-contracts.md). Every
// schema in the contract is checked field for field by the wi_m2_28 loop; this list
// makes a 1.15 that lost one fail by name.
const M3_SCHEMAS = [
  "ScopeErrorResponse", "ScopeAssetRef", "ScopeAssetOption", "ScopeDomain", "ScopeCostCap", "ScopeDefinitionInput",
  "ScopeDefinition", "CreateScopeRequest", "SaveScopeRequest", "ScopeVersionRef", "ScopeSummary", "Scope",
  "ResolvedAsset", "Resolution", "Readiness", "ScopeResolveResponse", "PlanCell", "Plan", "SavePlanRequest",
  "PlanBriefRequest", "CostEstimate", "GenerateRequest", "GenerateStarted", "GenerateSummary", "GenerateRun",
  "BenchmarkVersionInfo", "RouteAssetRef", "GoldenRoute", "BenchmarkKey", "QualificationCheck", "Qualification",
  "Provenance", "BenchmarkTurn", "BenchmarkItem", "PatternDecisionRequest", "PatternDecision", "PatternCard",
  "PatternList", "LevelAccuracy", "WilsonInterval", "HeadlineAccuracy", "JudgeTrust", "LevelScorecard", "PersonaSetupStep",
  "PersonaSetupStatus", "Persona", "PersonaRegistry", "PersonaUpsertRequest", "PersonaSuggestion",
  "PersonaSuggestions", "MatrixCell", "MatrixRow", "PersonaMatrix", "MemoryResult", "MemoryReport",
]

describe("wi_m3_20 the parity reader on inline objects (AC-01, AC-03)", () => {
  // As api 1.15's PlanCell: an inline array of objects with an enum, an inline
  // nullable object, a map of inline objects and an array of enum values.
  const named = new Set(["T"])
  const schema: Schema = {
    required: ["filters", "weight", "personas", "strengths"],
    properties: {
      filters: {
        type: "array",
        items: {
          type: "object",
          required: ["dimension", "op"],
          properties: { dimension: { type: "string" }, op: { type: "string", enum: ["eq", "in"] }, note: { type: ["string", "null"] } },
        },
      },
      weight: { type: ["object", "null"], required: ["use"], properties: { use: { type: "number" } } },
      personas: {
        type: "object",
        additionalProperties: { type: "object", required: ["expect"], properties: { expect: { type: "string", enum: ["answer", "refusal"] } } },
      },
      strengths: { type: "array", items: { type: "string", enum: ["governed", "trusted"] } },
    },
  }
  const good = [
    'export type Op = "eq" | "in"',
    'export type Strength = "governed" | "trusted"',
    "",
    "export interface Filter {",
    "  dimension: string",
    "  op: Op",
    "  note?: string | null",
    "}",
    "",
    "export interface T {",
    "  filters: Filter[]",
    "  weight: { use: number } | null",
    '  personas: Record<string, { expect: "answer" | "refusal" }>',
    "  strengths: Strength[]",
    "}",
  ].join("\n")

  it("wi_m3_20 accepts a helper interface and an inline type literal for inline objects", () => {
    expect(mismatches(good, "T", schema, named)).toEqual([])
  })

  it.each([
    ["a nested field dropped", good.replace("  note?: string | null\n", ""), /T\.filters: .* is \{dimension: string; op: string <eq \| in>\}\[\]/],
    ["a nested optional made required", good.replace("note?:", "note:"), /T\.filters: .*note: \(null \| string\)/],
    ["a nested enum value lost", good.replace('"eq" | "in"', '"eq"'), /T\.filters: .*op: string <eq>/],
    ["a nested object typed as an untyped map", good.replace("weight: { use: number } | null", "weight: Record<string, unknown> | null"), /T\.weight: .* is null \| object, contract null \| \{use: number\}/],
    ["a nested object's | null dropped", good.replace("weight: { use: number } | null", "weight: { use: number }"), /T\.weight: .* is \{use: number\}, contract null \| \{use: number\}/],
    ["a map value's enum changed", good.replace('expect: "answer" | "refusal"', 'expect: "answer"'), /T\.personas: .*expect: string <answer>/],
    ["an array's enum value lost", good.replace('"governed" | "trusted"', '"governed"'), /T\.strengths: values governed, contract enum governed \| trusted/],
    ["a helper renamed to a contract name", good, /T\.filters: .* is Filter\[\]/],
  ])("wi_m3_20 rejects %s", (label, source, expected) => {
    const names = label.startsWith("a helper renamed") ? new Set([...named, "Filter"]) : named
    expect(mismatches(source, "T", schema, names).join("\n")).toMatch(expected)
  })
})

describe.skipIf(contract == null)("wi_m3_20 types/index.ts mirrors every api 1.15 model (AC-01, AC-02, AC-WI-M3-20.4)", () => {
  // 1.17: the types mirror PathEvent.kind tool_call and the planner's codes; 1.18: user_timezone_missing. So an
  // older contract is late.
  it("wi_m3_20 reads contract 1.x at least 1.18", () => {
    const [major, minor] = contract!.info.version.split(".").map(Number)
    expect(major).toBe(1)
    expect(minor).toBeGreaterThanOrEqual(18)
  })

  it("wi_m3_20 the contract has every 1.15 M3 schema, each with properties", () => {
    expect(M3_SCHEMAS.filter((name) => !(name in schemas))).toEqual([])
    expect(M3_SCHEMAS.filter((name) => name in schemas && Object.keys(schemas[name].properties ?? {}).length === 0)).toEqual([])
  })

  it.each(M3_SCHEMAS)("wi_m3_20 %s matches the contract field for field", (name) => {
    expect(mismatches(tsSource, name, schemas[name] ?? {}, contractNames)).toEqual([])
  })

  it("wi_m3_20 the 1.15 fields of RunSummary, RunDetail and ObservationView are optional and follow the earlier ones", () => {
    const optional = (name: string) =>
      parse(tsSource).interfaces.get(name)!.members.filter(ts.isPropertySignature)
        .filter((f) => f.questionToken != null).map((f) => f.name.getText())
    // api 1.21's fields come after them (genie-one-eval-m2.types.test.ts pins the full list).
    expect(optional("RunSummary").slice(3, 6)).toEqual(["scope_id", "scope_version", "benchmark_version"])
    // api 1.182: mlflow_issues, then api 1.220: publication.
    expect(optional("RunDetail").slice(-5)).toEqual(["scope_id", "scope_version", "benchmark_version", "mlflow_issues", "publication"])
    expect(optional("ObservationView")).toEqual(["persona", "run_as", "turn", "route", "query_results", "inventory"])  // 1.58: inventory
  })
})
