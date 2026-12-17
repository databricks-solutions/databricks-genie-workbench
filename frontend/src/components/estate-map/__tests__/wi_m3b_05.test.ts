/**
 * The run map the engine's builder writes (genie_one_eval/map/graph.py) validates
 * against the ported renderer's graph contract field for field.
 *
 * The fixture is the builder's own output: packages/genie-one-eval's test_wi_m3b_05_the_frontend_fixture_is_the_builders_output
 * fails when it drifts from the builder. Here every object in it is checked against the interfaces as written, read
 * with the TypeScript parser: RunMap and MapQuestion in types/index.ts, OntologyGraph and its parts in the port's
 * types.ts. A field the interface doesn't declare, a required field missing, or a value of another type fails; and
 * the renderer's model builds from it, with the ungrouped asset in the tray.
 *
 * Synthetic data only.
 */
import { readFileSync } from "node:fs"
import { resolve } from "node:path"
import ts from "typescript"
import { describe, expect, it } from "vitest"
import { buildEstateModel } from "../estateGraphModel"
import type { OntologyGraph } from "../types"

const here = __dirname
const fixture = JSON.parse(readFileSync(resolve(here, "fixtures/runMap.wi_m3b_05.json"), "utf8")) as Record<string, unknown>

type Declarations = { interfaces: Map<string, ts.InterfaceDeclaration>; aliases: Map<string, ts.TypeAliasDeclaration> }

function declarations(...paths: string[]): Declarations {
  const out: Declarations = { interfaces: new Map(), aliases: new Map() }
  for (const path of paths) {
    const file = ts.createSourceFile(path, readFileSync(path, "utf8"), ts.ScriptTarget.Latest, true)
    for (const statement of file.statements) {
      if (ts.isInterfaceDeclaration(statement)) out.interfaces.set(statement.name.text, statement)
      if (ts.isTypeAliasDeclaration(statement)) out.aliases.set(statement.name.text, statement)
    }
  }
  return out
}

const DECLARED = declarations(resolve(here, "../types.ts"), resolve(here, "../../../types/index.ts"))

const isObject = (v: unknown): v is Record<string, unknown> => typeof v === "object" && v !== null && !Array.isArray(v)

/** Every way ``value`` at ``where`` differs from TypeScript type ``node``. */
function check(d: Declarations, value: unknown, node: ts.TypeNode, where: string): string[] {
  if (ts.isParenthesizedTypeNode(node)) return check(d, value, node.type, where)
  if (ts.isUnionTypeNode(node)) {
    const tries = node.types.map((t) => check(d, value, t, where))
    return tries.some((p) => p.length === 0) ? [] : [`${where}: ${JSON.stringify(value)} is not ${node.getText()}`]
  }
  if (ts.isLiteralTypeNode(node)) {
    if (node.literal.kind === ts.SyntaxKind.NullKeyword) return value === null ? [] : [`${where}: not null`]
    if (ts.isStringLiteral(node.literal)) return value === node.literal.text ? [] : [`${where}: not "${node.literal.text}"`]
    return [`${where}: unsupported literal ${node.getText()}`]
  }
  const primitive: Partial<Record<ts.SyntaxKind, string>> = {
    [ts.SyntaxKind.StringKeyword]: "string",
    [ts.SyntaxKind.NumberKeyword]: "number",
    [ts.SyntaxKind.BooleanKeyword]: "boolean",
  }
  const want = primitive[node.kind]
  if (want) return typeof value === want ? [] : [`${where}: ${JSON.stringify(value)} is not ${want}`]
  if (node.kind === ts.SyntaxKind.NullKeyword) return value === null ? [] : [`${where}: not null`]
  if (ts.isArrayTypeNode(node)) {
    if (!Array.isArray(value)) return [`${where}: not an array`]
    return value.flatMap((v, i) => check(d, v, node.elementType, `${where}[${i}]`))
  }
  if (ts.isTypeReferenceNode(node)) {
    const name = node.typeName.getText()
    const args = node.typeArguments ?? []
    if (name === "Record" && args.length === 2) {
      if (!isObject(value)) return [`${where}: not an object`]
      return Object.entries(value).flatMap(([k, v]) => check(d, v, args[1], `${where}.${k}`))
    }
    const alias = d.aliases.get(name)
    if (alias) return check(d, value, alias.type, where)
    const iface = d.interfaces.get(name)
    if (iface) return checkInterface(d, value, iface, where)
  }
  return [`${where}: the check can't read type ${node.getText()}`]
}

function checkInterface(d: Declarations, value: unknown, iface: ts.InterfaceDeclaration, where: string): string[] {
  if (!isObject(value)) return [`${where}: not an object (${iface.name.text})`]
  const fields = new Map(iface.members.filter(ts.isPropertySignature).map((f) => [f.name.getText(), f]))
  const problems = Object.keys(value).filter((k) => !fields.has(k)).map((k) => `${where}.${k}: not a field of ${iface.name.text}`)
  for (const [name, field] of fields) {
    if (!(name in value)) {
      if (!field.questionToken) problems.push(`${where}.${name}: required by ${iface.name.text}, missing`)
      continue
    }
    if (field.type) problems.push(...check(d, value[name], field.type, `${where}.${name}`))
  }
  return problems
}

function validate(d: Declarations, value: unknown, name: string): string[] {
  const iface = d.interfaces.get(name)
  if (!iface) return [`no interface ${name}`]
  return checkInterface(d, value, iface, name)
}

describe("wi_m3b_05 the builder's run map validates against the ported contract (AC-WI-M3b-05.4)", () => {
  it("wi_m3b_05 RunMap, MapQuestion and every OntologyGraph part match the interfaces field for field", () => {
    expect(validate(DECLARED, fixture, "RunMap")).toEqual([])
  })

  it("wi_m3b_05 the fixture has grouped, sub-domain and ungrouped assets, so each node shape is read", () => {
    const graph = fixture.graph as OntologyGraph
    expect(graph.domains.nodes.map((n) => n.kind).sort()).toEqual(["domain", "domain", "sub_domain"])
    expect(graph.assets.nodes.some((n) => n.domain_id == null)).toBe(true)
    expect(graph.assets.nodes.some((n) => n.domain_id != null)).toBe(true)
  })

  it("wi_m3b_05 the renderer's model builds from it: the ungrouped asset in the tray, the rest under their domains", () => {
    const model = buildEstateModel(fixture.graph as OntologyGraph)
    expect(model.trayItems.map((t) => t.id)).toEqual(["genie_agent:abcdefabcdefabcdefabcdefabcdef01"])
    const refunds = model.nodes.find((n) => n.id === "table:cat_syn.sch_sales.tbl_refunds")
    expect(refunds?.parentId).toBe("domain:syn_returns")
  })

  const node = () => structuredClone(fixture) as { graph: { assets: { nodes: Record<string, unknown>[] }; state: unknown } }
  it.each([
    ["a field the port doesn't declare", (m: ReturnType<typeof node>) => { m.graph.assets.nodes[0].colour = "red" }, /colour: not a field of OntologyGraphNode/],
    ["a required field missing", (m: ReturnType<typeof node>) => { delete m.graph.assets.nodes[0].size }, /size: required by OntologyGraphNode, missing/],
    ["a number as text", (m: ReturnType<typeof node>) => { m.graph.assets.nodes[0].x = "0" }, /\.x: "0" is not number/],
    ["a state outside GraphState", (m: ReturnType<typeof node>) => { m.graph.state = "warm" }, /graph\.state: "warm" is not "fresh" \| "stale" \| "cold"/],
    ["a null where the field isn't nullable", (m: ReturnType<typeof node>) => { m.graph.assets.nodes[0].label = null }, /\.label: null is not string/],
  ])("wi_m3b_05 rejects %s", (_label, mutate, expected) => {
    const map = node()
    mutate(map)
    expect(validate(DECLARED, map, "RunMap").join("\n")).toMatch(expected)
  })
})
