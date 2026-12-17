/**
 * The parity reader for the Genie One Eval types mirror (learned-contract-parity):
 * compares an interface in a TypeScript source with an api/openapi.yaml schema
 * field for field, with the TypeScript parser. Outside src/, so the app build
 * doesn't type-check it.
 *
 * A shape is a canonical string per alternative: "string", "number", "boolean",
 * "null", "object", "unknown", a schema name, "<shape>[]", "Record<string, <shape>>",
 * or, for an inline object schema (api 1.15), its fields in braces. An interface
 * whose name isn't a contract schema is a helper for an inline object and is
 * compared by its fields, so a nested field can't drift unseen. Enum literals
 * reduce to their primitive; their values are checked separately, on a field, an
 * array's items or a map's values.
 */
import ts from "typescript"

export type Schema = {
  type?: string | string[]
  enum?: unknown[]
  $ref?: string
  oneOf?: Schema[]
  items?: Schema
  additionalProperties?: Schema | boolean
  required?: string[]
  properties?: Record<string, Schema>
}

export interface Module {
  interfaces: Map<string, ts.InterfaceDeclaration>
  aliases: Map<string, ts.TypeAliasDeclaration>
}

const modules = new Map<string, Module>()

/** The top-level interfaces and type aliases of a TypeScript source, parsed once. */
export function parse(source: string): Module {
  let mod = modules.get(source)
  if (mod) return mod
  const file = ts.createSourceFile("index.ts", source, ts.ScriptTarget.Latest, true)
  mod = { interfaces: new Map(), aliases: new Map() }
  for (const statement of file.statements) {
    if (ts.isInterfaceDeclaration(statement)) mod.interfaces.set(statement.name.text, statement)
    if (ts.isTypeAliasDeclaration(statement)) mod.aliases.set(statement.name.text, statement)
  }
  modules.set(source, mod)
  return mod
}

/**
 * `source`'s module with each `export type { … } from "<relative path>"` followed (api 1.77: types/index.ts
 * re-exports the ported renderer's OntologyGraph types from components/estate-map/types.ts, one source).
 * Each named interface or alias of that file joins the module under its exported name, with that file's
 * own aliases (so a field typed `GraphState` still reads as its literals); a name the file doesn't
 * declare throws. `read` returns the source at a path relative to `source`'s file, the specifier as
 * written plus ".ts". A bare (package) specifier is left alone.
 */
export function parseFollowing(source: string, read: (relative: string) => string): Module {
  const base = parse(source)
  const mod: Module = { interfaces: new Map(base.interfaces), aliases: new Map(base.aliases) }
  const file = ts.createSourceFile("index.ts", source, ts.ScriptTarget.Latest, true)
  for (const statement of file.statements) {
    if (!ts.isExportDeclaration(statement) || !statement.moduleSpecifier) continue
    if (!ts.isStringLiteral(statement.moduleSpecifier) || !statement.moduleSpecifier.text.startsWith(".")) continue
    if (!statement.exportClause || !ts.isNamedExports(statement.exportClause)) continue
    const spec = statement.moduleSpecifier.text
    const target = parse(read(`${spec}.ts`))
    for (const element of statement.exportClause.elements) {
      const declared = (element.propertyName ?? element.name).text
      const iface = target.interfaces.get(declared)
      const alias = target.aliases.get(declared)
      if (!iface && !alias) throw new Error(`${spec} declares no ${declared}, which types/index.ts re-exports`)
      if (iface) mod.interfaces.set(element.name.text, iface)
      if (alias) mod.aliases.set(element.name.text, alias)
    }
    for (const [name, alias] of target.aliases) if (!mod.aliases.has(name)) mod.aliases.set(name, alias)
  }
  return mod
}

function single(shapes: Set<string>): string {
  const sorted = [...shapes].sort()
  return sorted.length === 1 ? sorted[0] : `(${sorted.join(" | ")})`
}

const sorted = (values: Iterable<string>) => [...values].sort().join(" | ")

/** A schema's string enum values: its own, its items' or its map values'. */
function enumValues(schema: Schema): string[] {
  const own = schema.enum ?? schema.items?.enum
    ?? (typeof schema.additionalProperties === "object" ? schema.additionalProperties.enum : undefined)
  return (own ?? []).filter((v): v is string => typeof v === "string")
}

const enumTag = (values: Iterable<string>) => {
  const list = sorted(values)
  return list ? ` <${list}>` : ""
}

/** `{a: string; b?: number <x | y>}`: an inline object's fields in order, each with its enum. */
function schemaFields(schema: Schema): string {
  const required = new Set(schema.required ?? [])
  const fields = Object.entries(schema.properties ?? {}).map(([name, prop]) =>
    `${name}${required.has(name) ? "" : "?"}: ${single(schemaShapes(prop))}${enumTag(enumValues(prop))}`)
  return `{${fields.join("; ")}}`
}

export function schemaShapes(schema: Schema): Set<string> {
  if (schema.$ref) {
    const property = /^#\/components\/schemas\/(\w+)\/properties\/(\w+)$/.exec(schema.$ref)
    if (property) return new Set([`${property[1]}["${property[2]}"]`])
    return new Set([schema.$ref.split("/").pop()!])
  }
  if (schema.oneOf) return new Set(schema.oneOf.flatMap((branch) => [...schemaShapes(branch)]))
  const types = schema.type == null ? [] : Array.isArray(schema.type) ? schema.type : [schema.type]
  if (types.length === 0) return new Set(["unknown"])
  return new Set(
    types.map((type) => {
      if (type === "integer" || type === "number") return "number"
      if (type === "array") return `${single(schemaShapes(schema.items ?? {}))}[]`
      if (type === "object") {
        const values = schema.additionalProperties
        if (values && typeof values === "object") return `Record<string, ${single(schemaShapes(values))}>`
        return schema.properties && Object.keys(schema.properties).length > 0 ? schemaFields(schema) : "object"
      }
      return type
    }),
  )
}

/** The fields of a TS interface or type literal, as `schemaFields` writes a schema's. */
function tsFields(mod: Module, named: ReadonlySet<string>, members: ts.NodeArray<ts.TypeElement>, seen: Set<string>): string {
  const fields = members.filter(ts.isPropertySignature).map((field) => {
    const type = field.type
    const shape = type ? single(tsShapes(mod, type, named, seen)) : "unknown"
    const literals = type ? tsLiterals(mod, type) : new Set<string>()
    return `${field.name.getText()}${field.questionToken ? "?" : ""}: ${shape}${enumTag(literals)}`
  })
  return `{${fields.join("; ")}}`
}

/**
 * `named` holds the contract's schema names: a reference to one stays a name, as
 * a `$ref` does. Any other interface is expanded to its fields.
 */
export function tsShapes(mod: Module, node: ts.TypeNode, named: ReadonlySet<string> = new Set(), seen: Set<string> = new Set()): Set<string> {
  const shapes = (child: ts.TypeNode) => tsShapes(mod, child, named, seen)
  if (ts.isUnionTypeNode(node)) return new Set(node.types.flatMap((member) => [...shapes(member)]))
  if (ts.isParenthesizedTypeNode(node)) return shapes(node.type)
  if (ts.isArrayTypeNode(node)) return new Set([`${single(shapes(node.elementType))}[]`])
  if (ts.isTypeLiteralNode(node)) return new Set([tsFields(mod, named, node.members, seen)])
  if (ts.isLiteralTypeNode(node)) {
    const literal = node.literal
    if (literal.kind === ts.SyntaxKind.NullKeyword) return new Set(["null"])
    if (ts.isStringLiteral(literal)) return new Set(["string"])
    if (ts.isNumericLiteral(literal)) return new Set(["number"])
    return new Set(["boolean"])
  }
  const keywords: Partial<Record<ts.SyntaxKind, string>> = {
    [ts.SyntaxKind.StringKeyword]: "string",
    [ts.SyntaxKind.NumberKeyword]: "number",
    [ts.SyntaxKind.BooleanKeyword]: "boolean",
    [ts.SyntaxKind.NullKeyword]: "null",
    [ts.SyntaxKind.UnknownKeyword]: "unknown",
  }
  const keyword = keywords[node.kind]
  if (keyword) return new Set([keyword])
  if (ts.isTypeReferenceNode(node)) {
    const name = node.typeName.getText()
    const args = node.typeArguments ?? []
    if (name === "Array" && args.length === 1) return new Set([`${single(shapes(args[0]))}[]`])
    if (name === "Record" && args.length === 2 && args[0].kind === ts.SyntaxKind.StringKeyword) {
      const value = single(shapes(args[1]))
      return new Set([value === "unknown" ? "object" : `Record<string, ${value}>`])
    }
    if (seen.has(name)) return new Set([name])
    const alias = mod.aliases.get(name)
    if (alias) return tsShapes(mod, alias.type, named, new Set([...seen, name]))
    const helper = mod.interfaces.get(name)
    if (helper && !named.has(name)) return new Set([tsFields(mod, named, helper.members, new Set([...seen, name]))])
    return new Set([name])
  }
  return new Set([node.getText()])
}

/** String literals a TS type allows, following aliases, array items and map values. */
export function tsLiterals(mod: Module, node: ts.TypeNode, seen: Set<string> = new Set()): Set<string> {
  const literals = (child: ts.TypeNode) => tsLiterals(mod, child, seen)
  if (ts.isUnionTypeNode(node)) return new Set(node.types.flatMap((member) => [...literals(member)]))
  if (ts.isParenthesizedTypeNode(node)) return literals(node.type)
  if (ts.isArrayTypeNode(node)) return literals(node.elementType)
  if (ts.isLiteralTypeNode(node) && ts.isStringLiteral(node.literal)) return new Set([node.literal.text])
  if (ts.isTypeReferenceNode(node)) {
    const name = node.typeName.getText()
    const args = node.typeArguments ?? []
    if (name === "Array" && args.length === 1) return literals(args[0])
    if (name === "Record" && args.length === 2) return literals(args[1])
    const alias = mod.aliases.get(name)
    if (alias && !seen.has(name)) return tsLiterals(mod, alias.type, new Set([...seen, name]))
  }
  return new Set()
}

/** An interface's property signatures: those of each interface it `extends` (in this module, in order), then its own. */
function ownAndInherited(mod: Module, decl: ts.InterfaceDeclaration, seen: Set<string> = new Set()): ts.PropertySignature[] {
  const inherited = (decl.heritageClauses ?? []).flatMap((clause) => clause.types.flatMap((t) => {
    const base = mod.interfaces.get(t.expression.getText())
    if (!base || seen.has(base.name.text)) return []
    return ownAndInherited(mod, base, new Set([...seen, decl.name.text]))
  }))
  return [...inherited, ...decl.members.filter(ts.isPropertySignature)]
}

/**
 * Every way `source`'s interface `name` differs from contract schema `name`.
 * `named` is the contract's schema names (see `tsShapes`). `source` may be a module already parsed
 * (`parseFollowing`).
 */
export function mismatches(source: string | Module, name: string, schema: Schema, named: ReadonlySet<string> = new Set()): string[] {
  const mod = typeof source === "string" ? parse(source) : source
  // api 1.159: a top-level string enum (MapLayer) mirrors as `export type Name = "a" | "b"`, in the contract's order.
  if (schema.type === "string" && Array.isArray(schema.enum)) {
    const alias = mod.aliases.get(name)
    if (!alias) return [`${name}: no \`export type ${name}\` in types/index.ts`]
    const literals = [...tsLiterals(mod, alias.type)]
    const values = schema.enum.map(String)
    return literals.join() === values.join() ? [] : [`${name}: values ${literals.join(", ")}, contract enum ${values.join(", ")} (in order)`]
  }
  const decl = mod.interfaces.get(name)
  if (!decl) return [`${name}: no \`export interface ${name}\` in types/index.ts`]
  const fields = ownAndInherited(mod, decl)
  const props = schema.properties ?? {}
  const required = new Set(schema.required ?? [])
  const problems: string[] = []
  const names = fields.map((f) => f.name.getText())
  if (names.join() !== Object.keys(props).join()) {
    problems.push(`${name}: fields [${names.join(", ")}], contract [${Object.keys(props).join(", ")}]`)
  }
  for (const field of fields) {
    const fieldName = field.name.getText()
    const prop = props[fieldName]
    if (!prop || !field.type) continue
    const where = `${name}.${fieldName}`
    const optional = field.questionToken != null
    if (optional === required.has(fieldName)) {
      problems.push(`${where}: ${optional ? "optional" : "required"} here, ${required.has(fieldName) ? "required" : "optional"} in the contract`)
    }
    const want = schemaShapes(prop)
    const got = tsShapes(mod, field.type, named)
    if (sorted(got) !== sorted(want)) {
      problems.push(`${where}: type \`${field.type.getText()}\` is ${sorted(got)}, contract ${sorted(want)}`)
    }
    const values = enumValues(prop)
    if (values.length > 0) {
      const literals = tsLiterals(mod, field.type)
      if (sorted(literals) !== sorted(values)) {
        problems.push(`${where}: values ${sorted(literals)}, contract enum ${sorted(values)}`)
      }
    }
  }
  return problems
}
