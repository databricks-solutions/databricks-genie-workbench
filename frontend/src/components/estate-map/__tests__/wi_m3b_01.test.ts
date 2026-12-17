/**
 * The ported graph contract, viewport culling, the unknown-kind fallback,
 * and the provenance headers.
 *
 * - AC-WI-M3b-01.1: each OntologyGraph field the port reads matches the ontology branch's
 *   `frontend/src/ontology/types.ts` at 49643e2a; a missing or renamed field fails.
 * - AC-WI-M3b-01.2: `cullToViewport` passes 600 laid nodes through unchanged (threshold 600,
 *   pad 1.0), culls at 601 with a viewport, and at 2,000 keeps exactly the nodes whose disc
 *   touches the padded viewport.
 * - AC-WI-M3b-01.4: a node kind the port doesn't know renders as the generic node.
 * - AC-WI-M3b-01.5: every ported file starts with a provenance header and a keep-in-sync note.
 *
 * Synthetic fixtures only.
 */
import { execFileSync } from "node:child_process"
import { readFileSync, readdirSync } from "node:fs"
import { resolve } from "node:path"
import { describe, expect, it } from "vitest"
import { buildEstateModel, typeForKind } from "../estateGraphModel"
import { graphTokens } from "../graphTokens"
import {
  CULL_PAD,
  CULL_THRESHOLD,
  DEFAULT_LAYOUT,
  cullToViewport,
  layoutTree,
  scaleRadius,
  type LaidNode,
  type ViewportRect,
} from "../ontologyTreeLayout"
import { UNCAPPED_LAYOUT, expandAll, graphNode, syntheticGraph } from "./fixtures/syntheticGraph"

const SOURCE_COMMIT = "49643e2a"
const SOURCE_TYPES = "frontend/src/ontology/types.ts"
const estateMapDir = resolve(__dirname, "..")
const repoRoot = resolve(__dirname, "../../../../..")

// ── AC-01.1: the contract ────────────────────────────────────────────────────

type Fields = Map<string, string>

/** `export interface X { a?: T }` blocks → field name → "?T" / "T" (comments skipped). */
function parseInterfaces(src: string): Map<string, Fields> {
  const out = new Map<string, Fields>()
  for (const m of src.matchAll(/export interface (\w+) \{([\s\S]*?)\n\}/g)) {
    const fields: Fields = new Map()
    for (const raw of m[2].split("\n")) {
      const line = raw.trim()
      if (!line || line.startsWith("//") || line.startsWith("*") || line.startsWith("/*")) continue
      const f = /^(\w+)(\??):\s*(.+)$/.exec(line)
      if (f) fields.set(f[1], `${f[2]}${f[3].trim()}`)
    }
    out.set(m[1], fields)
  }
  return out
}

function parseTypeAliases(src: string): Map<string, string> {
  const out = new Map<string, string>()
  for (const m of src.matchAll(/export type (\w+) =\s*([^\n]+)/g)) out.set(m[1], m[2].trim())
  return out
}

/** The fields the ported model and layout read, per interface. */
const FIELDS_THE_PORT_READS: Record<string, string[]> = {
  OntologyGraph: ["domains", "assets", "root"],
  OntologyGraphLevel: ["nodes", "edges"],
  OntologyGraphNode: [
    "id",
    "label",
    "kind",
    "domain_id",
    "parent_id",
    "size",
    "cost",
    "member_count",
    "origin",
    "attach_level",
    "description",
    "meta",
  ],
  OntologyGraphEdge: ["src", "dst", "kind", "weight", "verb", "rel_class", "detail"],
}

/** Every mismatch between the port's contract and the source's, as readable lines. */
const API_191_ADDITIONS = new Set(["OntologyGraphLevel.total"]) // the port's fields the source predates (api 1.93)

function contractDiff(ported: string, source: string): string[] {
  const p = parseInterfaces(ported)
  const s = parseInterfaces(source)
  const problems: string[] = []
  for (const [iface, reads] of Object.entries(FIELDS_THE_PORT_READS)) {
    for (const field of reads) {
      const pt = p.get(iface)?.get(field)
      const st = s.get(iface)?.get(field)
      if (st === undefined) problems.push(`${iface}.${field}: not in the source`)
      else if (pt === undefined) problems.push(`${iface}.${field}: missing from the port`)
      else if (pt !== st) problems.push(`${iface}.${field}: port "${pt}" vs source "${st}"`)
    }
  }
  // Nothing in the port may be renamed or invented: every ported field exists in the source, except the api 1.93
  // additions the ontology branch predates (the map's candidate total; api 1.93).
  for (const [iface, fields] of p) {
    for (const [field, type] of fields) {
      const st = s.get(iface)?.get(field)
      if (st === undefined && API_191_ADDITIONS.has(`${iface}.${field}`)) continue
      if (st === undefined) problems.push(`${iface}.${field}: in the port but not the source`)
      else if (st !== type) problems.push(`${iface}.${field}: port "${type}" vs source "${st}"`)
    }
  }
  return problems
}

const portedTypes = readFileSync(resolve(estateMapDir, "types.ts"), "utf8")
const sourceSnapshot = readFileSync(resolve(__dirname, "fixtures/ontology-graph-types.49643e2a.txt"), "utf8")

/** The source file read straight from git, when the commit is available (null otherwise). */
function sourceFromGit(): string | null {
  try {
    return execFileSync("git", ["show", `${SOURCE_COMMIT}:${SOURCE_TYPES}`], {
      cwd: repoRoot,
      encoding: "utf8",
      stdio: ["ignore", "pipe", "ignore"],
    })
  } catch {
    return null
  }
}
const gitSource = sourceFromGit()

describe("wi_m3b_01 contract: OntologyGraph matches the ontology branch at 49643e2a", () => {
  it("wi_m3b_01 the recorded snapshot is the source file's graph section, verbatim", () => {
    // The snapshot lets CI without the ontology objects still run the contract check; this
    // proves the snapshot itself when the commit is reachable.
    if (gitSource === null) {
      console.warn(`wi_m3b_01: ${SOURCE_COMMIT} not reachable; comparing against the recorded snapshot only`)
      return
    }
    expect(gitSource).toContain(sourceSnapshot)
  })

  it("wi_m3b_01 each field the port reads exists in the source with the same type", () => {
    expect(contractDiff(portedTypes, sourceSnapshot)).toEqual([])
    if (gitSource !== null) expect(contractDiff(portedTypes, gitSource)).toEqual([])
  })

  it("wi_m3b_01 the graph state and origin unions match the source", () => {
    const p = parseTypeAliases(portedTypes)
    const s = parseTypeAliases(sourceSnapshot)
    expect(p.get("GraphState")).toBe(s.get("GraphState"))
    expect(p.get("GraphOrigin")).toBe(s.get("GraphOrigin"))
  })

  it("wi_m3b_01 the check fails on a renamed field and on a missing field", () => {
    const renamed = portedTypes.replace("  domain_id?: string | null", "  domainId?: string | null")
    expect(contractDiff(renamed, sourceSnapshot)).toEqual(
      expect.arrayContaining([
        "OntologyGraphNode.domain_id: missing from the port",
        "OntologyGraphNode.domainId: in the port but not the source",
      ]),
    )
    const dropped = portedTypes.replace("  rel_class?: string | null\n", "")
    expect(contractDiff(dropped, sourceSnapshot)).toContain("OntologyGraphEdge.rel_class: missing from the port")
    const retyped = portedTypes.replace("  truncated: boolean", "  truncated: string")
    expect(contractDiff(retyped, sourceSnapshot)).toContain(
      'OntologyGraphLevel.truncated: port "string" vs source "boolean"',
    )
  })
})

// ── AC-01.2: culling ─────────────────────────────────────────────────────────

/** A viewport around the estate root, in content coordinates. */
const VIEWPORT: ViewportRect = { x1: -400, y1: -300, x2: 400, y2: 300 }

function laidScene(total: number) {
  const model = buildEstateModel(syntheticGraph(total))
  return layoutTree(model, expandAll(model), new Map(), UNCAPPED_LAYOUT)
}

/** The culler's rule, restated independently: the disc touches the viewport padded by `pad`. */
function touchesPadded(n: LaidNode, v: ViewportRect, pad: number): boolean {
  const padX = (v.x2 - v.x1) * pad
  const padY = (v.y2 - v.y1) * pad
  return (
    n.x + n.radius >= v.x1 - padX &&
    n.x - n.radius <= v.x2 + padX &&
    n.y + n.radius >= v.y1 - padY &&
    n.y - n.radius <= v.y2 + padY
  )
}

describe("wi_m3b_01 culling: cullToViewport on synthetic estates", () => {
  it("wi_m3b_01 defaults to threshold 600 and pad 1.0", () => {
    expect(CULL_THRESHOLD).toBe(600)
    expect(CULL_PAD).toBe(1.0)
  })

  it("wi_m3b_01 returns its input unchanged at 600 laid nodes, even with a viewport", () => {
    const l = laidScene(600)
    expect(l.nodes.length).toBe(600)
    const out = cullToViewport(l.nodes, l.spineLinks, l.crossLinks, VIEWPORT)
    expect(out.nodes).toBe(l.nodes)
    expect(out.spineLinks).toBe(l.spineLinks)
    expect(out.crossLinks).toBe(l.crossLinks)
  })

  it("wi_m3b_01 culls at 601 laid nodes with a viewport", () => {
    const l = laidScene(601)
    expect(l.nodes.length).toBe(601)
    const out = cullToViewport(l.nodes, l.spineLinks, l.crossLinks, VIEWPORT)
    expect(out.nodes).not.toBe(l.nodes)
    expect(out.nodes.length).toBeGreaterThan(0)
    expect(out.nodes.length).toBeLessThan(601)
  })

  it("wi_m3b_01 keeps exactly the nodes whose disc touches the padded viewport at 2,000 nodes", () => {
    const l = laidScene(2000)
    expect(l.nodes.length).toBe(2000)
    // Frame one sub-domain and the start of its row of assets, so kept spine links exist.
    const sub = l.nodes.find((n) => n.type === "subdomain")!
    const view: ViewportRect = { x1: sub.x - 400, y1: sub.y - 300, x2: sub.x + 400, y2: sub.y + 300 }
    const out = cullToViewport(l.nodes, l.spineLinks, l.crossLinks, view)
    const expected = l.nodes.filter((n) => touchesPadded(n, view, 1.0)).map((n) => n.id)
    expect(expected.length).toBeGreaterThan(0)
    expect(expected.length).toBeLessThan(2000)
    expect(out.nodes.map((n) => n.id)).toEqual(expected)
    // Every kept edge joins two kept nodes.
    const kept = new Set(expected)
    expect(out.spineLinks.length).toBeGreaterThan(0)
    for (const s of out.spineLinks) {
      expect(kept.has(s.sourceId) && kept.has(s.targetId)).toBe(true)
    }
  })
})

// ── AC-01.4: an unknown kind ─────────────────────────────────────────────────

describe("wi_m3b_01 unknown kind: renders as the generic node", () => {
  const graph = syntheticGraph(31)
  graph.assets.nodes.push(
    graphNode({ id: "x:mystery", label: "mystery_asset", kind: "quantum_widget", domain_id: "s0_0", attach_level: "subdomain" }),
    graphNode({ id: "x:plain", label: "plain_table", kind: "table", domain_id: "s0_0", attach_level: "subdomain" }),
  )

  it("wi_m3b_01 maps an unknown kind to the generic node type and keeps the raw kind", () => {
    // The source's generic node is its fallback type, "table".
    expect(typeForKind("quantum_widget")).toBe("table")
    const model = buildEstateModel(graph)
    const mystery = model.nodes.find((n) => n.id === "x:mystery")!
    expect(mystery.type).toBe("table")
    expect(mystery.kind).toBe("quantum_widget")
    expect(mystery.parentId).toBe("s0_0")
  })

  it("wi_m3b_01 lays it out and colours it exactly like a generic node, in both themes", () => {
    const model = buildEstateModel(graph)
    const l = layoutTree(model, expandAll(model), new Map(), DEFAULT_LAYOUT)
    const mystery = l.nodes.find((n) => n.id === "x:mystery")!
    const plain = l.nodes.find((n) => n.id === "x:plain")!
    expect(mystery.radius).toBe(plain.radius)
    expect(mystery.radius).toBe(scaleRadius(DEFAULT_LAYOUT.radius.table, 1))
    expect(Number.isFinite(mystery.x) && Number.isFinite(mystery.y)).toBe(true)
    for (const theme of ["light", "dark"] as const) {
      const fill = graphTokens(theme).typeFill[mystery.type]
      expect(fill).toBe(graphTokens(theme).typeFill.table)
    }
  })
})

// ── AC-01.5: provenance headers ──────────────────────────────────────────────

/** Each ported file (relative to estate-map/) → its source path on the ontology branch. */
const PORTED: Record<string, string> = {
  "types.ts": "frontend/src/ontology/types.ts",
  "estateGraphModel.ts": "frontend/src/ontology/estateGraphModel.ts",
  "ontologyTreeLayout.ts": "frontend/src/ontology/ontologyTreeLayout.ts",
  "graphTokens.ts": "frontend/src/ontology/graphTokens.ts",
  "ontologyMotion.ts": "frontend/src/ontology/ontologyMotion.ts",
  "GraphTooltip.tsx": "frontend/src/ontology/components/GraphTooltip.tsx",
  "GraphMinimap.tsx": "frontend/src/ontology/components/GraphMinimap.tsx",
  "GraphInspector.tsx": "frontend/src/ontology/components/GraphInspector.tsx",
  // the read-only drawing of the source's map component.
  "EstateMap.tsx": "frontend/src/ontology/components/EstateGraph.tsx",
  "useAppliedTheme.ts": "frontend/src/hooks/useTheme.ts",
  "__tests__/estateGraphModel.test.ts": "frontend/src/ontology/estateGraphModel.test.ts",
  "__tests__/ontologyTreeLayout.test.ts": "frontend/src/ontology/ontologyTreeLayout.test.ts",
  "__tests__/ontologyMotion.test.ts": "frontend/src/ontology/ontologyMotion.test.ts",
  "__tests__/GraphTooltip.test.tsx": "frontend/src/ontology/components/GraphTooltip.test.tsx",
  "__tests__/GraphMinimap.test.tsx": "frontend/src/ontology/components/GraphMinimap.test.tsx",
  "__tests__/useAppliedTheme.test.ts": "frontend/src/hooks/useTheme.test.ts",
}

describe("wi_m3b_01 provenance: every ported file names its source and commit", () => {
  it("wi_m3b_01 lists every non-test source file in estate-map/ as ported", () => {
    const sources = readdirSync(estateMapDir).filter((f) => /\.(ts|tsx)$/.test(f))
    for (const f of sources) expect(PORTED, `${f} has no provenance entry`).toHaveProperty([f])
  })

  for (const [file, source] of Object.entries(PORTED)) {
    it(`wi_m3b_01 ${file} starts with its provenance header and a keep-in-sync note`, () => {
      const head = readFileSync(resolve(estateMapDir, file), "utf8").split("\n").slice(0, 3).join("\n")
      expect(head).toContain(`// Ported from ${source} at commit ${SOURCE_COMMIT} (ontology branch)`)
      expect(head).toMatch(/Keep in sync/)
    })
  }
})
