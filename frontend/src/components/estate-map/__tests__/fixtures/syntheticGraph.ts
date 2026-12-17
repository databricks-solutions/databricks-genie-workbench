/**
 * Synthetic estate graphs for the estate-map tests. Every name is made up; no real
 * catalog, table or agent appears here.
 *
 * `syntheticGraph(total)` builds an org root, 10 domains and 20 sub-domains (31 containers),
 * then `total - 31` assets spread round-robin over the sub-domains. With every node expanded
 * and the per-parent child cap off (`childCap: 0`), `layoutTree` lays out exactly `total` nodes.
 */
import type { EstateModel } from "../../estateGraphModel"
import { DEFAULT_LAYOUT, type LayoutConfig } from "../../ontologyTreeLayout"
import type { OntologyGraph, OntologyGraphEdge, OntologyGraphNode } from "../../types"

export const CONTAINER_COUNT = 31
const DOMAINS = 10
const SUBS_PER_DOMAIN = 2
const ASSET_KINDS = ["table", "metric_view", "dashboard", "genie_agent"] as const

/** The layout config the scale tests use: the per-parent child cap is off. */
export const UNCAPPED_LAYOUT: LayoutConfig = { ...DEFAULT_LAYOUT, childCap: 0 }

export function graphNode(p: Partial<OntologyGraphNode> & { id: string }): OntologyGraphNode {
  return {
    label: p.id,
    kind: "table",
    domain_id: null,
    parent_id: null,
    parent_name: null,
    x: 0,
    y: 0,
    size: 1,
    cost: null,
    member_count: null,
    origin: null,
    ...p,
  }
}

export function syntheticGraph(total: number): OntologyGraph {
  if (total < CONTAINER_COUNT) throw new Error(`syntheticGraph needs at least ${CONTAINER_COUNT} nodes`)
  const domains: OntologyGraphNode[] = []
  const subIds: string[] = []
  for (let d = 0; d < DOMAINS; d++) {
    domains.push(graphNode({ id: `d${d}`, label: `Domain ${d}`, kind: "domain", origin: "applied" }))
    for (let s = 0; s < SUBS_PER_DOMAIN; s++) {
      const id = `s${d}_${s}`
      subIds.push(id)
      domains.push(
        graphNode({ id, label: `Area ${d}.${s}`, kind: "subdomain", parent_id: `d${d}`, origin: "applied" }),
      )
    }
  }
  const assets: OntologyGraphNode[] = []
  const edges: OntologyGraphEdge[] = []
  const assetCount = total - CONTAINER_COUNT
  for (let i = 0; i < assetCount; i++) {
    assets.push(
      graphNode({
        id: `a${i}`,
        label: `asset_${String(i).padStart(4, "0")}`,
        kind: ASSET_KINDS[i % ASSET_KINDS.length],
        domain_id: subIds[i % subIds.length],
        attach_level: "subdomain",
        origin: "applied",
      }),
    )
    if (i % 5 === 0 && i + 7 < assetCount) {
      edges.push({ src: `a${i}`, dst: `a${i + 7}`, kind: "co_query", weight: 1 })
    }
  }
  return {
    root: graphNode({ id: "org", label: "Synthetic Estate", kind: "org" }),
    domains: { nodes: domains, edges: [], truncated: false },
    assets: { nodes: assets, edges, truncated: false },
    layout: "tree",
    node_count: total,
    edge_count: edges.length,
    state: "fresh",
    as_of: null,
  }
}

/** Every tree node expanded, so the whole estate is laid out. */
export function expandAll(model: EstateModel): Set<string> {
  return new Set(model.nodes.map((n) => n.id))
}
