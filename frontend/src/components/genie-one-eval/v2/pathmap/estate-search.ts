/**
 * Lane Q26d (F-162 polish; ux-spec screen 9: "narrow to a sub-domain"): search on the estate map. A query matches a
 * domain, sub-domain or asset by the name the map shows (and its label), case-insensitively. A matched domain keeps
 * its sub-domains and every asset under them; a matched asset keeps itself and the domains that hold it. Every kept
 * node keeps the domains above it, so it's drawn in its place. The graph's cap (truncated, total) is the estate's and
 * stays as it was. Pure: the screen holds the query.
 */
import type { OntologyGraph, OntologyGraphNode } from "@/types"
import { mapName } from "./pathmap-model"

export interface EstateSearch {
  graph: OntologyGraph
  /** The assets kept. */
  matched: number
}

const matches = (node: OntologyGraphNode, needle: string) =>
  mapName(node).toLowerCase().includes(needle) || node.label.toLowerCase().includes(needle)

export function searchEstate(graph: OntologyGraph, query: string): EstateSearch {
  const needle = query.trim().toLowerCase()
  if (needle === "") return { graph, matched: graph.assets.nodes.length }
  const domains = new Map(graph.domains.nodes.map((d) => [d.id, d]))
  /** A node's domains, nearest first, through each parent_id (a cycle stops). */
  const above = (id: string | null | undefined): string[] => {
    const out: string[] = []
    let at = id ?? null
    while (at != null && domains.has(at) && !out.includes(at)) {
      out.push(at)
      at = domains.get(at)!.parent_id ?? null
    }
    return out
  }
  const hit = new Set(graph.domains.nodes.filter((d) => matches(d, needle)).map((d) => d.id))
  const under = (id: string | null | undefined) => above(id).some((d) => hit.has(d))
  const assets = graph.assets.nodes.filter((a) => matches(a, needle) || under(a.parent_id ?? a.domain_id))
  const keptDomains = new Set<string>()
  for (const d of graph.domains.nodes) if (hit.has(d.id) || under(d.id)) above(d.id).forEach((id) => keptDomains.add(id))
  for (const a of assets) above(a.parent_id ?? a.domain_id).forEach((id) => keptDomains.add(id))
  const kept = new Set([...keptDomains, ...assets.map((a) => a.id)])
  const keepEdge = (e: { src: string; dst: string }) => kept.has(e.src) && kept.has(e.dst)
  return {
    matched: assets.length,
    graph: {
      ...graph,
      domains: { ...graph.domains, nodes: graph.domains.nodes.filter((d) => keptDomains.has(d.id)), edges: graph.domains.edges.filter(keepEdge) },
      assets: { ...graph.assets, nodes: assets, edges: graph.assets.edges.filter(keepEdge) },
      root: graph.root != null && kept.has(graph.root.id) ? graph.root : null,
    },
  }
}
