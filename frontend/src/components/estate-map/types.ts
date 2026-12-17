// Ported from frontend/src/ontology/types.ts at commit 49643e2a (ontology branch), ADR-026.
// Keep in sync: a read-only subset of the source. When the source changes, re-port it and
// update this header. Local change: only the graph section (GraphState to OntologyGraph) is taken.

// ── Phase 3e (17h): the Estate Graph / "Ontology Map" (append-only, MV-D48) ──
// 1:1 with backend/ontology/models.py OntologyGraph*.
export type GraphState = "fresh" | "stale" | "cold"

// Provenance of a rollup node (MV-D74, Map v2 §3). `applied` = backed by a governed-tag
// assignment (authoritative current state); `proposed` = a pure engine cluster (rendered
// dashed + "Suggested"). Optional + defaulted server-side so older snapshots still parse.
export type GraphOrigin = "applied" | "proposed"

export interface OntologyGraphNode {
  id: string
  label: string
  kind: string
  domain_id?: string | null
  parent_id?: string | null
  parent_name?: string | null
  x: number
  y: number
  size: number
  cost?: number | null
  member_count?: number | null
  // Map v2 §2.1/§2.4 (MV-D74): provenance marker threaded onto every rollup node.
  origin?: string | null
  // Northstar Data Lane (MV-D82): containment attach point — "asset" | "subdomain" | "domain".
  attach_level?: string | null
  // Northstar gap-closure (MV-D86): plain-language description + a compact meta
  // bag (rows/format/freshness, measure count, expression, …) for the hover-snippet +
  // inspector (MV-D85). Pre-seed carve: contract only; filled wheel-side by Lane D2.
  // Optional so a pre-MV-D86 blob still parses and Lane P degrades to generic copy.
  description?: string | null
  meta?: Record<string, string> | null
}

export interface OntologyGraphEdge {
  src: string
  dst: string
  kind: string
  weight?: number | null
  // Northstar Data Lane (MV-D82): plain-language verb + within/cross class ("shared" | "xdom").
  verb?: string | null
  rel_class?: string | null
  // Interaction pass (MV-D88): compact optional evidence bag for the hover
  // edge-tooltip (MV-D87). Pre-seed carve: contract only; filled wheel-side by
  // Lane E. Optional so a pre-MV-D88 blob still parses and degrades gracefully.
  detail?: Record<string, string> | null
}

export interface OntologyGraphLevel {
  nodes: OntologyGraphNode[]
  edges: OntologyGraphEdge[]
  truncated: boolean
  /** api 1.93: the candidate count before the cap; null before 1.93. Equal to the kept count when nothing was cut. */
  total?: number | null
}

export interface OntologyGraph {
  domains: OntologyGraphLevel
  assets: OntologyGraphLevel
  layout: string
  node_count: number
  edge_count: number
  state: GraphState
  as_of?: string | null
  // Northstar Data Lane (MV-D82): the single `org` estate root above the Domains.
  // Optional so a pre-MV-D82 / cold graph (no root) still parses.
  root?: OntologyGraphNode | null
}
