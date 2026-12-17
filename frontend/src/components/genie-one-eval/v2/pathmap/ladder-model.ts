/**
 * The estate map's ladder, as data. One rung per layer of MAP_BANDS (CM-1's order, the one source), each rung
 * holding its clusters: a domain's sub-domains and assets sit in the domain's cluster, and an asset in no domain sits in
 * the ungrouped cluster. The graph is the backend's (GET /runs/{run_id}/map); this only groups it for drawing.
 *
 * The wrong turn's words come from the run's own diagnosis (its category label and step), never from text written here.
 */
import type { Diagnosis, OntologyGraph, OntologyGraphNode } from "@/types"
import { STEP_LABEL } from "@/lib/genie-one-eval-v2"
import { MAP_BANDS, layerOfNode } from "./map-layers"
import { metaFlag, nodeName } from "./pathmap-model"

/** The estate's zoom steps: the ladder's scale, from a whole-estate overview to a close read. */
export const ZOOM_STEPS = [0.75, 1, 1.25, 1.5] as const

/** A diagnosis's wrong turn in the run's own words: "<step label> · <category label>". Null when none is recorded. */
export function wrongTurnWords(diagnosis: Pick<Diagnosis, "step" | "category_label"> | null | undefined): string | null {
  if (diagnosis == null) return null
  const step = STEP_LABEL[diagnosis.step]
  return step ? `${step} · ${diagnosis.category_label}` : diagnosis.category_label
}

export interface EstateChip {
  id: string
  label: string
  kind: string
  size: number
  /** An asset no question of the run touched: a coverage gap, drawn dashed and worded "Not tested". */
  tested: boolean
  certified: boolean
  deprecated: boolean
}

export interface EstateCluster {
  /** The domain's node ID, or null for the ungrouped cluster. */
  key: string | null
  name: string | null
  chips: EstateChip[]
}

export interface EstateRung {
  band: number
  label: string
  clusters: EstateCluster[]
  /** The assets on this rung, and how many a question touched. Domains and sub-domains carry no tested count. */
  assets: number
  tested: number
}

const chipOf = (node: OntologyGraphNode): EstateChip => ({
  id: node.id,
  label: nodeName(node),
  kind: node.kind,
  size: node.size ?? 0,
  tested: (node.size ?? 0) > 0,
  certified: metaFlag(node.meta, "certified"),
  deprecated: metaFlag(node.meta, "deprecated"),
})

/** The estate's rungs in CM-1's order: every layer, empty ones included, so the ladder reads the same whatever the scope. */
export function estateRungsOf(graph: OntologyGraph): EstateRung[] {
  const labelOf = new Map(graph.domains.nodes.map((d) => [d.id, nodeName(d)] as const))
  const rungs: { clusters: Map<string, EstateCluster>; assets: number; tested: number }[] = MAP_BANDS.map(() => ({
    clusters: new Map(), assets: 0, tested: 0,
  }))
  const put = (band: number, node: OntologyGraphNode, clusterKey: string | null) => {
    const rung = rungs[band]
    const key = clusterKey ?? "__none__"
    const name = clusterKey == null ? null : labelOf.get(clusterKey) ?? null
    if (!rung.clusters.has(key)) rung.clusters.set(key, { key: clusterKey, name, chips: [] })
    rung.clusters.get(key)!.chips.push(chipOf(node))
  }
  // Domains and sub-domains: a sub-domain's cluster is its parent domain; a domain has none.
  for (const node of graph.domains.nodes) {
    const band = MAP_BANDS.findIndex((b) => (b.layers as readonly string[]).includes(node.kind))
    if (band < 0) continue
    put(band, node, node.kind === "sub_domain" ? node.parent_id ?? null : null)
  }
  // Assets: each in its layer's rung, under its domain (or the ungrouped cluster). A node no layer places is not drawn.
  for (const node of graph.assets.nodes) {
    const layer = layerOfNode(node)
    if (layer == null) continue
    const band = MAP_BANDS.findIndex((b) => (b.layers as readonly string[]).includes(layer))
    if (band < 0) continue
    put(band, node, node.domain_id ?? null)
    rungs[band].assets += 1
    if ((node.size ?? 0) > 0) rungs[band].tested += 1
  }
  return MAP_BANDS.map((band, i) => {
    const clusters = [...rungs[i].clusters.values()]
      .map((c) => ({ ...c, chips: [...c.chips].sort((a, b) => a.label.localeCompare(b.label)) }))
      .sort((a, b) => (a.name == null ? 1 : b.name == null ? -1 : a.name.localeCompare(b.name)))
    return { band: i, label: band.label, clusters, assets: rungs[i].assets, tested: rungs[i].tested }
  })
}
