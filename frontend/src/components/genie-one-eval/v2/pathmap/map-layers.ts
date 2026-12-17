/**
 * CM-1 (a 2026-12-06 decision): the one fixed layer order of every map. The estate map draws its bands in
 * this order, Compare puts its two graphs' rows in it, and the Coverage table names each source's layer by it. The
 * contract's enum `MapLayer` (api/openapi.yaml 1.159, mirrored in types/index.ts) is this order; this module is the frontend's one copy, and
 * nothing else in the frontend repeats the list.
 *
 * A band is a row a map draws: genie_agent and dashboard share one, table and view one, skill and mcp_server one. A
 * node or line with no layer (a snippet, a missing definition, an ungrouped asset) is not placed in the order.
 */
import type { InventoryLine, MapLayer, OntologyGraphNode } from "@/types"

export const MAP_BANDS = [
  { label: "Domains", layers: ["domain"] },
  { label: "Sub-domains", layers: ["sub_domain"] },
  { label: "Pages", layers: ["page"] },
  { label: "Genie Agents and dashboards", layers: ["genie_agent", "dashboard"] },
  { label: "Metric views", layers: ["metric_view"] },
  { label: "Tables and views", layers: ["table", "view"] },
  { label: "Skills and MCP servers", layers: ["skill", "mcp_server"] },
] as const satisfies readonly { label: string; layers: readonly MapLayer[] }[]

export type { MapLayer }

/** The layers in order: domain first, mcp_server last. */
export const MAP_LAYER_ORDER: readonly MapLayer[] = MAP_BANDS.flatMap((band) => band.layers)

/** The band that holds nodes with no layer, drawn last under its own label. */
export const OTHER_BAND = { label: "Not in the order" } as const

export function isMapLayer(value: string | null | undefined): value is MapLayer {
  return value != null && (MAP_LAYER_ORDER as readonly string[]).includes(value)
}

/** A layer's place in the order (0 is domain); -1 for a name that isn't a layer. */
export function layerRank(layer: string | null | undefined): number {
  return layer == null ? -1 : (MAP_LAYER_ORDER as readonly string[]).indexOf(layer)
}

/** The band a layer is drawn in (0 is Domains); -1 for no layer. */
export function bandOf(layer: string | null | undefined): number {
  if (layer == null) return -1
  return MAP_BANDS.findIndex((band) => (band.layers as readonly string[]).includes(layer))
}

/** A graph node's layer: its kind, when the kind is a layer; null for a snippet, a missing definition or the tray. */
export function layerOfNode(node: Pick<OntologyGraphNode, "kind">): MapLayer | null {
  return isMapLayer(node.kind) ? node.kind : null
}

/**
 * An inventory line's layer. A read is its asset's kind (a table, view, metric view or dashboard); a read whose kind the
 * answer or the question doesn't name is a table or metric view, as the sources rule names it, so it is drawn in the
 * Tables band (a missed expected table is never dropped). An agent is a Genie Agent; a page is a page; a tool is an
 * MCP server call (the observed tool line). Facts, behaviours, checks, queries and snippets have no layer: a query's
 * tables are read lines of their own.
 */
export function layerOfLine(line: Pick<InventoryLine, "kind" | "asset_kind">): MapLayer | null {
  switch (line.kind) {
    case "read":
      return line.asset_kind == null ? "table" : isMapLayer(line.asset_kind) ? line.asset_kind : null
    case "agent":
      return "genie_agent"
    case "page":
      return "page"
    case "tool":
      return "mcp_server"
    default:
      return null
  }
}
