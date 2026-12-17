/**
 * The map's node types, the tree taxonomy the theme's fills are keyed by (graphTokens). Moved here from the retired
 * EstateMap's model (estate-map/estateGraphModel.ts) so the one renderer's files need nothing of it.
 */
export type NodeType =
  | "org"
  | "domain"
  | "subdomain"
  | "agent"
  | "dashboard"
  | "metric_view"
  | "measure"
  | "table"
