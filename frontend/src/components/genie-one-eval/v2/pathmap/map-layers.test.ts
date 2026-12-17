/**
 * The one layer order, read from one module. The contract's MapLayer enum (api/openapi.yaml)
 * is the list the test pins; every layer name maps to its band, and an inventory line or a graph node has the layer its
 * kind names. Synthetic data only.
 */
import { describe, expect, it } from "vitest"
import type { InventoryLine } from "@/types"
import { MAP_BANDS, MAP_LAYER_ORDER, bandOf, isMapLayer, layerOfLine, layerOfNode, layerRank } from "./map-layers"

const line = (over: Partial<InventoryLine>): InventoryLine => ({
  kind: "read", ref: null, asset_kind: null, columns: [], row_count: null, sql: null, measure: null, group_by: [],
  time_grain: null, behaviour: null, ...over,
})

describe("lane Q27l CM-1: one fixed layer order", () => {
  it("is the contract's MapLayer enum, top to bottom", () => {
    expect([...MAP_LAYER_ORDER]).toEqual([
      "domain", "sub_domain", "page", "genie_agent", "dashboard", "metric_view", "table", "view", "skill", "mcp_server",
    ])
  })

  it("draws genie_agent with dashboard, table with view, and skill with mcp_server in one band each", () => {
    expect(MAP_BANDS.map((b) => [...b.layers])).toEqual([
      ["domain"], ["sub_domain"], ["page"], ["genie_agent", "dashboard"], ["metric_view"], ["table", "view"], ["skill", "mcp_server"],
    ])
    expect(bandOf("dashboard")).toBe(bandOf("genie_agent"))
    expect(bandOf("view")).toBe(bandOf("table"))
    expect(bandOf("mcp_server")).toBe(bandOf("skill"))
  })

  it("ranks a layer by its place in the order, and -1 for no layer", () => {
    expect(layerRank("domain")).toBe(0)
    expect(layerRank("mcp_server")).toBe(9)
    expect(layerRank("snippet")).toBe(-1)
    expect(layerRank(null)).toBe(-1)
    expect(bandOf("snippet")).toBe(-1)
  })

  it("names a layer only when the value is one", () => {
    expect(isMapLayer("metric_view")).toBe(true)
    expect(isMapLayer("snippet")).toBe(false)
    expect(isMapLayer("missing_definition")).toBe(false)
    expect(isMapLayer("ungrouped")).toBe(false)
  })

  it("places a graph node by its kind, and a snippet, a missing definition or the tray in no layer", () => {
    expect(layerOfNode({ kind: "sub_domain" })).toBe("sub_domain")
    expect(layerOfNode({ kind: "view" })).toBe("view")
    expect(layerOfNode({ kind: "snippet" })).toBeNull()
    expect(layerOfNode({ kind: "missing_definition" })).toBeNull()
    expect(layerOfNode({ kind: "ungrouped" })).toBeNull()
  })

  it("places an inventory line by its kind: a read by its asset kind, an agent, a page, a tool", () => {
    expect(layerOfLine(line({ kind: "read", asset_kind: "metric_view" }))).toBe("metric_view")
    expect(layerOfLine(line({ kind: "read", asset_kind: "dashboard" }))).toBe("dashboard")
    // A read whose kind isn't named is a table or metric view, drawn in the Tables band, never dropped.
    expect(layerOfLine(line({ kind: "read", asset_kind: null }))).toBe("table")
    expect(layerOfLine(line({ kind: "agent", asset_kind: "genie_agent" }))).toBe("genie_agent")
    expect(layerOfLine(line({ kind: "page" }))).toBe("page")
    expect(layerOfLine(line({ kind: "tool" }))).toBe("mcp_server")
    expect(layerOfLine(line({ kind: "fact" }))).toBeNull()
    expect(layerOfLine(line({ kind: "query" }))).toBeNull()
    expect(layerOfLine(line({ kind: "snippet" }))).toBeNull()
  })
})
