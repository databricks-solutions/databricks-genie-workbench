/** 2026-12-22: a tool a run called is offered as the kind it is; a plain tool is a Tool, never relabelled a skill. */
import { expect, it } from "vitest"
import type { DraftTool } from "@/types"
import { picksFor } from "./expected-picks"

const SEEN: DraftTool[] = [{ name: "sales_mcp", kind: "mcp" }, { name: "pricing", kind: "skill" }, { name: "lookup", kind: "tool" }]

it("where tools can be picked, a plain tool is a Tool pick and the rest are sources", () => {
  expect(picksFor("", [], SEEN, [], [], true).map((p) => [p.as, p.kind, p.path])).toEqual([
    ["source", "mcp_server", "sales_mcp"], ["source", "skill", "pricing"], ["tool", "tool", "lookup"],
  ])
  expect(picksFor("look", [], SEEN, [], [], true)).toEqual(
    [{ as: "tool", kind: "tool", name: "lookup", path: "lookup", tool: { name: "lookup", kind: "tool" } }])
})

it("where only sources can be picked, a plain tool isn't offered (never as a skill)", () => {
  expect(picksFor("look", [], SEEN, [], [], false)).toEqual(
    // no match left: the name as typed, as a skill and as an MCP server
    [expect.objectContaining({ kind: "skill", typed: true }), expect.objectContaining({ kind: "mcp_server", typed: true })])
})

it("a tool already expected isn't offered again", () => {
  expect(picksFor("look", [], SEEN, [], [{ name: "lookup", kind: "tool" }], true)
    .filter((p) => p.as === "tool")).toEqual([])
})
