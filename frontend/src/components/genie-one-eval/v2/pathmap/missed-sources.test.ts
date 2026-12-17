/**
 * Lane Q27l (CM-5 (b)): "the expected sources missed most", counted from the estate reply's missing_ids. A held-out
 * question isn't counted; a missing definition and an ungrouped asset aren't sources; the sort is most missed first, then
 * by layer, then by name. Synthetic data only.
 */
import { describe, expect, it } from "vitest"
import type { MapQuestion, OntologyGraph, OntologyGraphNode, RunMap } from "@/types"
import { missedSourcesOf } from "./missed-sources"

const node = (id: string, kind: string, label: string): OntologyGraphNode => ({ id, label, kind, x: 0, y: 0, size: 1 })
const MV = "table:finance.mv_revenue"
const FCT = "table:finance.fct_refunds"
const PAGE = "page:00000000-0000-4000-8000-0000000000a1"
const GHOST = "missing_definition:gross margin"

const graph: OntologyGraph = {
  domains: { nodes: [], edges: [], truncated: false },
  assets: {
    nodes: [node(MV, "metric_view", "mv_revenue"), node(FCT, "table", "fct_refunds"), node(PAGE, "page", "Revenue page"),
      node(GHOST, "missing_definition", "gross margin")],
    edges: [], truncated: false,
  },
  layout: "tree", node_count: 4, edge_count: 0, state: "fresh",
}
const q = (question_id: string, missing_ids: string[], held_out = false): MapQuestion => ({ question_id, path_ids: [], missing_ids, held_out })
const map = (questions: MapQuestion[]): RunMap => ({ run_id: "r", scope: "estate", status: "ready", graph, questions, reason: null })

describe("lane Q27l CM-5 (b): the expected sources missed most", () => {
  it("counts the questions that missed each source, most missed first", () => {
    const rows = missedSourcesOf(map([q("q1", [MV, FCT, GHOST]), q("q2", [MV]), q("q3", [])]))
    expect(rows.map((r) => [r.id, r.missed, r.layer, r.questionIds])).toEqual([
      [MV, 2, "metric_view", ["q1", "q2"]],
      [FCT, 1, "table", ["q1"]],
    ])
  })

  it("doesn't count a held-out question, nor a missing definition as a source", () => {
    const rows = missedSourcesOf(map([q("q1", [PAGE], true), q("q2", [GHOST]), q("q3", [FCT])]))
    expect(rows.map((r) => r.id)).toEqual([FCT])
  })

  it("counts a source once per question, however many times the question lists it", () => {
    const rows = missedSourcesOf(map([q("q1", [MV, MV])]))
    expect(rows).toEqual([expect.objectContaining({ id: MV, missed: 1, questionIds: ["q1"] })])
  })

  it("is empty when no counted question missed a source", () => {
    expect(missedSourcesOf(map([q("q1", [])]))).toEqual([])
  })
})
