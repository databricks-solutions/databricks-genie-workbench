/**
 * CM-5 (b): "the expected sources missed most", computed from the estate map's reply (GET /runs/{id}/map?scope=estate)
 * with no route of its own. A source's misses are the questions whose `missing_ids` hold its node ID (the observation's
 * `missing`: expected and not cited); a held-out question is not counted, as it isn't against the answer. Missing
 * definitions and ungrouped assets have no layer in the order, so they aren't sources here.
 */
import type { RunMap } from "@/types"
import { layerOfNode, layerRank } from "./map-layers"
import type { MapLayer } from "./map-layers"
import { allNodes, nodeName } from "./pathmap-model"

export interface MissedSource {
  id: string
  label: string
  layer: MapLayer
  /** The questions that missed it, in the run's question order. */
  questionIds: string[]
  missed: number
}

export const MISSED_TITLE = "The expected sources missed most"
export const MISSED_NOTE = "Each row counts this run's questions that expected the source and didn't cite it. Held-out questions aren't counted."
export const MISSED_NONE = "No expected source was missed by a counted question in this run."
/** The rows the table shows; the rest are counted in its note. */
export const MISSED_SHOWN = 20

/** The row's link: how many questions it opens (the question panel's Compare is one toggle in). */
export function missedCompareLabel(count: number): string {
  return count === 1 ? "Compare the question" : `Compare the ${count} questions`
}

/** Every expected source at least one (counted) question missed, most missed first; then by layer, then by name. */
export function missedSourcesOf(map: RunMap): MissedSource[] {
  const byId = new Map(allNodes(map.graph).map((n) => [n.id, n] as const))
  const missedBy = new Map<string, string[]>()
  for (const question of map.questions) {
    if (question.held_out) continue
    for (const id of new Set(question.missing_ids)) {
      const node = byId.get(id)
      if (node == null || layerOfNode(node) == null) continue
      missedBy.set(id, [...(missedBy.get(id) ?? []), question.question_id])
    }
  }
  const rows: MissedSource[] = []
  for (const [id, questionIds] of missedBy) {
    const node = byId.get(id)!
    rows.push({ id, label: nodeName(node), layer: layerOfNode(node)!, questionIds, missed: questionIds.length })
  }
  return rows.sort((a, b) => b.missed - a.missed || layerRank(a.layer) - layerRank(b.layer)
    || a.label.localeCompare(b.label) || a.id.localeCompare(b.id))
}
