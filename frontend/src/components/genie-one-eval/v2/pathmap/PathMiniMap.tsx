/**
 * The question panel's Map view of its Path section (ux-spec Screen 8): only this question's nodes (the
 * domains and sub-domains it touched, its path in step order, its golden route, ghosts), typically 3 to 10, so it never
 * needs zooming. drawn by the run Path map's own ladder (LadderMap over flowOfQuestion), top to bottom in the
 * bands' order, as the question workspace's card is. The Strip stays the default and the accessible view. Part of the
 * map chunk: QuestionPanel requests it only when Map is chosen.
 */
import { useMemo } from "react"
import { Button } from "@/components/ui/button"
import { Skeleton } from "@/components/ui/skeleton"
import { getGenieOneEvalRunMap } from "@/lib/api"
import { isNotFound, plainErrorWords } from "@/lib/genie-one-eval"
import { cn } from "@/lib/utils"
import type { QuestionDetail } from "@/types"
import { useLoad } from "../results/useLoad"
import { Card } from "../shell/visual"
import { TYPE } from "../shell/visual-tokens"
import { MapLegend } from "./MapLegend"
import { NoData } from "./NoData"
import { MINI_LOAD_ERROR, MINI_MAP_LABEL, NO_RUN_MAP, NOT_BUILT, OPEN_ON_RUN_MAP, SHOW_STRIP, TRY_AGAIN } from "./pathmap-copy"
import { flowOfQuestion } from "./flow-model"
import { LadderMap } from "./LadderMap"
import { expectedIds, ghostsOf, isGhostKind, questionGraph, withGhosts } from "./pathmap-model"

export interface PathMiniMapProps {
  runId: string
  detail: QuestionDetail
  onForbidden: () => void
  onShowStrip: () => void
  /** Open this question on the run's Path map; absent where there is none. */
  onOpenMap?: (questionId: string) => void
}

export function PathMiniMap({ runId, detail, onForbidden, onShowStrip, onOpenMap }: PathMiniMapProps) {
  const [load, retry] = useLoad(`${runId}/map`, () => getGenieOneEvalRunMap(runId), onForbidden)
  const map = load.status === "ready" ? load.data : null
  const mapQuestion = map?.questions.find((q) => q.question_id === detail.question_id) ?? null
  const drawn = useMemo(() => {
    if (map == null || mapQuestion == null) return null
    const ghosts = ghostsOf(detail, map.graph)
    const graph = questionGraph(withGhosts(map.graph, ghosts), [...mapQuestion.path_ids, ...mapQuestion.missing_ids, ...ghosts.map((g) => g.id)])
    const have = new Set(graph.assets.nodes.map((n) => n.id))
    const flow = flowOfQuestion({
      graph, mapQuestion, path: mapQuestion.path_ids.filter((id) => have.has(id)), expected: expectedIds(mapQuestion, graph),
      repeats: detail.repeats, placed: map.reason !== "domains_unreadable",
      ghosts: graph.assets.nodes.filter((n) => isGhostKind(n.kind)).map((n) => n.id),
    })
    return { graph, flow }
  }, [map, mapQuestion, detail])

  return (
    <div className="space-y-2" data-testid="g1e-panel-minimap">
      {load.status === "loading" && <Skeleton className="h-40 w-full" aria-busy="true" />}
      {load.status === "not_built" && <p className="text-secondary">{NOT_BUILT}</p>}
      {load.status === "error" && isNotFound(load.error) && (
        <div className="space-y-2" role="status" data-testid="g1e-panel-minimap-none">
          <p className="text-secondary">{NO_RUN_MAP}</p>
          <Button variant="secondary" size="sm" onClick={onShowStrip}>{SHOW_STRIP}</Button>
        </div>
      )}
      {load.status === "error" && !isNotFound(load.error) && (
        <Card className="p-3" role="alert" data-testid="g1e-panel-minimap-error">
          <p className="text-primary">{MINI_LOAD_ERROR}</p>
          <span className={cn("mt-1 block text-muted", TYPE.small)}>{plainErrorWords(load.error, "")}</span>
          <Button variant="secondary" size="sm" className="mt-2" onClick={retry}>{TRY_AGAIN}</Button>
        </Card>
      )}
      {map != null && (drawn == null || drawn.graph.assets.nodes.length === 0
        ? <NoData onShowStrip={onShowStrip} />
        : (
          <>
            <LadderMap model={drawn.flow} question={detail.question} testPrefix="g1e-panel-flow" label={MINI_MAP_LABEL} />
            <MapLegend />
            {onOpenMap && (
              <Button variant="secondary" size="sm" onClick={() => onOpenMap(detail.question_id)} data-testid="g1e-panel-open-map">{OPEN_ON_RUN_MAP}</Button>
            )}
          </>
        ))}
    </div>
  )
}
