/**
 * One question's own path map (the design note's per-question scope), drawn since lane QP1 (a,
 * 2026-12-11) by the run Path map's own ladder (LadderMap over flow-model's FlowModel), focused on this question: top to
 * bottom its domain, sub-domain, page, Genie Agents and dashboards, metric views, tables and views, skills and MCP servers
 * and the answer, with What happened (its observed path, step-numbered) beside What should have happened (its golden
 * route: expected_ids, api 1.207; an older map's missing_ids) in the same rungs. Each asset says what it sits in, top
 * down; an asset no domain holds sits under "Not in a domain" on the Domains rung. Map, Route flow and Text view say the
 * same path in the same band order, so the map is never the only way to read it.
 *
 * The question workspace mounts it. Load it lazily, as the run's Path map is:
 *   const QuestionPathMap = lazy( => import("../pathmap/QuestionPathMap").then((m) => ({ default: m.QuestionPathMap })))
 * `QuestionPathMap` reads the run's map itself (GET /runs/{run_id}/map); a host that already holds the RunMap renders
 * `QuestionPathMapView` with it instead.
 */
import { useId, useMemo, useState } from "react"
import { Button } from "@/components/ui/button"
import { Skeleton } from "@/components/ui/skeleton"
import { getGenieOneEvalRunMap } from "@/lib/api"
import { isNotFound, plainErrorWords } from "@/lib/genie-one-eval"
import { cn } from "@/lib/utils"
import type { OntologyGraphNode, QuestionDetail, RunMap } from "@/types"
import { useLoad } from "../results/useLoad"
import { TermText } from "../shell/Term"
import { Card } from "../shell/visual"
import { TYPE, tabClass } from "../shell/visual-tokens"
import { GRADE_WORD } from "./compare-copy"
import { FLOW_HAPPENED, FLOW_SHOULD, flowOfQuestion } from "./flow-model"
import type { FlowModel, FlowNode } from "./flow-model"
import { LADDER_NOT_ON_ROUTE } from "./ladder-copy"
import { LadderMap } from "./LadderMap"
import { MAP_BANDS } from "./map-layers"
import { MapLegend } from "./MapLegend"
import {
  KIND_WORD, MINI_LOAD_ERROR, NO_DATA_TITLE, NO_RUN_MAP, QUESTION_NO_DATA_BODY, NOT_BUILT, OPEN_ON_RUN_MAP, PATH_OBSERVED, QUESTION_MAP_LABEL, QUESTION_VIEWS_LABEL,
  ROUTE_STEPS_LABEL, TEXT_VIEW_LABEL, TRY_AGAIN, TURN_SELECTOR_LABEL, VIEW_LABEL, bandSentence, contextStep, expectedCitedStep, expectedStep,
  missingStep, routeStep, turnTabLabel,
} from "./pathmap-copy"
import type { PathMapView } from "./pathmap-copy"
import { allNodes, expectedIds, ghostsOf, isGhostKind, mapName, questionFocus, questionGraph, withGhosts } from "./pathmap-model"

export interface QuestionPathMapViewProps {
  /** The run's map (api RunMap). */
  map: RunMap
  /** The question whose path is drawn. */
  questionId: string
  /** The question's detail, when the host holds it: its missing definitions and its answer inventory join the map. */
  detail?: QuestionDetail | null
  /** Open this question on the run's Path map; absent where there is none. */
  onOpenRunMap?: (questionId: string) => void
  /** The view shown first; Map by default. */
  initialView?: PathMapView
}

export interface QuestionPathMapProps extends Omit<QuestionPathMapViewProps, "map"> {
  runId: string
  /** A 403 on the map read. */
  onForbidden?: () => void
}

const kindWord = (kind: string | undefined) => (kind ? KIND_WORD[kind] ?? "Asset" : "Asset")
/** A stable default: useLoad re-reads when its 403 handler changes. */
const NO_OP = () => {}

/** The question workspace's map: reads the run's map, then draws this question's path only. */
export function QuestionPathMap({ runId, onForbidden, ...view }: QuestionPathMapProps) {
  const [load, retry] = useLoad(`${runId}/map`, () => getGenieOneEvalRunMap(runId), onForbidden ?? NO_OP)
  return (
    <div data-testid="g1e-question-map">
      {load.status === "loading" && <Skeleton className="h-40 w-full" aria-busy="true" />}
      {load.status === "not_built" && <p className="text-secondary">{NOT_BUILT}</p>}
      {load.status === "error" && isNotFound(load.error) && (
        <p className="text-secondary" role="status" data-testid="g1e-question-map-none">{NO_RUN_MAP}</p>
      )}
      {load.status === "error" && !isNotFound(load.error) && (
        <Card className="p-3" role="alert" data-testid="g1e-question-map-error">
          <p className="text-primary">{MINI_LOAD_ERROR}</p>
          <span className={cn("mt-1 block text-muted", TYPE.small)}>{plainErrorWords(load.error, "")}</span>
          <Button variant="secondary" size="sm" className="mt-2" onClick={retry}>{TRY_AGAIN}</Button>
        </Card>
      )}
      {load.status === "ready" && <QuestionPathMapView map={load.data} {...view} />}
    </div>
  )
}

/** One band of the ladder in words, for Route flow and Text view: the band's label and its two sides' entries. */
interface BandWords {
  label: string
  column: number
  happened: string[]
  should: string[]
  /** Text view's parts: each node once, the golden route's only where it adds to what happened. */
  parts: string[]
}

/** The ladder's bands in words, top to bottom (MAP_BANDS, the ladder's own order): one source for Route flow and Text view. */
function bandWords(model: FlowModel, nameOf: (n: FlowNode) => string): BandWords[] {
  return MAP_BANDS.map((band, i) => {
    const column = i + 1
    const happenedNodes = model.observed.filter((n) => n.column === column)
    const shouldNodes = model.expected.filter((n) => n.column === column)
    // A node's identity on either side: its map ID; "Not in a domain" has none, and is one entry on both sides.
    const ident = (n: FlowNode) => n.id ?? (n.noDomain ? "no-domain" : n.key)
    const seen = new Set(happenedNodes.map(ident))
    const happened = happenedNodes.map((n) => (n.context ? contextStep(n.noDomain ? null : kindWord(n.kind), nameOf(n), n.word)
      : `${routeStep(n.step ?? 0, kindWord(n.kind), nameOf(n))} ${GRADE_WORD[n.grade]}.`))
    const should = shouldNodes.map((n) => (n.context ? contextStep(n.noDomain ? null : kindWord(n.kind), nameOf(n), n.word)
      : n.ghost ? missingStep(nameOf(n), n.within ?? null)
        : n.grade === "missing" ? expectedStep(kindWord(n.kind), nameOf(n)) : expectedCitedStep(kindWord(n.kind), nameOf(n))))
    const parts = [
      ...happenedNodes.map((n) => (n.context ? `${nameOf(n)} (${n.word.toLowerCase()})`
        : `step ${n.step}, ${nameOf(n)} (${GRADE_WORD[n.grade].toLowerCase()})`)),
      ...shouldNodes.filter((n) => !seen.has(ident(n))).map((n) => (n.ghost
        ? `missing definition ${nameOf(n)}` : n.context ? `${nameOf(n)} (${n.word.toLowerCase()})` : `${nameOf(n)}, expected and not cited`)),
    ]
    return { label: band.label, column, happened, should, parts }
  })
}

/** One question's path on the run's ladder, with Route flow and Text view as its equivalents. */
export function QuestionPathMapView({ map, questionId, detail = null, onOpenRunMap, initialView = "map" }: QuestionPathMapViewProps) {
  const [view, setView] = useState<PathMapView>(initialView)
  // CV1 (item C): a conversation's turn selected; its first turn until one is picked.
  const [turnNo, setTurnNo] = useState<number | null>(null)
  const ids = useId()
  // Memoized so the memos below depend on stable values (the React Compiler keeps their memoization).
  const mapQuestion = useMemo(() => map.questions.find((q) => q.question_id === questionId) ?? null, [map.questions, questionId])
  const own = detail != null && detail.question_id === questionId ? detail : null
  // CV1 (item C): a conversation's path is the selected turn's; a single question's is its own path.
  const turns = mapQuestion?.turns ?? []
  const turn = useMemo(() => {
    const all = mapQuestion?.turns ?? []
    return all.find((t) => t.turn === turnNo) ?? all[0] ?? null
  }, [mapQuestion, turnNo])
  const { graph, flow, bands } = useMemo(() => {
    const ghosts = ghostsOf(own, map.graph)
    const g = questionGraph(withGhosts(map.graph, ghosts), questionFocus(mapQuestion, ghosts))
    const byId = new Map(allNodes(g).map((n) => [n.id, n] as const))
    const path = (turn ? turn.path_ids : (mapQuestion?.path_ids ?? [])).filter((id) => byId.has(id))
    // The run map's model, this question (or its selected turn) only. MX1: the expected sources are the turn's own
    // (api 1.207), else the question's, else an older map's missed ones; a reached source it didn't expect takes its
    // answer inventory's scope (extra in or out).
    const model = flowOfQuestion({
      graph: g, mapQuestion, path, expected: expectedIds(mapQuestion, g, turn), repeats: own?.repeats ?? null,
      placed: map.reason !== "domains_unreadable", ghosts: g.assets.nodes.filter((n) => isGhostKind(n.kind)).map((n) => n.id),
    })
    const node = (n: FlowNode): OntologyGraphNode | undefined => (n.id ? byId.get(n.id) : undefined)
    const nameOf = (n: FlowNode) => {
      const found = node(n)
      return found && !n.hidden ? mapName(found) : n.label
    }
    return { graph: g, flow: model, bands: bandWords(model, nameOf) }
  }, [map.graph, map.reason, mapQuestion, own, turn])

  if (graph.assets.nodes.length === 0) {
    // never a dead end: the strip still lists the steps, and the run map is one press away.
    return (
      <div className="space-y-2 text-secondary" data-testid="g1e-question-map-nodata">
        <p className="font-medium text-primary">{NO_DATA_TITLE}</p>
        <p className={TYPE.small}>{QUESTION_NO_DATA_BODY}</p>
        {onOpenRunMap && (
          <Button variant="secondary" size="sm" onClick={() => onOpenRunMap(questionId)} data-testid="g1e-question-open-run-map">{OPEN_ON_RUN_MAP}</Button>
        )}
      </div>
    )
  }

  const tab = (v: PathMapView) => `${ids}-${v}`
  return (
    <div className="space-y-2" data-testid="g1e-question-map-view">
      {turns.length > 0 && (
        <div className="flex border-b border-default" role="tablist" aria-label={TURN_SELECTOR_LABEL}>
          {turns.map((t) => (
            <button key={t.turn} type="button" role="tab" aria-selected={t.turn === turn?.turn}
              onClick={() => setTurnNo(t.turn)} className={cn(TYPE.small, tabClass(t.turn === turn?.turn))}>
              {turnTabLabel(t.turn)}
            </button>
          ))}
        </div>
      )}
      <div className="flex flex-wrap items-center justify-between gap-2">
        <div className="flex border-b border-default" role="tablist" aria-label={QUESTION_VIEWS_LABEL}>
          {(Object.keys(VIEW_LABEL) as PathMapView[]).map((v) => (
            <button key={v} type="button" role="tab" id={`${tab(v)}-tab`} aria-controls={`${tab(v)}-panel`} aria-selected={v === view}
              onClick={() => setView(v)} className={cn(TYPE.small, tabClass(v === view))}>{VIEW_LABEL[v]}</button>
          ))}
        </div>
        <span className={cn("text-muted", TYPE.small)}><TermText>{PATH_OBSERVED}</TermText></span>
      </div>
      <div role="tabpanel" id={`${tab(view)}-panel`} aria-labelledby={`${tab(view)}-tab`} data-testid={`g1e-question-map-${view}`}>
        {view === "map" && (
          <div className="space-y-2">
            {/* QP1: the run's Path map ladder, this question's path and golden route only. */}
            <LadderMap model={flow} question={own?.question ?? ""} testPrefix="g1e-question-flow" label={QUESTION_MAP_LABEL} />
            <MapLegend />
          </div>
        )}
        {view === "route" && (
          <ol className="list-none space-y-2 text-primary" aria-label={ROUTE_STEPS_LABEL} data-testid="g1e-question-route-steps">
            {bands.map((b) => (
              <li key={b.label} data-testid="g1e-question-route-band" data-column-label={b.label} className="border-t border-default pt-1.5">
                <p className={cn("font-medium", b.happened.length + b.should.length === 0 ? "text-muted" : "text-primary")}>{b.label}</p>
                {b.happened.length + b.should.length === 0 ? <p className={cn("text-muted", TYPE.small)}>{LADDER_NOT_ON_ROUTE}</p> : (
                  <div className={cn("grid gap-x-4 gap-y-1 sm:grid-cols-2", TYPE.small)}>
                    {([[FLOW_HAPPENED, b.happened], [FLOW_SHOULD, b.should]] as const).map(([side, items]) => (
                      <div key={side}>
                        <p className="text-secondary">{side}</p>
                        {items.length > 0 && <ul className="list-none space-y-0.5">{items.map((s) => <li key={s}>{s}</li>)}</ul>}
                      </div>
                    ))}
                  </div>
                )}
              </li>
            ))}
          </ol>
        )}
        {view === "text" && (
          <ol className="list-none space-y-2 text-primary" aria-label={TEXT_VIEW_LABEL} data-testid="g1e-question-text-steps">
            {bands.filter((b) => b.parts.length > 0).map((b) => (
              <li key={b.label} data-testid="g1e-question-text-band" data-column-label={b.label}>{bandSentence(b.label, b.parts)}</li>
            ))}
          </ol>
        )}
      </div>
      {onOpenRunMap && (
        <Button variant="secondary" size="sm" onClick={() => onOpenRunMap(questionId)} data-testid="g1e-question-open-run-map">{OPEN_ON_RUN_MAP}</Button>
      )}
    </div>
  )
}
