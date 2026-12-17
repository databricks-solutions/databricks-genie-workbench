/**
 * The Path map's pure reads (ux-spec Screen 9, 03, UX-v2-15): a run map's node names, a question's
 * replay steps from its stored path, the Route flow's bands, and the line naming where most wrong answers pass. Built
 * only from what the API returned (api 1.77 RunMap, the question detail); nothing is guessed, and no raw ID is shown.
 */
import { answerStateOf } from "@/lib/genie-one-eval-questions"
import { assetDisplayName, displayProblems, domainDisplayName, isDomainResourcePath, readableLabel } from "@/lib/genie-one-eval-display"
import type {
  MapQuestion, MapTurn, ObservationView, OntologyGraph, OntologyGraphNode, QuestionDetail, QuestionResult, RouteStage, RouteStageId,
  RouteStageStatus, RunMap,
} from "@/types"
import {
  ANSWER_WORD, BAND, FIRST_DIVERGENCE_SUFFIX, HIDDEN, NOT_OBSERVED, TEXT_STEP, UNGROUPED, UNNAMED_SHORT, routedTo, rowsWord,
  unnamedName,
} from "./pathmap-copy"

// ── Node IDs: the builder's node_of, in TypeScript ───────────────────────────

const DATA_KINDS = new Set(["table", "table_or_metric_view", "view", "metric_view"])
const ID_KINDS: Readonly<Record<string, string>> = {
  agent: "genie_agent", genie_agent: "genie_agent", page: "page", dashboard: "dashboard", snippet: "snippet",
}

/**
 * `"<kind>:<ref>"` to the run map's node ID, the rule `genie_one_eval.map.graph.node_of` applies: a data asset is
 * `table:<name>` whatever kind named it (backticks stripped, case folded), a column is its table, an agent, Page,
 * dashboard or snippet keeps its kind. Null for anything that names no estate asset.
 */
export function nodeIdOf(ref: string | null | undefined): string | null {
  if (!ref) return null
  const at = ref.indexOf(":")
  if (at <= 0) return null
  let kind = ref.slice(0, at)
  let rest = ref.slice(at + 1).replace(/`/g, "").trim()
  if (!rest) return null
  if (kind === "column") {
    const parts = rest.split(".")
    if (parts.length < 2) return null
    kind = "table"
    rest = parts.slice(0, -1).join(".")
  }
  if (DATA_KINDS.has(kind)) return `table:${rest.toLowerCase()}`
  const idKind = ID_KINDS[kind]
  return idKind ? `${idKind}:${rest}` : null
}

/**
 * MX1b: the one key from an answer inventory line (api InventoryLine) to the run map's node ID, by `nodeIdOf`'s rule.
 * A line's ref is often bare (a read's `cat.sch.t`, an agent's or Page's ID, with no kind), so a ref `nodeIdOf` can't
 * read is named by the line's own kind: a read by its asset kind (a table, view, metric view or none is a data asset; a
 * dashboard or Genie Agent keeps its kind; an MCP server or skill names none), an agent, a Page, a snippet. A tool, fact, query, behaviour or check line names no map node: null.
 */
export function nodeIdOfLine(line: { kind: string; ref: string | null; asset_kind?: string | null } | null | undefined): string | null {
  if (line?.ref == null || !line.ref.trim()) return null
  const prefixed = nodeIdOf(line.ref)
  if (prefixed != null) return prefixed
  const asset = line.asset_kind ?? "table"
  const kind = line.kind === "read" ? (DATA_KINDS.has(asset) ? "table" : ID_KINDS[asset] ? asset : null)
    : line.kind === "agent" || line.kind === "page" || line.kind === "snippet" ? line.kind : null
  return kind == null ? null : nodeIdOf(`${kind}:${line.ref}`)
}

// ── Names ────────────────────────────────────────────────────────────────────

const capital = (s: string) => s.charAt(0).toUpperCase() + s.slice(1)

type NamedNode = Pick<OntologyGraphNode, "id" | "kind" | "label"> & { meta?: Record<string, string> | null }

const isDomainKind = (kind: string) => kind === "domain" || kind === "sub_domain" || kind === "subdomain"
const isDataKind = (kind: string) => kind === "table" || kind === "view" || kind === "metric_view"
/** A missing definition: the builder's kind (api 1.78) or the one withGhosts draws. */
export const isGhostKind = (kind: string) => kind === "ghost" || kind === MISSING_DEFINITION

function titleOf(node: NamedNode): string | null {
  const ref = node.id.slice(node.id.indexOf(":") + 1)
  return node.label !== ref && node.label !== node.id && node.label.trim() ? node.label : null
}

/**
 * Why a node has no name (api 1.95 meta.unnamed), or null when it has one. A data asset, a domain and a missing
 * definition always have one. A Genie Agent, dashboard, Page, snippet or unknown kind whose label is only its ID's
 * remainder was named by nothing: on a map built before meta.unnamed, that is "not recorded".
 */
export function unnamedReasonOf(node: NamedNode): string | null {
  if (isDomainKind(node.kind) || isDataKind(node.kind) || isGhostKind(node.kind)) return null
  const given = node.meta?.unnamed
  if (given) return UNNAMED_SHORT[given] ? given : "listing_unread"
  const title = titleOf(node)
  if (title == null) return "not_recorded"
  return displayProblems(title).length === 0 ? null : "unreadable"
}

/**
 * A node as a person reads it: a data asset by its last name part, a Page as "Page: <title>", a missing
 * definition in quotes, a node nothing named as "Unnamed <kind>" (its reason is `unnamedReasonOf`); never an ID.
 */
export function nodeName(node: NamedNode): string {
  return nameOf(node, false)
}

/** `bare`: a Page by its title alone, where its kind is shown beside it (the map's kind line). */
function nameOf(node: NamedNode, bare: boolean): string {
  if (isDomainKind(node.kind)) {
    // The builder's label (its tag key's last segment). A label that is the Domains API's resource path (a map
    // built before it) is never shown: the node's ID is domain:<tag_key>, so its name comes from that tag key.
    if (displayProblems(node.label).length === 0 && node.label.trim() && !isDomainResourcePath(node.label)) return node.label
    const key = node.id.startsWith("domain:") ? node.id.slice("domain:".length) : ""
    return key.trim() !== "" ? domainDisplayName(key) : "A domain"
  }
  if (isGhostKind(node.kind)) return `"${node.label}"`
  const ref = node.id.slice(node.id.indexOf(":") + 1)
  const title = titleOf(node)
  if (isDataKind(node.kind)) {
    // The label the builder kept (a citation's) when it reads clean, else the name part of the ref.
    return title && displayProblems(title).length === 0 && !title.includes(".") ? title : assetDisplayName(ref, node.kind)
  }
  if (unnamedReasonOf(node) != null) return unnamedName(node.kind)
  if (node.kind === "page" && !bare) return `Page: ${title}`
  return capital(assetDisplayName(ref, node.kind, title))
}

/** The map's name line: `nodeName`, a Page by its title alone (its kind line says Page). */
export function mapName(node: NamedNode): string {
  return nameOf(node, true)
}

/** A metadata flag the snapshot may carry (`certified`, `deprecated`), the ported renderer's rule. */
export function metaFlag(meta: Record<string, string> | null | undefined, key: string): boolean {
  const v = meta?.[key]
  return v != null && /^(true|1|yes)$/i.test(`${v}`.trim())
}

export function allNodes(graph: OntologyGraph): OntologyGraphNode[] {
  return [...graph.domains.nodes, ...graph.assets.nodes]
}

/** The top domain a node sits under, or null when it's in no domain. */
export function topDomainOf(graph: OntologyGraph, nodeId: string): OntologyGraphNode | null {
  const byId = new Map(allNodes(graph).map((n) => [n.id, n]))
  let cur = byId.get(nodeId) ?? null
  if (cur == null) return null
  let key: string | null | undefined = cur.kind === "domain" || cur.kind === "sub_domain" ? cur.id : cur.domain_id
  const seen = new Set<string>()
  let top: OntologyGraphNode | null = null
  while (key && !seen.has(key)) {
    seen.add(key)
    cur = byId.get(key) ?? null
    if (cur == null) break
    top = cur
    key = cur.parent_id
  }
  return top
}

// ── Ghosts: missing definitions ──────────────────────────────────────────────

export interface Ghost {
  id: string
  label: string
  domainId: string | null
}

/** A question's missing definitions (observation.missing, reason missing_definition), each once, under its domain. */
export function ghostsOf(detail: QuestionDetail | null, graph: OntologyGraph): Ghost[] {
  if (detail == null) return []
  const domains = new Set(graph.domains.nodes.map((n) => n.id))
  const out = new Map<string, Ghost>()
  for (const r of detail.repeats) {
    for (const m of r.missing) {
      if (m.reason !== "missing_definition") continue
      const label = readableLabel(m.label)
      if (label == null) continue
      const id = `ghost:${label.toLowerCase()}`
      if (!out.has(id)) out.set(id, { id, label, domainId: m.domain_ref && domains.has(m.domain_ref) ? m.domain_ref : null })
    }
  }
  return [...out.values()]
}

/** api 1.78: the builder's node kind for a missing definition, in a question's missing_ids. */
const MISSING_DEFINITION = "missing_definition"

/**
 * The graph with each ghost drawn as a node of kind `ghost` in its domain: the builder's missing_definition nodes
 * (api 1.78), then the question's own missing definitions the map doesn't already hold by name.
 */
export function withGhosts(graph: OntologyGraph, ghosts: readonly Ghost[]): OntologyGraph {
  const built = graph.assets.nodes.some((n) => n.kind === MISSING_DEFINITION)
  if (ghosts.length === 0 && !built) return graph
  const nodes = graph.assets.nodes.map((n) => (n.kind === MISSING_DEFINITION ? { ...n, kind: "ghost" } : n))
  const have = new Set(nodes.map((n) => n.id))
  const named = new Set(nodes.filter((n) => n.kind === "ghost").map((n) => n.label.toLowerCase()))
  const extra = ghosts.filter((g) => !have.has(g.id) && !named.has(g.label.toLowerCase())).map((g): OntologyGraphNode => ({
    id: g.id, label: g.label, kind: "ghost", domain_id: g.domainId, parent_id: g.domainId, parent_name: null, x: 0, y: 0, size: 1,
  }))
  return { ...graph, assets: { ...graph.assets, nodes: [...nodes, ...extra] } }
}

/** The nodes one question touched (its path, its expected sources and its missing definitions): the map's focus. */
export function questionFocus(mapQuestion: MapQuestion | null, ghosts: readonly Ghost[] = []): Set<string> {
  return new Set([...(mapQuestion?.path_ids ?? []), ...(mapQuestion?.missing_ids ?? []), ...ghosts.map((g) => g.id)])
}

/** Only one question's nodes, and the domains above them: the question panel's small map. */
export function questionGraph(graph: OntologyGraph, ids: Iterable<string>): OntologyGraph {
  const keep = new Set(ids)
  const assets = graph.assets.nodes.filter((n) => keep.has(n.id))
  const byId = new Map(graph.domains.nodes.map((n) => [n.id, n]))
  const domains = new Set<string>()
  for (const a of assets) {
    let key = a.domain_id ?? null
    while (key && !domains.has(key)) {
      domains.add(key)
      key = byId.get(key)?.parent_id ?? null
    }
  }
  const domainNodes = graph.domains.nodes.filter((n) => domains.has(n.id))
  return {
    ...graph,
    assets: { nodes: assets, edges: [], truncated: false },
    domains: { nodes: domainNodes, edges: [], truncated: false },
    node_count: assets.length + domainNodes.length,
    edge_count: 0,
  }
}

// ── Replay ───────────────────────────────────────────────────────────────────

const STAGE_OF_EVENT: Readonly<Record<string, RouteStageId>> = { citation: "found_sources", handoff: "routed", sql_table: "queried" }

export interface ReplayStep {
  /** 1-based. */
  index: number
  stage: RouteStageId
  status: RouteStageStatus
  /** The nodes this step reached, in time order. */
  nodeIds: string[]
  /** The step in words, for the Text view. */
  words: string
}

export interface Replay {
  steps: ReplayStep[]
  /** The 1-based step of the first divergence from the golden route; null when none was observed. */
  divergence: number | null
  /** The repeat errored: the replay stops at its error. */
  errored: boolean
  /** Redacted for the caller: every step reads "Hidden". */
  hidden: boolean
  /** The step the replay opens on: the divergence, else the last. */
  start: number
}

/** The repeat the replay follows: the first with a route strip or a path. */
export function replayRepeat(detail: QuestionDetail): ObservationView | null {
  return detail.repeats.find((r) => (r.route?.length ?? 0) > 0 || r.path.length > 0) ?? detail.repeats[0] ?? null
}

function names(ids: readonly string[], byId: ReadonlyMap<string, OntologyGraphNode>): string[] {
  return ids.map((id) => byId.get(id)).filter((n): n is OntologyGraphNode => n != null).map(nodeName)
}

function wordsOf(stage: RouteStage, nodeIds: readonly string[], byId: ReadonlyMap<string, OntologyGraphNode>, repeat: ObservationView,
  missingNames: readonly string[], deprecated: ReadonlySet<string>): string {
  const head = TEXT_STEP[stage.stage]
  const labels = stage.labels.map((l) => readableLabel(l)).filter((l): l is string => l != null)
  switch (stage.stage) {
    case "found_sources": {
      const reached = nodeIds.map((id) => byId.get(id)).filter((n): n is OntologyGraphNode => n != null)
        .map((n) => (deprecated.has(n.id) ? `${nodeName(n)} (deprecated)` : nodeName(n)))
      const shown = reached.length > 0 ? reached : labels
      const expected = missingNames.length > 0 ? `, expected ${missingNames.join(", ")}` : ""
      return shown.length > 0 ? `${head}: ${shown.join(", ")}${expected}` : stage.status === "unknown" ? `${head}: ${NOT_OBSERVED}` : head
    }
    case "routed": {
      const agent = names(nodeIds, byId)[0] ?? labels[0]
      return agent ? routedTo(agent) : stage.status === "unknown" ? `${head}: ${NOT_OBSERVED}` : head
    }
    case "queried": {
      const rows = repeat.query_results?.reduce((n, r) => n + r.row_count, 0)
      if (rows != null && (repeat.query_results?.length ?? 0) > 0) return `${head}: ${rowsWord(rows)}`
      const tables = names(nodeIds, byId)
      return tables.length > 0 ? `${head}: ${tables.join(", ")}` : stage.status === "unknown" ? `${head}: ${NOT_OBSERVED}` : head
    }
    case "answered":
      return stage.status === "ok" || stage.status === "miss" ? `${head}: ${ANSWER_WORD[stage.status]}` : head
    default:
      return head
  }
}

function sourceNodes(ids: readonly string[], byId: ReadonlyMap<string, OntologyGraphNode>): OntologyGraphNode[] {
  return ids.map((id) => byId.get(id))
    .filter((n): n is OntologyGraphNode => n != null && n.kind !== "ghost" && n.kind !== MISSING_DEFINITION)
}

/** A question's expected sources it didn't reach: its missing_ids' nodes, a missing definition (a ghost) left out. */
export function missedNodes(mapQuestion: MapQuestion | null, byId: ReadonlyMap<string, OntologyGraphNode>): OntologyGraphNode[] {
  return sourceNodes(mapQuestion?.missing_ids ?? [], byId)
}

/**
 * The IDs of a question's (or, given one, a conversation turn's) expected sources, reached or not, as the builder
 * stored them (api 1.207, lane MX1: expected_ids). A map an older grade stored has no expected_ids (the key is absent,
 * never an empty list): then only the missed ones are known, and missing_ids stands in, as it did before.
 */
export function expectedSourceIds(mapQuestion: MapQuestion | null, turn?: MapTurn | null): readonly string[] {
  return turn?.expected_ids ?? mapQuestion?.expected_ids ?? mapQuestion?.missing_ids ?? []
}

/** A question's expected sources, reached or not (`expectedSourceIds`), a missing definition (a ghost) left out. */
export function expectedNodes(mapQuestion: MapQuestion | null, byId: ReadonlyMap<string, OntologyGraphNode>,
  turn?: MapTurn | null): OntologyGraphNode[] {
  return sourceNodes(expectedSourceIds(mapQuestion, turn), byId)
}

/** The IDs the map dashes as expected (and draws the golden route to): `expectedNodes` over the drawn graph. */
export function expectedIds(mapQuestion: MapQuestion | null, graph: OntologyGraph, turn?: MapTurn | null): string[] {
  return expectedNodes(mapQuestion, new Map(allNodes(graph).map((n) => [n.id, n])), turn).map((n) => n.id)
}

/**
 * One question's replay: the six stages of its route strip, each with the nodes its path events reached (a citation
 * finds a source, a hand-off routes, a lineage table is queried). An errored repeat stops at the last stage it
 * reached; a path with no events has no steps.
 */
export function replayOf(detail: QuestionDetail, mapQuestion: MapQuestion | null, graph: OntologyGraph): Replay {
  const hidden = detail.redaction != null
  const repeat = replayRepeat(detail)
  const route = repeat?.route ?? []
  if (repeat == null || (route.length === 0 && repeat.path.length === 0)) {
    return { steps: [], divergence: null, errored: false, hidden, start: 0 }
  }
  const byId = new Map(allNodes(graph).map((n) => [n.id, n]))
  const deprecated = new Set([...byId.values()].filter((n) => metaFlag(n.meta, "deprecated")).map((n) => n.id))
  const reached = new Map<RouteStageId, string[]>()
  const seen = new Set<string>()
  for (const e of [...repeat.path].sort((a, b) => a.seq - b.seq)) {
    const stage = STAGE_OF_EVENT[e.kind]
    const id = stage ? nodeIdOf(e.ref) : null
    if (stage == null || id == null || seen.has(id) || !byId.has(id)) continue
    seen.add(id)
    reached.set(stage, [...(reached.get(stage) ?? []), id])
  }
  const missingNames = missedNodes(mapQuestion, byId)
    .map((n) => (metaFlag(n.meta, "certified") ? `${nodeName(n)} (certified)` : nodeName(n)))
  const errored = repeat.status === "error" || repeat.status === "failed" || repeat.path.some((e) => e.kind === "error")
  let stages = route
  if (errored) {
    let last = -1
    stages.forEach((s, i) => { if (s.status !== "unknown" && s.status !== "not_applicable") last = i })
    stages = stages.slice(0, Math.max(last + 1, 1))
  }
  const steps = stages.map((s, i): ReplayStep => {
    const nodeIds = reached.get(s.stage) ?? []
    return {
      index: i + 1, stage: s.stage, status: s.status, nodeIds,
      words: hidden ? `${TEXT_STEP[s.stage]}: ${HIDDEN}` : wordsOf(s, nodeIds, byId, repeat, missingNames, deprecated),
    }
  })
  const missStage = detail.miss_stage ?? route.find((s) => s.status === "miss")?.stage ?? null
  const at = missStage == null ? -1 : steps.findIndex((s) => s.stage === missStage)
  const divergence = at < 0 ? null : at + 1
  if (divergence != null && !hidden) steps[at] = { ...steps[at], words: `${steps[at].words}${FIRST_DIVERGENCE_SUFFIX}` }
  return { steps, divergence, errored, hidden, start: divergence ?? steps.length }
}

/** What the map shows at one replay step: the nodes reached so far, in path order, and the newest. */
export function stepView(replay: Replay | null, mapQuestion: MapQuestion | null, step: number): { reached: string[]; newest: string[] } {
  const path = mapQuestion?.path_ids ?? []
  if (replay == null || replay.steps.length === 0) return { reached: path, newest: [] }
  const upTo = new Set(replay.steps.filter((s) => s.index <= step).flatMap((s) => s.nodeIds))
  // Path nodes no step names (another repeat's) show once the replay reaches its end.
  if (step >= replay.steps.length) for (const id of path) upTo.add(id)
  const ordered = [...path.filter((id) => upTo.has(id)), ...[...upTo].filter((id) => !path.includes(id))]
  const newestStep = [...replay.steps].reverse().find((s) => s.index <= step && s.nodeIds.length > 0)
  return { reached: ordered, newest: newestStep?.nodeIds ?? [] }
}

// ── Route flow ───────────────────────────────────────────────────────────────

export type DomainBand = string
export type RouteBand = "on" | "off" | "route_unknown" | "na" | "held"
export type OutcomeBand = "right" | "wrong" | "na" | "held"

export interface Band {
  key: string
  label: string
  questionIds: string[]
}

export interface BandPair {
  from: string
  to: string
  count: number
}

export interface RouteFlow {
  total: number
  evaluable: number
  domain: Band[]
  route: Band[]
  outcome: Band[]
  domainToRoute: BandPair[]
  routeToOutcome: BandPair[]
  hotspot: { name: string; wrong: number; touched: number } | null
  off: { wrong: number; total: number }
  on: { wrong: number; total: number }
}

const ROUTE_CHECK = "route_match"

function routeOf(q: QuestionResult): "on" | "off" | "route_unknown" {
  const check = q.checks.find((c) => c.check_id === ROUTE_CHECK)
  if (check?.outcome === "pass") return "on"
  if (check?.outcome === "fail") return "off"
  return "route_unknown"
}

/**
 * The Route flow: every question of the run in one band of each column, so each column sums to the
 * run's questions. Domain is the top domain of the first asset its path reached (else one it missed); Route is its
 * route check; Outcome its answer check. Held out and not evaluable are their own bands in every column.
 */
export function routeFlowOf(questions: readonly QuestionResult[], map: RunMap, opts: { stopped: boolean; heldOut?: ReadonlySet<string> }): RouteFlow {
  const heldOut = opts.heldOut ?? new Set<string>()
  const byQuestion = new Map(map.questions.map((q) => [q.question_id, q]))
  const domainName = new Map<string, string>()
  const rows = questions.map((q) => {
    const state = answerStateOf(q, opts.stopped)
    const mq = byQuestion.get(q.question_id)
    // api 1.78: the map says which questions are held out (the stored item's holdout); a passed set adds to it.
    const held = heldOut.has(q.question_id) || mq?.held_out === true
    const na = state === "not_evaluable" || state === "not_asked"
    let domain: string = "no_domain"
    for (const id of [...(mq?.path_ids ?? []), ...(mq?.missing_ids ?? [])]) {
      const top = topDomainOf(map.graph, id)
      if (top) {
        domain = top.id
        domainName.set(top.id, nodeName(top))
        break
      }
    }
    const route: RouteBand = held ? "held" : na ? "na" : routeOf(q)
    const outcome: OutcomeBand = held ? "held" : na ? "na" : state === "right" ? "right" : "wrong"
    return { id: q.question_id, domain: held ? "held" : na ? "na" : domain, route, outcome, mq }
  })
  const label = (key: string) => (BAND as Record<string, string>)[key] ?? domainName.get(key) ?? UNGROUPED
  const column = (pick: (r: (typeof rows)[number]) => string, order: readonly string[]): Band[] => {
    const groups = new Map<string, string[]>()
    for (const r of rows) groups.set(pick(r), [...(groups.get(pick(r)) ?? []), r.id])
    const keys = [...groups.keys()].sort((a, b) => {
      const ia = order.indexOf(a), ib = order.indexOf(b)
      if (ia >= 0 || ib >= 0) return (ia < 0 ? -1 : ia) - (ib < 0 ? -1 : ib) || 0
      return (groups.get(b)!.length - groups.get(a)!.length) || label(a).localeCompare(label(b))
    })
    return keys.map((key) => ({ key, label: label(key), questionIds: groups.get(key)! }))
  }
  // Named domains first by size, then no domain, not evaluable and held out.
  const domainOrder = ["no_domain", "na", "held"]
  const domain = column((r) => r.domain, domainOrder).sort((a, b) => {
    const ia = domainOrder.indexOf(a.key), ib = domainOrder.indexOf(b.key)
    if (ia < 0 && ib < 0) return b.questionIds.length - a.questionIds.length || a.label.localeCompare(b.label)
    return (ia < 0 ? -1 : ia) - (ib < 0 ? -1 : ib)
  })
  const route = column((r) => r.route, ["on", "off", "route_unknown", "na", "held"])
  const outcome = column((r) => r.outcome, ["right", "wrong", "na", "held"])
  const pairs = (a: (r: (typeof rows)[number]) => string, b: (r: (typeof rows)[number]) => string): BandPair[] => {
    const m = new Map<string, BandPair>()
    for (const r of rows) {
      const k = `${a(r)}|${b(r)}`
      const p = m.get(k) ?? { from: label(a(r)), to: label(b(r)), count: 0 }
      p.count += 1
      m.set(k, p)
    }
    return [...m.values()]
  }
  const scored = rows.filter((r) => r.outcome === "right" || r.outcome === "wrong")
  const tally = (band: RouteBand) => {
    const inBand = scored.filter((r) => r.route === band)
    return { wrong: inBand.filter((r) => r.outcome === "wrong").length, total: inBand.length }
  }
  // Where most wrong answers pass: the asset the most wrong answers' paths reached.
  const touched = new Map<string, { wrong: number; touched: number }>()
  for (const r of scored) {
    for (const id of new Set(r.mq?.path_ids ?? [])) {
      const t = touched.get(id) ?? { wrong: 0, touched: 0 }
      t.touched += 1
      if (r.outcome === "wrong") t.wrong += 1
      touched.set(id, t)
    }
  }
  const byId = new Map(allNodes(map.graph).map((n) => [n.id, n]))
  let best: { id: string; wrong: number; touched: number } | null = null
  for (const [id, t] of touched) {
    if (t.wrong === 0) continue
    if (best == null || t.wrong > best.wrong || (t.wrong === best.wrong && t.wrong / t.touched > best.wrong / best.touched)) best = { id, ...t }
  }
  const hotNode = best ? byId.get(best.id) : null
  return {
    total: rows.length,
    evaluable: scored.length,
    domain, route, outcome,
    domainToRoute: pairs((r) => r.domain, (r) => r.route),
    routeToOutcome: pairs((r) => r.route, (r) => r.outcome),
    hotspot: best && hotNode ? { name: nodeName(hotNode), wrong: best.wrong, touched: best.touched } : null,
    off: tally("off"),
    on: tally("on"),
  }
}

/** The question the replay opens on: the first wrong one with a path, else the first with a path, else the first. */
export function defaultReplayQuestion(questions: readonly QuestionResult[], map: RunMap, stopped: boolean): string | null {
  const withPath = new Set(map.questions.filter((q) => q.path_ids.length > 0 || q.missing_ids.length > 0).map((q) => q.question_id))
  const readable = questions.filter((q) => q.redaction == null)
  return readable.find((q) => withPath.has(q.question_id) && answerStateOf(q, stopped) === "wrong")?.question_id
    ?? readable.find((q) => withPath.has(q.question_id))?.question_id
    ?? questions.find((q) => withPath.has(q.question_id))?.question_id
    ?? questions[0]?.question_id
    ?? null
}

/** Nodes only redacted questions touched: drawn as unlabelled grey dots. */
export function hiddenNodesOf(questions: readonly QuestionResult[], map: RunMap): Set<string> {
  const redacted = new Set(questions.filter((q) => q.redaction != null).map((q) => q.question_id))
  if (redacted.size === 0) return new Set()
  const readable = new Set<string>()
  const touchedByRedacted = new Set<string>()
  for (const q of map.questions) {
    const ids = [...q.path_ids, ...q.missing_ids]
    for (const id of ids) (redacted.has(q.question_id) ? touchedByRedacted : readable).add(id)
  }
  return new Set([...touchedByRedacted].filter((id) => !readable.has(id)))
}
