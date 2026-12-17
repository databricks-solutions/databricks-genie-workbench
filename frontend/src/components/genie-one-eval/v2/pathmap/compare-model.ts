/**
 * CM-5 (a): Compare, the question panel's third view. Two graphs side by side, what happened (the observed path) and what
 * should have happened (the expected sources and route), in the one layer order (map-layers.ts). Every row is a line of
 * the answer inventory (api InventoryRow): the grade, the check and the reason are the row's own, so Compare
 * is a second drawing of the same rows the inventory shows, never a second source. A source row's grade is the one
 * the Sources block shows: sourceFactOf, on the repeat's own sources lists. An expected source the rule lists
 * missing is always a row, even with no inventory line for it. A snippet is never judged: it is listed
 * with its description and its text. Pure: no fetch, no state.
 *
 * Grades (ADR-116 section 4): matched; failed (used, and a check behind it failed); missing (expected, not used); held out
 * (expected, the question is held out, so not counted); extra in scope, extra out of scope (used, not expected: a
 * finding, or a cause when the question misses), extra (its scope isn't known); not checked. "Wrong order" is judged
 * against the layer order only: a matched row reached before a layer that comes earlier in it. Domains and sub-domains
 * are placed by the run's map; without it they are reported as not placed.
 */
import { refNameKey } from "@/lib/genie-one-eval-display"
import type { InventoryLine, InventoryRow, ObservationView, OntologyGraph, PathEvent, QuestionDetail, SourceItem } from "@/types"
import { MAP_BANDS, bandOf, layerOfLine } from "./map-layers"
import type { MapLayer } from "./map-layers"
import { allNodes, nodeIdOf, nodeIdOfLine, nodeName } from "./pathmap-model"
import { agentSourceFact, cleanName, nameWords, pathReadOf, repeatSourcesOf, snippetKey, sourceFactOf, sourceWordsOf } from "../questions/source-words"
import type { SourceFact, SourceWords } from "../questions/source-words"

export type CompareGrade = "matched" | "failed" | "missing" | "held_out" | "extra_in" | "extra_out" | "extra" | "not_checked"

/** One node on one side of a row. A domain or sub-domain side has no line. */
export interface CompareSide {
  key: string
  label: string
  line: InventoryLine | null
  /** The step in the observed path (seq), when the path has an event for it; null on the expected side. */
  seq: number | null
  /** The path event's time, when it has one. */
  at: string | null
  /** The path event's kind (step, citation, handoff, sql_table, tool_call ...), when it has one. */
  pathKind: string | null
  /** hidden or denied: the evaluation identity can't read it, shown in words. */
  unreadable: boolean
}

export interface CompareRow {
  key: string
  /** The row's band in MAP_BANDS (0 is Domains); the band count for an other row. */
  band: number
  layer: MapLayer | null
  expected: CompareSide | null
  observed: CompareSide | null
  grade: CompareGrade
  /** A matched row reached before a layer that comes earlier in the order. */
  wrongOrder: boolean
  checkId: string | null
  reason: string | null
  /** The question is held out: its differences are shown, and not counted against the answer. */
  heldOut: boolean
  /** The evidence about a source, or null for a line graded by its own inventory check. */
  fact: SourceFact | null
}

export interface CompareSnippet {
  key: string
  /** The snippet's description, when its citation names it. */
  title: string | null
  /** The text Genie One cited; null when the record holds none. */
  text: string | null
  /** The path step it was cited at, when the path has one. */
  seq: number | null
}

export interface CompareModel {
  rows: CompareRow[]
  snippets: CompareSnippet[]
  /** Whether the run's map placed the assets (domains and sub-domains are drawn only then). */
  placed: boolean
  /** Whether the answer's observed path had any MCP or skill step (none is recorded until the gateway join). */
  observedTools: boolean
  /** Whether the question names any MCP server or skill it expects (none can, until its expected tools are in the inventory). */
  expectedTools: boolean
}

/** Where a graph asset sits: its domain, and its sub-domain when its parent is one. */
export interface Placed {
  domain: { id: string; label: string } | null
  sub: { id: string; label: string } | null
}

const DOMAIN_BAND = 0
const SUB_BAND = 1
/** The band of MCP servers and skills: no expected one is named, and no observed one is recorded, until they are. */
export const TOOL_BAND = MAP_BANDS.findIndex((b) => (b.layers as readonly string[]).includes("mcp_server"))
/** The layers whose rows are sources: a fact is graded for each expected one. */
const SOURCE_LAYERS: ReadonlySet<MapLayer> = new Set<MapLayer>(["genie_agent", "dashboard", "page", "table", "view", "metric_view"])
/** An expected source's layer, for the sources the rule lists missing (each is always drawn). */
const LAYER_OF_SOURCE: Readonly<Partial<Record<SourceItem["kind"], MapLayer>>> = {
  agent: "genie_agent", table_or_metric_view: "table", page: "page", dashboard: "dashboard", mcp_server: "mcp_server", skill: "skill",
}
const TOOL_LABEL = "an MCP server"

/** Each asset of the run's graph, placed under its domain and sub-domain. Null for no graph (the map isn't built). */
export function placementOf(graph: OntologyGraph | null): Map<string, Placed> | null {
  if (graph == null) return null
  const byId = new Map(allNodes(graph).map((n) => [n.id, n] as const))
  const out = new Map<string, Placed>()
  for (const asset of graph.assets.nodes) {
    const domain = asset.domain_id ? byId.get(asset.domain_id) : undefined
    const parent = asset.parent_id ? byId.get(asset.parent_id) : undefined
    out.set(asset.id, {
      domain: domain ? { id: domain.id, label: nodeName(domain) } : null,
      sub: parent && parent.kind === "sub_domain" ? { id: parent.id, label: nodeName(parent) } : null,
    })
  }
  return out
}

/** The path event for one observed line: the first event of its node (or its ref), in path order. */
function eventOf(path: readonly PathEvent[], line: InventoryLine): PathEvent | null {
  const id = nodeIdOfLine(line) // MX1b: the one key rule, a bare ref by its line's kind
  return path.find((e) => e.ref != null && (e.ref === line.ref || (id != null && nodeIdOf(e.ref) === id))) ?? null
}

/** The kind a line's name is read by (assetWords's kinds): a read's asset kind, an agent, a page; null for the rest. */
function kindOfLine(line: InventoryLine): string | null {
  switch (line.kind) {
    case "read": return line.asset_kind ?? "table_or_metric_view"
    case "agent": return "agent"
    case "page": return "page"
    default: return null
  }
}

function sideOf(line: InventoryLine, path: readonly PathEvent[], words: SourceWords, graphNames: ReadonlyMap<string, string>): CompareSide {
  const event = eventOf(path, line)
  const id = nodeIdOfLine(line)
  const named = cleanName(id != null ? graphNames.get(id) : undefined)
  // Never an ID as a label: a name the question or the graph gives, else the asset's name by its kind, else its kind alone.
  const label = named
    ?? (line.kind === "tool" ? cleanName(line.ref) ?? TOOL_LABEL
      : line.ref != null ? nameWords(line.ref, kindOfLine(line), words) : cleanName(event?.label) ?? "an asset")
  return {
    key: id ?? line.ref ?? `${line.kind}:${label}`,
    label,
    line,
    seq: event?.seq ?? null,
    at: event?.at ?? null,
    pathKind: event?.kind ?? null,
    unreadable: line.readable === "hidden" || line.readable === "denied",
  }
}

/** The observed side of a source the path reads and the answer didn't cite: the read's step, with no line of its own. */
function pathSideOf(event: PathEvent, words: SourceWords): CompareSide {
  const ref = event.ref ?? ""
  return {
    key: `path:${refNameKey(ref)}`, label: nameWords(ref, event.kind === "handoff" ? "agent" : "table_or_metric_view", words),
    line: null, seq: event.seq, at: event.at, pathKind: event.kind, unreadable: false,
  }
}

function gradeOf(row: InventoryRow, heldOut: boolean): CompareGrade {
  if (row.grade === "matched") return "matched"
  if (row.grade === "missing") {
    if (row.expected != null && row.observed != null) return "failed"
    return heldOut ? "held_out" : "missing"
  }
  if (row.grade === "extra") {
    const scope = row.observed?.scope
    return scope === "out" ? "extra_out" : scope === "in" ? "extra_in" : "extra"
  }
  return "not_checked"
}

/** The side-by-side model of one repeat: the question's observation and its detail. */
export function compareOf(observation: ObservationView | null, detail: QuestionDetail, graph: OntologyGraph | null): CompareModel {
  const path = observation?.path ?? []
  const words = sourceWordsOf(detail, observation)
  const graphNames = new Map(graph == null ? [] : allNodes(graph).map((n) => [n.id, nodeName(n)] as const))
  // The repeat's own sources lists (api 1.96): the one rule's verdict on each expected source, read by every source row.
  const sameTurn = (detail.sources?.turn ?? null) === (observation?.turn ?? null)
  const repeat = sameTurn ? repeatSourcesOf(detail.sources, observation?.repeat) : null
  const missing = new Set((repeat?.missing ?? []).map((m) => refNameKey(m.ref)))
  const heldOut = detail.held_out === true
  const rows: CompareRow[] = []
  const snippets: CompareSnippet[] = []
  let observedTools = false
  let expectedTools = false
  let index = 0
  for (const row of observation?.inventory ?? []) {
    index += 1
    if (row.kind === "snippet") {
      const line = row.observed ?? row.expected
      if (line == null) continue
      const event = eventOf(path, line)
      // Shown with its description and its text, never its source anchor; never judged.
      const shown = words.snippets.get(snippetKey(line.ref ?? ""))
      snippets.push({ key: `snippet:${index}`, title: shown?.title ?? null, text: shown?.text ?? null, seq: event?.seq ?? null })
      continue
    }
    const layer = (row.expected && layerOfLine(row.expected)) || (row.observed && layerOfLine(row.observed)) || null
    if (layer == null) continue
    const band = bandOf(layer)
    if (band === TOOL_BAND) {
      if (row.observed != null) observedTools = true
      if (row.expected != null) expectedTools = true
    }
    const expected = row.expected ? sideOf(row.expected, path, words, graphNames) : null
    let observed = row.observed ? sideOf(row.observed, path, words, graphNames) : null
    let grade = gradeOf(row, heldOut)
    let fact: SourceFact | null = null
    if (SOURCE_LAYERS.has(layer) && row.expected?.ref != null) {
      const ref = row.expected.ref
      if (layer === "genie_agent" && detail.sources != null) {
        // An unpaired agent line doesn't fail the source check. Preserve a distinct
        // route or relay grade; a citation is never evidence of a handoff.
        const source = agentSourceFact(ref, repeat, path)
        if (row.check_id == null || source === "read_not_cited" || source === "not_used") fact = source
      } else {
        // Keep an explicit miss. Never paint a separate failed inventory check as a match.
        const absent = repeat != null ? missing.has(refNameKey(ref)) : observed == null
        if (absent || row.grade !== "missing") fact = sourceFactOf(ref, absent, path)
      }
      if (fact === "unconfirmed") grade = "not_checked"
      else if (fact === "cited" || fact === "via_table") grade = "matched"
      else if (fact != null) grade = heldOut ? "held_out" : "missing"
      const event = fact === "read_not_cited" ? pathReadOf(ref, path) : null
      if (observed == null && event != null) observed = pathSideOf(event, words)
    }
    rows.push({
      key: `row:${index}`, band, layer, expected, observed,
      grade, wrongOrder: false,
      checkId: row.check_id, reason: row.reason, heldOut, fact,
    })
  }
  // An expected source the rule lists missing is a row whatever the inventory holds, so a missed table is drawn.
  const have = new Set(rows.flatMap((r) => (r.fact != null && r.expected?.line?.ref != null ? [refNameKey(r.expected.line.ref)] : [])))
  for (const item of repeat?.missing ?? []) {
    const layer = LAYER_OF_SOURCE[item.kind]
    const key = refNameKey(item.ref)
    if (layer == null || have.has(key)) continue
    have.add(key)
    index += 1
    const readEvent = pathReadOf(item.ref, path)
    rows.push({
      key: `row:${index}`, band: bandOf(layer), layer,
      expected: { key: `expected:${key}`, label: nameWords(item.ref, item.kind, words), line: null, seq: null, at: null, pathKind: null, unreadable: false },
      observed: readEvent != null ? pathSideOf(readEvent, words) : null,
      grade: heldOut ? "held_out" : "missing", wrongOrder: false, checkId: null, reason: null, heldOut,
      fact: sourceFactOf(item.ref, true, path),
    })
  }
  markWrongOrder(rows)
  const placement = placementOf(graph)
  if (placement != null) rows.unshift(...placedRows(rows, placement, heldOut))
  return { rows, snippets, placed: placement != null, observedTools, expectedTools }
}

/** A matched row reached in the observed path before a layer that comes earlier in the order is wrong, by the layers. */
function markWrongOrder(rows: CompareRow[]): void {
  const matched = rows.filter((r) => r.grade === "matched" && r.observed?.seq != null)
    .sort((a, b) => (a.observed!.seq ?? 0) - (b.observed!.seq ?? 0))
  let deepest = -1
  for (const row of matched) {
    if (row.band < deepest) row.wrongOrder = true
    deepest = Math.max(deepest, row.band)
  }
}

/** The domain and sub-domain rows, from the placed assets the rows name (each side's own), in the bands above the rest. */
function placedRows(rows: readonly CompareRow[], placement: ReadonlyMap<string, Placed>, heldOut: boolean): CompareRow[] {
  const sideMap = (side: "expected" | "observed", pick: (p: Placed) => { id: string; label: string } | null) => {
    const out = new Map<string, { id: string; label: string }>()
    for (const r of rows) {
      const s = r[side]
      const found = s ? placement.get(s.key) : undefined
      const hit = found ? pick(found) : null
      if (hit) out.set(hit.id, hit)
    }
    return out
  }
  const build = (band: number, pick: (p: Placed) => { id: string; label: string } | null, prefix: string, layer: MapLayer): CompareRow[] => {
    const exp = sideMap("expected", pick)
    const obs = sideMap("observed", pick)
    const ids = [...new Set([...exp.keys(), ...obs.keys()])].sort()
    return ids.map((id) => {
      const e = exp.get(id) ?? null
      const o = obs.get(id) ?? null
      const side = (hit: { id: string; label: string }): CompareSide => ({ key: `${prefix}:${hit.id}`, label: hit.label, line: null, seq: null, at: null, pathKind: null, unreadable: false })
      const grade: CompareGrade = e && o ? "matched" : e ? (heldOut ? "held_out" : "missing") : "extra"
      return {
        key: `${prefix}:${id}`, band, layer,
        expected: e ? side(e) : null, observed: o ? side(o) : null,
        grade, wrongOrder: false, checkId: null, reason: null, heldOut, fact: null,
      }
    })
  }
  return [
    ...build(DOMAIN_BAND, (p) => p.domain, "domain", "domain"),
    ...build(SUB_BAND, (p) => p.sub, "sub_domain", "sub_domain"),
  ]
}
