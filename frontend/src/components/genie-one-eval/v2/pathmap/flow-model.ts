/**
 * The flow's model and its words. One FlowModel is drawn by PathFlow, whichever screen it is on: Compare builds it
 * from one repeat's inventory (flowOfCompare), and the run's Path map tab builds it from a question's replay or from the
 * whole run (flowOfRun). Columns are the question, the layer bands in CM-1's order, and the answer; a node's column is
 * its layer's. Words come from the one fact (wordOf) for Compare, and from the grade's word on the map.
 */
import type { MapQuestion, ObservationView, OntologyGraph, OntologyGraphNode } from "@/types"
import { SOURCE_FACT_WORDS } from "../questions/source-words"
import { GRADE_WORD } from "./compare-copy"
import type { CompareGrade, CompareModel, CompareRow } from "./compare-model"
import { bandOf, layerOfNode } from "./map-layers"
import { LADDER_NO_DOMAIN, ladderHoldsExpected, ladderHoldsSteps } from "./ladder-copy"
import { allNodes, isGhostKind, metaFlag, nodeIdOfLine, nodeName } from "./pathmap-model"
import { MAP_WORDS } from "./pathmap-copy"

export const FLOW_QUESTION = "Question"
export const FLOW_ANSWER = "Answer"
export const FLOW_HAPPENED = "What happened"
export const FLOW_SHOULD = "What should have happened"
export const FLOW_DIVERGES = "First divergence"
export const FLOW_NO_DOMAIN = "No domain"
/** A container narrower than this (its own width, in px) lays the layers out top to bottom; at or above, left to right. */
export const FLOW_NARROW_BELOW = 640
/** Whole run: a node's count of the questions that touched it (observed) or expected it (expected). */
export const flowTouchedWords = (n: number) => (n === 1 ? "1 question" : `${n} questions`)

/** The grade's look: a shape and a border, never colour alone (the word and the mark say it too). */
const RED = { borderColor: "var(--danger-foreground)" } as const
export const SHAPE: Readonly<Record<CompareGrade, { cls: string; style?: { borderColor: string } }>> = {
  matched: { cls: "border-solid" },
  failed: { cls: "border-solid", style: RED },
  missing: { cls: "border-dashed bg-transparent" },
  held_out: { cls: "border-dashed bg-transparent italic" },
  extra_in: { cls: "border-solid bg-[var(--bg-sunken,var(--bg-elevated))] text-secondary" },
  extra_out: { cls: "border-2", style: RED },
  extra: { cls: "border-dotted" },
  not_checked: { cls: "border-dotted text-muted" },
}

/** Both sides use the shared source wording when available, otherwise the grade's word. */
export function wordOf(row: CompareRow): string {
  return row.fact != null ? SOURCE_FACT_WORDS[row.fact] : GRADE_WORD[row.grade]
}

/** The column a row sits in: 0 is the question, 1 to the band count are the bands, the last is the answer. */
export const columnOf = (row: CompareRow): number => row.band + 1

/** The first column a miss, a failed check or an extra out of scope reached, in the layer order; null when none did. */
export function firstDivergence(rows: readonly CompareRow[]): number | null {
  const bands = rows.filter((r) => r.grade === "missing" || r.grade === "failed" || r.grade === "extra_out").map((r) => r.band)
  return bands.length === 0 ? null : Math.min(...bands) + 1
}

/** The first column a flow's miss, failed check or extra out of scope reached (both rows); null when none did. */
export function divergenceOf(nodes: readonly { column: number; grade: CompareGrade }[]): number | null {
  const cols = nodes.filter((n) => n.grade === "missing" || n.grade === "failed" || n.grade === "extra_out").map((n) => n.column)
  return cols.length === 0 ? null : Math.min(...cols)
}

/** One node of the flow: a column, its words, and its step in the observed path (null on the expected row). */
export interface FlowNode {
  key: string
  label: string
  column: number
  grade: CompareGrade
  word: string
  step: number | null
  /** Whole run only: the questions that touched (observed) or expected (expected) the node; shades it. */
  touched: number
  wrongOrder: boolean
  /** The run map's node ID, when the node is a map node (a Compare row has none). */
  id?: string | null
  /** The map's marks: deprecated or certified in Unity Catalog, and drawn quiet (outside the question in focus). */
  deprecated?: boolean
  certified?: boolean
  quiet?: boolean
  /** The newest step's node (the replay's latest). */
  newest?: boolean
  /** Redacted for this viewer: drawn as "Hidden", never by name. */
  hidden?: boolean
  /** A missing definition the question expected: drawn as a ghost in the expected row, never as a route source. */
  ghost?: boolean
  /** The graph node's kind (a map node only), for the words that name it. */
  kind?: string
  /**
   * What the node sits in, top down, as the graph says (its parent chain: domain, sub-domain, then any asset
   * parent), e.g. "Finance › Revenue"; "Not in a domain" for an asset no domain holds; null where nothing is known.
   */
  within?: string | null
  /** A domain, a sub-domain or the "Not in a domain" entry drawn for the path's assets, not a step of its own. */
  context?: boolean
  /** The "Not in a domain" entry, which holds the path's assets no domain holds. */
  noDomain?: boolean
}

export interface FlowModel {
  observed: FlowNode[]
  expected: FlowNode[]
  /** Whether the run's map placed the assets (the Domain column is drawn only then). */
  placed: boolean
  /** Whole run: nodes shade by `touched`, and no edges are drawn (there is no one path). */
  shaded: boolean
}

/** Compare's flow: one repeat's rows, keyed `row.key|o` and `row.key|e` (the note's own keys). */
export function flowOfCompare(model: CompareModel): FlowModel {
  const observed: FlowNode[] = []
  const expected: FlowNode[] = []
  for (const row of model.rows) {
    const base = { column: columnOf(row), grade: row.grade, word: wordOf(row), touched: 0, wrongOrder: row.wrongOrder }
    if (row.observed) observed.push({ ...base, key: `${row.key}|o`, label: row.observed.label, step: row.observed.seq })
    if (row.expected) expected.push({ ...base, key: `${row.key}|e`, label: row.expected.label, step: null })
  }
  return { observed, expected, placed: model.placed, shaded: false }
}

/** The column of a graph node: its layer's band, plus one; null for a node no layer places (a snippet, a ghost). */
function columnOfNode(node: OntologyGraphNode): number | null {
  const band = bandOf(layerOfNode(node))
  return band < 0 ? null : band + 1
}

export interface RunFlowInput {
  graph: OntologyGraph
  /** The question in focus (its reached and expected nodes); null for a question with no map entry. */
  mapQuestion: MapQuestion | null
  /** The nodes reached so far, in the path's order (the replay's step). */
  reached: readonly string[]
  /** The newest step's nodes (the replay's latest). */
  newest: readonly string[]
  /** The expected route's node ids (expectedIds). */
  expected: readonly string[]
  /** Nodes whose redacted names read "Hidden" for this viewer. */
  hidden: ReadonlySet<string>
  /** The nodes in focus (the question's own); the others are drawn quiet. Null drops the focus (whole run). */
  focus: ReadonlySet<string> | null
  /** Whole run: every question's touches, shaded, instead of one question's path. */
  wholeRun: boolean
  /** Whole run: all the run's questions (for the expected row's counts). */
  questions: readonly MapQuestion[]
  /**
   * The question's repeats (its detail), whose answer inventories grade each asset the answer used: the grader's
   * own in-or-out-of-scope word for a reached node the question didn't expect. Absent while the detail loads.
   */
  repeats?: readonly ObservationView[] | null
  /**
   * Whether the run's domains were read (the map's reason isn't domains_unreadable). Absent: a run whose graph
   * holds any domain. Placed, an asset no domain holds sits under "Not in a domain" on the Domains rung.
   */
  placed?: boolean
  /** More missing definitions to draw as ghosts (a question detail's own), beside missing_ids' ghost nodes. */
  ghosts?: readonly string[]
}

const GRADE_RANK: readonly CompareGrade[] = ["matched", "extra_out", "extra_in"]

/**
 * Each asset the question's repeats used, by node ID, with the grade its inventory line gave it: matched, or extra
 * in or out of scope (the observed line's scope, as Compare reads it). An extra line whose scope isn't known gives no
 * grade, nor does a line with no node. Over the repeats, matched wins, then out of scope, then in.
 */
export function inventoryGrades(repeats: readonly ObservationView[] | null | undefined): Map<string, CompareGrade> {
  const out = new Map<string, CompareGrade>()
  for (const repeat of repeats ?? []) {
    for (const row of repeat.inventory ?? []) {
      const id = nodeIdOfLine(row.observed) // MX1b: a bare ref keyed by its line's kind, as the map's node IDs are
      if (id == null) continue
      const scope = row.observed?.scope
      const grade: CompareGrade | null = row.grade === "matched" ? "matched"
        : row.grade === "extra" ? (scope === "out" ? "extra_out" : scope === "in" ? "extra_in" : null) : null
      if (grade == null) continue
      const had = out.get(id)
      if (had == null || GRADE_RANK.indexOf(grade) < GRADE_RANK.indexOf(had)) out.set(id, grade)
    }
  }
  return out
}

const HIDDEN_LABEL = "Hidden"

/** The run's flow: one question's path and route, or the whole run shaded by the questions that touched each node. */
export function flowOfRun(input: RunFlowInput): FlowModel {
  const byId = new Map(allNodes(input.graph).map((n) => [n.id, n] as const))
  const hiddenNode = (node: OntologyGraphNode) => input.hidden.has(node.id)
  // A name reads with its marks as the map draws them: deprecated ⚠, certified ✓; a hidden name reads "Hidden".
  const labelOf = (node: OntologyGraphNode) => (hiddenNode(node) ? HIDDEN_LABEL
    : `${nodeName(node)}${metaFlag(node.meta, "deprecated") ? " ⚠" : ""}${metaFlag(node.meta, "certified") ? " ✓" : ""}`)
  const marks = (node: OntologyGraphNode) => ({
    id: node.id,
    kind: node.kind,
    deprecated: metaFlag(node.meta, "deprecated"),
    certified: metaFlag(node.meta, "certified"),
    quiet: input.focus != null && !input.focus.has(node.id),
    hidden: hiddenNode(node),
  })
  const placed = input.placed ?? (input.graph.domains.nodes.length > 0 || input.graph.assets.nodes.some((n) => n.domain_id))
  if (input.wholeRun) {
    const count = (id: string) => input.questions.filter((q) => q.path_ids.includes(id)).length
    // The questions that expected it (expected_ids); an older map, without them, counts the ones that touched it.
    const expectCount = (id: string) => input.questions.filter((q) => (q.expected_ids
      ? q.expected_ids.includes(id) : q.path_ids.includes(id) || q.missing_ids.includes(id))).length
    const observed: FlowNode[] = []
    const expected: FlowNode[] = []
    for (const node of allNodes(input.graph)) {
      const column = columnOfNode(node)
      if (column == null) continue
      const touched = Math.max(node.size ?? 0, count(node.id))
      const base = { label: labelOf(node), column, grade: "matched" as const, step: null, wrongOrder: false, ...marks(node) }
      if (touched > 0) observed.push({ ...base, key: `${node.id}|o`, word: flowTouchedWords(touched), touched, quiet: false })
      const expecting = expectCount(node.id)
      if (expecting > 0) expected.push({ ...base, key: `${node.id}|e`, word: flowTouchedWords(expecting), touched: expecting, quiet: false })
    }
    return { observed, expected, placed, shaded: true }
  }
  const expectedSet = new Set(input.expected)
  const reachedSet = new Set(input.reached)
  const newestSet = new Set(input.newest)
  const graded = inventoryGrades(input.repeats)
  const observed: FlowNode[] = []
  input.reached.forEach((id, i) => {
    const node = byId.get(id)
    const column = node ? columnOfNode(node) : null
    if (node == null || column == null) return
    // An expected source reached is matched; one the question didn't expect takes the grader's word (its inventory
    // line: matched, or extra in or out of scope). Only with neither is it extra, scope not known.
    const grade: CompareGrade = expectedSet.has(id) ? "matched" : graded.get(id) ?? "extra"
    observed.push({ key: `${id}|o`, label: labelOf(node), column, grade, word: GRADE_WORD[grade], step: i + 1, touched: 0, wrongOrder: false,
      ...marks(node), newest: newestSet.has(id) })
  })
  const expected: FlowNode[] = []
  for (const id of input.expected) {
    const node = byId.get(id)
    const column = node ? columnOfNode(node) : null
    if (node == null || column == null) continue
    const grade: CompareGrade = reachedSet.has(id) ? "matched" : "missing"
    expected.push({ key: `${id}|e`, label: labelOf(node), column, grade, word: GRADE_WORD[grade], step: null, touched: 0, wrongOrder: false, ...marks(node) })
  }
  // A missing definition the question expected is a ghost in the expected row, in the tables band where a definition is missing.
  const ghostColumn = bandOf("table") + 1
  for (const id of new Set([...(input.mapQuestion?.missing_ids ?? []), ...(input.ghosts ?? [])])) {
    const node = byId.get(id)
    if (node == null || !isGhostKind(node.kind)) continue
    expected.push({ key: `${id}|e`, label: `"${nodeName(node)}"`, column: ghostColumn, grade: "missing", word: MAP_WORDS.noDefinition,
      step: null, touched: 0, wrongOrder: false, ghost: true, ...marks(node) })
  }
  // A node's parent chain, top down, as the graph says: its parent (else its domain), then that one's, and on.
  const chainOf = (node: OntologyGraphNode): OntologyGraphNode[] => {
    const out: OntologyGraphNode[] = []
    const seen = new Set([node.id])
    let cur = node
    for (;;) {
      const key = cur.parent_id ?? (cur.domain_id !== cur.id ? cur.domain_id : null)
      const next = key && !seen.has(key) ? byId.get(key) : undefined
      if (next == null) break
      seen.add(next.id)
      out.unshift(next)
      cur = next
    }
    return out
  }
  const withinOf = (node: OntologyGraphNode): string | null => {
    const chain = chainOf(node)
    if (chain.length > 0) return chain.map(labelOf).join(" › ")
    return placed && !isDomainNode(node) ? LADDER_NO_DOMAIN : null
  }
  for (const n of [...observed, ...expected]) {
    const node = n.id ? byId.get(n.id) : undefined
    if (node) n.within = withinOf(node)
  }
  // The domains and sub-domains the path's assets sit in, each on its own rung (never a box around them), saying the
  // steps (or the expected sources) it holds. With the domains read, the assets no domain holds sit under "Not in a domain".
  const domainsOf = (nodes: readonly FlowNode[], side: "o" | "e") => {
    const held = new Map<string, { dom: OntologyGraphNode; column: number; members: FlowNode[] }>()
    const none: FlowNode[] = []
    for (const n of nodes) {
      const asset = n.id ? byId.get(n.id) : undefined
      if (asset == null) continue
      const domains = chainOf(asset).filter(isDomainNode)
      if (domains.length === 0 && placed && !n.ghost) none.push(n)
      for (const dom of domains) {
        const column = columnOfNode(dom)
        if (column == null) continue
        if (!held.has(dom.id)) held.set(dom.id, { dom, column, members: [] })
        held.get(dom.id)!.members.push(n)
      }
    }
    const holds = (members: readonly FlowNode[]) => (side === "o"
      ? ladderHoldsSteps(members.map((m) => m.step).filter((s): s is number => s != null))
      : ladderHoldsExpected(members.length))
    const out: FlowNode[] = [...held.values()].map(({ dom, column, members }) => ({
      key: `${dom.id}|${side}`, label: labelOf(dom), column, grade: "matched", word: holds(members), step: null, touched: 0,
      wrongOrder: false, ...marks(dom), within: chainOf(dom).map(labelOf).join(" › ") || null, context: true,
    }))
    if (none.length > 0) {
      out.push({ key: `${NO_DOMAIN_KEY}|${side}`, label: LADDER_NO_DOMAIN, column: bandOf("domain") + 1, grade: "matched", word: holds(none),
        step: null, touched: 0, wrongOrder: false, id: null, context: true, noDomain: true })
    }
    // Top down: a domain's rung before its sub-domains'.
    return out.sort((a, b) => a.column - b.column)
  }
  return {
    observed: [...domainsOf(observed, "o"), ...observed],
    expected: [...domainsOf(expected, "e"), ...expected],
    placed,
    shaded: false,
  }
}

const NO_DOMAIN_KEY = "__no_domain__"
const isDomainNode = (n: Pick<OntologyGraphNode, "kind">) => n.kind === "domain" || n.kind === "sub_domain"

export interface QuestionFlowInput {
  graph: OntologyGraph
  mapQuestion: MapQuestion | null
  /** The path drawn, in step order (the question's, or a conversation turn's). */
  path: readonly string[]
  /** The expected route's node ids (expectedIds; a turn's own when one is selected). */
  expected: readonly string[]
  repeats?: readonly ObservationView[] | null
  placed?: boolean
  ghosts?: readonly string[]
  hidden?: ReadonlySet<string>
}

/**
 * One question's whole path on the ladder (the question card, a conversation's selected turn, the run panel's
 * map): flowOfRun with every step reached and nothing drawn quiet, so the card and the run's Path map are one model.
 */
export function flowOfQuestion(input: QuestionFlowInput): FlowModel {
  return flowOfRun({
    graph: input.graph, mapQuestion: input.mapQuestion, reached: input.path, newest: [], expected: input.expected,
    hidden: input.hidden ?? new Set(), focus: null, wholeRun: false, questions: input.mapQuestion ? [input.mapQuestion] : [],
    repeats: input.repeats, placed: input.placed, ghosts: input.ghosts,
  })
}
