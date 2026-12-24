/**
 * Refs, labels and sources in words, shared by the Question panel, the question workspace, Compare and the Sources
 * block: never an ID or a path, always the asset's name by assetDisplayName's rule. Three rules live here, once:
 * - the name of a ref (sourceWordsOf, nameWords): the question's expected name, else the title its citation or path
 *   event carries, else the kind in words;
 * - a snippet's title and text (sourceWordsOf): the citation's description and the text Genie One cited;
 * - what the repeat establishes about an expected source, distinct from an agent handoff.
 */
import { assetDisplayName, displayProblems, genericAssetWords, refNameKey } from "@/lib/genie-one-eval-display"
import { isDeprecated, isReadableAsset } from "@/lib/genie-one-eval-scope"
import type { ObservationView, PathEvent, QuestionDetail, QuestionSources, RepeatSources, Resolution, SourceItem } from "@/types"
import { KNOWLEDGE_SNIPPET_TEXT, splitSources } from "../markdown-sources"

/**
 * A ref in words: `table:main.x.y` is the object `main.x.y` of kind table, named by assetDisplayName's rule. A bare
 * ID takes the kind the citation or diagnosis names; `agent` is a Genie Agent. Never the ID or the path.
 */
export function assetWords(ref: string, fallbackKind: string | null, title: string | null = null): string {
  const at = ref.indexOf(":")
  const kind = at > 0 ? ref.slice(0, at) : fallbackKind
  // A citation's table_or_metric_view is named as a table is, by its Unity Catalog name.
  const named = kind === "agent" ? "genie_agent" : kind === "table_or_metric_view" ? "table" : kind
  return assetDisplayName(at > 0 ? ref.slice(at + 1) : ref, named, title)
}

/** A label as words: a label that reads clean is shown; one that names an ID or a path is named by its ref, or by its shape. */
export function labelWords(label: string, ref: string | null = null, kind: string | null = null): string {
  if (displayProblems(label).length === 0) return label
  if (ref != null) return assetWords(ref, kind)
  return assetDisplayName(label, /^[\w-]+\.[\w-]+\.[\w-]+$/.test(label) ? "table" : null)
}

/** api 1.91: each source's kind in words; a ref or label that names an ID is shown by its name (labelWords). */
const SOURCE_KIND_WORDS: Record<SourceItem["kind"], string> = {
  agent: "Genie Agent", table_or_metric_view: "Table or metric view", page: "Page", dashboard: "Dashboard",
  web: "Web page", snippet: "Snippet", mcp_server: "MCP server", skill: "Skill",
}

/** One source in words, kind first: its expected source's name, else its label, else its ref. */
export function sourceWords(item: SourceItem): string {
  return `${SOURCE_KIND_WORDS[item.kind]}: ${labelWords(item.name || item.label || item.ref, item.ref, item.kind)}`
}

/** The expected sources under the expected answer, laid out as the expected facts are: a heading, a list, a note. */
export interface ExpectedSourcesBlock { title: "Expected route" | "Expected sources"; items: string[]; note: string | null }

/**
 * The expected sources as shown under the expected answer, or null when there are none. A single Genie Agent among
 * them is the question's route, as the engine derives it (scorers/sources.py expected_agent_route, when the question
 * names no expected_route of its own), and an answer that doesn't go through it is wrong (diagnosis 1.32). Other
 * expected sources are listed, with no claim about the verdict.
 */
export function expectedSourcesBlock(expected: readonly SourceItem[] | null | undefined): ExpectedSourcesBlock | null {
  if (!expected?.length) return null
  const agents = expected.filter((s) => s.kind === "agent")
  if (agents.length === 1) {
    const agent = agents[0]
    return { title: "Expected route", items: [`Through the Genie Agent ${labelWords(agent.name || agent.label || agent.ref, agent.ref, agent.kind)}`],
      note: "An answer that doesn't go through it is wrong, even when its figures are right." }
  }
  return { title: "Expected sources", items: expected.map(sourceWords), note: null }
}

/**
 * What the answer rule (genie_one_eval.rules.answer, the API's answer_status) returned, in words. The status
 * is the API's; it doesn't tell us which expectations exist on an unscored question. the API
 * no longer returns uncalibrated (a judge on human ground truth counts directly); an older reply's reads as checked.
 */
const CHECKED_WORDS = "An answer check applies."
export const NO_ANSWER_SCORE = "This run didn't score the answer."
export const ANSWER_STATUS_WORDS: Readonly<Record<QuestionSources["answer_status"], string>> = {
  checked: CHECKED_WORDS,
  not_checked: `${NO_ANSWER_SCORE} Checks against a calculation, facts or an expected answer don't count here.`,
  uncalibrated: CHECKED_WORDS,
}

/** Only completed attempts have per_repeat entries. Older replies may omit the lists entirely. */
export function sourceCheckUnavailable({ expected, per_repeat }: Partial<Pick<QuestionSources, "expected" | "per_repeat">>): string {
  if (!expected) return "We couldn't check the sources."
  if (!expected.length) return "No expected sources to check."
  if (per_repeat?.length === 0) return "No attempt finished, so we couldn't check the sources."
  return "We couldn't verify all expected sources."
}

/** What the sources rule returned (the API's outcome and missing list), in words; null when not evaluable. */
export function sourcesOutcomeWords(outcome: QuestionSources["outcome"], missing: number, repeat?: number): string | null {
  if (outcome === "pass") return "Source check passed."
  if (outcome === "fail") return `${repeat == null ? "Sources" : `Try ${repeat}`}: ${missing === 1 ? "1 expected source" : `${missing} expected sources`} missing.`
  return null
}

// --- the grade of one expected source ------------------------------------------------------------------------

/** Legacy fact IDs. A match needn't be a literal citation: a known table can satisfy an agent. */
export type SourceFact = "cited" | "via_table" | "unconfirmed" | "read_not_cited" | "not_used"

/** The one word for each fact, on every screen that shows a source's grade. */
export const SOURCE_FACT_WORDS: Readonly<Record<SourceFact, string>> = {
  cited: "Matched",
  via_table: "Matched via table",
  unconfirmed: "Source unconfirmed",
  read_not_cited: "Read, not cited",
  not_used: "No read observed",
}

/** What a fact means, in a sentence (Compare's note). */
export const SOURCE_FACT_SENTENCE: Readonly<Record<SourceFact, string>> = {
  cited: "The source matched the expectation.",
  via_table: "A cited table met the source requirement. This doesn't prove Genie One used the agent.",
  unconfirmed: "The source details for this attempt can't confirm a match or a miss.",
  read_not_cited: "Genie One read it, and the answer didn't cite it.",
  not_used: "The recorded path shows no read of this source.",
}

/** The path's read of a source by its name: a table read (sql_table) or a hand-off to a Genie Agent; null when none. */
export function pathReadOf(ref: string, path: readonly PathEvent[]): PathEvent | null {
  const key = refNameKey(ref)
  return path.find((e) => (e.kind === "sql_table" || e.kind === "handoff") && e.ref != null && refNameKey(e.ref) === key) ?? null
}

/**
 * Describe a known match or miss. A missing source might still have been read along the path.
 */
export function sourceFactOf(ref: string, missing: boolean, path: readonly PathEvent[]): SourceFact {
  if (!missing) return "cited"
  return pathReadOf(ref, path) != null ? "read_not_cited" : "not_used"
}

/**
 * Absence from `missing` alone is not a match. On a partial failure the same projection
 * can mean either a valid table substitution or missing evidence. Only a pass confirms every
 * expectation. Never reconstruct the agent's table list here. Null means a route-only line.
 */
export function agentSourceFact(ref: string, repeat: RepeatSources | null, path: readonly PathEvent[]): SourceFact | null {
  if (!repeat) return "unconfirmed"
  const key = refNameKey(ref)
  const same = (s: SourceItem) => s.kind === "agent" && refNameKey(s.ref) === key
  if (repeat.missing.some(same)) return sourceFactOf(ref, true, path)
  if (!repeat.expected.some(same)) return null
  if (repeat.cited.some(same)) return "cited"
  if (repeat.outcome === "pass" && repeat.cited.some((s) => s.kind === "table_or_metric_view")) return "via_table"
  return "unconfirmed"
}

/**
 * One repeat's own lists, as the server built them by the one sources rule: its `per_repeat` entry, or, from a backend
 * before per_repeat, the question's lists when they show this repeat. Null otherwise: the rule is never redone here.
 */
export function repeatSourcesOf(sources: QuestionSources | null | undefined, repeat: number | null | undefined): RepeatSources | null {
  if (sources == null || repeat == null) return null
  const own = sources.per_repeat?.find((s) => s.repeat === repeat)
  if (own) return own
  if (sources.per_repeat == null && sources.repeat === repeat) {
    return { repeat, outcome: sources.outcome, expected: sources.expected, cited: sources.cited, missing: sources.missing, extra: sources.extra }
  }
  return null
}

// --- the name of a ref, and a snippet's words ------------------------------------------------------

export interface SnippetWords {
  /** The snippet's description: the citation's label when it names the snippet, else null. */
  title: string | null
  /** The text Genie One cited, from the answer's own source block; null when the record holds none. */
  text: string | null
}

/** The question's words for its refs: one name per ref, each snippet's words, and the refs the scope couldn't read. */
export interface SourceWords {
  names: ReadonlyMap<string, string>
  snippets: ReadonlyMap<string, SnippetWords>
  /** The refs (by name key) the scope's resolve left unread: shown by their generic term and why, never by name. */
  unreadable: ReadonlySet<string>
  /** UI-3 (the mock question-inventory.html): the readable refs (by name key) the scope's resolution certifies, and the
   * ones it marks deprecated, so a Reads line badges its asset as the scope does (CERTIFIED_TEXT, DEPRECATED_TEXT). */
  certified: ReadonlySet<string>
  deprecated: ReadonlySet<string>
}

export const NO_SOURCE_WORDS: SourceWords = {
  names: new Map(), snippets: new Map(), unreadable: new Set(), certified: new Set(), deprecated: new Set(),
}

/** A name a person reads: the trimmed text when it reads clean, or null (an ID, a path, a step type, blank). */
export function cleanName(text: string | null | undefined): string | null {
  if (typeof text !== "string") return null
  const trimmed = text.trim()
  return trimmed !== "" && displayProblems(trimmed).length === 0 ? trimmed : null
}

/** A snippet's key: its ref's name, without the anchor's `source-` prefix (a citation's and a footer's are one). */
export const snippetKey = (ref: string): string => refNameKey(ref).replace(/^source-/, "")

/** The labels a snippet's citation gives that name no snippet (Genie One's own kind words). */
const GENERIC_SNIPPET_LABELS = new Set(["knowledge snippet", "snippet"])

/**
 * The one name source of a question's screens: a readable asset's name is the scope's own
 * (its resolution's ref, named by assetDisplayName, a Genie Agent or dashboard by its title in `titles`), then the name
 * the question expects, then the title its citation or path event carries, else nothing (nameWords falls back to the
 * kind in words). An asset the scope's resolve couldn't read is never named: it's listed in `unreadable`. A snippet's
 * words are its citation's description and the text of its block in the answer. `resolution` is the run's scope
 * version's, null when the run has no scope or it isn't read yet.
 */
export function sourceWordsOf(detail: QuestionDetail | null, observation: ObservationView | null,
  resolution: Resolution | null = null, titles: ReadonlyMap<string, string> = new Map()): SourceWords {
  const names = new Map<string, string>()
  const unreadable = new Set<string>()
  const certified = new Set<string>()
  const deprecated = new Set<string>()
  const put = (ref: string | null | undefined, name: string | null | undefined) => {
    const clean = cleanName(name)
    // A label that still reads as a ref (`kind:name`) is no name: the ref's own words come from the asset's kind.
    if (ref == null || clean == null || clean.includes(":")) return
    const key = refNameKey(ref)
    if (!names.has(key)) names.set(key, clean)
  }
  // The scope's resolution is the one source of a readable asset's name, so it's set before the question's own.
  for (const asset of resolution?.assets ?? []) {
    const key = refNameKey(asset.ref)
    if (!isReadableAsset(asset)) {
      unreadable.add(key)
      continue
    }
    // The asset's certification, as the scope's resolution records it (the one read the names come from).
    if (isDeprecated(asset)) deprecated.add(key)
    else if (asset.certification?.status === "certified") certified.add(key)
    const named = assetDisplayName(asset.ref, asset.kind, titles.get(asset.ref) ?? null)
    if (named !== genericAssetWords(asset.kind)) names.set(key, named)
  }
  for (const e of resolution?.excluded ?? []) if (e.reason === "no_metadata_access") unreadable.add(refNameKey(e.ref))
  const sources = detail?.sources
  const listed: SourceItem[] = [...(sources?.expected ?? []), ...(sources?.cited ?? []), ...(sources?.missing ?? []), ...(sources?.extra ?? [])]
  for (const repeat of sources?.per_repeat ?? []) listed.push(...repeat.expected, ...repeat.cited, ...repeat.missing, ...repeat.extra)
  for (const item of listed) if (item.kind !== "snippet") put(item.ref, item.name ?? item.label)
  for (const c of observation?.citations ?? []) if (c.kind !== "snippet") put(c.ref, c.label)
  for (const e of observation?.path ?? []) if (e.kind === "citation" || e.kind === "handoff" || e.kind === "sql_table") put(e.ref, e.label)

  const snippets = new Map<string, SnippetWords>()
  const answer = observation?.final_answer ?? null
  const citations = observation?.citations ?? []
  const footer = answer ? splitSources(answer, { citations }).sources : []
  for (const c of citations) {
    if (c.kind !== "snippet") continue
    const key = snippetKey(c.ref)
    const label = cleanName(c.label)
    const title = label != null && !GENERIC_SNIPPET_LABELS.has(label.toLowerCase()) ? label : null
    const entry = footer.find((s) => s.kind === KNOWLEDGE_SNIPPET_TEXT && s.ref != null && snippetKey(s.ref) === key)
    snippets.set(key, { title, text: entry?.text?.trim() || null })
  }
  for (const key of unreadable) names.delete(key)
  return { names, snippets, unreadable, certified, deprecated }
}

/** A ref's name in words: the question's own name for it, else the asset's name by its kind (never its ID). */
export function nameWords(ref: string, kind: string | null, words: SourceWords): string {
  return words.names.get(refNameKey(ref)) ?? assetWords(ref, kind)
}
