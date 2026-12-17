/**
 * The Path map's words (ux-spec Screen 9, frame 09-pathmap): the run's Path map tab, its replay, Route flow and
 * Text view, and the question panel's Strip and Map toggle. Every view reads "Path, as observed"; nothing here says
 * "reasoning" or "thought process".
 */
import { stageLabel } from "@/lib/genie-one-eval-v2"
import type { RouteStageId } from "@/types"

/** The map's words, for the map views (the ladders and the Estate map); F-162 moved them here off the retired EstateMap. */
export interface MapWords {
  empty: string
  ungrouped: string
  notCited: string
  noDefinition: string
  unreadable: string
  overview: string
  /** A node's kind in words, for its tooltip. */
  kind: (kind: string) => string
  /** A node's fallback description: how many questions touched it. */
  facts: (touched: number) => string
  /** "15 questions", for a region's title. */
  questions: (n: number) => string
  /** The banner for a truncated map: its shown domain and asset counts. */
  capped: (domains: number, assets: number, total?: number | null) => string
}

export const PATH_OBSERVED = "Path, as observed"

export const VIEW_LABEL = { map: "Map", route: "Route flow", text: "Text view" } as const
export type PathMapView = keyof typeof VIEW_LABEL
export const VIEW_GROUP_LABEL = "View"

export const REPLAY_LABEL = "Replay"
export const REPLAY_SELECT_LABEL = "Question to replay"
export const STEP_BACK_LABEL = "Previous step"
export const STEP_FORWARD_LABEL = "Next step"
export const PLAY = "Play"
export const PAUSE = "Pause"
export const SCRUB_LABEL = "Step"
export const NO_OBSERVED_PATH = "No observed path for this question"
/** the replay's step line while the question's steps load, never blank. */
export const STEPS_LOADING = "Reading this question's steps…"

const STAGES: readonly RouteStageId[] = ["question", "understood", "found_sources", "routed", "queried", "answered"]

/** Lane Q26i (3 W3-1): a stage's name is its step's, from the one label map (package/diagnosis.yaml steps). */
export const STAGE_LABEL: Readonly<Record<RouteStageId, string>> =
  Object.fromEntries(STAGES.map((s) => [s, stageLabel(s)])) as Record<RouteStageId, string>

export function stepTitle(index: number, total: number, stage: RouteStageId): string {
  return `Step ${index} of ${total} · ${STAGE_LABEL[stage]}`
}

// ── The step panel ──────────────────────────────────────────────────────────

export const STEP_PANEL_LABEL = "Step panel"
export const HIDDEN = "Hidden"
export const DEPRECATED = "Deprecated"
export const CERTIFIED = "certified"
/** What a step did to the nodes it reached. */
export const STEP_VERB: Partial<Readonly<Record<RouteStageId, string>>> = { found_sources: "Read", routed: "Routed to", queried: "Queried" }
export const REACHED_NOTHING = "No asset reached at this step."
export function expectedInstead(names: readonly string[]): string {
  return `Expected instead: ${names.join(", ")}, dashed on the map.`
}
export const DIVERGENCE_HERE = "First divergence from the golden route: here."
export function divergenceAt(index: number, stage: RouteStageId): string {
  return `First divergence from the golden route: step ${index} · ${STAGE_LABEL[stage]}.`
}
export const NO_DIVERGENCE = "No divergence from the golden route was observed."
export const ERRORED_STOP = "This repeat stopped here with an error. Nothing after it was observed."
export const OPEN_QUESTION = "Open the question"
export const OPEN_FIX = "View run fixes"
export const STEP_LOAD_ERROR = "Couldn't load this question's steps."
export const TRY_AGAIN = "Try again"

// ── The Text view: the replay in words ──────────────────────────────────────

export const TEXT_VIEW_LABEL = "The path in words"
/** Each step of the text view opens with its stage's name, the same map's. */
export const TEXT_STEP: Readonly<Record<RouteStageId, string>> = STAGE_LABEL
export const FIRST_DIVERGENCE_SUFFIX = " — first divergence from the golden route"
export function routedTo(name: string): string {
  return `${TEXT_STEP.routed}: ${name}`
}
export function rowsWord(n: number): string {
  return n === 1 ? "1 row" : `${n.toLocaleString("en-US")} rows`
}
export const ANSWER_WORD = { ok: "right", miss: "wrong" } as const
export const NOT_OBSERVED = "not observed"

// ── The map ─────────────────────────────────────────────────────────────────

export const MAP_LABEL = "Run map"
export const MINI_MAP_LABEL = "This question's map"
export const NO_ASSETS = "No assets on this map yet"
export const UNGROUPED = "Not in a domain"
export const DOMAINS_UNREADABLE = "The Domains API couldn't be read, so every asset sits in Not in a domain."
export const NOT_CITED = "not cited"
export const NO_DEFINITION = "no definition"
export const UNREADABLE_ASSET = "An asset you can't read"
export function questionsWord(n: number): string {
  return n === 1 ? "1 question" : `${n} questions`
}
/** The legend's count line (mock path-map-legible): always the count and what it counts, never blank. */
export function countsNote(heldOut: number, total: number): string {
  return `Question counts cover all ${total} questions. Held out included in this run: ${heldOut} of ${total}.`
}
/** The legend's line for the question in focus. */
export function focusNote(position: number | null, heldOut: boolean): string {
  return `${position == null ? "This question" : `Question ${position}`} · held out: ${heldOut ? "yes" : "no"}`
}

// ── Focus ──────────────────────────────────────────────────────────

export const FOCUS_GROUP_LABEL = "Focus"
export function focusOnly(position: number | null): string {
  return position == null ? "This question only" : `Question ${position} only`
}
export const WHOLE_RUN = "Whole run"

// ── A question's own path map (the question workspace mounts it) ────

export const QUESTION_MAP_LABEL = "This question's path map"
/** CV1 item C: a conversation's turn selector, and each turn's tab. */
export const TURN_SELECTOR_LABEL = "This conversation's turns"
export const turnTabLabel = (turn: number): string => `Turn ${turn}`
export const QUESTION_VIEWS_LABEL = "How to read the map"
export const ROUTE_STEPS_LABEL = "Route flow, this question"
export function routeStep(index: number, kind: string, name: string): string {
  return `Step ${index} · ${kind}: ${name}.`
}
export function expectedStep(kind: string, name: string): string {
  return `Expected, not cited · ${kind}: ${name}.`
}
export function missingStep(label: string, on: string | null): string {
  return on ? `Missing definition: ${label}, on ${on}.` : `Missing definition: ${label}.`
}
/** An expected source the answer cited, on the golden route's side of a band. */
export function expectedCitedStep(kind: string, name: string): string {
  return `Expected, cited · ${kind}: ${name}.`
}
/** A domain (or "Not in a domain") on its band, with the steps it holds. */
export function contextStep(kind: string | null, name: string, holds: string): string {
  return kind ? `${kind}: ${name}. ${holds}.` : `${name}. ${holds}.`
}
/** Text view's band line: "Tables and views: step 3, fct_invoices_v1 (extra, out of scope); …". */
export function bandSentence(band: string, parts: readonly string[]): string {
  return `${band}: ${parts.join("; ")}.`
}
/** The question's path in one paragraph, when there is no replay to read. */
export function pathSentence(names: readonly string[], expected: readonly string[], missing: readonly string[]): string {
  const parts = [names.length === 0 ? "No step of this question's path was observed." : names.length === 1
    ? `This question reached ${names[0]}.` : `This question went from ${names.slice(0, -1).join(", then ")} to ${names[names.length - 1]}.`]
  if (expected.length > 0) parts.push(`It didn't cite ${expected.join(", ")}, which it was expected to.`)
  if (missing.length > 0) parts.push(`Missing ${missing.length === 1 ? "definition" : "definitions"}: ${missing.join(", ")}.`)
  return parts.join(" ")
}

// ── Unnamed nodes (api 1.95 meta.unnamed) ─────────────────────────────────

/** The kind as a noun, for "Unnamed <kind>". */
export const KIND_NOUN: Readonly<Record<string, string>> = {
  genie_agent: "Genie Agent", agent: "Genie Agent", dashboard: "dashboard", page: "Page", snippet: "snippet",
}
export function unnamedName(kind: string): string {
  return `Unnamed ${KIND_NOUN[kind] ?? "asset"}`
}
/** Why a node has no name: short, for its kind line. */
export const UNNAMED_SHORT: Readonly<Record<string, string>> = {
  not_listed: "Not in the run's listing",
  untitled: "Listed without a name",
  listing_unread: "Listing couldn't be read",
  no_title_source: "No title in this run",
  not_recorded: "Name not recorded",
  unreadable: "Title can't be shown",
}
export const OVERVIEW_LABEL = "Map overview: choose a place to centre the map on it"
/** An Estate map that was truncated says it is capped, with the counts it shows. With the candidate total
 *  (api 1.93) it reads "Showing <kept> of <total> assets"; a graph read before 1.93 keeps the older counts. */
export function cappedNote(domains: number, assets: number, total?: number | null): string {
  if (total == null) return `This map is capped at about 2,000 nodes. It shows ${domains} domains and ${assets} assets.`
  return `This map is capped at about 2,000 nodes. Showing ${assets.toLocaleString("en-US")} of ${total.toLocaleString("en-US")} assets.`
}
/** Lane Q26d (ux-spec screen 9, over 2,000 assets): a capped estate points at search to narrow it. */
export const ESTATE_CAPPED_HINT = "Search the map to narrow it to a domain or sub-domain."
export const ESTATE_SEARCH_LABEL = "Find on the map"
export const ESTATE_SEARCH_PLACEHOLDER = "Find a domain, sub-domain or asset"
/** "2 of 140 assets match “loyalty”": the assets the search keeps, of the estate's. */
export const estateSearchCount = (shown: number, total: number, query: string) =>
  `${shown.toLocaleString("en-US")} of ${total.toLocaleString("en-US")} ${total === 1 ? "asset matches" : "assets match"} “${query}”`
export const estateSearchEmpty = (query: string) => `Nothing on this map matches “${query}”.`
export const KIND_WORD: Readonly<Record<string, string>> = {
  genie_agent: "Genie Agent (route)",
  agent: "Genie Agent (route)",
  page: "Page",
  dashboard: "Dashboard",
  metric_view: "Metric view",
  table: "Table",
  view: "View",
  snippet: "Snippet",
  ghost: "Missing definition",
  missing_definition: "Missing definition",
  domain: "Domain",
  sub_domain: "Sub-domain",
}
export function nodeFacts(touched: number): string {
  return `${questionsWord(touched)} touched it in this run`
}

/** The map's words, from this module. */
export const MAP_WORDS: MapWords = {
  empty: NO_ASSETS,
  ungrouped: UNGROUPED,
  notCited: NOT_CITED,
  noDefinition: NO_DEFINITION,
  unreadable: UNREADABLE_ASSET,
  overview: OVERVIEW_LABEL,
  kind: (kind) => KIND_WORD[kind] ?? "Asset",
  facts: nodeFacts,
  questions: questionsWord,
  capped: cappedNote,
}

export const LEGEND_LABEL = "Legend"
export const LEGEND = {
  observed: "Observed path",
  golden: "Golden route",
  expected: "Expected, not cited",
  ghost: "Ghost: no definition",
  deprecated: "Deprecated",
  agent: "Genie Agent (route)",
  step: "Step order",
  shade: "Shade: questions that touched it",
  quiet: "Quiet: in the run, not on this question's path",
} as const

// ── States ──────────────────────────────────────────────────────────────────

export const LOADING_LABEL = "Path map"
export const RUNNING = "The Path map fills in once the run's answers are graded."
export const CHECK_AGAIN = "Check again"
export const NOT_BUILT = "The Path map isn't in this version yet."
export const LOAD_ERROR = "Couldn't load the Path map."
/** M1 (pre-walk review 2): the run map's 404, a run graded before path maps were kept or whose map wasn't built. */
export const NO_RUN_MAP = "This run has no path map: it was graded before path maps were kept, or its map wasn't built. A new run builds one."
export const NOT_OWNER = "Assets you can't read show as unlabelled grey dots. Replay steps read \"Hidden\"."
// ── The estate map ──────────────────────────────────────────────────

export const MAP_SCOPE_LABEL = { run: "This run", estate: "The scope's estate" } as const
export type MapScope = keyof typeof MAP_SCOPE_LABEL
export const MAP_SCOPE_GROUP = "Map of"
export const ESTATE_LABEL = "Estate map"
export const ESTATE_LOADING = "Estate map"
/** A coverage gap's mark on its node: an asset of the scope no question of this run touched. */
export const NOT_TESTED = "Not tested"
export const ESTATE_NOT_OWNER = "Only an owner of this run's scope, or an admin, can see its estate map."
export const ESTATE_NONE = "There's no estate map for this run: it has no scope, or it was graded before estate maps were kept."
export const ESTATE_LOAD_ERROR = "Couldn't load the estate map."
export const ESTATE_RUNNING = "The estate map fills in once the run's answers are graded."
// The scope page's Map tab: the scope's estate map, from its newest run that has one.
export const SCOPE_ESTATE_NOT_OWNER = "Only an owner of this scope, or an admin, can see its estate map."
export const SCOPE_ESTATE_NONE = "No run of this scope has built an estate map yet. A run builds one once its answers are graded."
export function scopeEstateFrom(runLabel: string): string {
  return `From the ${runLabel.replace(/^Run of/, "run of")}, the newest with an estate map.`
}
/** The estate's coverage line: how many of the scope's assets no question touched. */
export function gapsNote(gaps: number, assets: number): string {
  if (assets === 0) return "The scope has no assets on this map."
  if (gaps === 0) return `Every one of the ${assets.toLocaleString("en-US")} assets on this map was touched by a question in this run.`
  return `${gaps.toLocaleString("en-US")} of ${assets.toLocaleString("en-US")} assets on this map weren't touched by any question in this run: coverage gaps, marked "${NOT_TESTED}".`
}

export const NO_DATA_TITLE = "Nothing observable to draw for this question"
export const NO_DATA_BODY = "Strip shows the steps as text."
export const SHOW_STRIP = "Show the strip"
/** the question workspace's map with nothing to draw; the route strip there lists the steps. */
export const QUESTION_NO_DATA_BODY = "The route strip lists this question's steps as text."

// ── Route flow ──────────────────────────────────────────────────────────────

export function routeFlowLine(total: number): string {
  // plain words for the bands.
  return `View: Route flow · ${total} questions · each column adds up to ${total}; held-out and not-evaluable questions have bands of their own · select a band to filter the questions`
}
export const COLUMN = { domain: "Domain", route: "Route", outcome: "Outcome" } as const
export function outcomeNote(evaluable: number): string {
  return `The ${evaluable} evaluable questions, right or wrong (not the run's headline score)`
}
export const BAND = {
  on: "On-route (a Certified or Defined source reached)",
  off: "Off-route",
  route_unknown: "Route not recorded",
  na: "Not evaluable",
  held: "Held out",
  right: "✓ Right",
  wrong: "✕ Wrong",
  no_domain: UNGROUPED,
} as const
export const BANDS_BETWEEN = "Bands between the columns"
export const BANDS_D2R = "Domain to route bands"
export const BANDS_R2O = "Route to outcome bands"
export const BAND_HEAD = { fromDomain: "From domain", toRoute: "To route", fromRoute: "From route", toOutcome: "To outcome", questions: "Questions" } as const
export const ROUTE_DEFINITION = "On-route: a Certified or Defined source was reached. Off-route: some other source was used."
export const HOTSPOT_LEAD = "Most wrong answers went through:"
export function hotspotText(
  hotspot: { name: string; wrong: number; touched: number } | null,
  off: { wrong: number; total: number },
  on: { wrong: number; total: number },
): string {
  const head = hotspot ? `${hotspot.name} (${hotspot.wrong} of ${hotspot.touched} wrong)` : "no asset yet"
  return `${head} · off-route overall ${off.wrong} of ${off.total} wrong, on-route ${on.wrong} of ${on.total}`
}
export function bandFilterLabel(column: string, band: string): string {
  return `${column}: ${band}`
}

// ── The question panel's Path section ───────────────────────────────────────

export const PATH_VIEW_GROUP = "Path view"
export const STRIP = "Strip"
export const MAP = "Map"
/** CM-5 (a): the question panel's third Path view, Compare (compare-copy.ts holds the rest of its words). */
export const COMPARE = "Compare"
export const OPEN_ON_RUN_MAP = "Open on the run map ↗"
export const MINI_LOAD_ERROR = "Couldn't load this question's map."
