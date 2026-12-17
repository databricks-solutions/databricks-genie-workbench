/**
 * The Benchmark screen's figures from one version's items (UX-v2-13; ux-spec
 * Screen 7): the level mix, scored against held out, coverage by asset and
 * question shape (by domain when the scope has domains), and the filter chips.
 * Every count uses one base, the questions a run can ask (`item_count`): an item
 * set aside (it didn't qualify) or retired, and an imported question,
 * is counted apart and in no other figure.
 */
import { assetDisplayName, domainPathText } from "@/lib/genie-one-eval-display"
import { setAsideReasonText, setAsideReasonWithWord } from "@/components/genie-one-eval/plan/plan-view"
import { isBenchmarkFix } from "@/lib/genie-one-eval-fixes"
import { QUESTION_SHAPE_LABEL } from "@/lib/genie-one-eval-scope"
import { flatRecommendations } from "@/lib/genie-one-eval-v2"
import type {
  BenchmarkItem, BenchmarkItemKind, BenchmarkVersionInfo, GenerateExcludedDetail, ForecastShare, ImportedSet, ImportedSets, QuestionShape, Resolution, RetiredReason, RunRecommendations,
  RunSummary, Scope, ScopeAccess, ScopeDomain,
} from "@/types"
import { keyWordOf } from "./answer-key"
import type { AnswerKeyWord } from "./answer-key"

export type BenchmarkFilter = "all" | AnswerKeyWord | "held_out" | "from_import" | "needs_review" | "set_aside" | "retired"

export const FILTERS: readonly BenchmarkFilter[] = [
  "all", "certified", "defined", "inferred", "handoff", "not_scored", "held_out", "from_import", "needs_review", "set_aside", "retired",
]

const SHAPES = Object.keys(QUESTION_SHAPE_LABEL) as QuestionShape[]

/** A missing label belongs in the total, never in Not scored or another level. */
export type WordCounts = Readonly<Record<AnswerKeyWord | "unavailable", number>>

export interface BenchmarkFigures {
  /** The questions a run can ask: the screen's one base. */
  live: number
  setAside: number
  retired: number
  /** The version's imported questions, listed From import and counted in no other figure. */
  imported: number
  /** Askable questions kept as ambiguity tests: read more than one way. */
  ambiguityTests: number
  words: WordCounts
  scored: WordCounts
  heldOut: WordCounts
  heldOutCount: number
  /** Certified or Defined, the headline's levels. */
  strong: number
  needsReview: number
  coverage: Coverage
  otherKinds: Readonly<Partial<Record<Exclude<BenchmarkItemKind, "keyed">, number>>>
}

export interface CoverageRow {
  key: string
  /** A domain's name, or an asset's ref (`code`). */
  label: string
  code: boolean
  counts: Readonly<Partial<Record<QuestionShape, number>>>
}

export interface Coverage {
  shapes: QuestionShape[]
  /** "domain" when the rows are the scope's domains (assets outside every domain follow as their own rows). */
  by: "asset" | "domain"
  rows: CoverageRow[]
  notCovered: { label: string; why: string }[]
}

const zero = (): Record<keyof WordCounts, number> => ({ certified: 0, defined: 0, inferred: 0, handoff: 0, not_scored: 0, unavailable: 0 })

export const isRetired = (item: BenchmarkItem) => item.retired_reason != null
/** Generated but not qualified (benchmark.yaml §4's excluded state): stored, never asked. */
export const isSetAside = (item: BenchmarkItem) => !isRetired(item) && item.qualification?.state === "excluded"
/** The same two runnable states as the items and pattern readers. Unknown isn't a third way to qualify. */
export const isAskable = (item: BenchmarkItem) => !isRetired(item)
  && (item.qualification?.state === "qualified" || item.qualification?.state === "ambiguity_test")

export const SET_ASIDE_TEXT = "Set aside"
/** A set-aside question's reasons in the set-aside map's words, as the Question panel shows them. */
export function setAsideText(item: BenchmarkItem): string {
  const words = [...new Set((item.qualification?.reasons ?? []).map(setAsideReasonText))]
  return words.length > 0 ? `${SET_ASIDE_TEXT}: ${words.join(", ")}` : SET_ASIDE_TEXT
}

const NONE_WAITING: ReadonlySet<string> = new Set()

/**
 * Legacy decisions name whole patterns. Partial renewals identify the uncovered members,
 * which are not necessarily the ones shown by the pattern's example.
 */
export function needsReview(item: BenchmarkItem, waiting: ReadonlySet<string> = NONE_WAITING): boolean {
  return isAskable(item) && (waiting.has(item.pattern_id) || waiting.has(`item:${item.item_id}`))
}

export function shapeOf(item: BenchmarkItem): QuestionShape | null {
  const shape = item.pattern_id.slice(item.pattern_id.lastIndexOf(":") + 1)
  return (SHAPES as string[]).includes(shape) ? shape as QuestionShape : null
}

export const assetOf = (item: BenchmarkItem): string | null => item.golden_route?.asset_refs[0]?.ref ?? null

/** A route ref's kind, from every route ref of every item (a ref names its kind wherever it sits in a route). */
const kindsOf = (items: readonly BenchmarkItem[]): ReadonlyMap<string, string> => {
  const kinds = new Map<string, string>()
  for (const item of items) for (const r of item.golden_route?.asset_refs ?? []) if (!kinds.has(r.ref) && typeof r.kind === "string") kinds.set(r.ref, r.kind)
  return kinds
}

/** A row label starts a cell, so the shared rule's words are capitalised here. */
const asRowLabel = (words: string) => words.charAt(0).toUpperCase() + words.slice(1)

/**
 * Coverage rows for assets, in ref order: a table or metric view by its name, a Genie Agent as the
 * Plan grid names it (numbered when several), and any other kind in words by its kind. No row shows a raw ID.
 */
function assetRows(byAsset: ReadonlyMap<string, Partial<Record<QuestionShape, number>>>, kinds: ReadonlyMap<string, string>, keyOf = (ref: string) => ref): CoverageRow[] {
  const refs = [...byAsset.keys()].sort((a, b) => a.localeCompare(b))
  const agentRefs = refs.filter((r) => kinds.get(r) === "genie_agent")
  return refs.map((ref) => {
    const kind = kinds.get(ref)
    const counts = byAsset.get(ref)!
    if (kind === "genie_agent") {
      const at = agentRefs.indexOf(ref)
      const label = agentRefs.length > 1 ? `Via a Genie Agent (${at + 1} of ${agentRefs.length})` : "Via a Genie Agent"
      return { key: keyOf(ref), label, code: false, counts }
    }
    const named = kind === "table" || kind === "view" || kind === "metric_view"
    return { key: keyOf(ref), label: named ? assetDisplayName(ref, kind) : asRowLabel(assetDisplayName(ref, kind)), code: named, counts }
  })
}

export function figuresOf(items: readonly BenchmarkItem[], imported = 0, waiting: ReadonlySet<string> = NONE_WAITING): BenchmarkFigures {
  const words = zero()
  const scored = zero()
  const heldOut = zero()
  const otherKinds: Partial<Record<Exclude<BenchmarkItemKind, "keyed">, number>> = {}
  const byAsset = new Map<string, Partial<Record<QuestionShape, number>>>()
  const seen = new Set<QuestionShape>()
  let live = 0
  let setAside = 0
  let retired = 0
  let ambiguityTests = 0
  let heldOutCount = 0
  let review = 0
  for (const item of items) {
    if (isRetired(item)) {
      retired += 1
      continue
    }
    if (isSetAside(item)) {
      setAside += 1
      continue
    }
    if (!isAskable(item)) continue
    live += 1
    if (item.qualification?.state === "ambiguity_test") ambiguityTests += 1
    const word = keyWordOf(item.key_strength) ?? "unavailable"
    words[word] += 1
    if (item.holdout) {
      heldOut[word] += 1
      heldOutCount += 1
    } else {
      scored[word] += 1
    }
    if (needsReview(item, waiting)) review += 1
    if (item.item_kind !== "keyed") {
      otherKinds[item.item_kind] = (otherKinds[item.item_kind] ?? 0) + 1
      continue
    }
    const asset = assetOf(item)
    const shape = shapeOf(item)
    if (asset == null || shape == null) continue
    const row = byAsset.get(asset) ?? {}
    row[shape] = (row[shape] ?? 0) + 1
    byAsset.set(asset, row)
    seen.add(shape)
  }
  return {
    live,
    setAside,
    retired,
    imported,
    ambiguityTests,
    words,
    scored,
    heldOut,
    heldOutCount,
    strong: words.certified + words.defined,
    needsReview: review,
    coverage: {
      shapes: SHAPES.filter((s) => seen.has(s)),
      by: "asset",
      rows: assetRows(byAsset, kindsOf(items)),
      notCovered: [],
    },
    otherKinds,
  }
}

export function countOf(figures: BenchmarkFigures, filter: BenchmarkFilter): number {
  if (filter === "all") return figures.live
  if (filter === "held_out") return figures.heldOutCount
  if (filter === "needs_review") return figures.needsReview
  if (filter === "set_aside") return figures.setAside
  if (filter === "retired") return figures.retired
  if (filter === "from_import") return figures.imported
  return figures.words[filter]
}

export function matchesFilter(item: BenchmarkItem, filter: BenchmarkFilter, waiting: ReadonlySet<string> = NONE_WAITING): boolean {
  if (filter === "set_aside") return isSetAside(item)
  if (filter === "retired") return isRetired(item)
  if (filter === "from_import") return false
  if (!isAskable(item)) return false
  if (filter === "all") return true
  if (filter === "held_out") return item.holdout
  if (filter === "needs_review") return needsReview(item, waiting)
  return keyWordOf(item.key_strength) === filter
}

export const matchesSearch = (item: BenchmarkItem, search: string) => {
  const q = search.trim().toLowerCase()
  return q === "" || item.question.toLowerCase().includes(q) || item.restatement.toLowerCase().includes(q)
}

/** The newest version first; the newest is current. */
export const newestFirst = (versions: readonly BenchmarkVersionInfo[]) =>
  [...versions].sort((a, b) => b.benchmark_version - a.benchmark_version)

export const percentText = (part: number, whole: number) => whole > 0 ? `${Math.round((100 * part) / whole)}%` : "0%"

/** A cell's one question per routed cell is a known limit, not a generated question set aside (benchmark.yaml 1.5). */
const NOT_GENERATED_REASONS: ReadonlySet<string> = new Set(["phrase:one_per_cell"])

export interface SetAsideReasons {
  total: number
  reasons: { text: string; count: number }[]
}

const isCount = (n: unknown): n is number => typeof n === "number" && Number.isSafeInteger(n) && n >= 0

/**
 * Why generated questions were set aside, in the Plan's words: the version's
 * `excluded_by_reason`, or its stored items' first reasons when it has no summary.
 */
/** G13 (benchmark 1.57 excluded_detail): a set-aside candidate's structured reason, in words from its closed fields only. A
 *  permission refusal names what the app can't read and the grant it needs; a refused field names the field the view lacks. */
export function setAsideDetailText(d: GenerateExcludedDetail): string {
  if (d.privilege && d.securable_kind && d.securable_name) return `The app can't read ${d.securable_kind} ${d.securable_name}: grant ${d.privilege}`
  if (d.field) return `${setAsideReasonText(d.reason)}: the view lacks ${d.field}`
  if (d.condition) return `${setAsideReasonText(d.reason)} (${d.condition.toLowerCase().replace(/_/g, " ")})`
  return setAsideReasonWithWord(d.reason, d.undecidable)  // api 1.210: an undecidable check's word
}

export function setAsideReasonsOf(version: Pick<BenchmarkVersionInfo, "summary">, items: readonly BenchmarkItem[]): SetAsideReasons {
  const keys = new Map<string, number>()
  const byReason = version.summary?.excluded_by_reason
  // A class's count is split by its structured detail, which says each share in words instead of the class alone.
  const detail = Array.isArray(version.summary?.excluded_detail) ? (version.summary?.excluded_detail ?? []).filter((d) => isCount(d.count) && d.count > 0) : []
  const covered = new Map<string, number>()
  for (const d of detail) covered.set(d.reason, (covered.get(d.reason) ?? 0) + d.count)
  if (byReason != null && typeof byReason === "object") {
    for (const [key, n] of Object.entries(byReason)) {
      if (!isCount(n) || NOT_GENERATED_REASONS.has(key)) continue
      const left = Math.max(0, n - (covered.get(key) ?? 0))
      if (left > 0) keys.set(key, (keys.get(key) ?? 0) + left)
    }
  } else {
    for (const item of items) {
      if (!isSetAside(item)) continue
      const key = Array.isArray(item.qualification?.reasons) ? item.qualification.reasons[0] ?? "" : ""
      keys.set(key, (keys.get(key) ?? 0) + 1)
    }
  }
  const words = new Map<string, number>()
  for (const [key, n] of keys) words.set(setAsideReasonText(key), (words.get(setAsideReasonText(key)) ?? 0) + n)
  for (const d of detail) {
    const text = setAsideDetailText(d)
    words.set(text, (words.get(text) ?? 0) + d.count)
  }
  const reasons = [...words.entries()]
    .map(([text, count]) => ({ text, count }))
    .filter((r) => r.count > 0)
    .sort((a, b) => b.count - a.count || a.text.localeCompare(b.text))
  return { total: reasons.reduce((sum, r) => sum + r.count, 0), reasons }
}

/** A retired question's line, struck through; benchmark.yaml §9's retired reasons in plain words. */
export const RETIRED_TEXT: Readonly<Record<RetiredReason, string>> = {
  key_wrong: "Retired: the ground truth was marked wrong (benchmark fix)",
  route_failed: "Retired: its calculation no longer runs",
  rotated: "Retired: rotated out for a fresh question",
  stale: "Retired: its asset left the scope",
  over_target: "Retired: beyond the plan's target",
  rejected: "Retired: its pattern was rejected in review",
}
export const retiredText = (reason: string) => (Object.hasOwn(RETIRED_TEXT, reason) ? RETIRED_TEXT[reason as RetiredReason] : "Retired")

/** How many of the scope's runs before a version are read for its key-wrong fixes, newest first. */
export const FIX_RUNS_READ = 5

/** Where a key-wrong item's Benchmark fix is: the run that found it, whose Fixes list it. */
export interface FixLink {
  runId: string
  recommendationIds: readonly string[]
}

export type OpenBenchmarkFix = (runId: string, ids?: readonly string[]) => void

/** The scope's runs over a benchmark version before `version`, newest first, at most FIX_RUNS_READ: where a fix that retired an item in `version` was found. */
export function fixRunsOf(runs: readonly RunSummary[], scopeId: string, version: number): string[] {
  return runs
    .filter((r) => r.scope_id === scopeId && typeof r.benchmark_version === "number" && r.benchmark_version < version)
    .sort((a, b) => (b.benchmark_version! - a.benchmark_version!) || (b.started_at ?? "").localeCompare(a.started_at ?? ""))
    .slice(0, FIX_RUNS_READ)
    .map((r) => r.run_id)
}

/**
 * Keep every benchmark_fix for `question:<item_id>` from the newest matching run. Never mix runs.
 */
export function keyWrongFixesOf(items: readonly BenchmarkItem[], runs: readonly (RunRecommendations | null)[]): ReadonlyMap<string, FixLink> {
  const wanted = new Set(items.filter((i) => i.retired_reason === "key_wrong").map((i) => i.item_id))
  const out = new Map<string, FixLink>()
  for (const run of runs) {
    if (!run?.ready || !Array.isArray(run.groups)) continue
    for (const rec of flatRecommendations(run)) {
      if (rec.run_id != null && rec.run_id !== run.run_id) continue
      const itemId = isBenchmarkFix(rec) && typeof rec.target_ref === "string" && rec.target_ref.startsWith("question:") ? rec.target_ref.slice("question:".length) : null
      if (itemId == null || !wanted.has(itemId)) continue
      const link = out.get(itemId)
      if (link && link.runId !== run.run_id) continue
      const ids = link?.recommendationIds ?? []
      const id = rec.recommendation_id
      out.set(itemId, { runId: run.run_id, recommendationIds: id?.trim() && !ids.includes(id) ? [...ids, id] : ids })
    }
  }
  return out
}

/** ux-spec Screen 7's Regenerate row: what Regenerate asks first. */
export const regenerateText = (current: number, scopeVersion: number) =>
  `Create v${current + 1} from scope v${scopeVersion}? v${current} stays as it is; runs on v${current} keep their results. Held-out questions rotate.`
/**
 * The generated questions not among the N, with Why. Some are set aside before a question is
 * written, so the Set aside filter lists only `listed` of the k; the line says so when they differ.
 */
export const setAsideLineText = (k: number, n: number, listed = k) =>
  `Also: ${k} more generated ${k === 1 ? "question was" : "questions were"} set aside and ${k === 1 ? "isn't" : "aren't"} among the ${n}` +
  (listed < k ? `; ${listed} of them ${listed === 1 ? "is" : "are"} listed under Set aside` : "")
/** A version where nothing qualified. */
export const nothingGeneratedText = (reason: string | null) => `No questions could be generated: ${reason ?? "none qualified"}`

export const NO_ASSETS_TEXT = "0 assets with data"
/** A domain whose complete tag read shows no asset the app can see: hidden ones may exist (scope.yaml 1.20). */
export const NO_VISIBLE_ASSETS_TEXT = "0 assets the app can see"
/** The evaluation identity's access (getScopeAccess), as "Genie One can read 38 of 41" everywhere in the spec. */
export const CANT_READ_TEXT = "Genie One can't read"
/** The app's own read: the resolution couldn't read the domain or any of its assets (the spec's live summary). */
export const NO_KEY_POSSIBLE_TEXT = "Couldn't establish ground truth"
export const NO_QUESTIONS_TEXT = "no questions generated"

const UNREADABLE_ACCESS: ReadonlySet<string> = new Set(["missing", "cant_tell"])

/**
 * Coverage by domain, from the resolution the version was generated from. A question counts once,
 * under the first of the scope's domains that reached its asset; a question on an asset no domain reached keeps its
 * asset row. A domain with no question is named as not covered, with why. "Genie One can't read" needs the
 * identity's access for this resolution, observed, with every asset of the domain missing or can't tell; before
 * the identity is observed it isn't claimed.
 */
export function domainCoverageOf(
  items: readonly BenchmarkItem[],
  domains: readonly ScopeDomain[],
  resolution: Resolution,
  access: ScopeAccess | null = null,
): Coverage {
  const order = domains.map((d) => d.tag_key)
  const domainOf = new Map<string, string>()
  for (const asset of resolution.assets) {
    const reached = new Set(asset.included_because.filter((b) => b.via === "domain").map((b) => b.ref))
    const first = order.find((k) => reached.has(k))
    if (first != null) domainOf.set(asset.ref, first)
  }
  const byDomain = new Map<string, Partial<Record<QuestionShape, number>>>()
  const byAsset = new Map<string, Partial<Record<QuestionShape, number>>>()
  const seen = new Set<QuestionShape>()
  for (const item of items) {
    if (!isAskable(item) || item.item_kind !== "keyed") continue
    const asset = assetOf(item)
    const shape = shapeOf(item)
    if (asset == null || shape == null) continue
    const domain = domainOf.get(asset)
    const into = domain != null ? byDomain : byAsset
    const key = domain ?? asset
    const row = into.get(key) ?? {}
    row[shape] = (row[shape] ?? 0) + 1
    into.set(key, row)
    seen.add(shape)
  }
  const domainsExcluded = (reason: (r: string) => boolean) =>
    new Set(resolution.excluded.filter((e) => e.kind === "domain" && reason(e.reason)).map((e) => e.ref))
  const noneVisible = domainsExcluded((r) => r === "no_visible_tagged_assets")
  const unreadable = domainsExcluded((r) => r !== "excluded_by_user" && r !== "no_visible_tagged_assets")
  const observed = access != null && access.identity === "observed" && access.scope_version === resolution.scope_version
  const accessOf = new Map(observed && Array.isArray(access.assets) ? access.assets.map((a) => [a.ref, a.status]) : [])
  const rows: CoverageRow[] = []
  const notCovered: Coverage["notCovered"] = []
  for (const d of domains) {
    const label = domainPathText(d.tag_key)  // From the tag key, never a stored resource path
    const counts = byDomain.get(d.tag_key)
    if (counts != null) {
      rows.push({ key: `domain:${d.tag_key}`, label, code: false, counts })
      continue
    }
    const assets = resolution.assets.filter((a) => a.included_because.some((b) => b.via === "domain" && b.ref === d.tag_key))
    const why = noneVisible.has(d.tag_key)
      ? NO_VISIBLE_ASSETS_TEXT
      : unreadable.has(d.tag_key) || (assets.length > 0 && assets.every((a) => a.status === "no_metadata_access"))
      ? NO_KEY_POSSIBLE_TEXT
      : assets.length === 0
        ? NO_ASSETS_TEXT
        : assets.every((a) => UNREADABLE_ACCESS.has(accessOf.get(a.ref) ?? ""))
          ? CANT_READ_TEXT
          : NO_QUESTIONS_TEXT
    notCovered.push({ label, why })
  }
  rows.push(...assetRows(byAsset, kindsOf(items), (ref) => `asset:${ref}`))
  return { shapes: SHAPES.filter((s) => seen.has(s)), by: "domain", rows, notCovered }
}

export const notCoveredText = (notCovered: Coverage["notCovered"]) =>
  `⚠ Not covered: ${notCovered.map((n) => `${n.label} (${n.why})`).join(", ")}`

/** Why a version's domains can't be shown: its scope version is unknown, or its scope can't be read at that version. */
export type DomainNote = "unknown" | "unread"
export interface VersionDomains {
  /** The domains and resolution a version's coverage is by; null when there are none or they can't be shown. */
  at: { domains: ScopeDomain[]; resolution: Resolution } | null
  note: DomainNote | null
}
export const NO_VERSION_DOMAINS: VersionDomains = { at: null, note: null }

/**
 * A version's domains come from the scope read at its own scope version. A read with no domains
 * (the version had none) is asset coverage with no line. A read that is missing, or carries another version's
 * resolution, claims no domains and says so, never another version's.
 */
export function versionDomainsOf(read: Scope | null, scopeVersion: number): VersionDomains {
  const domains = read?.definition?.domains
  if (!Array.isArray(domains) || domains.length === 0) return NO_VERSION_DOMAINS
  const resolution = read?.resolution
  if (resolution == null || resolution.scope_version !== scopeVersion) return { at: null, note: "unread" }
  return { at: { domains, resolution }, note: null }
}

/** The one line for a version whose domains aren't shown: the coverage below is by asset. */
export const domainNoteText = (note: DomainNote, scopeVersion: number | null) =>
  note === "unknown" || scopeVersion == null
    ? "Coverage by domain isn't shown: this version's scope version is unknown. Coverage is by asset."
    : `Coverage by domain isn't shown: couldn't read scope version ${scopeVersion}. Coverage is by asset.`

const IMPORTED_KIND_TEXT = { target: "What we want", must_never_break: "Must never break" } as const
export const importedKindText = (kind: ImportedSet["kind"]) => IMPORTED_KIND_TEXT[kind]

/** "What we want: {file} (n) ✓ · Must never break: {file} (n)", each kind "none" when the version has no set of it. */
export function importedSetsParts(sets: ImportedSets | null | undefined): string[] {
  const one = (kind: ImportedSet["kind"], set: ImportedSet | null | undefined) =>
    `${IMPORTED_KIND_TEXT[kind]}: ${set != null ? `${set.file} (${set.question_count}) ✓` : "none"}`
  return [one("target", sets?.target), one("must_never_break", sets?.must_never_break)]
}

export const hasImportedSets = (sets: ImportedSets | null | undefined) => sets?.target != null || sets?.must_never_break != null

/** The imported sets' file names; empty when the version names none, so no banner claims a file. */
export const importedFilesOf = (sets: ImportedSets | null | undefined): string[] =>
  [sets?.target?.file, sets?.must_never_break?.file].filter((f): f is string => typeof f === "string" && f.trim() !== "")

/** AC-WI-UX2-13.17's banner: a scope whose only questions are imported says so, and that they have no level. */
export const importedOnlyText = (files: readonly string[]) =>
  `Imported set only: ${files.join(", ")}. Imported questions have no ground truth level.`

/** The plan forecast beside the share, in the Benchmark's sentence; null when there is no share. */
export function forecastLineText(share: ForecastShare | null | undefined): string | null {
  if (share == null || typeof share.value !== "number" || !Number.isFinite(share.value)) return null
  return `Plan forecast: about ${Math.round(share.value * 100)}% Certified or Defined`
}

export interface VersionDiff {
  added: BenchmarkItem[]
  retired: BenchmarkItem[]
  /** A withheld definition is not evidence of zero changes. */
  changed: BenchmarkItem[] | null
  fields: ReadonlyMap<string, string>
}

const sourceIds = (refs?: readonly { kind: string; ref: string }[] | null) =>
  refs?.map(({ kind, ref }) => JSON.stringify([kind, ref])).sort() ?? null

/** Display comparison only, never approval eligibility. Keep ordered operands (including BETWEEN)
 * intact; compare sets independently of their order. Never compare previews or execution IDs. */
function calculationOf(route: BenchmarkItem["golden_route"]) {
  if (!route) return null
  const { agent, corroboration, cross, curated } = route
  return [
    route.kind, route.sql, route.measure, sourceIds(route.asset_refs), route.group_by?.slice().sort(),
    route.filters?.map(({ dimension, op, values }) =>
      JSON.stringify([dimension, op, op === "in" ? values.slice().sort() : values])).sort(),
    route.time_grain, route.as_of, route.timezone, route.run_as,
    curated && [curated.source, curated.ref], agent && [agent.agent_id, agent.question_source, agent.question_fallback],
    corroboration && [corroboration.agreed, corroboration.models.slice().sort()],
    cross && [cross.parts.map(p => [p.asset_ref, p.measure, p.level]), cross.shared, cross.join.evidence, cross.join.level, cross.combination.op],
  ]
}

function comparisonFields(item: BenchmarkItem): Record<string, unknown> {
  const { correction, golden_route: route, provenance, qualification, turns } = item
  const repair = qualification.repair
  return {
    Calculation: calculationOf(route),
    Expectations: [
      item.expect, Object.keys(item.personas).sort().map(id => [id, item.personas[id].expect]),
      sourceIds(route?.accepted_sources), correction?.expected_answer, correction?.expected_facts.slice().sort() ?? [],
      sourceIds(correction?.expected_sources),
    ],
    Meaning: [item.question, item.restatement, item.item_kind],
    "Follow-up": turns.map(t => [t.turn, t.question, t.restatement, calculationOf(t.golden_route), sourceIds(t.golden_route?.accepted_sources)]),
    Level: keyWordOf(item.key_strength),
    Qualification: [qualification.state, repair?.attempted, repair?.outcome, repair?.failed_before.slice().sort()],
    Provenance: [provenance.origin, provenance.source, route?.flags?.slice().sort() ?? []],
  }
}

/**
 * AC-WI-UX2-13.10's Compare: what a run on the newer version asks that the older didn't (added), what it no longer
 * asks (retired), and what changed in the visible definitions of questions both versions ask.
 * An item keeps its item_id from version to version (benchmark.yaml §5).
 */
export function versionDiffOf(older: readonly BenchmarkItem[], newer: readonly BenchmarkItem[], keysHidden = false): VersionDiff {
  const askable = (items: readonly BenchmarkItem[]) => new Map(items.filter(isAskable).map((i) => [i.item_id, i]))
  const before = askable(older)
  const after = askable(newer)
  const added = [...after.values()].filter((i) => !before.has(i.item_id))
  const retired = [...before.values()].filter((i) => !after.has(i.item_id))
  const fields = new Map<string, string>()
  const changed = keysHidden ? null : [...after.values()].filter((i) => {
    const was = before.get(i.item_id)
    if (!was) return false
    const old = comparisonFields(was)
    const current = comparisonFields(i)
    const differences = Object.keys(current).filter(key => JSON.stringify(old[key]) !== JSON.stringify(current[key]))
    if (differences.length) fields.set(i.item_id, differences.join(", "))
    return differences.length > 0
  })
  return { added, retired, changed, fields }
}

/** An older version's line. `runs` null while unknown; `more` when the run list was cut at its limit. */
export function olderVersionText(version: number, runs: number | null, more: boolean): string {
  const used = runs == null ? "" : ` (used by ${runs}${more ? "+" : ""} ${runs === 1 && !more ? "run" : "runs"})`
  return `v${version}${used}, read-only. Runs on it keep their results.`
}

export const NOTHING_GENERATED_FIXES_TEXT = "Usual fixes: change the plan, or add certified metric views or curated SQL to the scope, then regenerate."
