/**
 * Pure helpers for the UX v2 screens (-02): how a percentage, a
 * change and a fix's pipeline read. Copy follows the UX spec's "Experience
 * design v2"; the screens and the fixture invariants share these.
 */
import { OWNER_ROLE_LABEL, grantStatusOf, hasVersionLabel, isTerminalStatus, reasonText, sortRunsNewestFirst } from "@/lib/genie-one-eval"
import { attentionCount } from "@/lib/genie-one-eval-setup"
import type {
  ChangeReason,
  ChangeSummary,
  EvalRunStatus,
  FixState,
  GenieOneEvalConfig,
  QuestionSetInfo,
  Recommendation,
  RunHeadline,
  RouteStageId,
  RunRecommendations,
  RunSummary,
} from "@/types"

/** A whole percentage of `part` over `whole`, half up. */
export function pctOf(part: number, whole: number): number {
  return Math.round((100 * part) / whole)
}

/** "70% (26 of 37)". */
export function accuracyText(right: number, of: number): string {
  return `${pctOf(right, of)}% (${right} of ${of})`
}

/** A change in points, as the runs table writes it: "▼ 6", "▲ 3", "–" for none. */
export function arrowText(points: number): string {
  if (points < 0) return `▼ ${-points}`
  if (points > 0) return `▲ ${points}`
  return "–"
}

export type V2Status =
  | "right" | "wrong" | "not_evaluable" | "regressed" | "improved" | "running" | "failed"
  | "unchanged" | "not_run" | "not_comparable" | "baseline"

/** How each status shows: an icon, a word and a colour, never colour alone; `term` is its glossary entry. */
/** A status pill's tone (the UX spec's Visual rules: Status). */
export type Tone = "right" | "wrong" | "warning" | "info" | "neutral" | "accent"

export const STATUS_DISPLAY: Readonly<Record<V2Status, { icon: string; word: string; tone: Tone; term: string | null }>> = {
  right: { icon: "✓", word: "Right", tone: "right", term: null },
  wrong: { icon: "✕", word: "Wrong", tone: "wrong", term: null },
  not_evaluable: { icon: "?", word: "Not evaluable", tone: "neutral", term: "not_evaluable" },
  regressed: { icon: "✕", word: "Regressed", tone: "wrong", term: "regressed_improved" },
  improved: { icon: "✓", word: "Improved", tone: "right", term: "regressed_improved" },
  running: { icon: "◐", word: "Running", tone: "info", term: null },
  failed: { icon: "✕", word: "Failed", tone: "wrong", term: null },
  unchanged: { icon: "–", word: "Unchanged", tone: "neutral", term: null },
  not_run: { icon: "○", word: "Not run", tone: "neutral", term: null },
  not_comparable: { icon: "≠", word: "Not comparable", tone: "neutral", term: null },
  baseline: { icon: "★", word: "Baseline", tone: "accent", term: "baseline" },
}

/** The fix pipeline's counts. Cumulative: every fix was proposed, and a verified fix has been applied. */
export interface FixCounts {
  proposed: number
  applied: number
  verified: number
  /** Applied fixes and retested ones short of evidence: each is for a retest (the batch label counts both). */
  awaiting: number
  /** Retested fixes short of evidence, counted on their own, so a retested fix never reads as not retested. */
  notEnough: number
  retesting: number
  noEffect: number
  regressed: number
}

export function fixCounts(states: readonly FixState[]): FixCounts {
  const n = (keep: (s: FixState) => boolean) => states.filter(keep).length
  return {
    proposed: states.length,
    applied: n((s) => s !== "proposed"),
    verified: n((s) => s === "verified"),
    awaiting: n((s) => s === "applied" || s === "not_enough_evidence"),
    notEnough: n((s) => s === "not_enough_evidence"),
    retesting: n((s) => s === "retesting"),
    noEffect: n((s) => s === "no_effect"),
    regressed: n((s) => s === "regressed"),
  }
}

/** The batch retest button's label, or null when no applied fix awaits a retest. */
export function retestAllLabel(counts: Pick<FixCounts, "awaiting">): string | null {
  return counts.awaiting > 0 ? `Retest applied fixes (${counts.awaiting})` : null
}

export type SetupIndicator =
  | { kind: "ready" }
  | { kind: "optional"; count: number }
  | { kind: "required"; count: number }
  | { kind: "unknown" }

/**
 * The header's setup indicator. Required: a required grant that's missing, the
 * app not configured, or a backend that says a run can't start. Unknown ("?"):
 * no config, or a required check of the app's own identity that couldn't run.
 * Optional: an optional grant that's missing or couldn't be checked. A required
 * check only a run can make (the evaluation identity's, or `source: run`)
 * blocks nothing.
 */
export function setupIndicatorOf(config: GenieOneEvalConfig | null | undefined): SetupIndicator {
  if (config == null) return { kind: "unknown" }
  // only a source-config row blocks, as the backend's missing_required counts;
  // a run-recorded required row that's missing never makes a required count while runs can start
  const missing = config.grants.filter((g) => g.required && g.source !== "run" && grantStatusOf(g) === "missing").length
    + (config.configured ? 0 : 1)
  const required = missing === 0 && !config.can_start ? 1 : missing
  if (required > 0) return { kind: "required", count: required }
  const unchecked = config.grants.some((g) =>
    g.required && g.identity === "app_sp" && g.source !== "run" && grantStatusOf(g) === "unknown")
  if (unchecked) return { kind: "unknown" }
  // The optional count is the Improves results group's to-look-at count, one function for both,
  // with S1's run-recorded required rows that are missing: still to fix, never blocking.
  const runRecorded = config.grants.filter((g) => g.required && g.source === "run" && grantStatusOf(g) === "missing").length
  const optional = attentionCount(config, "improves") + runRecorded
  return optional > 0 ? { kind: "optional", count: optional } : { kind: "ready" }
}

export function setupIndicatorText(indicator: SetupIndicator): string {
  switch (indicator.kind) {
    case "ready": return "Setup: ✓"
    case "optional": return `Setup: ${indicator.count} optional`
    case "required": return `Setup: ${indicator.count} required`
    case "unknown": return "Setup: ?"
  }
}

/** A run as the breadcrumb names it, in local time: "Run of 6 Nov, 14:02"; "Run" when the time doesn't parse. */
export function runLabel(startedAt: string): string {
  const d = new Date(startedAt)
  if (Number.isNaN(d.getTime())) return "Run"
  const day = d.toLocaleDateString("en-GB", { day: "numeric", month: "short" })
  const time = d.toLocaleTimeString("en-GB", { hour: "2-digit", minute: "2-digit", hour12: false })
  return `Run of ${day}, ${time}`
}

// JUDGE-1 (api 1.195): no judge-trust words. An AI judge's verdict counts with its reason;
// judge quality is a release test, never a per-run state a user reads.

/** Who a run asked as: the asking group (new runs), the evaluation principal or the app (history only). */
export type AnsweredAs = "group" | "eval_sp" | "app" | "unknown"

/** Who Genie One answered as, from a run's `eval_identity`. */
export function answeredAsOf(evalIdentity: string | null | undefined): AnsweredAs {
  if (evalIdentity === "group" || evalIdentity === "eval_sp" || evalIdentity === "app") return evalIdentity
  return "unknown"
}

/**
 * Who Genie One answered as, in words, for every screen that says it; null when the run didn't record it. A run of
 * `app` predates asking groups and a run of `eval_sp` predates their removal: each says how it asked, and a `group`
 * run names its group (answeredAsText).
 */
export const ANSWERED_AS_WORDS: Readonly<Record<AnsweredAs, string | null>> = {
  group: "Asked as the asking group",
  eval_sp: "Asked as the evaluation principal",
  app: "Asked as the app, before asking groups",
  unknown: null,
}

/** An application ID (a UUID) where a name should be: never shown as the name. */
const LOOKS_LIKE_AN_ID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i

/**
 * The asking group's display name a group run recorded (`eval_principal_name`); null for any other run, a run with no
 * name, or a name that is an application ID. Screens show this, never eval_principal.
 */
export function askingGroupNameOf(run: Pick<RunSummary, "eval_identity" | "eval_principal_name"> | null | undefined): string | null {
  const name = run?.eval_principal_name
  return run != null && answeredAsOf(run.eval_identity) === "group" && typeof name === "string" && name.trim() !== ""
    && !LOOKS_LIKE_AN_ID.test(name.trim())
    ? name.trim()
    : null
}

/**
 * The one way every screen names who Genie One answers as. A group run shows its group's name when it recorded one:
 * "the asking group (name)", or the words alone; the history kinds show their own words. Null when the run didn't
 * record who.
 */
export function answeredAsText(evalIdentity: string | null | undefined, name?: string | null): string | null {
  const kind = answeredAsOf(evalIdentity)
  if (kind === "unknown") return null
  if (kind !== "group") return ANSWERED_AS_WORDS[kind]
  const shown = askingGroupNameOf({ eval_identity: kind, eval_principal_name: name ?? null })
  return shown == null ? ANSWERED_AS_WORDS.group : `${ANSWERED_AS_WORDS.group} (${shown})`
}

// ----- The scope: a question set (-04, -08) -----

/** The backend's set key (openapi 1.21 baseline): the scope with "-" as "_", and the kind. */
export function setKeyOf(scope: string, kind: string | null | undefined): string {
  return `${scope.replace(/-/g, "_")}|${kind ?? ""}`
}

/** One card on Home: a question set's listed versions and its runs, newest first. */
export interface SetGroup {
  key: string
  name: string
  /** The newest listed version, or null for a set only its runs know (it can't be run from here). */
  current: QuestionSetInfo | null
  versions: QuestionSetInfo[]
  runs: RunSummary[]
}

const VERSION_LABEL = /\s*\(v[0-9a-f]{8}\)$/

function baseName(name: string): string {
  return name.replace(VERSION_LABEL, "")
}

/** A benchmark version's dataset, `<catalog>.<schema>.benchmark_<key>__b<N>` (mlflow_conventions 1.7). */
const BENCHMARK_REF = /\.benchmark_([a-z0-9_]{1,64})__b([1-9][0-9]*)$/

/**
 * A run's set name in words. A benchmark run's stored name is its dataset's table name, which is never shown
 * (the display rule): it reads as its scope (or authored benchmark) and version, "slice-2 · benchmark v1".
 */
function runSetName(run: Pick<RunSummary, "question_set_ref" | "question_set_name"> & Partial<Pick<RunSummary, "scope_id" | "benchmark_id" | "benchmark_version">>): string {
  const benchmark = BENCHMARK_REF.exec(run.question_set_ref)
  if (benchmark == null) return baseName(run.question_set_name)
  const owner = run.scope_id || run.benchmark_id || benchmark[1]
  return `${owner} · benchmark v${runBenchmarkVersion(run)}`
}

/**
 * The benchmark version a run asked: its recorded benchmark_version (a scope's generated benchmark), else the version
 * its dataset names (benchmark_<key>__b<N>, how a Chat-written or curated benchmark's run records it). Null for a
 * run of a question-set file. The backend's review context reads a run's version the same way.
 */
export function runBenchmarkVersion(run: Pick<RunSummary, "question_set_ref"> & Partial<Pick<RunSummary, "benchmark_version">>): number | null {
  if (run.benchmark_version != null) return run.benchmark_version
  const benchmark = BENCHMARK_REF.exec(run.question_set_ref)
  return benchmark == null ? null : Number(benchmark[2])
}

const KIND_WORDS: Readonly<Record<string, string>> = { target: "Target", must_never_break: "Must never break" }

/**
 * Two cards of one name say what tells them apart: their kind when it differs, else where the set lives
 * (a YAML file, an evaluation dataset, or no longer listed), else their order.
 */
function nameApart(groups: SetGroup[]): void {
  const byName = new Map<string, SetGroup[]>()
  for (const g of groups) byName.set(g.name, [...(byName.get(g.name) ?? []), g])
  for (const same of byName.values()) {
    if (same.length < 2) continue
    const kindOf = (g: SetGroup) => {
      const kind = g.current?.kind ?? g.runs.find((r) => r.set_kind != null)?.set_kind ?? null
      return kind == null ? "kind not known" : KIND_WORDS[kind] ?? kind
    }
    const whereOf = (g: SetGroup) => (g.current == null ? "no longer listed" : g.current.source === "dataset" ? "evaluation dataset" : "YAML file")
    const kinds = new Set(same.map(kindOf))
    const wheres = new Set(same.map(whereOf))
    same.forEach((g, i) => {
      const tags = [...(kinds.size > 1 ? [kindOf(g)] : []), ...(wheres.size > 1 ? [whereOf(g)] : [])]
      g.name = `${g.name} · ${tags.length > 0 ? tags.join(", ") : String(i + 1)}`
    })
  }
}

/**
 * Home's cards. A listed set without a validation error is keyed by its scope
 * (its name without one) and kind; a run joins the set whose version it ran,
 * by ref, under the run's own kind. A run of a set no longer listed keeps a
 * card of its own, named from the run (a benchmark run by its scope and version).
 * Two cards of one name say what tells them apart.
 */
export function groupSets(sets: readonly QuestionSetInfo[], runs: readonly RunSummary[]): SetGroup[] {
  const groups = new Map<string, SetGroup>()
  const byRef = new Map<string, QuestionSetInfo>()
  const group = (key: string, name: string) => {
    let g = groups.get(key)
    if (g == null) {
      g = { key, name, current: null, versions: [], runs: [] }
      groups.set(key, g)
    }
    return g
  }
  for (const set of sets) {
    if (set.error != null) continue
    byRef.set(set.ref, set)
    const g = group(setKeyOf(set.scope ?? baseName(set.name), set.kind), set.scope ?? baseName(set.name))
    g.versions.push(set)
    if (g.current == null) g.current = set
  }
  for (const run of runs) {
    const set = byRef.get(run.question_set_ref)
    const g = set != null
      ? group(setKeyOf(set.scope ?? baseName(set.name), run.set_kind ?? set.kind), set.scope ?? baseName(set.name))
      : group(`run:${setKeyOf(baseName(run.question_set_name), run.set_kind)}`, runSetName(run))
    g.runs.push(run)
  }
  for (const g of groups.values()) g.runs = sortRunsNewestFirst(g.runs)
  const out = [...groups.values()]
  nameApart(out)
  return out
}

/**
 * A run's set as Home names it now: the listed version it ran, else the run's name without its version label (a
 * benchmark run by its scope and version, never its table name).
 */
export function setNameOfRun(
  sets: readonly QuestionSetInfo[] | null,
  run: Pick<RunSummary, "question_set_ref" | "question_set_name"> & Partial<Pick<RunSummary, "scope_id" | "benchmark_id" | "benchmark_version">>,
): string {
  const set = sets?.find((s) => s.ref === run.question_set_ref && s.error == null) ?? null
  return set != null ? set.scope ?? baseName(set.name) : runSetName(run)
}

/** The group a route's `?set=<ref>` names: by a listed version's ref, else a run's. */
export function groupOfRef(groups: readonly SetGroup[], ref: string): SetGroup | null {
  return groups.find((g) => g.versions.some((v) => v.ref === ref))
    ?? groups.find((g) => g.runs.some((r) => r.question_set_ref === ref))
    ?? null
}

/** The ref a group's links carry. */
export function refOfGroup(group: SetGroup): string {
  return group.current?.ref ?? group.runs[0].question_set_ref
}

/** A retest asks only its fixes' questions, so its figures aren't the set's. */
export function isRetest(run: Pick<RunSummary, "retest_of">): boolean {
  return run.retest_of != null
}

/** "Retest of 2 fixes", "Retest of 1 fix". */
export function retestText(fixes: number): string {
  return `Retest of ${fixes === 1 ? "1 fix" : `${fixes} fixes`}`
}

/** the follow-up questions prepare held out of a run. */
export function followUpsHeldText(count: number): string {
  return count === 1
    ? "1 follow-up question wasn't asked: conversations aren't built yet"
    : `${count} follow-up questions weren't asked: conversations aren't built yet`
}

/** The newest full run with results: the one the screens show. */
export function shownRunOf(runs: readonly RunSummary[]): RunSummary | null {
  return runs.find((r) => (r.status === "succeeded" || r.status === "partial") && !isRetest(r)) ?? null
}

/** The run the trend stars: the shown run's baseline, else any run's. */
export function baselineIdOf(runs: readonly RunSummary[], shown: RunSummary | null): string | null {
  return shown?.baseline?.run_id ?? runs.find((r) => r.baseline != null)?.baseline?.run_id ?? null
}

export type SetState = "regressed" | "running" | "failed" | "not_run" | "improved" | "unchanged" | "baseline" | "not_comparable"

/** The newest full run, whatever its status: a retest never stands for the set. */
export function latestFullRunOf(runs: readonly RunSummary[]): RunSummary | null {
  return runs.find((r) => !isRetest(r)) ?? null
}

/** Comparable, yet no question was evaluable in both runs (api 1.21 still says comparable): nothing to count. */
export function nothingInBoth(vs: ChangeSummary | null | undefined): boolean {
  return vs?.comparable === true && (vs.evaluable_in_both ?? 0) === 0
}

export const NOTHING_IN_BOTH_TEXT = "No question was evaluable in both runs, so nothing can be compared."

/** A partial run's figures cover only what was answered (ux-spec, Partial). */
export const PARTIAL_EXPLANATION = "Some repeats errored. The figure covers what was answered."

/** What never measures (the plan's UX v2 preamble): listed, never shown as a value. */
export const NOT_MEASURED_IN_M2 = ["from certified sources", "judge agreement", "safety"] as const

/** A card's state: the newest full run's, when it's going or failed; else the shown run's change. */
export function setStateOf(runs: readonly RunSummary[]): SetState {
  const latest = latestFullRunOf(runs)
  if (latest != null && !isTerminalStatus(latest.status)) return "running"
  if (latest?.status === "failed") return "failed"
  const shown = shownRunOf(runs)
  if (shown == null) return "not_run"
  const vs = shown.vs_baseline
  if (vs == null || !vs.comparable || nothingInBoth(vs)) return vs?.reason === "is_baseline" ? "baseline" : "not_comparable"
  if ((vs.regressed ?? 0) > 0) return "regressed"
  if ((vs.improved ?? 0) > 0) return "improved"
  return "unchanged"
}

/** "Needs attention" (ux-spec Screen 1): regressed, running, failed to run, not run, then the rest. */
const ATTENTION: Readonly<Record<SetState, number>> = {
  regressed: 0, running: 1, failed: 2, not_run: 3, improved: 4, unchanged: 4, baseline: 4, not_comparable: 4,
}

export type HomeSort = "attention" | "name"

export function sortGroups(groups: readonly SetGroup[], sort: HomeSort): SetGroup[] {
  const byName = (a: SetGroup, b: SetGroup) => a.name.localeCompare(b.name) || a.key.localeCompare(b.key)
  return [...groups].sort((a, b) =>
    sort === "attention" ? ATTENTION[setStateOf(a.runs)] - ATTENTION[setStateOf(b.runs)] || byName(a, b) : byName(a, b))
}

/** The shown percentage, null when nothing was evaluable. */
export function headlinePct(headline: Pick<RunHeadline, "right" | "evaluable">): number | null {
  return headline.right == null || headline.evaluable === 0 ? null : pctOf(headline.right, headline.evaluable)
}

/** "26 of 37 right"; null with nothing evaluable, which never reads as 0. */
export function headlineCountText(headline: Pick<RunHeadline, "right" | "evaluable">): string | null {
  return headline.right == null || headline.evaluable === 0 ? null : `${headline.right} of ${headline.evaluable} right`
}

/**
 * The headline's not-evaluable questions by reason, most first. A key is the
 * row check's reason, else its outcome (no reason recorded), else not_graded.
 */
export function notEvaluableRows(headline: Pick<RunHeadline, "not_evaluable_by_reason">): { code: string; text: string; count: number }[] {
  return Object.entries(headline.not_evaluable_by_reason)
    .filter(([, n]) => n > 0)
    .map(([code, count]) => ({ code, count, text: code === "not_evaluable" ? "No reason was recorded" : reasonText(code) ?? code }))
    .sort((a, b) => b.count - a.count || a.code.localeCompare(b.code))
}

/**
 * The change in points, as the difference of the two shown percentages, so the
 * arrow always agrees with the two figures beside it (ux-spec mock-ups). Null
 * unless both percentages cover the same questions: a comparable pair on one
 * version, neither partial, the run not a retest.
 */
export function arrowPoints(run: Pick<RunSummary, "headline" | "vs_baseline" | "retest_of">, baseline: Pick<RunSummary, "headline"> | null): number | null {
  const vs = run.vs_baseline
  if (!vs?.comparable || vs.versions_differ || nothingInBoth(vs) || isRetest(run)) return null
  if (run.headline == null || baseline?.headline == null || run.headline.partial || baseline.headline.partial) return null
  const a = headlinePct(run.headline)
  const b = headlinePct(baseline.headline)
  return a == null || b == null ? null : a - b
}

/**
 * The pre-walk review 3.7: the one rule for a change, every screen's (G-JDG-09): the difference of the two percentages
 * as they are shown, each rounded as headlinePct rounds it, so the arrow is always the visible arithmetic. 62.5%
 * against 38.4% reads 63% and 38%, ▲ 25, on the scope list as on the Overview.
 */
export function pointsBetween(now: number, before: number): number {
  return Math.round(now * 100) - Math.round(before * 100)
}

/** "▼ 6 pts", "▲ 3 pts", "no change". */
export function arrowPtsText(points: number): string {
  return points === 0 ? "no change" : `${arrowText(points)} pts`
}

/** Why a pair can't be compared, in words (openapi 1.21 ChangeSummary.reason). */
export const CHANGE_REASON_TEXT: Readonly<Record<ChangeReason, string>> = {
  no_baseline: "no baseline yet",
  is_baseline: "this run is the baseline",
  other_set: "another question set",
  not_ready: "a run without results",
  other_identity: "another identity",
  identity_unknown: "who answered isn't recorded",
  nothing_shared: "no questions in common",
}

/** A reason's words; one this version doesn't know shows as itself. */
export function changeReasonWords(reason: string | null): string | null {
  return reason == null ? null : Object.hasOwn(CHANGE_REASON_TEXT, reason) ? CHANGE_REASON_TEXT[reason as ChangeReason] : reason
}

/** "not comparable (another identity)". */
export function notComparableText(reason: string | null): string {
  const words = changeReasonWords(reason)
  return words == null ? "not comparable" : `not comparable (${words})`
}

/** The baseline run of a set's runs, when it's listed. */
export function baselineRunOf(run: Pick<RunSummary, "baseline">, runs: readonly RunSummary[]): RunSummary | null {
  const id = run.baseline?.run_id
  return id == null ? null : runs.find((r) => r.run_id === id) ?? null
}

/** Fixes waiting by owner role, most first: [["Curator", 2], ["Agent author", 1]]. */
export function fixesWaitingRows(waiting: Readonly<Record<string, number>>): [string, number][] {
  return Object.entries(waiting)
    .filter(([, n]) => n > 0)
    .map(([role, n]): [string, number] => [roleLabel(role), n])
    .sort((a, b) => b[1] - a[1] || a[0].localeCompare(b[0]))
}

export function roleLabel(role: string): string {
  return Object.hasOwn(OWNER_ROLE_LABEL, role) ? OWNER_ROLE_LABEL[role] : role
}

/** "2 fixes waiting for the curator · 1 fix waiting for the agent author", or "No fixes waiting". */
export function fixesWaitingText(waiting: Readonly<Record<string, number>>): string {
  const rows = fixesWaitingRows(waiting)
  if (rows.length === 0) return "No fixes waiting"
  return rows.map(([label, n]) => `${n} ${n === 1 ? "fix" : "fixes"} waiting for the ${label.toLowerCase()}`).join(" · ")
}

/**
 * Design §6.5's steps on the path: package/diagnosis.yaml `steps`, the one label map (3 W3-1). A step
 * names where on the path the answer went wrong, as a stage, never what went right. Every screen that names a step
 * reads this map: the question panel's "Where it went wrong", Fixes' cause line, the causes lists and the path map.
 */
export const STEP_LABEL: Readonly<Record<number, string>> = {
  1: "Understanding the question",
  2: "Finding the sources",
  3: "Routing",
  4: "Querying",
  5: "Answering",
  6: "Keeping track",
}

/** The route's stages (api RouteStageId) on the miss path's steps, so the path map names them from the same map. */
const STAGE_STEP: Readonly<Record<Exclude<RouteStageId, "question">, number>> = {
  understood: 1,
  found_sources: 2,
  routed: 3,
  queried: 4,
  answered: 5,
}

/** A route stage in words: its step's label; the question itself is "Question". */
export function stageLabel(stage: RouteStageId): string {
  return stage === "question" ? "Question" : STEP_LABEL[STAGE_STEP[stage]]
}

/** package/diagnosis.yaml categories: each one's label and step. */
export const CATEGORY: Readonly<Record<string, { label: string; step: number | null }>> = {
  misunderstood_question: { label: "Misunderstood the question", step: 1 },
  hidden_from_identity: { label: "Hidden from this identity", step: 2 },
  missing_context: { label: "Missing context", step: 2 },
  uncertified_source: { label: "Cited a less certified source than the expected one", step: 2 },  // diagnosis 1.26 (FD-15)
  stale_context: { label: "Stale context", step: 2 },
  conflicting_definitions: { label: "Conflicting definitions", step: 2 },
  vague_context: { label: "Vague context", step: 2 },
  out_of_scope_source: { label: "Used a source outside the scope", step: 2 },  // diagnosis 1.19 (lane Q26j)
  too_much_access: { label: "Could see an asset outside its scope", step: 2 },  // diagnosis 1.24 (lane FX-1)
  ambiguous_repeatable: { label: "Genie One isn't sure", step: 4 },  // diagnosis 1.22 (lane J2, RT-1)
  out_of_scope_agent: { label: "Handed to an agent outside the scope", step: 3 },
  wrong_agent: { label: "Asked the wrong agent", step: 3 },
  wrong_query_in_agent: { label: "Wrong query inside an agent", step: 4 },
  benchmark_fix: { label: "Benchmark fix", step: 4 },
  unsupported_claim: { label: "Unsupported claim", step: 5 },
  lost_track: { label: "Lost track of the conversation", step: 6 },
  access_alert: { label: "Access alert", step: null },
}

/** Owners named by the person or group that owns the asset; every other role by its label. */
const NAMED_OWNER_ROLES = new Set(["source_owner", "metric_view_author"])

/** "Dana Lee" for a source owner, "Curator" for a curator; a fallback owner reads as its role. */
export function ownerShortText(ownerRole: string, ownerRef: string): string {
  if (NAMED_OWNER_ROLES.has(ownerRole) && ownerRef.trim() !== "" && !ownerRef.startsWith("platform_admin:")) return ownerRef
  return roleLabel(ownerRole)
}

/** The Questions filter's name for the headline's wrong answers. */
export const WRONG_ANSWERS_LABEL = "Wrong answers"

/**
 * The pre-walk review 3.2 (api 1.140): the questions "Wrong answers" opens, exactly the headline's own
 * (`wrong_question_ids`). From a backend before 1.140, a curated run's accuracy measure's failed IDs (the same
 * questions there), and nothing for a benchmark run, whose measure counts other questions.
 */
export function wrongIdsOf(headline: Pick<RunHeadline, "wrong_question_ids"> | null, benchmark: boolean,
  measureFailedIds: readonly string[] | null): readonly string[] | null {
  if (headline?.wrong_question_ids != null) return headline.wrong_question_ids
  return benchmark ? null : measureFailedIds
}

/** The pre-walk review 3.11: the changes card's one title, on the Overview and the Summary. */
export const CHANGES_FROM_BASELINE = "Changes from the baseline"

/** One row of "Where it goes wrong". */
export interface CauseRow {
  category: string
  label: string
  step: number | null
  stepLabel: string | null
  questionIds: string[]
  owners: string[]
}

function stringList(value: unknown): string[] {
  return Array.isArray(value) ? value.filter((x): x is string => typeof x === "string") : []
}

/**
 * The run's misses by cause: its recommendations grouped by category, with
 * the distinct questions behind each (`evidence.question_ids`) and its owners.
 * Ranked by questions affected, then by step. The step is the evidence's,
 * else the category's.
 */
export function causeRows(recommendations: readonly Recommendation[]): CauseRow[] {
  const rows = new Map<string, { row: CauseRow; ids: Set<string>; owners: Set<string> }>()
  for (const rec of recommendations) {
    const known = Object.hasOwn(CATEGORY, rec.category) ? CATEGORY[rec.category] : null
    const evidenceStep = typeof rec.evidence.step === "number" ? rec.evidence.step : null
    const step = evidenceStep ?? known?.step ?? null
    let entry = rows.get(rec.category)
    if (entry == null) {
      entry = {
        row: {
          category: rec.category,
          label: known?.label ?? rec.category,
          step,
          stepLabel: step != null && Object.hasOwn(STEP_LABEL, step) ? STEP_LABEL[step] : null,
          questionIds: [],
          owners: [],
        },
        ids: new Set(),
        owners: new Set(),
      }
      rows.set(rec.category, entry)
    }
    for (const id of stringList(rec.evidence.question_ids)) entry.ids.add(id)
    entry.owners.add(ownerShortText(rec.owner_role, rec.owner_ref))
  }
  return [...rows.values()]
    .map(({ row, ids, owners }) => ({ ...row, questionIds: [...ids].sort(), owners: [...owners].sort() }))
    .filter((row) => row.questionIds.length > 0)
    .sort((a, b) => b.questionIds.length - a.questionIds.length || (a.step ?? 99) - (b.step ?? 99) || a.label.localeCompare(b.label))
}

/** `GET /runs/{run_id}/recommendations`' groups, as one list in the API's order. */
export function flatRecommendations(result: Pick<RunRecommendations, "groups">): Recommendation[] {
  return result.groups.flatMap((g) => g.levers.flatMap((l) => l.recommendations))
}

/** "5 questions", "1 question". */
export function questionsText(n: number): string {
  return n === 1 ? "1 question" : `${n} questions`
}

/**
 * The run page's crumb for its benchmark: the benchmark's own name with its version ("Name · v3"). Until the
 * benchmark's name is read, a benchmark run says "Benchmark · v3", never the dataset's raw name; a plain set run keeps
 * its set name.
 */
export function benchmarkCrumbLabel(input: {
  name?: string | null; version?: number | null; benchmarked: boolean; setName: string
}): string {
  const version = typeof input.version === "number" ? ` · v${input.version}` : ""
  if (input.name) return `${input.name}${version}`
  return input.benchmarked ? `Benchmark${version}` : input.setName
}

/** "the question" or "the 3 questions", for a sentence that names them ("Re-asks the question"). */
export function theQuestionsText(n: number): string {
  return n === 1 ? "the question" : `the ${questionsText(n)}`
}

/** "this question" or "these 3 questions", for a sentence that points at them ("with this question as benchmarks"). */
export function theseQuestionsText(n: number): string {
  return n === 1 ? "this question" : `these ${questionsText(n)}`
}

/** A run's status as the runs table words it, with an icon. */
export const RUN_STATUS_DISPLAY: Readonly<Record<EvalRunStatus, { tone: Tone; icon: string; word: string }>> = {
  succeeded: { tone: "right", icon: "✓", word: "Finished" },
  partial: { tone: "warning", icon: "⚠", word: "Partial" },
  failed: { tone: "wrong", icon: "✕", word: "Failed" },
  cancelled: { tone: "neutral", icon: "–", word: "Cancelled" },
  running: { tone: "info", icon: "◐", word: "Running" },
  queued: { tone: "info", icon: "◐", word: "Waiting to start" },
}

export function runStatusText(status: EvalRunStatus): string {
  const d = RUN_STATUS_DISPLAY[status]
  return `${d.icon} ${d.word}`
}

/**
 * The version a run asked: the set name's label ("v1a2b3c4d") when it has one,
 * and then never the digest beside it; else the version's first 8, all
 * of a pin's (question_set 1.9: two pins differing in the 8th are different
 * versions), as "v 4a1a4d3f"; "–" with neither.
 */
export function versionText(run: Pick<RunSummary, "question_set_name" | "question_set_version" | "benchmark_version">): string {
  // A generated benchmark's run names its benchmark version (api 1.15), as the scope's Runs tab reads it (frame 12-runs).
  if (run.benchmark_version != null) return `v${run.benchmark_version}`
  if (hasVersionLabel(run.question_set_name)) return run.question_set_name.slice(run.question_set_name.lastIndexOf("(") + 1, -1)
  const version = run.question_set_version
  if (!version) return "–"
  // A version already written "v3" keeps its own v.
  return /^v\d/i.test(version) ? version.slice(0, 8) : `v ${version.slice(0, 8)}`
}

/**
 * The run header's size: "2 questions × 2 repeats", or "2 of 7 questions × 2 repeats · 5 left out: 4 waiting
 * for approval, 1 with no working calculation" when prepare left some of the version's questions out (api 1.143
 * questions_left_out); "2 repeats" before prepare writes the questions.
 */
export function runSizeText(run: Pick<RunSummary, "questions_total" | "repeats" | "questions_left_out">): string {
  const repeats = `${run.repeats} ${run.repeats === 1 ? "repeat" : "repeats"}`
  const n = run.questions_total
  if (n == null) return repeats
  const left = run.questions_left_out
  const reasons = left == null ? [] : ([
    [left.awaiting_approval, "waiting for approval"],
    [left.rejected, "rejected"],
    [left.retired, "with no working calculation"],
  ] as const).filter(([count]) => count > 0)
  const out = reasons.reduce((sum, [count]) => sum + count, 0)
  if (out === 0) return `${n} ${n === 1 ? "question" : "questions"} × ${repeats}`
  return `${n} of ${n + out} questions × ${repeats} · ${out} left out: ${reasons.map(([count, why]) => `${count} ${why}`).join(", ")}`
}

/** "4 min", "1 h 5 min"; null when it hasn't finished or the times don't parse. */
export function durationText(startedAt: string, finishedAt: string | null): string | null {
  if (finishedAt == null) return null
  const ms = Date.parse(finishedAt) - Date.parse(startedAt)
  if (!Number.isFinite(ms) || ms < 0) return null
  const minutes = Math.max(1, Math.round(ms / 60_000))
  return minutes < 60 ? `${minutes} min` : `${Math.floor(minutes / 60)} h ${minutes % 60} min`
}

/** A change summary's counts, when it's comparable. */
export function changeCounts(vs: ChangeSummary | null | undefined): { regressed: number; improved: number; unchanged: number; evaluableInBoth: number } | null {
  if (vs == null || !vs.comparable || nothingInBoth(vs)) return null
  return {
    regressed: vs.regressed ?? 0,
    improved: vs.improved ?? 0,
    unchanged: vs.unchanged ?? 0,
    evaluableInBoth: vs.evaluable_in_both ?? 0,
  }
}

/**
 * A run's identity as the backend keys it (`identity_key`): the app, or a group or evaluation principal with its
 * principal; null when that isn't known, which compares with nothing. A group run is keyed by its own kind and group,
 * so it never compares with an app or an evaluation principal run, and the reverse.
 */
export function identityKeyOf(run: Pick<RunSummary, "eval_identity" | "eval_principal">): string | null {
  if (run.eval_identity === "app") return "app"
  const principal = run.eval_principal
  return (run.eval_identity === "group" || run.eval_identity === "eval_sp") && typeof principal === "string" && principal.trim() !== ""
    ? `${run.eval_identity}|${principal.trim().toLowerCase()}`
    : null
}

/**
 * The runs a trend plots: full runs with a percentage, answered as the same
 * identity as `anchor`, oldest first. Runs of other or unknown identities are
 * listed as not comparable, never plotted.
 */
export function trendRuns(runs: readonly RunSummary[], anchor: RunSummary | null): RunSummary[] {
  const key = anchor == null ? null : identityKeyOf(anchor)
  if (key == null) return []
  // A benchmark run is listed whatever its blended headline: its trend point is its by-level figure (the Trend's own check).
  const plottable = (r: RunSummary) => r.benchmark_version != null || (r.headline != null && headlinePct(r.headline) != null)
  return sortRunsNewestFirst(runs.filter((r) => !isRetest(r) && plottable(r) && identityKeyOf(r) === key)).reverse()
}

/**
 * The run a benchmark run's by-level arrow compares with (frame 03-overview, a 2026-11-24): the newest
 * earlier full run the trend plots beside it (the same identity) on the same benchmark version, succeeded, so
 * neither figure is partial. Null for a curated or partial run, or with none.
 */
export function previousComparableRun(runs: readonly RunSummary[], run: RunSummary): RunSummary | null {
  if (run.benchmark_version == null || run.status !== "succeeded" || isRetest(run)) return null
  const at = Date.parse(run.started_at)
  const earlier = trendRuns(runs, run).filter((r) =>
    r.run_id !== run.run_id && r.benchmark_version === run.benchmark_version && r.status === "succeeded" && Date.parse(r.started_at) < at)
  return earlier.at(-1) ?? null
}
