/**
 * Pure helpers for Fixes (ux-spec Screen 10): how a fix's state
 * reads, how fixes group, what a retest asks, and the exported list. The
 * engine never applies anything; these only say what a person can do.
 */
import { CATEGORY, STEP_LABEL, flatRecommendations, isRetest, ownerShortText, questionsText, roleLabel, runLabel, theQuestionsText } from "@/lib/genie-one-eval-v2"
import type { SetGroup } from "@/lib/genie-one-eval-v2"
import { FIX_WITHHELD_TEXT, NO_AGENT_NAMES, isWithheldFix, recommendationTitle, sortRunsNewestFirst, type AgentNames } from "@/lib/genie-one-eval"
import type { FixState, OwnerDomain, Recommendation, RetestPlanView, RunRecommendations, RunSummary, Verification, VerificationDetail } from "@/types"

/** The minimum in each group for Verified, not for No effect. G-REC-11 checks engine parity. */
export const MIN_READ = 4

/** A fix applied less than this long ago may not have reached Genie One yet. Lane M24i (the
 *  the one number every line naming the wait reads (MARKED_APPLIED_TEXT, settleNoteText). */
export const SETTLE_MINUTES = 10

/** What a not-enough-evidence fix can do, only an action that exists (Retest now). */
export const RETEST_LATER_TEXT = "Retest it once more runs have landed"

/** The Mark applied toast. */
export const MARKED_APPLIED_TEXT =
  `Marked applied. A retest gives its verdict. Applied fixes may take a few minutes to reach Genie One, so wait about ${SETTLE_MINUTES} minutes before retesting.`

/** The retest dialog's note when the newest application is under SETTLE_MINUTES old. */
export function settleNoteText(minutesAgo: number): string {
  const ago = minutesAgo === 0 ? "under a minute" : minutesAgo === 1 ? "1 minute" : `${minutesAgo} minutes`
  return `Applied ${ago} ago. Applied fixes may take a few minutes to reach Genie One; waiting until ${SETTLE_MINUTES} minutes have passed gives a fairer retest.`
}

/** The Fixes tab while the run is queued or running, or still grading. */
export const FIXES_PENDING_TEXT = "Fixes appear when grading finishes"

/** A partial run's Fixes tab: an errored repeat has no diagnosis, so no fix. */
export const PARTIAL_FIXES_TEXT = "Repeats that errored weren't diagnosed, so they have no fixes."

const FIX_STATES: ReadonlySet<FixState> = new Set(["proposed", "applied", "retesting", "verified", "no_effect", "regressed", "not_enough_evidence"])

/** The fix's state; a value a newer backend sends is null, never read as a state it isn't. */
export function fixStateOf(rec: Pick<Recommendation, "fix_state">): FixState | null {
  const state = rec.fix_state ?? "proposed"
  return FIX_STATES.has(state) ? state : null
}

export function isBenchmarkFix(rec: Pick<Recommendation, "lever">): boolean {
  return rec.lever === "benchmark_fix"
}

/** No owner could be found: the engine fell back to the platform admin with a reason. */
export function ownerUnknown(rec: Pick<Recommendation, "owner_ref">): boolean {
  return rec.owner_ref.startsWith("platform_admin:")
}

/** The fix's questions (`expected_effect.question_ids`), distinct. */
export function fixQuestionIds(rec: Pick<Recommendation, "expected_effect">): string[] {
  const ids = rec.expected_effect?.question_ids
  return Array.isArray(ids) ? [...new Set(ids.filter((id): id is string => typeof id === "string"))] : []
}

/** "6 Nov", in local time; null when it doesn't parse. */
export function dayText(iso: string): string | null {
  const d = new Date(iso)
  return Number.isNaN(d.getTime()) ? null : d.toLocaleDateString("en-GB", { day: "numeric", month: "short" })
}

/** "you" for the signed-in person, else the name as recorded. */
export function personText(person: string, me: string | null): string {
  return me != null && person.trim().toLowerCase() === me.trim().toLowerCase() ? "you" : person
}

export type VerdictTone = "ok" | "info" | "warn" | "bad" | "neutral"

export interface FixVerdict {
  icon: string
  tone: VerdictTone
  text: string
  /** The verdict's other parts, one short line each (held-out, Inferred, repeatability). */
  lines?: string[]
}

export interface VerdictContext {
  me: string | null
  /** The retest's progress while it runs, when known. */
  retest?: { done: number; total: number | null } | null
  /** An earlier result doesn't imply that retesting is still an available action. */
  historical?: boolean
}

/** "2 must-never-break questions now fail", "1 must-never-break question now fails". */
function breaksText(n: number): string {
  return n === 1 ? "1 must-never-break question now fails" : `${n} must-never-break questions now fail`
}

function plural(n: number, one: string, many: string): string {
  return n === 1 ? one : many
}

/** Only the explicitly authorized comparison list can contribute another run's proposal. */
export function historicalRecommendations(source: RunRecommendations, retestId: string): Recommendation[] {
  const before = source.run_id
  const own = flatRecommendations(source).filter(r => r.run_id === before)
  const compared = (source.compared_fixes ?? []).filter(r => r.run_id && r.run_id !== before && r.run_id !== retestId
    && r.applied?.before_run_id === before && r.verification?.before_run_id === before
    && r.verification.retest_run_id === retestId && !r.verification.detail?.direct)
  return [...own, ...compared]
}

/** Even an older reader returning the latest verification must match the requested historical pair. */
export function retestVerification(rec: Recommendation, run: RunSummary): Verification | null {
  const v = rec.verification
  const before = run.retest_before_run_id
  if (!before || !run.retest_of?.includes(rec.recommendation_id)
    || !v || v.before_run_id !== before || v.retest_run_id !== run.run_id || v.result !== fixStateOf(rec)) return null
  const applied = rec.applied
  if (rec.run_id !== before && (!rec.run_id || rec.run_id === run.run_id
    || applied?.before_run_id !== before || v.detail?.direct)) return null
  if (applied != null && ((applied.before_run_id != null && applied.before_run_id !== before)
    || !(Date.parse(applied.applied_at) < Date.parse(run.started_at)))) return null
  return v
}

/** Only the recorded pairs count, never the affected IDs or the affected count minus Inferred. */
export function comparableAnswers(v: Verification): number | null {
  const n = v.detail?.fix?.read
  return n != null && Number.isSafeInteger(n) && n >= 0 && n >= v.changed ? n : null
}

function answerCount(n: number, read: number | null): string {
  return read == null ? `${n} ${plural(n, "answer", "answers")}`
    : `${n} of ${read} comparable ${plural(read, "answer", "answers")}`
}

export function controlText(d: VerificationDetail): string {
  const { read, recovered } = d.control
  return read === 0 ? "No other answers could be compared"
    : `${recovered} of ${read} other ${plural(read, "answer", "answers")} went from wrong to right`
}

function comparisonText(improved: number, read: number, d: VerificationDetail): string {
  return `${improved} of ${read} ${plural(read, "answer", "answers")} improved, compared with ${d.control.recovered} of ${d.control.read} in the comparison group`
}

export function guardCaution(v: Verification): string | null {
  if (v.must_never_break === "not_read") return "the must-never-break questions weren't asked"
  if (v.must_never_break === "unproven") return "the must-never-break questions couldn't be checked"
  return null
}

/** The verdict's other parts, one short line each; none without detail (a row from before uc 1.64). */
function detailLines(d: VerificationDetail | null | undefined): string[] {
  if (d == null) return []
  // Held-out read is the count checked in this run, unlike the paired fix and control counts.
  const lines = [d.held_out.read === 0 ? "No held-out answers checked in this run"
    : `${d.held_out.now_pass} of ${d.held_out.read} held-out ${plural(d.held_out.read, "answer", "answers")} right in this run, not counted`]
  if (d.inferred.count > 0) {
    lines.push(`${d.inferred.count} ${plural(d.inferred.count, "Inferred question", "Inferred questions")} not counted`)
  }
  if (d.repeatability.count > 0) {
    const n = d.repeatability.count
    lines.push(`${n} ${plural(n, "answer", "answers")} changed outside the fix's target group`)
  }
  return lines
}

/** Why a Worse fix is Worse, by the engine's reason (RT-1's order); "" when none is named. */
function worseText(v: Verification): string {
  const d = v.detail
  const reason = d?.worse_reason ?? null
  if (v.must_never_break_breaks.length > 0) return breaksText(v.must_never_break_breaks.length)
  if (reason === "must_never_break") return "a must-never-break question failed"
  if (reason === "recovered_less_than_control" && d != null) {
    const read = comparableAnswers(v)
    if (read == null) return "fewer answers improved than in the comparison group"
    return comparisonText(v.improved, read, d)
  }
  if (reason === "more_regressed_than_improved") {
    return `${v.regressed} of ${v.changed} changed ${plural(v.changed, "answer", "answers")} went from right to wrong`
  }
  return ""
}

/** Not enough evidence names the MIN_READ floor for each group that is short of it. */
function floorText(v: Verification): string {
  const d = v.detail
  const read = comparableAnswers(v)
  if (d == null || read == null) return `${answerCount(v.changed, null)} changed`
  if (read >= MIN_READ && d.control.read >= MIN_READ) {
    return comparisonText(v.improved, read, d)
  }
  return `${read} of the fix's questions and ${d.control.read} control ${plural(d.control.read, "question", "questions")} could be compared (verification needs ${MIN_READ} in each group)`
}

/** The named issue and the answer comparison are independent. Never infer one from the other. */
export function directCheckText(v: Verification): string | null {
  const d = v.detail?.direct
  if (!d || d.schema_version !== 1 || !["required_citation", "agent_calculation"].includes(d.kind)) return null
  const citation = d.kind === "required_citation"
  if (d.recovered == null || d.still_missing == null) {
    if (d.reason === "incomparable") return "Couldn’t compare this issue across the two runs."
    return citation ? "Couldn’t verify the required source." : "Couldn’t verify the calculation and final answer."
  }
  const counts = citation
    ? `Required source: ${d.recovered} restored, ${d.still_missing} still missing.`
    : `Calculation and final answer: ${d.recovered} matched, ${d.still_missing} still wrong.`
  return d.excluded > 0 ? `${counts} Couldn’t compare ${d.excluded} more.` : counts
}

/** The card's status pill: the spec's copy for every state. */
export function fixVerdict(rec: Recommendation, ctx: VerdictContext): FixVerdict {
  const state = fixStateOf(rec)
  // Numbers come only from the verification that decided this state; any other is a damaged or newer payload.
  const v = rec.verification != null && rec.verification.result === state ? rec.verification : null
  switch (state) {
    case "proposed":
      return { icon: "○", tone: "neutral", text: `Proposed · ${rec.confidence}` }
    case "applied": {
      const a = rec.applied
      const day = a ? dayText(a.applied_at) : null
      const who = a ? ` by ${personText(a.applied_by, ctx.me)}` : ""
      return { icon: "◐", tone: "info", text: `Applied${day ? ` ${day}` : ""}${who} · Awaiting retest` }
    }
    case "retesting": {
      const r = ctx.retest
      return { icon: "◐", tone: "info", text: r != null && r.total != null ? `Retesting · ${r.done} of ${r.total} asks` : "Retesting" }
    }
    case "verified": {
      if (v == null) return { icon: "✓", tone: "ok", text: "Verified" }
      const guard = v.must_never_break === "checked" && !v.must_never_break_breaks.length ? " · must-never-break held"
        : v.must_never_break === "no_set" ? " · no must-never-break set" : ""
      const d = v.detail
      if (d == null) return { icon: "✓", tone: "ok", text: `Verified · ${v.improved} improved, ${v.regressed} regressed${guard}` }
      // The fix against its control, as the engine decided it (verify/verdict.py).
      const change = d.direct?.kind === "agent_calculation" || rec.expected_effect?.check === "agent_calculation"
        ? "went from failing to passing the benchmark check"
        : "went from wrong to right"
      const text = `Verified · ${answerCount(v.improved, comparableAnswers(v))} ${change}${guard}`
      const lines = [controlText(d), ...detailLines(d)]
      if (v.regressed > 0) lines.unshift(`${answerCount(v.regressed, null)} went from right to wrong`)
      return { icon: "✓", tone: "ok", text, lines }
    }
    case "no_effect":
      return { icon: "–", tone: "neutral", text: v == null ? "No effect" : `No effect · ${answerCount(v.changed, comparableAnswers(v))} changed`, lines: detailLines(v?.detail) }
    case "regressed": {
      // FD-6 (lead): the state reads Worse on screen; the stored and API value stays `regressed`.
      if (v == null) return { icon: "✕", tone: "bad", text: "Worse" }
      const why = worseText(v)
      return { icon: "✕", tone: "bad", text: why ? `Worse · ${why}` : "Worse", lines: detailLines(v.detail) }
    }
    case "not_enough_evidence": {
      const reason = v == null ? "" : `: ${guardCaution(v) ?? floorText(v)}`
      const text = ctx.historical ? `Not enough evidence${reason}.` : `Not enough evidence yet${reason}. ${RETEST_LATER_TEXT}`
      return { icon: "◑", tone: "warn", text, lines: detailLines(v?.detail) }
    }
    case null:
      return { icon: "?", tone: "neutral", text: "Status not known" }
  }
}

/** How to undo a regressed fix, by lever. */
const REVERT_TEXT: Readonly<Record<string, string>> = {
  comment: "restore the comment it replaced",
  page: "restore the Page text it replaced",
  domain: "undo the domain change",
  access: "revoke the grant",
  auto_optimize_seeds: "roll back the Auto-Optimize change",
  access_removal: "restore the access it removed",
  gso_handoff: "undo the GSO instruction change",  // recommendation 1.12 (FX-2, ADR-120 step 3)
}

export function revertText(lever: string): string {
  return `To revert, ${Object.hasOwn(REVERT_TEXT, lever) ? REVERT_TEXT[lever] : "undo the change"}.`
}

/** "Why might this be?" for a fix with no effect: the reasons a context change goes unseen. */
export const NO_EFFECT_WHY = "Why might this be? The change may not have reached Genie One yet, or Genie One still relies on another source. Open its questions and check what each answer cites."

// ----- Missing information: a slot the engine couldn't fill -----

/** A slot in the engine's text: `<evaluation-identity>`, `<extended description>`. */
const SLOT = /<([a-z][a-z0-9]*(?:[ -][a-z0-9]+)*)>/g

/** Words the engine writes in angle brackets that say something rather than ask for it. */
const NOT_A_SLOT: Readonly<Record<string, string>> = { "<none listed>": "none listed" }

/** What a person fills in, for the engine's slots; any other slot reads as written. */
const SLOT_LABEL: Readonly<Record<string, string>> = {
  "<evaluation-identity>": "evaluation identity",
  "<extended description>": "extended description",
  "<extension to be written by the source owner>": "text to add to the comment",
  "<to be written by the curator>": "definition",
  "<updated text>": "updated definition",
  // Lane Q26g (3 L3-16): a consolidation's fields, each named for what it holds
  "<one definition for every source above>": "definition every source should share",
  "<cited source definition>": "cited source's definition",
  "<expected source definition>": "expected source's definition",
  "<definition>": "definition",
  "<list>": "related assets",
}

/** A fix stored before the engine named its consolidation's cells holds "<definition>" twice, cited then
 *  expected; each reads by its place, never "definition". */
const SLOT_LABELS_BY_PLACE: Readonly<Record<string, readonly string[]>> = {
  "<definition>": ["cited source's definition", "expected source's definition"],
}

export interface Slot {
  /** What a typed value is kept under: the slot as written, or, in a draft, the slot and its place. */
  key: string
  /** The slot as written, angle brackets included. */
  token: string
  /** What a person fills in, in words. */
  label: string
}

export type SlotPart = { text: string } | { slot: Slot }

/**
 * `text` as plain parts and slots. In SQL a slot names one value wherever it
 * appears (one principal in every GRANT); in a draft each slot is its own
 * blank (a table's cited and expected cells), numbered when a label repeats.
 */
export function slotParts(text: string, mediaType = "application/sql"): SlotPart[] {
  const shared = mediaType === "application/sql"
  const parts: SlotPart[] = []
  const seen = new Map<string, number>()
  let at = 0
  for (const m of text.matchAll(SLOT)) {
    const token = m[0]
    if (Object.hasOwn(NOT_A_SLOT, token)) continue
    if (m.index > at) parts.push({ text: text.slice(at, m.index) })
    const base = Object.hasOwn(SLOT_LABEL, token) ? SLOT_LABEL[token] : m[1].replace(/-/g, " ")
    const n = (seen.get(base) ?? 0) + 1
    seen.set(base, n)
    const byPlace = !shared && Object.hasOwn(SLOT_LABELS_BY_PLACE, token) ? SLOT_LABELS_BY_PLACE[token][n - 1] : undefined
    const label = byPlace ?? (n > 1 ? `${base} (${n})` : base)
    parts.push({ slot: shared ? { key: token, token, label: base } : { key: `${token}@${m.index}`, token, label } })
    at = m.index + token.length
  }
  if (at < text.length) parts.push({ text: text.slice(at) })
  return parts.map((p) => "text" in p ? { text: p.text.replace(SLOT, (t) => Object.hasOwn(NOT_A_SLOT, t) ? NOT_A_SLOT[t] : t) } : p)
}

/** The distinct slots in `text`, in order. */
export function slotsOf(text: string, mediaType = "application/sql"): Slot[] {
  const seen = new Map<string, Slot>()
  for (const p of slotParts(text, mediaType)) if ("slot" in p && !seen.has(p.slot.key)) seen.set(p.slot.key, p.slot)
  return [...seen.values()]
}

/** The values a slot is filled from before anyone types, by slot as written: the evaluation identity, when the run recorded it. */
export function knownSlotValues(run: Pick<RunSummary, "eval_identity" | "eval_principal"> | null): Record<string, string> {
  const principal = run?.eval_identity === "eval_sp" && typeof run.eval_principal === "string" ? run.eval_principal.trim() : ""
  return principal !== "" ? { "<evaluation-identity>": principal } : {}
}

/** A slot's value: what was typed under its key, else what is known for its token. */
export function slotValue(slot: Slot, typed: Readonly<Record<string, string>>, known: Readonly<Record<string, string>>): string {
  return (typed[slot.key] ?? known[slot.token] ?? "").trim()
}

/** `text` with each slot's value; a slot with no value stays as written. */
export function fillSlots(text: string, mediaType: string, typed: Readonly<Record<string, string>>, known: Readonly<Record<string, string>> = {}): string {
  return slotParts(text, mediaType).map((p) => "text" in p ? p.text : slotValue(p.slot, typed, known) || p.slot.token).join("")
}

/** The slots of `text` still without a value. */
export function openSlots(text: string, mediaType: string, typed: Readonly<Record<string, string>>, known: Readonly<Record<string, string>> = {}): Slot[] {
  return slotsOf(text, mediaType).filter((s) => slotValue(s, typed, known) === "")
}

/** "Needs a person: we don't know the extended description. Fill it in, then copy." */
export function needsPersonText(slots: readonly Slot[]): string {
  const names = slots.map((s) => `the ${s.label}`)
  const list = names.length <= 1 ? names.join("") : `${names.slice(0, -1).join(", ")} and ${names[names.length - 1]}`
  return `Needs a person: we don't know ${list}. Fill ${slots.length === 1 ? "it" : "them"} in, then copy.`
}

// ----- Several assets: one block and one Copy per asset -----

/**
 * A SQL fix's statements, each with the comment lines before it: one block per
 * asset it changes. Any other text, or SQL with one statement, is one block.
 */
export function assetBlocks(text: string, mediaType: string): string[] {
  if (mediaType !== "application/sql") return [text]
  const blocks: string[] = []
  let current: string[] = []
  for (const line of text.split("\n")) {
    current.push(line)
    if (/;\s*$/.test(line)) {
      blocks.push(current.join("\n").trim())
      current = []
    }
  }
  const rest = current.join("\n").trim()
  if (rest !== "") {
    if (blocks.length === 0) return [text]
    blocks[blocks.length - 1] = `${blocks[blocks.length - 1]}\n${rest}`
  }
  return blocks.length > 1 ? blocks : [text]
}

// ----- Grouping -----

export type GroupMode = "owner" | "cause"

export interface FixSection {
  key: string
  title: string
  /** The Who owns this? group: no owner could be found for these fixes. */
  unknownOwner: boolean
  fixes: Recommendation[]
}

/** "Dana Lee · Source owner", "Curator · finance-curators". */
export function ownerTitle(rec: Pick<Recommendation, "owner_role" | "owner_ref">): string {
  const short = ownerShortText(rec.owner_role, rec.owner_ref)
  const role = roleLabel(rec.owner_role)
  if (short !== role) return `${short} · ${role}`
  return rec.owner_ref.trim() !== "" && rec.owner_ref !== role ? `${role} · ${rec.owner_ref}` : role
}

/** The fix's cause in words: its category's label. */
export function causeText(rec: Pick<Recommendation, "category">): string {
  return Object.hasOwn(CATEGORY, rec.category) ? CATEGORY[rec.category].label : "Another cause"
}

function stepOf(rec: Pick<Recommendation, "category" | "evidence">): number {
  const step = typeof rec.evidence?.step === "number" ? rec.evidence.step : null
  return step ?? (Object.hasOwn(CATEGORY, rec.category) ? CATEGORY[rec.category].step ?? 99 : 99)
}

/** The step a fix's cause sits at, in words; null when it has none. */
export function stepText(rec: Pick<Recommendation, "category" | "evidence">): string | null {
  const step = stepOf(rec)
  return Object.hasOwn(STEP_LABEL, step) ? STEP_LABEL[step] : null
}

/**
 * What makes two recommendations one fix: the same owner (`owner_role`, `owner_ref`), the same cause (`category`),
 * the same lever, action and target (the title), the same ready-to-apply text, the same state and the same verdict.
 * The engine splits one fix across recommendations by question count, so these differ only in their questions.
 */
function fixKey(rec: Recommendation): string {
  return JSON.stringify([
    rec.owner_role, rec.owner_ref, rec.category, rec.lever, rec.action, rec.target_ref,
    rec.proposed_content, fixStateOf(rec), rec.verification ?? null,
  ])
}

const SCOPE_FIX_FINISHED: ReadonlySet<RunSummary["status"]> = new Set(["succeeded", "partial"])

/** The runs a scope's fixes and estate map come from: its finished runs that aren't retests, newest first. */
export function scopeFixRuns(runs: readonly RunSummary[]): RunSummary[] {
  return sortRunsNewestFirst(runs.filter((r) => SCOPE_FIX_FINISHED.has(r.status) && !isRetest(r)))
}

/** The scope's Fixes line naming where its list comes from. */
export function scopeFixesFromLine(runs: readonly RunSummary[]): string {
  return runs.length === 1
    ? "From this scope's one finished run."
    : `From this scope's ${runs.length} finished runs. A fix more than one run proposed shows once, from the newest.`
}

/**
 * What makes two runs' recommendations the same fix: fixKey without the state and the verdict, which
 * differ between runs as a fix moves from proposed to applied to verified.
 */
function sameFixKey(rec: Recommendation): string {
  return JSON.stringify([rec.owner_role, rec.owner_ref, rec.category, rec.lever, rec.action, rec.target_ref, rec.proposed_content])
}

/**
 * A scope's fixes across its runs: `recs` newest run first, each fix kept from the newest run that proposed it
 * (sameFixKey, whatever its state there), so a fix proposed again shows once. Recommendations of one run that are one
 * fix all stay, for mergeFixes; a fix never merges across runs, since a retest compares with one run.
 */
export function newestOfEachFix(recs: readonly Recommendation[]): Recommendation[] {
  const runOf = new Map<string, string>()
  return recs.filter((rec) => {
    const key = sameFixKey(rec)
    const seen = runOf.get(key)
    if (seen == null) runOf.set(key, rec.run_id)
    return seen == null || seen === rec.run_id
  })
}

/**
 * One card per fix (P1 8). Recommendations that are one fix (see fixKey) become one recommendation asked the union of
 * their questions; `members` gives each card's recommendations, so a card's actions reach every one of them. A
 * recommendation that is its own fix is returned as it was.
 */
export function mergeFixes(recs: readonly Recommendation[]): { fixes: Recommendation[]; members: Map<string, Recommendation[]> } {
  const order: string[] = []
  const groups = new Map<string, Recommendation[]>()
  for (const rec of recs) {
    const key = fixKey(rec)
    const group = groups.get(key)
    if (group == null) {
      order.push(key)
      groups.set(key, [rec])
    } else group.push(rec)
  }
  const fixes: Recommendation[] = []
  const members = new Map<string, Recommendation[]>()
  for (const key of order) {
    const group = groups.get(key)!
    const [first] = group
    const fix = group.length === 1
      ? first
      : { ...first, expected_effect: { ...first.expected_effect, question_ids: [...new Set(group.flatMap(fixQuestionIds))] } }
    fixes.push(fix)
    members.set(fix.recommendation_id, group)
  }
  return { fixes, members }
}

/** Lane Q26k (ADR-117 Q2): an owner ID your directory read can't name. */
export const CANT_NAME_OWNER_TEXT = "an owner the app can't name"

/** A domain's current owners in words: its Business owners, else its Technical owners; null with neither set. */
export function domainOwnersText(d: Pick<OwnerDomain, "business_owners" | "technical_owners">): string | null {
  const owners = d.business_owners.length > 0 ? d.business_owners : d.technical_owners
  return owners.length > 0 ? owners.map((o) => o.name ?? CANT_NAME_OWNER_TEXT).join(", ") : null
}

/** Tag key -> the domain's current owners in words, from GET /owners read as you; a domain with none is left out. */
export function liveDomainOwners(domains: readonly OwnerDomain[] | null | undefined): Map<string, string> {
  const out = new Map<string, string>()
  for (const d of domains ?? []) {
    const text = domainOwnersText(d)
    if (text != null) out.set(d.tag_key, text)
  }
  return out
}

/**
 * The context fixes, by owner (the default) or by cause, in the API's order.
 * Fixes no owner was found for go last, in Who owns this?.
 */
export function groupFixes(recs: readonly Recommendation[], mode: GroupMode,
  live: ReadonlyMap<string, string> = new Map()): FixSection[] {
  const sections = new Map<string, FixSection>()
  const add = (key: string, title: string, unknown: boolean, rec: Recommendation) => {
    let s = sections.get(key)
    if (s == null) sections.set(key, s = { key, title, unknownOwner: unknown, fixes: [] })
    s.fixes.push(rec)
  }
  for (const rec of recs) {
    // Lane Q26k (ADR-117 Q1): a domain fix's current owners, read live as you, over what the run recorded.
    const domainKey = rec.target_ref.startsWith("domain:") ? rec.target_ref.slice("domain:".length) : null
    const now = domainKey != null ? live.get(domainKey) : undefined
    if (mode === "cause") add(`cause:${rec.category}`, causeText(rec), false, rec)
    else if (now != null) add(`owner:domain|${domainKey}`, `${roleLabel(rec.owner_role)} · ${now}`, false, rec)
    else if (ownerUnknown(rec)) add("owner:unknown", "Who owns this?", true, rec)
    else add(`owner:${rec.owner_role}|${rec.owner_ref}`, ownerTitle(rec), false, rec)
  }
  const list = [...sections.values()]
  if (mode === "cause") {
    const step = (s: FixSection) => stepOf(s.fixes[0])
    return list.sort((a, b) => step(a) - step(b) || a.title.localeCompare(b.title))
  }
  return [...list.filter((s) => !s.unknownOwner), ...list.filter((s) => s.unknownOwner)]
}

// ----- Retest -----

export interface RetestPlan {
  fixes: Recommendation[]
  fixQuestions: number
  /** The set's must-never-break questions; null when the set has no must-never-break run. */
  guardQuestions: number | null
  questions: number
  /** The run before the fixes: the one a retest compares with and takes its repeats from. */
  before: RunSummary | null
  repeats: number | null
  minutes: number | null
  usd: number | null
  /** Minutes since the newest application, when it's under SETTLE_MINUTES. */
  appliedMinutesAgo: number | null
}

const FINISHED: ReadonlySet<RunSummary["status"]> = new Set(["succeeded", "partial"])

/** The set's newest must-never-break run that isn't a retest: the one a retest asks again. */
export function guardRunOf(groups: readonly SetGroup[], target: SetGroup | null): RunSummary | null {
  if (target == null || !target.key.endsWith("|target")) return null
  const key = `${target.key.slice(0, -"target".length)}must_never_break`
  const guard = groups.find((g) => g.key === key)
  return guard?.runs.find((r) => FINISHED.has(r.status) && !isRetest(r)) ?? null
}

/**
 * What Retest now asks and about how long it takes: the fixes' questions plus
 * the must-never-break questions, with the before run's repeats. Time and cost
 * scale the before run's by the number of questions; unknown stays null.
 */
export function retestPlan(fixes: readonly Recommendation[], runs: readonly RunSummary[], guard: RunSummary | null,
  beforeUsd: number | null, now: number): RetestPlan {
  const fixQuestions = new Set(fixes.flatMap(fixQuestionIds)).size
  const guardQuestions = guard?.questions_total ?? null
  const questions = fixQuestions + (guardQuestions ?? 0)
  const beforeId = fixes.find((f) => f.applied?.before_run_id)?.applied?.before_run_id ?? null
  const before = beforeId == null ? null : runs.find((r) => r.run_id === beforeId) ?? null
  const total = before?.questions_total ?? null
  const ratio = total != null && total > 0 ? questions / total : null
  const took = before?.finished_at ? Date.parse(before.finished_at) - Date.parse(before.started_at) : NaN
  const minutes = ratio != null && Number.isFinite(took) && took > 0 ? Math.max(1, Math.round((took * ratio) / 60_000)) : null
  const usd = ratio != null && beforeUsd != null ? beforeUsd * ratio : null
  const newest = Math.max(...fixes.map((f) => (f.applied ? Date.parse(f.applied.applied_at) : NaN)).filter(Number.isFinite))
  const ago = Number.isFinite(newest) ? Math.floor((now - newest) / 60_000) : null
  return {
    fixes: [...fixes], fixQuestions, guardQuestions, questions, before, repeats: before?.repeats ?? null, minutes, usd,
    appliedMinutesAgo: ago != null && ago >= 0 && ago < SETTLE_MINUTES ? ago : null,
  }
}

/** The fixes waiting for a retest: applied, or retested without enough evidence. */
export function awaitingFixes(recs: readonly Recommendation[]): Recommendation[] {
  return recs.filter((r) => !isBenchmarkFix(r) && (fixStateOf(r) === "applied" || fixStateOf(r) === "not_enough_evidence"))
}

/**
 * The fixes Retest applied fixes takes together: one retest compares with one
 * run, so only fixes applied against the same run go in (the API refuses a
 * mix). The largest such group, the first on ties.
 */
export function retestBatch(awaiting: readonly Recommendation[]): Recommendation[] {
  const byBefore = new Map<string, Recommendation[]>()
  for (const rec of awaiting) {
    const key = rec.applied?.before_run_id ?? ""
    byBefore.set(key, [...(byBefore.get(key) ?? []), rec])
  }
  let best: Recommendation[] = []
  for (const [key, fixes] of byBefore) if (key !== "" && fixes.length > best.length) best = fixes
  return best
}

/** "about $1", "under $1"; null when unknown. */
export function usdText(usd: number | null): string | null {
  if (usd == null) return null
  return usd < 1 ? "under $1" : `about $${Math.round(usd)}`
}

/** The dialog's size line: "15 questions × 2 repeats · about 6 min · about $1". */
export function retestSizeText(plan: RetestPlan, costRead: "loading" | "error" | "ready" = "ready"): string {
  const parts = [plan.repeats != null ? `${questionsText(plan.questions)} × ${plan.repeats} ${plan.repeats === 1 ? "repeat" : "repeats"}` : questionsText(plan.questions)]
  parts.push(plan.minutes != null ? `about ${plan.minutes} min` : "time not known yet")
  // Lane M24d (the the before run's cost while it's read, and when its read failed.
  parts.push(usdText(plan.usd) ?? (costRead === "loading" ? "cost being read…" : costRead === "error" ? "cost couldn't be read" : "cost not known yet"))
  return parts.join(" · ")
}

/** What the retest re-asks, in words. */
export function retestAsksText(plan: RetestPlan): string {
  const own = plan.fixes.length === 1 ? "this fix should change" : "these fixes should change"
  if (plan.guardQuestions == null) {
    return `Re-asks ${theQuestionsText(plan.fixQuestions)} ${own}. This set has no must-never-break run yet, so no other questions are asked.`
  }
  return `Re-asks ${theQuestionsText(plan.fixQuestions)} ${own}, plus ${theQuestionsText(plan.guardQuestions)} that must never break, so a regression elsewhere shows up too.`
}

/**
 * What the retest asks, from the plan's own counts (the engine's planner, served by POST
 * /recommendations/retest/plan): the fix's questions, the control that failed before and the fix doesn't touch, the
 * held-out ones. The plan identifies the guard run; its count may still be unread.
 */
export function retestWillAskText(view: RetestPlanView, guardQuestions: number | null): string {
  const own = view.recommendation_ids.length === 1 ? "this fix targets" : "these fixes target"
  const fix = `Re-asks ${theQuestionsText(view.question_ids.length)} ${own}`
  const control = view.control.count === 0
    ? "no control questions"
    : `${view.control.count} control ${plural(view.control.count, "question", "questions")} that failed before and the fix doesn't touch`
  const held = view.held_out.count === 0 ? "no held-out question"
    : `${view.held_out.count} held-out ${plural(view.held_out.count, "question", "questions")}`
  const guard = view.must_never_break_run_id == null ? "No must-never-break run is included."
    : guardQuestions == null ? "Must-never-break questions are included, but the count is unavailable."
      : `Plus ${theQuestionsText(guardQuestions)} that must never break, so a regression elsewhere shows up too.`
  return `${fix}, ${control}, and ${held}. ${guard}`
}

/** FX-16 (extended): "This retest can't give a verdict: <reason>." when the plan says so; null when it can.
 * W68 (api 1.188): "This retest can't verify the fix: <reason>. It can still show No effect or Worse." when it can't
 * reach Verified but can reach another verdict (the plan's reachable). */
export function retestVerdictText(view: RetestPlanView): string | null {
  if (view.can_verdict) return null
  const reason = (() => {
    switch (view.verdict_reason) {
      case "fix_all_inferred":
        return `all ${view.question_ids.length} of the fix's questions are Inferred, so they don't decide the verdict`
      case "fix_below_min_read":
        return `only ${view.decisive.fix} of the fix's questions would count, and each group needs ${MIN_READ}`
      case "control_below_min_read":
        return `only ${view.decisive.control} control ${plural(view.decisive.control, "question", "questions")} would count, and each group needs ${MIN_READ}`
      case "no_before_run":
        return "the run before the fix wasn't found"
      default:
        return "the plan gave no reason"
    }
  })()
  const advice = view.verdict_reason === "no_before_run" ? "" : " An owner's definition can help future questions qualify as Defined."
  // W68 (api 1.188): what it can still show is the engine's reachable, never re-derived here, so the
  // dialog never says "can't give a verdict" for a retest that then records No effect.
  const still = view.reachable.filter((r) => r !== "verified").map((r) =>
    r === "no_effect" ? "No effect" : view.decisive.fix === 0 ? "Worse (a must-never-break question breaking)" : "Worse")
  if (still.length === 0) return `This retest can't give a verdict: ${reason}.${advice}`
  return `This retest can't verify the fix: ${reason}. It can still show ${still.join(" or ")}.${advice}`
}

/** "Compared with: the run before the fix was applied (6 Nov, 14:02)". */
export function comparedWithText(plan: RetestPlan): string {
  const what = plan.fixes.length === 1 ? "the run before the fix was applied" : "the run before the fixes were applied"
  return plan.before == null ? `Compared with: ${what}` : `Compared with: ${what} (${runLabel(plan.before.started_at).replace(/^Run of /, "")})`
}

// ----- Reports and exports -----

export const DIRECT_UNAVAILABLE = "Direct check unavailable."

/** Keep the original RT-1 decision, but never present it as the result of the direct check. */
export function verificationSummary(rec: Recommendation) {
  if (isWithheldFix(rec)) return null
  const state = fixStateOf(rec)
  if (state !== "verified" && state !== "regressed" && state !== "no_effect" && state !== "not_enough_evidence") return null
  const v = rec.verification?.result === state ? rec.verification : null
  const direct = (v && directCheckText(v)) ?? DIRECT_UNAVAILABLE
  const impact = `Answer impact: ${fixVerdict(rec, { me: null, historical: true }).text}`
  const broken = v != null && (v.must_never_break_breaks.length > 0 || v.detail?.worse_reason === "must_never_break")
  const lines = broken && state === "regressed" ? [impact, direct] : [direct, impact]
  if (broken && state !== "regressed") lines.unshift("A must-never-break question failed.")
  const caution = v && guardCaution(v)
  if (caution && state !== "not_enough_evidence") lines.unshift(`Caution: ${caution}.`)
  return { lines, broken }
}

function statusOf(rec: Recommendation, me: string | null, separator: string): string {
  return verificationSummary(rec)?.lines.join(separator) ?? fixVerdict(rec, { me }).text
}

function fence(text: string): string {
  const longest = Math.max(2, ...[...text.matchAll(/`+/g)].map((m) => m[0].length))
  const ticks = "`".repeat(longest + 1)
  return `${ticks}\n${text}\n${ticks}`
}

/** Withheld records must never supply even an owner heading, target or question count. */
function exportGroups(recs: readonly Recommendation[]) {
  const visible = recs.filter((r) => !isWithheldFix(r))
  return {
    sections: groupFixes(visible.filter((r) => !isBenchmarkFix(r)), "owner"),
    bench: visible.filter(isBenchmarkFix),
    withheld: recs.length - visible.length,
  }
}

/** The list as Markdown, grouped by owner, benchmark fixes apart. */
export function fixesMarkdown(title: string, recs: readonly Recommendation[], me: string | null, names: AgentNames = NO_AGENT_NAMES): string {
  const { sections, bench, withheld } = exportGroups(recs)
  const out = [`# ${title}`, ""]
  let n = 0
  for (const section of sections) {
    out.push(`## ${section.title}`, "")
    for (const rec of section.fixes) {
      n += 1
      out.push(`### ${n}. ${recommendationTitle(rec, names)}`, "", statusOf(rec, me, "\n\n"), "",
        `Targets ${questionsText(fixQuestionIds(rec).length)} · ${causeText(rec)}`, "", fence(rec.proposed_content), "")
    }
  }
  if (bench.length > 0) {
    out.push("## Benchmark fixes (the ground truth looked wrong)", "")
    for (const rec of bench) out.push(`- ${recommendationTitle(rec, names)}`)
    out.push("")
  }
  if (withheld) out.push(FIX_WITHHELD_TEXT, "")
  return out.join("\n")
}

function cell(value: string): string {
  return /[",\n\r]/.test(value) ? `"${value.replace(/"/g, '""')}"` : value
}

/** The list as CSV, one row per fix, grouped by owner. */
export function fixesCsv(recs: readonly Recommendation[], me: string | null, names: AgentNames = NO_AGENT_NAMES): string {
  const rows = [["Owner", "Fix", "Status", "Cause", "Questions", "Benchmark fix", "Ready to apply"]]
  const { sections, bench, withheld } = exportGroups(recs)
  const add = (owner: string, rec: Recommendation) => {
    rows.push([owner, recommendationTitle(rec, names), statusOf(rec, me, "\n"), causeText(rec),
      String(fixQuestionIds(rec).length), isBenchmarkFix(rec) ? "yes" : "no", rec.proposed_content])
  }
  for (const section of sections) for (const rec of section.fixes) add(section.title, rec)
  for (const rec of bench) add(ownerTitle(rec), rec)
  for (let i = 0; i < withheld; i++) rows.push(["", "", FIX_WITHHELD_TEXT, "", "", "", ""])
  return rows.map((r) => r.map(cell).join(",")).join("\r\n") + "\r\n"
}
