/**
 * the question workspace's ground truth, edited as the run's benchmark's next version.
 * - A run of an authored benchmark names its benchmark and the version's dataset (RunSummary.benchmark_id and
 *   dataset_ref, api 1.104, lane Q5: the server's one parse); the benchmark's versions list gives the run's version.
 *   Edit reuses the caller's draft of the newest version, found in the one drafts list read (DraftSummary's target),
 *   or opens one from it, through the drafts routes, and Save writes the next version.
 *   The run keeps its own version and its scores.
 * - a generated benchmark edits the same way; its save writes the curated version,
 *   each edited item's correction. Only its scope's owners may (the drafts route's 403 reads NOT_OWNER_TEXT). The
 *   Benchmarks screen uses this hook for a version's items too, with the version's dataset as the "run" it asked.
 * - A question-set run (not a benchmark) is read-only here.
 */
import { useCallback, useEffect, useMemo, useRef, useState } from "react"
import { ApiError, listBenchmarks, listBenchmarkVersions, listQuestionSetDrafts } from "@/lib/api"
import { boundRefusal, type BoundRefusal } from "@/lib/genie-one-eval-bounds"
import type { Benchmark, BenchmarkItem, BenchmarkVersionEntry, Draft, DraftEdit, DraftPersonaExpectation, DraftQuestion, DraftSource, DraftSummary, QuestionDetail, RunSummary } from "@/types"
import { apiDraftClient, saveMayHaveFinished, statusOf, type DraftClient } from "../../chat/draft-types"
import { problemText, useDraft, type DraftActions } from "../../chat/useDraft"
import { knownKeyWordOf } from "../benchmark/answer-key"
import { NO_ANSWER_SCORE } from "./source-words"

/** The drafts routes and the benchmark reads the editing needs; api.ts's by default, a stand-in in tests. */
export interface GroundTruthClient extends Required<Pick<DraftClient, "read" | "edit" | "save" | "startRun" | "benchmarks" | "create">> {
  versions: (benchmarkId: string) => Promise<BenchmarkVersionEntry[]>
  /** The caller's own drafts, newest first. */
  drafts: () => Promise<DraftSummary[]>
}

export const apiGroundTruthClient: GroundTruthClient = {
  read: apiDraftClient.read, edit: apiDraftClient.edit, save: apiDraftClient.save, startRun: apiDraftClient.startRun,
  benchmarks: () => listBenchmarks("first_paint"), create: apiDraftClient.create!,
  versions: (id) => listBenchmarkVersions(id),
  drafts: () => listQuestionSetDrafts(20),
}

/** One question's ground truth, as the editor writes it: one draft edit. */
export type GroundTruthPatch = Required<Pick<DraftEdit, "expected_answer" | "expected_facts" | "expected_sources">>
  & Pick<DraftEdit, "personas">  // Only the personas the editor changed

export type GroundTruthOff = "generated" | "not_a_benchmark" | "unreadable"

type EditingBenchmark = { id: string; name: string; source: Benchmark["source"]; scopeId: Benchmark["scope_id"]; latestVersion: number }
type AppliedEdit = { draftId: string; revision: number; questionId: string; turn?: number }

type CalculationOption = NonNullable<DraftQuestion["calculation_options"]>[number]
type Choice = {
  draftId: string
  version: number
  questionId: string
  option: CalculationOption
  state: "selected" | "refused" | "retry"
}

/** A save-only choice. Applying prose or sources never writes a calculation into the draft. */
export interface CalculationPicker {
  options: CalculationOption[]
  selected: CalculationOption | null
  unavailable: boolean
  retry: boolean
  select: (itemId: string) => void
}

export type GroundTruthEditing =
  | { state: "resolving" }
  | { state: "off"; reason: GroundTruthOff }
  | {
    state: "ready"
    /** source generated: a save writes the curated version, each edited item's correction. */
    benchmark: EditingBenchmark
    /** The version this run asked; it keeps it, and its scores. */
    runVersion: number
    /** The draft's actions, the ones AnswerJudging's Fix sources and Fix facts call; no draft until Edit opens one. */
    draft: DraftActions
    /** The question Edit opened, or null. */
    editing: string | null
    calculation?: CalculationPicker
    opening: boolean
    /** Includes reading the updated revision back; Save must never target the previous revision. */
    applying?: boolean
    /** Only the matching ordered read, including an explicit retry, confirms an Apply. */
    applied?: AppliedEdit | null
    /** The last refusal of opening or writing, in words. */
    problem: string | null
    /** The last write's bound refusal, its field and the drafts core's own words; the field shows it. */
    refusal: BoundRefusal | null
    edit: (questionId: string) => void
    /** CV1 (G): one question's ground truth, or a conversation's turn's when ``turn`` is given (api 1.204). */
    write: (questionId: string, patch: GroundTruthPatch, turn?: number) => Promise<boolean>
  }

export type CorrectionEvidence = BenchmarkItem | QuestionDetail
export interface CorrectionContext {
  basis: "not_scored" | "unchecked" | "conversation" | "calculation" | "expectations" | "unknown"
  heldOut?: boolean
  handoff?: boolean
}

/** Explain only the question and version being edited. An older run opens a draft of the newest version.
 * A draft has no level or calculation of its own. In particular, a run's visible SQL alone doesn't rule out
 * an unscored question: use the answer status reported by rules/answer.py, not a displayed check or result. */
export function correctionContext(editing: Extract<GroundTruthEditing, { state: "ready" }>, evidence?: CorrectionEvidence): CorrectionContext | null {
  const { benchmark, runVersion, draft: { draft } } = editing
  if (benchmark.source !== "generated") return null
  const unknown = { basis: "unknown" } as const
  if (!evidence || draft?.benchmark_id !== benchmark.id || draft.base_version !== runVersion || runVersion !== benchmark.latestVersion) return unknown

  if ("item_id" in evidence) {
    if (evidence.scope_id !== benchmark.scopeId || evidence.item_id !== editing.editing || evidence.benchmark_version !== runVersion) return unknown
    const word = knownKeyWordOf(evidence.key_strength)
    const heldOut = evidence.holdout
    if (word === "not_scored") return { basis: "not_scored", heldOut }
    if (!word) return unknown
    if (evidence.item_kind === "follow_up" || evidence.turns?.length) {
      // run_keys.with_stored_item rebuilds generated turns from their original routes.
      return evidence.item_kind === "follow_up" && evidence.turns?.length && evidence.golden_route
        ? { basis: "conversation", heldOut } : unknown
    }
    // A hand-off stays outside the headline. That doesn't change which answer check applies.
    const sql = evidence.golden_route?.sql
    const basis = sql === undefined ? "unknown" : sql?.trim() ? "calculation" : "expectations"
    return { basis, heldOut, handoff: word === "handoff" }
  }

  if (evidence.question_id !== editing.editing || evidence.redaction) return unknown
  const heldOut = evidence.held_out
  const status = evidence.sources?.answer_status
  if (status === "not_checked") return { basis: "unchecked", heldOut }
  if (status !== "checked") return unknown
  if (evidence.conversation || evidence.turns?.length || evidence.sources?.turn != null) return { basis: "conversation", heldOut }
  if (evidence.reference === null) return { basis: "expectations", heldOut }
  return { basis: evidence.reference?.sql?.trim() ? "calculation" : "unknown", heldOut }
}

function answerEffect(basis: CorrectionContext["basis"], fields: GroundTruthPatch): string {
  switch (basis) {
    case "not_scored": return "This question stays Not scored. An expected answer or facts won't make it count."
    case "conversation": return "The conversation counts once. Each turn keeps its own checks and expected sources."
    case "calculation": return "The calculation still decides the score."
    case "expectations":
      if (fields.expected_facts.length && fields.expected_answer) {
        return "A missing fact makes the answer wrong. If all the facts are present, an AI judge decides. Both your facts and the saved answer are checked."
      }
      if (fields.expected_facts.length) return "A missing fact makes the answer wrong. If all the facts are present, an AI judge decides."
      if (fields.expected_answer) return "An AI judge compares the answer with your expected answer."
      return "Without facts or an expected answer, the answer won't be scored."
    case "unchecked":
    case "unknown":
      return (basis === "unchecked" ? `${NO_ANSWER_SCORE} ` : "")
        + "If a calculation decides the score, an expected answer or facts won't replace it."
  }
}

/** The source check can match evidence other than a direct citation. It doesn't set the route. */
function sourceEffect(sources: DraftSource[]) {
  const kinds = new Set(sources.map((s) => s.kind))
  return [
    sources.length ? "The sources you save are checked separately from the answer." : "An empty list clears the expected sources.",
    sources.length > 1 && "Each source we can check needs a match.",
    kinds.has("agent") && "A Genie Agent can also match a citation of its own table or metric view.",
    kinds.has("mcp_server") && "An MCP server matches an observed call, not a citation.",
    kinds.has("skill") && "We can't verify skill use.",
    "Changing expected sources doesn't change the expected route.",
  ].filter(Boolean).join(" ")
}

/** The ordinary expectations edit never changes the stored calculation, turns or held-out split. */
export function correctionEffectText({ basis, heldOut, handoff }: CorrectionContext, fields: GroundTruthPatch): string {
  const sources = fields.expected_sources.length > 0
  const what = [fields.expected_answer && "answer", fields.expected_facts.length > 0 && "facts"].filter(Boolean).join(" and ")
    || (sources ? "sources" : "")
  const saved = what ? `The new version will save your expected ${what}.` : "The new version will save the changes you apply."
  return [
    saved,
    answerEffect(basis, fields),
    basis !== "conversation" && sourceEffect(fields.expected_sources),
    handoff && "This stays a Hand-off check. It doesn't count toward headline accuracy.",
    heldOut && "This question stays held out.",
  ].filter(Boolean).join(" ")
}

const ITEM_ID = /^g-[0-9a-f]{16}$/

/** Qualification belongs to the server. Never reconstruct options from the other questions or their SQL. */
function offeredCalculations(q: DraftQuestion): CalculationOption[] {
  if (q.origin !== "generated" || q.turns?.length || !ITEM_ID.test(q.id) || !Array.isArray(q.calculation_options)) return []
  const options = q.calculation_options.filter((o) => typeof o?.item_id === "string" && o.item_id !== q.id && ITEM_ID.test(o.item_id)
    && typeof o.label === "string" && o.label.trim())
  return new Set(options.map((o) => o.item_id)).size === options.length ? options : []
}

const NO_NOTE = () => {}

/** Pre-walk 4.4: the save's 422 when no question's ground truth differs from the version it was opened from. */
export const CURATED_NOTHING_CHANGED_TEXT = "Nothing was saved: no question's expected answer, facts or sources differ from this version."
/** Pre-walk 4.4: any other 422: a question breaks the benchmark's rules. Never Chat's "Ask the chat". */
export const CURATED_SAVE_REFUSED_TEXT = "This can't be saved yet: an edited question doesn't meet the benchmark's rules. Check its expected answer, facts and sources."
/** Pre-walk 4.4: the save's 409 when another version was saved since this draft opened (stale_version). */
export const CURATED_STALE_TEXT = "A newer version of this benchmark was saved meanwhile, so nothing was saved. Copy your changes, then reload the page to edit the newest one."
/** Pre-walk 4.4: the save's 409 while a generate run or another curated save holds the scope. */
export const CURATED_HELD_TEXT = "A generate run or another save holds this scope right now, so nothing was saved. Save again once it ends."
const CALCULATION_REFUSED = "This calculation is unavailable. Review the options or ask the benchmark owner to check the calculation."
const CALCULATION_UNCONFIRMED = "We couldn't confirm the save. Check the latest version before retrying this same calculation."

const messageOf = (err: unknown) => (err instanceof Error ? err.message : "")

/** Pre-walk 4.4: a save's refusal in the Benchmark's words; null leaves the step to the drafts' own words. */
export function groundTruthRefusalText(step: string, err: unknown): string | null {
  if (step !== "save") return null
  const status = err instanceof ApiError ? err.status : null
  const message = messageOf(err)
  if (status === 422) return message.includes("nothing to save") ? CURATED_NOTHING_CHANGED_TEXT : CURATED_SAVE_REFUSED_TEXT
  if (status === 409 && message.includes("stale_version")) return CURATED_STALE_TEXT
  if (status === 409 && (message.includes("generate_running") || message.includes("curated_hold"))) return CURATED_HELD_TEXT
  return null
}

/** The drafts route refused a generated benchmark's draft because the caller isn't an owner of its scope. */
export const NOT_OWNER_TEXT = "Only an owner of this benchmark's scope can edit its ground truth. Ask one of them, or an admin."

type Resolved = { state: "resolving" } | { state: "off"; reason: GroundTruthOff } | {
  state: "ready"; benchmark: EditingBenchmark; runVersion: number
}

/** The run's fields the editing reads: its benchmark and dataset as the server names them (api 1.104). */
export type GroundTruthRun = Pick<RunSummary, "question_set_ref" | "scope_id" | "benchmark_version" | "benchmark_id" | "dataset_ref"> & {
  /** Pre-walk 4.12: the Benchmark screen's own: edit the scope's generated benchmark, found by its scope_id in the
   * benchmarks list (the server's naming), never by a benchmark_id rebuilt here. `benchmark_id` is then unused. */
  byScope?: boolean
}

const CHANGED = "The draft changed or the reply didn't match. Copy your changes, then reload the page to review the latest draft before editing."
const UNCONFIRMED = "We couldn't confirm this edit. Check the draft again. If it changed elsewhere, copy your changes before you reload."
const UNCHANGED = "We couldn't confirm this edit. The draft still shows the previous revision. Review your changes and press Apply again."
// Only the numeric messages from the drafts core's _within and _facts_within are safe to repeat.
const FIELD_BOUND = /^at most \d{1,3}(?:,\d{3})* (?:characters|facts) \(this one has \d{1,3}(?:,\d{3})*\)$/

interface ApplyCheck {
  before: Draft
  question: DraftQuestion
  turn?: number
  patch: GroundTruthPatch
  reply: "sending" | "accepted" | "lost" | "refused" | "conflict"
  confirmed: boolean
}

function sameList<T>(a: T[] | null | undefined, b: T[] | null | undefined, equal: (x: T, y: T) => boolean) {
  if (a == null || b == null) return a == null && b == null
  return Array.isArray(a) && Array.isArray(b) && a.length === b.length && a.every((v, i) => equal(v, b[i]))
}

function sameSources(a: DraftSource[] | null | undefined, b: DraftSource[] | null | undefined) {
  return sameList(a, b, (x, y) => x?.kind === y.kind && x.ref === y.ref && (x.name ?? null) === (y.name ?? null))
}

function samePersona(actual: DraftPersonaExpectation | undefined, sent: DraftPersonaExpectation | null) {
  if (!sent) return actual == null
  return actual?.expect === sent.expect && (actual.expected_answer ?? null) === (sent.expected_answer ?? null)
    && sameList(actual.expected_facts, sent.expected_facts, Object.is)
    && sameSources(actual.expected_sources, sent.expected_sources)
}

/** Both the edit response and the ordered read must identify the exact submitted edit. An edit of a turn
 * changes its own fields, never the question's. Optional persona fields can come back null instead of absent. */
function matchesApply(next: Draft, { before, question, turn, patch }: ApplyCheck, unchanged = false): boolean {
  if (next?.draft_id !== before.draft_id || next.owner !== before.owner || next.benchmark_id !== before.benchmark_id
    || next.base_version !== before.base_version || next.revision !== before.revision + (unchanged ? 0 : 1) || !Array.isArray(next.questions)) return false
  const found = next.questions.filter((q) => q?.id === question.id)
  const q = found[0]
  if (found.length !== 1 || q.question !== question.question || (q.turns?.length ?? 0) !== (question.turns?.length ?? 0)) return false
  const target = turn == null ? q : q.turns?.[turn - 1]
  if (turn != null && !q.turns?.every((t, i) => t?.turn === i + 1 && t.question === question.turns?.[i]?.question)) return false
  const expected = unchanged ? (turn == null ? question : question.turns?.[turn - 1]) : patch
  return !!target && !!expected && target.expected_answer === expected.expected_answer
    && sameList(target.expected_facts, expected.expected_facts, Object.is)
    && sameSources(target.expected_sources, expected.expected_sources)
    && Object.entries(patch.personas ?? {}).every(([id, entry]) =>
      samePersona(q.personas?.[id], unchanged ? question.personas?.[id] ?? null : entry))
}

export function useGroundTruthEditing(run: GroundTruthRun | null, client: GroundTruthClient = apiGroundTruthClient): GroundTruthEditing {
  const ref = run?.question_set_ref ?? null
  const benchmarkId = run?.benchmark_id ?? null
  const datasetRef = run?.dataset_ref ?? null
  const byScope = run?.byScope === true ? run.scope_id ?? null : null
  const [resolved, setResolved] = useState<{ ref: string | null; value: Resolved }>({ ref: null, value: { state: "resolving" } })
  // A run that names no question set is settled (read-only); only "no run yet" stays resolving.
  const value: Resolved = run != null && ref == null ? { state: "off", reason: "not_a_benchmark" }
    : resolved.ref === ref ? resolved.value : { state: "resolving" }
  const benchmark = value.state === "ready" ? value.benchmark : null
  const [opened, setOpened] = useState<{ id: string; benchmarkId: string } | null>(null)
  // Keep the same draft while a newly saved version's dataset is resolving.
  const draftId = opened && (!benchmark || opened.benchmarkId === benchmark.id) ? opened.id : null
  const pin = useRef<{ version: number; revision?: number; owner?: string } | null>(null)
  const pending = useRef<ApplyCheck | null>(null)
  const [applying, setApplying] = useState(false)
  const [applied, setApplied] = useState<AppliedEdit | null>(null)
  const [editing, setEditing] = useState<string | null>(null)
  // Keep the choice across a confirmed Apply, which remounts the form at the new revision.
  const [choice, setChoice] = useState<Choice | null>(null)
  const [opening, setOpening] = useState(false)
  const [problem, setProblem] = useState<string | null>(null)
  const [refusal, setRefusal] = useState<BoundRefusal | null>(null)
  // Pre-walk 4.4: a refused save in the Benchmark's words. The drafts hook words it as Chat does ("Ask the chat"), so
  // the save is wrapped here: its refusal's own words replace exactly the hook's words for that refusal.
  const [saveWords, setSaveWords] = useState<{ words: string; replaces: string } | null>(null)
  const saving = useMemo<GroundTruthClient>(() => ({
    ...client,
    read: async (id) => {
      const check = pending.current
      const target = pin.current
      const next = await client.read(id)
      // Reject before useDraft can publish the new revision and remount the form over the user's edits.
      if (!target || target !== pin.current || next.draft_id !== id || next.benchmark_id !== opened?.benchmarkId
        || !next.owner || (target.owner != null && next.owner !== target.owner)
        || !Number.isSafeInteger(next.revision) || next.revision < 1 || !Array.isArray(next.questions)
        || check !== pending.current || check?.reply === "sending") throw new Error("Draft not confirmed")
      // A Save conflict/timeout also triggers useDraft's ordered read, but can never authorize another revision.
      const advanced = !check && next.base_version != null && next.base_version > target.version
      if (check?.reply === "conflict" || (target.revision != null && (advanced || next.revision > target.revision + (check ? 1 : 0)))) {
        setProblem(CHANGED)
        throw new Error("Draft changed")
      }
      if (next.base_version !== target.version) throw new Error("Draft not confirmed")
      if (!check) {
        if (target.revision != null && next.revision !== target.revision) throw new Error("Draft not confirmed")
        target.revision = next.revision
        target.owner = next.owner
        return next
      }
      if ((check.reply === "lost" || check.reply === "refused") && matchesApply(next, check, true)) {
        // A lost acknowledgement doesn't justify replaying the edit. Keep the original editable form.
        if (check.reply === "lost") setProblem(UNCHANGED)
        pending.current = null
        return check.before
      }
      if (check.reply === "refused" || !matchesApply(next, check)) throw new Error("Edit not confirmed")
      target.revision = next.revision
      check.confirmed = true
      setApplied({ draftId: id, revision: next.revision, questionId: check.question.id, turn: check.turn })
      pending.current = null
      setProblem(null)
      return next
    },
    edit: async (id, revision, edits) => {
      // AnswerJudging shares this draft. Don't let a secondary edit bypass a pending reconciliation.
      const target = pin.current
      if (pending.current || !target || target.revision !== revision) throw new Error("Edit not confirmed")
      const next = await client.edit(id, revision, edits)
      if (next.draft_id !== id || next.owner !== target.owner || next.benchmark_id !== opened?.benchmarkId
        || next.base_version !== target.version || next.revision !== revision + 1) {
        setProblem(CHANGED)
        throw new Error("Draft changed")
      }
      target.revision = next.revision
      return next
    },
    save: async (draftId, revision, name, replacements) => {
      const target = pin.current
      if (pending.current || !target || target.revision !== revision) throw new Error("Edit not confirmed")
      setSaveWords(null)
      try {
        const saved = replacements ? await client.save(draftId, revision, name, replacements) : await client.save(draftId, revision, name)
        // A receipt for the base itself cannot confirm a change to its calculation.
        const savedBefore = !replacements && saved?.version === target.version
        if (saved?.benchmark_id !== opened?.benchmarkId || (!savedBefore && saved.version !== target.version + 1)) {
          setProblem(CHANGED)
          throw new Error("Save not confirmed")
        }
        target.version = saved.version
        setChoice(null)
        return saved
      } catch (err) {
        const status = statusOf(err)
        let words = groundTruthRefusalText("save", err)
        if (replacements && status === 422 && messageOf(err).includes("calculation_replacements")) {
          words = CALCULATION_REFUSED
          setChoice((c) => c && { ...c, state: "refused" })
        } else if (replacements && saveMayHaveFinished(status)) {
          words = CALCULATION_UNCONFIRMED
          setChoice((c) => c && { ...c, state: "retry" })
        }
        if (status === 403) setProblem(NOT_OWNER_TEXT)
        else if (words === CURATED_STALE_TEXT) setProblem(words)
        else if (words != null) setSaveWords({ words, replaces: problemText("save", err) })
        else if (status === 409) setProblem(CHANGED)
        throw err
      }
    },
  }), [client, opened])
  const drafted = useDraft({ client: saving, draftId, changed: 0, onNote: NO_NOTE, onRun: NO_NOTE })
  const d = drafted.draft
  const q = d?.questions.find((question) => question.id === editing)
  const base = d?.base_version
  const scoped = choice && choice.draftId === d?.draft_id && choice.version === base ? choice : null
  const selected = scoped && scoped.questionId === editing ? scoped.option : null
  const retry = scoped?.state === "retry"
  const options = q && d && value.state === "ready" && value.benchmark.source === "generated" && d.benchmark_id === value.benchmark.id
    && d.base_version === value.runVersion && value.runVersion === value.benchmark.latestVersion && drafted.saved?.revision !== d.revision
    ? offeredCalculations(q) : []
  const unavailable = !!selected && (scoped?.state === "refused"
    || !options.some((o) => o.item_id === selected.item_id && o.label === selected.label))
  const calculation: CalculationPicker | undefined = q && d && base && (options.length || selected) ? {
    options, selected, unavailable, retry,
    select: (itemId) => {
      const option = options.find((o) => o.item_id === itemId)
      if (retry || (itemId && !option)) return
      setChoice(option ? { questionId: q.id, draftId: d.draft_id, version: base, option, state: "selected" } : null)
    },
  } : undefined
  // A confirmed calculation is itself a change, even at revision 1. A lost receipt pins that exact choice.
  const edited = selected ? !unavailable : !retry && d != null && d.revision > 1
  const conflict = problem === CHANGED || problem === CURATED_STALE_TEXT || problem === NOT_OWNER_TEXT
  let shownProblem = saveWords != null && drafted.problem === saveWords.replaces ? saveWords.words : drafted.problem
  if (shownProblem === CALCULATION_REFUSED && (!selected || scoped?.state !== "refused")) shownProblem = null
  if (drafted.retryRead && d) shownProblem = retry ? CALCULATION_UNCONFIRMED : UNCONFIRMED
  if (retry && !selected) shownProblem = "Return to the question where you saved the calculation to check that save."
  if (conflict) shownProblem = null
  const canSave = drafted.canSave && edited && !applying && !problem && !refusal
  const actions = useMemo(() => ({
    ...drafted, problem: shownProblem, busy: drafted.busy || applying || !!drafted.retryRead || conflict || retry,
    retryRead: conflict ? undefined : drafted.retryRead,
    canSave,
    save: async () => {
      if (!canSave || !d || !editing) return false
      return selected ? drafted.save({ draft: d, replacements: { [editing]: selected.item_id } }) : drafted.save()
    },
  }), [drafted, shownProblem, canSave, applying, conflict, retry, d, editing, selected])

  useEffect(() => {
    if (ref == null) return
    let live = true
    const settle = (value: Resolved) => { if (live) setResolved({ ref, value }) }
    // a generated benchmark edits too, through its curated version; the drafts routes
    // check the scope's owners, and a refusal says so (NOT_OWNER_TEXT).
    if ((benchmarkId == null && byScope == null) || datasetRef == null) settle({ state: "off", reason: "not_a_benchmark" })
    else {
      void (async () => {
        try {
          const benchmark = (await client.benchmarks()).find((b) => (byScope != null
            ? b.source === "generated" && b.scope_id === byScope
            : b.benchmark_id === benchmarkId))
          if (!live) return
          if (benchmark == null) return settle({ state: "off", reason: "not_a_benchmark" })
          // The run's version is the one whose dataset the run names; nothing parses the name here.
          const asked = (await client.versions(benchmark.benchmark_id)).find((v) =>
            v.benchmark_id === benchmark.benchmark_id && v.dataset_ref === datasetRef)
          if (asked == null) return settle({ state: "off", reason: "not_a_benchmark" })
          settle({ state: "ready", benchmark: { id: benchmark.benchmark_id, name: benchmark.name, source: benchmark.source,
            scopeId: benchmark.scope_id, latestVersion: benchmark.latest_version ?? asked.version }, runVersion: asked.version })
        } catch {
          settle({ state: "off", reason: "unreadable" })
        }
      })()
    }
    return () => { live = false }
  }, [ref, benchmarkId, byScope, datasetRef, client])

  /** Reuse the caller's draft of the newest version, else open one from it: never a draft of another version. */
  const edit = useCallback((questionId: string) => {
    setEditing(questionId)
    setApplied(null)
    if (benchmark == null || draftId != null || opening) return
    setOpening(true)
    setProblem(null)
    void (async () => {
      try {
        // One list read (api 1.104): each summary names its draft's benchmark and base version.
        const latest = (await client.drafts())
          .find((s) => s.benchmark_id === benchmark.id && s.base_version === benchmark.latestVersion)
        // A calculation-only change sends no edit. A spent revision can only replay its original save.
        const reuse = latest && !(benchmark.source === "generated" && latest.revision_saved)
        const id = reuse ? latest.draft_id : (await client.create(benchmark.name, benchmark.id)).draft_id
        pin.current = { version: benchmark.latestVersion }
        pending.current = null
        setOpened({ id, benchmarkId: benchmark.id })
      } catch (err) {
        setProblem(err instanceof ApiError && err.status === 403 ? NOT_OWNER_TEXT : problemText("read", err))
      } finally {
        setOpening(false)
      }
    })()
  }, [benchmark, draftId, opening, client])

  const write = useCallback(async (questionId: string, patch: GroundTruthPatch, turn?: number) => {
    const d = actions.draft
    const question = d?.questions.find((q) => q.id === questionId)
    if (pending.current || actions.busy || !d || !question || d.draft_id !== draftId || d.benchmark_id !== benchmark?.id
      || d.base_version !== pin.current?.version || d.revision !== pin.current?.revision || questionId !== editing
      || (turn == null ? question.turns?.length : question.turns?.[turn - 1]?.turn !== turn)) return false
    const check: ApplyCheck = { before: d, question, turn, patch, reply: "sending", confirmed: false }
    pending.current = check
    setApplying(true)
    setApplied(null)
    setProblem(null)
    setRefusal(null)
    try {
      const response = await client.edit(d.draft_id, d.revision, [{ op: "edit", question_id: questionId, ...(turn != null ? { turn } : {}), ...patch }])
      check.reply = matchesApply(response, check) ? "accepted" : "conflict"
    } catch (err) {
      const status = statusOf(err)
      if (status === 409) check.reply = "conflict"
      else if (status != null && status >= 400 && status < 500 && status !== 408) {
        check.reply = "refused"
        const bound = boundRefusal(err)
        if (bound && FIELD_BOUND.test(bound.words)) setRefusal(bound)
        else setProblem(problemText("confirm", err))
      } else check.reply = "lost"
    } finally {
      if (check.reply === "conflict") setProblem(CHANGED)
      // The one ordered read reconciles a lost response too. Never repeat the edit or follow it with a Save.
      await actions.reload()
      setApplying(false)
    }
    return check.confirmed
  }, [actions, benchmark, client, draftId, editing])

  if (value.state !== "ready") return value
  return { ...value, draft: actions, editing, calculation, opening, applying, applied, problem, refusal, edit, write }
}
