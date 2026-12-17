/**
 * The draft's actions, in one place: read it, confirm a fact, Save and Run. The panel's buttons and the
 * buttons in the agent's messages both call these, so there's one action path with two places to press it. Each calls
 * a REST route through the DraftClient (api 1.86's draft routes, and POST /runs), then tells the chat in a note. A
 * stale revision is re-read, never overwritten.
 */
import { createRef, useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState } from "react"
import { UPSTREAM_TITLE, clearHistoryRefusedText, missingGrantsFrom } from "@/lib/genie-one-eval"
import type { ChatNote, ChatSessionSaved, Draft, DraftEdit, DraftQuestion, DroppedCitation, SavedVersion } from "@/types"
import { codeOf, saveMayHaveFinished, statusOf, type CalculationReplacements, type DraftClient } from "./draft-types"
import { suggestBenchmarkName } from "./benchmark-name"
import { openBenchmarkDraft, savedMembership, type OpenedBenchmark } from "./benchmark-entry"
import {
  ACCEPT_NOT_FOUND_TEXT, ACCEPT_NOT_YET_TEXT, ACCEPT_NO_TRACE_TEXT, DRAFT_CHANGED_TEXT, DRAFT_TROUBLE_TEXT, DRAFT_UNAVAILABLE_TEXT, FACT_REFUSED_TEXT, RUN_GRANTS_TEXT, RUN_REFUSED_TEXT,
  SAVE_CHANGED_TEXT, SAVE_REFUSED_TEXT, SAVE_TIMED_OUT_TEXT,
} from "./chat-copy"

export type DraftStep = "read" | "confirm" | "accept" | "save" | "run"

/** A refusal in words, for the step that met it: the draft routes' 409, 422, 502 and 503, and POST /runs' refusals in
 * Screens' words. Never a field's code or a stored message. */
export function problemText(step: DraftStep, err: unknown): string {
  const status = statusOf(err)
  if (status === 503 && step !== "run") return DRAFT_UNAVAILABLE_TEXT
  if (step === "accept") {
    // Accept_answer's own refusals.
    const code = codeOf(err)
    if (code === "verdict_not_right") return ACCEPT_NOT_YET_TEXT
    if (code === "answer_has_no_trace") return ACCEPT_NO_TRACE_TEXT
    if (status === 404) return ACCEPT_NOT_FOUND_TEXT
    if (status === 409) return DRAFT_CHANGED_TEXT
  }
  if (step === "run") {
    if (missingGrantsFrom(err) != null) return RUN_GRANTS_TEXT
    const clearing = clearHistoryRefusedText(err)
    if (clearing) return clearing
    if (saveMayHaveFinished(status)) return "We couldn’t confirm the start. Check Runs before starting another run."
    return RUN_REFUSED_TEXT
  }
  if (step === "save" && saveMayHaveFinished(status)) return SAVE_TIMED_OUT_TEXT
  if ((step === "confirm" || step === "accept") && saveMayHaveFinished(status)) {
    return "We couldn’t confirm this change. Check the draft before you try again."
  }
  if (status === 409 && step === "save" && codeOf(err) === "stale_version") {
    return "This benchmark has a newer version. Open the latest version and review your changes before saving."
  }
  if (status === 409) return step === "save" ? SAVE_CHANGED_TEXT : DRAFT_CHANGED_TEXT
  if (status === 422) return step === "save" ? SAVE_REFUSED_TEXT : FACT_REFUSED_TEXT
  if (status === 502) return `${UPSTREAM_TITLE} Try again.`
  return DRAFT_TROUBLE_TEXT
}

export interface Replacement {
  question: DraftQuestion
  traceId: string
  clearFacts: boolean
}

export interface DraftActions {
  draft: Draft | null
  /** Only the accepted GET for this draft_changed event, never a replay or an optimistic edit. */
  readPair?: { before: Draft | null; after: Draft } | null
  /** Opened from Questions, before this chat has saved. The base is not a save receipt. */
  base?: { version: number; unchanged: boolean; items: OpenedBenchmark["items"] }
  problem: string | null
  /** The submitting control owns this alert; don't repeat it above the question list. */
  problemAt?: "save" | `fact:${string}` | `sources:${string}` | `answer:${string}`
  busy: boolean
  saving?: boolean
  finishingGrades?: boolean
  retryRead?: () => Promise<void>
  savedItemsStatus?: "checking" | "ready" | "unavailable"
  retrySavedItems?: () => void
  /** The version this chat saved, and the revision it saved. ADR-112: the benchmark version it wrote, and how many
   * questions it left out until they have facts (both unknown for a save read back on return). */
  saved: { revision: number; ref: string; version?: number; skipped?: number; replacements?: CalculationReplacements } | null
  /** Facts confirmed here, by `${questionId}\u0000${fact}`. */
  confirmed: ReadonlySet<string>
  /** Each resolves true once its route answered and the chat was told; false, the refusal is in `problem`. */
  confirmFact: (questionId: string, fact: string) => Promise<boolean>
  correct: (questionId: string, patch: Pick<DraftEdit, "expected_answer" | "expected_facts" | "expected_sources" | "expected_tools">) => Promise<boolean>
  /** Keep a Right answer's text and cited sources as the question's expected ones (accept_answer). Resolves
   * the citations it didn't keep, or the refusal in words. Optional: a mount that builds its own actions (the question
   * workspace's) may leave it out. */
  acceptAnswer?: (questionId: string, observationRef: string, replacement?: Replacement) => Promise<DroppedCitation[] | string>
  /** A Wrong answer's question waits for facts; a save leaves it out until it has them. */
  markNeedsFacts?: (questionId: string, traceId?: string) => Promise<boolean>
  /** chat-3ac (lane M18 finding 2): the person's removal and bulk add, pressed on the agent's card. Optional, as
   * acceptAnswer is. */
  removeQuestion?: (questionId: string) => Promise<boolean>
  addQuestions?: (questions: readonly { question: string; expected_answer?: string }[]) => Promise<boolean>
  /** chat-3af (ADR-113 SC-5), CH-2: the live turns of a question's conversation, attached to that question as its next
   * turns (add_turn, each at its own number). Its turn 1 is the question itself, so only the turns it doesn't hold go. A
   * question the draft doesn't hold is refused: a turn never becomes a question of its own. Optional, as acceptAnswer is. */
  saveConversation?: (questionId: string, turns: readonly string[], goal?: string) => Promise<boolean>
  /** A live turn's verdict, pressed on its card, attached to its parent question as that turn (add_turn). Its verdict
   * sets its ground truth on the draft, as add_conversation sets a turn's. Optional, as acceptAnswer is. */
  attachTurn?: (questionId: string, turn: number, observationRef: string) => Promise<boolean>
  /** Only the generated ground-truth editor confirms calculations, against the specific draft it displayed. */
  save: (confirmation?: CalculationConfirmation) => Promise<boolean>
  /** chat-3aq: a Right or Wrong the person just pressed, with its keep (accept_answer) as its last step. Save waits for
   * every grade so tracked before it reads the draft, so the version holds the grades pressed before it. Optional, as
   * acceptAnswer is. */
  trackGrade?: (grade: Promise<unknown>) => void
  /** Runs the saved version; a message's Run names the version the agent asked to run (its confirm's ref). */
  run: (questionSetRef?: string, askingGroup?: string | null) => Promise<boolean>
  /** Whether Save can be pressed now. */
  canSave: boolean
  /** The saved version's own items as read (null until read, or with no version to read): the questions it holds,
   * and how many are graded (graded_by set): the count the re-run (RERUN_MIN_GRADED) reads. Optional, as acceptAnswer is: a
   * mount that builds its own actions (the question workspace's) may leave it out. */
  savedItems?: { questionIds: ReadonlySet<string>; graded: number } | null
  /** chat-3w: the benchmark and version the draft was saved as (null before), for Open the benchmark. Optional, as
   * savedItems is. */
  savedTarget?: { benchmarkId: string; version: number } | null
  /** chat-3w: whether the next save names a new benchmark (no benchmark set yet), the name it will send, and its setter. */
  namesBenchmark?: boolean
  benchmarkName?: string
  setBenchmarkName?: (name: string) => void
}

/** A receipt is about one revision. Don't predict a new number when the base can't be confirmed. */
export function unpublishedBase({ draft, saved, base, savedTarget }: DraftActions) {
  if (!draft?.benchmark_id || !draft.base_version) return null
  if (base) return base.unchanged ? null : base.version
  const version = saved?.version ?? savedTarget?.version
  return saved && version === draft.base_version && draft.revision > saved.revision ? version : null
}

/** The next free question ids after the draft's own ("q7", "q8"), as the agent's add_questions takes them. */
export function nextIds(taken: readonly string[], n: number): string[] {
  const nums = taken.map((t) => /^q(\d+)$/.exec(t)).filter((m): m is RegExpExecArray => m != null).map((m) => Number(m[1]))
  const start = Math.max(0, ...nums) + 1
  return Array.from({ length: n }, (_, i) => `q${start + i}`)
}

/** A session stores the dataset ref and revision, not a version number. Only an unchanged draft's base
 * identifies that save directly. Otherwise match the exact ref, never the newest version. */
function useSavedVersion(client: DraftClient, draft: Draft | null, saved: DraftActions["saved"], savedId?: string, base?: DraftActions["base"]) {
  const benchmarkId = savedId ?? draft?.benchmark_id
  const ref = saved?.ref
  // Save into can target a benchmark before this chat has saved. Read membership, never invent a receipt.
  const targetVersion = !saved && !base ? draft?.base_version : null
  const [attempt, setAttempt] = useState(0)
  const key = (ref || targetVersion) && benchmarkId ? JSON.stringify([draft?.draft_id, benchmarkId, ref, saved?.version ?? targetVersion, attempt]) : null
  const [read, setRead] = useState<{
    key: string
    version?: number
    items: DraftActions["savedItems"]
  } | null>(null)
  const current = read && read.key === key ? read : null
  const version = targetVersion ?? saved?.version ?? current?.version ?? (saved && saved.revision === draft?.revision ? draft.base_version : null)
  useEffect(() => {
    if (current || !key || !benchmarkId || !client.versionItems) return
    let live = true
    const check = async () => {
      let exact = version
      try {
        if (!exact && ref && client.versions) {
          const entries = await client.versions(benchmarkId)
          exact = entries.find((v) => v.benchmark_id === benchmarkId && v.dataset_ref === ref)?.version
        }
        if (!live) return
        if (!exact) {
          setRead({ key, items: null })
          return
        }
        const items = await client.versionItems!(benchmarkId, exact)
        // The saved record has one grader for the whole conversation, not one per turn.
        if (live) setRead({ key, version: exact, items: savedMembership(items) })
      } catch {
        if (live) setRead({ key, version: exact ?? undefined, items: null })
      }
    }
    void check()
    return () => { live = false }
  }, [client, current, key, ref, benchmarkId, version])
  const savedTarget = useMemo(() => saved && benchmarkId && version ? { benchmarkId, version } : null, [saved, benchmarkId, version])
  const savedItems = base?.items ?? current?.items ?? null
  const savedItemsStatus: DraftActions["savedItemsStatus"] = savedItems ? "ready"
    : key && client.versionItems && !current ? "checking" : "unavailable"
  const retry = useCallback(() => setAttempt((n) => n + 1), [])
  const retrySavedItems = key && client.versionItems && (version || client.versions) ? retry : undefined
  return { savedTarget, savedItems, savedItemsStatus, retrySavedItems }
}

type CalculationConfirmation = { draft: Draft; replacements: CalculationReplacements }
type DraftProblem = { text: string; at?: DraftActions["problemAt"] }
type DraftHandlers = Required<Pick<DraftActions, "confirmFact" | "correct" | "acceptAnswer" | "markNeedsFacts"
  | "removeQuestion" | "addQuestions" | "saveConversation" | "attachTurn" | "save" | "run">>

function matchesDraft(next: Draft, draftId: string | null, previous: Draft | null) {
  return next.draft_id === draftId && (!previous || previous.owner === next.owner)
    && new Set(next.questions.map((q) => q.id)).size === next.questions.length
}

// contracts/run.py benchmark_parts: only new Save replies must name a benchmark dataset.
const BENCHMARK_NAME = /^[A-Za-z0-9_]+\.[A-Za-z0-9_]+\.benchmark_([a-z0-9_]{1,64})__b([1-9][0-9]*)$/

function confirmsSave(v: SavedVersion, draft: Draft, expectedVersion: number | null) {
  if (typeof v?.benchmark_id !== "string"
    || (draft.benchmark_id != null && v.benchmark_id !== draft.benchmark_id)
    || !Number.isSafeInteger(v.version) || v.version < 1 || (expectedVersion != null && v.version !== expectedVersion)
    || !Number.isSafeInteger(v.skipped) || v.skipped < 0 || v.skipped > draft.questions.length
    || typeof v.question_set_ref !== "string") return false
  const parts = BENCHMARK_NAME.exec(v.question_set_ref)
  return parts !== null && !/__v[0-9a-f]{8}/.test(parts[1])
    && parts[1] === v.benchmark_id.replaceAll("-", "_") && parts[2] === String(v.version)
}

export function useDraft({ client, draftId, changed, announcedRevision, onNote, onRun, onProposals, restored = null, importing = false, initial, recoverBase = false }: {
  initial?: OpenedBenchmark
  /** A returning session can refer to a published benchmark without having saved it itself. */
  recoverBase?: boolean
  client: DraftClient
  draftId: string | null
  importing?: boolean
  /** Bumped on each draft_changed: re-read. */
  changed: number
  /** The announcement is a lower bound, never the evidence for a change. */
  announcedRevision?: number
  onNote: (note: ChatNote) => void
  onRun: (runId: string) => void
  /** api 1.228: facts proposed from an answer just kept as Right, for the author to confirm. Nothing is saved here. */
  onProposals?: (questionId: string, facts: string[]) => void
  /** The version the session last saved, read back on return (ChatSession.saved); a save here replaces it. */
  restored?: ChatSessionSaved | null
}): DraftActions & { reload: () => Promise<void> } {
  const seed = initial?.draft.draft_id === draftId ? initial.draft : null
  const [draft, showDraft] = useState<Draft | null>(seed)
  const [read, setRead] = useState<{ before: Draft | null; after: Draft; changed: number } | null>(null)
  const [recovered, setRecovered] = useState<OpenedBenchmark | null>(null)
  const [writeProblem, setProblem] = useState<DraftProblem | null>(null)
  const [readProblem, setReadProblem] = useState<DraftProblem | null>(null)
  const problem = writeProblem ?? readProblem
  const [pendingActions, setPendingActions] = useState(0)
  const busy = importing || pendingActions > 0
  const [savePhase, setSavePhase] = useState<"reviews" | "saving" | null>(null)
  const [savedHere, setSaved] = useState<(NonNullable<DraftActions["saved"]> & { draftId: string; benchmarkId?: string }) | null>(null)
  const saved = useMemo(() => savedHere ?? (draftId && restored ? { revision: restored.revision, ref: restored.question_set_ref } : null),
    [savedHere, restored, draftId])
  const [confirmed, setConfirmed] = useState<ReadonlySet<string>>(new Set())
  const [typedName, setBenchmarkName] = useState<string | null>(null)
  // A draft switch invalidates callbacks already handed to live cards, including a switch back to the same ID.
  const owner = useMemo(() => ({ draftId, latest: createRef<DraftHandlers>() }), [draftId])
  const active = useRef<typeof owner | null>(null)
  const currentDraft = useRef<Draft | null>(null)
  const readNumber = useRef(0)
  const saving = useRef(false)
  const editing = useRef(false)
  const starting = useRef(false)
  const written = useRef<number | null>(null)
  const saveAttempt = useRef<{ revision: number; version: number | null } | null>(null)
  const gradeTail = useRef<Promise<unknown> | null>(null)
  // chat-3aq: the grades pressed and not yet kept (see trackGrade); Save waits for them.
  const gradesInFlight = useRef<Set<Promise<unknown>>>(new Set())
  useLayoutEffect(() => {
    active.current = owner
    currentDraft.current = seed
    written.current = null
    saveAttempt.current = null
    gradeTail.current = null
    saving.current = editing.current = starting.current = false
    gradesInFlight.current = new Set()
    showDraft(seed)
    setRead(null)
    setRecovered(null)
    setSaved(null)
    setProblem(null)
    setReadProblem(null)
    setPendingActions(0)
    setSavePhase(null)
    setConfirmed(new Set())
    setBenchmarkName(null)
    return () => { active.current = null }
  }, [owner, seed])

  const trackGrade = useCallback((grade: Promise<unknown>) => {
    if (active.current !== owner) return
    const grades = gradesInFlight.current
    const done = () => { grades.delete(grade) }
    grades.add(grade)
    grade.then(done, done)
  }, [owner])

  const opened = initial ?? recovered
  const base = useMemo(() => !saved && opened && draft?.draft_id === opened.draft.draft_id
    && draft.benchmark_id === opened.entry.benchmarkId && draft.base_version === opened.entry.version
    ? { version: opened.entry.version, items: opened.items, unchanged: opened.unchanged && draft.revision === opened.draft.revision }
    : undefined, [saved, opened, draft])
  const { savedTarget, savedItems, savedItemsStatus, retrySavedItems } = useSavedVersion(client, draft, saved, savedHere?.benchmarkId, base)
  // chat-3w: a new benchmark's name, asked only before a draft's benchmark is set; prefilled once from the draft.
  const namesBenchmark = draft != null && !draft.benchmark_id && saved == null
  const benchmarkName = typedName ?? (namesBenchmark ? suggestBenchmarkName(draft) : "")

  const setDraft = useCallback((next: Draft) => {
    const previous = currentDraft.current
    if (active.current !== owner || !matchesDraft(next, draftId, previous)) return false
    if (previous && previous.revision > next.revision) return false
    currentDraft.current = next
    showDraft(next)
    setReadProblem(null)
    return true
  }, [draftId, owner])

  const reload = useCallback(async () => {
    if (!draftId || active.current !== owner) return
    const mine = ++readNumber.current
    const before = currentDraft.current
    const current = () => active.current === owner && mine === readNumber.current
    try {
      const next = await client.read(draftId)
      if (!current()) return
      if (!matchesDraft(next, draftId, currentDraft.current)) {
        setReadProblem({ text: "Couldn’t confirm the draft. Reload it before continuing." })
        return
      }
      if (recoverBase && !currentDraft.current && next.benchmark_id && next.base_version) {
        const entry = { benchmarkId: next.benchmark_id, name: next.name, version: next.base_version }
        const verified = await openBenchmarkDraft(entry, client, current, next)
        if (!current()) return
        if (!verified || next.draft_id !== draftId) {
          setReadProblem({ text: "Couldn't confirm this draft's saved version. Reload the draft or open the latest version in Questions." })
          return
        }
        setRecovered(verified)
      }
      const latest = currentDraft.current
      if (announcedRevision != null && next.revision < announcedRevision && (!latest || latest.revision < announcedRevision)) {
        setReadProblem({ text: "The latest changes aren’t visible yet. Reload the draft before saving." })
        return
      }
      // A late GET of the pre-save target must not roll back a receipt. A newer
      // revision, however, still matters even if Save completed while it was in flight.
      if (latest && latest !== before && next.revision <= latest.revision) return
      if (setDraft(next)) setRead({ before: latest, after: next, changed })
    } catch (err) {
      if (current()) {
        setReadProblem((previous) => ({ text: problemText("read", err), at: previous?.at }))
      }
    }
  }, [client, draftId, owner, recoverBase, setDraft, changed, announcedRevision])

  useEffect(() => {
    if (!seed || changed) void reload()
  }, [reload, changed, seed])

  /** Whether the step's route answered; a refusal is in `problem`, in words. */
  const act = async (step: DraftStep, fn: (d: Draft | null) => Promise<boolean>, at?: DraftActions["problemAt"]): Promise<boolean> => {
    if (active.current !== owner || (step !== "run" && !currentDraft.current)) return false
    const editor = at != null && at !== "save"
    if (editor) {
      if (busy || saving.current || editing.current) return false
      editing.current = true
    }
    setPendingActions((n) => n + 1)
    setProblem(null)
    try {
      const ok = await fn(currentDraft.current)
      if (editor && !ok && active.current === owner) setProblem({ text: DRAFT_CHANGED_TEXT, at })
      return ok
    } catch (err) {
      if (active.current !== owner) return false
      const text = at?.startsWith("sources:") && statusOf(err) === 422
        ? "Couldn't save these sources. Check your selection and try again." : problemText(step, err)
      setProblem({ text, at })
      // A save that timed out may have been written, its target set: the draft is read again, so the next Save
      // goes into that benchmark (the core answers a saved revision with its version) and asks no name.
      const status = statusOf(err)
      if (step !== "run" && (status === 409 || saveMayHaveFinished(status))) await reload()
      return false
    } finally {
      if (active.current === owner) {
        if (editor) editing.current = false
        setPendingActions((n) => n - 1)
      }
    }
  }

  const confirmFact = (questionId: string, fact: string) => act("confirm", async (d) => {
    const q = d?.questions.find((x) => x.id === questionId)
    if (!d || !q) return false
    const next = await client.edit(d.draft_id, d.revision, [{ op: "edit", question_id: questionId, expected_facts: [...q.expected_facts, fact] }])
    if (!setDraft(next)) return false
    setConfirmed((s) => new Set(s).add(`${questionId}\u0000${fact}`))
    onNote({ kind: "fact_confirmed", draft_id: d.draft_id, question_id: questionId })
    return true
  }, `fact:${questionId}`)

  /** The user's own correction of a question (the right sources, the right value as a fact, or narrowing the
   * expected answer), one draft edit; Save makes it a benchmark version. */
  const correct = (questionId: string, patch: Pick<DraftEdit, "expected_answer" | "expected_facts" | "expected_sources" | "expected_tools">) => act("confirm", async (d) => {
    if (!d || !d.questions.some((x) => x.id === questionId)) return false
    const next = await client.edit(d.draft_id, d.revision, [{ op: "edit", question_id: questionId, ...patch }])
    if (!setDraft(next)) return false
    if (patch.expected_facts) onNote({ kind: "fact_confirmed", draft_id: d.draft_id, question_id: questionId })
    // api 1.92: the corrected sources, told with the revision they made.
    if (patch.expected_sources) onNote({ kind: "sources_corrected", draft_id: d.draft_id, question_id: questionId, revision: next.revision })
    if (patch.expected_answer !== undefined && !patch.expected_facts && !patch.expected_sources) {
      onNote({ kind: "draft_edited", draft_id: next.draft_id, revision: next.revision })
    }
    return true
  }, patch.expected_answer !== undefined ? `answer:${questionId}` : patch.expected_facts ? `fact:${questionId}` : `sources:${questionId}`)

  // Verdict requests can overlap. Once their caller has chosen the winning press, order its draft edits
  // behind any already-started keep, using the returned revision even before React's next render.
  function gradeEdit<T>(edit: () => Promise<T>, stale: T): Promise<T> {
    if (active.current !== owner) return Promise.resolve(stale)
    const begin = () => active.current === owner ? edit() : Promise.resolve(stale)
    const pending = gradeTail.current?.then(begin, begin) ?? begin()
    gradeTail.current = pending
    const done = () => { if (gradeTail.current === pending) gradeTail.current = null }
    pending.then(done, done)
    return pending
  }

  const acceptAnswer = (questionId: string, observationRef: string, replacement?: Replacement) => gradeEdit<DroppedCitation[] | string>(async () => {
    const d = currentDraft.current
    if (!d || !d.questions.some((x) => x.id === questionId)) return DRAFT_TROUBLE_TEXT
    if (replacement && (saving.current || editing.current || !d.questions.includes(replacement.question)
      || replacement.question.id !== questionId || replacement.question.origin !== "chat" || replacement.question.turns?.length
      || !d.benchmark_id || !d.base_version || !replacement.traceId)) return DRAFT_CHANGED_TEXT
    setPendingActions((n) => n + 1)
    setProblem(null)
    try {
      const edits: DraftEdit[] = [{ op: "accept_answer", question_id: questionId, observation_ref: observationRef }]
      if (replacement?.clearFacts) edits.push({ op: "edit", question_id: questionId, expected_facts: [] })
      const next = await client.edit(d.draft_id, d.revision, edits)
      if (replacement) {
        const q = next.questions.find((item) => item.id === questionId)
        if (next.draft_id !== d.draft_id || next.owner !== d.owner || next.benchmark_id !== d.benchmark_id
          || next.base_version !== d.base_version || next.revision !== d.revision + 1 || q?.question !== replacement.question.question
          || q.verdict_trace_id !== replacement.traceId || !q.graded_by || !q.expected_answer?.trim()
          || (replacement.clearFacts && q.expected_facts.length)) {
          await reload()
          return DRAFT_CHANGED_TEXT
        }
      }
      if (!setDraft(next)) return DRAFT_CHANGED_TEXT
      const proposed = next.proposed_facts?.[questionId]
      if (Array.isArray(proposed) && proposed.length && active.current === owner) {
        onProposals?.(questionId, proposed.filter((f): f is string => typeof f === "string" && f.trim() !== "").slice(0, 4))
      }
      return (next.dropped_citations ?? []).filter((c) => c.question_id === questionId)
    } catch (err) {
      const words = problemText("accept", err)
      if (active.current !== owner) return words
      setProblem({ text: words })
      if (statusOf(err) === 409 && words === DRAFT_CHANGED_TEXT) await reload()
      return words
    } finally {
      if (active.current === owner) setPendingActions((n) => n - 1)
    }
  }, DRAFT_TROUBLE_TEXT)

  const markNeedsFacts = (questionId: string, traceId?: string) => gradeEdit(() => act("confirm", async (d) => {
    const q = d?.questions.find((x) => x.id === questionId)
    if (!d || !q || q.turns?.length) return false
    // A keep can finish while Wrong is pending. Only undo that exact keep: editing
    // expected_answer clears its Right attribution, while needs_facts alone doesn't.
    const undoKeep = traceId && q.graded_by && q.verdict_trace_id === traceId
    if (!undoKeep && (q.needs_facts || q.expected_facts.length > 0)) return true
    const edit: DraftEdit = { op: "edit", question_id: questionId, needs_facts: true }
    if (undoKeep) edit.expected_answer = null
    return setDraft(await client.edit(d.draft_id, d.revision, [edit]))
  }), false)

  /** chat-3ac (lane M18 finding 2): the person's own removal, from the agent's card; the agent never removes. */
  const removeQuestion = (questionId: string) => act("confirm", async (d) => {
    if (!d || !d.questions.some((x) => x.id === questionId)) return false
    const next = await client.edit(d.draft_id, d.revision, [{ op: "remove", question_id: questionId }])
    if (!setDraft(next)) return false
    onNote({ kind: "draft_edited", draft_id: next.draft_id, revision: next.revision })  // The chat is told
    return true
  })

  /** chat-3ac: the person's own add of many questions at once, from the agent's card, each at the next free id. */
  const addQuestions = (questions: readonly { question: string; expected_answer?: string }[]) => act("confirm", async (d) => {
    if (!d || questions.length === 0) return false
    const ids = nextIds(d.questions.map((q) => q.id), questions.length)
    const next = await client.edit(d.draft_id, d.revision, questions.map((q, i) => ({
      op: "add" as const, question_id: ids[i], question: q.question, ...(q.expected_answer ? { expected_answer: q.expected_answer } : {}),
    })))
    if (!setDraft(next)) return false
    onNote({ kind: "draft_edited", draft_id: next.draft_id, revision: next.revision })
    return true
  })

  /** chat-3af (ADR-113 SC-5): the turns held live, saved as one conversation (add_conversation, each turn's answer ref
   * in the order asked). Its first turn was the draft's question: the conversation takes its place, under its id. The
   * core reads every turn's verdict back and sets that turn's ground truth; nothing is graded here. */
  const saveConversation = (questionId: string, turns: readonly string[], goal?: string) => act("confirm", async (d) => {
    const q = d?.questions.find((x) => x.id === questionId)
    if (!d || !q) return false
    // The item's turns so far (a plain question is turn 1 alone); turns[j] is turn j+1, so the ones it doesn't hold
    // are turns[held..], each attached at its own number, the goal named once on the last.
    const held = q.turns?.length ?? 1
    const pending = turns.slice(held)
    if (pending.length === 0) return true
    const named = goal?.trim() ? { goal: goal.trim() } : {}
    const edits = pending.map((ref, i) => ({
      op: "add_turn" as const, question_id: questionId, turn: held + i + 1, observation_ref: ref,
      ...(i === pending.length - 1 ? named : {}),
    }))
    const next = await client.edit(d.draft_id, d.revision, edits)
    if (!setDraft(next)) return false
    onNote({ kind: "draft_edited", draft_id: next.draft_id, revision: next.revision })
    return true
  })

  const attachTurn = (questionId: string, turn: number, observationRef: string) => gradeEdit(() => act("confirm", async (d) => {
    const q = d?.questions.find((x) => x.id === questionId)
    if (!d || !q) return false
    // A turn the item already holds is not attached again (its verdict was kept with it).
    if (turn <= (q.turns?.length ?? 1)) return true
    const next = await client.edit(d.draft_id, d.revision, [{ op: "add_turn", question_id: questionId, turn, observation_ref: observationRef }])
    if (!setDraft(next)) return false
    onNote({ kind: "draft_edited", draft_id: next.draft_id, revision: next.revision })
    return true
  }), false)

  const save = async (confirmation?: CalculationConfirmation) => {
    if (active.current !== owner || !canSave || !draft || saving.current || editing.current || written.current === draft.revision) return false
    saving.current = true
    try {
      return await act("save", async () => {
        const pending = [...gradesInFlight.current]
        let fresh = draft
        if (pending.length) {
          setSavePhase("reviews")
          await Promise.allSettled(pending)
          if (active.current !== owner) return false
          try {
            fresh = await client.read(draft.draft_id)
          } catch (err) {
            if (active.current === owner) setReadProblem({ text: problemText("read", err), at: "save" })
            return false
          }
          if (active.current !== owner) return false
          if (!setDraft(fresh) || fresh.benchmark_id !== draft.benchmark_id || fresh.base_version !== draft.base_version) {
            setProblem({ text: SAVE_CHANGED_TEXT, at: "save" })
            return false
          }
        }
        if (currentDraft.current !== fresh || !fresh.questions.length || (confirmation && confirmation.draft !== fresh)) {
          setProblem({ text: SAVE_CHANGED_TEXT, at: "save" })
          return false
        }
        const name = namesBenchmark ? benchmarkName.trim() || undefined : undefined
        setSavePhase("saving")
        // A manual retry after a lost reply can return the version already seen on read-back.
        // Keep the original expectation for that revision; a new edit must advance the base.
        // api 1.227: a revision that already has a receipt is not written again; the reply is its base_version.
        const previous = saveAttempt.current
        const nextVersion = fresh.base_version == null ? null
          : fresh.revision_saved === true ? fresh.base_version : fresh.base_version + 1
        const expectedVersion = previous?.revision === fresh.revision
          ? previous.version ?? (fresh.base_version || nextVersion) : nextVersion
        saveAttempt.current = { revision: fresh.revision, version: expectedVersion }
        const v = confirmation
          ? await client.save(fresh.draft_id, fresh.revision, name, confirmation.replacements)
          : await client.save(fresh.draft_id, fresh.revision, name)
        if (active.current !== owner) return false
        if (!confirmsSave(v, fresh, expectedVersion)) {
          setReadProblem({ text: SAVE_TIMED_OUT_TEXT, at: "save" })
          return false
        }
        written.current = fresh.revision
        setDraft({ ...fresh, benchmark_id: v.benchmark_id, base_version: v.version, revision_saved: true })
        setSaved({ draftId: fresh.draft_id, revision: fresh.revision, ref: v.question_set_ref, version: v.version,
          skipped: v.skipped, benchmarkId: v.benchmark_id, ...(confirmation && { replacements: confirmation.replacements }) })
        onNote({ kind: "draft_saved", draft_id: fresh.draft_id, revision: fresh.revision, question_set_ref: v.question_set_ref })
        return true
      }, "save")
    } finally {
      if (active.current === owner) {
        saving.current = false
        setSavePhase(null)
      }
    }
  }

  const run = (questionSetRef?: string, askingGroup?: string | null) => act("run", async () => {
    const ref = questionSetRef ?? saved?.ref
    if (!ref || starting.current) return false
    starting.current = true
    try {
      const started = await client.startRun(ref, askingGroup ?? null)
      if (active.current !== owner) return false
      if (typeof started?.run_id !== "string" || !/^[\da-f]{8}-(?:[\da-f]{4}-){3}[\da-f]{12}$/i.test(started.run_id)
        || !Number.isSafeInteger(started.job_run_id) || started.job_run_id < 1) {
        setProblem({ text: problemText("run", null) })
        return false
      }
      onNote({ kind: "run_started", run_id: started.run_id })
      onRun(started.run_id)
      return true
    } finally {
      if (active.current === owner) starting.current = false
    }
  })

  // The one Save rule, for every Save button (the panel's footer, the message's card): nothing to save while the
  // draft on screen is the revision already saved (a session's save read back is its own draft's). A press then would
  // write nothing new, and Save waits until the draft changes.
  const savedDraftId = savedHere ? savedHere.draftId : restored ? draftId : null
  const alreadySaved = draft != null && saved != null && savedDraftId === draft.draft_id && saved.revision === draft.revision
  const canSave = !busy && !readProblem && draft != null && draft.questions.length > 0 && !alreadySaved && !base?.unchanged
    && (announcedRevision == null || draft.revision >= announcedRevision)

  // chat-3v: the actions keep one identity across renders (each calls this render's own implementation), and the
  // object changes only when its data does: a streamed token re-renders the face, never the panel or the cards.
  const handlers = { confirmFact, correct, acceptAnswer, markNeedsFacts, removeQuestion, addQuestions, saveConversation, attachTurn, save, run }
  const latest = owner.latest
  useLayoutEffect(() => { latest.current = handlers })
  const stable = useMemo(() => ({
    confirmFact: (questionId: string, fact: string) => latest.current!.confirmFact(questionId, fact),
    correct: (questionId: string, patch: Pick<DraftEdit, "expected_facts" | "expected_sources" | "expected_tools">) => latest.current!.correct(questionId, patch),
    acceptAnswer: (questionId: string, observationRef: string, replacement?: Replacement) => latest.current!.acceptAnswer(questionId, observationRef, replacement),
    markNeedsFacts: (questionId: string, traceId?: string) => latest.current!.markNeedsFacts(questionId, traceId),
    removeQuestion: (questionId: string) => latest.current!.removeQuestion(questionId),
    addQuestions: (questions: readonly { question: string; expected_answer?: string }[]) => latest.current!.addQuestions(questions),
    saveConversation: (questionId: string, turns: readonly string[], goal?: string) => latest.current!.saveConversation(questionId, turns, goal),
    attachTurn: (questionId: string, turn: number, observationRef: string) => latest.current!.attachTurn(questionId, turn, observationRef),
    save: (confirmation?: CalculationConfirmation) => latest.current!.save(confirmation),
    run: (questionSetRef?: string, askingGroup?: string | null) => latest.current!.run(questionSetRef, askingGroup),
  }), [latest])
  const readPair = !readProblem && read?.changed === changed && read.after === draft ? read : null
  return useMemo(() => ({ draft, readPair, base, reload, problem: problem?.text ?? null, problemAt: problem?.at, busy, saved, confirmed, canSave, savedItems, savedTarget,
    saving: savePhase !== null, finishingGrades: savePhase === "reviews", retryRead: readProblem ? reload : undefined, savedItemsStatus, retrySavedItems,
    namesBenchmark, benchmarkName, setBenchmarkName, trackGrade, ...stable }),
    [draft, readPair, base, problem, readProblem, reload, busy, saved, confirmed, canSave, savedItems, savedTarget, savedItemsStatus, retrySavedItems,
      savePhase, namesBenchmark, benchmarkName, trackGrade, stable])
}
