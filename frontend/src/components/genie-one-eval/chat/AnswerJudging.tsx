/**
 * CH4, C3W6: the user's own buttons under one answer of Genie One's, the live ask's or a run's. One component, on one
 * set of routes, so the two places can't drift.
 * - Right and Wrong record the verdict through the verdict route (api 1.92). The user's current verdict is read back
 *   on a run's answer, and a recorded verdict is told to the chat (verdict_recorded).
 * - Fix sources and Fix facts are one draft edit each through useDraft.correct, the draft panel's action path, which
 *   tells the chat too. Save makes them a benchmark version.
 *
 * No tool of the agent's presses any of them. Type, radius and font come only from the shared tokens and components.
 */
import { createContext, useContext, useEffect, useId, useLayoutEffect, useMemo, useRef, useState, type ReactNode } from "react"
import { Search } from "lucide-react"
import { Button } from "@/components/ui/button"
import { RADIUS, TYPE } from "@/components/genie-one-eval/v2/shell/visual-tokens"
import { cn } from "@/lib/utils"
import { FIELD_FOCUS } from "./field-focus"
import type { ChatNote, DraftQuestion } from "@/types"
import { noTraceReason, statusOf, type DraftClient } from "./draft-types"
import { isConversation } from "./conversation"
import { NarrowRequirements } from "./NarrowRequirements"
import { SourceCorrection } from "./SourceCorrection"
import type { LiveAskClient } from "./live-ask"
import { notKeptLines } from "./not-kept"
import { unpublishedBase, type DraftActions, type Replacement } from "./useDraft"
import {
  ACCEPTED_TEXT, ACCEPT_NOT_YET_TEXT, KEEP_RETRY_TEXT, CANCEL_TEXT, DONE_TEXT, FACT_SAVED_TEXT, heldFactsText, sourceName,
  LIVE_ASK_AGAIN_TEXT, NEEDS_FACTS_HINT, NOT_KEPT_LEAD, AFTER_RIGHT_HELP, FIX_FACTS_HELP, FIX_FACTS_LABEL, FIX_FACTS_TEXT, FIX_SOURCES_TEXT, SEARCH_SOURCES_TEXT,
  confirmLabel, CONFIRMING_FACT_TEXT, DRAFT_TROUBLE_TEXT, SAVING_CORRECTION_TEXT,
  RIGHT_TEXT, SAVE_FACT_TEXT, SOURCES_SAVED_TEXT, VERDICT_FAILED_TEXT, VERDICT_LABEL, VERDICT_NO_TRACE_TEXT,
  VERDICT_NOT_WRITTEN_TEXT, VERDICT_NOT_YOURS_TEXT, WRONG_TEXT, verdictText,
  OPEN_SETUP_TEXT, RIGHT_NOT_KEPT_UNTRACED_TEXT, VERDICT_STORE_UNREACHABLE_TEXT, VERDICT_TRACE_PENDING_TEXT, WRONG_KEPT_UNTRACED_TEXT,
} from "./chat-copy"

/** A cited source, from the live stream or a run's repeat. */
export interface CitedSource { kind: string; ref: string; label: string }

type Fixing = "facts" | "prompt" | null
type Grade = "right" | "wrong"
type DraftStep = { grade: Grade; untraced?: boolean; traceId?: string }
type Pending = { grade: Grade; step: "record" | "check" } | (DraftStep & { step: "draft" })
type DraftReceipt = { text: string; alert?: boolean; retry?: DraftStep & { target: DraftQuestion }; awaitingFact?: boolean }
const gradeLabel = (v: Grade) => v === "right" ? RIGHT_TEXT : WRONG_TEXT

interface AnswerEditor {
  proposals: Readonly<Record<string, readonly string[]>>
  client: Pick<DraftClient, "searchAssets" | "toolsSeen">
}
const Editor = createContext<AnswerEditor | null>(null)

/** Both kinds of transcript slot share the panel's proposals and search client, never another draft owner. */
export function AnswerEditorProvider({ proposals, client, children }: AnswerEditor & { children: ReactNode }) {
  const value = useMemo(() => ({ proposals, client }), [proposals, client])
  return <Editor.Provider value={value}>{children}</Editor.Provider>
}

// A second click can reach the outer disclosure before React paints the busy state.
function useEditorLock() {
  const locked = useRef(false)
  const [saving, setSaving] = useState(false)
  const onSavingChange = (next: boolean) => {
    locked.current = next
    setSaving(next)
  }
  return { locked, saving, onSavingChange }
}

export function AnswerJudging({ observationRef, client, draft, draftId, question, questionId, cited, readBack = false, seedVerdict, compact, onNote, onReviewConfirmed, onAskAgain, keepGrade = false, allowReplacement = false, onVerdict, onOpenSetup, gradeNext = false, answerText = null, attach }: {
  /** The answer's ref: a live ask's observation_ref, or a run's {run_id}:{question_id}:{repeat}. */
  observationRef: string
  client: Pick<LiveAskClient, "verdict" | "current">
  draft: DraftActions
  /** A live slot can outlast its draft or a question with the same local ID. */
  draftId?: string
  question?: string
  /** The draft question the corrections edit; one the draft doesn't hold leaves them off. */
  questionId: string
  cited: readonly CitedSource[]
  /** Read the user's own current verdict back on mount (a run's answer, judged earlier perhaps). */
  readBack?: boolean
  /** Exact observation from this viewer's run read. Null means ungraded; undefined requires a fallback read. */
  seedVerdict?: "right" | "wrong" | null
  /** The workspace provides the review heading and separator. */
  compact?: boolean
  onNote?: (note: ChatNote) => void
  /** Update the run's personal review overlay after a press, including a verified read after a timeout. */
  onReviewConfirmed?: (ref: string, verdict: Grade) => void
  /** The live card's Ask again: offered beside a verdict that can't be recorded for this answer yet. */
  onAskAgain?: () => void
  /** The question's saved grade stays its ground truth; a verdict here edits nothing in the draft. */
  keepGrade?: boolean
  /** Only a fresh, completed single-question replay can be explicitly adopted after feedback. */
  allowReplacement?: boolean
  /** The user's verdict on this answer, read back or recorded: a run answer shows it beside the judges'. */
  onVerdict?: (verdict: "right" | "wrong" | null) => void
  /** chat-3aj (W1b): the page's Setup and access opener (the mount's onOpenSetup); absent, the line says where in words. */
  onOpenSetup?: () => void
  /** Say the next step (grade it) while the answer has no verdict; the live card's fresh answer. */
  gradeNext?: boolean
  /** The answer's own text (Markdown), whose Source block names each source a keep leaves out. */
  answerText?: string | null
  /** A live turn after the first: its Right or Wrong attaches it to its parent item as that turn (add_turn), which
   * sets its ground truth. Absent, the verdict keeps or marks its own question as before. */
  attach?: { questionId: string; turn: number }
}) {
  // A reconciliation read can explicitly return null, overriding an older seed.
  const [written, setVerdict] = useState<Grade | null>()
  const [current, setCurrent] = useState<"right" | "wrong" | "unread" | null>(null)
  const verdict = written !== undefined ? written : seedVerdict !== undefined ? seedVerdict : current === "unread" ? null : current
  const verdictRef = useRef(onVerdict)
  useEffect(() => { verdictRef.current = onVerdict }, [onVerdict])
  useEffect(() => { verdictRef.current?.(verdict) }, [verdict])
  const [said, setSaid] = useState<{ text: string; alert?: boolean; askAgain?: boolean; setup?: boolean; check?: Grade } | null>(null)
  const [pending, setPending] = useState<Pending | null>(null)
  const inFlight = useRef<Grade | null>(null)
  const [fixing, setFixing] = useState<Fixing>(null)
  // api 1.228: after a kept Right, the facts proposed from the answer are offered once; Cancel closes them.
  const [proposalsClosed, setProposalsClosed] = useState(false)
  const [sourcesOpen, setSourcesOpen] = useState(false)
  const [sourcesSaved, setSourcesSaved] = useState(false)
  const [reviewReqOpen, setReviewReqOpen] = useState(false)
  const sources = useEditorLock()
  const facts = useEditorLock()
  const sourceButton = useRef<HTMLButtonElement>(null)
  const sourceFormId = useId()
  const [kept, setKept] = useState<DraftReceipt | null>(null)
  const [reviewTrace, setReviewTrace] = useState<string | null>(null)
  const updating = useEditorLock()
  const editor = useContext(Editor)
  const inDraft = draftId == null || draftId === draft.draft?.draft_id
  const target = inDraft ? draft.draft?.questions.find((x) => x.id === (attach?.questionId ?? questionId)) : null
  const reviewing = keepGrade && allowReplacement && gradeNext && !attach && !readBack && draftId && draft.draft?.benchmark_id
    && draft.draft.base_version && target?.origin === "chat" && !isConversation(target) && target.question === question
    && draft.savedItems?.questionIds.has(questionId) ? target : null
  const adopted = !!(reviewing && reviewTrace && reviewing.verdict_trace_id === reviewTrace && reviewing.graded_by)
  const q = target && !attach && (!keepGrade || (adopted && unpublishedBase(draft))) && !isConversation(target)
    && (question == null || question === target.question) ? target : null
  const heldTurn = target?.turns?.find((t) => t.turn === (attach?.turn ?? 1) && (question == null || question === t.question))
  const canAttach = !!(attach && target && draft.attachTurn && attach.turn > (target.turns?.length ?? 1))
  const canUpdateDraft = (grade: Grade) => canAttach || !!(!keepGrade && q && (grade === "right" ? draft.acceptAnswer : draft.markNeedsFacts))
  const waiting = q != null && q.needs_facts === true && q.expected_facts.length === 0
  const live = gradeNext && !compact
  const press = useRef(0)
  // Stable draft callbacks act on the latest revision. Don't apply a pending grade to a replacement question.
  const editable = !!q || canAttach
  const latest = useRef({ id: draft.draft?.draft_id, target, editable })
  useLayoutEffect(() => { latest.current = { id: draft.draft?.draft_id, target, editable } }, [draft.draft?.draft_id, target, editable])

  useEffect(() => {
    if (!readBack || seedVerdict !== undefined || written !== undefined) return
    let live = true
    client.current(observationRef).then(
      (c) => { if (live) setCurrent(c.ref === observationRef ? c.verdict : "unread") },
      () => { if (live) setCurrent("unread") },
    )
    return () => { live = false }
  }, [readBack, client, observationRef, seedVerdict, written])

  /** Keep a Right answer as the question's expected one. L3-34: refused because the Right just written
   * isn't read back yet, it says so and offers the keep again. */
  const keep = async (replacement?: Replacement): Promise<DraftReceipt | null> => {
    if ((!q && !replacement) || !draft.acceptAnswer) return null
    const dropped = replacement ? await draft.acceptAnswer(questionId, observationRef, replacement)
      : await draft.acceptAnswer(questionId, observationRef)
    if (typeof dropped === "string") return {
      text: dropped, alert: true,
      retry: q && (dropped === ACCEPT_NOT_YET_TEXT || dropped === DRAFT_TROUBLE_TEXT) ? { grade: "right", target: q } : undefined,
    }
    const text = live ? "Expected answer kept in your draft." : ACCEPTED_TEXT
    return { text: dropped.length ? `${text} ${NOT_KEPT_LEAD} ${notKeptLines(dropped, answerText, cited).join(" ")}` : text }
  }

  // useDraft orders the writes. Only the latest press owns the receipt, even when a keep is already in flight.
  const writeDraft = async ({ grade: v, untraced, traceId }: DraftStep) => {
    const mine = press.current
    if (!target || !canUpdateDraft(v)) return
    if (!latest.current.editable || latest.current.id !== draft.draft?.draft_id || latest.current.target?.id !== target.id
      || latest.current.target.question !== target.question) {
      setKept({ text: "The draft changed. Check the question before saving; this review didn't update it.", alert: true })
      return
    }
    setPending({ grade: v, step: "draft" })
    const retry = { grade: v, untraced, traceId, target }
    let receipt: DraftReceipt | null = null
    try {
      if (attach && canAttach && !untraced) {
        const ok = await draft.attachTurn?.(attach.questionId, attach.turn, observationRef)
        receipt = ok ? { text: "Follow-up added to your draft." } : { text: "Couldn't add this follow-up to your draft.", alert: true, retry }
      } else if (q && v === "right") {
        receipt = untraced ? { text: RIGHT_NOT_KEPT_UNTRACED_TEXT } : await keep()
      } else if (q && v === "wrong" && draft.markNeedsFacts) {
        const marked = await draft.markNeedsFacts(questionId, traceId)
        if (!marked) {
          receipt = { text: "Couldn't update this question in your draft. Check the draft before saving.", alert: true, retry }
        } else if (untraced) {
          receipt = { text: WRONG_KEPT_UNTRACED_TEXT, awaitingFact: true }
        }
      }
    } catch {
      receipt = { text: DRAFT_TROUBLE_TEXT, alert: true, retry }
    } finally {
      if (mine === press.current) {
        setKept(receipt)
        // Don't grow a bottom-pinned conversation mid-write. The user can still
        // open Fix facts and type while waiting; only confirmation is gated.
        if (live && q && v === "wrong") setFixing((open) => open ?? "prompt")
        if (v === "right" && receipt && !receipt.alert && !untraced) {
          setFixing((open) => open === "prompt" ? null : open)
        }
      }
    }
  }

  // A lost response isn't a refusal. A read confirms the current choice, not whether
  // this POST changed it. Never replay a note or a dependent draft edit on that basis.
  const checkFeedback = async (v: Grade, mine: number) => {
    setPending({ grade: v, step: "check" })
    try {
      const result = await client.current(observationRef)
      if (mine !== press.current) return
      if (result.ref !== observationRef) throw new Error("Mismatched observation")
      setVerdict(result.verdict)
      setReviewTrace(result.trace_id)
      if (result.verdict != null) onReviewConfirmed?.(observationRef, result.verdict)
      if (result.verdict !== verdict) setKept(null)
      if (result.verdict !== v) {
        const found = result.verdict ? `Current feedback: ${gradeLabel(result.verdict)}.` : "No feedback found yet."
        setSaid({ text: `${found} Check your choice before trying again.`, alert: true })
        return
      }
      setSaid({ text: `Current feedback: ${gradeLabel(v)}.` })
      if (target && verdict !== v && canUpdateDraft(v)) {
        setKept({ text: "Your draft wasn't updated. Check it before continuing.", alert: true,
          retry: { grade: v, traceId: result.trace_id, target } })
      }
    } catch {
      if (mine === press.current) setSaid({ text: "Couldn't confirm your feedback. Check it before trying again.", alert: true, check: v })
    }
  }

  const judgeNow = async (v: Grade, mine: number) => {
    try {
      const r = await client.verdict(observationRef, { verdict: v })
      if (mine !== press.current) return
      if (r.ref !== observationRef || r.verdict !== v) return checkFeedback(v, mine)
      setVerdict(r.verdict)
      setReviewTrace(r.trace_id)
      onReviewConfirmed?.(observationRef, r.verdict)
      setSaid({ text: live && r.recorded ? `Feedback recorded: ${gradeLabel(v)}.` : verdictText(r.verdict, r.recorded) })
      if (r.recorded || verdict !== v) setKept(null)
      if (!r.recorded) return
      onNote?.({ kind: "verdict_recorded", observation_ref: observationRef, verdict: r.verdict })
      await writeDraft({ grade: v, traceId: r.trace_id })
    } catch (err) {
      if (mine !== press.current) return
      const status = statusOf(err)
      if (status == null || status === 408 || status === 504 || (status === 502 && err instanceof Error && err.message.includes("TimeoutError"))) {
        return checkFeedback(v, mine)
      }
      // chat-3ai (api 1.130): a 409 names its reason after answer_has_no_trace.
      const reason = status === 409 ? noTraceReason(err) : null
      if (reason === "trace_store_unreachable") {
        setSaid({ text: VERDICT_STORE_UNREACHABLE_TEXT, alert: true, setup: true })
        // A Wrong still waits for facts in the draft (a plain edit, no trace); a Right's answer can't be kept yet.
        if (q) await writeDraft({ grade: v, untraced: true })
        return
      }
      if (reason === "trace_pending") {
        setSaid({ text: VERDICT_TRACE_PENDING_TEXT, alert: true })
        return
      }
      const text = status === 404 ? VERDICT_NOT_YOURS_TEXT : status === 409 ? VERDICT_NO_TRACE_TEXT
        : status === 502 ? VERDICT_NOT_WRITTEN_TEXT : VERDICT_FAILED_TEXT
      setSaid({ text, alert: true, askAgain: status === 409 })
    }
  }

  // Lock before React paints, including for a same-tick double press. An opposite
  // choice is a new intent; only its completion may unlock the controls.
  const start = (request: Pending) => {
    const { grade, step } = request
    if (updating.locked.current || inFlight.current === grade || (step === "record" && said?.check)) return
    inFlight.current = grade
    const mine = ++press.current
    if (step === "record") setPending(request)
    const action = step === "draft" ? writeDraft(request) : step === "check" ? checkFeedback(grade, mine) : judgeNow(grade, mine)
    const tracked = action.finally(() => {
      if (mine !== press.current) return
      inFlight.current = null
      setSourcesSaved(false)
      setPending(null)
    })
    draft.trackGrade?.(tracked)
  }
  const retry = kept?.retry?.target === target ? kept?.retry : undefined
  const prompt = live && verdict == null
  let help = "Feedback only. This won't change your draft."
  if (canAttach) help = "Grading adds this follow-up to the same question in your draft."
  else if (heldTurn && (attach || !keepGrade)) help = "Feedback only. This won't change the turn in your draft."
  else if (keepGrade) help = "Feedback only. This won't replace the saved grade."
  else if (q && draft.acceptAnswer) help = q.expected_sources.length
    ? "Right keeps this answer and replaces the draft’s sources with the ones Genie One cited."
    : "Right keeps this as the expected answer in your draft."
  const statusId = useId()
  const blocked = !!pending || !!said?.check
  const previous = unpublishedBase(draft)
  const replace = async (clearFacts: boolean) => {
    if (!reviewing || !reviewTrace || verdict !== "right" || blocked || inFlight.current || draft.busy || updating.locked.current) return
    updating.onSavingChange(true)
    try {
      setKept(await keep({ question: reviewing, traceId: reviewTrace, clearFacts }))
    } finally {
      updating.onSavingChange(false)
    }
  }
  const awaitingVerdict = pending?.step === "record" || pending?.step === "check"
  const check = said?.check
  const offered = live && !!q && verdict === "right" && !!kept && !kept.alert
    && (editor?.proposals[q.id] ?? []).some((f) => !q.expected_facts.includes(f))
  const showFacts = fixing === "facts" || fixing === "prompt" || (offered && !proposalsClosed)
  const fixFacts = (
    <Button size="sm" variant="ghost" disabled={!q || facts.saving} aria-expanded={showFacts}
      onClick={() => { if (!facts.locked.current) setFixing(showFacts ? null : "facts") }}
      data-testid="g1e-live-fix-facts">{FIX_FACTS_TEXT}</Button>
  )
  const searchable = !!(editor?.client.searchAssets || editor?.client.toolsSeen)
  const fixes = (
    <>
      <Button ref={sourceButton} type="button" size="sm" variant={live ? "link" : "ghost"}
        className={live ? "gap-1.5 px-0" : undefined} disabled={!q} aria-expanded={sourcesOpen && !!q}
        aria-controls={sourcesOpen ? sourceFormId : undefined} aria-disabled={sources.saving || undefined}
        onClick={() => {
          if (sources.locked.current) return
          setSourcesOpen(!sourcesOpen)
          setSourcesSaved(false)
        }} data-testid="g1e-live-fix-sources">
        {live && <Search className="size-3.5" aria-hidden />}
        {searchable ? SEARCH_SOURCES_TEXT : FIX_SOURCES_TEXT}
      </Button>
      {(!live || !waiting) && fixFacts}
    </>
  )
  const closeEditor = () => {
    setFixing(null)
    setProposalsClosed(true)
  }

  return (
    <div className={cn("space-y-2", compact ? "pt-1" : !live && "border-t border-default pt-3")} data-testid="g1e-answer-judging">
      <div className="flex flex-wrap items-center gap-2">
        {live && <span className={cn(TYPE.small, "grid font-medium text-primary")}>
          <span className={cn("col-start-1 row-start-1", !prompt && "invisible")} aria-hidden={!prompt}
            data-testid={prompt ? "g1e-live-grade-next" : undefined}>Is this answer right?</span>
          {!prompt && <span className="col-start-1 row-start-1">Your feedback</span>}
        </span>}
        <div className="flex gap-2" role="group" aria-label={VERDICT_LABEL}>
          {(["right", "wrong"] as const).map((v) => (
            <Button key={v} type="button" size="sm" variant={verdict === v ? (live ? "secondary" : "default") : "outline"}
              className="border-2 transition-colors hover:translate-y-0 aria-busy:cursor-progress aria-busy:border-accent"
              aria-pressed={verdict === v} aria-disabled={pending?.grade === v || !!said?.check || updating.saving || undefined}
              aria-busy={pending?.grade === v || undefined} aria-describedby={pending?.grade === v ? statusId : undefined}
              onClick={() => start({ grade: v, step: "record" })} data-testid={v === "right" ? "g1e-live-right" : "g1e-live-wrong"}>
              {gradeLabel(v)}
            </Button>
          ))}
        </div>
        {!live && fixes}
      </div>
      {/* The help still sizes this row while recording, even when it wraps. Removing it
          would resize the pinned chat and move both buttons under the pointer. */}
      <div className={cn(TYPE.small, "grid min-w-0 text-secondary")}>
        {live && <p className={cn("col-start-1 row-start-1", (pending || (said && !said.alert)) && "invisible")}>{help}</p>}
        <p id={statusId} className="col-start-1 row-start-1 min-h-[1lh]" role="status" data-testid="g1e-verdict-status">
          {pending?.step === "record" && `Recording feedback: ${gradeLabel(pending.grade)}…`}
          {pending?.step === "check" && "Checking your feedback…"}
          {!awaitingVerdict && said && !said.alert && <span data-testid="g1e-live-verdict-said">{said.text}</span>}
          {pending?.step === "draft" && " Updating draft…"}
        </p>
      </div>
      {!live && !compact && !q && <p className={cn(TYPE.small, "text-secondary")}>Your feedback won't change the judges' result or the saved grade.</p>}
      {readBack && seedVerdict === undefined && written === undefined && current === "unread" && (
        <p className={cn(TYPE.small, "text-secondary")} role="status">Couldn't read your review of this answer.</p>
      )}
      {said?.alert && (
        <div className={cn("flex flex-wrap items-center gap-3", awaitingVerdict && "invisible")}>
          <p className={cn(TYPE.small, "min-w-0 flex-1 text-danger-foreground")}
            role="alert" data-testid="g1e-live-verdict-said">{said.text}</p>
          {check && <Button size="sm" variant="outline" onClick={() => start({ grade: check, step: "check" })}
            data-testid="g1e-check-feedback">Check feedback</Button>}
          {said.askAgain && onAskAgain && (
            <Button size="sm" variant="outline" onClick={onAskAgain} data-testid="g1e-live-verdict-ask-again">{LIVE_ASK_AGAIN_TEXT}</Button>
          )}
          {/* chat-3aj (W1b): the page's Setup and access, where an admin sees how to fix it; without the opener, the words. */}
          {said.setup && onOpenSetup && (
            <Button size="sm" variant="outline" onClick={onOpenSetup} data-testid="g1e-live-open-setup">{OPEN_SETUP_TEXT}</Button>
          )}
        </div>
      )}
      {kept && (!kept.awaitingFact || q?.expected_facts.length === 0) && (
        <div className={cn("flex flex-wrap items-center gap-3", awaitingVerdict && "invisible")}>
          <p className={cn(TYPE.small, "min-w-0 flex-1", kept.alert ? "text-danger-foreground" : "text-secondary")}
            role={kept.alert ? "alert" : "status"} data-testid="g1e-answer-kept">{kept.text}</p>
          {retry && (q || canAttach) && (
            <Button size="sm" variant="outline" disabled={draft.busy || blocked} onClick={() => start({ ...retry, step: "draft" })} data-testid="g1e-answer-keep-retry">
              {q && retry.grade === "right" ? KEEP_RETRY_TEXT : "Retry draft update"}
            </Button>
          )}
          {live && q && !kept.alert && q.origin !== "generated" && !isConversation(q) && q.expected_answer && (
            <Button size="sm" variant="ghost" aria-expanded={reviewReqOpen}
              onClick={() => setReviewReqOpen((open) => !open)} data-testid="g1e-live-review-requirements">
              Review requirements
            </Button>
          )}
        </div>
      )}
      {live && q && reviewReqOpen && q.origin !== "generated" && !isConversation(q) && (
        <NarrowRequirements question={q} draft={draft} disabled={blocked} />
      )}
      {live && previous && !blocked && !kept?.alert && !waiting && (kept || (q && verdict === "wrong" && q.needs_facts)) &&
        <p role="status" className={cn(TYPE.small, "font-medium text-primary")}>Save as version {previous + 1} in the benchmark workspace to include your changes.</p>}
      {reviewing && !blocked && verdict === "right" && reviewTrace && !adopted && draft.acceptAnswer &&
        <UseGroundTruth key={draft.draft?.revision} question={reviewing} onUse={replace}
          busy={updating.saving} disabled={draft.busy || !!draft.retryRead} />}
      {reviewing && !blocked && verdict === "wrong" && (
        <p className={cn(TYPE.small, "text-secondary")}>{q
          ? "This answer is still in your draft. Review it before saving."
          : "The saved version hasn’t changed."} To correct it, choose Edit the ground truth in Questions.</p>
      )}
      {live && heldTurn?.needs_facts && !heldTurn.expected_facts.length && (
        <p className={cn(TYPE.small, "text-secondary")}>Save leaves this conversation out until this turn has a correct value.</p>
      )}
      {waiting && (
        <div className={cn(TYPE.small, "flex flex-wrap items-center gap-1 text-secondary")} data-testid="g1e-answer-needs-facts">
          {live ? <>Save leaves this question out until you add the correct value. {fixFacts}</> : NEEDS_FACTS_HINT}
        </div>
      )}
      {live && q && <div className="flex flex-wrap items-center gap-x-3">{fixes}</div>}
      {q && sourcesOpen && (
        <SourceCorrection key={`${draft.draft?.draft_id}:${q.id}`} id={sourceFormId} question={q} cited={cited}
          client={editor?.client} draft={draft} pending={blocked} onSavingChange={sources.onSavingChange}
          onClose={(saved) => {
            setSourcesOpen(false)
            setSourcesSaved(saved)
            sourceButton.current?.focus()
          }} />
      )}
      {q && sourcesSaved && <p className={cn(TYPE.small, "break-words text-secondary")} role="status">
        {SOURCES_SAVED_TEXT} {q.expected_sources.map(sourceName).join(", ")}
      </p>}
      {q && showFacts && (
        <FixFacts question={q} draft={draft} onClose={closeEditor} focus={fixing === "facts"} live={live} grading={blocked} lock={facts}
          onEdit={fixing === "prompt" ? () => setFixing("facts") : undefined}
          proposals={live ? editor?.proposals[q.id] : undefined} afterRight={offered && fixing === null} />
      )}
    </div>
  )
}

function UseGroundTruth({ question, onUse, busy, disabled }: {
  question: DraftQuestion; onUse: (clearFacts: boolean) => void; busy: boolean; disabled: boolean
}) {
  const [facts, setFacts] = useState<"keep" | "clear" | null>(null)
  const name = useId()
  return <div className={cn(TYPE.small, "space-y-2 border-t border-default pt-3 text-secondary")}>
    <p>This replaces the expected answer and sources in your draft. It also updates expected tools if Genie One reported them.</p>
    {question.expected_facts.length > 0 && <fieldset className="space-y-1" disabled={disabled || busy}>
      <legend className="font-medium text-primary">Do these facts still apply?</legend>
      <p>{question.expected_facts.join("; ")}</p>
      <div className="flex flex-wrap gap-x-4 gap-y-1">
        <label><input type="radio" name={name} checked={facts === "keep"} onChange={() => setFacts("keep")} /> Keep these facts</label>
        <label><input type="radio" name={name} checked={facts === "clear"} onChange={() => setFacts("clear")} /> Remove from draft</label>
      </div>
    </fieldset>}
    <Button size="sm" variant="outline" data-testid="g1e-use-ground-truth" onClick={() => onUse(facts === "clear")}
      disabled={disabled || busy || (question.expected_facts.length > 0 && !facts)} aria-busy={busy || undefined}>
      {busy ? "Updating draft…" : "Use as ground truth"}
    </Button>
  </div>
}

function FixFacts({ question, draft, onClose, focus, live, grading, lock, onEdit, proposals = [], afterRight = false }: {
  question: DraftQuestion
  draft: DraftActions
  onClose: () => void
  focus: boolean
  live: boolean
  grading: boolean
  lock: ReturnType<typeof useEditorLock>
  onEdit?: () => void
  proposals?: readonly string[]
  /** api 1.228: offered after a Right, from the answer itself. */
  afterRight?: boolean
}) {
  const { id: questionId, expected_facts: current } = question
  const [value, setValue] = useState("")
  const [done, setDone] = useState<boolean | null>(null)
  const [confirming, setConfirming] = useState<string | null>(null)
  const fact = value.trim()
  const pending = [...new Set(proposals)].filter((f) => !current.includes(f) && !draft.confirmed.has(`${questionId}\u0000${f}`))
  const busy = grading || draft.busy || lock.saving
  const disabled = busy || fact === "" || current.includes(fact)
  const failure = !draft.problemAt || draft.problemAt === `fact:${questionId}` ? draft.problem : null
  const save = async (proposal?: string) => {
    if (busy || lock.locked.current) return
    lock.onSavingChange(true)
    setConfirming(proposal ?? null)
    setDone(null)
    const ok = await (proposal == null
      ? draft.correct(questionId, { expected_facts: [...current, fact] })
      : draft.confirmFact(questionId, proposal)).catch(() => false)
    lock.onSavingChange(false)
    setConfirming(null)
    setDone(ok)
    if (ok && proposal == null) setValue((typed) => typed === value ? "" : typed)
  }
  return (
    <div className={cn("space-y-2 border border-default px-3 py-2", RADIUS.control)} data-testid="g1e-live-facts-form">
      {live && <p className={cn(TYPE.small, "font-medium text-primary")}>What should the answer include?</p>}
      {afterRight
        ? <p className={cn(TYPE.small, "text-secondary")} data-testid="g1e-live-facts-after-right">{AFTER_RIGHT_HELP}</p>
        : <p className={cn(TYPE.small, "text-secondary")}>{FIX_FACTS_HELP}</p>}
      {current.length > 0 && <p className={cn(TYPE.small, "text-primary")} data-testid="g1e-live-facts-held">{heldFactsText(current)}</p>}
      {pending.map((proposal) => (
        <p key={proposal} className={cn(TYPE.small, "flex flex-wrap items-center gap-2 text-secondary")}>
          <span className="break-words">Proposed fact: {proposal}</span>
          <Button size="sm" variant="outline" disabled={busy} aria-busy={confirming === proposal || undefined} aria-label={confirmLabel(proposal, question.question)}
            onClick={() => void save(proposal)} data-testid="g1e-live-confirm-proposal">Confirm</Button>
        </p>
      ))}
      <div className="flex flex-wrap items-center gap-2">
        {/* A delayed Wrong may open this while the user is writing elsewhere. Only a direct Fix facts takes focus. */}
        <input autoFocus={focus} value={value} onChange={(e) => { onEdit?.(); setValue(e.target.value); setDone(null) }} aria-label={FIX_FACTS_LABEL}
          placeholder={live ? "Add the correct value" : undefined}
          onKeyDown={(e) => { if (e.key === "Enter" && !e.nativeEvent.isComposing && !disabled) { e.preventDefault(); void save() } }}
          className={cn("min-w-0 flex-[1_1_13rem] border border-default bg-surface px-2 py-1 text-primary", FIELD_FOCUS, RADIUS.control)} data-testid="g1e-live-fact-input" />
        <Button size="sm" variant="outline" disabled={disabled} aria-busy={(lock.saving && confirming == null) || undefined} onClick={() => void save()}
          data-testid="g1e-live-save-fact">{live ? "Confirm" : SAVE_FACT_TEXT}</Button>
        <Button size="sm" variant="ghost" disabled={lock.saving} onClick={() => { if (!lock.locked.current) onClose() }}
          data-testid="g1e-live-facts-close">{done === true ? DONE_TEXT : CANCEL_TEXT}</Button>
      </div>
      <p className={cn(TYPE.small, "text-secondary empty:m-0")} role="status">
        {lock.saving ? confirming != null ? CONFIRMING_FACT_TEXT : SAVING_CORRECTION_TEXT : done && (live ? "Updated in your draft." : FACT_SAVED_TEXT)}
      </p>
      {done === false && <p className={cn(TYPE.small, "text-danger-foreground")} role="alert">{failure || "Couldn't save this fact. Try again."}</p>}
    </div>
  )
}
