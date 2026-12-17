/**
 * CH5 (Chat 3): an action's button in the agent's message. The agent offers it (ask_to_save, ask_to_run,
 * offer_action); the user presses it. Each button is the panel's own action: Save and Run are useDraft's, the ones the
 * draft panel's buttons call; Open in Screens is Screens' opener; Mark applied and Retest now call the routes the
 * Screens fix list calls, for every member of the fix's card, with Screens' Retest dialog. Each then tells the chat in
 * a note, as the panel's button does. Type, radius and font come only from the shared tokens and components.
 */
import { lazy, memo, Suspense, useCallback, useMemo, useRef, useState, type ReactNode } from "react"
import { ClipboardCheck, FilePenLine, Play, RefreshCcw, Save, type LucideIcon } from "lucide-react"
import { Button } from "@/components/ui/button"
import { AskingGroupLine } from "@/components/genie-one-eval/AskingGroupLine"
import { runRecommendations } from "@/components/genie-one-eval/v2/fixes/run-recommendations"
import { useLoad } from "@/components/genie-one-eval/v2/results/useLoad"
import { RADIUS, TYPE } from "@/components/genie-one-eval/v2/shell/visual-tokens"
import { markGenieOneEvalRecommendationApplied } from "@/lib/api"
import { FIX_WITHHELD_TEXT, NO_ACCESS_TEXT, givenAgentNames, isForbidden, isWithheldFix, recommendationTitle } from "@/lib/genie-one-eval"
import { fixStateOf, guardRunOf, isBenchmarkFix, mergeFixes } from "@/lib/genie-one-eval-fixes"
import { flatRecommendations, groupOfRef } from "@/lib/genie-one-eval-v2"
import { cn } from "@/lib/utils"
import type { ChatNote, Draft, Recommendation } from "@/types"
import type { ReviewRows } from "../assistant/content/ActionReceipt"
import { addedRows } from "../assistant/content/ActionReceipt-model"
import type { OpenRun, Sets } from "./ChatPanel"
import { LiveConversation } from "./LiveConversation"
import { LiveSlot } from "./LiveSlot"
import { excludedFromSave, isConversation, liveModeFor, liveSlotKey } from "./conversation"
import { statusOf } from "./draft-types"
import type { OpenedQuestion } from "./RunAnswers"
import type { LiveAskClient, LiveAskStarted } from "./live-ask"
import { messageRunLabel, type MessageAction } from "./message-actions"
import { nextIds, type DraftActions } from "./useDraft"
import {
  ASK_AGAIN_LIVE_TEXT, MARK_APPLIED_AGAIN_TEXT, MARK_APPLIED_TEXT, MARK_FAILED_TEXT, MARKED_APPLIED_TEXT, MESSAGE_FIX_GONE_TEXT,
  MESSAGE_FIX_READING_TEXT, MESSAGE_FIX_UNREADABLE_TEXT, MESSAGE_OPEN_RUN_TEXT, MESSAGE_RUN_TEXT,
  MESSAGE_SAVED_TEXT, MESSAGE_SAVE_TEXT, OPEN_IN_SCREENS_TEXT, OPEN_RUN_TEXT, REMOVED_TEXT, REMOVE_TEXT, RETEST_TEXT, TRY_AGAIN_TEXT, TRY_LIVE_TEXT,
  FINISHING_REVIEWS_TEXT, SAVING_BENCHMARK_TEXT, addAskText, addText, addedText, fixMovedOnText, removeAskText, retestStartedText, savedVersionText,
} from "./chat-copy"

/** chat-3y: the retest dialog loads when a message's Retest is first pressed, not with the chat's first screen. */
const RetestDialog = lazy(() => import("@/components/genie-one-eval/v2/fixes/RetestDialog").then((m) => ({ default: m.RetestDialog })))
const RunAnswers = lazy(() => import("./RunAnswers").then((m) => ({ default: m.RunAnswers })))

export interface ActionContext {
  draft: DraftActions
  reviewRows?: ReviewRows
  targetName?: string
  sets: Sets
  onOpenRun?: OpenRun
  onNote: (note: ChatNote) => void
  onForbidden: () => void
  /** A message's button marked or retested a fix: the panel's list reads its fixes again. */
  onFixesChanged: () => void
  /** Bumped on every fix note, from either place: a fix's button reads its state again. */
  fixesRead: number
  /** Chat 3: the live ask, the chat's session, and the session's interactive run once an ask has started one. */
  live: { client: LiveAskClient; sessionId: string | null; runId: string | null; onStarted: (s: LiveAskStarted) => void
    /** chat-3ag: where each live card in the conversation is, so the panel's Try live goes to it. */
    register?: (slot: string, el: HTMLElement | null) => void
    /** chat-3aj (W1b): the page's Setup and access opener, for a verdict the trace store can't take. */
    onOpenSetup?: () => void }
  /** Polish item 4: a run answer's Open, in Chat: the question workspace, as a full view. */
  onOpenQuestion?: (open: OpenedQuestion) => void
}

function Frame({ text, icon: Icon = FilePenLine, consequence, children }: {
  text: ReactNode; icon?: LucideIcon; consequence?: ReactNode; children?: ReactNode
}) {
  return (
    <div className={cn("flex min-w-0 flex-wrap items-center gap-3 border border-default bg-surface p-3 wrap-anywhere", RADIUS.control)}
      data-testid="g1e-chat-message-action">
      <div className="min-w-0 flex-1 basis-56 space-y-1">
        <p className={cn(TYPE.chatBase, "flex items-start gap-2 font-semibold text-primary")}>
          <Icon aria-hidden className="mt-1 size-4 shrink-0 text-accent" />{text}
        </p>
        {consequence && <p className={cn(TYPE.chatDetail, "text-secondary")}>{consequence}</p>}
      </div>
      {children}
    </div>
  )
}

function Said({ text, alert = false }: { text: string; alert?: boolean }) {
  return (
    <p className={cn(TYPE.chatReceipt, "w-full wrap-anywhere", alert ? "text-danger-foreground" : "text-secondary")} role={alert ? "alert" : "status"}
      data-testid="g1e-chat-message-action-said">{text}</p>
  )
}

/** chat-3v: memoised. The card's action is read again from its step on every render (a new object, the same fields),
 * so it's compared by its fields; the context by identity (the face keeps it across a streamed token). */
type CardProps = { action: MessageAction; ctx: ActionContext }
export const MessageActionCard = memo(function MessageActionCard(props: CardProps) {
  // A restored turn can reuse a position. Never transfer a receipt, group choice or editor to a different offer.
  return <MessageActionCardImpl key={JSON.stringify([props.ctx.live.sessionId, props.action])} {...props} />
}, (a, b) => a.ctx === b.ctx && JSON.stringify(a.action) === JSON.stringify(b.action))

function PreviousOffer({ text }: { text: string }) {
  return <Said text={`${text} This offer needs the original draft. Review the benchmark before continuing.`} />
}

function MessageActionCardImpl({ action, ctx }: CardProps) {
  if (action.action === "save" || action.action === "run") return <VersionCard action={action} ctx={ctx} />
  if (action.action === "open_run") return <OpenRunCard runId={action.runId} ctx={ctx} />
  if (action.action === "try_question") {
    const draft = ctx.draft.draft
    const question = draft?.questions.find((q) => q.id === action.questionId && q.question === action.question)
    if (draft?.draft_id !== action.draftId || !question) {
      return <PreviousOffer text={action.question} />
    }
    const keepGrade = isConversation(question) || liveModeFor(ctx.draft, question.id) !== "try"
    // chat-3af (ADR-113 SC-5): the live card holds a conversation, its follow-ups in the same Genie One conversation.
    // chat-3ag: in its slot, so the panel's Try live for this question comes here rather than drawing a second card.
    return (
      <LiveSlot slot={liveSlotKey(question.id, keepGrade)} register={ctx.live.register}
        label={`${keepGrade ? ASK_AGAIN_LIVE_TEXT : TRY_LIVE_TEXT}: ${action.question}`}>
        <LiveConversation question={action.question} draftId={action.draftId} questionId={action.questionId}
          keepGrade={keepGrade} replay={keepGrade && isConversation(question) ? question.turns : undefined}
          client={ctx.live.client} draft={ctx.draft} runId={ctx.live.runId} sessionId={ctx.live.sessionId} onStarted={ctx.live.onStarted}
          onNote={ctx.onNote} onOpenSetup={ctx.live.onOpenSetup} />
      </LiveSlot>
    )
  }
  if (action.action === "run_answers") {
    return (
      <Suspense fallback={<p role="status">Opening answers…</p>}>
        <RunAnswers runId={action.runId} questionId={action.questionId} client={ctx.live.client} draft={ctx.draft}
          onNote={ctx.onNote} onForbidden={ctx.onForbidden} onOpenQuestion={ctx.onOpenQuestion} />
      </Suspense>
    )
  }
  if (action.action === "remove_question" || action.action === "add_questions") return <EditCard action={action} ctx={ctx} />
  return <FixActionCard action={action.action} runId={action.runId} fixId={action.fixId} ctx={ctx} />
}

/** chat-3ac (lane M18 finding 2): the agent asked to remove a question, or to add many at once; the person presses
 * the button, which calls the draft's edit route, as the panel's own buttons do. The agent never makes these edits. */
function EditCard({ action, ctx }: { action: Extract<MessageAction, { action: "remove_question" | "add_questions" }>; ctx: ActionContext }) {
  const d = ctx.draft
  const [said, setSaid] = useState<"refused" | { before: Draft } | { receipt: ReturnType<typeof addedRows> } | null>(null)
  const pressing = useRef(false)
  // Some edit offers name the draft but not a revision. Pin the first matching read before enabling the press.
  const [revision, setRevision] = useState(action.revision)
  if (revision == null && d.draft?.draft_id === action.draftId) setRevision(d.draft.revision)
  const removing = action.action === "remove_question"
  const text = removing ? removeAskText(action.question)
    : action.questions.length === 1 ? "Add this question to the draft?" : addAskText(action.questions.length)
  const list = !removing && (
    <ol className={cn(TYPE.small, "w-full list-decimal space-y-1 pl-5 text-secondary [overflow-wrap:anywhere]")} data-testid="g1e-chat-message-add-list">
      {action.questions.map((q, i) => (
        <li key={i}>{q.question}{q.expected_answer && <p>Expected answer: {q.expected_answer}</p>}</li>
      ))}
    </ol>
  )
  if (said && said !== "refused") {
    if ("before" in said) {
      const after = d.draft
      if (removing) {
        const removed = after && after.draft_id === action.draftId && after.owner === said.before.owner
          && after.revision === said.before.revision + 1 && !after.questions.some((q) => q.id === action.questionId)
        return <Said text={removed ? `${REMOVED_TEXT} ${action.question}` : "Check the current draft."} />
      }
      const issued = nextIds(said.before.questions.map((q) => q.id), action.questions.length)
      setSaid({ receipt: after && addedRows(said.before, after, action.questions, issued) })
      return null
    }
    const { receipt } = said
    if (!receipt || removing || d.draft?.draft_id !== receipt.draftId || d.draft.owner !== receipt.owner) {
      return <Said text="Check the current draft before making any more changes." />
    }
    const count = receipt.ids.length
    return (
      <div className="space-y-1">
        <details className={cn(TYPE.chatDetail, "text-secondary")}>
          <summary className="cursor-pointer">{count === 1 ? "Added 1 question to the draft." : addedText(count)}</summary>
          {list}
        </details>
        {ctx.reviewRows && d.draft.revision === receipt.revision && !d.retryRead &&
          <Button size="sm" variant="secondary" onClick={() => ctx.reviewRows?.(receipt.ids)} data-testid="g1e-chat-review-questions">
            {count === 1 ? `Review question ${receipt.number}` : "Review questions"}
          </Button>}
      </div>
    )
  }
  if (d.draft?.draft_id !== action.draftId || revision !== d.draft.revision
    || (removing && !d.draft.questions.some((q) => q.id === action.questionId && q.question === action.question))) {
    return <><PreviousOffer text={text} />{list}</>
  }
  const press = async () => {
    if (!d.draft || pressing.current) return
    pressing.current = true
    setSaid(null)
    const ok = removing ? await d.removeQuestion?.(action.questionId) : await d.addQuestions?.(action.questions)
    pressing.current = false
    setSaid(ok ? { before: d.draft } : "refused")
  }
  return (
    <Frame text={text}>
      {list}
      <Button size="sm" variant="outline" disabled={d.busy || !!d.retryRead || !(removing ? d.removeQuestion : d.addQuestions)} onClick={() => void press()}
        data-testid={removing ? "g1e-chat-message-remove" : "g1e-chat-message-add"}>
        {removing ? REMOVE_TEXT : action.questions.length === 1 ? "Add 1 question" : addText(action.questions.length)}
      </Button>
      {said === "refused" && d.problem && <Said text={d.problem} alert />}
    </Frame>
  )
}

function VersionCard({ action, ctx }: { action: Extract<MessageAction, { action: "save" | "run" }>; ctx: ActionContext }) {
  const d = ctx.draft
  const [receipt, setReceipt] = useState<string | null>(null)
  const [pressed, setPressed] = useState<"pending" | { savedAs: string } | null>(null)
  const pressing = useRef(false)
  const [refused, setRefused] = useState(false)
  const [askingGroup, setAskingGroup] = useState<string | null>(null)
  const saving = action.action === "save"
  if (receipt) return <Said text={receipt} />
  const draft = d.draft
  const version = d.saved?.version ?? d.savedTarget?.version
  const knownVersion = typeof version === "number" && Number.isSafeInteger(version) && version > 0 ? version : undefined
  const savedText = knownVersion ? savedVersionText(knownVersion, d.saved?.skipped) : MESSAGE_SAVED_TEXT
  if (pressed && pressed !== "pending") {
    setReceipt(`${savedText} ${pressed.savedAs}`)
    return null
  }
  const pending = saving ? d.finishingGrades ? FINISHING_REVIEWS_TEXT : SAVING_BENCHMARK_TEXT : "Starting run…"
  if (!draft || draft.draft_id !== action.draftId || draft.revision !== action.revision
    || (!saving && (!action.questionSetRef || (d.saved && (d.saved.ref !== action.questionSetRef || d.saved.revision !== action.revision))))) {
    if (pressed) return <Said text={pending} />
    if (refused && d.problem) return <Said text={d.problem} alert />
    return <PreviousOffer text={saving ? MESSAGE_SAVE_TEXT : MESSAGE_RUN_TEXT} />
  }
  const listed = !saving && ctx.sets.sets.find((s) => s.ref === action.questionSetRef && !s.error)
  const name = ctx.targetName || (listed && listed.scope) || (saving && d.benchmarkName?.trim()) ||
    (draft.benchmark_id ? "This benchmark" : draft.name)
  const target = !saving && knownVersion ? `${name} · v${knownVersion}` : name
  if (saving && d.saved?.revision === action.revision && !pressed) return <Said text={`${savedText} ${name}`} />
  const excluded = saving ? draft.questions.filter(excludedFromSave).length : 0
  const exclusion = excluded ? ` ${excluded} ${excluded === 1 ? "question" : "questions"} will be left out until corrected.` : ""
  const press = async () => {
    if (pressing.current) return
    pressing.current = true
    setPressed("pending")
    setRefused(false)
    const ok = saving ? await d.save() : action.questionSetRef && await d.run(action.questionSetRef, askingGroup)
    pressing.current = false
    if (!ok) { setPressed(null); setRefused(true) }
    else if (!saving) setReceipt(`Run started. ${target}${askingGroup ? ` · ${askingGroup}` : ""}`)
    else setPressed({ savedAs: target })
  }
  return (
    <Frame icon={saving ? Save : Play} text={saving ? `Save a benchmark version of “${target}”?` : `Run the saved version of “${target}”?`}
      consequence={saving ? `Draft revision ${draft.revision}${draft.base_version ? ` · Based on v${draft.base_version}` : ""}.${exclusion} This won’t start a run.`
        : "Ask Genie One as the run group. Unsaved edits aren’t included."}>
      {!saving && <AskingGroupLine questionSetRef={action.questionSetRef} onAskingGroup={setAskingGroup} />}
      <Button size="sm" className="g1e-write-primary" aria-busy={!!pressed || undefined}
        disabled={!!pressed || d.busy || !!d.retryRead || (saving && !d.canSave)} onClick={() => void press()}
        data-testid={`g1e-chat-message-${action.action}`}>{saving ? "Save" : "Run"}</Button>
      {pressed && <Said text={pending} />}
      {refused && d.problem && <Said text={d.problem} alert />}
    </Frame>
  )
}

function OpenRunCard({ runId, ctx }: { runId: string; ctx: ActionContext }) {
  const run = ctx.sets.runs.find((r) => r.run_id === runId)
  const [note, setNote] = useState(false)
  return (
    <Frame text={run ? messageRunLabel(run, ctx.sets.sets) : MESSAGE_OPEN_RUN_TEXT}>
      <Button size="sm" variant="outline" onClick={() => (ctx.onOpenRun ? ctx.onOpenRun(runId) : setNote(true))}
        data-testid="g1e-chat-message-open-run">{OPEN_RUN_TEXT}</Button>
      {note && <Said text={OPEN_IN_SCREENS_TEXT} />}
    </Frame>
  )
}

const CAN: Record<"mark_applied" | "retest", ReadonlySet<string>> = {
  mark_applied: new Set(["proposed", "no_effect", "regressed"]),
  retest: new Set(["applied", "not_enough_evidence"]),
}

/** Only a matching receipt counts toward the batch. An unknown result stops the next write. */
async function markConfirmed(member: Recommendation) {
  const reply = await markGenieOneEvalRecommendationApplied(member.recommendation_id)
  if (reply?.recommendation_id !== member.recommendation_id || reply.run_id !== member.run_id
    || reply.target_ref !== member.target_ref || reply.fix_state !== "applied" || isWithheldFix(reply)) {
    throw new Error("Unconfirmed mark")
  }
  return reply
}

function FixActionCard({ action, runId, fixId, ctx }: { action: "mark_applied" | "retest"; runId: string; fixId: string; ctx: ActionContext }) {
  const { onForbidden, onNote, onFixesChanged, sets } = ctx
  const [load, retry] = useLoad(`${runId}:${ctx.fixesRead}`, () => runRecommendations(runId), onForbidden)
  const [marking, setMarking] = useState(false)
  const [said, setSaid] = useState<{ text: string; alert?: boolean; uncertain?: boolean } | null>(null)
  const [retesting, setRetesting] = useState<Recommendation[] | null>(null)
  const found = useMemo(() => {
    if (load.status !== "ready" || !load.data.ready) return null
    // One card per fix, as the Screens list merges them: the button acts on every member.
    const recs = flatRecommendations(load.data)
    if (new Set(recs.map((rec) => rec.recommendation_id)).size !== recs.length) return null
    const merged = mergeFixes(recs.filter((r) => !isBenchmarkFix(r)))
    for (const [id, members] of merged.members) {
      if (members.some((m) => m.recommendation_id === fixId)) {
        const card = merged.fixes.find((f) => f.recommendation_id === id) ?? members[0]
        return { card, members, names: givenAgentNames(load.data) ?? undefined }
      }
    }
    return null
  }, [load, fixId])

  const markApplied = useCallback(async (members: Recommendation[], title: string) => {
    setMarking(true)
    setSaid(null)
    const applied: Recommendation[] = []
    try {
      for (const m of members) applied.push(await markConfirmed(m))
      for (const rec of applied) onNote({ kind: "fix_marked_applied", recommendation_id: rec.recommendation_id })
      setSaid({ text: `${title} · ${MARKED_APPLIED_TEXT}` })
      onFixesChanged()
    } catch (err) {
      const status = statusOf(err)
      if (isForbidden(err)) {
        onForbidden()
        setSaid({ text: NO_ACCESS_TEXT, alert: true })
      } else if (applied.length || status == null || status === 408 || status >= 500) {
        const progress = applied.length ? `${applied.length} of ${members.length} changes confirmed. ` : ""
        setSaid({ text: `${progress}We couldn’t confirm the full change. Check Fixes before continuing.`, alert: true, uncertain: true })
      } else setSaid({ text: MARK_FAILED_TEXT, alert: true })
    } finally {
      setMarking(false)
    }
  }, [onNote, onFixesChanged, onForbidden])

  // A restored offer is not evidence of current visibility. Check before rendering even a title or receipt.
  if (found?.members.some(isWithheldFix)) return <Said text={FIX_WITHHELD_TEXT} />
  if (said && (!said.alert || said.uncertain)) return <Said text={said.text} alert={said.alert} />
  if (sets.loading || load.status === "loading") return <Said text={MESSAGE_FIX_READING_TEXT} />
  const run = sets.runs.find((r) => r.run_id === runId)
  const group = run && groupOfRef(sets.groups, run.question_set_ref)
  if (sets.error != null || !run || !group) {
    return (
      <Frame text="Couldn't confirm the run for this fix.">
        <Button size="sm" variant="outline" onClick={sets.reload}>{TRY_AGAIN_TEXT}</Button>
      </Frame>
    )
  }
  if (load.status !== "ready" || !load.data.ready) {
    return (
      <Frame text={MESSAGE_FIX_UNREADABLE_TEXT}>
        <Button size="sm" variant="outline" onClick={retry}>{TRY_AGAIN_TEXT}</Button>
      </Frame>
    )
  }
  if (!found) return <Said text={MESSAGE_FIX_GONE_TEXT} />

  const { card, members, names } = found
  const state = fixStateOf(card) ?? ""
  const title = recommendationTitle(card, names)
  if (!CAN[action].has(state)) return <Said text={`${title} · ${fixMovedOnText(state)}`} />
  // A resolved group may have no guard. The dialog still validates the server plan and its exact guard ID.
  const guard = guardRunOf(sets.groups, group)

  return (
    <Frame text={title} icon={action === "mark_applied" ? ClipboardCheck : RefreshCcw}
      consequence={<>{messageRunLabel(run, sets.sets)} · {action === "mark_applied"
        ? "Records your change. This doesn’t verify improvement." : "Review the retest before starting it."}</>}>
      {action === "mark_applied" && (
        <Button size="sm" className="g1e-write-primary" disabled={marking} aria-busy={marking || undefined}
          onClick={() => void markApplied(members, title)} data-testid="g1e-chat-message-mark-applied">
          {state === "proposed" ? MARK_APPLIED_TEXT : MARK_APPLIED_AGAIN_TEXT}
        </Button>
      )}
      {marking && <Said text="Recording your change…" />}
      {action === "retest" && (
        <Button size="sm" className="g1e-write-primary" onClick={() => setRetesting(members)} data-testid="g1e-chat-message-retest">{RETEST_TEXT}</Button>
      )}
      {said && <Said text={said.text} alert={said.alert} />}
      {retesting === members && (
        <Suspense fallback={null}>
          <RetestDialog fixes={retesting} runs={sets.runs} guard={guard} onClose={() => setRetesting(null)} onForbidden={onForbidden}
            onStarted={(startedId, label) => {
              setRetesting(null)
              onNote({ kind: "retest_started", run_id: startedId })
              setSaid({ text: `${title} · ${retestStartedText(label)}` })
              sets.refresh()
              onFixesChanged()
            }} />
        </Suspense>
      )}
    </Frame>
  )
}
