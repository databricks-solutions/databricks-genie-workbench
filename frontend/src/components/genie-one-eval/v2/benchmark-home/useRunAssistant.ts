import { useEffectEvent, useLayoutEffect, useRef, useState } from "react"
import { cancelGenieOneEvalReviewTurn, isReviewReply, streamGenieOneEvalReviewTurn } from "@/lib/api"
import type { ReviewChatMessage } from "@/types"
import { canAsk, ReadInterrupted, readThread, reviewRequest, type ReviewLink, type ReviewTurn } from "./assistant-turn"
import type { ReadingPosition } from "../../assistant/workspace/reading-position"

export const SAVED_RESULTS_NOTICE =
  "Uses saved results. Asking here won't rerun Genie One. Questions are sent to the Eval Advisor."

export const PARTIAL_RUN_NOTICE =
  "This is a partial run — not every planned ask or check finished. Guidance reflects only the saved evidence recorded so far."

type AssistantStatus = "idle" | "sending" | "stopping" | "unknown" | "restore" | "checking" | "retry" | "unavailable"

export interface RunAssistantContext {
  runId: string
  publicationId?: string | null
  benchmarkId?: string | null
  benchmarkName?: string | null
  benchmarkVersion?: number | null
  runLabel?: string | null
  askingGroupName?: string | null
  personaName?: string | null
  isPartial?: boolean
  fixCoverageUnknown?: boolean
  focusQuestionId?: string | null
  focusQuestionLabel?: string | null
  focusRepeat?: number | null
  focusTurn?: number | null
  focusRecommendationId?: string | null
  focusRecommendationLabel?: string | null
  retestRunId?: string | null
  asker?: string
  hasFixes?: boolean | null
  hasReviewItems?: boolean | null
}

export function focusLabelOf(ctx: RunAssistantContext): string {
  if (ctx.focusQuestionId) {
    const labels = [ctx.focusQuestionLabel?.trim() || "Selected question"]
    if (ctx.focusRepeat != null && ctx.focusRepeat > 0) labels.push(`Attempt ${ctx.focusRepeat}`)
    if (ctx.focusTurn != null && ctx.focusTurn > 0) labels.push(`Turn ${ctx.focusTurn}`)
    return labels.join(" · ")
  }
  if (ctx.focusRecommendationId) {
    const fix = ctx.focusRecommendationLabel?.trim() || "Selected fix"
    return ctx.retestRunId ? `${fix} · Selected retest` : fix
  }
  return "Whole run"
}

export function startersForContext(ctx: RunAssistantContext): readonly string[] {
  if (ctx.focusQuestionId && !ctx.focusRecommendationId) {
    return [
      "Why did this answer receive this check result?",
      "Which sources should I check?",
      "What should I confirm before editing ground truth here?",
    ]
  }
  if (ctx.focusRecommendationId) {
    return [
      "What evidence supports this suggested fix?",
      "What evidence would confirm this change on retest?",
    ]
  }
  if (ctx.hasFixes === false && ctx.hasReviewItems) {
    return [
      "Why are there no suggested fixes for this run?",
      "Which answers need ground truth added first?",
      "Which questions need review before any Genie change?",
    ]
  }
  return [
    "Summarize what needs attention in this saved run.",
    "Which answers need ground truth or review?",
    "What should I check first?",
  ]
}

interface PanelState {
  scope: string
  open: boolean
  input: string
  draftFocus?: string
  history: ReviewTurn[]
  pending?: ReviewTurn
  refused?: ReviewTurn
  sentId?: string
  status: AssistantStatus
  activityLabel?: string
  notice?: string
  error?: string
  canStop?: boolean
}

/** In-memory return ticket for an evidence link. Never include a saved answer or a pending request. */
export type AssistantReturn = Pick<PanelState, "scope" | "input" | "draftFocus" | "history"> & { position?: ReadingPosition }

interface Operation {
  abort?: () => void
  stop?: () => void
}

const UNKNOWN = "Couldn't confirm whether the Advisor finished. The request may still be running."
const STOP_UNKNOWN = "Couldn't confirm it stopped."
const UNAVAILABLE = "The review assistant is unavailable. You can still inspect saved results directly."
const HISTORY_LIMIT = 12 // review_session.MAX_HISTORY_TURNS; don't send a thirteenth question on this session.
const PROGRESS = ["Checking saved results...", "Reviewing evidence...", "Verifying explanation..."]

function withhold(history: ReviewTurn[]) {
  return history.map(turn => ({ ...turn, draft: "", reply: undefined }))
}

function returnDraft(state: PanelState, turn?: ReviewTurn) {
  return state.input || !turn ? {} : { input: turn.draft, draftFocus: turn.focus }
}

function closed(state: PanelState): PanelState {
  const { pending, history } = state
  return {
    ...state,
    open: false,
    ...returnDraft(state, pending),
    history: withhold(history),
    sentId: undefined,
    refused: undefined,
    activityLabel: undefined,
    canStop: !!pending?.sessionId && state.status === "sending",
    status: pending ? "unknown" : history.length && state.status !== "retry" ? "restore" : state.status,
    notice: pending ? state.status === "stopping" ? STOP_UNKNOWN : UNKNOWN : undefined,
    error: state.status === "retry" || state.status === "unavailable" ? state.error : undefined,
  }
}

export function useRunAssistant(ctx: RunAssistantContext, open: boolean, initialReturn?: AssistantReturn) {
  const scope = JSON.stringify([ctx.benchmarkId, ctx.benchmarkVersion, ctx.runId, ctx.publicationId,
    ctx.askingGroupName, ctx.asker ?? "base"])
  const focus = JSON.stringify([ctx.focusQuestionId, ctx.focusRepeat, ctx.focusTurn, ctx.focusRecommendationId, ctx.retestRunId])
  const initial: PanelState = { scope, open, input: "", history: [], status: "idle" }
  const [state, set] = useState<PanelState>(() => initialReturn?.scope === scope && initialReturn.history.length
    ? { ...initial, history: withhold(initialReturn.history), input: initialReturn.input,
        draftFocus: initialReturn.draftFocus, status: "restore" }
    : initial)
  const active = useRef<Operation | null>(null)
  const focusRevision = useRef(0)
  if (state.scope !== scope) set(initial)
  else if (state.open !== open) set(open ? { ...state, open } : closed(state))

  // Invalidate before aborting, including synchronous abort callbacks and late GET/cancel resolutions.
  useLayoutEffect(() => () => {
    const operation = active.current
    active.current = null
    operation?.abort?.()
  }, [scope, open])

  // A previous question can finish under its original label, but its link must not redirect a later view.
  useLayoutEffect(() => {
    focusRevision.current += 1
  }, [ctx.focusQuestionId, ctx.focusRecommendationId, ctx.focusRepeat, ctx.focusTurn, ctx.retestRunId])

  const valid = canAsk(ctx)
  const ready = open && valid && state.status === "idle"
  const atLimit = state.history.length >= HISTORY_LIMIT
  const canRestore = state.status === "retry" || (state.status === "unknown" && !!state.pending?.sessionId)
  const changedFocus = !!state.input && state.draftFocus !== focus
  const canRetry = ready && !atLimit && state.refused?.focus === focus
  const setInput = (input: string) => set(s => ({ ...s, input, draftFocus: s.input && input ? s.draftFocus : focus }))
  const acceptFocus = () => set(s => ({ ...s, draftFocus: focus }))
  const reset = () => {
    if (ready && !active.current && !state.pending) set({ ...initial, input: state.input, draftFocus: state.draftFocus })
  }

  function settle(operation: Operation, update: (s: PanelState) => PanelState) {
    if (active.current !== operation) return
    active.current = null
    set(update)
  }

  async function cancel(operation: Operation, turn: ReviewTurn) {
    const { sessionId, request: { turn_id } } = turn
    if (!sessionId) return
    let notice = STOP_UNKNOWN
    let stopped = false
    try {
      const result = await cancelGenieOneEvalReviewTurn(sessionId, turn_id)
      if (result.session_id === sessionId && result.turn_id === turn_id && result.confirmed === true) {
        stopped = result.status === "cancelled"
        if (stopped) notice = "Stopped."
        else if (result.status === "already_finished") notice = "The turn already finished. Check for a saved reply."
      }
    } catch {
      // A refused or lost cancellation is not confirmation.
    }
    settle(operation, s => ({
      ...s, status: stopped ? "idle" : "unknown", ...returnDraft(s, turn),
      pending: stopped ? undefined : turn, notice, activityLabel: undefined, canStop: false,
      history: stopped ? [] : withhold(s.history),
    }))
  }

  function send(again = false) {
    if (again ? !canRetry : changedFocus) return
    const draft = again ? state.refused!.draft : state.input
    const text = draft.trim()
    if (!ready || atLimit || active.current || !text || draft.length > 4000) return
    const sessionId = state.history.at(-1)?.sessionId ?? null
    const request = reviewRequest(ctx, text, sessionId)
    let turn: ReviewTurn = { request, sessionId, draft, focus, label: focusLabelOf(ctx) }
    let acknowledged = false
    let reply: ReviewChatMessage | undefined
    let failure: string | undefined
    let stopping = false
    let timer: ReturnType<typeof setTimeout> | undefined
    const operation: Operation = {}
    active.current = operation
    set(s => ({
      ...s, input: again && s.input !== draft ? s.input : "", pending: turn, status: "sending",
      refused: undefined, notice: undefined, error: undefined, sentId: request.turn_id, activityLabel: PROGRESS[0],
    }))

    function failed(status: "idle" | "unknown" | "unavailable", error?: string, notice?: string) {
      settle(operation, s => ({
        ...s, status, error, notice, activityLabel: undefined, ...returnDraft(s, turn),
        pending: status === "unknown" ? turn : undefined,
        history: status === "unknown" ? withhold(s.history) : [],
        canStop: status === "unknown" && !!turn.sessionId && !stopping,
      }))
    }
    function interrupted() {
      clearTimeout(timer)
      failed("unknown", undefined, stopping ? STOP_UNKNOWN : UNKNOWN)
    }
    function stopNow() {
      // The disconnect itself does not cancel inference. Keep reading until the session event arrives.
      const cancellation = {}
      active.current = cancellation
      operation.abort?.()
      void cancel(cancellation, turn)
    }
    operation.stop = () => {
      if (stopping) return
      stopping = true
      set(s => ({ ...s, status: "stopping", activityLabel: "Stopping…" }))
      if (acknowledged) stopNow()
      else timer = setTimeout(() => {
        interrupted()
        operation.abort?.()
      }, 15_000)
    }
    const abort = streamGenieOneEvalReviewTurn(request, {
      onSession(sid) {
        if (active.current !== operation) return
        if (acknowledged || !/^[0-9a-f]{32}$/.test(sid) || (sessionId && sessionId !== sid)) return interrupted()
        acknowledged = true
        turn = { ...turn, sessionId: sid }
        set(s => ({ ...s, pending: turn }))
        if (stopping) stopNow()
      },
      onActivity(activityLabel) {
        if (active.current !== operation || stopping || !acknowledged) return
        set(s => PROGRESS.indexOf(activityLabel) > PROGRESS.indexOf(s.activityLabel ?? "") ? { ...s, activityLabel } : s)
      },
      onMessage(message) {
        if (active.current !== operation || stopping) return
        if (reply || failure || !acknowledged || !isReviewReply(message, request)) return interrupted()
        reply = message
      },
      onError(error) {
        if (active.current !== operation || stopping) return
        if (failure || reply) return interrupted()
        failure = error.code
      },
      onDone(done) {
        if (active.current !== operation) return
        if (stopping || done.turn_id !== request.turn_id || !acknowledged) return interrupted()
        if (done.status === "cancelled" && !reply && !failure) return failed("idle", undefined, "Stopped.")
        if (done.status === "failed" && failure) {
          if (failure === "review_evidence_changed") return failed("unavailable", UNAVAILABLE)
          return failed("idle", "The Advisor couldn't answer. Saved results are unchanged.")
        }
        if (done.status !== "completed" || !reply || failure) return interrupted()
        const completed = { ...turn, reply }
        settle(operation, s => ({
          ...s, status: "idle", activityLabel: undefined, pending: undefined,
          history: [...s.history, completed],
        }))
      },
      onDrop(refused) {
        if (active.current !== operation) return
        if (stopping || acknowledged || !refused) return interrupted()
        if (refused.status === 429) {
          return settle(operation, s => ({
            ...s, status: "idle", pending: undefined, refused: turn, ...returnDraft(s, turn), activityLabel: undefined,
            error: "Too many requests. Wait before sending a new question.",
          }))
        }
        if (refused.status === 409) {
          return failed("unavailable", "Another request may be running, or the saved selection changed. Return to results.")
        }
        if ([401, 403, 404, 422, 503].includes(refused.status)) return failed("unavailable", UNAVAILABLE)
        interrupted()
      },
    })
    operation.abort = () => {
      clearTimeout(timer)
      abort()
    }
  }

  function stop() {
    if (active.current) return active.current.stop?.()
    if (!state.canStop || state.status !== "unknown" || !state.pending?.sessionId) return
    const operation = {}
    active.current = operation
    set(s => ({ ...s, status: "stopping", activityLabel: "Stopping…", notice: undefined, error: undefined }))
    void cancel(operation, state.pending)
  }

  async function restore(link?: ReviewLink) {
    if (active.current || !open || !valid || !(link ? ready : canRestore || state.status === "restore")) return
    const operation = {}
    const revision = focusRevision.current
    active.current = operation
    set(s => ({ ...s, status: "checking", canStop: false, refused: undefined, sentId: undefined,
      history: withhold(s.history), error: undefined, notice: undefined, activityLabel: "Checking access…" }))
    try {
      const restored = await readThread(state.history, state.pending, link)
      if (active.current !== operation) return
      if (!restored) {
        settle(operation, s => ({
          ...s, status: "unknown", canStop: true, notice: "This question is still in progress.", activityLabel: undefined,
        }))
        return
      }
      settle(operation, s => ({
        ...s, history: restored.history,
        notice: restored.canNavigate ? undefined : "That evidence link is no longer available. The saved review has been refreshed.",
        pending: undefined, status: "idle", activityLabel: undefined,
      }))
      if (restored.canNavigate && focusRevision.current === revision) link?.open()
    } catch (error) {
      const transient = error instanceof ReadInterrupted
      settle(operation, s => ({
        ...s, history: transient ? withhold(s.history) : [], activityLabel: undefined,
        pending: transient ? s.pending : undefined,
        status: transient ? s.pending ? "unknown" : "retry" : "unavailable",
        error: transient ? "Couldn't reach the saved review. Check your connection and try again."
          : "Couldn't verify the saved review. Return to results to check the evidence.",
        notice: s.pending ? UNKNOWN : undefined,
      }))
    }
  }

  const reopen = useEffectEvent(() => { void restore() })
  useLayoutEffect(() => {
    if (!open || !valid || state.status !== "restore") return
    // Let a StrictMode probe unmount before spending the one read for this opening.
    let current = true
    queueMicrotask(() => { if (current) reopen() })
    return () => { current = false }
  }, [scope, open, valid, state.status])

  const returnTicket = (): AssistantReturn => ({ scope, history: withhold(state.history), input: state.input, draftFocus: state.draftFocus })
  return { ...state, valid, ready, atLimit, limit: HISTORY_LIMIT, canRestore, canRetry, focus, changedFocus, acceptFocus,
    starters: startersForContext(ctx), setInput, send, stop, restore, reset, returnTicket }
}
