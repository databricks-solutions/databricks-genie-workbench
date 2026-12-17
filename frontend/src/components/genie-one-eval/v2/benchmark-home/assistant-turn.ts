import { getGenieOneEvalReviewSession, isReviewReply, sameReviewDestination } from "@/lib/api"
import type { ReviewChatDestination, ReviewChatMessage, ReviewChatSession, ReviewChatTurnRequest } from "@/types"
import type { RunAssistantContext } from "./useRunAssistant"

const UUID = /^[\da-f]{8}-(?:[\da-f]{4}-){3}[\da-f]{12}$/i

export function canAsk(ctx: RunAssistantContext) {
  const { focusQuestionId: question, focusRecommendationId: fix, retestRunId: retest } = ctx
  const positive = (n?: number | null) => n == null || (Number.isSafeInteger(n) && n > 0)
  const id = (s?: string | null) => typeof s === "string" && !!s.trim() && s.length <= 128
  const asker = ctx.asker ?? "base"
  return UUID.test(ctx.runId) && id(ctx.publicationId)
    && (ctx.benchmarkId == null || id(ctx.benchmarkId)) && positive(ctx.benchmarkVersion)
    && (asker === "base" || (question != null && fix == null && id(asker) && /^persona:\S+$/.test(asker)))
    && (question == null || /^[a-zA-Z0-9][\w.-]{0,127}$/.test(question))
    && (fix == null || (question == null && /^[\da-f]{64}$/.test(fix)))
    && (retest == null || (fix != null && UUID.test(retest) && retest !== ctx.runId))
    && ((question != null && fix == null) || (ctx.focusRepeat == null && ctx.focusTurn == null))
    && positive(ctx.focusRepeat) && positive(ctx.focusTurn)
}

export function reviewRequest(ctx: RunAssistantContext, message: string, sessionId: string | null): ReviewChatTurnRequest {
  return {
    run_id: ctx.runId,
    publication_id: ctx.publicationId ?? null,
    benchmark_id: ctx.benchmarkId ?? null,
    benchmark_version: ctx.benchmarkVersion ?? null,
    asker: ctx.asker ?? "base",
    focus_question_id: ctx.focusQuestionId ?? null,
    focus_repeat_num: ctx.focusRepeat ?? null,
    focus_turn_num: ctx.focusTurn ?? null,
    focus_recommendation_id: ctx.focusRecommendationId ?? null,
    focus_retest_run_id: ctx.retestRunId ?? null,
    message,
    turn_id: crypto.randomUUID(),
    // Only Workbench retains the thread. The router never reuses a native conversation.
    session_id: sessionId,
  }
}

export interface ReviewTurn {
  request: ReviewChatTurnRequest
  sessionId: string | null
  label: string
  focus: string
  draft: string
  reply?: ReviewChatMessage
}

export function destinationKey(dest: ReviewChatDestination) {
  return JSON.stringify([dest.kind, dest.question_id, dest.recommendation_id, dest.repeat_num, dest.turn_num])
}

export interface ReviewLink {
  turn: ReviewTurn
  target: ReviewChatDestination
  open: () => void
}

// The chip and its corresponding typed button share the same proof. A new,
// independently valid reply can still be read if that specific proof disappeared.
function confirmsLink(link: ReviewLink, fresh: ReviewChatMessage) {
  const original = link.turn.reply!
  const binding = original.blocks?.next.binding
  if (!binding || !sameReviewDestination(binding.destination, link.target)) {
    return fresh.ui_elements.some(dest =>
      dest.label === link.target.label && destinationKey(dest) === destinationKey(link.target))
  }
  const confirmed = fresh.blocks?.next.binding
  const label = original.evidence_citations.find(item => item.handle === binding.handle)?.label
  return confirmed?.handle === binding.handle && sameReviewDestination(confirmed.destination, link.target)
    && fresh.evidence_citations.some(item => item.handle === binding.handle && item.label === label)
}

export class ReadInterrupted extends Error {}

// Keep this catch around transport only: a malformed session can also throw a TypeError.
async function readSession(id: string): Promise<ReviewChatSession> {
  try {
    return await getGenieOneEvalReviewSession(id)
  } catch (error) {
    const status = error && typeof error === "object" && "status" in error ? error.status : undefined
    if (typeof status === "number" ? [408, 429, 500, 502, 503, 504].includes(status)
      : error instanceof TypeError || (error instanceof Error && error.name === "AbortError")) {
      throw new ReadInterrupted()
    }
    throw error
  }
}

/** GET may intentionally return no messages for withheld history. Never fill in missing output locally. */
export async function readThread(history: ReviewTurn[], pending?: ReviewTurn, link?: ReviewLink) {
  const turns = pending ? [...history, pending] : history
  const sessionId = turns[0]?.sessionId
  if (!sessionId || (link && (!history.includes(link.turn)
    || !link.turn.reply?.ui_elements.some(dest => sameReviewDestination(dest, link.target))))) throw new Error("Missing session")
  const session = await readSession(sessionId)
  if (Object.keys(session).some(k => !["session_id", "run_id", "publication_id", "asker", "active_turn_id", "messages"].includes(k))
    || session.session_id !== sessionId || !Array.isArray(session.messages)
    || turns.some(({ request, sessionId: sid }) => sid !== sessionId || session.run_id !== request.run_id
      || session.publication_id !== request.publication_id || session.asker !== request.asker)) {
    throw new Error("Selection changed")
  }
  if (pending && session.active_turn_id === pending.request.turn_id && !session.messages.length) return null
  if (session.active_turn_id !== null || session.messages.length !== 2 * turns.length) throw new Error("Incomplete thread")
  const restored = turns.map((turn, index) => {
    const { request } = turn
    const user = session.messages[2 * index]
    const reply = session.messages[2 * index + 1]
    if (Object.keys(user).some(k => !["role", "verified", "turn_id", "content", "evidence_citations", "guide_citations", "ui_elements"].includes(k))
      || user.role !== "user" || user.verified !== true || user.turn_id !== request.turn_id || user.content !== request.message
      || ![user.evidence_citations, user.guide_citations, user.ui_elements].every(a => Array.isArray(a) && !a.length)
      || !isReviewReply(reply, request)) {
      throw new Error("Review unavailable")
    }
    return { ...turn, reply }
  })
  return { history: restored, canNavigate: !link || confirmsLink(link, restored[history.indexOf(link.turn)].reply) }
}
