/**
 * chat-3af (ADR-113 increment 4): a conversation's rules on Chat's side. The bounds are the one mirror's
 * (lib/genie-one-eval-bounds.ts, for request aa).
 */
import type { DraftQuestion, DraftTurn } from "@/types"
import type { DraftActions } from "./useDraft"

export { CONVERSATION_TURNS_MAX, GOAL_MAX_CHARS } from "@/lib/genie-one-eval-bounds"

/** add_conversation's turns: at least two (DraftEdit.turns' min_length). */
export const CONVERSATION_TURNS_MIN = 2

/** A question that holds a conversation (its turns), as the draft keeps it; a single question has none. */
export function isConversation(q: Pick<DraftQuestion, "turns">): boolean {
  return (q.turns?.length ?? 0) > 0
}

export function needsValue(q: Pick<DraftQuestion, "needs_facts" | "expected_facts">) {
  return q.needs_facts === true && q.expected_facts.length === 0
}

/** A conversation counts once, even if several turns are waiting for corrections. */
export function excludedFromSave(q: DraftQuestion) {
  return isConversation(q) ? q.turns!.some(needsValue) : needsValue(q)
}

/** Only a new draft or a question confirmed absent from its saved version can auto-keep a verdict. */
export function liveModeFor(actions: DraftActions, questionId: string): "try" | "again" | "unknown" {
  const version = actions.draft?.base_version
  if (!actions.saved && !actions.base && !version) return "try"
  const verified = actions.saved ? actions.saved.version ?? actions.savedTarget?.version : actions.base?.version ?? version
  if (!actions.savedItems || (version && verified !== version)) return "unknown"
  return actions.savedItems.questionIds.has(questionId) ? "again" : "try"
}

/** chat-3aq: the one reader of "graded", on the draft and in the saved version's count. A question is graded when its
 * Right answer was kept (graded_by). A conversation counts once, graded when every turn is Right-graded: the saved
 * record carries one grader for the whole conversation (graded_by), so a Wrong turn doesn't count on either side. */
export function isGraded(q: Pick<DraftQuestion, "graded_by" | "turns">): boolean {
  return isConversation(q) ? q.turns!.every((t) => !!t.graded_by) : !!q.graded_by
}

/** A turn's grade as the person left it, never worked out from anything else: Right when its Right answer was kept
 * (graded_by), Wrong when it waits for facts, else none. */
export function turnGradeOf(t: Pick<DraftTurn, "graded_by" | "needs_facts">): "right" | "wrong" | "none" {
  if (t.graded_by) return "right"
  if (t.needs_facts) return "wrong"
  return "none"
}

/** chat-3ag: a live card's slot in the conversation: what it asks (Try live, or Ask again live with the saved grade
 * kept) and of which question. */
export const liveSlotKey = (questionId: string, again: boolean) => `${again ? "again" : "try"}:${questionId}`

/** A live turn's own question id: the conversation's question, the held conversation's key, and the turn's number. */
export function turnQuestionId(questionId: string, key: string, turn: number): string {
  return `${questionId}.c${key}.t${turn}`
}
