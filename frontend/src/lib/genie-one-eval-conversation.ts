/**
 * ADR-113 increment 4: a conversation's words on the Screens, one place for the run's Questions table, the
 * question workspace and the Benchmarks view. A conversation is one question with its turns inside it; its verdict
 * (api ConversationVerdict, diagnosis 1.14) is pass, wrong_turn naming the turns, or not_evaluable with its reason.
 */
import type { ConversationVerdict } from "@/types"

export const CONVERSATION_WORD = "Conversation"

export function turnLabel(turn: number): string {
  return `Turn ${turn}`
}

function turnsText(turns: number): string {
  return turns === 1 ? "1 turn" : `${turns} turns`
}

/** "turn 2", "turns 2 and 3", "turns 1, 2 and 4". */
function namedTurns(turns: readonly number[]): string {
  if (turns.length === 1) return `turn ${turns[0]}`
  return `turns ${turns.slice(0, -1).join(", ")} and ${turns[turns.length - 1]}`
}

const NOT_EVALUABLE_WHY: Readonly<Record<string, string>> = {
  no_graded_turn: "no turn could be checked",
  turn_errored: "a turn errored, so the conversation stopped there",
}

/** The verdict in words: right on every turn, wrong at the turns it names, or not evaluable and why. */
export function conversationVerdictText(v: ConversationVerdict): string {
  if (v.outcome === "pass") return "Right on every turn"
  if (v.outcome === "fail") return v.wrong_turns.length > 0 ? `Wrong at ${namedTurns(v.wrong_turns)}` : "Wrong"
  const why = v.reason != null && Object.hasOwn(NOT_EVALUABLE_WHY, v.reason) ? NOT_EVALUABLE_WHY[v.reason] : null
  return why ? `Not evaluable: ${why}` : "Not evaluable"
}

/** The Questions table's line under a conversation's question: what it is, then its verdict. */
export function conversationRowText(v: ConversationVerdict): string {
  return `${CONVERSATION_WORD} · ${turnsText(v.turns)} · ${conversationVerdictText(v)}`
}
