/**
 * A chat's items as the transcript shows them: Eval can group adjacent assistant replies. User messages
 * and errors stay distinct. Each run of tool steps between them reads as one round, not a line a step.
 * A step the face shows as a card (an action's button in the agent's message) is its own entry, in its place.
 */
import type { ChatItem } from "../rounds"

export type TranscriptEntry =
  | { kind: "user" | "error" | "card"; id: string; item: ChatItem }
  | { kind: "assistant"; id: string; item: ChatItem; continuations?: ChatItem[] }
  | { kind: "tools"; id: string; steps: ChatItem[]; running: boolean }

export function groupTranscript(items: readonly ChatItem[], isCard: (item: ChatItem) => boolean = () => false,
  groupReplies = false): TranscriptEntry[] {
  const out: TranscriptEntry[] = []
  for (const item of items) {
    const last = out.at(-1)
    if (item.role === "tool" && isCard(item)) {
      out.push({ kind: "card", id: item.id, item })
    } else if (item.role === "tool") {
      if (last?.kind === "tools") {
        last.steps.push(item)
        last.running ||= item.open
      } else {
        out.push({ kind: "tools", id: `round-${item.id}`, steps: [item], running: item.open })
      }
    } else if (groupReplies && item.role === "assistant" && last?.kind === "assistant") {
      // Only adjacent visible replies. Never move a message across a card, error or visible tool.
      last.continuations ??= []
      last.continuations.push(item)
    } else {
      out.push({ kind: item.role, id: item.id, item })
    }
  }
  return out
}

// Only known routine reads can recede. Actions, proposals and new tools stay in the conversation.
const ROUTINE_READS = new Set(["list_runs", "run_results", "run_fixes", "run_changes", "read_draft", "suggest_sources"])

export function evalActivity(steps: readonly ChatItem[]) {
  const groups: { folded: boolean; steps: ChatItem[] }[] = []
  let current: ChatItem | undefined
  for (const step of steps) if (step.open) current = step
  for (const step of steps) {
    const result = step.result
    const requiresAttention = result != null && typeof result === "object" && (
      "error" in result || "refused" in result || "warning" in result || "confirm" in result || "offered" in result
    )
    const folded = ROUTINE_READS.has(step.tool ?? "") && step !== current && !requiresAttention
    const last = groups.at(-1)
    if (folded && last?.folded) last.steps.push(step)
    else groups.push({ folded, steps: [step] })
  }
  return groups
}
