/**
 * The shared agent runtime's frontend half (contract f): the events a round streams and the chat state they
 * build. Every agent (Create, the Genie One Eval chat) streams the runtime's events
 * (backend/services/agent_runtime/loop.py); an agent's own events pass through untouched for its panel.
 */

import type { StreamRefused } from "@/types"

/** One SSE event of a round. */
export interface AgentEvent {
  event: string
  data: Record<string, unknown>
}

/** What a stream calls back: every event as it arrives, and a dropped connection (never a clean end). */
export interface AgentStreamHandlers {
  onEvent: (e: AgentEvent) => void
  /** Request u: with no argument the connection broke; with one, the request was refused or failed before its stream
   * began ({status, message}, the message the route's detail in words). */
  onDrop: (refused?: StreamRefused) => void
}

/** What an agent's panel did, told to the agent on a turn (the Genie One Eval chat's ChatNote). */
export type AgentNote = { readonly kind: string }

/** Opens one round's stream; returns its abort. The api.ts reader fills this for a real route. */
export type AgentStream = (
  /** `model`: a face's chosen model, on the round that starts a session (the Chat face's MS1). */
  body: { message: string; session_id: string | null; notes: AgentNote[]; model?: string | null },
  handlers: AgentStreamHandlers,
) => () => void

export interface ChatItem {
  id: string
  role: "user" | "assistant" | "tool" | "error"
  text: string
  tool?: string
  /** An error with no remaining message or updates must not offer an empty Retry. */
  retryable?: boolean
  /** A tool step's arguments, and its result once it has one (a face can show a step as a card). */
  args?: Record<string, unknown>
  result?: unknown
  /** Still streaming (assistant text) or still running (a tool step). */
  open: boolean
}

export interface RoundsState {
  items: ChatItem[]
  sessionId: string | null
  status: string | null
  busy: boolean
  next: number
}

export const EMPTY_ROUNDS: RoundsState = { items: [], sessionId: null, status: null, busy: false, next: 1 }

/** The runtime's own event names; anything else is an agent's. */
export const RUNTIME_EVENTS = new Set([
  "session", "step", "thinking", "tool_call", "tool_result", "heartbeat", "message_delta", "message", "error", "done",
])

function add(state: RoundsState, item: Omit<ChatItem, "id">): RoundsState {
  return { ...state, items: [...state.items, { id: `i${state.next}`, ...item }], next: state.next + 1 }
}

/** Close any assistant text still streaming. */
function closeText(items: ChatItem[]): ChatItem[] {
  return items.map((i) => (i.role === "assistant" && i.open ? { ...i, open: false } : i))
}

const text = (v: unknown): string | null => (typeof v === "string" ? v : null)

/** The user's own line, added when they send. */
export function addUser(state: RoundsState, message: string): RoundsState {
  return add(state, { role: "user", text: message, open: false })
}

/** A session's conversation read back (its own words and the agent's replies), as the items a resumed chat shows. */
/** A message read back from a session: an assistant reply may carry the card steps of its turn (Chat's request w). */
export interface ResumedMessage {
  role: "user" | "assistant"
  content: string
  steps?: readonly { tool: string; result: unknown }[] | null
}

export function resumedRounds(sessionId: string, history: readonly ResumedMessage[]): RoundsState {
  return history.reduce<RoundsState>((s, m) => {
    // A reply's words, then its turn's steps as finished tool steps, so a face draws their cards again.
    const said = m.content ? add(s, { role: m.role, text: m.content, open: false }) : s
    return (m.steps ?? []).reduce<RoundsState>(
      (t, step) => add(t, { role: "tool", text: step.tool, tool: step.tool, args: {}, result: step.result, open: false }), said)
  }, { ...EMPTY_ROUNDS, sessionId })
}

/** The state with the errors since the user's last message removed: a retry answers them. */
export function withoutErrorsSinceLastUser(state: RoundsState): RoundsState {
  const lastUser = state.items.map((i) => i.role).lastIndexOf("user")
  return { ...state, items: state.items.filter((i, n) => n <= lastUser || i.role !== "error") }
}

/** The route can refuse a whole turn, naming the one panel update it couldn't verify. */
export function refusedNoteIndex(message: string | null | undefined): number | null {
  const match = /^notes\[(\d+)\]/.exec(message?.trim() ?? "")
  return match ? Number(match[1]) : null
}

/** An error line of the frontend's own (a dropped stream, nothing connected). */
export function addError(state: RoundsState, message: string, retryable?: boolean): RoundsState {
  return add({ ...state, items: closeText(state.items) }, { role: "error", text: message, open: false, retryable })
}

export function applyEvent(state: RoundsState, e: AgentEvent): RoundsState {
  const d = e.data
  switch (e.event) {
    case "session":
      return { ...state, sessionId: text(d.session_id) ?? state.sessionId }
    case "thinking":
      return { ...state, status: text(d.message) ?? state.status }
    case "step":
      return { ...state, status: text(d.label) ?? state.status }
    case "message_delta": {
      const t = text(d.content)
      if (t == null) return state
      const last = state.items.at(-1)
      if (last?.role === "assistant" && last.open) {
        return { ...state, items: [...state.items.slice(0, -1), { ...last, text: last.text + t }] }
      }
      return add(state, { role: "assistant", text: t, open: true })
    }
    case "message": {
      const t = text(d.content)
      if (t == null) return state
      const last = state.items.at(-1)
      if (last?.role === "assistant" && last.open) {
        return { ...state, items: [...state.items.slice(0, -1), { ...last, text: t, open: false }] }
      }
      return add(state, { role: "assistant", text: t, open: false })
    }
    case "tool_call": {
      const tool = text(d.tool) ?? ""
      const args = d.args != null && typeof d.args === "object" && !Array.isArray(d.args) ? (d.args as Record<string, unknown>) : {}
      return add({ ...state, items: closeText(state.items) }, { role: "tool", text: tool, tool, args, open: true })
    }
    case "tool_result": {
      const tool = text(d.tool)
      const at = state.items.findIndex((i) => i.role === "tool" && i.open && i.tool === tool)
      if (at < 0) return state
      const items = [...state.items]
      items[at] = { ...items[at], result: d.result, open: false }
      return { ...state, items }
    }
    case "error":
      return addError(state, text(d.message) ?? "Something went wrong.")
    case "done":
      return d.needs_continuation === true ? state : { ...state, status: null, items: closeText(state.items) }
    default:
      return state
  }
}
