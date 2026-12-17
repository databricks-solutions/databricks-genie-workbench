/**
 * Drives an agent's rounds (contract f): sends a message, opens the next round with an empty message while the
 * runtime says `needs_continuation`, and reconnects a dropped round under the shared reconnect policy
 * (lib/reconnect-policy.ts, the cap Create uses).
 */
import { useCallback, useEffect, useRef, useState } from "react"
import { MAX_AUTO_RECONNECTS, decideReconnect, shouldResetReconnectBudget } from "@/lib/reconnect-policy"
import { EMPTY_ROUNDS, RUNTIME_EVENTS, addError, addUser, applyEvent, refusedNoteIndex, resumedRounds, withoutErrorsSinceLastUser,
  type AgentEvent, type AgentNote, type AgentStream, type ResumedMessage, type RoundsState } from "./rounds"

export const DROPPED_TEXT = "The connection dropped and couldn't be resumed. Send your message again."
const NOTES_PER_TURN = 20 // ChatTurnRequest.notes

export interface AgentRounds {
  state: RoundsState
  send: (message: string) => void
  /** Tell the agent what the panel did: `now` sends a turn of its own when idle; otherwise it rides the next send. */
  tell: (note: AgentNote, options?: { now?: boolean }) => void
  stop: () => void
  /** Pick up an earlier session (its conversation, read back): ignored once this chat has a session or a turn going. */
  resume: (sessionId: string, history: readonly ResumedMessage[]) => void
  /** Send the last turn again, excluding any refused note. No-op if busy or nothing remains to send. */
  retry: () => void
}

export function useAgentRounds({ stream, onAgentEvent, onEvent }: {
  stream: AgentStream
  /** An agent's own events (anything the runtime doesn't define), for its panel. */
  onAgentEvent?: (e: AgentEvent) => void
  /** Every event as it arrives, the runtime's included (a panel following the agent's tool calls). */
  onEvent?: (e: AgentEvent) => void
}): AgentRounds {
  const [state, setState] = useState<RoundsState>(EMPTY_ROUNDS)
  const sessionRef = useRef<string | null>(null)
  const reconnectsRef = useRef(0)
  const abortRef = useRef<(() => void) | null>(null)
  const busyRef = useRef(false)
  const notesRef = useRef<AgentNote[]>([])
  /** A note told at once arrived mid-turn: it opens a turn of its own when this one ends (C3W2). */
  const nowWaitingRef = useRef(false)
  /** What Retry sends again, excluding notes already returned to the queue. */
  const lastTurnRef = useRef<{ message: string; notes: AgentNote[] } | null>(null)
  // The next round opens from inside a round's callbacks, so open reaches itself through this ref.
  const openRef = useRef<(message: string, notes?: AgentNote[]) => void>(() => {})
  const onAgentEventRef = useRef(onAgentEvent)
  const onEventRef = useRef(onEvent)
  useEffect(() => {
    onAgentEventRef.current = onAgentEvent
    onEventRef.current = onEvent
  }, [onAgentEvent, onEvent])

  const finish = useCallback(() => {
    busyRef.current = false
    abortRef.current = null
    setState((s) => ({ ...s, busy: false }))
  }, [])

  /** Preserve order on Retry. Flush any overflow only after the current round and its continuations finish. */
  const takeNotes = useCallback((prior: AgentNote[] = []) => {
    const queued = [...prior, ...notesRef.current]
    notesRef.current = queued.slice(NOTES_PER_TURN)
    nowWaitingRef.current = notesRef.current.length > 0
    return queued.slice(0, NOTES_PER_TURN)
  }, [])

  const open = useCallback((message: string, notes: AgentNote[] = []) => {
    const isContinuation = message === "" && notes.length === 0
    abortRef.current = stream({ message, session_id: sessionRef.current, notes }, {
      onEvent: (e) => {
        if (e.event === "session" && typeof e.data.session_id === "string") {
          sessionRef.current = e.data.session_id
          if (shouldResetReconnectBudget(isContinuation)) reconnectsRef.current = 0
        }
        setState((s) => applyEvent(s, e))
        onEventRef.current?.(e)
        if (!RUNTIME_EVENTS.has(e.event)) onAgentEventRef.current?.(e)
        if (e.event === "done") {
          if (e.data.needs_continuation === true) openRef.current("")
          else if (nowWaitingRef.current && notesRef.current.length > 0) {
            // C3W2: a button pressed while the agent was writing starts its own turn as soon as this one ends.
            const notes = takeNotes()
            lastTurnRef.current = { message: "", notes }
            openRef.current("", notes)
          } else finish()
        }
      },
      onDrop: (refused) => {
        // No session means no continuation can recover the first turn's context. Keep its notes for the next send.
        if (refused || !sessionRef.current) {
          // Keep the other notes in one place, ahead of later updates, for either Retry or the next message.
          const turn = lastTurnRef.current
          const refusedAt = refusedNoteIndex(refused?.message)
          const remaining = (turn?.notes ?? []).filter((_, i) => i !== refusedAt)
          notesRef.current = [...remaining, ...notesRef.current]
          // An empty message with no notes is a continuation, never a retry of a refused update.
          const retryable = !!turn && (!!turn.message || remaining.length > 0)
          lastTurnRef.current = retryable ? { message: turn.message, notes: [] } : null
          setState((s) => addError({ ...s, status: null }, refused?.message || DROPPED_TEXT, retryable))
          finish()
          return
        }
        const decision = decideReconnect({
          connectionLost: true,
          hasSession: sessionRef.current != null,
          spaceAlreadyCreated: false,
          currentCount: reconnectsRef.current,
        })
        if (decision.action === "reconnect") {
          reconnectsRef.current = decision.attempt
          setState((s) => ({ ...s, status: `Reconnecting (attempt ${decision.attempt}/${MAX_AUTO_RECONNECTS})…` }))
          openRef.current("")
          return
        }
        setState((s) => addError({ ...s, status: null }, DROPPED_TEXT))
        finish()
      },
    })
  }, [stream, finish, takeNotes])
  useEffect(() => {
    openRef.current = open
  }, [open])

  const send = useCallback((message: string) => {
    const text = message.trim()
    if (!text || busyRef.current) return
    busyRef.current = true
    const notes = takeNotes()
    lastTurnRef.current = { message: text, notes }
    setState((s) => ({ ...addUser(s, text), busy: true }))
    open(text, notes)
  }, [open, takeNotes])

  const retry = useCallback(() => {
    const turn = lastTurnRef.current
    if (!turn || busyRef.current) return
    busyRef.current = true
    // A stream failure retains its turn's notes; a pre-stream refusal moved them to the queue.
    const notes = takeNotes(turn.notes)
    lastTurnRef.current = { message: turn.message, notes }
    setState((s) => ({ ...withoutErrorsSinceLastUser(s), busy: true }))
    open(turn.message, notes)
  }, [open, takeNotes])

  const tell = useCallback((note: AgentNote, options?: { now?: boolean }) => {
    notesRef.current = [...notesRef.current, note]
    if (options?.now && busyRef.current) nowWaitingRef.current = true
    if (!options?.now || busyRef.current) return
    busyRef.current = true
    setState((s) => ({ ...s, busy: true }))
    const notes = takeNotes()
    lastTurnRef.current = { message: "", notes }
    open("", notes)
  }, [open, takeNotes])

  const stop = useCallback(() => {
    abortRef.current?.()
    if (!sessionRef.current && lastTurnRef.current?.notes.length) {
      notesRef.current = [...lastTurnRef.current.notes, ...notesRef.current]
      lastTurnRef.current = null
    }
    nowWaitingRef.current = false  // a stopped turn opens nothing by itself; its notes ride with the next message
    finish()
  }, [finish])

  const resume = useCallback((sessionId: string, history: readonly ResumedMessage[]) => {
    if (sessionRef.current != null || busyRef.current) return
    sessionRef.current = sessionId
    setState(resumedRounds(sessionId, history))
  }, [])

  useEffect(() => () => abortRef.current?.(), [])

  return { state, send, tell, stop, resume, retry }
}
