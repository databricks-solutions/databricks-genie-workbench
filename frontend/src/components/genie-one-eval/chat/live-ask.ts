/**
 * The live ask's stream (api 1.90: POST /api/genie-one-eval/ask/live, and
 * POST /ask/{observation_ref}/verdict), through api.ts's streamGenieOneEvalLiveAsk and recordGenieOneEvalVerdict.
 *
 * The answer is built by replacing, never appending: `commentary` replaces its item's text, and `final_answer`
 * replaces the whole answer so far. A citation counts once per kind and ref, and is a source only when
 * `names_a_source` is true. A refused request (no sign-in, the flag off) arrives as onDrop.
 */
import { getGenieOneEvalVerdict, getLiveAnswer, recordGenieOneEvalVerdict, streamGenieOneEvalLiveAsk } from "@/lib/api"
import { LIVE_INVALID_TEXT, LIVE_NOT_FOUND_TEXT, LIVE_NO_WAREHOUSE_TEXT, LIVE_REFUSED_TEXT, LIVE_SIGN_IN_TEXT, LIVE_TOO_LONG_TEXT } from "./chat-copy"
import type {
  CurrentVerdict, DraftSource, LiveAnswerTool, LiveAskCitation, LiveAskCommentary, LiveAskDone, LiveAskError, LiveAskFinalAnswer, LiveAskHandlers,
  LiveAnswerView, LiveAskRequest, LiveAskStarted, StreamRefused, VerdictRequest, VerdictResponse,
} from "@/types"

export type { LiveAskCitation, LiveAskHandlers, LiveAskRequest, LiveAskStarted, VerdictRequest, VerdictResponse }

/** One event of the stream, as the card folds it (the handlers' calls, one each). */
export type LiveAskEvent =
  | { event: "started"; data: LiveAskStarted }
  | { event: "commentary"; data: LiveAskCommentary }
  | { event: "final_answer"; data: LiveAskFinalAnswer }
  | { event: "citation"; data: LiveAskCitation }
  | { event: "done"; data: LiveAskDone }
  | { event: "error"; data: LiveAskError }

/** the one question bound, the live ask's and the draft's. The chat's
 * composer takes no more, so a question typed there can always be asked live and saved. */
export const QUESTION_MAX_CHARS = 2000

/** The live ask's two calls: api.ts's (apiLiveAsk), or a fake in tests. */
export interface LiveAskClient {
  stream: (body: LiveAskRequest, handlers: LiveAskHandlers) => () => void
  verdict: (observationRef: string, body: VerdictRequest) => Promise<VerdictResponse>
  /** api 1.92: the caller's own current verdict on an answer (a live ask's or a run's). */
  current: (observationRef: string) => Promise<CurrentVerdict>
  /** chat-3ag (api 1.122): an answer read back for its asker (GET /ask/{ref}), to draw a held thread again. */
  answer?: (observationRef: string) => Promise<LiveAnswerView>
}

export const apiLiveAsk: LiveAskClient = {
  stream: (body, handlers) => streamGenieOneEvalLiveAsk(body, handlers),
  verdict: (ref, body) => recordGenieOneEvalVerdict(ref, body),
  current: (ref) => getGenieOneEvalVerdict(ref),
  answer: (ref) => getLiveAnswer(ref),
}

/** chat-3ag: an answer read back (GET /ask/{ref}) as the card's finished state, its conversation named. A
 * failed ask reads back as the error it was, in the card's own words. */
export function answerOfView(view: LiveAnswerView): LiveAnswer {
  const started: LiveAskStarted = { run_id: view.run_id, observation_ref: view.ref, question_id: view.question_id,
    contamination: { possibly: false, marked_run_id: null } }
  if (view.status === "failed" || view.status === "error") {
    return { ...IDLE_ANSWER, phase: "error", started, error: view.error, conversationId: view.conversation_id }
  }
  return { ...IDLE_ANSWER, phase: "done", started, answer: view.answer, status: view.status,
    citations: view.citations.map((c) => ({ ...c, kind: c.kind as LiveAskCitation["kind"] })), conversationId: view.conversation_id,
    toolCalls: view.tool_calls }
}

/** C3W6: a run's answer, as the verdict route names it: {run_id}:{question_id}:{repeat}. */
export function runAnswerRef(runId: string, questionId: string, repeat: number): string {
  return `${runId}:${questionId}:${repeat}`
}

/** The typed handlers, each passing its event on as one LiveAskEvent. */
export function liveAskHandlers(onEvent: (e: LiveAskEvent) => void, onDrop: (refused?: StreamRefused) => void,
  onKeepalive?: () => void): LiveAskHandlers {
  return {
    // chat-3x: the server's keepalive, every 15 s, is the stream's sign of life, never an event of the answer.
    onKeepalive,
    onStarted: (data) => onEvent({ event: "started", data }),
    onCommentary: (data) => onEvent({ event: "commentary", data }),
    onFinalAnswer: (data) => onEvent({ event: "final_answer", data }),
    onCitation: (data) => onEvent({ event: "citation", data }),
    onDone: (data) => onEvent({ event: "done", data }),
    onError: (data) => onEvent({ event: "error", data }),
    onDrop,
  }
}

/** A script event to the matching typed handler (the fake's player). */
export function playLiveAsk(handlers: LiveAskHandlers, e: LiveAskEvent): void {
  switch (e.event) {
    case "started": return handlers.onStarted(e.data)
    case "commentary": return handlers.onCommentary(e.data)
    case "final_answer": return handlers.onFinalAnswer(e.data)
    case "citation": return handlers.onCitation(e.data)
    case "done": return handlers.onDone(e.data)
    case "error": return handlers.onError(e.data)
  }
}

export interface LiveAnswer {
  phase: "idle" | "asking" | "done" | "error" | "dropped"
  started: LiveAskStarted | null
  /** Genie One's commentary, by index, each item's latest text. */
  commentary: string[]
  /** The final answer, replaced whole on each final_answer; null before the first. */
  answer: string | null
  citations: LiveAskCitation[]
  /** completed or incomplete, once done. */
  status: LiveAskDone["status"] | null
  /** The error's message (never its code). */
  error: string | null
  /** Request u: the status of a request refused before its stream began. */
  refusedStatus?: number
  /** chat-3af: the Genie One conversation the answer belongs to, from its done; a follow-up
   * continues it. Absent until the core sends it. */
  conversationId?: string | null
  /** The tools and MCP servers the answer used, when it was read back (GET /ask/{ref}): null when the trace hasn't
   * confirmed them yet, absent when not read. A streamed answer reads them once it's done (LiveAnswerCard's ToolsUsed). */
  toolCalls?: LiveAnswerTool[] | null
}

export const IDLE_ANSWER: LiveAnswer = { phase: "idle", started: null, commentary: [], answer: null, citations: [], status: null, error: null }

export const ASKING_ANSWER: LiveAnswer = { ...IDLE_ANSWER, phase: "asking" }

const ENDED = new Set<LiveAnswer["phase"]>(["done", "error", "dropped"])

export function applyLiveAsk(state: LiveAnswer, e: LiveAskEvent): LiveAnswer {
  if (ENDED.has(state.phase)) return state  // exactly one of done or error ends the stream; nothing after counts
  switch (e.event) {
    case "started":
      return { ...state, started: e.data }
    case "commentary": {
      const i = e.data.index
      if (!Number.isInteger(i) || i < 0) return state
      const commentary = [...state.commentary]
      while (commentary.length < i) commentary.push("")
      commentary[i] = e.data.text
      return { ...state, commentary }
    }
    case "final_answer":
      return { ...state, answer: e.data.text }
    case "citation":
      if (state.citations.some((c) => c.kind === e.data.kind && c.ref === e.data.ref)) return state
      return { ...state, citations: [...state.citations, e.data] }
    case "done": {
      const conversation = (e.data as { conversation_id?: unknown }).conversation_id
      return { ...state, phase: "done", status: e.data.status,
        conversationId: typeof conversation === "string" && conversation ? conversation : null }
    }
    case "error":
      return { ...state, phase: "error", error: e.data.message }
    default:
      return state
  }
}

/**
 * The connection ended with neither done nor error. CW8a: the route sends `started` before it asks, so an end with no
 * started is a request that failed or was refused (a 401, 404, 422, 500 or 503 arrives as onDrop): an error, in words.
 * Only a stream that began and then broke is `dropped`.
 */
export function droppedLiveAsk(state: LiveAnswer, refused?: StreamRefused, question?: string): LiveAnswer {
  if (ENDED.has(state.phase)) return state
  // Request u: a refusal carries its status and the route's detail in words; without words, the status's own.
  // chat-3ab: a 422 is the request's validation, in the framework's words: it is said in ours, a question over the
  // bound as that.
  if (refused?.status === 422) {
    const error = question != null && question.length > QUESTION_MAX_CHARS ? LIVE_TOO_LONG_TEXT : LIVE_INVALID_TEXT
    return { ...state, phase: "error", error, refusedStatus: 422 }
  }
  if (refused) return { ...state, phase: "error", error: refused.message || refusedText(refused.status), refusedStatus: refused.status }
  if (state.started == null) return { ...state, phase: "error", error: LIVE_REFUSED_TEXT }
  return { ...state, phase: "dropped" }
}

/** A refusal's words when the route gave none: 401 sign in again, 404 not yours, 422 invalid, 503 no warehouse. */
function refusedText(status: number): string {
  if (status === 401) return LIVE_SIGN_IN_TEXT
  if (status === 404) return LIVE_NOT_FOUND_TEXT
  if (status === 422) return LIVE_INVALID_TEXT
  if (status === 503) return LIVE_NO_WAREHOUSE_TEXT
  return LIVE_REFUSED_TEXT
}

/** The citations that name a source: the ones shown as the answer's sources. */
export function citedSources(state: LiveAnswer): LiveAskCitation[] {
  return state.citations.filter((c) => c.names_a_source)
}

// W4-3 (a4): a snippet is never offered: its ref is the answer's own anchor, different on every answer,
// and Genie One gives it no lasting ID, so a later run could never match it.
const DRAFT_SOURCE_KINDS = new Set<string>(["page", "table_or_metric_view", "agent"])

/** A cited source a question can expect (question_set's kinds, with a lasting identity); a dashboard, a web page or a
 * snippet can't be one yet. */
export function asDraftSource(c: { kind: string; ref: string }): DraftSource | null {
  return DRAFT_SOURCE_KINDS.has(c.kind) ? { kind: c.kind as DraftSource["kind"], ref: c.ref } : null
}
