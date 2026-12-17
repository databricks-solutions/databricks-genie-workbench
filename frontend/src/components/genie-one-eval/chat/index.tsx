/**
 * Genie One Eval's Chat face: the chat beside a workspace panel. The lead's
 * Chat | Screens toggle lazy-loads this file's default export.
 *
 * The chat runs on the shared agent runtime (useAgentRounds) over api.ts's chat turn (api 1.86). H2: the draft
 * question set beside it, on api.ts's draft routes and POST /runs; Save and Run are the user's buttons, each told to
 * the chat in a note. Chat 2: the panel shows a run's fixes with the Screens components, and follows the run the
 * agent reads. Write owns its presentation; rounds, grouping and the Markdown loader remain shared with Create.
 */
import { lazy, Suspense, useCallback, useEffect, useId, useLayoutEffect, useMemo, useRef, useState } from "react"
import { Button } from "@/components/ui/button"
import { ChevronDown, PanelRightClose, PanelRightOpen, Plus, Send, X } from "lucide-react"
import { ChoiceMenu } from "./ChoiceMenu"
import { Dialog } from "@/components/genie-one-eval/v2/shell/Dialog"
import { RADIUS, TYPE } from "@/components/genie-one-eval/v2/shell/visual-tokens"
import { useMe } from "@/components/genie-one-eval/v2/shell/useMe"
import { preloadMarkdown } from "@/components/agent-runtime/chat-ui"
import { ActionReceipt, type ReviewRows } from "../assistant/content/ActionReceipt"
import { ConversationViewport } from "../assistant/conversation/ConversationViewport"
import { ConversationOutline } from "../assistant/conversation/ConversationOutline"
import { WriteTranscript } from "./WriteTranscript"
import "./write.css"
import { AssistantModel, ChatInput } from "./FirstScreen"
import { HistoryRail, ResizeGrip } from "./WriteWorkspace"
import { useChatViewport, useWriteColumns } from "./useChatViewport"
import { refusedNoteIndex, type AgentEvent, type AgentStream, type ChatItem } from "@/components/agent-runtime/rounds"
import { useAgentRounds } from "@/components/agent-runtime/useAgentRounds"
import { useSets } from "@/components/genie-one-eval/v2/home/useSets"
import { ReviewReturn, useReviewReturn } from "@/components/genie-one-eval/v2/fixes/review-return"
import { streamGenieOneEvalChatTurn } from "@/lib/api"
import { cn } from "@/lib/utils"
import type { ChatNote, ChatSessionSaved, Draft, DraftQuestion, EvalRunStatus } from "@/types"
import type { OpenRun } from "./ChatPanel"
import { AnswerEditorProvider } from "./AnswerJudging"
import { DraftView } from "./DraftPanel"
import { MessageActionCard, type ActionContext } from "./MessageActions"
import { QuestionView } from "./QuestionView"
import { LiveConversation } from "./LiveConversation"
import { LiveSlot } from "./LiveSlot"
import { excludedFromSave, isConversation, isGraded, liveSlotKey } from "./conversation"
import { plainStreamWords } from "./stream-words"
import { spokenText } from "./spoken"
import type { OpenedQuestion } from "./RunAnswers"
import { actionableResult, messageActionOf } from "./message-actions"
import { useDraft } from "./useDraft"
import { openBenchmarkDraft, type BenchmarkChatEntry, type OpenedBenchmark } from "./benchmark-entry"
import { SidePanel } from "./SidePanel"
import { CsvButton, CsvReportLine, type CsvReport } from "./CsvUpload"

/** The name a chat's draft takes, as the agent's draft tools name it (draft_tools.DRAFT_NAME). */
const DRAFT_NAME = "Chat questions"
import { QUESTION_MAX_CHARS, apiLiveAsk, type LiveAskClient, type LiveAskStarted } from "./live-ask"
import { LIVE_NOTE_KINDS } from "./live-notes"
import { apiDraftClient, statusOf, type DraftClient } from "./draft-types"
import {
  ASK_AGAIN_LIVE_TEXT, JUMP_TO_LATEST_TEXT, NEW_CHAT_LABEL, NEW_CHAT_TEXT, OPEN_SETUP_TEXT, RECENT_CHATS_LABEL, UNTITLED_CHAT_TEXT,
  leftAtText, newChatUnsavedText, TOOL_NO_LAKEBASE_TEXT, TOOL_UPSTREAM_TEXT, TRY_LIVE_TEXT, SESSION_ENDED_TEXT, SESSION_ENDED_MID_TEXT, SESSION_ENDED_RETRY_TEXT,
  SESSION_UNREADABLE_TEXT, SUGGESTED_ANSWERS_LABEL,
} from "./chat-copy"
import {
  apiChatSessions, forgetChatSession, readChatSession, readRecentChats, rememberChatSession, rememberRecentChat, type ChatSessionReader,
  type RecentChat,
} from "./session-memory"

/** The agent's tools that name a run: the panel follows it to that run (chat-3aa: run_results too, the person asking
 * about one). */
const RUN_TOOLS = new Set(["run_fixes", "run_changes", "run_results"])
const ChatPanelView = lazy(() => import("./ChatPanel").then((m) => ({ default: m.ChatPanelView })))

/** The chat's turn (api.ts). The runtime's notes are the panel's, each a ChatNote (DraftPanel's onNote). */
const chatTurn: AgentStream = (body, handlers) =>
  streamGenieOneEvalChatTurn({ ...body, notes: body.notes as ChatNote[] }, handlers)

const storage = (): Storage | null => (typeof localStorage === "undefined" ? null : localStorage)
/** chat-3v: three missed heartbeats (the server sends one every 15 s), and a turn is given up as dropped. */
const STALL_MS = 45_000

function csvReviewIds(report: CsvReport, draft: Draft) {
  if (report.draftId !== draft.draft_id || report.owner !== draft.owner || report.revision !== draft.revision) return []
  const questions = new Map(draft.questions.map((q) => [q.id, q.question]))
  const ids = new Set<string>()
  for (const { id, question } of report.accepted ?? []) {
    if (!id || questions.get(id) !== question || ids.has(id)) return []
    ids.add(id)
  }
  return [...ids]
}

type ChatFaceProps = {
  entry?: BenchmarkChatEntry
  /** Screens is showing a single question opened from this chat's Fixes tab. */
  reviewing?: boolean
  onEntryClaimed?: () => void
  stream?: AgentStream
  /** chat-3aj (W1b; passes it from GenieOneEval.tsx): the page's Setup and access, from either tab. */
  onOpenSetup?: () => void
  /** chat-3w: the page's opener for a saved benchmark at a version, in the Benchmarks view. */
  onOpenBenchmark?: (benchmarkId: string, version?: number) => void
  /** chat-3v: how long a turn may go without any event (the server's heartbeat comes every 15 s); tests shorten it. */
  stallMs?: number
  onOpenRun?: OpenRun
  /** The draft routes and POST /runs; tests stand one in. */
  drafts?: DraftClient
  /** Chat 3: the live ask and its verdict (api.ts); tests stand one in. */
  live?: LiveAskClient
  /** Reads the remembered session back on mount; null, every mount starts a new chat. */
  sessions?: ChatSessionReader | null
}

/** chat-3ak: what the chat on screen is, for New chat to keep it reachable. */
interface CurrentChat {
  sessionId: string | null
  title: string
  /** Questions in its draft not yet saved (0 when saved, or none). */
  unsaved: number
}

/**
 * The Chat face: one chat at a time. chat-3ak New chat starts a fresh one (a new mount, so nothing
 * of the last one's state carries over); the last one stays reachable under Recent chats, its session read back when
 * picked. Nothing is lost by leaving a chat: its draft stays with its session, so one line says so, never a dialog.
 */
export default function ChatFace(props: ChatFaceProps) {
  const me = useMe()
  const { entry: pendingEntry, onEntryClaimed } = props
  const [entry] = useState(pendingEntry)
  const [opened, setOpened] = useState<OpenedBenchmark | null>(null)
  const [failed, setFailed] = useState(false)
  const [attempt, setAttempt] = useState(0)
  const [epoch, setEpoch] = useState(0)
  const [notice, setNotice] = useState<string | null>(null)
  const [recent, setRecent] = useState<RecentChat[]>([])
  useEffect(() => {
    if (pendingEntry) onEntryClaimed?.()
  }, [pendingEntry, onEntryClaimed])
  useEffect(() => {
    const previous = entry && readChatSession(storage(), me)
    if (previous && !readRecentChats(storage(), me).some((c) => c.id === previous)) {
      rememberRecentChat(storage(), me, { id: previous, title: "Previous chat", at: new Date().toISOString() })
    }
  }, [me, entry])
  useEffect(() => { setRecent(readRecentChats(storage(), me)) }, [me])
  useEffect(() => {
    if (!entry) return
    let active = true
    openBenchmarkDraft(entry, props.drafts ?? apiDraftClient, () => active).then((result) => {
      if (!active) return
      if (result) setOpened(result)
      else setFailed(true)
    }, () => { if (active) setFailed(true) })
    return () => { active = false }
  }, [entry, props.drafts, attempt])
  const leave = useCallback((chat: CurrentChat, without?: string) => {
    const kept = chat.sessionId ? { id: chat.sessionId, title: chat.title, at: new Date().toISOString() } : null
    setRecent(rememberRecentChat(storage(), me, kept, without))
  }, [me])
  const newChat = useCallback((chat: CurrentChat) => {
    leave(chat)
    forgetChatSession(storage(), me)
    setNotice(chat.unsaved > 0 ? newChatUnsavedText(chat.unsaved) : NEW_CHAT_TEXT)
    setEpoch((n) => n + 1)
  }, [leave, me])
  const openChat = useCallback((sessionId: string, chat: CurrentChat) => {
    leave(chat, sessionId)
    rememberChatSession(storage(), me, sessionId)
    setNotice(null)
    setEpoch((n) => n + 1)
  }, [leave, me])
  if (entry && !opened) return failed ? (
    <div className="space-y-2">
      <p role="alert">Couldn’t open this draft. Check the latest version and the question before trying again.</p>
      <Button size="sm" variant="outline" data-testid="g1e-recheck-saved-question"
        onClick={() => { setFailed(false); setAttempt((n) => n + 1) }}>Try again</Button>
      {props.onOpenBenchmark && <Button size="sm" variant="ghost" onClick={() => props.onOpenBenchmark?.(entry.benchmarkId)}>Back to benchmark</Button>}
    </div>
  ) : <p role="status">Opening {entry.name} in Chat…</p>
  return <ChatSessionFace key={epoch} {...props} initial={epoch === 0 && opened ? opened : undefined}
    initialNotice={notice} recent={recent} onNewChat={newChat} onOpenChat={openChat} />
}

function ChatSessionFace({ stream = chatTurn, onOpenRun, onOpenBenchmark, onOpenSetup, drafts = apiDraftClient, sessions = apiChatSessions, initial, reviewing = false,
  live = apiLiveAsk, stallMs = STALL_MS, initialNotice = null, recent = [], onNewChat, onOpenChat }: ChatFaceProps & {
  initial?: OpenedBenchmark
  initialNotice?: string | null
  recent?: readonly RecentChat[]
  onNewChat?: (chat: CurrentChat) => void
  onOpenChat?: (sessionId: string, chat: CurrentChat) => void
}) {
  const me = useMe()
  const meRef = useRef(me)
  useEffect(() => { meRef.current = me }, [me])
  const [notice, setNotice] = useState<string | null>(initialNotice)
  // A session owns its history, draft, saved target and runs together. A new turn
  // wins even if identity or an earlier read resolves before the next render.
  const remembered = useMemo(() => !initial && sessions ? readChatSession(storage(), me) : null, [me, sessions, initial])
  const [restore, setRestore] = useState<"pending" | "failed" | "done">("pending")
  const [historyLength, setHistoryLength] = useState(0)
  const claimed = useRef(false)
  const claim = useCallback(() => {
    if (claimed.current) return
    claimed.current = true
    setRestore("done")
    setNotice((value) => value === SESSION_UNREADABLE_TEXT ? null : value)
  }, [])
  const restoring = !!remembered && restore === "pending"
  const [runId, setShownRun] = useState<string | null>(null)
  // chat-3aa: the runs this conversation named (a re-run, one the agent read, the session's own), oldest first; the
  // panel's Fixes tab is there once it has one, and shows the newest.
  const [conversationRuns, setConversationRuns] = useState<readonly string[]>([])
  const setRunId = useCallback((id: string | null) => {
    setShownRun(id)
    if (id) setConversationRuns((all) => (all.includes(id) ? all : [...all, id]))
  }, [])
  const [showFixes, setShowFixes] = useState(0)
  const [draftId, setDraftId] = useState<string | null>(initial?.draft.draft_id ?? null)
  const draftIdRef = useRef<string | null>(null)
  useEffect(() => { draftIdRef.current = draftId }, [draftId])
  const [change, setChange] = useState<{ stamp: number; result?: unknown; revision?: unknown }>({ stamp: 0 })
  const reread = useCallback(() => setChange(({ stamp }) => ({ stamp: stamp + 1 })), [])
  const lastResult = useRef<unknown>(null)
  const [proposals, setProposals] = useState<Record<string, string[]>>({})
  const [asked, setAsked] = useState<"save" | "run" | null>(null)
  const [choices, setChoices] = useState<string[]>([])
  const [choicesQuestion, setChoicesQuestion] = useState<string | null>(null)
  const [csvReport, setCsvReport] = useState<CsvReport | null>(null)
  const [importing, setImporting] = useState(false)
  const [restoredDraftId, setRestoredDraftId] = useState<string | null>(null)
  const [restoredSaved, setRestoredSaved] = useState<{ draftId: string; saved: ChatSessionSaved } | null>(null)
  const [awaiting, setAwaiting] = useState(false)
  const follow = useCallback((e: AgentEvent) => {
    const d = e.data
    // The runtime emits the tool result, then its own draft_changed event.
    // Bind by *this* result's identity too: another step or replay isn't evidence.
    const result = lastResult.current
    if (e.event !== "heartbeat") lastResult.current = e.event === "tool_result" ? d.result : null
    if (e.event === "error" || ((e.event === "message" || e.event === "message_delta")
      && typeof d.content === "string" && d.content.trim())) setAwaiting(false)
    if (e.event === "step" || e.event === "thinking") setAwaiting(true)
    // The agent's choices for its question, from offer_choices' own result (cleaned by the tool); a refusal has none.
    if (e.event === "tool_result" && d.tool === "offer_choices") {
      const result = actionableResult(d.result)
      const options = result?.offered
      const offered = Array.isArray(options) && options.every((o) => typeof o === "string" && o.trim()) ? options : null
      setChoices(Array.isArray(offered) ? offered.filter((o): o is string => typeof o === "string") : [])
      // chat-3n: the one line saying what the user is choosing, and why, shown above the choices.
      setChoicesQuestion(typeof result?.question === "string" && result.question ? result.question : null)
    }
    if (e.event === "tool_call") {
      const args = (d.args ?? {}) as Record<string, unknown>
      if (RUN_TOOLS.has(String(d.tool)) && typeof args.run_id === "string") setRunId(args.run_id)
      if (d.tool === "run_fixes" && typeof args.run_id === "string") setShowFixes((n) => n + 1)
      if (d.tool === "propose_facts" && typeof args.question_id === "string" && Array.isArray(args.facts)) {
        const qid = args.question_id
        const facts = args.facts.filter((f): f is string => typeof f === "string")
        setProposals((p) => ({ ...p, [qid]: facts }))
      }
    } else if (e.event === "draft_changed" && typeof d.draft_id === "string") {
      setDraftId(d.draft_id)
      setChange(({ stamp }) => ({ stamp: stamp + 1, result, revision: d.revision }))
    } else if (e.event === "confirm" && (d.action === "save" || d.action === "run")
      && (result == null || actionableResult(result))) {
      setAsked(d.action)
    } else if (e.event === "run_linked" && typeof d.run_id === "string") {
      setRunId(d.run_id)
    }
  }, [setRunId])
  // MS1 (api 1.94): Create's model picker. The chosen model rides on the round that starts the session; the server
  // keeps it for the session's life, so the picker is fixed once the session exists.
  const [model, setModel] = useState<string | null>(null)
  const modelRef = useRef(model)
  useEffect(() => { modelRef.current = model }, [model])
  // chat-3v: a session that ended mid-chat (the turn route's 404) is let go: the next turn opens a new session, told the
  // draft it goes on with. Until the new session's first event, no turn names the old one.
  const endedRef = useRef(false)
  const tellRef = useRef<((n: ChatNote) => void) | null>(null)
  // The reducer assigns IDs after React flushes. Count only new assistant
  // documents (never removed on Retry), so a drop can precede the first paint.
  const reply = useRef<{ number: number; partial: string | null }>({ number: 0, partial: null })
  const [stoppedReplies, setStoppedReplies] = useState<ReadonlySet<number>>(new Set())
  const withModel = useCallback<AgentStream>((body, handlers) => {
    claim()
    setAwaiting(true)
    lastResult.current = null
    preloadMarkdown() // chat-3y: any turn (a chip, a panel note, a reconnect) starts the reply's renderer loading
    const asked = endedRef.current ? { ...body, session_id: null } : body
    const sent = asked.session_id == null && modelRef.current ? { ...asked, model: modelRef.current } : asked
    // chat-3v: a turn that goes quiet (no event, not even the server's 15-second heartbeat) is given up as dropped, so
    // the hook reconnects, then says so with Retry: never a spinner left turning (a sleeping tab, a stalled proxy, a
    // stream closed without its done).
    let timer: ReturnType<typeof setTimeout> | null = null
    let over = false
    // The shared reducer pairs by tool name, oldest open call first. Close this
    // round's leftovers without a result before any later round can reuse a name.
    const pending: string[] = []
    const retire = () => {
      for (const tool of pending) handlers.onEvent({ event: "tool_result", data: { tool } })
      pending.length = 0
    }
    const interrupt = () => {
      retire()
      setChoices([])
      const { number, partial } = reply.current
      if (partial == null) return
      reply.current.partial = null
      setStoppedReplies((ids) => new Set(ids).add(number))
      // Seal the exact source before a note-only turn can append to it.
      handlers.onEvent({ event: "message", data: { content: partial } })
    }
    const end = (completed = false) => {
      over = true
      if (timer) clearTimeout(timer)
      if (completed) retire()
      else interrupt()
    }
    const arm = () => {
      if (timer) clearTimeout(timer)
      timer = setTimeout(() => { if (!over) { end(); cancel(); handlers.onDrop() } }, stallMs)
    }
    const cancel = stream(sent, {
      onEvent: (e) => {
        if (over) return
        if (e.event === "tool_call") pending.push(typeof e.data.tool === "string" ? e.data.tool : "")
        if (e.event === "tool_result" && typeof e.data.tool === "string") {
          const at = pending.indexOf(e.data.tool)
          if (at !== -1) pending.splice(at, 1)
        }
        if ((e.event === "message" || e.event === "message_delta") && typeof e.data.content === "string") {
          if (reply.current.partial == null) reply.current.number++
          reply.current.partial = e.event === "message" ? null : (reply.current.partial ?? "") + e.data.content
        }
        if (e.event === "tool_call" || (e.event === "done" && e.data.needs_continuation !== true)) reply.current.partial = null
        if (e.event === "error") interrupt()
        if (e.event === "session") endedRef.current = false
        if (e.event === "done") end(true)
        else arm()
        handlers.onEvent(e)
      },
      onDrop: (refused) => {
        if (over) return
        end()
        // Ordinary rejected updates can be skipped. The draft binding cannot: otherwise Retry edits a new benchmark.
        const at = refusedNoteIndex(refused?.message)
        if (refused && at != null && body.notes[at]?.kind === "draft_opened") {
          handlers.onDrop({ ...refused, message: "Couldn't open this benchmark draft. Retry to reconnect or return to Questions." })
          return
        }
        if (refused && (refused as { status?: number }).status === 404 && body.session_id != null) {
          endedRef.current = true
          forgetChatSession(storage(), meRef.current)
          setNotice(SESSION_ENDED_MID_TEXT)
          if (draftIdRef.current) tellRef.current?.({ kind: "draft_opened", draft_id: draftIdRef.current })
          handlers.onDrop({ ...refused, message: SESSION_ENDED_RETRY_TEXT } as never)
          return
        }
        handlers.onDrop(refused)
      },
    })
    if (!over) arm()
    return () => {
      if (over) return
      end()
      handlers.onEvent({ event: "thinking", data: { message: "" } })
      cancel()
    }
  }, [stream, stallMs, claim])
  const { state, send, tell, resume, stop, retry } = useAgentRounds({ stream: withModel, onEvent: follow })
  const interrupted = useMemo(() => {
    const ids = new Set<string>()
    let number = 0
    if (stoppedReplies.size) state.items.forEach((item, index) => {
      if (index >= historyLength && item.role === "assistant" && stoppedReplies.has(++number)) ids.add(item.id)
    })
    return ids
  }, [state.items, historyLength, stoppedReplies])
  const linked = useRef(false)
  useLayoutEffect(() => {
    if (!initial || linked.current) return
    linked.current = true
    // Only the next deliberate turn adopts this draft. Opening Chat alone never calls the assistant.
    const opened: ChatNote = { kind: "draft_opened", draft_id: initial.draft.draft_id }
    tell(opened)
  }, [initial, tell])
  useEffect(() => { tellRef.current = (n) => tell(n) }, [tell])
  useEffect(() => {
    if (me && state.sessionId && claimed.current && !endedRef.current) rememberChatSession(storage(), me, state.sessionId)
  }, [me, state.sessionId])

  // Returning to the chat (after Screens, or a reload): the remembered session's conversation, its draft and its
  // newest run. An ended one (404: expired, deleted, or not this user's) is forgotten and the chat starts anew.
  useEffect(() => {
    if (!sessions || !me || !remembered || !restoring || claimed.current) return
    let live = true
    sessions.read(remembered).then((s) => {
      if (!live || claimed.current) return
      if (s.session_id !== remembered) {
        setRestore("failed")
        setNotice(SESSION_UNREADABLE_TEXT)
        return
      }
      setRestore("done")
      resume(s.session_id, s.history)
      setHistoryLength(s.history.reduce((n, m) => n + Number(!!m.content) + (m.steps?.length ?? 0), 0))
      if (s.draft_id) {
        setRestoredDraftId(s.draft_id)
        setDraftId(s.draft_id)
        reread()
      }
      setConversationRuns(s.run_ids)
      const newest = s.run_ids.at(-1)
      if (newest) setRunId(newest)
      if (s.saved && s.draft_id) setRestoredSaved({ draftId: s.draft_id, saved: s.saved })
    }, (err) => {
      if (!live || claimed.current) return
      if (statusOf(err) === 404) {
        setRestore("done")
        forgetChatSession(storage(), me)
        setNotice(SESSION_ENDED_TEXT)
      } else {
        setRestore("failed")
        setNotice(SESSION_UNREADABLE_TEXT)
      }
    })
    return () => { live = false }
  }, [sessions, me, remembered, restoring, resume, setRunId, reread])
  const [fixesRead, setFixesRead] = useState(0)
  const note = useCallback((n: ChatNote) => {
    if (n.kind === "draft_saved" || n.kind === "run_started") setAsked(null)
    if (n.kind === "fix_marked_applied" || n.kind === "retest_started") setFixesRead((k) => k + 1)
    // chat-3ah: the live card's own events ride with the user's next turn: the agent knows the card's state when the
    // user next speaks, and no turn is started just to say Genie One is answering.
    if (LIVE_NOTE_KINDS.has(n.kind)) {
      tell(n)
      return
    }
    // C3W2: every button's note starts the agent's turn by itself; the user never has to say they pressed it.
    tell(n, { now: true })
  }, [tell])
  // C3W1: the panel follows the linked run; when it ends, the chat is told (run_finished, api 1.92), which starts the
  // agent's turn. Only a final status is told.
  // Request v (api 1.100): a draft the panel opened (Save into, or a CSV with no draft yet) becomes the chat's; the chat
  // is told (draft_opened), so the agent's session adopts it rather than starting another. A CSV's draft is told once
  // its rows are in, so the agent hears the questions it now holds.
  const adopt = useCallback((d: { draft_id: string }, tell: boolean) => {
    claim()
    setDraftId(d.draft_id)
    reread()
    if (tell) note({ kind: "draft_opened", draft_id: d.draft_id })
  }, [claim, note, reread])
  const onRunEnded = useCallback((id: string, status: EvalRunStatus) => {
    if (status === "succeeded" || status === "partial" || status === "failed" || status === "cancelled") {
      note({ kind: "run_finished", run_id: id, status })
    }
  }, [note])

  // One action path, two places to press it. The draft's Save and Run, and the runs the fix buttons read, are the
  // face's, shared by the panel and the buttons in the agent's messages.
  const draftActions = useDraft({ client: drafts, draftId, changed: change.stamp, importing, onNote: note, onRun: setRunId, initial,
    onProposals: (qid, facts) => setProposals((p) => ({ ...p, [qid]: facts })),
    announcedRevision: typeof change.revision === "number" && Number.isSafeInteger(change.revision) ? change.revision : undefined,
    recoverBase: !!draftId && restoredDraftId === draftId && !restoredSaved,
    restored: restoredSaved?.draftId === draftId ? restoredSaved.saved : null })
  const [forbidden, setForbidden] = useState(false)
  const onForbidden = useCallback(() => setForbidden(true), [])
  const [panelEpoch, setPanelEpoch] = useState(0)
  const onFixesChanged = useCallback(() => setPanelEpoch((k) => k + 1), [])
  // Chat 3: the session's interactive run, from its first live ask's started; each later ask names it.
  const [liveRunId, setLiveRunId] = useState<string | null>(null)
  const onLiveStarted = useCallback((s: LiveAskStarted) => setLiveRunId(s.run_id), [])
  // Polish item 4: a run answer's Open shows the question workspace over the chat, which stays mounted beneath it.
  // Closing it puts the focus back on the Open that opened it.
  const [opened, setOpened] = useState<OpenedQuestion | null>(null)
  const opener = useRef<HTMLElement | null>(null)
  // A detour to Fixes keeps the question mounted, including its repeat and any unfinished correction.
  const [fixReview, setFixReview] = useState<{ ids: readonly string[]; selectedRunId: string } | null>(null)
  const [workspace, setWorkspace] = useState<boolean | null>(initial ? !initial.entry.question : null)
  const workspaceId = useId()
  const [runOutlet, setRunOutlet] = useState<HTMLDivElement | null>(null)
  const visible = !reviewing && (!opened || !!fixReview)
  const { face, wide, dockWidth, historyFits } = useChatViewport(visible)
  const { draft, saved, problem } = draftActions
  const reveal = workspace == null && wide && !!draft?.questions.length && !fixReview
  const panelOpen = reveal || !!workspace || !!fixReview
  const history = historyFits && recent.length > 0
  const columns = useWriteColumns(dockWidth, history, panelOpen)
  const preserve = useRef<HTMLElement | null>(null)
  const [review, setReview] = useState<{ ids: readonly string[]; draftId: string; revision: number } | null>(null)
  const reviewRows = useCallback<ReviewRows>((ids) => {
    if (!draft || draft.draft_id !== draftId) return
    setReview({ ids, draftId, revision: draft.revision })
    setWorkspace(true)
  }, [draft, draftId])
  const selected = review && review.draftId === draftId && review.revision === draft?.revision ? review : null
  // Dialog deliberately focuses its heading on a manual open. Only the first
  // automatic reveal restores the reader's position; review jumps are explicit.
  useLayoutEffect(() => {
    if (!panelOpen) return
    preserve.current?.focus({ preventScroll: true })
    preserve.current = null
  }, [panelOpen])
  useLayoutEffect(() => {
    if (!selected) return
    const target = face.current?.querySelector<HTMLElement>("[data-testid=g1e-chat-draft-list] [data-question-id][aria-current=true]")
    target?.focus({ preventScroll: true })
    target?.scrollIntoView?.({ block: "nearest" })
  }, [face, selected])
  const runAction = useMemo(() => state.items.some((item) => {
    if (item.role !== "tool") return false
    const action = messageActionOf(item)
    return action && (action.action === "run" || "runId" in action)
  }), [state.items])
  const sets = useSets(onForbidden, !!runId || !!conversationRuns.length || !!fixReview || !!showFixes || runAction)
  const fixOpener = useRef<{ element: HTMLElement | null; top: number } | null>(null)
  const reviewFixes = (ids: readonly string[]) => {
    if (!opened) return
    fixOpener.current = { element: document.activeElement instanceof HTMLElement ? document.activeElement : null, top: window.scrollY }
    setFixReview({ ids, selectedRunId: opened.detail.run.run_id })
  }
  useLayoutEffect(() => {
    if (fixReview || !fixOpener.current) return
    const { element, top } = fixOpener.current
    fixOpener.current = null
    element?.focus({ preventScroll: true })
    if (window.scrollY !== top) window.scrollTo({ top, behavior: "instant" })
  }, [fixReview])
  const openQuestion = useCallback((o: OpenedQuestion) => {
    opener.current = document.activeElement instanceof HTMLElement ? document.activeElement : null
    fixOpener.current = null
    setFixReview(null)
    setWorkspace(false)
    setOpened(o)
  }, [])
  const closeQuestion = useCallback(() => {
    setOpened(null)
    const el = opener.current
    opener.current = null
    requestAnimationFrame(() => el?.focus())
  }, [])
  // chat-3v: the cards' context keeps its identity across a streamed token (useSets' own object is new each render, so
  // it's held by its parts), so a memoised card doesn't re-render while the agent writes.
  const stableSets = useMemo(() => sets, [sets.loading, sets.error, sets.sets, sets.runs, sets.groups, sets.reload, sets.refresh]) // eslint-disable-line react-hooks/exhaustive-deps
  const sessionId = state.sessionId
  // chat-3ag one live card per question, in the conversation. Each card in the chat column
  // registers its slot; the panel's Try live (or Ask again live) scrolls to that card and focuses it, or starts one at
  // the end of the conversation. No live card is ever drawn in the panel.
  const slots = useRef(new Map<string, HTMLElement>())
  const [focusSlot, setFocusSlot] = useState<{ key: string } | null>(null)
  const registerLive = useCallback((slot: string, el: HTMLElement | null) => {
    if (!el) { slots.current.delete(slot); return }
    slots.current.set(slot, el)
  }, [])
  useLayoutEffect(() => {
    if (!focusSlot) return
    const el = slots.current.get(focusSlot.key)
    const pane = el?.closest<HTMLElement>('[data-testid="chat-pane"]')
    if (!el || !pane) return
    // scrollIntoView would also move the page under the sticky app header.
    pane.scrollTop += el.getBoundingClientRect().top - pane.getBoundingClientRect().top
    el.focus({ preventScroll: true })
  }, [focusSlot])
  // Keep the slot's starting session: the first assistant reply assigns an ID, but must
  // not remount the live question or replace its fresh answer with a cached one.
  const [startedLive, setStartedLive] = useState<{ slot: string; draftId: string; question: DraftQuestion; keepGrade: boolean; sessionId: string | null }[]>(() => {
    const question = initial?.draft.questions.find((q) => q.id === initial.entry.question?.id)
    return initial && question ? [{ slot: liveSlotKey(question.id, true), draftId: initial.draft.draft_id, question, keepGrade: true, sessionId: null }] : []
  })
  const openLive = useCallback((q: DraftQuestion, { keepGrade }: { keepGrade: boolean }) => {
    // Ask again live (a saved question, or any conversation) keeps the saved grade; chat-3t: Try live grades.
    const slot = liveSlotKey(q.id, keepGrade)
    if (!wide) setWorkspace(false)
    setFocusSlot({ key: slot })
    if (!draftId || slots.current.has(slot)) return
    setStartedLive((all) => [...all.filter((s) => s.slot !== slot), { slot, draftId, question: q, keepGrade, sessionId }])
  }, [wide, sessionId, draftId])
  const [target, setTarget] = useState<{ id: string; name: string } | null>(null)
  const targetName = target && target.id === draft?.benchmark_id ? target.name : undefined
  const ctx: ActionContext = useMemo(() => ({
    draft: draftActions, sets: stableSets, onOpenRun, onNote: note, onForbidden, onFixesChanged, fixesRead,
    reviewRows, targetName,
    live: { client: live, sessionId, runId: liveRunId, onStarted: onLiveStarted, register: registerLive, onOpenSetup },
    onOpenQuestion: openQuestion,
  }), [draftActions, stableSets, onOpenRun, note, onForbidden, onFixesChanged, fixesRead, live, sessionId, liveRunId, onLiveStarted, registerLive, onOpenSetup, openQuestion, reviewRows, targetName])
  // chat-3ak: actionable refusals stay visible. No raw tool payload is disclosed by Write.
  const toolError = (item: ChatItem) => {
    const code = (item.result as { error?: unknown } | null | undefined)?.error
    if (code === "unavailable") {
      return (
        <>
          <span className="min-w-0 flex-1">{TOOL_NO_LAKEBASE_TEXT}</span>
          {onOpenSetup && <Button size="sm" variant="outline" onClick={onOpenSetup} data-testid="g1e-chat-tool-open-setup">{OPEN_SETUP_TEXT}</Button>}
        </>
      )
    }
    return code === "upstream" ? <span>{TOOL_UPSTREAM_TEXT}</span> : null
  }
  const toolCard = (item: ChatItem) => {
    const action = messageActionOf(item)
    const card = action && <MessageActionCard action={action} ctx={ctx} />
    if (item.open || item.result === undefined || action?.action === "add_questions"
      || (item.tool !== "add_questions" && item.tool !== "edit_question")) return card
    return (
      <div className="space-y-2">
        <ActionReceipt item={item} draft={draft} review={reviewRows} revision={change.revision}
          pair={item.result === change.result ? draftActions.readPair : null} />
        {card}
      </div>
    )
  }

  // chat-3r: a failed turn's line is plain words (never the server's raised text), with Retry under it.
  const shownItems = useMemo(() => state.items.map((i) => (i.role === "error" ? { ...i, text: plainStreamWords(i.text) } : i)), [state.items])
  const questions = useMemo(() => shownItems.filter((item) => item.role === "user"), [shownItems])
  const latest = questions.at(-1)
  const editRef = useRef<() => void>(null)
  const edit = useCallback(() => editRef.current?.(), [])
  // Deliver picker intent after the sheet has opened and moved focus inside.
  const pickerRef = useRef<(() => void) | null>(null)
  const [pickerRequest, setPickerRequest] = useState(0)
  const openBenchmarkPicker = () => {
    setWorkspace(true)
    setPickerRequest((request) => request + 1)
  }
  useEffect(() => {
    if (pickerRequest) pickerRef.current?.()
  }, [pickerRequest])

  // chat-3s: a screen reader hears the latest reply once it's whole, or the failed turn's line: never a reply token by
  // token (the log is quiet while it streams). A card announces its own news (its answer done, a verdict recorded).
  let at = shownItems.length - 1
  while (at >= 0 && shownItems[at].role === "tool") at--
  const last = shownItems[at]
  const announcement = at >= historyLength && last && last.role !== "user" && !last.open && !interrupted.has(last.id)
    && last.text.trim() ? spokenText(last.text) : null

  // chat-3ak: this chat, as New chat keeps it: its session, its first question as its title, and its unsaved questions.
  const currentChat = (): CurrentChat => {
    const first = state.items.find((i) => i.role === "user")?.text.trim() ?? ""
    const d = draftActions.draft
    const saved = draftActions.saved
    const unsaved = d && !draftActions.base?.unchanged && d.questions.length > 0 && (saved == null || d.revision > saved.revision) ? d.questions.length : 0
    return { sessionId: state.sessionId ?? (restore !== "done" ? remembered : null), title: first ? first.slice(0, 120) : UNTITLED_CHAT_TEXT, unsaved }
  }

  const submit = (text: string) => {
    if (state.busy || !text.trim() || text.length > QUESTION_MAX_CHARS) return false
    setChoices([])
    send(text)
    return true
  }

  // The recent-runs list may omit this older answer. Its own run detail still names the exact source.
  const source = fixReview && opened?.detail.run
  const panelData = source && !sets.runs.some((r) => r.run_id === source.run_id) ? { ...sets, runs: [...sets.runs, source] } : sets
  const panelRunId = fixReview?.selectedRunId ?? runId
  const reviewReturn = useReviewReturn(panelRunId ?? undefined)
  const pickRun = (id: string | null) => {
    if (!fixReview) setRunId(id)
    else if (id) setFixReview({ ...fixReview, selectedRunId: id })
  }
  const backToQuestion = fixReview ? () => setFixReview(null) : undefined
  const closeWorkspace = backToQuestion ?? (() => setWorkspace(false))
  // With a linked run the panel remembers either tab, including a manual switch to Fixes.
  const hasRun = panelRunId != null || conversationRuns.length > 0
  const hasWorkspace = !!(draftId || asked || hasRun)
  const first = !restoring && !state.items.length && !hasWorkspace && !state.sessionId && !state.busy
  const count = draft?.questions.length
  const unsaved = draft && !draftActions.base?.unchanged && (!saved || saved.revision < draft.revision)
  const panelName = draftId && !hasRun && asked !== "run" ? "draft" : "workspace"
  const toggleLabel = fixReview ? "Back to question" : `${panelOpen ? "Hide" : "Show"} ${panelName}`
  const PanelIcon = panelOpen ? PanelRightClose : PanelRightOpen
  const version = saved?.version ?? draftActions.savedTarget?.version ?? draftActions.base?.version
  const confirmedVersion = typeof version === "number" && Number.isSafeInteger(version) && version > 0 ? `Version ${version}` : null
  const excluded = useMemo(() => draft?.questions.filter(excludedFromSave).length, [draft])
  const draftStatus = [confirmedVersion, unsaved ? saved || draftActions.base ? "Unsaved edits" : "Unsaved draft"
    : saved ? "Saved" : null, saved?.skipped ? `${saved.skipped} left out` : null,
    unsaved && excluded ? `${excluded} ${excluded === 1 ? "needs" : "need"} correction` : null].filter(Boolean).join(" · ")
  const summary = count == null ? null : `${count} ${count === 1 ? "question" : "questions"}${draftStatus ? ` · ${draftStatus}` : ""}`
  const offerSave = unsaved && (saved || draftActions.base || asked === "save" || draft.questions.some(isGraded))
  const next = problem ? "Needs attention" : draftId && !draft ? "Loading draft…" :
    offerSave ? "Review & save" : null
  const showChoices = !state.busy && choices.length > 0
  // Omit only a verbatim final line directly above the choices. A live card can separate them.
  const repeatedPrompt = showChoices && choicesQuestion && last?.role === "assistant"
    && !startedLive.length && shownItems.slice(at + 1).every((item) => item.tool === "offer_choices")
    && last.text.trim().split("\n").at(-1)?.trim() === choicesQuestion.trim()
  const renderChoices = (atEnd: boolean) => (
    <div className="min-h-12 max-h-[min(12rem,30%)] shrink-0 space-y-2 overflow-y-auto overscroll-contain p-1">
      {choicesQuestion && !(atEnd && repeatedPrompt) && (
        <p className={cn(TYPE.body, "wrap-anywhere font-medium text-primary")} data-testid="g1e-chat-choices-question">{choicesQuestion}</p>
      )}
      <div className="flex flex-wrap gap-2" role="group" aria-label={choicesQuestion ?? SUGGESTED_ANSWERS_LABEL} data-testid="chat-suggestions">
        {choices.map((option) => <Button key={option} type="button" variant="secondary"
          className="g1e-write-chip h-auto max-w-full min-w-0 justify-start gap-2 whitespace-normal text-left max-sm:w-full"
          data-testid="chat-suggestion" aria-label={`Send to assistant: ${option}`} onClick={() => submit(option)}>
          <Send className="size-3.5 shrink-0 text-accent" aria-hidden /><span className="wrap-anywhere">{option}</span>
        </Button>)}
      </div>
    </div>
  )
  return (
    <>
    {opened && (
      <div hidden={reviewing || fixReview != null}>
        <QuestionView open={opened} client={live} onOpenQuestion={setOpened} onBack={closeQuestion} onForbidden={onForbidden}
          onOpenFixes={reviewFixes} />
      </div>
    )}
    <div ref={face} hidden={!visible} data-testid="g1e-chat-face"
      onFocusCapture={(event) => {
        if (!reveal || !document.getElementById(workspaceId)?.contains(event.target)) return
        if (event.target.tagName === "H2") {
          preserve.current = event.relatedTarget instanceof HTMLElement ? event.relatedTarget : null
        } else {
          // Keep a focused editor mounted and visible if the dock becomes a sheet.
          setWorkspace(true)
        }
      }}
      style={{ gridTemplateColumns: columns.gridTemplateColumns }}
      className={cn(visible ? "grid" : "hidden", "h-[var(--chat-height)] min-w-0 grid-rows-[minmax(0,1fr)] text-primary")}>
      {history && <HistoryRail recent={recent} collapsed={columns.collapsed} toggle={columns.toggle}
        onPick={(id) => onOpenChat?.(id, currentChat())} />}
      <div className="mx-auto flex h-full min-h-0 w-full min-w-0 max-w-3xl flex-col gap-2 pb-[env(safe-area-inset-bottom)]"
        data-testid="g1e-chat-column">
        {/* At high zoom, wrap and scroll auxiliary controls before displacing the composer. */}
        <div className={first ? "contents" : "g1e-reading-space flex min-h-0 flex-1 flex-col gap-2 overflow-y-auto"}>
        {/* chat-3ak (the human's walk): New chat, and the chats it left, reachable again. */}
        {(!first || recent.length > 0) && (
          <div className="flex flex-wrap items-center justify-end gap-1" data-testid="g1e-chat-header">
            {hasWorkspace && <Button type="button" variant="secondary"
              className="mr-auto h-auto min-h-10 max-w-full flex-wrap justify-start gap-x-2 gap-y-1 whitespace-normal border-accent/50 bg-accent/5 px-3 text-left hover:border-accent hover:bg-accent/10 aria-expanded:bg-accent/10 motion-reduce:transition-none"
              onClick={() => panelOpen ? closeWorkspace() : setWorkspace(true)}
              aria-controls={workspaceId} aria-expanded={panelOpen} data-testid="g1e-chat-workspace-toggle">
              <span className="inline-flex items-center gap-2"><PanelIcon className="size-4 text-accent" aria-hidden />{toggleLabel}</span>
              <span aria-hidden className={cn(RADIUS.round, "size-2", problem ? "bg-danger" : unsaved ? "bg-warning" : "bg-accent")} />
              {summary && <span className={cn(TYPE.small, "font-normal text-secondary")}>{summary}</span>}
              {next && <span className={cn(TYPE.small, "border-l border-accent/30 pl-2", problem ? "text-danger-foreground" : "text-accent")}>{next}</span>}
            </Button>}
            {!history && recent.length > 0 && <RecentChats recent={recent} onPick={(id) => onOpenChat?.(id, currentChat())} />}
            {!first && onNewChat && (
              <Button size="sm" variant="ghost" disabled={state.busy} onClick={() => onNewChat(currentChat())} data-testid="g1e-chat-new">
                <Plus className="mr-1 h-3.5 w-3.5" aria-hidden />{NEW_CHAT_LABEL}
              </Button>
            )}
            <ConversationOutline questions={questions} />
          </div>
        )}
        {runId && !panelOpen && <div ref={setRunOutlet} className="min-w-0 wrap-anywhere" />}
        {notice && <div className={cn(TYPE.small, "text-secondary")} role="status" data-testid="g1e-chat-notice">{notice}
          {restore === "failed" && <Button size="sm" variant="ghost" onClick={() => {
            setNotice(null)
            setRestore("pending")
          }} data-testid="g1e-chat-restore-retry">Retry</Button>}
        </div>}
        {!first && <AnswerEditorProvider client={drafts} proposals={proposals}>
        <ConversationViewport content={state.items} jumpText={JUMP_TO_LATEST_TEXT} announce={announcement}
          pinId={latest && shownItems.indexOf(latest) >= historyLength ? latest.id : undefined}
          failureId={last?.role === "error" ? last.id : undefined}
          renderFooter={showChoices ? renderChoices : undefined}>
          {initial && draftActions.base && <p className={cn(TYPE.body, "mb-2 wrap-anywhere text-secondary")} role="status">
            {initial.entry.name} · Version {initial.entry.version}{" "}
            {!draftActions.base.unchanged ? "· Your changes are in the draft."
              : initial.entry.question ? "· Ask for a fresh answer before updating ground truth." : "· Type a question to add it to this benchmark."}
          </p>}
          {restoring && <p role="status" className={cn(TYPE.body, "text-secondary")}>Opening your chat…</p>}
          <WriteTranscript items={shownItems} interrupted={interrupted} latest={latest} onEdit={edit} onRetry={retry} busy={state.busy}
            progress={state.busy && awaiting ? state.status || "Thinking…" : null}
            renderToolCard={toolCard} renderToolError={toolError} />
          {/* chat-3ag: the live cards the panel started, at the end of the conversation; a conversation replays (SC-7). */}
          {draftId && startedLive.map((s) => s.draftId === draftId &&
            draft?.questions.some((q) => q.id === s.question.id && q.question === s.question.question) && (
            <div key={s.slot} className="mt-4">
              <LiveSlot slot={s.slot} register={registerLive}
                label={`${s.keepGrade ? ASK_AGAIN_LIVE_TEXT : TRY_LIVE_TEXT}: ${s.question.question}`}>
                <LiveConversation question={s.question.question} draftId={draftId} questionId={s.question.id} client={live}
                  draft={draftActions} runId={liveRunId} sessionId={s.sessionId} onStarted={onLiveStarted} onNote={note}
                  keepGrade={s.keepGrade} replay={isConversation(s.question) ? s.question.turns : undefined} onOpenSetup={onOpenSetup} />
              </LiveSlot>
            </div>
          ))}
        </ConversationViewport>
        </AnswerEditorProvider>}
        {csvReport && (csvReport.draftId ?? null) === draftId && <CsvReportLine report={csvReport} onReview={draftId ? () => {
          if (csvReport.error && !csvReport.canCorrect) reread()
          if (draft) reviewRows(draftActions.retryRead ? [] : csvReviewIds(csvReport, draft))
          else setWorkspace(true)
        } : undefined} />}
        </div>
        <ChatInput first={first} sending={state.busy} onSend={submit} onStop={stop} latest={latest} editRef={editRef}
          onBenchmark={!importing && !draftId && drafts.benchmarks && drafts.create ? openBenchmarkPicker : undefined}
          options={<AssistantModel value={model} onChange={setModel} busy={restoring || state.busy} locked={state.sessionId != null} />}
          csv={(toolbar) => <CsvButton toolbar={toolbar} first={first} client={drafts} draft={draft} draftId={draftId} name={DRAFT_NAME}
            onBusy={setImporting} disabled={restoring || draftActions.busy || (draftId != null && !draft)}
            onOpened={(d) => adopt(d, false)} onImported={(d) => adopt(d, true)} onReport={setCsvReport} />} />
      </div>
      {columns.grip && <ResizeGrip {...columns.grip} />}
      <Dialog title="Benchmark workspace" onClose={closeWorkspace} testId="g1e-chat-workspace" footer={null}
        workspace={{ id: workspaceId, open: panelOpen, modal: !wide && !reviewing, closeButton:
          <Button size="sm" variant="ghost" onClick={closeWorkspace} data-testid="g1e-chat-workspace-close">
            <X className="size-4" aria-hidden />{fixReview ? "Back to question" : wide ? "Collapse" : "Close"}
          </Button> }}>
      <SidePanel client={drafts} draftId={draftId} actions={draftActions} name={DRAFT_NAME} onOpenBenchmark={onOpenBenchmark}
        review={selected} onTarget={setTarget}
        draftView={
          <DraftView draftId={draftId} proposals={proposals} asked={asked} runId={runId} runOutlet={panelOpen ? null : runOutlet} onOpenRun={onOpenRun} actions={draftActions}
            review={selected}
            onRunEnded={onRunEnded} toolsSeen={drafts.toolsSeen} searchAssets={drafts.searchAssets} openLive={draftId ? openLive : undefined} bare />
        }
        onOpened={(d) => adopt(d, true)} onRetargeted={(d) => {
          reread()
          note({ kind: "draft_edited", draft_id: d.draft_id, revision: d.revision })  // The agent reads it again
        }}
        conversationRuns={conversationRuns} runId={panelRunId} onSelectRun={pickRun} sets={panelData} showFixes={showFixes}
        onBackToQuestion={backToQuestion}
        openPickerRef={pickerRef}
        // Keep the authoring workspace, but fetch the authorized queue anew on Back.
        fixes={(switcher) => !reviewing && (
          <ReviewReturn.Provider value={reviewReturn}>
            <Suspense fallback={<p role="status">Opening fixes…</p>}>
              <ChatPanelView selectedRunId={panelRunId} onSelectRun={pickRun} onOpenRun={onOpenRun} onNote={note} data={panelData}
                targetIds={source?.run_id === panelRunId ? fixReview?.ids : undefined} onBackToQuestion={backToQuestion}
                forbidden={forbidden} onForbidden={onForbidden} epoch={panelEpoch} switcher={switcher} />
            </Suspense>
          </ReviewReturn.Provider>
        )} />
      </Dialog>
    </div>
    </>
  )
}

/** chat-3ak: the chats New chat left, newest first, in the app's menu; picking one opens it again. */
function RecentChats({ recent, onPick }: { recent: readonly RecentChat[]; onPick: (sessionId: string) => void }) {
  const [open, setOpen] = useState(false)
  const close = useCallback(() => setOpen(false), [])
  return (
    <div className="relative">
      <Button size="sm" variant="ghost" aria-haspopup="listbox" aria-expanded={open} onClick={() => setOpen((o) => !o)}
        data-testid="g1e-chat-recent">
        {RECENT_CHATS_LABEL}<ChevronDown className="ml-1 h-3.5 w-3.5" aria-hidden />
      </Button>
      {open && (
        <div className="absolute right-0 top-full z-50 mt-1 w-80 max-w-[min(55vw,20rem)]">
          <ChoiceMenu label={RECENT_CHATS_LABEL} testId="g1e-chat-recent-menu" onClose={close}
            sections={[{ choices: recent.map((c) => ({ id: c.id, title: c.title, line: leftAtText(c.at) })) }]}
            onPick={(id) => { setOpen(false); onPick(id) }} />
        </div>
      )}
    </div>
  )
}
