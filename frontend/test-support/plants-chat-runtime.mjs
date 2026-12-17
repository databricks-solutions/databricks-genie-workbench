// Planted faults for contract f's frontend half (useAgentRounds, the rounds reducer) and the Chat face's shell,
// per mutation-checks.
//
//   node frontend/test-support/plants-chat-runtime.mjs <empty scratch folder>
//
// Copies the frontend sources, its test config into the folder (never the
// worktree), links node_modules, then runs the control, each plant alone and
// the control again, printing one row per run. Each plant must fail its named
// test on an assertion; the controls must pass.
import { execFileSync } from "node:child_process"
import { cpSync, existsSync, mkdirSync, readdirSync, readFileSync, symlinkSync, writeFileSync } from "node:fs"
import { dirname, join, resolve } from "node:path"
import { fileURLToPath } from "node:url"

const frontend = resolve(dirname(fileURLToPath(import.meta.url)), "..")
const out = process.argv[2]
if (!out) throw new Error("usage: plants-chat-runtime.mjs <empty scratch folder>")
if (existsSync(out) && readdirSync(out).length > 0) throw new Error(`${out} isn't empty`)

const copy = join(out, "frontend")
mkdirSync(copy, { recursive: true })
for (const path of ["src", "test-support", "package.json", "vitest.config.ts", "tsconfig.json", "tsconfig.app.json", "tsconfig.node.json"]) {
  cpSync(join(frontend, path), join(copy, path), { recursive: true })
}
symlinkSync(join(frontend, "node_modules"), join(copy, "node_modules"), "dir")

const HOOK = "src/components/agent-runtime/useAgentRounds.ts"
const ROUNDS = "src/components/agent-runtime/rounds.ts"
const CLIENT = "src/components/genie-one-eval/chat/draft-types.ts"
const MEMORY = "src/components/genie-one-eval/chat/session-memory.ts"
const STICK = "src/components/agent-runtime/useStickToBottom.ts"
const FACE = "src/components/genie-one-eval/chat/index.tsx"
const TRANSCRIPT = "src/components/genie-one-eval/chat/WriteTranscript.tsx"
const RECEIPT = "src/components/genie-one-eval/assistant/content/ActionReceipt.tsx"
const COMPOSER = "src/components/genie-one-eval/assistant/composer/Composer.tsx"
const PANE = "src/components/genie-one-eval/assistant/conversation/ConversationViewport.tsx"
const TURN = "src/components/genie-one-eval/assistant/conversation/ConversationTurn.tsx"
const ACTIVITY = "src/components/genie-one-eval/assistant/activity/ActivitySummary.tsx"
const PANEL = "src/components/genie-one-eval/chat/ChatPanel.tsx"
const DRAFTP = "src/components/genie-one-eval/chat/DraftPanel.tsx"
const UI = "src/components/agent-runtime/chat-ui/ChatUI.tsx"
const GROUP = "src/components/agent-runtime/chat-ui/transcript.ts"
const COPYW = "src/components/genie-one-eval/chat/chat-copy.ts"
const CREATE = "src/components/CreateAgentChat.tsx"
const USEDRAFT = "src/components/genie-one-eval/chat/useDraft.ts"
const ACTIONS = "src/components/genie-one-eval/chat/MessageActions.tsx"
const ACTION_OF = "src/components/genie-one-eval/chat/message-actions.ts"
const LIVE = "src/components/genie-one-eval/chat/LiveAnswerCard.tsx"
const LIVEK = "src/components/genie-one-eval/chat/live-ask.ts"
const JUDGE = "src/components/genie-one-eval/chat/AnswerJudging.tsx"
const RUNANS = "src/components/genie-one-eval/chat/RunAnswers.tsx"
const TESTS = [
  "src/components/genie-one-eval/chat/chat-copy.test.ts",
  "src/components/genie-one-eval/chat/live-ask.test.ts",
  "src/components/genie-one-eval/chat/LiveAnswerCard.test.tsx",
  "src/components/genie-one-eval/chat/message-actions.test.ts",
  "src/components/genie-one-eval/chat/tests/message-actions.test.ts",
  "src/components/genie-one-eval/assistant/content/ActionReceipt.test.tsx",
  "src/components/agent-runtime/chat-ui/chat-ui.test.tsx",
  "src/components/agent-runtime/create-chat.characterization.test.tsx",
  "src/components/agent-runtime/rounds.test.ts",
  "src/components/agent-runtime/useAgentRounds.test.tsx",
  "src/components/genie-one-eval/chat/ChatFace.test.tsx",
  "src/components/genie-one-eval/chat/ChatFace.w9.test.tsx",
  "src/components/genie-one-eval/assistant/composer/Composer.test.tsx",
  "src/components/genie-one-eval/assistant/conversation/ConversationViewport.test.tsx",
  "src/components/genie-one-eval/assistant/activity/ActivitySummary.test.tsx",
  "src/components/genie-one-eval/chat/ChatPanel.test.tsx",
  "src/components/genie-one-eval/chat/DraftPanel.test.tsx",
  "src/components/genie-one-eval/chat/draft-types.test.ts",
  "src/components/genie-one-eval/chat/session-memory.test.ts",
  "src/components/agent-runtime/useStickToBottom.test.tsx",
]

// [name, file, text to replace, replacement]
const PLANTS = [
  ["the continuation round is never opened", HOOK,
    'if (e.data.needs_continuation === true) openRef.current("")', 'if (e.data.needs_continuation === "never") openRef.current("")'],
  ["the reconnect count never grows: an unbounded reconnect loop", HOOK,
    "currentCount: reconnectsRef.current,", "currentCount: 0,"],
  ["an agent's own events never reach its panel", HOOK,
    "if (!RUNTIME_EVENTS.has(e.event)) onAgentEventRef.current?.(e)", ""],
  ["a second send while a turn is going", HOOK,
    "if (!text || busyRef.current) return", "if (!text) return"],
  ["the final message appended to the streamed text, not replacing it", ROUNDS,
    "{ ...last, text: t, open: false }", "{ ...last, text: last.text + t, open: false }"],
  ["H2: the face's default turn isn't api.ts's", FACE,
    "function ChatSessionFace({ stream = chatTurn,", "function ChatSessionFace({ stream = (() => () => {}) as AgentStream,"],
  ["H2: the face's notes dropped on the way to api.ts", FACE,
    "streamGenieOneEvalChatTurn({ ...body, notes: body.notes as ChatNote[] }, handlers)", "streamGenieOneEvalChatTurn({ ...body, notes: [] }, handlers)"],
  ["H2: an edit sent without the revision it read", CLIENT,
    "editQuestionSetDraft(draftId, { revision, edits })", "editQuestionSetDraft(draftId, { revision: 1, edits })"],
  ["H2: a run started on something other than the saved ref", CLIENT,
    "question_set_ref: questionSetRef,", 'question_set_ref: "",'],
  ["N2: every citation listed as a source", DRAFTP,
    "if (namesASource(c) && !out.includes(c.label))", "if (!out.includes(c.label))"],
  ["N2: a question's expected sources not shown", DRAFTP,
    "{!!item.expected_sources?.length && (", "{false && ("],
  ["Chat 2: a retest from the list never told to the chat", PANEL,
    '    onNote?.({ kind: "retest_started" })\n', ""],
  ["H2: a run just started never read into the list", PANEL,
    "    refresh()\n  }, [loading, selectedRunId, held, refresh])", "  }, [loading, selectedRunId, held, refresh])"],
  ["Request l: a fix marked applied never told to the chat", PANEL,
    'onNote?.({ kind: "fix_marked_applied", recommendation_id: rec.recommendation_id })', "void rec"],
  ["Return: a new session never remembered", FACE,
    "rememberChatSession(storage(), me, state.sessionId)", "void state.sessionId"],
  ["Return: an ended session kept, so every mount fails again", FACE,
    "        forgetChatSession(storage(), me)\n", ""],
  ["Return: the remembered session's draft not shown", FACE,
    "        setDraftId(s.draft_id)\n", ""],
  ["Return: a resume over a chat already going", HOOK,
    "    if (sessionRef.current != null || busyRef.current) return\n", ""],
  ["Return: one user's session read for another", MEMORY,
    "  return `${CHAT_SESSION_KEY_PREFIX}${email.trim().toLowerCase()}`", "  return CHAT_SESSION_KEY_PREFIX"],
  ["5.2: a run's personas never named in the panel", DRAFTP,
    "const personas = (detail?.run.personas ?? []).map((p) => p.name)", "const personas = []"],
  ["Walk: a save refusal shown as the fact refusal", USEDRAFT,
    '  if (status === 422) return step === "save" ? SAVE_REFUSED_TEXT : FACT_REFUSED_TEXT', "  if (status === 422) return FACT_REFUSED_TEXT"],
  ["Walk: a save that failed upstream reads as trouble", USEDRAFT,
    'if (step === "save" && saveMayHaveFinished(status)) return SAVE_TIMED_OUT_TEXT',
    'if (step === "save" && saveMayHaveFinished(status)) return status === 502 ? DRAFT_TROUBLE_TEXT : SAVE_TIMED_OUT_TEXT'],
  ["Walk: missing grants shown as a plain refusal", USEDRAFT,
    "    if (missingGrantsFrom(err) != null) return RUN_GRANTS_TEXT\n", ""],
  ["Walk: a refused run re-reads the draft as if it changed", USEDRAFT,
    'if (step !== "run" && (status === 409 || saveMayHaveFinished(status))) await reload()',
    'if (status === 409 || (step !== "run" && saveMayHaveFinished(status))) await reload()'],
  ["Walk: a failed run's reason never shown", DRAFTP,
    "runErrorWords(detail?.error ?? terminal?.error ?? null)", "runErrorWords(null)"],
  ["Walk: many questions in a region the keyboard can't reach", DRAFTP,
    "tabIndex={0} aria-label={listLabel(", "aria-label={listLabel("],
  ["Walk: Confirm buttons all named alike", DRAFTP,
    "aria-label={confirmLabel(proposal, question.question)} ", ""],
  ["CW1: new messages never followed", STICK,
    "      if (pinnedRef.current) el.scrollTop = el.scrollHeight\n", ""],
  ["CW1: a reader who scrolled up is pulled back down", STICK,
    "    pinnedRef.current = next\n    setPinned(next)\n", "    void next\n"],
  ["CW1: the jump to the latest leaves the reader where they were", STICK,
    "    el.scrollTop = evalMode ? el.scrollHeight - el.clientHeight : el.scrollHeight\n", ""],
  ["CW1: the stream grows with the page again", PANE,
    "min-h-0 flex-1 overflow-y-auto", "min-h-0 flex-1"],
  ["CW1: no jump to the latest is offered", PANE,
    'position === "away" && (', 'false && ('],
  ["Write: a new question is never positioned", PANE,
    "      log.scrollTop = target\n", ""],
  ["Write: the reserve counts as unread", PANE,
    "const remaining = log.scrollHeight - reserve.current!.offsetHeight", "const remaining = log.scrollHeight"],
  ["Write: selected text moves with late layout", PANE,
    "log.scrollTop += previous.block.getBoundingClientRect().top - top - previous.top", "void previous"],
  ["C3W6: a recorded verdict never told to the chat", JUDGE,
    '      onNote?.({ kind: "verdict_recorded"', '      if (false) onNote?.({ kind: "verdict_recorded"'],
  ["C3W6: a repeated verdict told as if new", JUDGE,
    '      if (!r.recorded) return\n      onNote?.({ kind: "verdict_recorded", observation_ref: observationRef, verdict: r.verdict })',
    '      onNote?.({ kind: "verdict_recorded", observation_ref: observationRef, verdict: r.verdict })\n      if (!r.recorded) return'],
  ["C3W6: the user's own verdict never read back", JUDGE,
    "    if (!readBack || seedVerdict !== undefined || written !== undefined) return\n", "    return\n"],
  ["C3W6: every ask's verdict lands on the first", LIVEK,
    "  return `${runId}:${questionId}:${repeat}`", "  return `${runId}:${questionId}:1`"],
  ["C3W6: a running run's answers offered to judge", ACTION_OF,
    " || !isTerminalStatus(result.status as EvalRunStatus)", ""],
  ["C3W6: the run's answers never shown", RUNANS,
    "{q.repeats.map((r) => {", "{false && q.repeats.map((r) => {"],
  ["s: a sources fix never told to the chat", USEDRAFT,
    '    if (patch.expected_sources) onNote({ kind: "sources_corrected"', '    if (false) onNote({ kind: "sources_corrected"'],
  ["s: a run's end told as run_started, not run_finished", FACE,
    '      note({ kind: "run_finished", run_id: id, status })', '      note({ kind: "run_started", run_id: id })'],
  ["C3W2: a button's note waits for the user's next message", FACE,
    "    tell(n, { now: true })\n", '    tell(n, { now: n.kind === "draft_saved" || n.kind === "run_started" })\n'],
  ["C3W2: a note told mid-turn never opens its own turn", HOOK,
    "          else if (nowWaitingRef.current && notesRef.current.length > 0) {", "          else if (false) {"],
  ["C3W1: the panel never tells the chat the run ended", DRAFTP,
    "    onRunEnded?.(runId, last.status)\n", ""],
  ["C3W1: the face drops the run's end", FACE,
    '    if (status === "succeeded" || status === "partial" || status === "failed" || status === "cancelled") {', "    if (false) {"],
  ["C3W5: no job run link", DRAFTP,
    "{jobUrl && <Suspense", "{false && <Suspense"],
  ["CD2: the sources step without its count", COPYW,
    "const n = len(changedQuestion(r, item.args)?.expected_sources)", "const n = null"],
  ["RW7: no reader, so every return starts a new chat", MEMORY,
    "= { read: (sessionId) => getGenieOneEvalChatSession(sessionId) }", "= null"],
  ["RW7: the session's saved version not carried back", FACE,
    "setRestoredSaved({ draftId: s.draft_id, saved: s.saved })", "void s.saved"],
  ["RW7: the draft's actions ignore the restored version", USEDRAFT,
    "savedHere ?? (draftId && restored ?", "savedHere ?? (false ?"],
  ["RW1: Copy without its tooltip", UI,
    "aria-label={copied ? COPIED_LABEL : COPY_LABEL} title={COPY_TEXT}", "aria-label={copied ? COPIED_LABEL : COPY_LABEL}"],
  ["RW1: Copy always shown, not on hover or focus", UI,
    "text-muted opacity-0 transition-opacity", "text-muted transition-opacity"],
  ["RW2: a step without what it found", UI,
    'summary={state === "done" ? toolSummary?.(step) : null}', "summary={null}"],
  ["RW2: an opened step without its input", UI,
    "        {step.args && Object.keys(step.args).length > 0 && <ToolJson label={INPUT_LABEL} value={step.args} />}\n", ""],
  ["RW2: a refused step marked done", UI,
    '"error" in (s.result as object) ? "error" : "done"', 'false ? "error" : "done"'],
  ["RW2: a step's summary counting the wrong thing", COPYW,
    '    case "list_runs": { const n = len(r.runs);', '    case "list_runs": { const n = len(r.questions);'],
  ["RW2: Create's shared row never running", CREATE,
    'state={!isDone ? "running" : hasError ? "error" : "done"}', 'state={"done"}'],
  ["CW4: a tool named by its code in the round's line", COPYW,
    '  return TOOL_WORDS[tool] ?? "A step"', "  return tool"],
  ["CW4: the user's and the assistant's messages alike", UI,
    'className="flex justify-end" role="article" aria-label={YOU_LABEL}', 'className="flex justify-end" role="article" aria-label={ASSISTANT_LABEL}'],
  ["CW5: Shift+Enter sends", UI,
    'if (e.key === "Enter" && !e.shiftKey && !e.nativeEvent.isComposing) {', 'if (e.key === "Enter" && !e.nativeEvent.isComposing) {'],
  ["CW5: no Stop while the agent writes", UI,
    "        {streaming ? (\n", "        {false ? (\n"],
  ["CW5: Copy copies nothing", UI,
    "void navigator.clipboard?.writeText(text)", 'void navigator.clipboard?.writeText("")'],
  ["CW5: every error offers Retry", UI,
    "onRetry={i === lastError && canRetry(e.item) ? onRetry : undefined}", "onRetry={onRetry}"],
  ["CW5: retry repeats the user's line", HOOK,
    "    setState((s) => ({ ...withoutErrorsSinceLastUser(s), busy: true }))\n", "    setState((s) => ({ ...addUser(s, turn.message), busy: true }))\n"],
  ["CW5: retry during a turn", HOOK,
    "    if (!turn || busyRef.current) return\n", "    if (!turn) return\n"],
  ["CW5: Create's composer sends nothing", CREATE,
    "          onSend={(text) => sendMessage(text)}\n", "          onSend={() => {}}\n"],
  ["CW5: Create's Stop doesn't abort", CREATE,
    "          onStop={handleStop}\n", "          onStop={() => {}}\n"],
  ["CW5: Create's suggestions don't send", CREATE,
    "              onPick={(q) => sendMessage(q)}\n", "              onPick={() => {}}\n"],
  ["CW5: Create's interactive elements dropped from its replies", CREATE,
    "          {msg.ui_elements && msg.ui_elements.length > 0 && renderUIElements(msg.id, msg.ui_elements)}\n        </AssistantMessage>",
    "        </AssistantMessage>"],
  ["CW6: the choices shown as a step too", COPYW,
    "  if (NOT_STEPS.has(tool)) return null\n", ""],
  ["CW4: a step the face leaves out still shows", UI,
    '|| toolLabel(i.tool ?? "") !== null', "|| true"],
  ["CW5: the composer collapses below a line", UI,
    "block max-h-40 min-h-10 w-full", "block max-h-40 w-full"],
  ["CW6: the agent's choices never shown", FACE,
    "      setChoices(Array.isArray(offered) ? offered.filter((o): o is string => typeof o === \"string\") : [])\n", ""],
  ["CW6: the choices shown while the turn is going", FACE,
    "const showChoices = !state.busy && choices.length > 0", "const showChoices = choices.length > 0"],
  ["CW6: the choices stay after the user answers", FACE,
    "    setChoices([])\n    send(text)\n", "    send(text)\n"],
  ["CW6: a chip doesn't send its words", FACE,
    "onClick={() => submit(option)}", "onClick={() => {}}"],
  ["Write: an edit points to the first question rather than the confirmed row", RECEIPT,
    "onClick={() => review(ids)}", "onClick={() => review([draft.questions[0].id])}"],
  ["Write: a stale change event gets a comparison", FACE,
    "revision={change.revision}", "revision={draft?.revision}"],
  ["CW5: the face's Stop does nothing", FACE,
    "onSend={submit} onStop={stop}", "onSend={submit} onStop={() => {}}"],
  ["Write: the assistant waits for acknowledgement before showing progress", FACE,
    'state.status || "Thinking…"', "state.status"],
  ["Write: Enter sends even on touch", COMPOSER,
    "if (!finePointer() || (!canSend && !event.repeat)) return", "if (!canSend && !event.repeat) return"],
  ["Write: Shift+Enter sends", COMPOSER,
    "|| event.shiftKey || event.ctrlKey", "|| event.ctrlKey"],
  ["Write: a second click activates Stop", COMPOSER,
    "if (event.detail <= 1) activate()", "activate()"],
  ["Write: the composer collapses below a line", COMPOSER,
    "block min-h-10 w-full", "block w-full"],
  ["Write: Copy copies nothing", TURN,
    "await navigator.clipboard.writeText(text)", 'await navigator.clipboard.writeText("")'],
  ["Write: an activity step omits its summary", ACTIVITY,
    "{summary && <span>· {summary}</span>}", ""],
  ["Write: every error offers Retry", TRANSCRIPT,
    "!busy && index === entries.length - 1 && entry.item.retryable !== false", "!busy"],
  ["H2: a linked run never polled", DRAFTP,
    "useRunProgress(runId, running,", "useRunProgress(runId, false,"],
  ["H2: a run's end never re-reads its answers", DRAFTP,
    "  }, [runId, setLinked, terminal, attempt])", "  }, [runId, setLinked, attempt])"],
  ["H2: the linked run never opens in Screens", DRAFTP,
    "onClick={() => onOpenRun(runId)}", "onClick={() => {}}"],
  ["Chat 2: every event never reaches onEvent", HOOK,
    "        onEventRef.current?.(e)\n", ""],
  ["Chat 2: the panel doesn't follow the run the agent reads", FACE,
    'if (RUN_TOOLS.has(String(d.tool)) && typeof args.run_id === "string") setRunId(args.run_id)', ""],
  ["Chat 2: a fix's questions open the run without their filter", PANEL,
    "onOpenRun(runId, filter ? { filter } : undefined)", "onOpenRun(runId)"],
  ["Chat 2: a run the list no longer holds shown as the newest", PANEL,
    "data.runs.find((r) => r.run_id === selectedRunId) ?? null", "data.runs.find((r) => r.run_id === selectedRunId) ?? data.runs[0] ?? null"],
  ["Chat 2: opening questions with no way to Screens does nothing", PANEL,
    "      setNote(OPEN_IN_SCREENS_TEXT)\n", ""],
  ["H2: a fact confirmed at a revision the panel didn't read", USEDRAFT,
    "client.edit(d.draft_id, d.revision,", "client.edit(d.draft_id, d.revision + 1,"],
  ["H2: a stale revision not re-read", USEDRAFT,
    'if (step !== "run" && (status === 409 || saveMayHaveFinished(status))) await reload()',
    'if (step !== "run" && saveMayHaveFinished(status)) await reload()'],
  ["H2: Run offered without a saved version reference", ACTIONS,
    "!action.questionSetRef || (d.saved &&", "false || (d.saved &&"],
  ["H2: notes told twice", HOOK,
    "    const notes = takeNotes()\n    lastTurnRef.current = { message: text, notes }",
    "    const notes = takeNotes()\n    notesRef.current = [...notes, ...notesRef.current]\n    lastTurnRef.current = { message: text, notes }"],
  ["C3W2: a note that opened its own turn is told again", HOOK,
    "            const notes = takeNotes()\n", "            const notes = takeNotes()\n            notesRef.current = [...notes, ...notesRef.current]\n"],
  ["H2: a note sent at once mid-turn", HOOK,
    "    if (!options?.now || busyRef.current) return\n", "    if (!options?.now) return\n"],
  ["CH5: a step's result never kept, so no card can read it", ROUNDS,
    "items[at] = { ...items[at], result: d.result, open: false }", "items[at] = { ...items[at], open: false }"],
  ["CH5: a card shown as a step", UI,
    "groupTranscript(shown, (i) => cards.has(i.id),", "groupTranscript(shown, () => false,"],
  ["Write: a card shown as a step", TRANSCRIPT,
    "groupTranscript(shown, (item) => cards.has(item.id), true)", "groupTranscript(shown, () => false, true)"],
  ["CH5: a step still running offers its button", ACTION_OF,
    '  if (item.role !== "tool" || item.open) return null', '  if (item.role !== "tool") return null'],
  ["CH5: a fix's button without its fix offered", ACTION_OF,
    '(offered.action === "mark_applied" || offered.action === "retest") && fixId)', '(offered.action === "mark_applied" || offered.action === "retest"))'],
  ["CH5: the face shows no cards", FACE,
    " renderToolCard={toolCard} ", " renderToolCard={() => null} "],
  ["CH5: the message's Save isn't the panel's", ACTIONS,
    "const ok = saving ? await d.save() :", "const ok = saving ? false :"],
  ["CH5: the message's Run ignores the version the agent named", ACTIONS,
    "await d.run(action.questionSetRef, askingGroup)", "await d.run(d.saved?.ref, askingGroup)"],
  ["CH5: a refused Run says nothing in the message", ACTIONS,
    "      {refused && d.problem && <Said text={d.problem} alert />}\n", ""],
  ["CH5: the message's Open in Screens does nothing", ACTIONS,
    "onClick={() => (ctx.onOpenRun ? ctx.onOpenRun(runId) : setNote(true))}", "onClick={() => setNote(true)}"],
  ["CH5: Mark applied reaches only the fix named, not its card's members", ACTIONS,
    "      for (const m of members) applied.push(", "      for (const m of members.slice(0, 1)) applied.push("],
  ["CH5: a message's Mark applied never told to the chat", ACTIONS,
    '      for (const rec of applied) onNote({ kind: "fix_marked_applied", recommendation_id: rec.recommendation_id })\n', ""],
  ["CH5: the panel's list never reads again after a message's button", ACTIONS,
    "      onFixesChanged()\n    } catch", "    } catch"],
  ["CH5: a fix that moved on still offers its button", ACTIONS,
    "if (!CAN[action].has(state))", "if (false)"],
  ["CH5: a message's retest never told to the chat", ACTIONS,
    '            onNote({ kind: "retest_started", run_id: startedId })\n', ""],
  ["CH2: the final answer appended, not replaced", LIVEK,
    "      return { ...state, answer: e.data.text }", '      return { ...state, answer: (state.answer ?? "") + e.data.text }'],
  ["CH2: a commentary item appended, not replaced", LIVEK,
    "      commentary[i] = e.data.text", '      commentary[i] = (commentary[i] ?? "") + e.data.text'],
  ["CH2: a citation counted twice", LIVEK,
    "      if (state.citations.some((c) => c.kind === e.data.kind && c.ref === e.data.ref)) return state\n", ""],
  ["CH2: a citation that names no source shown as one", LIVEK,
    "  return state.citations.filter((c) => c.names_a_source)", "  return state.citations"],
  ["CH2: events after the end still count", LIVEK,
    "  if (ENDED.has(state.phase)) return state  //", "  if (false) return state  //"],
  ["CH2: an error's code shown, not its message", LIVEK,
    '      return { ...state, phase: "error", error: e.data.message }', '      return { ...state, phase: "error", error: e.data.code }'],
  ["CH2: a dashboard or web page offered as an expected source", LIVEK,
    "  return DRAFT_SOURCE_KINDS.has(c.kind) ?", "  return true ?"],
  ["CH2: a dropped stream left asking", LIVE,
    "          setAnswer((s) => droppedLiveAsk(s, refused, question))", "          if (refused) setAnswer((s) => droppedLiveAsk(s, refused, question))"],
  ["C2r: no word before the first ask that Genie One answers as the user", LIVE,
    "{LIVE_FIRST_ASK_TEXT}</p>", "</p>"],
  ["C2r: a possibly influenced answer not said", LIVE,
    "      {answer.started?.contamination.possibly && (", "      {false && ("],
  ["CH2: the session's run not handed up", LIVE,
    "            startedRef.current?.(e.data)\n", ""],
  ["CH2: a later ask not naming the session's run", LIVE,
    "...(runId && !fresh ? { run_id: runId } : {}), ", ""],
  ["CH2: an incomplete answer not said", LIVE,
    '      {answer.status === "incomplete" && <p', "      {false && <p"],
  ["CH4: the verdict buttons before the answer is done", LIVE,
    'const ref = answer.phase === "done" ? answer.started?.observation_ref : null', "const ref = answer.started?.observation_ref"],
  ["CH4: a verdict recorded on another ask", JUDGE,
    "client.verdict(observationRef, { verdict: v })", 'client.verdict("", { verdict: v })'],
  ["CH4: a repeated verdict said to be recorded", JUDGE,
    "verdictText(r.verdict, r.recorded)", "verdictText(r.verdict, true)"],
  ["CH4: a fact saved untrimmed", JUDGE,
    "  const fact = value.trim()", "  const fact = value"],
  ["CH4: a fixed fact never told to the chat", USEDRAFT,
    '    if (patch.expected_facts) onNote({ kind: "fact_confirmed", draft_id: d.draft_id, question_id: questionId })\n', ""],
  ["Wire: the face's live ask isn't api.ts's", LIVEK,
    "  stream: (body, handlers) => streamGenieOneEvalLiveAsk(body, handlers),", "  stream: () => () => {},"],
  ["Wire: the verdict isn't api.ts's", LIVEK,
    "  verdict: (ref, body) => recordGenieOneEvalVerdict(ref, body),",
    '  verdict: async (ref, body) => ({ ref, verdict: body.verdict, recorded: true, trace_id: "" }),'],
  ["Wire: the final answer's handler drops it", LIVEK,
    '    onFinalAnswer: (data) => onEvent({ event: "final_answer", data }),', "    onFinalAnswer: () => {},"],
  ["Wire: the session's interactive run not kept", FACE,
    "(s: LiveAskStarted) => setLiveRunId(s.run_id)", "(s: LiveAskStarted) => void s"],
  ["Wire: offer_try shown as a step, not the card", ACTION_OF,
    'if (item.tool === "offer_try" || item.tool === "add_questions") {', 'if (item.tool === "add_questions") {'],
  ["Wire: MLflow's refusal (502) said as a plain failure", JUDGE,
    "        : status === 502 ? VERDICT_NOT_WRITTEN_TEXT : VERDICT_FAILED_TEXT", "        : VERDICT_FAILED_TEXT"],
  ["CH5: a fix note never re-reads a message's fix", FACE,
    '    if (n.kind === "fix_marked_applied" || n.kind === "retest_started") setFixesRead((k) => k + 1)\n', ""],
]

function run() {
  try {
    execFileSync("npx", ["vitest", "run", ...TESTS], { cwd: copy, stdio: "pipe", encoding: "utf8" })
    return { passed: true, line: "" }
  } catch (error) {
    const text = `${error.stdout ?? ""}${error.stderr ?? ""}`
    const failed = text.match(/^ *(?:×|FAIL) .*$/m)?.[0]?.trim() ?? "(no failing test line)"
    const assertion = /AssertionError|expected .* to (?:be|equal|contain)|toBe|toEqual/.test(text)
    const caught = text.match(/^AssertionError.*$/m)?.[0]?.trim() ?? ""
    return { passed: false, line: `${failed}${assertion ? "" : " [NOT an assertion failure]"}${caught ? ` | ${caught}` : ""}` }
  }
}

const rows = []
const control = (label) => {
  const r = run()
  rows.push([label, r.passed ? "pass (expected)" : `FAIL ${r.line}`])
}
control("control before")
for (const [name, file, from, to] of PLANTS) {
  const path = join(copy, file)
  const original = readFileSync(path, "utf8")
  if (!original.includes(from)) {
    rows.push([name, "PLANT TEXT NOT FOUND: retarget it"])
    continue
  }
  writeFileSync(path, original.replace(from, to))
  const r = run()
  writeFileSync(path, original)
  rows.push([name, r.passed ? "NOT CAUGHT" : `caught: ${r.line}`])
}
control("control after")

for (const [name, result] of rows) console.log(`| ${name} | ${result} |`)
const bad = rows.filter(([, r]) => r.startsWith("NOT CAUGHT") || r.startsWith("PLANT") || r.startsWith("FAIL") || r.includes("[NOT"))
console.log(bad.length === 0 ? "plants: all caught, controls pass" : `plants: ${bad.length} problem rows`)
process.exitCode = bad.length === 0 ? 0 : 1
