/**
 * The chat's notebook. Each question with its draft state, expandable expectations and the linked
 * run's judgement; the facts the agent proposed, each confirmed by the user
 * (C3r); and the Save and Run buttons, which only the user presses. Every button calls a REST
 * route through the DraftClient (api 1.86's draft routes, and POST /runs) and then tells the chat in a note.
 * The draft is re-read whenever the chat changes it; a stale revision is re-read, never overwritten. A linked run is
 * polled with Screens' poller (useRunProgress) while it runs, its status in the runs table's words; when it ends its
 * answers are read again, and it opens in Screens on its own page.
 */
import { lazy, memo, Suspense, useCallback, useEffect, useMemo, useRef, useState, type ReactNode } from "react"
import { createPortal } from "react-dom"
import { Button } from "@/components/ui/button"
import { StatusPill } from "@/components/genie-one-eval/v2/shell/visual"
import { useRunProgress } from "@/hooks/useRunProgress"
import { RADIUS, TYPE } from "@/components/genie-one-eval/v2/shell/visual-tokens"
import { getAskingGroupChoice, getGenieOneEvalRun } from "@/lib/api"
import { isTerminalStatus, namesASource } from "@/lib/genie-one-eval"
import { runErrorWords } from "@/lib/genie-one-eval-progress"
import { ANSWER_STATE_DISPLAY, PERSONA_EXPECT_WORDS, answerStateOf } from "@/lib/genie-one-eval-questions"
import { RUN_STATUS_DISPLAY } from "@/lib/genie-one-eval-v2"
import { cn } from "@/lib/utils"
import type { ChatNote, DraftQuestion, DraftTool, EvalRunStatus, QuestionResult, RunDetail, RunProgress } from "@/types"
import type { OpenRun } from "./ChatPanel"
import { AskingGroupLine } from "../AskingGroupLine"
import { RERUN_MIN_GRADED, type DraftClient } from "./draft-types"
import { unpublishedBase, useDraft, type DraftActions } from "./useDraft"
import { ToolsLine, ToolsRow } from "./ToolsEditor"
import { ExpectedPicker } from "./ExpectedPicker"
import { NarrowRequirements } from "./NarrowRequirements"
import { LazyMarkdown } from "@/components/agent-runtime/chat-ui/LazyMarkdown"
import { keptAnswerBody } from "./kept-answer"
import { FIELD_FOCUS } from "./field-focus"
import { excludedFromSave, isConversation, isGraded, liveModeFor, needsValue, turnGradeOf } from "./conversation"
import {
  ASKED_RUN_TEXT, ASKED_SAVE_TEXT, DRAFT_EMPTY_TEXT, NEEDS_FACTS_TEXT, runStoppedText, savedVersionText,
  GOAL_LABEL, conversationText, turnToolsText, OPEN_RUN_TEXT, EXPECTED_ANSWER_LABEL, BENCHMARK_NAME_LABEL, BENCHMARK_NAME_PLACEHOLDER,
  OPEN_BENCHMARK_TEXT, PERSONAS_LABEL, personaOverridesText, gradedWord, TRY_LIVE_TEXT, ASK_AGAIN_LIVE_HELP,
  ASK_AGAIN_LIVE_TEXT, rerunHelpText, rerunLineText, citedText, confirmLabel, EXPECTED_SOURCES_LABEL, sourceName,
  factsText, gradedText, listLabel, personasText, heldFactsText, FIX_FACTS_HELP,
  CONFIRMING_FACT_TEXT, FINISHING_REVIEWS_TEXT, SAVING_BENCHMARK_TEXT, SAVING_CORRECTION_TEXT,
} from "./chat-copy"

/** chat-3y: the job run's link loads with the run's progress line, not with the chat's first screen. */
const JobRunLink = lazy(() => import("@/components/genie-one-eval/v2/benchmark/GenerateBand").then((m) => ({ default: m.JobRunLink })))

export interface DraftPanelProps {
  /** The REST calls (apiDraftClient). */
  client: DraftClient
  draftId: string | null
  /** Bumped on each draft_changed: re-read. */
  changed: number
  /** Facts the agent proposed, by question (its propose_facts calls). */
  proposals: Readonly<Record<string, readonly string[]>>
  /** The button the chat last asked for (its confirm event). */
  asked: "save" | "run" | null
  /** The run linked to the chat, whose answers show on the questions. */
  runId: string | null
  /** When collapsed, display the same poller's status in Chat. */
  runOutlet?: HTMLElement | null
  onNote: (note: ChatNote) => void
  onRun: (runId: string) => void
  /** Screens' opener (the page's onOpenRun); absent, the run has no Open in Screens. */
  onOpenRun?: OpenRun
  /** C3W1: the linked run reached a final status while the panel followed it; the face tells the chat (run_finished). */
  onRunEnded?: (runId: string, status: EvalRunStatus) => void
  /** chat-3w: opens a saved benchmark at a version, in the Benchmarks view; absent, no link. */
  onOpenBenchmark?: (benchmarkId: string, version?: number) => void
}

/** A question's expected answer as the person read it (keptAnswerBody), in the panel's small type. */
function KeptAnswer({ text }: { text: string }) {
  return (
    <div className={cn(TYPE.small, "text-secondary")} data-testid="g1e-chat-draft-expected-answer">
      <span className="font-medium">{EXPECTED_ANSWER_LABEL}</span>
      <LazyMarkdown text={keptAnswerBody(text)} className={cn(TYPE.small, "text-secondary")} />
    </div>
  )
}

/** The named sources Genie One cited, once each across repeats. */
function citedLabels(result: QuestionResult): string[] {
  const out: string[] = []
  for (const r of result.repeats) {
    for (const c of r.citations ?? []) if (namesASource(c) && !out.includes(c.label)) out.push(c.label)
  }
  return out
}

function Expectations({ item, tools = true }: { tools?: boolean; item: {
  expected_answer?: string | null
  expected_facts?: string[] | null
  expected_sources?: DraftQuestion["expected_sources"] | null
  expected_tools?: DraftQuestion["expected_tools"]
} }) {
  return <>
    {item.expected_answer && <KeptAnswer text={item.expected_answer} />}
    {!!item.expected_facts?.length && <p className={cn(TYPE.small, "text-secondary")}>{heldFactsText(item.expected_facts)}</p>}
    {!!item.expected_sources?.length && (
      <p className={cn(TYPE.small, "text-secondary")} data-testid="g1e-chat-draft-expected">
        {EXPECTED_SOURCES_LABEL}{" "}
        {item.expected_sources.map((src, i) => (
          <span key={`${src.kind}:${src.ref}`}>
            {i > 0 && ", "}
            <span title={src.name ? src.ref : undefined} data-testid="g1e-chat-draft-expected-source">{sourceName(src)}</span>
          </span>
        ))}
      </p>
    )}
    {tools && <ToolsLine tools={item.expected_tools ?? []} />}
  </>
}

/** Load Markdown and the picker only on review. Once opened, keep edits mounted through collapse. */
function Review({ question, children }: { question: string; children: ReactNode }) {
  const [visited, setVisited] = useState(false)
  return (
    <details className="space-y-2" onToggle={(e) => { if (e.currentTarget.open) setVisited(true) }}>
      <summary className={cn(TYPE.small, "cursor-pointer text-accent", FIELD_FOCUS)}
        aria-label={`Review expectations: ${question}`}>Review expectations</summary>
      {visited && children}
    </details>
  )
}

function DraftFacts({ question, actions, proposals, missing }: {
  question: DraftQuestion; actions: DraftActions; proposals: string[]; missing: boolean
}) {
  const [value, setValue] = useState<string | null>(null)
  const [pending, setPending] = useState<{ proposal?: string } | null>(null)
  const [done, setDone] = useState<boolean | null>(null)
  const submitting = useRef(false)
  const fact = value?.trim()
  const confirm = async (proposal?: string) => {
    const next = proposal ?? fact
    if (!next || actions.busy || submitting.current) return
    submitting.current = true
    setDone(null)
    setPending({ proposal })
    const ok = await actions.confirmFact(question.id, next)
    submitting.current = false
    setPending(null)
    setDone(ok)
    if (ok) setValue(null)
  }
  if (!missing && !proposals.length && !pending && done == null) return null
  const busy = actions.busy || !!pending
  return <>
    {missing && (value == null ? (
      <Button variant="ghost" size="sm" onClick={() => setValue("")} data-testid="g1e-chat-draft-add-value"
        aria-label={`Add the correct value: ${question.question}`}>Add the correct value</Button>
    ) : (
      <form className={cn(TYPE.small, "space-y-1 text-secondary")} onSubmit={(e) => { e.preventDefault(); void confirm() }}>
        <label className="block space-y-1">
          <span>{FIX_FACTS_HELP}</span>
          <input autoFocus value={value} disabled={busy} onChange={(e) => setValue(e.target.value)}
            data-testid="g1e-chat-draft-value" className={cn("block w-full border border-default bg-surface px-2 py-1 text-primary", FIELD_FOCUS, RADIUS.control)} />
        </label>
        <Button type="submit" size="sm" variant="outline" disabled={!fact || busy} aria-busy={(pending && !pending.proposal) || undefined}
          data-testid="g1e-chat-draft-confirm-value">Confirm</Button>
        <Button type="button" size="sm" variant="ghost" disabled={busy} onClick={() => setValue(null)}>Cancel</Button>
      </form>
    ))}
    {proposals.map((proposal) => (
      <p key={proposal} className="flex flex-wrap items-center gap-2">
        <span className={cn(TYPE.small, "text-secondary")}>Proposed fact: {proposal}</span>
        <Button size="sm" variant="outline" disabled={busy} aria-busy={pending?.proposal === proposal || undefined}
          onClick={() => void confirm(proposal)} aria-label={confirmLabel(proposal, question.question)} data-testid="g1e-chat-fact-confirm">Confirm</Button>
      </p>
    ))}
    <p className={cn(TYPE.small, "text-secondary empty:m-0")} role="status">
      {pending ? pending.proposal ? CONFIRMING_FACT_TEXT : SAVING_CORRECTION_TEXT : done && "Updated in your draft."}
    </p>
    {done === false && actions.problemAt === `fact:${question.id}` && <DraftProblem actions={actions} />}
  </>
}

function ConversationExpectations({ question, busy = false, onSaveTurnTools }: {
  question: DraftQuestion
  busy?: boolean
  /** api 1.230: saves one turn's expected tools (the whole list); absent when they can't be edited. */
  onSaveTurnTools?: (turn: number, tools: DraftTool[]) => void
}) {
  return (
    <div className="space-y-1.5" data-testid="g1e-chat-draft-conversation">
      {question.goal && <p className={cn(TYPE.small, "text-secondary")} data-testid="g1e-chat-draft-goal">{GOAL_LABEL} {question.goal}</p>}
      <ol className="space-y-1.5">
        {question.turns?.map((t) => {
          const grade = turnGradeOf(t)
          return (
            <li key={t.turn} className="flex gap-2" data-testid="g1e-chat-draft-turn" data-turn={t.turn} data-grade={grade}>
              <span className={cn(TYPE.small, RADIUS.round, "mt-0.5 h-5 min-w-5 flex-shrink-0 bg-elevated px-1.5 text-center font-medium tabular-nums text-secondary")}>{t.turn}</span>
              <div className="min-w-0 flex-1 space-y-0.5">
                <span className="block break-words text-primary">{t.question}</span>
                <Expectations item={t} tools={false} />
                <ToolsRow tools={t.expected_tools ?? []} busy={busy} fromAnswer={!!t.graded_by}
                  onRemove={onSaveTurnTools ? (rest) => onSaveTurnTools(t.turn, rest) : undefined} />
                {grade !== "none" && <StatusPill {...ANSWER_STATE_DISPLAY[grade]} word={gradedWord(grade)} />}
                {needsValue(t) && <StatusPill tone="warning" icon="!" word={NEEDS_FACTS_TEXT} />}
              </div>
            </li>
          )
        })}
      </ol>
    </div>
  )
}

function PersonaExpectations({ personas }: Pick<DraftQuestion, "personas">) {
  if (!personas || !Object.keys(personas).length) return null
  return (
    <div className={cn(TYPE.small, "text-secondary")} data-testid="g1e-chat-draft-personas-expect">
      <p>{PERSONAS_LABEL}:</p>
      <ul className="space-y-0.5 pl-3">
        {Object.entries(personas).map(([persona, e]) => {
          const overrides = personaOverridesText(e)
          return (
            <li key={persona} data-testid="g1e-chat-draft-persona" data-persona={persona} data-expect={e.expect}>
              <span className="text-primary">{persona}</span>: {PERSONA_EXPECT_WORDS[e.expect]}{overrides && ` · ${overrides}`}
              <Expectations item={e} />
            </li>
          )
        })}
      </ul>
    </div>
  )
}

const phaseWords = { prepare: "Preparing", ask: "Asking Genie One", grade: "Checking answers", publish: "Writing results" }

interface LinkedRun {
  id: string
  detail?: RunDetail
  terminal?: RunProgress
  unavailable?: boolean
}

/** Key this poller by run, not the whole notebook: a run change must not carry over a phase or reset an editor. */
function RunSignal({ runId, linked, setLinked, onRunEnded, onOpenRun, runOutlet }: {
  runId: string
  linked: LinkedRun | null
  setLinked: (next: LinkedRun) => void
} & Pick<DraftPanelProps, "onRunEnded" | "onOpenRun" | "runOutlet">) {
  const [attempt, setAttempt] = useState(0)
  const terminal = linked?.terminal
  const detail = linked?.detail
  const status = terminal?.status ?? detail?.run.status
  const running = status === "queued" || status === "running"
  const { progress, failures, forbidden } = useRunProgress(runId, running, (last) => {
    setLinked({ id: runId, terminal: last })
    onRunEnded?.(runId, last.status)
  })
  useEffect(() => {
    let live = true
    getGenieOneEvalRun(runId).then((result) => {
      if (live) setLinked({ id: runId, detail: result, terminal })
    }, () => {
      if (live) setLinked({ id: runId, terminal, unavailable: true })
    })
    return () => { live = false }
  }, [runId, setLinked, terminal, attempt])

  const latest = running && !forbidden && !failures ? progress : null
  const shown = latest?.status ?? status
  const personas = (detail?.run.personas ?? []).map((p) => p.name)
  const jobUrl = latest?.job_run_url ?? terminal?.job_run_url ?? detail?.job_run_url
  const line = (
    <div className={cn(TYPE.small, "space-y-1 text-secondary")} data-testid="g1e-chat-draft-run-status">
      <div className="flex flex-wrap items-center gap-2">
        <span role="status" className="flex flex-wrap items-center gap-2">
          {shown ? <StatusPill {...RUN_STATUS_DISPLAY[shown]} /> : !linked?.unavailable && "Checking run status…"}
          {shown === "running" && latest?.phase && phaseWords[latest.phase]}
          {shown === "running" && latest?.questions_total != null && gradedText(latest.graded, latest.questions_total)}
          {running && (forbidden || failures > 0) && "Last known status. Couldn't refresh progress."}
        </span>
        {onOpenRun && <Button size="sm" variant="outline" onClick={() => onOpenRun(runId)} data-testid="g1e-chat-draft-open-run">
          {OPEN_RUN_TEXT}
        </Button>}
        {jobUrl && <Suspense fallback={null}><JobRunLink url={jobUrl} testId="g1e-chat-draft-job-run" /></Suspense>}
      </div>
      {linked?.unavailable && (
        <p role="alert">
          {terminal ? "Couldn't load the run's answers." : "Couldn't read the run status."}
          <Button size="sm" variant="ghost" onClick={() => { setLinked({ id: runId, terminal }); setAttempt((n) => n + 1) }}
            data-testid="g1e-chat-draft-retry-run">Retry</Button>
        </p>
      )}
      {shown === "failed" && <p className="text-danger-foreground" role="alert" data-testid="g1e-chat-draft-run-error">
        {runStoppedText(runErrorWords(detail?.error ?? terminal?.error ?? null))}
      </p>}
      {personas.length > 0 && <p data-testid="g1e-chat-draft-personas">{personasText(personas)}</p>}
    </div>
  )
  return runOutlet ? createPortal(line, runOutlet) : line
}

/** Keep the checked group scoped to the exact version. With no override the server resolves its default. */
function Rerun({ actions, blocked }: { actions: DraftActions; blocked: boolean }) {
  const [askingGroup, setAskingGroup] = useState<string | null>(null)
  const [groupStatus, setGroupStatus] = useState<"checking" | "known" | "absent" | "unavailable">("checking")
  const readGroup = useCallback(async (ref: string) => {
    try {
      const choice = await getAskingGroupChoice(ref)
      setGroupStatus(choice ? "known" : "absent")
      return choice
    } catch (error) {
      setGroupStatus("unavailable")
      throw error
    }
  }, [])
  const { saved, savedItems, savedTarget } = actions
  if (!saved) return null
  const version = savedTarget?.version ?? saved.version
  if (!savedItems || !version) {
    const target = version ? `version ${version}` : "the saved version"
    return actions.savedItemsStatus === "checking" ? <p role="status" className={TYPE.small}>Checking {target} for a re-run…</p>
      : <p className={TYPE.small} role="status">Couldn't check {target} for a re-run.
        {actions.retrySavedItems && <Button size="sm" variant="ghost" onClick={actions.retrySavedItems} data-testid="g1e-chat-draft-retry-version">Retry</Button>}
      </p>
  }
  const eligible = savedItems.graded >= RERUN_MIN_GRADED
  return (
    <div className="space-y-2">
      <p className={cn(TYPE.small, "text-secondary")} data-testid="g1e-chat-draft-rerun-help" data-graded={savedItems.graded}>
        {eligible ? rerunHelpText(savedItems.graded) : rerunLineText(savedItems.graded, RERUN_MIN_GRADED, true)}
      </p>
      {eligible && <>
        {groupStatus === "checking" && <p className={TYPE.small} role="status">Checking the asking group…</p>}
        <div hidden={groupStatus === "checking"}>
          <AskingGroupLine questionSetRef={saved.ref} read={readGroup} onAskingGroup={setAskingGroup} />
        </div>
        {groupStatus === "unavailable" && <p className={TYPE.small}>
          {askingGroup ? `This run will ask Genie One as ${askingGroup}.` : "Without a selection, the server checks for a default group when you start."}
        </p>}
        <Button variant="outline" disabled={actions.busy || blocked || groupStatus === "checking"} onClick={() => void actions.run(saved.ref, askingGroup)}
          data-testid="g1e-chat-draft-rerun">Re-run version {version} once</Button>
      </>}
    </div>
  )
}

function DraftProblem({ actions }: { actions: DraftActions }) {
  return <p className={cn(TYPE.small, "text-danger-foreground")} role="alert" data-testid="g1e-chat-draft-error">
    {actions.problem}
    {actions.retryRead && <Button size="sm" variant="ghost" onClick={() => void actions.retryRead?.()}>Reload draft</Button>}
  </p>
}

/** One mounted status at whichever footer owns Save. A draft edit is never a saved version. */
export function SaveFeedback({ actions, onOpenBenchmark }: { actions: DraftActions } & Pick<DraftPanelProps, "onOpenBenchmark">) {
  const { draft, saved, savedTarget } = actions
  const pending = actions.finishingGrades ? FINISHING_REVIEWS_TEXT : actions.saving ? SAVING_BENCHMARK_TEXT : null
  const previous = unpublishedBase(actions)
  const changed = previous != null || (draft && saved && draft.revision > saved.revision)
  const version = saved?.version ?? savedTarget?.version
  return <>
    <p role="status" className={cn(TYPE.small, "text-secondary empty:m-0")}>
      {actions.problemAt !== "save" && pending}
      {!pending && !changed && saved?.version != null && <span data-testid="g1e-chat-draft-saved-version"
        data-skipped={saved.skipped}>{savedVersionText(saved.version, saved.skipped)}</span>}
      {!pending && !changed && saved && saved.version == null && <>
        <span data-testid="g1e-chat-draft-saved">Saved</span>{version && ` · version ${version}`}
      </>}
    </p>
    {actions.problemAt === "save" && <DraftProblem actions={actions} />}
    {!pending && changed && <p role="status" className={cn(TYPE.small, "text-secondary")}>
      <span data-testid="g1e-chat-draft-saved">{previous
        ? `These draft changes are not in version ${previous}.`
        : "The saved version doesn’t include your latest changes."}</span>
    </p>}
    {!pending && onOpenBenchmark && saved && savedTarget && (
      <Button size="sm" variant="ghost" onClick={() => onOpenBenchmark(savedTarget.benchmarkId, savedTarget.version)}
        data-testid="g1e-chat-draft-open-benchmark">{changed ? `View saved version ${savedTarget.version}` : OPEN_BENCHMARK_TEXT}</Button>
    )}
  </>
}

/** The panel with its own draft actions (tests, and any mount without a chat beside it). */
export function DraftPanel(props: DraftPanelProps) {
  const actions = useDraft(props)
  return <DraftView {...props} actions={actions} toolsSeen={props.client.toolsSeen} searchAssets={props.client.searchAssets} />
}

/** The panel over the face's draft actions (useDraft), which the buttons in the agent's messages share. */
/** chat-3v: memoised, so a streamed token (which re-renders the face) leaves the panel alone: its props keep their
 * identity until the draft, a run or the panel's own state changes. */
export const DraftView = memo(DraftViewImpl)

function DraftViewImpl({ draftId, proposals, asked, runId, runOutlet, onOpenRun, onRunEnded, onOpenBenchmark, actions, askLive, openLive, toolsSeen, searchAssets, bare = false, review }: Omit<DraftPanelProps, "client" | "changed" | "onNote" | "onRun"> & {
  actions: DraftActions
  review?: { ids: readonly string[] } | null
  /** The draft client's tools-seen picks (lane M's GET /tools-seen), once it has them. */
  toolsSeen?: DraftClient["toolsSeen"]
  /** chat-3ag: the workspace's assets by name (the scope picker's search), for the expected sources and tools picker. */
  searchAssets?: DraftClient["searchAssets"]
  /** A saved question's live card (the face's, with its live client), its grade kept; absent, no Ask again live. */
  askLive?: (question: DraftQuestion, opts: { keepGrade: boolean }) => ReactNode
  /** chat-3ag Try live and Ask again live go to the question's one card, in the conversation (the
   * face starts it, or scrolls to it and focuses it); none is drawn here. Given, it takes askLive's place. */
  openLive?: (question: DraftQuestion, opts: { keepGrade: boolean }) => void
  /** chat-3aa: inside the side panel's Benchmark tab, which has its own header and its save footer: no title, no name
   * field and no Save here. */
  bare?: boolean
}) {
  const { draft, problem, busy, saved, confirmed, correct, save } = actions
  const [expired, setExpired] = useState<typeof review>()
  useEffect(() => {
    if (!review?.ids.length) return
    const timer = window.setTimeout(() => setExpired(review), 2200)
    return () => window.clearTimeout(timer)
  }, [review])
  const [liveOpen, setLiveOpen] = useState<ReadonlySet<string>>(new Set())
  const focusLive = useRef<string | null>(null)
  const toggleLive = (id: string) => setLiveOpen((s) => {
    const next = new Set(s)
    if (!next.delete(id)) {
      next.add(id)
      focusLive.current = id
    }
    return next
  })
  const [run, setRun] = useState<LinkedRun | null>(null)
  const linked = run?.id === runId ? run : null
  const detail = linked?.detail
  const status = linked?.terminal?.status ?? detail?.run.status
  const answers = useMemo(() => {
    const stopped = status === "failed" || status === "cancelled"
    return new Map(detail?.questions.map((qr) => [qr.question_id, { state: answerStateOf(qr, stopped), cited: citedLabels(qr) }]))
  }, [detail, status])

  if (!draftId && !runId) return <p className={cn(TYPE.small, "text-muted")} data-testid="g1e-chat-draft-empty">{DRAFT_EMPTY_TEXT}</p>

  return (
    <section className="space-y-3" aria-labelledby="g1e-chat-draft-title" data-testid="g1e-chat-draft">
      <h3 id="g1e-chat-draft-title" className={cn(TYPE.h4, bare && "sr-only")}>{draft?.name ?? "Draft"}</h3>
      {runId && <RunSignal key={runId} runId={runId} linked={linked} setLinked={setRun} onRunEnded={onRunEnded} onOpenRun={onOpenRun} runOutlet={runOutlet} />}
      {draftId && !draft && !problem && <p className={TYPE.small} role="status">Loading draft…</p>}
      {problem && !actions.problemAt && <DraftProblem actions={actions} />}
      {actions.retryRead && actions.problemAt?.startsWith("sources:") && (
        <Button size="sm" variant="ghost" onClick={() => void actions.retryRead?.()}>Reload draft</Button>
      )}
      {draft && (
        <ol className={cn("divide-y divide-default", !bare && "max-h-[60vh] overflow-y-auto", FIELD_FOCUS)} tabIndex={0} aria-label={listLabel(draft.questions.length)}
          data-testid="g1e-chat-draft-list">
          {draft.questions.map((q, index) => {
            const result = answers.get(q.id)
            const conversation = isConversation(q)
            const waiting = excludedFromSave(q)
            const grade = isGraded(q) ? "right" : !conversation && q.needs_facts ? "wrong" : null
            // Ask again live, its grade kept: a question the saved version holds, and any conversation (SC-7:
            // its turns replayed, each beside its earlier grade).
            const mode = conversation ? "again" : liveModeFor(actions, q.id)
            const again = mode === "again"
            const liveAction = mode !== "unknown" && (openLive || askLive) && (
              <Button size="sm" variant="ghost" aria-expanded={openLive ? undefined : liveOpen.has(q.id)}
                aria-label={`${again ? ASK_AGAIN_LIVE_TEXT : TRY_LIVE_TEXT}: ${q.question}`}
                onClick={() => (openLive ? openLive(q, { keepGrade: again }) : toggleLive(q.id))}
                data-testid={again ? "g1e-chat-draft-ask-live" : "g1e-chat-draft-try-live"}>
                {again ? ASK_AGAIN_LIVE_TEXT : TRY_LIVE_TEXT}
              </Button>
            )
            const pending = [...new Set(proposals[q.id])].filter((f) => !q.expected_facts.includes(f) && !confirmed.has(`${q.id}\u0000${f}`))
            return (
              <li key={`${draftId}:${q.id}`} className="scroll-my-2 space-y-1.5 py-3 [overflow-wrap:anywhere] focus-visible:outline-accent data-highlighted:bg-accent/10"
                data-testid="g1e-chat-draft-question" data-question-id={q.id} tabIndex={-1}
                aria-current={review?.ids[0] === q.id || undefined}
                data-highlighted={expired !== review && review?.ids.includes(q.id) || undefined}>
                <p className="flex gap-2 break-words font-medium text-primary">
                  <span aria-hidden className="tabular-nums text-muted">{index + 1}</span>
                  {q.question}
                </p>
                <div className={cn(TYPE.small, "flex flex-wrap items-center gap-1.5 text-secondary")}>
                  {conversation && <span>{conversationText(q.turns!.length)}</span>}
                  {conversation && <span data-testid="g1e-chat-draft-turn-tools">{turnToolsText(q.turns!.map((t) => t.expected_tools?.length ?? 0))}</span>}
                  {grade && (
                    <span data-testid="g1e-chat-draft-graded" data-grade={grade}>
                      {grade === "right" ? "Answer kept" : "Graded wrong"}
                    </span>
                  )}
                  {q.expected_facts.length > 0 && <span data-testid="g1e-chat-draft-facts">{factsText(q.expected_facts.length)}</span>}
                  {!conversation && !waiting && !grade && q.origin !== "generated" && (
                    q.expected_answer?.trim() ? <span>Expected answer set</span>
                      : !q.expected_facts.length && <span>No expected answer or facts</span>
                  )}
                  {result && <span>Judges: <StatusPill {...ANSWER_STATE_DISPLAY[result.state]} /></span>}
                  {(!waiting || conversation) && liveAction}
                </div>
                {!conversation && (
                  <ToolsRow tools={q.expected_tools ?? []} busy={busy} fromAnswer={!!q.graded_by}
                    onRemove={q.origin === "generated" ? undefined : (rest) => correct(q.id, { expected_tools: rest })} />
                )}
                {waiting && (
                  <p className={cn(TYPE.small, "text-secondary")} data-testid="g1e-chat-draft-needs-facts">
                    {conversation ? "This conversation won't be saved until every turn that needs a value has one." : "This question won't be saved until you add the correct value."}
                  </p>
                )}
                <DraftFacts question={q} actions={actions} proposals={pending} missing={waiting && !conversation} />
                <Review question={q.question}>
                  {waiting && !conversation && liveAction}
                  {conversation
                    ? <ConversationExpectations question={q} busy={busy}
                        onSaveTurnTools={q.origin === "generated" ? undefined : (turn, tools) => correct(q.id, { turn, expected_tools: tools })} />
                    : <Expectations item={q} tools={false} />}
                  {!conversation && q.origin !== "generated" && (
                    <NarrowRequirements question={q} draft={actions} />
                  )}
                  <PersonaExpectations personas={q.personas} />
                  {result && <p className={cn(TYPE.small, "text-secondary")} data-testid="g1e-chat-draft-cited">{citedText(result.cited)}</p>}
                  <ExpectedPicker question={q.question} sources={q.expected_sources} tools={q.expected_tools ?? []} busy={busy}
                    graded={!!q.graded_by} problem={actions.problemAt === `sources:${q.id}` ? problem : null}
                    onSaveSources={(sources) => correct(q.id, { expected_sources: sources })}
                    onSaveTools={(tools) => correct(q.id, { expected_tools: tools })} toolsSeen={toolsSeen} searchAssets={searchAssets} />
                </Review>
                {!openLive && askLive && liveOpen.has(q.id) && (
                  // Opened by its button: the card takes the focus, so Tab goes on to its Ask.
                  <div className={cn("space-y-1", FIELD_FOCUS)} tabIndex={-1} ref={(el) => { if (el && focusLive.current === q.id) { focusLive.current = null; el.focus() } }}
                    aria-label={`${again ? ASK_AGAIN_LIVE_TEXT : TRY_LIVE_TEXT}: ${q.question}`} data-testid="g1e-chat-draft-live">
                    {again && <p className={cn(TYPE.small, "text-muted")}>{ASK_AGAIN_LIVE_HELP}</p>}
                    {askLive(q, { keepGrade: again ?? false })}
                  </div>
                )}
              </li>
            )
          })}
        </ol>
      )}
      {asked && (
        <p className={cn(TYPE.small, "text-secondary")} data-testid="g1e-chat-draft-asked">{asked === "save" ? ASKED_SAVE_TEXT : ASKED_RUN_TEXT}</p>
      )}
      {/* chat-3w (lane B15): a new benchmark's name, asked at its first save; prefilled, blank leaves it to the core. */}
      {!bare && actions.namesBenchmark && draft && draft.questions.length > 0 && actions.setBenchmarkName && (
        <label className="block space-y-1">
          <span className={TYPE.label}>{BENCHMARK_NAME_LABEL}</span>
          <input disabled={busy} value={actions.benchmarkName ?? ""} onChange={(e) => actions.setBenchmarkName?.(e.target.value)}
            placeholder={BENCHMARK_NAME_PLACEHOLDER} maxLength={120}
            className={cn(TYPE.small, "block w-full border border-default bg-surface px-2 py-1.5 text-primary", FIELD_FOCUS, RADIUS.control)}
            data-testid="g1e-chat-draft-benchmark-name" />
        </label>
      )}
      {!bare && draft && <Button variant={actions.canSave ? "default" : "outline"} disabled={!actions.canSave} aria-busy={actions.saving || undefined}
        onClick={() => void save()} data-testid="g1e-chat-draft-save">Save benchmark</Button>}
      {!bare && <SaveFeedback actions={actions} onOpenBenchmark={onOpenBenchmark} />}
      {saved && draft && <Rerun key={saved.ref} actions={actions} blocked={!!runId && (!status || !isTerminalStatus(status))} />}
    </section>
  )
}
