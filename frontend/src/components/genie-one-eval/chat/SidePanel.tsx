/**
 * Chat's workspace: the draft and where it saves. Only a linked run adds a second destination, Fixes.
 * The face controls visibility; the draft, its editors and run progress stay mounted under the picker.
 *
 * Type, radius and font come only from the shared tokens and components.
 */
import { useCallback, useEffect, useLayoutEffect, useMemo, useRef, useState, type KeyboardEvent, type MutableRefObject, type ReactNode } from "react"
import { ChevronDown } from "lucide-react"
import { Button } from "@/components/ui/button"
import { BackToQuestion } from "@/components/genie-one-eval/v2/fixes/Review"
import { Card } from "@/components/genie-one-eval/v2/shell/visual"
import { RADIUS, TYPE, tabClass } from "@/components/genie-one-eval/v2/shell/visual-tokens"
import { cn } from "@/lib/utils"
import type { Benchmark, Draft, RunSummary } from "@/types"
import type { Sets } from "./ChatPanel"
import { SaveFeedback, type DraftPanelProps } from "./DraftPanel"
import { ChoiceMenu, type ChoiceSection } from "./ChoiceMenu"
import { excludedFromSave, isGraded } from "./conversation"
import { statusOf, type DraftClient } from "./draft-types"
import { FIELD_FOCUS } from "./field-focus"
import { unpublishedBase, type DraftActions } from "./useDraft"
import {
  ADD_EXISTING_TEXT, BENCHMARK_EMPTY_TEXT, BENCHMARK_NAME_LABEL, BENCHMARK_NAME_PLACEHOLDER, BENCHMARK_TAB_TEXT,
  CHANGE_TARGET_LABEL, CONVERSATION_RUNS_LABEL, FIXES_TAB_TEXT, OTHER_RUNS_LABEL, PANEL_TABS_LABEL, PICKER_EMPTY_TEXT,
  PICKER_ACCESS_TEXT, PICKER_FAILED_TEXT, PICKER_LABEL, PICKER_LOADING_TEXT, PICKER_LOAD_FAILED_TEXT, PICKER_NEW_TEXT,
  PICKER_NONE_TEXT, PICKER_OPEN_FAILED_TEXT, PICKER_SEARCH_LABEL,
  PICKER_SEARCH_PLACEHOLDER, RUN_SWITCHER_LABEL, RUN_SWITCHER_LIST_LABEL, SAVE_NEW_TEXT,
  benchmarkLineText, draftSummaryText, runScoreText, runWhenText, saveToText, targetChipText,
} from "./chat-copy"

type Tab = "benchmark" | "fixes"

/** A run's line: its benchmark (or set) name, when it started, and its score once graded. */
const runTitle = (r: RunSummary) => r.question_set_name
const runLine = (r: RunSummary) => runWhenText(r.started_at)
const runScore = (r: RunSummary) => runScoreText(r.answer_accuracy?.value)
/** The fixes still proposed on a run, its tab's count; null when the run doesn't say. */
const fixesWaiting = (r: RunSummary | null) =>
  r?.fixes_waiting ? Object.values(r.fixes_waiting).reduce((n, k) => n + k, 0) : null
/** A benchmark's questions in its latest version: every origin, the corrected ones already among the generated. */
const questionsIn = (b: Benchmark) =>
  b.origin_counts ? b.origin_counts.chat + b.origin_counts.csv + b.origin_counts.generated : null

export interface SidePanelProps {
  client: DraftClient
  draftId: string | null
  actions: DraftActions
  /** The draft's questions (DraftView, bare), under the tab's header. */
  draftView: ReactNode
  onOpenBenchmark?: DraftPanelProps["onOpenBenchmark"]
  /** The name a draft opened from a benchmark is given (the face's). */
  name: string
  /** A draft the picker opened from a benchmark: the face adopts it and tells the chat. */
  onOpened: (draft: Draft) => void
  /** The draft now saves somewhere else: the face reads it again and tells the chat (draft_edited). */
  onRetargeted: (draft: Draft) => void
  /** The runs this conversation has named, oldest first (a re-run, or one the agent read). */
  conversationRuns: readonly string[]
  runId: string | null
  onSelectRun: (runId: string) => void
  sets: Sets
  /** The Fixes tab's body, given its run switcher (ChatPanelView). */
  fixes: (switcher: ReactNode) => ReactNode
  /** Bumped when the agent reads a run's fixes: the panel shows them. */
  showFixes: number
  /** A temporary visit to the question's fixes leaves the chat's own tab selection intact. */
  onBackToQuestion?: () => void
  /** The first screen's "Add to a benchmark" opens the picker here. */
  openPickerRef?: MutableRefObject<(() => void) | null>
  /** A deliberate receipt jump, even when Fixes or the destination picker is showing. */
  review?: { ids: readonly string[] } | null
  onTarget?: (target: { id: string; name: string } | null) => void
}

export function SidePanel(p: SidePanelProps) {
  const [chatTab, setChatTab] = useState<Tab>("benchmark")
  const [reviewTab, setReviewTab] = useState<Tab>("fixes")
  if (!p.onBackToQuestion && reviewTab !== "fixes") setReviewTab("fixes")
  const tab = p.onBackToQuestion ? reviewTab : chatTab
  const setTab = p.onBackToQuestion ? setReviewTab : setChatTab
  const run = p.sets.runs.find((r) => r.run_id === p.runId) ?? null
  const hasFixes = p.conversationRuns.length > 0 || p.runId != null
  const shown: Tab = hasFixes ? tab : "benchmark"
  // The agent read a run's fixes: the panel shows them (a change of a prop, followed as it comes).
  const [seen, setSeen] = useState(p.showFixes)
  if (p.showFixes !== seen) {
    setSeen(p.showFixes)
    if (hasFixes) setChatTab("fixes")
  }
  const [lastReview, setLastReview] = useState(p.review)
  if (p.review !== lastReview) {
    setLastReview(p.review)
    if (p.review) setChatTab("benchmark")
  }
  const opener = useRef<(() => void) | null>(null)
  const { openPickerRef } = p
  useLayoutEffect(() => {
    if (!openPickerRef) return
    openPickerRef.current = () => { setTab("benchmark"); opener.current?.() }
    return () => { openPickerRef.current = null }
  }, [openPickerRef, setTab])

  const tabs: { id: Tab; text: string; count: number | null }[] = [
    { id: "benchmark", text: BENCHMARK_TAB_TEXT, count: null },
    { id: "fixes", text: FIXES_TAB_TEXT, count: fixesWaiting(run) },
  ]
  const buttons = useRef(new Map<Tab, HTMLButtonElement>())
  const keys = (e: KeyboardEvent<HTMLButtonElement>) => {
    if (e.key !== "ArrowRight" && e.key !== "ArrowLeft") return
    e.preventDefault()
    const at = tabs.findIndex((t) => t.id === shown)
    const next = tabs[(at + (e.key === "ArrowRight" ? 1 : -1) + tabs.length) % tabs.length].id
    setTab(next)
    buttons.current.get(next)?.focus()
  }

  return (
    <Card className="flex h-full min-h-0 w-full min-w-0 flex-col gap-0 p-0" data-testid="g1e-chat-side-panel">
      {hasFixes && <div role="tablist" aria-label={PANEL_TABS_LABEL} className="flex flex-wrap gap-1 border-b border-default px-2">
        {tabs.map((t) => (
          <button key={t.id} ref={(el) => { if (el) buttons.current.set(t.id, el) }} type="button" role="tab"
            id={`g1e-chat-tab-${t.id}`} aria-selected={shown === t.id} aria-controls={`g1e-chat-tabpanel-${t.id}`}
            tabIndex={shown === t.id ? 0 : -1} onClick={() => setTab(t.id)} onKeyDown={keys}
            className={cn(tabClass(shown === t.id), "inline-flex items-center gap-2", FIELD_FOCUS)} data-testid={`g1e-chat-tab-${t.id}`}>
            {t.text}
            {t.count != null && (
              <span className={cn(TYPE.small, RADIUS.round, "min-w-5 bg-elevated px-1.5 text-center font-medium tabular-nums text-secondary")}
                data-testid={`g1e-chat-tab-${t.id}-count`}>{t.count}</span>
            )}
          </button>
        ))}
      </div>}
      <div role={hasFixes ? "tabpanel" : undefined} id="g1e-chat-tabpanel-benchmark"
        aria-labelledby={hasFixes ? "g1e-chat-tab-benchmark" : undefined} hidden={shown !== "benchmark"}
        className="flex min-h-0 flex-1 flex-col">
        {shown === "benchmark" && <BackToQuestion onBack={p.onBackToQuestion} />}
        <BenchmarkTab {...p} opener={opener} />
      </div>
      {hasFixes && (
        <div role="tabpanel" id="g1e-chat-tabpanel-fixes" aria-labelledby="g1e-chat-tab-fixes" hidden={shown !== "fixes"}
          className="min-h-0 flex-1 overflow-y-auto p-4">
          {shown === "fixes" && p.fixes(
            <RunSwitcher runs={p.sets.runs} conversation={p.conversationRuns} value={run} onPick={p.onSelectRun} />,
          )}
        </div>
      )}
    </Card>
  )
}

// ── Benchmark ────────────────────────────────────────────────────────────────────────────────────────────────────

type Destination = { client: DraftClient; draftId: string | null; targetId?: string | null; version?: number | null; savedRef?: string }
type ListResult = { status: "ready"; items: Benchmark[] } | { status: "error"; forbidden: boolean }

/** A picker and a real target share one read. A new target/version invalidates even a still-pending read. */
function useBenchmarks(scope: Destination, picking: boolean) {
  const [attempt, setAttempt] = useState(0)
  const needed = picking || !!scope.targetId
  const request = useMemo(() => scope.client.benchmarks && needed ? { scope, attempt, load: scope.client.benchmarks } : null,
    [scope, needed, attempt])
  const [reply, setReply] = useState<{ request: typeof request; result: ListResult } | null>(null)
  const pending = useRef<{ scope: Destination; promise: Promise<Benchmark[]> } | null>(null)
  useEffect(() => {
    if (!request) return
    let live = true
    if (pending.current?.scope !== request.scope) {
      pending.current = { scope: request.scope, promise: Promise.resolve().then(() => request.load()) }
    }
    const flight = pending.current
    const settle = (result: ListResult) => {
      if (pending.current === flight) pending.current = null
      if (live) setReply({ request, result })
    }
    flight.promise.then(
      (all) => settle({ status: "ready", items: all.filter((b) => b.source === "authored") }),
      (err) => settle({ status: "error", forbidden: statusOf(err) === 403 }),
    )
    return () => { live = false }
  }, [request])
  const result = !request ? { status: "idle" as const }
    : reply?.request === request ? reply.result : { status: "loading" as const }
  const refresh = useCallback(() => setAttempt((n) => n + 1), [])
  return { result, refresh }
}

function BenchmarkTab({ client, draftId, actions, draftView, name, onOpened, onRetargeted, opener, runId, onOpenBenchmark, review, onTarget }: SidePanelProps & {
  opener: MutableRefObject<(() => void) | null>
}) {
  const { saved, savedTarget, savedItems, save } = actions
  const draft = actions.draft?.draft_id === draftId ? actions.draft : null
  // The receipt can arrive before the assistant reads the draft back. Never substitute the list's latest version.
  const targetId = draft && (savedTarget?.benchmarkId ?? draft.benchmark_id)
  const version = savedTarget?.version ?? saved?.version ?? draft?.base_version
  const scope = useMemo(() => ({ client, draftId, targetId, version, savedRef: saved?.ref }), [client, draftId, targetId, version, saved?.ref])
  const [picker, setPicker] = useState<{ scope: Destination; focusRequest: number } | null>(null)
  const [lastReview, setLastReview] = useState(review)
  if (lastReview !== review) {
    setLastReview(review)
    if (review) setPicker(null)
  }
  const canPick = !!client.benchmarks && !saved && !actions.base && (draftId == null ? !!client.create : !!draft && !!client.retarget)
  const picking = canPick && picker?.scope === scope
  const { result, refresh } = useBenchmarks(scope, picking)
  const targetName = result.status === "ready" ? result.items.find((b) => b.benchmark_id === targetId)?.name : null
  useLayoutEffect(() => {
    onTarget?.(targetId && targetName ? { id: targetId, name: targetName } : null)
  }, [targetId, targetName, onTarget])
  const [move, setMove] = useState<{ scope: Destination; problem?: string } | null>(null)
  const moving = move?.scope === scope && !move.problem
  const problem = move?.scope === scope ? move.problem : null
  const invoker = useRef<HTMLElement | null>(null)
  const targetButton = useRef<HTMLButtonElement>(null)
  const contents = useRef<HTMLDivElement>(null)
  const activeMove = useRef<symbol | null>(null)
  useLayoutEffect(() => () => { activeMove.current = null }, [scope])
  const open = useCallback((from?: HTMLElement) => {
    if (!canPick || moving || actions.busy) return
    if (!picking) {
      invoker.current = from ?? (document.activeElement as HTMLElement | null)
      // A target name may have been resolved long before this press. Recheck which choices are available now.
      if (result.status === "ready") refresh()
    }
    setMove(null)
    setPicker((previous) => ({ scope, focusRequest: (previous?.focusRequest ?? 0) + 1 }))
  }, [canPick, moving, actions.busy, picking, scope, result.status, refresh])
  useLayoutEffect(() => {
    opener.current = open
    return () => { opener.current = null }
  }, [opener, open])
  // Restore the invoker only on deliberate dismissal, after the draft is visible again.
  const returning = useRef(false)
  useLayoutEffect(() => {
    if (picking || !returning.current) return
    returning.current = false
    const from = invoker.current?.isConnected ? invoker.current : targetButton.current
    if (from?.isConnected && from !== document.body && !from.closest("[hidden], [inert], :disabled")) from.focus()
    else contents.current?.focus()
  }, [picking])
  const close = () => { returning.current = true; setPicker(null) }

  const pick = async (id: string) => {
    if (!picking || actions.busy || activeMove.current || result.status !== "ready") return
    if (id && !result.items.some((b) => b.benchmark_id === id)) return
    close()
    if ((targetId ?? "") === id) return
    const operation = Symbol()
    activeMove.current = operation
    setMove({ scope })
    try {
      const next = draft ? await client.retarget!(draft.draft_id, draft.revision, id || null) : await client.create!(name, id)
      if (activeMove.current !== operation) return
      setMove(null)
      if (draft) onRetargeted(next)
      else onOpened(next)
    } catch (err) {
      if (activeMove.current !== operation) return
      setMove({ scope, problem: statusOf(err) === 403 ? PICKER_ACCESS_TEXT : draft ? PICKER_FAILED_TEXT : PICKER_OPEN_FAILED_TEXT })
    } finally {
      if (activeMove.current === operation) activeMove.current = null
    }
  }

  const sections = useMemo<ChoiceSection[]>(() => {
    if (!picking || result.status !== "ready") return []
    const choices = result.items.map((b) => ({
      id: b.benchmark_id, title: b.name, line: benchmarkLineText(b.latest_version, questionsIn(b), b.saved_at),
      selected: b.benchmark_id === targetId,
    }))
    const sections: ChoiceSection[] = [{ choices }]
    if (targetId) sections.push({ choices: [{ id: "", title: PICKER_NEW_TEXT }] })
    return sections
  }, [picking, result, targetId])
  const notice = result.status === "loading" ? <p role="status" className={cn(TYPE.small, "text-muted")}>{PICKER_LOADING_TEXT}</p>
    : result.status === "error" ? (
      <div className="flex flex-wrap items-center gap-2">
        <p role="alert" className={cn(TYPE.small, "text-danger-foreground")}>{result.forbidden ? PICKER_ACCESS_TEXT : PICKER_LOAD_FAILED_TEXT}</p>
        {!result.forbidden && (
          <Button size="sm" type="button" variant="outline" onClick={() => { refresh(); if (picking) open() }}>Retry</Button>
        )}
      </div>
    ) : null

  const { graded, excluded } = useMemo(() => {
    const questions = draft?.questions ?? []
    return {
      graded: questions.filter(isGraded).length,
      excluded: questions.filter(excludedFromSave),
    }
  }, [draft])
  const unchanged = actions.base?.unchanged || (draft && saved && draft.revision === saved.revision)
  const previous = unpublishedBase(actions)
  return (
    <>
      {picking && (
        <div className="flex min-h-0 flex-1 flex-col gap-2 p-3" data-testid="g1e-chat-benchmark-empty-panel">
          <p className={cn(TYPE.small, "text-secondary")}>{PICKER_LABEL}</p>
          {targetId && <p className={cn(TYPE.small, "text-secondary")}>Changing benchmarks replaces the original questions and keeps your additions.</p>}
          <ChoiceMenu label={PICKER_LABEL} sections={sections} onPick={(id) => void pick(id)} onClose={close}
            search={{ label: PICKER_SEARCH_LABEL, placeholder: PICKER_SEARCH_PLACEHOLDER, focusRequest: picker.focusRequest }}
            message={notice} empty={PICKER_EMPTY_TEXT} none={PICKER_NONE_TEXT} inline testId="g1e-chat-benchmark-picker" />
        </div>
      )}
      <div ref={contents} hidden={picking} tabIndex={-1} className="min-h-0 flex-1 overflow-y-auto [overflow-wrap:anywhere]">
        {!draftId && !runId && <p className={cn(TYPE.small, "p-4 text-muted")} data-testid="g1e-chat-benchmark-empty">{BENCHMARK_EMPTY_TEXT}</p>}
        {moving && <p role="status" className={cn(TYPE.small, "px-4 py-2 text-muted")}>{draft ? "Changing benchmark…" : "Opening benchmark…"}</p>}
        {problem && <p className={cn(TYPE.small, "px-4 py-2 text-danger-foreground")} role="alert">{problem}</p>}
        {draft && (
          <div className="space-y-1 border-b border-default px-4 py-3" data-testid="g1e-chat-benchmark-header">
            {targetId && !picking && notice}
            {targetId && result.status === "ready" && !targetName && (
              <p className={cn(TYPE.small, "text-muted")}>The benchmark name is unavailable.</p>
            )}
            {targetName && (canPick ? (
              <button ref={targetButton} type="button" disabled={moving || actions.busy} onClick={(e) => open(e.currentTarget)}
                aria-haspopup="listbox" aria-expanded={picking} aria-label={`${targetChipText(targetName, version)}. ${CHANGE_TARGET_LABEL}`}
                className={cn(TYPE.small, "inline-flex max-w-full items-center gap-1 text-left font-medium text-accent", FIELD_FOCUS)}
                data-testid="g1e-chat-benchmark-target">
                {targetChipText(targetName, version)}
                <ChevronDown className="h-3 w-3 shrink-0" aria-hidden />
              </button>
            ) : <p className={cn(TYPE.small, "font-medium text-secondary")} data-testid="g1e-chat-benchmark-target">{targetChipText(targetName, version)}</p>)}
            <p className="font-medium text-primary" data-testid="g1e-chat-benchmark-summary">
              {draftSummaryText(draft.questions.length, graded, excluded.length)}
            </p>
            {/* Only contrast a newer draft here. The footer owns the receipt. */}
            {saved && draft.revision > saved.revision && (
              <p className={cn(TYPE.small, "text-secondary")} data-testid="g1e-chat-benchmark-rerun-progress">
                Re-runs use {version ? `v${version}` : "the saved version"}, not these edits.{" "}
                {savedItems ? `${savedItems.graded} graded.` : actions.savedItemsStatus === "checking" ? "Checking grades…" : "Grades unknown."}
              </p>
            )}
          </div>
        )}
        {(draftId || runId) && <div className="px-4 py-3">{draftView}</div>}
      </div>
      <div hidden={picking} className="max-h-[60%] shrink-0 overflow-y-auto [overflow-wrap:anywhere]">
        {draft && (draft.questions.length > 0 || saved || actions.problemAt === "save") && (
          <div className="space-y-2 border-t border-default bg-surface px-4 py-3" data-testid="g1e-chat-save-footer">
            {!unchanged && excluded.length > 0 && (
              <details className={cn(TYPE.small, "text-secondary")} data-testid="g1e-chat-save-exclusions">
                <summary className={cn("cursor-pointer font-medium", FIELD_FOCUS)}>
                  {excluded.length === 1 ? "1 question" : `${excluded.length} questions`} won’t be saved until corrected.
                </summary>
                <ul className="list-disc pl-4">{excluded.map((q) => <li key={q.id}>{q.question}</li>)}</ul>
              </details>
            )}
            {actions.namesBenchmark && (
              <label className={cn(TYPE.small, "block space-y-1 text-secondary")}>
                <span>{BENCHMARK_NAME_LABEL}</span>
                <input value={actions.benchmarkName ?? ""} onChange={(e) => actions.setBenchmarkName?.(e.target.value)}
                  placeholder={BENCHMARK_NAME_PLACEHOLDER} maxLength={120} disabled={actions.busy || moving}
                  className={cn("block w-full min-w-0 border border-default bg-surface px-2.5 py-2 text-primary", FIELD_FOCUS, RADIUS.control)}
                  data-testid="g1e-chat-draft-benchmark-name" />
              </label>
            )}
            {!saved && !actions.base && !actions.saving && actions.problemAt !== "save" && <p className={cn(TYPE.small, "text-muted")}>Save a version to use again. This won’t start a run.</p>}
            <SaveFeedback actions={actions} onOpenBenchmark={onOpenBenchmark} />
            <Button type="button" variant={unchanged ? "outline" : "default"} disabled={!actions.canSave || moving} aria-busy={actions.saving || undefined}
              className={cn("h-auto max-w-full whitespace-normal [overflow-wrap:anywhere]", !unchanged && "g1e-write-primary")}
              onClick={() => void save()} data-testid="g1e-chat-draft-save">
              {previous ? `Save as version ${previous + 1}` : actions.namesBenchmark ? SAVE_NEW_TEXT : targetName ? saveToText(targetName) : "Save"}
            </Button>
            {actions.namesBenchmark && canPick && (
              <button type="button" disabled={moving || actions.busy} onClick={(e) => open(e.currentTarget)} aria-haspopup="listbox" aria-expanded={picking}
                className={cn(TYPE.small, "block text-accent underline-offset-2 hover:underline", FIELD_FOCUS, RADIUS.control)}
                data-testid="g1e-chat-add-existing">{ADD_EXISTING_TEXT}</button>
            )}
          </div>
        )}
      </div>
    </>
  )
}

// ── Fixes ────────────────────────────────────────────────────────────────────────────────────────────────────────

/** A compact run switcher: the run shown (name, time, score) as a button, and the runs in a menu, this conversation's
 * first. */
function RunSwitcher({ runs, conversation, value, onPick }: {
  runs: readonly RunSummary[]
  conversation: readonly string[]
  value: RunSummary | null
  onPick: (runId: string) => void
}) {
  const [open, setOpen] = useState(false)
  const sections = useMemo(() => {
    const ours = [...conversation].reverse().map((id) => runs.find((r) => r.run_id === id)).filter((r): r is RunSummary => r != null)
    const others = runs.filter((r) => !conversation.includes(r.run_id))
    const choice = (r: RunSummary) => ({ id: r.run_id, title: runTitle(r), line: runLine(r), end: runScore(r), selected: r.run_id === value?.run_id })
    return [
      ...(ours.length ? [{ label: CONVERSATION_RUNS_LABEL, choices: ours.map(choice) }] : []),
      ...(others.length ? [{ label: OTHER_RUNS_LABEL, choices: others.map(choice) }] : []),
    ]
  }, [runs, conversation, value])
  const close = useCallback(() => setOpen(false), [])
  if (runs.length === 0) return null
  return (
    <div className="relative">
      <button type="button" onClick={() => setOpen((o) => !o)} aria-haspopup="listbox" aria-expanded={open} aria-label={RUN_SWITCHER_LABEL}
        className={cn("flex w-full items-center gap-3 border border-default bg-surface px-3 py-2 text-left transition-colors hover:border-accent/40",
          RADIUS.control, FIELD_FOCUS)}
        data-testid="g1e-chat-run-switcher">
        <span className="min-w-0 flex-1">
          <span className="block truncate font-medium text-primary">{value ? runTitle(value) : RUN_SWITCHER_LABEL}</span>
          {value && <span className={cn(TYPE.small, "block text-muted")}>{runLine(value)}</span>}
        </span>
        {value && runScore(value) && <span className={cn(TYPE.small, "tabular-nums font-medium text-secondary")} data-testid="g1e-chat-run-switcher-score">{runScore(value)}</span>}
        <ChevronDown className={cn("h-4 w-4 flex-shrink-0 text-muted transition-transform", open && "rotate-180")} aria-hidden />
      </button>
      {open && (
        <ChoiceMenu label={RUN_SWITCHER_LIST_LABEL} sections={sections} onClose={close} testId="g1e-chat-run-menu"
          onPick={(id) => { setOpen(false); onPick(id) }} />
      )}
    </div>
  )
}
