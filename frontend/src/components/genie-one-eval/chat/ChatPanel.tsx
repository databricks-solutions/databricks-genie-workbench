/**
 * The Chat face's workspace panel (Chat 2): a run's fixes beside the chat. Every part is the Screens one, so the
 * two faces show one list with one set of rules: the run's changes since its baseline (ChangesCard, opening its
 * questions through GET /runs/{id}/changes) and its fixes (Fixes: grouped by owner or cause, Mark applied, Retest,
 * every verdict; benchmark fixes apart and read-only until the draft set lands). The buttons call the REST routes
 * through api.ts; the chat's agent only reads.
 */
import { lazy, Suspense, useCallback, useEffect, useState, type ReactNode } from "react"
import { Button } from "@/components/ui/button"
import { Skeleton } from "@/components/ui/skeleton"
import type { QuestionFilter } from "@/components/genie-one-eval/QuestionTable"
import type { FixesProps } from "@/components/genie-one-eval/v2/fixes/Fixes"
import { BackToQuestion } from "@/components/genie-one-eval/v2/fixes/Review"
import { useSets } from "@/components/genie-one-eval/v2/home/useSets"
import { ChangesCard } from "@/components/genie-one-eval/v2/results/blocks"
import { useOpenChanges } from "@/components/genie-one-eval/v2/results/useOpenChanges"
import { Card } from "@/components/genie-one-eval/v2/shell/visual"
import { RADIUS, TYPE } from "@/components/genie-one-eval/v2/shell/visual-tokens"
import { NO_ACCESS_TEXT, errorMessage } from "@/lib/genie-one-eval"
import { runLabel } from "@/lib/genie-one-eval-v2"
import { cn } from "@/lib/utils"
import { FIELD_FOCUS } from "./field-focus"
import type { ChatNote, Recommendation, RunSummary } from "@/types"
import { FIXES_EMPTY_TEXT, FIXES_EMPTY_TITLE, NO_RUNS_TEXT, OPEN_IN_SCREENS_TEXT, PANEL_TITLE, PICK_RUN_TEXT, RUN_GONE_TEXT, RUNS_ERROR_TEXT } from "./chat-copy"

/** Screens' way to open a run (GenieOneEval's onOpenRun): a mount passes it. */
export type OpenRun = (runId: string, open?: { filter?: QuestionFilter; tab?: "recommendations" }) => void

type QuestionReturn = Pick<FixesProps, "targetIds" | "onBackToQuestion">

export interface ChatPanelProps extends QuestionReturn {
  selectedRunId: string | null
  onSelectRun: (runId: string | null) => void
  onOpenRun?: OpenRun
  /** What the Screens list's buttons did, for the chat (a ChatNote; the list already called the route). */
  onNote?: (note: ChatNote) => void
}

/** The runs, as Home reads them; the face shares them with the buttons in the agent's messages. */
export type Sets = ReturnType<typeof useSets>

/** The panel with its own read of the runs (tests, and any mount without a chat beside it). */
export function ChatPanel(props: ChatPanelProps) {
  const [forbidden, setForbidden] = useState(false)
  const onForbidden = useCallback(() => setForbidden(true), [])
  const data = useSets(onForbidden)
  return <ChatPanelView {...props} data={data} forbidden={forbidden} onForbidden={onForbidden} />
}

export function ChatPanelView({ selectedRunId, onSelectRun, onOpenRun, onNote, data, forbidden, onForbidden, epoch = 0, switcher,
  targetIds, onBackToQuestion }: ChatPanelProps & {
  data: Sets
  forbidden: boolean
  onForbidden: () => void
  /** Bumped when a message's button marked or retested a fix: the list reads its fixes again. */
  epoch?: number
  /** chat-3aa: inside the side panel's Fixes tab: its run switcher in place of the select, and no card or title, the
   * tab's own. */
  switcher?: ReactNode
}) {
  const [note, setNote] = useState<string | null>(null)
  const run = data.runs.find((r) => r.run_id === selectedRunId) ?? null
  // A run the list doesn't hold yet (one just started from the draft): one quiet refresh reads it in; still missing
  // after that, it's gone. A quiet refresh changes none of these dependencies, so it runs once per chosen run.
  const { loading, refresh } = data
  const held = run != null
  useEffect(() => {
    if (loading || !selectedRunId || held) return
    refresh()
  }, [loading, selectedRunId, held, refresh])

  const openQuestions = useCallback((runId: string, filter?: QuestionFilter) => {
    if (onOpenRun) {
      setNote(null)
      onOpenRun(runId, filter ? { filter } : undefined)
    } else {
      setNote(OPEN_IN_SCREENS_TEXT)
    }
  }, [onOpenRun])

  const Frame = switcher ? "div" : Card
  return (
    <Frame className="space-y-3" data-testid="g1e-chat-panel">
      {!switcher && <h2 className={TYPE.h3}>{PANEL_TITLE}</h2>}
      {(forbidden || data.loading || data.error != null || !run) && <BackToQuestion onBack={onBackToQuestion} />}
      {forbidden ? (
        <p className="text-secondary" role="alert">{NO_ACCESS_TEXT}</p>
      ) : data.loading ? (
        <Skeleton className="h-24 w-full motion-reduce:animate-none" data-testid="g1e-chat-panel-loading" />
      ) : data.error != null ? (
        <div className="space-y-2" role="alert" data-testid="g1e-chat-panel-error">
          <p className="text-danger-foreground">{RUNS_ERROR_TEXT} {errorMessage(data.error, "")}</p>
          <Button variant="outline" onClick={data.reload} data-testid="g1e-chat-panel-retry">Try again</Button>
        </div>
      ) : (
        <>
          {switcher ?? <RunPicker runs={data.runs} value={run?.run_id ?? ""} onChange={onSelectRun} />}
          {note && <p className={cn(TYPE.small, "text-secondary")} data-testid="g1e-chat-open-note">{note}</p>}
          {run ? (
            <RunFixes key={`${run.run_id}:${epoch}`} run={run} data={data} onOpenQuestions={openQuestions} onForbidden={onForbidden} onNote={onNote}
              targetIds={targetIds} onBackToQuestion={onBackToQuestion} />
          ) : switcher && !selectedRunId ? (
            // chat-3aa: the tab's empty state says how fixes come.
            <div className="space-y-1" data-testid="g1e-chat-panel-hint">
              <p className="font-medium text-primary">{FIXES_EMPTY_TITLE}</p>
              <p className={cn(TYPE.small, "text-muted")}>{FIXES_EMPTY_TEXT}</p>
            </div>
          ) : (
            <p className={cn(TYPE.small, "text-muted")} data-testid="g1e-chat-panel-hint">
              {data.runs.length === 0 ? NO_RUNS_TEXT : selectedRunId ? RUN_GONE_TEXT : PICK_RUN_TEXT}
            </p>
          )}
        </>
      )}
    </Frame>
  )
}

function RunPicker({ runs, value, onChange }: { runs: readonly RunSummary[]; value: string; onChange: (runId: string | null) => void }) {
  if (runs.length === 0) return null
  return (
    <label className="block space-y-1">
      <span className={TYPE.label}>Run</span>
      <select
        className={cn("block w-full border border-default bg-surface px-2 py-1.5 text-primary", FIELD_FOCUS, RADIUS.control)}
        value={value}
        onChange={(e) => onChange(e.target.value || null)}
        data-testid="g1e-chat-run-picker"
      >
        <option value="">Choose a run…</option>
        {runs.map((r) => (
          <option key={r.run_id} value={r.run_id}>{r.question_set_name} · {runLabel(r.started_at)}</option>
        ))}
      </select>
    </label>
  )
}

/** chat-3y: the fix list loads when a run's fixes first show, not with the chat's first screen. */
const Fixes = lazy(() => import("@/components/genie-one-eval/v2/fixes/Fixes").then((m) => ({ default: m.Fixes })))

function RunFixes({ run, data, onOpenQuestions, onForbidden, onNote, targetIds, onBackToQuestion }: QuestionReturn & {
  run: RunSummary
  data: ReturnType<typeof useSets>
  onOpenQuestions: (runId: string, filter?: QuestionFilter) => void
  onForbidden: () => void
  onNote?: (note: ChatNote) => void
}) {
  // The list calls this when a retest has started (FixesProps.onRunsChanged): reload the runs, and tell the chat.
  const { refresh } = data
  const retested = useCallback(() => {
    refresh()
    onNote?.({ kind: "retest_started" })
  }, [refresh, onNote])
  // Called once for each recommendation the route recorded, after every member of a card landed.
  const markedApplied = useCallback((rec: Recommendation) => {
    onNote?.({ kind: "fix_marked_applied", recommendation_id: rec.recommendation_id })
  }, [onNote])
  const openFiltered = useCallback((filter: QuestionFilter, runId: string) => onOpenQuestions(runId, filter), [onOpenQuestions])
  const changes = useOpenChanges(run.run_id, run.vs_baseline?.with_run_id ?? null, openFiltered, onForbidden)
  return (
    <div className="space-y-3">
      {run.vs_baseline && (
        <ChangesCard title="What changed" vs={run.vs_baseline} baseline={run.baseline ?? null} onOpen={changes.open}>
          {changes.error != null && <p className="text-danger-foreground" role="alert">{errorMessage(changes.error, "")}</p>}
        </ChangesCard>
      )}
      <Suspense fallback={<><BackToQuestion onBack={onBackToQuestion} /><Skeleton className="h-24 w-full motion-reduce:animate-none" data-testid="g1e-chat-panel-fixes-loading" /></>}>
        <Fixes run={run} runs={data.runs} groups={data.groups} onOpenQuestions={onOpenQuestions}
          targetIds={targetIds} onBackToQuestion={onBackToQuestion}
          onRunsChanged={retested} onMarkedApplied={markedApplied} onForbidden={onForbidden} />
      </Suspense>
    </div>
  )
}
