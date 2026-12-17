/**
 * Run benchmark's button, over `useRunBenchmark`: and under it what stops it (a run
 * of the scope going, with View run; setup, with Open setup) or what refused it, in words.
 */
import type { ReactNode } from "react"
import { Button } from "@/components/ui/button"
import { cn } from "@/lib/utils"
import { AskingGroupView } from "../../AskingGroupLine"
import { PendingHelp } from "../../PendingHelp"
import { TYPE } from "../shell/visual-tokens"
import { StartRefusalBlock } from "../new-scope/GrantBlock"
import { GROUP_HISTORY_TEXT } from "../new-scope/access-view"
import { ANSWERS_AS_TEXT } from "../new-scope/run-step-view"
import { canStartBenchmark, type RunBenchmark } from "./useRunBenchmark"

export const RUN_BENCHMARK_TEXT = "Run benchmark"
export const RUNNING_TEXT = "Running…"
export const STARTING_TEXT = "Starting run…"
export const SCOPE_RUN_GOING_TEXT = "A run of this scope is going."
/** X1 (pre-walk review 2): what every run from here does first (`clear_history` true). */
export const RUN_CLEARS_HISTORY_TEXT = "Each run first clears the asking group's earlier Genie One chats."
/** Run waits until the runs are read, so it can't start a second run of one that's going. */
export const RUN_CHECKING_TEXT = "Run is unavailable until we can confirm there’s no run in progress."

/** `secondary` where the screen's primary is another. */
export function RunBenchmarkButton({ run, onOpenRun, onOpenSetup, variant = "default", size, testId = "g1e-run-benchmark", confirm,
  goingText = SCOPE_RUN_GOING_TEXT }: {
  run: RunBenchmark
  onOpenRun: (runId: string) => void
  onOpenSetup: () => void
  variant?: "default" | "secondary"
  size?: "sm"
  testId?: string
  /** Wizard only: show the group and the consequence before the final action row. */
  confirm?: { finish: ReactNode; open: ReactNode; personas: string; onOpenPersonas: () => void }
  /** What a going run is of: the scope by default; the Benchmarks screen's version names itself. */
  goingText?: string
}) {
  const { version, going, blocked, starting, error, checking, group } = run
  const state = going != null ? "running" : starting ? "starting" : blocked != null ? "blocked" : version == null ? "nothing"
    : checking ? "checking" : "ready"
  const clearsId = `${testId}-clears`
  const disabled = !canStartBenchmark(run)
  const action = (
    <Button variant={variant} size={size} onClick={run.start} disabled={disabled} aria-busy={starting} aria-describedby={clearsId}
      data-state={state} data-testid={testId}>
      {state === "running" ? RUNNING_TEXT : state === "starting" ? STARTING_TEXT : RUN_BENCHMARK_TEXT}
    </Button>
  )
  return (
    <div className={confirm ? "space-y-3 border-t border-default pt-3" : "text-right"} data-testid={`${testId}-action`}>
      {!confirm && action}
      {confirm && <p className={cn("font-medium text-secondary", TYPE.small)} data-testid="g1e-run-step-answers-as">{ANSWERS_AS_TEXT}</p>}
      {/* ADR-118 (step 4): which group the run will ask as, before it starts, and a way to change it. */}
      <fieldset className="mt-2 min-w-0 text-left" disabled={starting}>
        <AskingGroupView group={group} />
      </fieldset>
      {group.pending === "editing" && <p role="status" className={TYPE.small}>Check the group or keep the current one before running.</p>}
      {!confirm && run.readingPlan && <p role="status" className={TYPE.small}>Checking the number of repeats…</p>}
      {confirm && (
        <div className={cn("text-secondary", TYPE.small)} data-testid="g1e-run-step-personas">
          {confirm.personas}{" "}
          <Button variant="link" size="sm" className="h-auto max-w-full whitespace-normal px-0"
            disabled={starting || group.pending === "editing"} onClick={confirm.onOpenPersonas} data-testid="g1e-run-step-check-personas">
            Review personas in Check access
          </Button>
          {group.picked && <p>Choose your group again if you leave this step.</p>}
        </div>
      )}
      <p id={clearsId} className={cn(TYPE.small, confirm ? "border-l-2 border-warning pl-3 font-medium text-primary" : "mt-1 text-muted")} data-testid={clearsId}>
        {confirm ? GROUP_HISTORY_TEXT : RUN_CLEARS_HISTORY_TEXT}
      </p>
      {state === "checking" && (
        <p className={cn("mt-1 text-secondary", TYPE.small)} role="status" data-testid={`${testId}-checking`}>{RUN_CHECKING_TEXT}</p>
      )}
      {run.holdForReview && <p role="status" className={cn("mt-1 text-secondary", TYPE.small)}>Confirm the review decision before running.</p>}
      {starting && <PendingHelp>Keep this page open until the run is confirmed. Don’t start another run.</PendingHelp>}
      {going != null && (
        <p className={cn("mt-1 text-secondary", TYPE.small)} role="status" data-testid={`${testId}-going`}>
          {goingText}{" "}
          <button type="button" className="text-accent underline-offset-4 hover:underline" onClick={() => onOpenRun(going.run_id)}>View run</button>
        </p>
      )}
      {going == null && blocked != null && (
        <p className={cn("mt-1 text-secondary", TYPE.small)} data-testid={`${testId}-blocked`}>
          {blocked}{" "}
          <button type="button" className="text-accent underline-offset-4 hover:underline" onClick={onOpenSetup}>Open setup</button>
        </p>
      )}
      {error != null && <p className={cn("mt-1 text-danger-foreground", TYPE.small)} role="alert" data-testid={`${testId}-error`}>{error}</p>}
      {/* L2b (step 2): a refusal for the asking group shows the whole run block, as the Access step does. */}
      <StartRefusalBlock error={run.errorDetail} />
      {confirm && (
        <div className="flex flex-wrap items-center justify-between gap-3 border-t border-default pt-3">
          {confirm.finish}
          <div className="flex flex-wrap items-center gap-2">{confirm.open}{action}</div>
        </div>
      )}
    </div>
  )
}
