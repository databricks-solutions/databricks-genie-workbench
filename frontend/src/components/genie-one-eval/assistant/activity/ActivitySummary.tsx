import { memo, useState, type ReactNode } from "react"
import { AlertCircle, Check, ChevronRight } from "lucide-react"
import type { ChatItem } from "@/components/agent-runtime/rounds"
import { evalActivity } from "@/components/agent-runtime/chat-ui/transcript"
import { triedLabel } from "@/components/agent-runtime/chat-ui/tried-label"
import { ACTIVITY_LABEL, FAILED_STEP_LABEL } from "@/components/agent-runtime/chat-ui/chat-ui-copy"
import { cn } from "@/lib/utils"
import { toolLabel, toolSummary } from "../../chat/chat-copy"
import { RADIUS, TYPE } from "../../v2/shell/visual-tokens"

export function ProgressLabel({ label }: { label: string }) {
  return <p role="status" aria-live="off" data-testid="g1e-chat-status"
    className="g1e-progress-label w-fit text-secondary motion-reduce:animate-none">{label}</p>
}

// Step details are local explanations. No JSON, arguments, or unverified result text in the disclosure.
const purposes: Record<string, string> = {
  list_runs: "Find benchmark runs to discuss.",
  run_results: "Look up answers and checks from a run.",
  run_fixes: "Look up suggested fixes from a run.",
  run_changes: "Compare a run with its baseline.",
  read_draft: "Check the questions in your draft.",
  suggest_sources: "Look for assets that could answer the question.",
  add_questions: "Add questions to the draft, not a saved version.",
  edit_question: "Revise a question in the draft.",
  propose_facts: "Suggest facts for you to confirm.",
  set_expected_sources: "Update the sources expected for a question.",
  set_expected_tools: "Update the tools expected for a question.",
}

const Step = memo(function Step({ step, running, errorLine }: {
  step: ChatItem; running: boolean; errorLine?: ReactNode
}) {
  const [expanded, setExpanded] = useState(false)
  const result = step.result
  const known = result != null && typeof result === "object" && !Array.isArray(result)
  const failed = known && ("error" in result || "refused" in result)
  const warning = known && "warning" in result
  const summary = known && !step.open && !failed && !warning && !("confirm" in result || "offered" in result)
    ? toolSummary(step) : null
  const done = summary != null
  const state = failed ? "error" : warning ? "warning" : done ? "done" : running ? "running" : "unconfirmed"
  const name = toolLabel(step.tool ?? "")
  if (name == null && !failed && !warning) return null
  const label = name ?? FAILED_STEP_LABEL
  return (
    <div data-testid="chat-tool-step" data-state={state} className={cn(TYPE.small, "text-secondary")}>
      <button type="button" onClick={() => setExpanded(!expanded)} aria-expanded={expanded}
        className={cn(RADIUS.control, "flex min-h-7 items-center gap-1.5 text-left hover:text-primary focus-visible:outline-accent")}>
        <ChevronRight className={cn("size-3.5 shrink-0", expanded && "rotate-90")} aria-hidden />
        <span className="font-medium">{done ? label : triedLabel(label)}</span>
        {summary && <span>· {summary}</span>}
        {summary && <Check className="size-3.5 text-success-foreground" aria-hidden />}
        {(failed || warning) && <AlertCircle className="size-3.5 text-warning-foreground" aria-hidden />}
        {failed && <span>{"error" in result && result.error === "upstream" ? "Not confirmed" : "Not completed"}</span>}
        {warning && <span>Warning</span>}
        {state === "unconfirmed" && <span>Not confirmed</span>}
      </button>
      {expanded && <p className="ml-5">{step.tool && Object.hasOwn(purposes, step.tool) ? purposes[step.tool] : "No further details available."}</p>}
      {errorLine && <div role="note" data-testid="chat-tool-error" className="ml-5 flex flex-wrap items-center gap-2">{errorLine}</div>}
    </div>
  )
})

export function ActivitySummary({ steps, busy, renderToolError }: {
  steps: ChatItem[]; busy: boolean; renderToolError: (step: ChatItem) => ReactNode
}) {
  return (
    <div className={cn(TYPE.small, "space-y-1 text-secondary")} data-testid="chat-tool-steps">
      {evalActivity(steps).map((group) => {
        const rows = group.steps.map((step) => (
          <Step key={step.id} step={step} running={busy && step.open} errorLine={renderToolError(step)} />
        ))
        return group.folded ? (
          <details key={group.steps[0].id} data-testid="chat-activity">
            <summary className="cursor-pointer py-1 font-medium hover:text-primary focus-visible:outline-accent">{ACTIVITY_LABEL}</summary>
            {rows}
          </details>
        ) : rows
      })}
    </div>
  )
}
