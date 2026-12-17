/**
 * the wizard's step pills, one component. Every step shows its number; a done
 * step adds a check, and the current one is highlighted. A step opens only once the scope is saved (a button then).
 */
import { Check } from "lucide-react"
import { cn } from "@/lib/utils"
import { RADIUS, TYPE } from "../shell/visual-tokens"

export interface StepPill {
  step: string
  name: string
}

export function StepPills({ steps, at, onOpen, locked }: {
  steps: readonly StepPill[]
  /** The current step's index. */
  at: number
  /** Opens a step; absent while no step but the current one can open (a scope not saved yet). */
  onOpen?: (step: string) => void
  /** why a step can't open yet, by its index; null when it can. */
  locked?: (index: number) => string | null
}) {
  return (
    <nav aria-label="Steps">
      <ol className="flex max-w-4xl items-center gap-1 sm:gap-2" data-testid="g1e-wizard-steps">
        {steps.map((s, i) => {
          const state = i < at ? "done" : i === at ? "current" : "next"
          const cls = cn("inline-flex min-h-9 items-center gap-1.5 px-1.5 sm:px-2", TYPE.small, RADIUS.control,
            state === "current" ? "bg-accent/10 font-semibold text-accent" : "text-secondary")
          const body = (
            <>
              <span className={cn("inline-flex size-6 items-center justify-center tabular-nums", RADIUS.round,
                state === "current" ? "bg-accent text-white" : "border border-default bg-surface")}
                data-testid="g1e-wizard-step-number">{i + 1}</span>
              <span className="sr-only sm:not-sr-only">{s.name}</span>
              {state === "done" && <Check className="hidden h-3.5 w-3.5 text-success sm:block" aria-label="done" data-testid="g1e-wizard-step-check" />}
            </>
          )
          const why = state === "current" ? null : locked?.(i) ?? null
          return (
            <li key={s.step} className="flex items-center gap-1 not-last:flex-auto sm:gap-2" data-testid="g1e-wizard-step" data-state={state} data-locked={why != null || undefined}>
              {state === "current" || onOpen == null || why != null
                ? <span className={cls} aria-current={state === "current" ? "step" : undefined} aria-disabled={state !== "current" || undefined}
                  title={why ?? s.name} data-highlight={state === "current" || undefined}>
                  {body}{why != null && <span className="sr-only">: {why}</span>}
                </span>
                : <button type="button" title={s.name} className={cn(cls, "hover:bg-elevated hover:text-primary")} onClick={() => onOpen(s.step)}>{body}</button>}
              {i < steps.length - 1 && <span aria-hidden className="h-px flex-1 bg-default" />}
            </li>
          )
        })}
      </ol>
    </nav>
  )
}
