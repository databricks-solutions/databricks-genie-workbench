import type { ReactNode } from "react"
import { Button } from "@/components/ui/button"
import { Textarea } from "@/components/ui/textarea"
import { BRIEF_MAX_LENGTH } from "@/lib/genie-one-eval-scope"
import { cn } from "@/lib/utils"
import { TYPE } from "../v2/shell/visual-tokens"

export interface PlanBriefProps {
  brief: string
  onBriefChange: (brief: string) => void
  /** Apply: the description is proposed and applied as unsaved counts, with Undo. */
  onApply: () => void
  /** Only a plan-from-brief request is applying; other writes disable Apply without changing its label. */
  busy: boolean
  /** Closed for another reason (a refused reply on the grid): the button is off, with no "Applying...". */
  disabled?: boolean
  /** A draft can still be typed while saving or estimating, but not after the launch has been sent. */
  inputDisabled?: boolean
  placeholder?: string
  /** The last brief request's outcome (an error, or "no change"), shown under the row. */
  message?: ReactNode
}

/**
 * "Describe a change" at the top of the plan: at most `BRIEF_MAX_LENGTH` characters with a counter,
 * and **Apply**, which lands the change as unsaved counts that **Undo** takes back.
 */
export function PlanBrief({ brief, onBriefChange, onApply, busy, disabled = false, inputDisabled, placeholder, message }: PlanBriefProps) {
  return (
    <section className="min-w-0 space-y-1.5" data-testid="g1e-plan-brief">
      <div className="flex flex-wrap items-baseline justify-between gap-x-2">
        <label className="font-medium text-primary" htmlFor="g1e-plan-brief-input">Describe a change</label>
        <span id="g1e-plan-brief-count" className={cn("text-muted tabular-nums", TYPE.small)} data-testid="g1e-plan-brief-count">
          {brief.length} / {BRIEF_MAX_LENGTH}
        </span>
      </div>
      <div className="flex min-w-0 flex-wrap items-start gap-2">
        <Textarea
          id="g1e-plan-brief-input"
          aria-describedby="g1e-plan-brief-count"
          value={brief}
          disabled={inputDisabled}
          rows={1}
          maxLength={BRIEF_MAX_LENGTH}
          placeholder={placeholder}
          onChange={(e) => onBriefChange(e.target.value.slice(0, BRIEF_MAX_LENGTH))}
          className="min-h-10 min-w-0 flex-[1_1_17rem] resize-y wrap-anywhere"
          data-testid="g1e-plan-brief-input"
        />
        <Button
          variant="secondary"
          aria-busy={busy}
          onClick={onApply}
          disabled={busy || disabled || brief.trim() === ""}
          data-testid="g1e-plan-brief-submit"
        >
          {busy ? "Applying…" : "Apply"}
        </Button>
      </div>
      {message}
    </section>
  )
}
