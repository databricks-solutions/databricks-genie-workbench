import { useState, type ReactNode } from "react"
import { cn } from "@/lib/utils"
import { RADIUS } from "../shell/visual-tokens"

export function BackToQuestion({ onBack }: { onBack?: () => void }) {
  return onBack && (
    <button type="button" className="min-h-8 text-accent underline underline-offset-4 print:hidden"
      onClick={onBack} data-testid="g1e-fixes-back">Back to question</button>
  )
}

export function RetestScope({ calculation = false }: { calculation?: boolean }) {
  if (calculation) return <>The verdict compares answers for the original asking group. Where possible, a separate check compares the calculation and final answer with the ground truth.</>
  return <>A retest checks whether answers improved for the original asking group. It can't confirm that a source, permission or other specific issue was fixed.</>
}

/** Only mount detailed evidence and templates on request. Typed slot values live on the card. */
export function Review({ targeted = false, label, primary, preview, children }: {
  targeted?: boolean
  label: string
  primary?: boolean
  preview?: ReactNode
  children: ReactNode
}) {
  const [expanded, setExpanded] = useState(targeted)
  return <>
    {!expanded && preview}
    <details open={expanded} data-testid="g1e-fix-change">
      <summary
        className={cn("w-fit max-w-full cursor-pointer py-2 font-semibold text-accent underline-offset-4 hover:underline",
          primary && "border border-accent bg-accent/10 px-3", RADIUS.control)}
        onClick={(e) => { e.preventDefault(); setExpanded(!expanded) }}
      >
        {label}
      </summary>
      {expanded && <div className="mt-2 space-y-3">{children}</div>}
    </details>
  </>
}
