import type { ReactNode, Ref } from "react"
import { cn } from "@/lib/utils"
import { RADIUS, TYPE } from "../v2/shell/visual-tokens"

/** Keep the controls mounted, including drafts and focus order. Never nest interactive help inside a summary. */
export function PlanDisclosure({ id, label, note, children, detailsRef }: {
  id: string
  label: string
  note?: string
  children: ReactNode
  detailsRef?: Ref<HTMLDetailsElement>
}) {
  return (
    <details ref={detailsRef} className="min-w-0 border-t border-default" data-testid={id}>
      <summary
        className={cn("cursor-pointer py-3 font-medium text-primary wrap-anywhere hover:text-accent focus-visible:outline-2 focus-visible:outline-offset-2 focus-visible:outline-accent", RADIUS.control)}
        data-testid={`${id.replace(/-details$/, "")}-summary`}
      >
        {label}
        {note && <span className={cn("font-normal text-secondary tabular-nums", TYPE.small)}> · {note}</span>}
      </summary>
      <div className="min-w-0 space-y-3 pb-3">{children}</div>
    </details>
  )
}
