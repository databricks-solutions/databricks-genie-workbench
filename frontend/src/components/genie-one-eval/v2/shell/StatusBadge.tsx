/**
 * Every v2 status as an icon, a word and a colour: one component,
 * so no status is ever shown by colour alone.
 */
import { STATUS_DISPLAY } from "@/lib/genie-one-eval-v2"
import type { V2Status } from "@/lib/genie-one-eval-v2"
import { TermMark } from "./Term"
import { StatusPill } from "./visual"

/** A status chip; its ⓘ, when the word is a glossary term, sits after the chip, never inside it. */
export function StatusBadge({ status, className }: { status: V2Status; className?: string }) {
  const d = STATUS_DISPLAY[status]
  return (
    <>
      <StatusPill tone={d.tone} icon={d.icon} word={d.word} className={className} data-status={status} data-testid="g1e-status" />
      {d.term && <TermMark term={d.term} name={d.word} />}
    </>
  )
}
