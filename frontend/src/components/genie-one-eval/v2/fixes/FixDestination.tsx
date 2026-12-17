import { useLayoutEffect, useRef, useState, type ReactNode, type Ref } from "react"
import { isWithheldFix, recommendationTitle, type AgentNames } from "@/lib/genie-one-eval"
import { isBenchmarkFix, ownerTitle, ownerUnknown } from "@/lib/genie-one-eval-fixes"
import { roleLabel } from "@/lib/genie-one-eval-v2"
import type { Recommendation } from "@/types"
import { BackToQuestion } from "./Review"

export interface FixDestination {
  headingRef?: Ref<HTMLHeadingElement>
  targetKey?: string
  relatedIds?: ReadonlySet<string>
  returnLinks?: ReactNode
}

export function fixOwner(rec: Recommendation, live?: string) {
  if (isBenchmarkFix(rec)) return "Benchmark owner"
  if (live) return `${roleLabel(rec.owner_role)} · ${live}`
  return ownerUnknown(rec) ? "No owner found" : ownerTitle(rec)
}

export const currentOwner = (rec: Recommendation, live: ReadonlyMap<string, string>) =>
  rec.target_ref.startsWith("domain:") ? live.get(rec.target_ref.slice("domain:".length)) : undefined

function focusHeading(node: HTMLHeadingElement | null) {
  if (!node) return
  node.dataset.routeFocus = ""
  node.focus({ preventScroll: true })
  node.scrollIntoView?.({ behavior: "instant", block: "start" })
}

/** The run is keyed by the caller. Resolve IDs against original members, never against a title or position. */
export function useFixDestination(
  ready: boolean, targetIds: readonly string[] | undefined, onBack: (() => void) | undefined,
  cards: readonly Recommendation[], members: ReadonlyMap<string, Recommendation[]>,
  names: AgentNames, live: ReadonlyMap<string, string>,
) {
  const requested = new Set(targetIds)
  const intent = JSON.stringify([...requested].sort())
  const [choice, setChoice] = useState<{ intent: string; id: string; visit: number } | null>(null)
  if (choice && choice.intent !== intent) setChoice(null)
  const heading = useRef<HTMLHeadingElement>(null)
  const handled = useRef<string | null>(null)
  const missing = new Set(requested)
  const matches = requested.size ? cards.filter((card) => {
    const parts = members.get(card.recommendation_id) ?? [card]
    let matched = false
    for (const part of parts) {
      if (missing.delete(part.recommendation_id)) matched = true
    }
    return matched
  }) : []
  const direct = matches.length === 1 && missing.size === 0
  const chosen = direct ? matches[0] : matches.find((r) => choice?.intent === intent && choice.id === r.recommendation_id)
  const choose = (id: string) => {
    handled.current = null
    setChoice({ intent, id, visit: (choice?.visit ?? 0) + 1 })
  }

  // Keep the consumed intent through retries, progress updates and live owner regrouping.
  useLayoutEffect(() => {
    if (!requested.size) handled.current = null
    else if (ready && handled.current !== intent && heading.current) {
      handled.current = intent
      focusHeading(heading.current)
    }
  }, [ready, intent, requested.size, choice])

  const destination = (rec: Recommendation): FixDestination => rec !== chosen ? {} : {
    targetKey: `${intent}:${choice?.visit ?? 0}`, headingRef: heading, relatedIds: requested,
    returnLinks: (
      <>
        {matches.length > 1 && (
          <button type="button" className="min-h-8 text-accent underline underline-offset-4 print:hidden"
            onClick={() => { handled.current = null; setChoice(null) }} data-testid="g1e-fixes-other">Other related fixes</button>
        )}
        <BackToQuestion onBack={onBack} />
      </>
    ),
  }
  const related = !ready || requested.size === 0 ? <BackToQuestion onBack={onBack} /> : !direct && (
    <section className="space-y-2 print:hidden" data-testid="g1e-fixes-related">
      <h2 ref={chosen ? undefined : heading} tabIndex={-1} className="scroll-mt-24 font-semibold" data-testid="g1e-fixes-related-heading">
        {matches.length ? `Review ${matches.length === 1 ? "one related fix" : `${matches.length} related fixes`}` : "Related suggestion unavailable for this run"}
      </h2>
      {missing.size > 0 && matches.length > 0 && <p role="status">Some related suggestions are unavailable for this run.</p>}
      {matches.map((rec) => (
        <button type="button" key={rec.recommendation_id} onClick={() => choose(rec.recommendation_id)}
          className="block min-h-8 text-left text-accent underline underline-offset-4 [overflow-wrap:anywhere]" data-testid="g1e-fixes-choice">
          {isWithheldFix(rec) ? "Suggestion withheld" : (
            <>{recommendationTitle(rec, names)} · {fixOwner(rec, currentOwner(rec, live))} · {members.get(rec.recommendation_id)?.some((m) => m.confidence !== rec.confidence)
              ? "Confidence varies" : rec.confidence}</>
          )}
        </button>
      ))}
      {!chosen && <BackToQuestion onBack={onBack} />}
    </section>
  )
  return { destination, related }
}
